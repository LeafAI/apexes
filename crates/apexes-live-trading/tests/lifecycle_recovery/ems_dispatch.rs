//! F04.04: join interrupted EMS dispatch repair to the actual managed live
//! runner and lifecycle callback path. PostgreSQL is real; exchange transport
//! remains a deterministic mock.
use super::*;
use apexes_ems::postgres::OrderManagerChildOrderSink;
use apexes_ems::{AlgoOrderRequest, Ems, PostgresEms};
use apexes_oms::{ChildLink, KillSwitch};
use apexes_strategy::{
    ExecutionAlgoSpec, FillOutcome, OrderRouting, ParentOrderId, PriceAndFeeScorer, TerminalKind,
    TerminalOutcome,
};

const INVENTORY_OWNER: &str = "managed-ems-dispatch-recovery";

struct DispatchFixture {
    admin: sqlx::PgPool,
    schema: String,
    url: String,
    pool: sqlx::PgPool,
}

impl DispatchFixture {
    async fn new() -> Self {
        let (admin, database) = recovery_test_database().await;
        let schema = format!("ems_live_recovery_{}", uuid::Uuid::new_v4().simple());
        sqlx::query(sqlx::AssertSqlSafe(format!("CREATE SCHEMA {schema}")))
            .execute(&admin)
            .await
            .unwrap();
        let separator = if database.contains('?') { '&' } else { '?' };
        let url = format!("{database}{separator}options[search_path]={schema}");
        let pool = sqlx::PgPool::connect(&url).await.unwrap();
        Self {
            admin,
            schema,
            url,
            pool,
        }
    }

    async fn cleanup(self) {
        self.pool.close().await;
        let drop_schema = format!("DROP SCHEMA {} CASCADE", self.schema);
        for attempt in 0..5 {
            match sqlx::query(sqlx::AssertSqlSafe(drop_schema.clone()))
                .execute(&self.admin)
                .await
            {
                Ok(_) => return,
                Err(error)
                    if error
                        .as_database_error()
                        .and_then(|database| database.code())
                        .as_deref()
                        == Some("40P01")
                        && attempt < 4 =>
                {
                    // Other async test-owned pools may still be releasing
                    // catalog/table locks after the live runner has stopped.
                    // A deadlock aborts this DROP statement atomically; retry
                    // the cleanup after PostgreSQL has released its locks.
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
                Err(error) => panic!("drop isolated EMS recovery schema: {error}"),
            }
        }
    }
}

struct RepairedChildProbe {
    child: Arc<std::sync::Mutex<Option<OrderId>>>,
    quantity: rust_decimal::Decimal,
    parent: ParentOrderId,
    dispatch: uuid::Uuid,
    callbacks: Arc<std::sync::Mutex<Vec<&'static str>>>,
    stop: Option<oneshot::Sender<()>>,
}

impl Strategy for RepairedChildProbe {
    fn on_market_event(&mut self, _: &MarketEvent, _: &StrategyContext) -> Vec<OrderIntent> {
        panic!("the callback recovery drill must not need a new market event");
    }

    fn on_fill(&mut self, outcome: &FillOutcome<'_>) {
        assert_eq!(*self.child.lock().unwrap(), Some(outcome.fill.order_id));
        assert_eq!(outcome.intent_id, None);
        assert_eq!(outcome.parent_id, Some(self.parent));
        self.callbacks.lock().unwrap().push("fill");
    }

    fn on_order_terminal(&mut self, outcome: &TerminalOutcome<'_>) {
        use apexes_strategy::LiveTerminalStatus;
        let TerminalKind::Live {
            order,
            status,
            parent_id,
            dispatch_id,
        } = outcome.kind
        else {
            panic!("expected a live EMS child terminal outcome");
        };
        assert_eq!(*self.child.lock().unwrap(), Some(order.id));
        assert_eq!(order.filled_quantity, self.quantity);
        assert_eq!(outcome.intent_id, None);
        assert_eq!(status, LiveTerminalStatus::Filled);
        assert_eq!(
            (parent_id, dispatch_id),
            (Some(self.parent), Some(self.dispatch))
        );
        let mut callbacks = self.callbacks.lock().unwrap();
        assert_eq!(
            *callbacks,
            vec!["fill"],
            "terminal must follow fill callback"
        );
        callbacks.push("terminal");
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(());
        }
    }
}

fn pov_parent_request(quantity: rust_decimal::Decimal) -> AlgoOrderRequest {
    AlgoOrderRequest {
        symbol: "BTCUSDT".into(),
        venue: Venue::Binance,
        side: Side::Buy,
        quantity,
        execution_algo: ExecutionAlgoSpec::Pov {
            participation_rate: dec!(0.5),
        },
        routing: OrderRouting::Fixed,
        leverage: None,
        margin_mode: None,
    }
}

fn market_trade() -> MarketEvent {
    MarketEvent::Trade(TradeEvent {
        symbol: "BTCUSDT".into(),
        venue: Venue::Binance,
        price: dec!(100),
        quantity: dec!(2),
        side: None,
        trade_id: Some("dispatch-recovery-trigger".into()),
        timestamp: Utc::now(),
    })
}

async fn initial_managed_manager(
    url: &str,
    registry: &Registry,
    health: Arc<KillSwitch>,
) -> OrderManager {
    let mut store = OrderStore::new(url).await.unwrap();
    store.bind_spot_inventory(INVENTORY_OWNER).await.unwrap();
    let mut manager = OrderManager::new(store, registry)
        .await
        .unwrap()
        .with_kill_switch(health.clone());
    manager.spot_inventory_fills().await.unwrap();
    health.begin_reconciliation();
    health.startup_ready();
    manager
}

async fn create_parent_and_interrupt_dispatch(
    fixture: &DispatchFixture,
    registry: &Registry,
    gateway: &MockExecutionGateway,
    missing_child: bool,
) -> (ParentOrderId, ChildLink, Option<OrderId>) {
    let first_health = Arc::new(KillSwitch::managed());
    let manager = Arc::new(tokio::sync::Mutex::new(
        initial_managed_manager(&fixture.url, registry, first_health.clone()).await,
    ));
    let sink = Arc::new(OrderManagerChildOrderSink::new(manager.clone()));
    let ems = PostgresEms::new_with_kill_switch(
        &fixture.url,
        sink.clone(),
        Arc::new(PriceAndFeeScorer),
        HashMap::new(),
        None,
        Some(first_health.clone()),
    )
    .await
    .unwrap();
    let parent = ems
        .submit_algo_order(pov_parent_request(dec!(4)))
        .await
        .unwrap();

    let (link, child) = if missing_child {
        let dispatch = uuid::Uuid::new_v4();
        sqlx::query("UPDATE parent_orders SET dispatch_pending=TRUE,pending_dispatch_id=$2,pending_dispatch_quantity=$3 WHERE id=$1")
            .bind(parent.0)
            .bind(dispatch)
            .bind(dec!(0.5))
            .execute(&fixture.pool)
            .await
            .unwrap();
        (
            ChildLink {
                parent_id: parent,
                dispatch_id: dispatch,
            },
            None,
        )
    } else {
        sqlx::query("ALTER TABLE parent_order_children ADD CONSTRAINT inject_dispatch_link_failure CHECK (FALSE)")
            .execute(&fixture.pool)
            .await
            .unwrap();
        ems.on_market_event(&market_trade()).await.unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            while !first_health.is_engaged() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("link-write interruption must fail closed");
        let dispatch = ems.pending_dispatch(parent).await.unwrap().unwrap();
        let link = ChildLink {
            parent_id: parent,
            dispatch_id: dispatch,
        };
        let child = manager
            .lock()
            .await
            .client_order_for_dispatch(link)
            .await
            .unwrap()
            .expect("OMS child must survive the failed EMS link write");
        assert_eq!(
            gateway
                .query_all_open_orders(AssetClass::Spot)
                .await
                .unwrap()
                .len(),
            1
        );
        (link, Some(child))
    };

    if let Some(child) = child {
        let order = manager
            .lock()
            .await
            .persisted_order(child)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(order.quantity, dec!(1));
    }
    drop(ems);
    drop(sink);
    drop(manager);
    if !missing_child {
        sqlx::query(
            "ALTER TABLE parent_order_children DROP CONSTRAINT inject_dispatch_link_failure",
        )
        .execute(&fixture.pool)
        .await
        .unwrap();
    }
    let pending: (bool, Option<uuid::Uuid>, Option<rust_decimal::Decimal>) = sqlx::query_as(
        "SELECT dispatch_pending,pending_dispatch_id,pending_dispatch_quantity FROM parent_orders WHERE id=$1",
    )
    .bind(parent.0)
    .fetch_one(&fixture.pool)
    .await
    .unwrap();
    assert_eq!(
        pending,
        (
            true,
            Some(link.dispatch_id),
            Some(if missing_child { dec!(0.5) } else { dec!(1) })
        )
    );
    (parent, link, child)
}

async fn wait_for_repaired_child(
    pool: &sqlx::PgPool,
    parent: ParentOrderId,
    link: ChildLink,
    missing_child: bool,
) -> (OrderId, String, rust_decimal::Decimal) {
    tokio::time::timeout(Duration::from_secs(8), async {
        loop {
            let pending: bool = sqlx::query_scalar("SELECT dispatch_pending FROM parent_orders WHERE id=$1")
                .bind(parent.0)
                .fetch_one(pool)
                .await
                .unwrap();
            let child: Option<(uuid::Uuid, Option<String>, rust_decimal::Decimal)> = sqlx::query_as(
                "SELECT id,exchange_order_id,quantity FROM orders WHERE ems_parent_id=$1 AND ems_dispatch_id=$2",
            )
            .bind(parent.0)
            .bind(link.dispatch_id)
            .fetch_optional(pool)
            .await
            .unwrap();
            if !pending && let Some((id, Some(exchange), quantity)) = child {
                break (OrderId(id), exchange, quantity);
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap_or_else(|error| panic!("dispatch repair timed out ({missing_child}): {error}"))
}

async fn run_child_callback_recovery(
    fixture: &DispatchFixture,
    registry: Arc<Registry>,
    gateway: Arc<MockExecutionGateway>,
    parent: ParentOrderId,
    link: ChildLink,
    missing_child: bool,
) -> (OrderId, Vec<&'static str>) {
    let health = Arc::new(KillSwitch::managed());
    let manager = initial_managed_manager(&fixture.url, &registry, health.clone()).await;
    let mut config = base_config();
    config.ems_postgres_url = fixture.url.clone();
    config.kill_switch = Some(health.clone());
    let (updates, stream) = futures::channel::mpsc::unbounded();
    let (stop, receiver) = oneshot::channel();
    let callbacks = Arc::new(std::sync::Mutex::new(Vec::new()));
    let callbacks_for_task = callbacks.clone();
    let expected_child = Arc::new(std::sync::Mutex::new(None));
    let runner = run_live_trading(
        config,
        &registry,
        RepairedChildProbe {
            child: expected_child.clone(),
            quantity: if missing_child { dec!(0.5) } else { dec!(1) },
            parent,
            dispatch: link.dispatch_id,
            callbacks: callbacks_for_task,
            stop: Some(stop),
        },
        manager,
        stream,
        receiver,
    );
    tokio::pin!(runner);
    let (child, exchange_id, quantity) = tokio::select! {
        result = &mut runner => {
            let detail = result.err().map(|error| error.to_string()).unwrap_or_else(|| "runner stopped normally".into());
            panic!("live runner ended before EMS dispatch repair was visible: {detail}");
        }
        repaired = wait_for_repaired_child(&fixture.pool, parent, link, missing_child) => repaired,
    };
    assert_eq!(quantity, if missing_child { dec!(0.5) } else { dec!(1) });
    *expected_child.lock().unwrap() = Some(child);
    // The actual child is only known after constructor repair/resubmission;
    // bind that identity before the remote fill is delivered to the runner.
    let order: (
        rust_decimal::Decimal,
        Option<uuid::Uuid>,
        Option<uuid::Uuid>,
    ) = sqlx::query_as("SELECT quantity,ems_parent_id,ems_dispatch_id FROM orders WHERE id=$1")
        .bind(child.0)
        .fetch_one(&fixture.pool)
        .await
        .unwrap();
    assert_eq!(order.0, quantity);
    assert_eq!(order.1, Some(parent.0));
    assert_eq!(order.2, Some(link.dispatch_id));
    gateway.set_fills_for_order(
        child,
        vec![ExchangeFill {
            exchange_trade_id: format!("recovered-{}", link.dispatch_id),
            price: dec!(100),
            quantity,
            fee: dec!(0),
            fee_currency: None,
            filled_at: Utc::now(),
        }],
    );
    gateway.set_exchange_state(child, OrderStatus::Filled);
    updates
        .unbounded_send(ExchangeUpdate {
            client_order_id: child,
            exchange_order_id: Some(exchange_id),
            status: OrderStatus::Filled,
        })
        .unwrap();
    let report = tokio::time::timeout(Duration::from_secs(12), &mut runner)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(report.trades.len(), 1);
    assert_eq!(report.trades[0].order_id, child);
    assert!(!health.is_engaged(), "{:?}", health.reason());
    let callbacks = callbacks.lock().unwrap().clone();
    assert_eq!(callbacks, vec!["fill", "terminal"]);
    (child, callbacks)
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL"]
async fn repaired_ems_child_delivers_ordered_callbacks_after_live_runner_restart() {
    let fixture = DispatchFixture::new().await;
    let gateway = Arc::new(MockExecutionGateway::new());
    let registry = Arc::new(registry_with(
        gateway.clone(),
        Arc::new(MockMarketDataProvider {
            events: vec![],
            keep_open: true,
        }),
    ));
    let (parent, link, child) =
        create_parent_and_interrupt_dispatch(&fixture, &registry, &gateway, false).await;
    let child = child.expect("interrupted dispatch must have a persisted OMS child");
    assert!(!child.0.is_nil());
    let (recovered, callbacks) = run_child_callback_recovery(
        &fixture,
        registry.clone(),
        gateway.clone(),
        parent,
        link,
        false,
    )
    .await;
    assert_eq!(recovered, child);
    assert_eq!(callbacks, vec!["fill", "terminal"]);
    let (pending, pending_id, pending_quantity): (bool, Option<uuid::Uuid>, Option<rust_decimal::Decimal>) = sqlx::query_as(
        "SELECT dispatch_pending,pending_dispatch_id,pending_dispatch_quantity FROM parent_orders WHERE id=$1",
    )
    .bind(parent.0)
    .fetch_one(&fixture.pool)
    .await
    .unwrap();
    assert_eq!((pending, pending_id, pending_quantity), (false, None, None));
    let links: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM parent_order_children WHERE parent_order_id=$1 AND child_order_id=$2",
    )
    .bind(parent.0)
    .bind(recovered.0)
    .fetch_one(&fixture.pool)
    .await
    .unwrap();
    assert_eq!(links, 1);
    assert_eq!(
        gateway
            .query_all_open_orders(AssetClass::Spot)
            .await
            .unwrap()
            .len(),
        0
    );
    fixture.cleanup().await;
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL"]
async fn missing_ems_child_is_recreated_once_before_live_callbacks() {
    let fixture = DispatchFixture::new().await;
    let gateway = Arc::new(MockExecutionGateway::new());
    let registry = Arc::new(registry_with(
        gateway.clone(),
        Arc::new(MockMarketDataProvider {
            events: vec![],
            keep_open: true,
        }),
    ));
    let (parent, link, _) =
        create_parent_and_interrupt_dispatch(&fixture, &registry, &gateway, true).await;
    let (child, callbacks) = run_child_callback_recovery(
        &fixture,
        registry.clone(),
        gateway.clone(),
        parent,
        link,
        true,
    )
    .await;
    assert_eq!(callbacks, vec!["fill", "terminal"]);
    let (quantity, parent_id, dispatch_id): (
        rust_decimal::Decimal,
        Option<uuid::Uuid>,
        Option<uuid::Uuid>,
    ) = sqlx::query_as("SELECT quantity,ems_parent_id,ems_dispatch_id FROM orders WHERE id=$1")
        .bind(child.0)
        .fetch_one(&fixture.pool)
        .await
        .unwrap();
    assert_eq!(quantity, dec!(0.5));
    assert_eq!(
        (parent_id, dispatch_id),
        (Some(parent.0), Some(link.dispatch_id))
    );
    let count: i64 =
        sqlx::query_scalar("SELECT count(*) FROM parent_order_children WHERE parent_order_id=$1")
            .bind(parent.0)
            .fetch_one(&fixture.pool)
            .await
            .unwrap();
    assert_eq!(
        count, 1,
        "one durable dispatch must create exactly one child link"
    );
    assert_eq!(
        gateway
            .query_all_open_orders(AssetClass::Spot)
            .await
            .unwrap()
            .len(),
        0
    );
    fixture.cleanup().await;
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL"]
async fn restarted_ems_child_missing_at_exchange_remains_open_without_callbacks() {
    use apexes_ems::postgres::FillParentEvidence;

    let fixture = DispatchFixture::new().await;
    let original_gateway = Arc::new(MockExecutionGateway::new());
    let original_registry = registry_with(
        original_gateway.clone(),
        Arc::new(MockMarketDataProvider {
            events: vec![],
            keep_open: true,
        }),
    );
    let (parent, link, child) = create_parent_and_interrupt_dispatch(
        &fixture,
        &original_registry,
        &original_gateway,
        false,
    )
    .await;
    let child = child.expect("the interrupted child must be persisted by OMS");
    drop(original_registry);

    // A new process-local gateway has no record for the accepted exchange
    // order. Missing lookup is deliberately not terminal execution evidence.
    let restarted_gateway = Arc::new(MockExecutionGateway::new());
    let registry = registry_with(
        restarted_gateway,
        Arc::new(MockMarketDataProvider {
            events: vec![],
            keep_open: true,
        }),
    );
    let health = Arc::new(KillSwitch::managed());
    let mut store = OrderStore::new(&fixture.url).await.unwrap();
    store.bind_spot_inventory(INVENTORY_OWNER).await.unwrap();
    let mut manager = OrderManager::new(store, &registry)
        .await
        .unwrap()
        .with_kill_switch(health.clone());
    health.begin_reconciliation();
    assert!(manager.spot_inventory_fills().await.unwrap().is_empty());
    for _ in 0..2 {
        assert!(manager.reconcile().await.unwrap().is_empty());
        assert_eq!(manager.open_orders()[&child].status, OrderStatus::New);
        assert!(manager.terminal_evidence(child).await.unwrap().is_none());
        assert!(health.is_engaged());
    }

    let manager = Arc::new(tokio::sync::Mutex::new(manager));
    let sink = Arc::new(OrderManagerChildOrderSink::new(manager.clone()));
    let ems = PostgresEms::new_with_kill_switch(
        &fixture.url,
        sink.clone(),
        Arc::new(PriceAndFeeScorer),
        HashMap::new(),
        None,
        Some(health.clone()),
    )
    .await
    .unwrap();
    assert_eq!(ems.pending_dispatch(parent).await.unwrap(), None);
    assert_eq!(
        ems.inspect_live_terminal_parents(&[child]).await.unwrap(),
        vec![FillParentEvidence::Unavailable],
        "an open child has no terminal-attribution evidence until OMS persists a terminal marker"
    );
    let recorded: (uuid::Uuid, uuid::Uuid, Option<uuid::Uuid>) = sqlx::query_as(
        "SELECT parent_order_id,child_order_id,dispatch_id FROM parent_order_children WHERE child_order_id=$1",
    )
    .bind(child.0)
    .fetch_one(&fixture.pool)
    .await
    .unwrap();
    assert_eq!(recorded, (parent.0, child.0, Some(link.dispatch_id)));
    let mut manager = manager.lock().await;
    assert!(manager.reconcile().await.unwrap().is_empty());
    assert_eq!(manager.open_orders()[&child].status, OrderStatus::New);
    assert!(manager.terminal_evidence(child).await.unwrap().is_none());
    assert!(manager.ready_terminal_batch().await.is_empty());
    assert_eq!(manager.durable_fill_batch().await, Some(Vec::new()));
    assert_eq!(
        manager
            .terminal_delivery_progress()
            .unwrap()
            .notifications_returned_through,
        None
    );
    assert_eq!(
        manager
            .fill_delivery_progress()
            .unwrap()
            .notifications_returned_through,
        None
    );
    assert!(health.is_engaged());
    drop(manager);
    drop(ems);
    drop(sink);
    fixture.cleanup().await;
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL"]
async fn committed_ems_child_fill_and_terminal_are_not_replayed_as_callback_receipts() {
    let fixture = DispatchFixture::new().await;
    let gateway = Arc::new(MockExecutionGateway::new());
    let registry = registry_with(
        gateway.clone(),
        Arc::new(MockMarketDataProvider {
            events: vec![],
            keep_open: true,
        }),
    );
    let first_health = Arc::new(KillSwitch::managed());
    let first_manager = Arc::new(tokio::sync::Mutex::new(
        initial_managed_manager(&fixture.url, &registry, first_health).await,
    ));
    let sink = Arc::new(OrderManagerChildOrderSink::new(first_manager.clone()));
    let ems = PostgresEms::new(
        &fixture.url,
        sink.clone(),
        Arc::new(PriceAndFeeScorer),
        HashMap::new(),
        None,
    )
    .await
    .unwrap();
    let parent = ems
        .submit_algo_order(pov_parent_request(dec!(4)))
        .await
        .unwrap();
    ems.on_market_event(&market_trade()).await.unwrap();
    let (dispatch, child, exchange_id, quantity) = tokio::time::timeout(
        Duration::from_secs(8),
        async {
            loop {
                let row: Option<(
                    uuid::Uuid,
                    uuid::Uuid,
                    Option<String>,
                    rust_decimal::Decimal,
                )> = sqlx::query_as(
                    "SELECT c.dispatch_id,o.id,o.exchange_order_id,o.quantity FROM parent_order_children c JOIN orders o ON o.id=c.child_order_id WHERE c.parent_order_id=$1 ORDER BY c.sequence_number LIMIT 1",
                )
                .bind(parent.0)
                .fetch_optional(&fixture.pool)
                .await
                .unwrap();
                if let Some((dispatch, child, Some(exchange), quantity)) = row {
                    break (dispatch, OrderId(child), exchange, quantity);
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        },
    )
    .await
    .expect("the child dispatch must be durably linked before execution");
    assert_eq!(quantity, dec!(1));
    assert!(!exchange_id.is_empty());
    gateway.set_fills_for_order(
        child,
        vec![ExchangeFill {
            exchange_trade_id: "crash-before-ems-callback".into(),
            price: dec!(100),
            quantity,
            fee: dec!(0),
            fee_currency: None,
            filled_at: Utc::now(),
        }],
    );
    gateway.set_exchange_state(child, OrderStatus::Filled);
    let changes = first_manager.lock().await.reconcile().await.unwrap();
    assert_eq!(changes.len(), 1);
    assert_eq!(changes[0].0, child);
    let (fill, marker, fill_sequence) = {
        let mut manager = first_manager.lock().await;
        let pending = manager.durable_fill_batch().await.unwrap();
        assert_eq!(pending.len(), 1);
        assert_eq!(pending[0].order_id, child);
        let marker = manager.terminal_evidence(child).await.unwrap().unwrap();
        let sequence: i64 = sqlx::query_scalar("SELECT delivery_seq FROM fills WHERE id=$1")
            .bind(pending[0].id.0)
            .fetch_one(&fixture.pool)
            .await
            .unwrap();
        assert_eq!(marker.required_fill_sequence, sequence);
        let progress = manager.fill_delivery_progress().unwrap();
        assert_eq!(progress.ledger_acknowledged_through, 0);
        assert_eq!(progress.notifications_returned_through, None);
        // The process is interrupted after durable fill/terminal persistence
        // but before ledger acknowledgement or either strategy callback.
        (pending[0].clone(), marker, sequence)
    };
    assert_eq!(marker.order.status, OrderStatus::Filled);
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM parent_order_children WHERE parent_order_id=$1 AND child_order_id=$2 AND dispatch_id=$3")
            .bind(parent.0)
            .bind(child.0)
            .bind(dispatch)
            .fetch_one(&fixture.pool)
            .await
            .unwrap(),
        1
    );

    drop(ems);
    drop(sink);
    drop(first_manager);

    let restarted_health = Arc::new(KillSwitch::managed());
    restarted_health.begin_reconciliation();
    let mut store = OrderStore::new(&fixture.url).await.unwrap();
    store.bind_spot_inventory(INVENTORY_OWNER).await.unwrap();
    let mut restarted = OrderManager::new(store, &registry)
        .await
        .unwrap()
        .with_kill_switch(restarted_health.clone());
    let historical = restarted.spot_inventory_fills().await.unwrap();
    assert_eq!(historical, vec![fill.clone()]);
    let fill_progress = restarted.fill_delivery_progress().unwrap();
    assert_eq!(fill_progress.recovered_through, fill_sequence);
    assert_eq!(fill_progress.ledger_acknowledged_through, fill_sequence);
    assert_eq!(fill_progress.notifications_returned_through, None);
    let terminal_progress = restarted.terminal_delivery_progress().unwrap();
    assert_eq!(terminal_progress.recovered_through, marker.sequence);
    assert_eq!(terminal_progress.notifications_returned_through, None);
    assert_eq!(terminal_progress.staged_count, 0);
    assert!(restarted.durable_fill_batch().await.unwrap().is_empty());
    assert!(restarted.ready_terminal_batch().await.is_empty());

    let restarted = Arc::new(tokio::sync::Mutex::new(restarted));
    let restarted_sink = Arc::new(OrderManagerChildOrderSink::new(restarted.clone()));
    let restarted_ems = PostgresEms::new_with_kill_switch(
        &fixture.url,
        restarted_sink.clone(),
        Arc::new(PriceAndFeeScorer),
        HashMap::new(),
        None,
        Some(restarted_health.clone()),
    )
    .await
    .unwrap();
    let linked = apexes_ems::FillParentEvidence::Linked {
        order_id: child,
        link: ChildLink {
            parent_id: parent,
            dispatch_id: dispatch,
        },
        intent_link: None,
        association: apexes_ems::ChildAssociation::Recorded,
    };
    assert_eq!(
        restarted_ems
            .inspect_live_fill_parents(&[fill.id])
            .await
            .unwrap(),
        vec![linked]
    );
    assert_eq!(
        restarted_ems
            .inspect_live_terminal_parents(&[child])
            .await
            .unwrap(),
        vec![linked]
    );
    assert_eq!(
        restarted_health.phase(),
        Some(apexes_oms::SessionPhase::Reconciling)
    );
    assert!(restarted_health.blocks_submissions());
    drop(restarted);
    drop(restarted_ems);
    drop(restarted_sink);
    fixture.cleanup().await;
}
