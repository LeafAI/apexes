//! F04.04 recovery qualification through the real startup recovery and
//! unified live loop; only the exchange and market transport are mocked.
use super::*;
use apexes_live_trading::{
    ExchangeSnapshot, SpotWalletBalance, recover_live_state, recover_spot_positions,
};
use apexes_strategy::{FillOutcome, IntentId, LiveTerminalStatus, TerminalKind, TerminalOutcome};

struct RecoveredProbe {
    submitted: bool,
    observed: Arc<std::sync::Mutex<Vec<(OrderId, &'static str)>>>,
    stop: Option<oneshot::Sender<()>>,
}

impl Strategy for RecoveredProbe {
    fn on_market_event(&mut self, event: &MarketEvent, ctx: &StrategyContext) -> Vec<OrderIntent> {
        if self.submitted || !matches!(event, MarketEvent::Trade(_)) {
            return vec![];
        }
        assert_eq!(ctx.positions["BTCUSDT"].quantity, dec!(0.99));
        assert_eq!(
            ctx.positions["BTCUSDT"].average_entry_price,
            dec!(100) / dec!(0.99)
        );
        assert_eq!(ctx.balances["BTC"], dec!(5.99));
        assert_eq!(ctx.balances["USDT"], dec!(99900));
        self.submitted = true;
        vec![callback_probe_intent(false)]
    }

    fn on_fill(&mut self, outcome: &FillOutcome<'_>) {
        assert_eq!(outcome.intent_id, Some(IntentId(1)));
        self.observed
            .lock()
            .unwrap()
            .push((outcome.fill.order_id, "fill"));
    }

    fn on_order_terminal(&mut self, outcome: &TerminalOutcome<'_>) {
        let TerminalKind::Live {
            order,
            status,
            parent_id,
            dispatch_id,
        } = outcome.kind
        else {
            panic!("unexpected terminal kind");
        };
        assert_eq!(outcome.intent_id, Some(IntentId(1)));
        assert_eq!(status, LiveTerminalStatus::Filled);
        assert_eq!((parent_id, dispatch_id), (None, None));
        let mut observed = self.observed.lock().unwrap();
        assert_eq!(*observed, vec![(order.id, "fill")]);
        observed.push((order.id, "terminal"));
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(());
        }
    }
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL"]
async fn restarted_live_loop_seeds_owned_inventory_without_replaying_old_callbacks() {
    let (admin, database) = recovery_test_database().await;
    let schema = format!("live_recovery_test_{}", uuid::Uuid::new_v4().simple());
    sqlx::query(sqlx::AssertSqlSafe(format!("CREATE SCHEMA {schema}")))
        .execute(&admin)
        .await
        .unwrap();
    let separator = if database.contains('?') { '&' } else { '?' };
    let url = format!("{database}{separator}options[search_path]={schema}");
    let pool = sqlx::PgPool::connect(&url).await.unwrap();
    let gateway = Arc::new(MockExecutionGateway::new());
    let registry = registry_with(gateway.clone(), Arc::new(SteadyFeed));
    let mut store = OrderStore::new(&url).await.unwrap();
    store
        .bind_spot_inventory("managed-lifecycle-recovery")
        .await
        .unwrap();
    let health = Arc::new(apexes_oms::KillSwitch::managed());
    let mut manager = OrderManager::new(store, &registry)
        .await
        .unwrap()
        .with_kill_switch(health.clone());
    manager.spot_inventory_fills().await.unwrap();
    health.begin_reconciliation();
    health.startup_ready();
    let old_scope = uuid::Uuid::new_v4();
    let old_order = manager
        .submit_correlated_order(
            callback_probe_intent(false),
            &HashMap::new(),
            &HashMap::new(),
            apexes_oms::IntentLink {
                run_scope: old_scope,
                intent_id: IntentId(1),
            },
        )
        .await
        .unwrap();
    let old_exchange = manager.open_orders()[&old_order].exchange_order_id.clone();
    let old_execution = ExchangeFill {
        exchange_trade_id: "old-recovery".into(),
        price: dec!(100),
        quantity: dec!(1),
        fee: dec!(0.01),
        fee_currency: Some("BTC".into()),
        filled_at: Utc::now() - chrono::Duration::seconds(1),
    };
    gateway.set_fills_for_order(old_order, vec![old_execution]);
    gateway.set_exchange_state(old_order, OrderStatus::Filled);
    // Lose the process after exchange execution but before local reconciliation.
    drop(manager);
    let mut store = OrderStore::new(&url).await.unwrap();
    store
        .bind_spot_inventory("managed-lifecycle-recovery")
        .await
        .unwrap();
    let health = Arc::new(apexes_oms::KillSwitch::managed());
    let mut manager = OrderManager::new(store, &registry)
        .await
        .unwrap()
        .with_kill_switch(health.clone());
    health.begin_reconciliation();
    let wallet = HashMap::from([
        (
            "BTC".into(),
            SpotWalletBalance {
                free: dec!(5.99),
                locked: dec!(0),
            },
        ),
        (
            "USDT".into(),
            SpotWalletBalance {
                free: dec!(99900),
                locked: dec!(0),
            },
        ),
    ]);
    let recovered = recover_live_state(&mut manager, &[AssetClass::Spot], async {
        Ok(ExchangeSnapshot {
            balances: wallet
                .iter()
                .map(|(asset, amount): (&String, &SpotWalletBalance)| {
                    (asset.clone(), amount.free + amount.locked)
                })
                .collect(),
            positions: HashMap::new(),
        })
    })
    .await
    .unwrap();
    assert_eq!(recovered.reconciled_orders, 1);
    let historical = manager.spot_inventory_fills().await.unwrap();
    assert_eq!(historical.len(), 1);
    assert_eq!(historical[0].order_id, old_order);
    let marker = manager.terminal_evidence(old_order).await.unwrap().unwrap();
    assert_eq!(
        manager
            .terminal_delivery_progress()
            .unwrap()
            .recovered_through,
        marker.sequence
    );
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
    let mut config = base_config();
    config.initial_positions = recover_spot_positions(
        &config.instruments,
        &historical,
        &wallet,
        !manager.open_orders().is_empty(),
    )
    .unwrap();
    config.initial_balances = recovered.snapshot.balances;
    config.ems_postgres_url = url.clone();
    config.kill_switch = Some(health.clone());
    config.initial_prices.insert("BTCUSDT".into(), dec!(100));
    let (updates, stream) = futures::channel::mpsc::unbounded();
    updates
        .unbounded_send(ExchangeUpdate {
            client_order_id: old_order,
            exchange_order_id: old_exchange,
            status: OrderStatus::Filled,
        })
        .unwrap();
    let driver_pool = pool.clone();
    let driver = tokio::spawn(async move {
        let next = wait_for_callback_order(&driver_pool, old_scope, false).await;
        publish_mock_fill(&gateway, &updates, next.0, next.1, "new-recovery");
        next.0
    });
    let observed = Arc::new(std::sync::Mutex::new(Vec::new()));
    let (stop, receiver) = oneshot::channel();
    let report = tokio::time::timeout(
        Duration::from_secs(12),
        run_live_trading(
            config,
            &registry,
            RecoveredProbe {
                submitted: false,
                observed: observed.clone(),
                stop: Some(stop),
            },
            manager,
            stream,
            receiver,
        ),
    )
    .await
    .unwrap()
    .unwrap();
    let next = driver.await.unwrap();
    assert_ne!(next, old_order);
    assert_eq!(
        *observed.lock().unwrap(),
        vec![(next, "fill"), (next, "terminal")]
    );
    assert_eq!(report.trades.len(), 1);
    assert_eq!(report.trades[0].order_id, next);
    assert!(!health.is_engaged(), "{:?}", health.reason());
    pool.close().await;
    sqlx::query(sqlx::AssertSqlSafe(format!("DROP SCHEMA {schema} CASCADE")))
        .execute(&admin)
        .await
        .unwrap();
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL"]
async fn restarted_reconciliation_never_infers_terminal_from_missing_exchange_order() {
    let (admin, database) = recovery_test_database().await;
    let schema = format!("live_recovery_test_{}", uuid::Uuid::new_v4().simple());
    sqlx::query(sqlx::AssertSqlSafe(format!("CREATE SCHEMA {schema}")))
        .execute(&admin)
        .await
        .unwrap();
    let separator = if database.contains('?') { '&' } else { '?' };
    let url = format!("{database}{separator}options[search_path]={schema}");
    let gateway = Arc::new(MockExecutionGateway::new());
    let registry = registry_with(gateway, Arc::new(SteadyFeed));
    let mut store = OrderStore::new(&url).await.unwrap();
    store
        .bind_spot_inventory("managed-lifecycle-absence")
        .await
        .unwrap();
    let health = Arc::new(apexes_oms::KillSwitch::managed());
    let mut manager = OrderManager::new(store, &registry)
        .await
        .unwrap()
        .with_kill_switch(health.clone());
    manager.spot_inventory_fills().await.unwrap();
    health.begin_reconciliation();
    health.startup_ready();
    let order = manager
        .submit_correlated_order(
            callback_probe_intent(false),
            &HashMap::new(),
            &HashMap::new(),
            apexes_oms::IntentLink {
                run_scope: uuid::Uuid::new_v4(),
                intent_id: IntentId(1),
            },
        )
        .await
        .unwrap();
    let exchange_id = manager.open_orders()[&order]
        .exchange_order_id
        .clone()
        .unwrap();
    drop(manager);

    // A new mock with no matching exchange record models an absent lookup,
    // not a definitive cancellation or other terminal observation.
    let gateway = Arc::new(MockExecutionGateway::new());
    let registry = registry_with(gateway.clone(), Arc::new(SteadyFeed));
    let mut store = OrderStore::new(&url).await.unwrap();
    store
        .bind_spot_inventory("managed-lifecycle-absence")
        .await
        .unwrap();
    let health = Arc::new(apexes_oms::KillSwitch::managed());
    let mut manager = OrderManager::new(store, &registry)
        .await
        .unwrap()
        .with_kill_switch(health.clone());
    health.begin_reconciliation();
    assert!(manager.spot_inventory_fills().await.unwrap().is_empty());
    let pool = sqlx::PgPool::connect(&url).await.unwrap();
    let initial_fill_progress = manager.fill_delivery_progress().unwrap();
    let initial_terminal_progress = manager.terminal_delivery_progress().unwrap();
    for _ in 0..2 {
        assert!(manager.reconcile().await.unwrap().is_empty());
        assert_eq!(manager.open_orders()[&order].status, OrderStatus::New);
        assert_eq!(
            manager.open_orders()[&order].exchange_order_id.as_deref(),
            Some(exchange_id.as_str())
        );
        assert!(manager.terminal_evidence(order).await.unwrap().is_none());
        let persisted: (String, Option<String>, Option<i64>) = sqlx::query_as(
            "SELECT status, exchange_order_id, terminal_delivery_seq FROM orders WHERE id=$1",
        )
        .bind(order.0)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(persisted.0, "New");
        assert_eq!(persisted.1.as_deref(), Some(exchange_id.as_str()));
        assert_eq!(persisted.2, None);
        assert_eq!(
            manager.fill_delivery_progress().unwrap(),
            initial_fill_progress
        );
        assert_eq!(
            manager.terminal_delivery_progress().unwrap(),
            initial_terminal_progress
        );
        assert!(health.is_engaged());
    }
    gateway.force_register_exchange_order(
        order,
        &exchange_id,
        OrderStatus::Cancelled,
        AssetClass::Spot,
    );
    let changed = manager.reconcile().await.unwrap();
    assert_eq!(changed, vec![(order, vec![])]);
    assert!(!manager.open_orders().contains_key(&order));
    let marker = manager.terminal_evidence(order).await.unwrap().unwrap();
    assert_eq!(marker.order.id, order);
    assert_eq!(marker.order.status, OrderStatus::Cancelled);
    assert_eq!(marker.required_fill_sequence, 0);
    assert_eq!(marker.intent_link.unwrap().intent_id, IntentId(1));
    assert!(manager.reconcile().await.unwrap().is_empty());
    let repeated = manager.terminal_evidence(order).await.unwrap().unwrap();
    assert_eq!(repeated.sequence, marker.sequence);
    assert_eq!(repeated.intent_link, marker.intent_link);
    assert_eq!(
        manager
            .terminal_delivery_progress()
            .unwrap()
            .notifications_returned_through,
        None
    );
    let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM fills WHERE order_id=$1")
        .bind(order.0)
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(count, 0);
    assert!(health.is_engaged());
    drop(manager);
    let mut store = OrderStore::new(&url).await.unwrap();
    store
        .bind_spot_inventory("managed-lifecycle-absence")
        .await
        .unwrap();
    let mut manager = OrderManager::new(store, &registry).await.unwrap();
    assert!(manager.spot_inventory_fills().await.unwrap().is_empty());
    assert!(manager.open_orders().is_empty());
    let recovered = manager.terminal_delivery_progress().unwrap();
    assert_eq!(recovered.recovered_through, marker.sequence);
    assert_eq!(recovered.notifications_returned_through, None);
    assert_eq!(recovered.staged_count, 0);
    assert!(manager.reconcile().await.unwrap().is_empty());
    drop(manager);
    pool.close().await;
    sqlx::query(sqlx::AssertSqlSafe(format!("DROP SCHEMA {schema} CASCADE")))
        .execute(&admin)
        .await
        .unwrap();
}

mod ems_dispatch;

/// Exercise the promoted handoff with the real bound PostgreSQL order
/// manager. Exchange order state and balances are deterministic fixtures.
#[tokio::test]
#[ignore = "requires isolated PostgreSQL"]
async fn promoted_handoff_reconciles_predecessor_fill_and_refuses_foreign_orders() {
    let (admin, database) = recovery_test_database().await;
    let schema = format!("live_recovery_test_{}", uuid::Uuid::new_v4().simple());
    sqlx::query(sqlx::AssertSqlSafe(format!("CREATE SCHEMA {schema}")))
        .execute(&admin)
        .await
        .unwrap();
    let separator = if database.contains('?') { '&' } else { '?' };
    let url = format!("{database}{separator}options[search_path]={schema}");
    let gateway = Arc::new(MockExecutionGateway::new());
    let registry = registry_with(gateway.clone(), Arc::new(SteadyFeed));
    let mut store = OrderStore::new(&url).await.unwrap();
    store
        .bind_spot_inventory("promoted-handoff-fixture")
        .await
        .unwrap();
    let gate = Arc::new(apexes_oms::KillSwitch::managed());
    let mut predecessor = OrderManager::new(store, &registry)
        .await
        .unwrap()
        .with_kill_switch(gate.clone());
    predecessor.spot_inventory_fills().await.unwrap();
    gate.begin_reconciliation();
    gate.startup_ready();
    let id = predecessor
        .submit_correlated_order(
            callback_probe_intent(false),
            &HashMap::new(),
            &HashMap::new(),
            apexes_oms::IntentLink {
                run_scope: uuid::Uuid::new_v4(),
                intent_id: IntentId(1),
            },
        )
        .await
        .unwrap();
    gateway.set_fills_for_order(
        id,
        vec![ExchangeFill {
            exchange_trade_id: "promotion-predecessor-fill".into(),
            price: dec!(100),
            quantity: dec!(1),
            fee: dec!(0.01),
            fee_currency: Some("BTC".into()),
            filled_at: Utc::now() - chrono::Duration::seconds(1),
        }],
    );
    gateway.set_exchange_state(id, OrderStatus::Filled);
    drop(predecessor);

    let config = base_config();
    let wallet = || {
        let at = Utc::now();
        apexes_core::SpotWalletSnapshot::new(
            at,
            at,
            [
                (
                    "BTC".into(),
                    apexes_core::SpotWalletBalance {
                        free: dec!(5.99),
                        locked: dec!(0),
                    },
                ),
                (
                    "USDT".into(),
                    apexes_core::SpotWalletBalance {
                        free: dec!(99900),
                        locked: dec!(0),
                    },
                ),
            ],
        )
        .unwrap()
    };
    for foreign in [1, 0] {
        gateway.set_shutdown_query_fixture(vec![AssetClass::Spot], false, foreign);
        let mut store = OrderStore::new(&url).await.unwrap();
        store
            .bind_spot_inventory("promoted-handoff-fixture")
            .await
            .unwrap();
        let gate = Arc::new(apexes_oms::KillSwitch::managed());
        assert!(
            gate.require_promotion_authority(std::time::Instant::now() + Duration::from_secs(60))
        );
        gate.begin_reconciliation();
        let mut manager = OrderManager::new(store, &registry)
            .await
            .unwrap()
            .with_kill_switch(gate.clone());
        let result = apexes_live_trading::recover_promoted_spot(
            &mut manager,
            &config.instruments,
            &gate,
            || std::future::ready(Ok(wallet())),
        )
        .await;
        if foreign != 0 {
            assert!(matches!(
                result,
                Err(apexes_live_trading::PromotionHandoffError::WorkingOrders)
            ));
            assert!(gate.is_engaged());
            assert!(manager.fill_delivery_progress().is_none());
        } else {
            let recovered = result.unwrap();
            assert_eq!(recovered.positions["BTCUSDT"].quantity, dec!(0.99));
            assert_eq!(recovered.balances["BTC"], dec!(5.99));
            let marker = manager.terminal_evidence(id).await.unwrap().unwrap();
            assert_eq!(
                manager
                    .terminal_delivery_progress()
                    .unwrap()
                    .recovered_through,
                marker.sequence
            );
            assert!(manager.open_orders().is_empty());
            assert!(gate.blocks_submissions());
        }
        drop(manager);
    }
    sqlx::query(sqlx::AssertSqlSafe(format!("DROP SCHEMA {schema} CASCADE")))
        .execute(&admin)
        .await
        .unwrap();
}

/// Use the real bound OMS and executor rather than injecting a synthetic
/// reservation map into the callback. Only the venue is mocked.
#[tokio::test]
#[ignore = "requires isolated PostgreSQL"]
async fn live_callback_direct_capital_uses_owned_oms_holds_and_refuses_unknown_parents() {
    use apexes_live_trading::order_executor_adapter::OrderManagerExecutor;
    use apexes_strategy::OrderExecutor;
    let (admin, database) = recovery_test_database().await;
    let schema = format!("live_recovery_test_{}", uuid::Uuid::new_v4().simple());
    sqlx::query(sqlx::AssertSqlSafe(format!("CREATE SCHEMA {schema}")))
        .execute(&admin)
        .await
        .unwrap();
    let separator = if database.contains('?') { '&' } else { '?' };
    let url = format!("{database}{separator}options[search_path]={schema}");
    let gateway = Arc::new(MockExecutionGateway::new());
    gateway.set_spot_free_quote(dec!(1000));
    gateway.set_spot_commission(dec!(0.001), None);
    let registry = registry_with(gateway.clone(), Arc::new(SteadyFeed));
    let instruments = base_config().instruments;
    let balances = HashMap::from([
        ("BTC".to_string(), dec!(0)),
        ("USDT".to_string(), dec!(1000)),
    ]);
    let mut store = OrderStore::new(&url).await.unwrap();
    store
        .bind_spot_inventory("direct-capital-qualification")
        .await
        .unwrap();
    let gate = Arc::new(apexes_oms::KillSwitch::managed());
    let mut manager = OrderManager::new(store, &registry)
        .await
        .unwrap()
        .with_kill_switch(gate.clone())
        .with_spot_scope(&instruments);
    assert!(
        manager
            .callback_local_capital(&instruments, &balances, &HashMap::new())
            .await
            .is_none()
    );
    manager.spot_inventory_fills().await.unwrap();
    gate.begin_reconciliation();
    assert!(
        manager
            .callback_local_capital(&instruments, &balances, &HashMap::new())
            .await
            .is_none()
    );
    gate.startup_ready();
    let manager = Arc::new(tokio::sync::Mutex::new(manager));
    let executor = OrderManagerExecutor::new(manager.clone());
    let empty = executor
        .callback_order_state(&instruments, &balances, &HashMap::new())
        .await;
    assert!(empty.open_orders.is_empty());
    let snapshot = empty.local_capital.unwrap();
    assert_eq!(
        snapshot.source(),
        apexes_strategy::CapitalSource::ManagedOmsSpotReservations
    );
    assert_eq!(snapshot.rows()["USDT"].reserved, dec!(0));
    // Compare the actual managed OMS projection with a separate
    // synthetic wallet observation. No venue reconciliation is implied.
    {
        use apexes_core::{SpotWalletBalance, SpotWalletSnapshot, Tick};
        use apexes_strategy::{InstrumentContext, StrategyContext};
        let now = Utc::now();
        let event = apexes_core::MarketEvent::Tick(Tick {
            symbol: instruments[0].symbol.clone(),
            venue: instruments[0].venue,
            timestamp: now,
            bid_price: dec!(99),
            ask_price: dec!(101),
            bid_size: dec!(1),
            ask_size: dec!(1),
        });
        let wallet = SpotWalletSnapshot::new(
            now,
            now,
            [
                (
                    "BTC".into(),
                    SpotWalletBalance {
                        free: dec!(0),
                        locked: dec!(0),
                    },
                ),
                (
                    "USDT".into(),
                    SpotWalletBalance {
                        free: dec!(999),
                        locked: dec!(0),
                    },
                ),
            ],
        )
        .unwrap();
        let rules = HashMap::new();
        let market = InstrumentContext::for_event(&event, &instruments, &rules)
            .unwrap()
            .with_spot_wallet(wallet.observation(&instruments[0], now), now);
        let ctx = StrategyContext {
            positions: &HashMap::new(),
            balances: &balances,
            open_orders: &empty.open_orders,
            open_parent_orders: &HashMap::new(),
            margin_status: &HashMap::new(),
            now,
            market: Some(market),
            book: None,
            depth_book: None,
            costs: None,
            capital: Some(snapshot),
            health: Some(gate.health_observation()),
        };
        let comparison = ctx.spot_capital_comparison(&event).unwrap();
        assert!(!comparison.amounts_match());
        assert_eq!(
            comparison.quote.difference,
            apexes_strategy::CapitalDifference::LocalExcess
        );
        assert_eq!(comparison.quote.absolute_difference, dec!(1));
    }

    let mut intent = callback_probe_intent(false);
    intent.order_type = OrderType::Limit;
    intent.price = Some(dec!(100));
    let id = manager
        .lock()
        .await
        .submit_order(intent, &HashMap::new(), &balances)
        .await
        .unwrap();
    let held = executor
        .callback_order_state(&instruments, &balances, &HashMap::new())
        .await;
    assert_eq!(held.open_orders.len(), 1);
    assert!(held.open_orders.contains_key(&id));
    let snapshot = held.local_capital.unwrap();
    assert_eq!(
        snapshot.source(),
        apexes_strategy::CapitalSource::ManagedOmsSpotReservations
    );
    let capital = snapshot.rows();
    assert_eq!(capital["USDT"].reserved, dec!(100.1));
    assert_eq!(capital["USDT"].unreserved, dec!(899.9));
    assert_eq!(capital["BTC"].reserved, dec!(0));
    let unknown = HashMap::from([(
        apexes_strategy::ParentOrderId(uuid::Uuid::new_v4()),
        apexes_strategy::ParentOrderStatus::Scheduling,
    )]);
    let parent = executor
        .callback_order_state(&instruments, &balances, &unknown)
        .await;
    assert!(parent.local_capital.is_none());
    // The lock timeout may serve the cached order, never cached capital.
    let guard = manager.lock().await;
    let busy = executor
        .callback_order_state(&instruments, &balances, &HashMap::new())
        .await;
    assert!(busy.open_orders.contains_key(&id));
    assert!(busy.local_capital.is_none());
    drop(guard);

    // A parent attempt invalidates the cached snapshot. A rejected
    // attempt must never create a phantom parent or a different hold.
    let _ = manager
        .lock()
        .await
        .reserve_ems_parent(uuid::Uuid::new_v4(), callback_probe_intent(false))
        .await;
    let after = executor
        .callback_order_state(&instruments, &balances, &HashMap::new())
        .await;
    if let Some(rows) = after.local_capital {
        assert_eq!(rows.rows()["USDT"].reserved, dec!(100.1));
    }
    gate.fault("synthetic local capital gate fault");
    assert!(
        executor
            .callback_order_state(&instruments, &balances, &HashMap::new())
            .await
            .local_capital
            .is_none()
    );
    drop(executor);
    drop(manager);
    sqlx::query(sqlx::AssertSqlSafe(format!("DROP SCHEMA {schema} CASCADE")))
        .execute(&admin)
        .await
        .unwrap();
}

/// A fresh owner with no venue orders must not inherit an orphaned
/// allocation, a pending scheduler dispatch, or an unlinked child.
#[tokio::test]
#[ignore = "requires isolated PostgreSQL"]
async fn promoted_handoff_refuses_unsettled_ems_journal_and_accepts_clean_history() {
    let (admin, database) = recovery_test_database().await;
    let schema = format!("live_recovery_test_{}", uuid::Uuid::new_v4().simple());
    sqlx::query(sqlx::AssertSqlSafe(format!("CREATE SCHEMA {schema}")))
        .execute(&admin)
        .await
        .unwrap();
    let separator = if database.contains('?') { '&' } else { '?' };
    let url = format!("{database}{separator}options[search_path]={schema}");
    let pool = sqlx::PgPool::connect(&url).await.unwrap();
    let gateway = Arc::new(MockExecutionGateway::new());
    gateway.set_shutdown_query_fixture(vec![AssetClass::Spot], false, 0);
    let registry = registry_with(gateway.clone(), Arc::new(SteadyFeed));
    let mut store = OrderStore::new(&url).await.unwrap();
    store
        .bind_spot_inventory("promotion-ems-journal-fixture")
        .await
        .unwrap();
    let mut manager = OrderManager::new(store, &registry).await.unwrap();
    assert!(manager.verify_promotion_orders_quiescent().await.unwrap());

    // Exact EMS fields used by production migrations. The fixture is
    // intentionally isolated and directly mutates crash-state predicates.
    for sql in [
        "CREATE TABLE parent_orders (
            id UUID PRIMARY KEY, symbol TEXT NOT NULL, venue TEXT NOT NULL,
            side TEXT NOT NULL, total_quantity NUMERIC NOT NULL,
            filled_quantity NUMERIC NOT NULL, status TEXT NOT NULL,
            dispatch_pending BOOLEAN NOT NULL DEFAULT FALSE,
            pending_dispatch_id UUID, pending_dispatch_quantity NUMERIC)",
        "CREATE TABLE parent_order_children (
            parent_order_id UUID NOT NULL REFERENCES parent_orders(id),
            child_order_id UUID NOT NULL, dispatch_id UUID, sequence_number INT NOT NULL,
            PRIMARY KEY(parent_order_id, child_order_id))",
    ] {
        sqlx::query(sql).execute(&pool).await.unwrap();
    }
    assert!(manager.verify_promotion_orders_quiescent().await.unwrap());

    let parent = uuid::Uuid::new_v4();
    sqlx::query(
        "INSERT INTO spot_parent_allocations
        (id,symbol,side,total_quantity,budget,spend_asset,receipt_asset,commission_rate,
         commission_at,reference_price)
        VALUES ($1,'BTCUSDT','Buy',2,201,'USDT','BTC',0.001,NOW(),100)",
    )
    .bind(parent)
    .execute(&pool)
    .await
    .unwrap();
    // A crash after allocation but before scheduler registration.
    assert!(!manager.verify_promotion_orders_quiescent().await.unwrap());
    sqlx::query("UPDATE spot_parent_allocations SET release_requested=TRUE WHERE id=$1")
        .bind(parent)
        .execute(&pool)
        .await
        .unwrap();
    assert!(
        !manager.verify_promotion_orders_quiescent().await.unwrap(),
        "released orphan still needs an audited repair"
    );
    sqlx::query(
        "INSERT INTO parent_orders
        (id,symbol,venue,side,total_quantity,filled_quantity,status)
        VALUES ($1,'BTCUSDT','Binance','Buy',2,0,'Scheduling')",
    )
    .bind(parent)
    .execute(&pool)
    .await
    .unwrap();
    assert!(!manager.verify_promotion_orders_quiescent().await.unwrap());
    sqlx::query("UPDATE parent_orders SET status='Cancelled' WHERE id=$1")
        .bind(parent)
        .execute(&pool)
        .await
        .unwrap();
    assert!(manager.verify_promotion_orders_quiescent().await.unwrap());

    // Terminal parent status alone is not proof of a completed dispatch.
    let dispatch = uuid::Uuid::new_v4();
    for (sql, clean) in [
        (
            "UPDATE parent_orders SET dispatch_pending=TRUE WHERE id=$1",
            false,
        ),
        (
            "UPDATE parent_orders SET dispatch_pending=FALSE WHERE id=$1",
            true,
        ),
        (
            "UPDATE parent_orders SET pending_dispatch_id=id WHERE id=$1",
            false,
        ),
        (
            "UPDATE parent_orders SET pending_dispatch_id=NULL WHERE id=$1",
            true,
        ),
        (
            "UPDATE parent_orders SET pending_dispatch_quantity=1 WHERE id=$1",
            false,
        ),
        (
            "UPDATE parent_orders SET pending_dispatch_quantity=NULL WHERE id=$1",
            true,
        ),
        (
            "UPDATE parent_orders SET status='Completed' WHERE id=$1",
            false,
        ),
        (
            "UPDATE parent_orders SET status='Cancelled' WHERE id=$1",
            true,
        ),
        (
            "UPDATE parent_orders SET total_quantity=3 WHERE id=$1",
            false,
        ),
        (
            "UPDATE parent_orders SET total_quantity=2 WHERE id=$1",
            true,
        ),
    ] {
        sqlx::query(sql).bind(parent).execute(&pool).await.unwrap();
        assert_eq!(
            manager.verify_promotion_orders_quiescent().await.unwrap(),
            clean,
            "{sql}"
        );
    }

    let child = uuid::Uuid::new_v4();
    sqlx::query(
        "INSERT INTO orders
        (id,exchange_order_id,symbol,venue,asset_class,side,order_type,quantity,price,
         filled_quantity,status,created_at,updated_at,submission_state,
         ems_parent_id,ems_dispatch_id,parent_allocation_id,
         reserved_spend_asset,reserved_receipt_asset,reserved_amount,
         parent_budget_settled,parent_consumed_quantity,parent_consumed_amount,
         parent_consumed_discount_amount)
        VALUES ($1,'fixture-child','BTCUSDT','Binance','Spot','Buy','Limit',1,100,
         0,'Cancelled',NOW(),NOW(),'Accepted',$2,$3,$2,'USDT','BTC',100.1,
         TRUE,1,0,0)",
    )
    .bind(child)
    .bind(parent)
    .bind(dispatch)
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query("UPDATE spot_parent_allocations SET allocated_quantity=1 WHERE id=$1")
        .bind(parent)
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("UPDATE parent_orders SET filled_quantity=1 WHERE id=$1")
        .bind(parent)
        .execute(&pool)
        .await
        .unwrap();
    assert!(
        !manager.verify_promotion_orders_quiescent().await.unwrap(),
        "unlinked accepted child must not be ignored"
    );
    sqlx::query(
        "INSERT INTO parent_order_children
        (parent_order_id,child_order_id,dispatch_id,sequence_number) VALUES ($1,$2,$3,0)",
    )
    .bind(parent)
    .bind(child)
    .bind(dispatch)
    .execute(&pool)
    .await
    .unwrap();
    assert!(manager.verify_promotion_orders_quiescent().await.unwrap());

    for (sql, clean) in [
        (
            "UPDATE orders SET parent_budget_settled=FALSE,parent_consumed_quantity=NULL,parent_consumed_amount=NULL,parent_consumed_discount_amount=NULL WHERE id=$1",
            false,
        ),
        (
            "UPDATE orders SET parent_budget_settled=TRUE,parent_consumed_quantity=1,parent_consumed_amount=0,parent_consumed_discount_amount=0 WHERE id=$1",
            true,
        ),
        (
            "UPDATE orders SET parent_consumed_discount_amount=0.01 WHERE id=$1",
            false,
        ),
        (
            "UPDATE orders SET parent_consumed_discount_amount=0 WHERE id=$1",
            true,
        ),
        (
            "UPDATE orders SET submission_state='Uncertain' WHERE id=$1",
            false,
        ),
        (
            "UPDATE orders SET submission_state='Accepted' WHERE id=$1",
            true,
        ),
        (
            "UPDATE orders SET reservation_breached=TRUE WHERE id=$1",
            false,
        ),
        (
            "UPDATE orders SET reservation_breached=FALSE WHERE id=$1",
            true,
        ),
        (
            "UPDATE orders SET reserved_receipt_asset='ETH' WHERE id=$1",
            false,
        ),
        (
            "UPDATE orders SET reserved_receipt_asset='BTC' WHERE id=$1",
            true,
        ),
    ] {
        sqlx::query(sql).bind(child).execute(&pool).await.unwrap();
        assert_eq!(
            manager.verify_promotion_orders_quiescent().await.unwrap(),
            clean,
            "{sql}"
        );
    }
    sqlx::query("UPDATE spot_parent_allocations SET allocated_amount=0.0000000001 WHERE id=$1")
        .bind(parent)
        .execute(&pool)
        .await
        .unwrap();
    assert!(!manager.verify_promotion_orders_quiescent().await.unwrap());
    sqlx::query("UPDATE spot_parent_allocations SET allocated_amount=0 WHERE id=$1")
        .bind(parent)
        .execute(&pool)
        .await
        .unwrap();
    for (sql, clean) in [
        (
            "UPDATE parent_order_children SET sequence_number=1 WHERE child_order_id=$1",
            false,
        ),
        (
            "UPDATE parent_order_children SET sequence_number=0 WHERE child_order_id=$1",
            true,
        ),
        (
            "UPDATE parent_order_children SET dispatch_id=NULL WHERE child_order_id=$1",
            false,
        ),
    ] {
        sqlx::query(sql).bind(child).execute(&pool).await.unwrap();
        assert_eq!(
            manager.verify_promotion_orders_quiescent().await.unwrap(),
            clean,
            "{sql}"
        );
    }
    sqlx::query("UPDATE parent_order_children SET dispatch_id=$2 WHERE child_order_id=$1")
        .bind(child)
        .bind(dispatch)
        .execute(&pool)
        .await
        .unwrap();
    assert!(manager.verify_promotion_orders_quiescent().await.unwrap());

    // The actual child fill and quote commission determine settled spend.
    // Coordinated edits of the allocation and child settlement must not
    // produce a positive predicate without matching fill evidence.
    let fill = uuid::Uuid::new_v4();
    sqlx::query(
        "INSERT INTO fills
        (id,order_id,exchange_trade_id,symbol,venue,side,price,quantity,fee,fee_currency,filled_at)
        VALUES ($1,$2,'fixture-fill','BTCUSDT','Binance','Buy',100,0.25,0.025,'USDT',NOW())",
    )
    .bind(fill)
    .bind(child)
    .execute(&pool)
    .await
    .unwrap();
    assert!(!manager.verify_promotion_orders_quiescent().await.unwrap());
    sqlx::query("UPDATE orders SET filled_quantity=0.25,parent_consumed_amount=25 WHERE id=$1")
        .bind(child)
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("UPDATE spot_parent_allocations SET allocated_amount=25 WHERE id=$1")
        .bind(parent)
        .execute(&pool)
        .await
        .unwrap();
    assert!(!manager.verify_promotion_orders_quiescent().await.unwrap());
    sqlx::query("UPDATE orders SET parent_consumed_amount=25.025 WHERE id=$1")
        .bind(child)
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("UPDATE spot_parent_allocations SET allocated_amount=25.025 WHERE id=$1")
        .bind(parent)
        .execute(&pool)
        .await
        .unwrap();
    assert!(manager.verify_promotion_orders_quiescent().await.unwrap());
    sqlx::query("UPDATE parent_orders SET filled_quantity=0 WHERE id=$1")
        .bind(parent)
        .execute(&pool)
        .await
        .unwrap();
    assert!(!manager.verify_promotion_orders_quiescent().await.unwrap());
    sqlx::query("UPDATE parent_orders SET filled_quantity=1 WHERE id=$1")
        .bind(parent)
        .execute(&pool)
        .await
        .unwrap();
    assert!(manager.verify_promotion_orders_quiescent().await.unwrap());

    // A competing writer must not produce a positive read from a stale
    // MVCC snapshot while mutating the same journal.
    let mut writer = pool.begin().await.unwrap();
    sqlx::query("UPDATE parent_orders SET status='Scheduling' WHERE id=$1")
        .bind(parent)
        .execute(&mut *writer)
        .await
        .unwrap();
    assert!(manager.verify_promotion_orders_quiescent().await.is_err());
    writer.rollback().await.unwrap();
    assert!(manager.verify_promotion_orders_quiescent().await.unwrap());

    // Half-installed EMS schema is unavailable rather than direct-only.
    sqlx::query("DROP TABLE parent_order_children")
        .execute(&pool)
        .await
        .unwrap();
    assert!(manager.verify_promotion_orders_quiescent().await.is_err());

    drop(manager);
    pool.close().await;
    sqlx::query(sqlx::AssertSqlSafe(format!("DROP SCHEMA {schema} CASCADE")))
        .execute(&admin)
        .await
        .unwrap();
}

/// The old prefix comparison would miss this terminal-only modification:
/// identical fills, empty venue and local orders, identical maxima.
#[tokio::test]
#[ignore = "requires isolated PostgreSQL"]
async fn promoted_handoff_refuses_terminal_metadata_change_between_wallets() {
    let (admin, database) = recovery_test_database().await;
    let schema = format!("live_recovery_test_{}", uuid::Uuid::new_v4().simple());
    sqlx::query(sqlx::AssertSqlSafe(format!("CREATE SCHEMA {schema}")))
        .execute(&admin)
        .await
        .unwrap();
    let separator = if database.contains('?') { '&' } else { '?' };
    let url = format!("{database}{separator}options[search_path]={schema}");
    let pool = sqlx::PgPool::connect(&url).await.unwrap();
    let gateway = Arc::new(MockExecutionGateway::new());
    gateway.set_shutdown_query_fixture(vec![AssetClass::Spot], false, 0);
    let registry = registry_with(gateway.clone(), Arc::new(SteadyFeed));
    let mut store = OrderStore::new(&url).await.unwrap();
    store
        .bind_spot_inventory("promotion-witness-handoff")
        .await
        .unwrap();
    let id = uuid::Uuid::new_v4();
    sqlx::query("INSERT INTO orders(id,exchange_order_id,symbol,venue,asset_class,side,order_type,
        quantity,price,filled_quantity,status,created_at,updated_at,submission_state,terminal_delivery_seq)
        VALUES($1,'old-terminal','BTCUSDT','Binance','Spot','Buy','Limit',1,100,0,'Cancelled',NOW(),NOW(),'Accepted',10)")
        .bind(id).execute(&pool).await.unwrap();
    let gate = Arc::new(apexes_oms::KillSwitch::managed());
    assert!(gate.require_promotion_authority(std::time::Instant::now() + Duration::from_secs(60)));
    gate.begin_reconciliation();
    let mut manager = OrderManager::new(store, &registry)
        .await
        .unwrap()
        .with_kill_switch(gate.clone());
    let instruments = base_config().instruments;
    let mut calls = 0;
    let result =
        apexes_live_trading::recover_promoted_spot(&mut manager, &instruments, &gate, || {
            calls += 1;
            let change = calls == 2;
            let pool = pool.clone();
            async move {
                if change {
                    sqlx::query("UPDATE orders SET price=101 WHERE id=$1")
                        .bind(id)
                        .execute(&pool)
                        .await
                        .unwrap();
                }
                let at = Utc::now();
                Ok(apexes_core::SpotWalletSnapshot::new(
                    at,
                    at,
                    [
                        (
                            "BTC".into(),
                            apexes_core::SpotWalletBalance {
                                free: dec!(0),
                                locked: dec!(0),
                            },
                        ),
                        (
                            "USDT".into(),
                            apexes_core::SpotWalletBalance {
                                free: dec!(1000),
                                locked: dec!(0),
                            },
                        ),
                    ],
                )
                .unwrap())
            }
        })
        .await;
    assert_eq!(calls, 2);
    assert!(matches!(
        result,
        Err(apexes_live_trading::PromotionHandoffError::BaselineChanged)
    ));
    assert!(gate.is_engaged() && gate.blocks_submissions());
    assert_eq!(
        manager
            .terminal_delivery_progress()
            .unwrap()
            .recovered_through,
        10
    );
    drop(manager);
    pool.close().await;
    sqlx::query(sqlx::AssertSqlSafe(format!("DROP SCHEMA {schema} CASCADE")))
        .execute(&admin)
        .await
        .unwrap();
}
