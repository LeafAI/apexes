//! F04.04: atomic strategy/OMS/EMS callback boundary qualification.
//! PostgreSQL, PostgresEms and the managed live runner are real; the
//! exchange and market transport are deterministic mocks.
use super::*;
use apexes_live_trading::{
    run_live_trading_with_observation_capture_on_stop, run_live_trading_with_startup,
};
use apexes_strategy::{
    ExecutionAlgoSpec, FillOutcome, OrderRouting, ParentOutcome, ParentOutcomeKind, ParentPhase,
    TerminalKind, TerminalOutcome,
};
use sha2::Digest;

struct EmsBoundaryProbe {
    value: u64,
    submitted: bool,
    parent: Option<apexes_strategy::ParentOrderId>,
    parent_completed: bool,
    fill_seen: bool,
    terminal_seen: bool,
    stop: Option<oneshot::Sender<()>>,
    callback_count: Option<Arc<std::sync::atomic::AtomicUsize>>,
    market_trade_count: Option<Arc<std::sync::atomic::AtomicUsize>>,
    config_digest: Option<String>,
    source_digest: Option<String>,
}

impl EmsBoundaryProbe {
    fn new(stop: Option<oneshot::Sender<()>>) -> Self {
        Self {
            value: 0,
            submitted: false,
            parent: None,
            parent_completed: false,
            fill_seen: false,
            terminal_seen: false,
            stop,
            callback_count: None,
            market_trade_count: None,
            config_digest: None,
            source_digest: None,
        }
    }

    fn with_pinned_digests(mut self, config_sha256: String, source_sha256: String) -> Self {
        self.config_digest = Some(config_sha256);
        self.source_digest = Some(source_sha256);
        self
    }

    fn with_callback_counter(mut self, counter: Arc<std::sync::atomic::AtomicUsize>) -> Self {
        self.callback_count = Some(counter);
        self
    }

    fn with_market_trade_counter(mut self, counter: Arc<std::sync::atomic::AtomicUsize>) -> Self {
        self.market_trade_count = Some(counter);
        self
    }

    fn record_callback(&self) {
        if let Some(counter) = &self.callback_count {
            counter.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
    }

    fn stop_when_complete(&mut self) {
        if self.parent_completed
            && self.terminal_seen
            && let Some(stop) = self.stop.take()
        {
            let _ = stop.send(());
        }
    }
}

impl Strategy for EmsBoundaryProbe {
    fn on_market_event(&mut self, event: &MarketEvent, _: &StrategyContext) -> Vec<OrderIntent> {
        if matches!(event, MarketEvent::Trade(_))
            && let Some(counter) = &self.market_trade_count
        {
            counter.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
        if self.submitted || !matches!(event, MarketEvent::Trade(_)) {
            return Vec::new();
        }
        self.submitted = true;
        vec![OrderIntent {
            reduce_only: false,
            symbol: "BTCUSDT".into(),
            venue: Venue::Binance,
            asset_class: AssetClass::Spot,
            side: Side::Buy,
            order_type: OrderType::Market,
            quantity: dec!(1),
            price: None,
            stop_price: None,
            execution_algo: Some(ExecutionAlgoSpec::Twap {
                duration: Duration::from_millis(50),
                slices: 1,
            }),
            routing: OrderRouting::Fixed,
            leverage: None,
            margin_mode: None,
        }]
    }

    fn on_parent_outcome(&mut self, outcome: &ParentOutcome<'_>) {
        self.record_callback();
        match outcome.kind {
            ParentOutcomeKind::Submitted { id, .. } => {
                assert!(self.parent.replace(id).is_none());
                self.value += 10;
            }
            ParentOutcomeKind::StatusChanged {
                id,
                current: ParentPhase::Completed,
                ..
            } => {
                assert_eq!(self.parent, Some(id));
                self.parent_completed = true;
                self.value += 100;
                self.stop_when_complete();
            }
            ParentOutcomeKind::StatusChanged { id, .. } | ParentOutcomeKind::Unavailable { id } => {
                assert_eq!(self.parent, Some(id));
                panic!("unexpected non-completed EMS parent outcome: {outcome:?}");
            }
            ParentOutcomeKind::SubmissionFailed { .. } => {
                panic!("EMS parent submission failed: {outcome:?}");
            }
        }
    }

    fn on_fill(&mut self, outcome: &FillOutcome<'_>) {
        self.record_callback();
        assert_eq!(outcome.intent_id, Some(apexes_strategy::IntentId(1)));
        assert_eq!(outcome.parent_id, self.parent);
        assert_eq!(outcome.fill.quantity, dec!(1));
        assert!(
            !self.fill_seen,
            "one child execution must be delivered once"
        );
        self.fill_seen = true;
        self.value += 1_000;
    }

    fn on_order_terminal(&mut self, outcome: &TerminalOutcome<'_>) {
        self.record_callback();
        let TerminalKind::Live {
            order,
            status,
            parent_id,
            dispatch_id,
        } = outcome.kind
        else {
            panic!("expected EMS child live terminal: {outcome:?}");
        };
        assert_eq!(status, apexes_strategy::LiveTerminalStatus::Filled);
        assert_eq!(outcome.intent_id, Some(apexes_strategy::IntentId(1)));
        assert_eq!(parent_id, self.parent);
        assert!(dispatch_id.is_some());
        assert!(
            self.fill_seen,
            "fill callback must return before terminal callback"
        );
        assert_eq!(order.filled_quantity, dec!(1));
        assert!(
            !self.terminal_seen,
            "child terminal callback must be unique"
        );
        self.terminal_seen = true;
        self.value += 10_000;
        self.stop_when_complete();
    }

    fn checkpoint_schema_version(&self) -> Option<u32> {
        Some(1)
    }

    fn checkpoint_config_sha256(&self) -> Option<&str> {
        self.config_digest.as_deref()
    }

    fn checkpoint_source_sha256(&self) -> Option<&str> {
        self.source_digest.as_deref()
    }

    fn checkpoint_payload(&self) -> Result<String, CheckpointError> {
        Ok(self.value.to_string())
    }

    fn restore_checkpoint(&mut self, state: &ValidatedState<'_>) -> Result<(), CheckpointError> {
        self.value = state
            .payload()
            .parse()
            .map_err(|_| CheckpointError::Payload)?;
        // The opening seed is 42; a coherent checkpoint after all callback
        // effects has a larger value and must not resubmit that parent.
        self.submitted = self.value > 42;
        Ok(())
    }
}

async fn wait_for_linked_ems_child(
    pool: &sqlx::PgPool,
) -> (OrderId, String, rust_decimal::Decimal) {
    tokio::time::timeout(Duration::from_secs(12), async {
        loop {
            let schema_ready: bool =
                sqlx::query_scalar("SELECT to_regclass('parent_order_children') IS NOT NULL")
                    .fetch_one(pool)
                    .await
                    .unwrap();
            if !schema_ready {
                tokio::time::sleep(Duration::from_millis(10)).await;
                continue;
            }
            let row: Option<(uuid::Uuid, Option<String>, rust_decimal::Decimal)> = sqlx::query_as(
                "SELECT o.id,o.exchange_order_id,o.quantity
                 FROM parent_order_children c JOIN orders o ON o.id=c.child_order_id
                 WHERE o.submission_state='Accepted' AND o.exchange_order_id IS NOT NULL
                 ORDER BY o.created_at LIMIT 1",
            )
            .fetch_optional(pool)
            .await
            .unwrap();
            if let Some((id, Some(exchange), quantity)) = row {
                break (OrderId(id), exchange, quantity);
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("TWAP child must be durably linked and exchange-identified")
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL"]
async fn completed_ems_parent_callbacks_and_child_journal_commit_as_one_boundary() {
    let fixture = Fixture::new().await;
    let selection = fixture.seed().await;
    let previous = selection.receipt().clone();
    let gateway = Arc::new(MockExecutionGateway::new());
    let runner_registry = registry_with(gateway.clone(), Arc::new(SteadyFeed));
    let risk_limits = apexes_risk::RiskLimits {
        max_daily_trade_count: Some(1),
        ..Default::default()
    };
    let make_risk_checker = || {
        Arc::new(
            apexes_risk::CompositeRiskChecker::new().with_pre_trade_check(Box::new(
                apexes_risk::LimitChecker::new(risk_limits.clone()),
            )),
        )
    };
    let initial_risk_checker = make_risk_checker();
    runner_registry
        .register::<Arc<apexes_risk::CompositeRiskChecker>, ()>((), initial_risk_checker.clone())
        .unwrap();
    let market_config = apexes_risk::MarketConditionConfig {
        volatility_threshold: dec!(1000000),
        jump_threshold_pct: dec!(0.50),
        sensitivity: dec!(1),
        volatility_window: 3,
        price_source: apexes_risk::PriceSource::Trade,
        account_equity_volatility_threshold: None,
        include_spot: true,
    };
    let (manager, mut config, health) = fixture.manager(&runner_registry).await;
    config.reconcile_interval = Duration::from_millis(25);
    config.kill_switch = Some(health.clone());
    config.market_condition_config = Some(market_config.clone());

    let (updates, stream) = futures::channel::mpsc::unbounded();
    let pool = sqlx::PgPool::connect(&fixture.url).await.unwrap();
    let driver_pool = pool.clone();
    let driver_gateway = gateway.clone();
    let driver = tokio::spawn(async move {
        let (child, exchange_id, quantity) = wait_for_linked_ems_child(&driver_pool).await;
        assert_eq!(quantity, dec!(1));
        driver_gateway.set_fills_for_order(
            child,
            vec![ExchangeFill {
                exchange_trade_id: "atomic-ems-checkpoint-fill".into(),
                price: dec!(100),
                quantity,
                fee: dec!(0),
                fee_currency: None,
                filled_at: Utc::now(),
            }],
        );
        driver_gateway.set_exchange_state(child, OrderStatus::Filled);
        updates
            .unbounded_send(ExchangeUpdate {
                client_order_id: child,
                exchange_order_id: Some(exchange_id),
                status: OrderStatus::Filled,
            })
            .unwrap();
        child
    });

    let initial_callback_count = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let (stop, receiver) = oneshot::channel();
    let run_result = tokio::time::timeout(
        Duration::from_secs(30),
        run_live_trading_with_observation_capture_on_stop(
            config,
            &runner_registry,
            StrategyStartup::Restore {
                active: EmsBoundaryProbe::new(None),
                candidate: EmsBoundaryProbe::new(Some(stop))
                    .with_callback_counter(initial_callback_count.clone()),
                selection: Box::new(selection),
            },
            manager,
            stream,
            receiver,
        ),
    )
    .await
    .expect("EMS stop checkpoint runner must complete");
    let (report, receipt, captured) = match run_result {
        Ok(value) => value,
        Err(error) => {
            let parents: Vec<serde_json::Value> =
                sqlx::query_scalar("SELECT to_jsonb(t) FROM parent_orders t ORDER BY id")
                    .fetch_all(&pool)
                    .await
                    .unwrap();
            let links: Vec<serde_json::Value> = sqlx::query_scalar(
                "SELECT to_jsonb(t) FROM parent_order_children t ORDER BY parent_order_id,sequence_number",
            )
            .fetch_all(&pool)
            .await
            .unwrap();
            let allocations: Vec<serde_json::Value> =
                sqlx::query_scalar("SELECT to_jsonb(t) FROM spot_parent_allocations t ORDER BY id")
                    .fetch_all(&pool)
                    .await
                    .unwrap();
            let orders: Vec<serde_json::Value> =
                sqlx::query_scalar("SELECT to_jsonb(t) FROM orders t ORDER BY id")
                    .fetch_all(&pool)
                    .await
                    .unwrap();
            panic!(
                "stop publication failed: {error:?}; parents={parents:#?}; links={links:#?}; allocations={allocations:#?}; orders={orders:#?}"
            );
        }
    };
    let child = driver.await.unwrap();
    assert_eq!(
        initial_callback_count.load(std::sync::atomic::Ordering::Relaxed),
        4
    );
    assert!(
        receipt.capture_sha256.is_some(),
        "the returned coherent receipt must commit the observation capture digest",
    );
    let captured_ledger = captured.ledger.as_ref().expect("actual ledger capture");
    assert_eq!(captured_ledger.positions.len(), 1);
    assert_eq!(captured_ledger.positions[0].quantity, dec!(1));
    assert_eq!(
        captured_ledger.balances,
        vec![("BTC".into(), dec!(1)), ("USDT".into(), dec!(99900))]
    );

    assert_eq!(report.trades.len(), 1);
    assert_eq!(report.trades[0].order_id, child);
    assert_eq!(receipt.version, 2);
    let ems_receipt = receipt.ems.as_ref().expect("EMS witness must be retained");
    assert_eq!(
        (
            ems_receipt.parent_count,
            ems_receipt.child_count,
            ems_receipt.allocation_count,
        ),
        (1, 1, 1)
    );
    assert_eq!(ems_receipt.parent_callbacks.len(), 1);
    assert_eq!(ems_receipt.parent_callbacks[0].intent_ordinal, 1);
    assert_eq!(ems_receipt.parent_callbacks[0].phase, "completed");
    let predecessor =
        RecoverySelection::new(OWNER_SHA256.into(), previous.clone(), HashMap::new()).unwrap();
    let coherent_selection =
        apexes_live_trading::CoherentRecoverySelection::new(predecessor, receipt.clone())
            .expect("v2 EMS boundary must be independently selectable");
    assert_eq!(coherent_selection.receipt(), &receipt);
    let directory =
        std::env::temp_dir().join(format!("apexes-ems-v2-selection-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir(&directory).unwrap();
    let selected_path = directory.join("selected.json");
    coherent_selection.write_new(&selected_path).unwrap();
    let reopened = apexes_live_trading::CoherentRecoverySelection::read(&selected_path).unwrap();
    assert_eq!(reopened.receipt(), &receipt);
    let mut malformed: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&selected_path).unwrap()).unwrap();
    malformed["boundary"]["ems"]["parent_callbacks"][0]["phase"] = serde_json::json!("scheduling");
    let malformed_path = directory.join("malformed.json");
    std::fs::write(&malformed_path, serde_json::to_vec(&malformed).unwrap()).unwrap();
    assert!(apexes_live_trading::CoherentRecoverySelection::read(&malformed_path).is_err());
    std::fs::remove_dir_all(directory).unwrap();
    let parent =
        uuid::Uuid::parse_str(&ems_receipt.parent_callbacks[0].parent_id.to_string()).unwrap();
    let parent_row: (String, rust_decimal::Decimal, bool, Option<uuid::Uuid>, Option<rust_decimal::Decimal>) = sqlx::query_as(
        "SELECT status,filled_quantity,dispatch_pending,pending_dispatch_id,pending_dispatch_quantity FROM parent_orders WHERE id=$1",
    )
    .bind(parent)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(parent_row.0, "Completed");
    assert_eq!(parent_row.1, dec!(1));
    assert_eq!(
        (parent_row.2, parent_row.3, parent_row.4),
        (false, None, None)
    );
    let links: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM parent_order_children WHERE parent_order_id=$1 AND child_order_id=$2",
    )
    .bind(parent)
    .bind(child.0)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(links, 1);

    let mut verifier = fixture.store().await;
    let snapshot = verifier
        .inspect_coherent_recovery(&previous, &receipt, OWNER_SHA256, &fixture.url)
        .await
        .expect("v2 inspection must include the verified EMS journal boundary");
    let opening_capture =
        apexes_backtest::observation_receipt::CapturedObservations::decode_durable(
            snapshot
                .capture
                .as_deref()
                .expect("coherent boundary retains its capture"),
            previous.cursor,
            receipt.checkpoint.cursor,
        )
        .expect("the selected capture must be independently readable");
    let retained_risk = opening_capture
        .registered_risk
        .clone()
        .expect("the original risk registrations are captured");
    let retained_market = opening_capture
        .market_monitor
        .clone()
        .expect("the separate market-condition monitor is captured");
    assert!(matches!(
        retained_risk.pre_trade.first(),
        Some(apexes_risk::RegisteredRiskState::Limits(state)) if state.trade_count == 1
    ));
    assert!(
        !retained_market.symbols.is_empty(),
        "the first execution must retain market-condition warm-up samples"
    );
    assert!(
        snapshot.capture.is_some(),
        "the selected durable snapshot must retain the committed observation capture",
    );
    assert!(
        verifier
            .inspect_coherent_startup_claim(&previous, &receipt, OWNER_SHA256)
            .await
            .unwrap()
            .is_none()
    );
    let mut wrong_predecessor = previous.clone();
    wrong_predecessor.envelope_sha256 = "0".repeat(64);
    assert!(matches!(
        verifier
            .claim_coherent_recovery_startup(
                &wrong_predecessor,
                &receipt,
                OWNER_SHA256,
                &fixture.url
            )
            .await,
        Err(apexes_oms::CheckpointStoreError::Conflict)
    ));
    assert!(matches!(
        verifier
            .claim_coherent_recovery_startup(
                &previous,
                &receipt,
                "f".repeat(64).as_str(),
                &fixture.url
            )
            .await,
        Err(apexes_oms::CheckpointStoreError::Owner)
    ));
    assert!(matches!(
        verifier
            .claim_coherent_recovery_startup(
                &previous,
                &receipt,
                OWNER_SHA256,
                "postgres://wrong-database"
            )
            .await,
        Err(apexes_oms::CheckpointStoreError::DatabaseScope)
    ));
    sqlx::query("UPDATE parent_orders SET failure_reason='pre-claim mutation' WHERE id=$1")
        .bind(parent)
        .execute(&pool)
        .await
        .unwrap();
    assert!(
        verifier
            .claim_coherent_recovery_startup(&previous, &receipt, OWNER_SHA256, &fixture.url)
            .await
            .is_err()
    );
    let claim_count: i64 =
        sqlx::query_scalar("SELECT count(*) FROM strategy_coherent_startup_claim")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(
        claim_count, 0,
        "a rejected journal must not consume startup"
    );
    sqlx::query("UPDATE parent_orders SET failure_reason=NULL WHERE id=$1")
        .bind(parent)
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("UPDATE parent_order_children SET sequence_number=sequence_number+7 WHERE parent_order_id=$1 AND child_order_id=$2")
        .bind(parent).bind(child.0).execute(&pool).await.unwrap();
    assert!(
        verifier
            .claim_coherent_recovery_startup(&previous, &receipt, OWNER_SHA256, &fixture.url)
            .await
            .is_err()
    );
    sqlx::query("UPDATE parent_order_children SET sequence_number=sequence_number-7 WHERE parent_order_id=$1 AND child_order_id=$2")
        .bind(parent).bind(child.0).execute(&pool).await.unwrap();
    sqlx::query(
        "UPDATE spot_parent_allocations SET release_requested=NOT release_requested WHERE id=$1",
    )
    .bind(parent)
    .execute(&pool)
    .await
    .unwrap();
    assert!(
        verifier
            .claim_coherent_recovery_startup(&previous, &receipt, OWNER_SHA256, &fixture.url)
            .await
            .is_err()
    );
    sqlx::query(
        "UPDATE spot_parent_allocations SET release_requested=NOT release_requested WHERE id=$1",
    )
    .bind(parent)
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query("UPDATE orders SET updated_at=updated_at+interval '1 second' WHERE id=$1")
        .bind(child.0)
        .execute(&pool)
        .await
        .unwrap();
    assert!(
        verifier
            .claim_coherent_recovery_startup(&previous, &receipt, OWNER_SHA256, &fixture.url)
            .await
            .is_err()
    );
    sqlx::query("UPDATE orders SET updated_at=updated_at-interval '1 second' WHERE id=$1")
        .bind(child.0)
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("UPDATE fills SET fee=fee+0.0001 WHERE order_id=$1")
        .bind(child.0)
        .execute(&pool)
        .await
        .unwrap();
    assert!(
        verifier
            .claim_coherent_recovery_startup(&previous, &receipt, OWNER_SHA256, &fixture.url)
            .await
            .is_err()
    );
    sqlx::query("UPDATE fills SET fee=fee-0.0001 WHERE order_id=$1")
        .bind(child.0)
        .execute(&pool)
        .await
        .unwrap();
    let claim_count: i64 =
        sqlx::query_scalar("SELECT count(*) FROM strategy_coherent_startup_claim")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(
        claim_count, 0,
        "every rejected OMS/EMS witness must roll back the claim"
    );
    let mut bad_digest = receipt.clone();
    bad_digest.journal_sha256 = "0".repeat(64);
    assert!(
        verifier
            .claim_coherent_recovery_startup(&previous, &bad_digest, OWNER_SHA256, &fixture.url)
            .await
            .is_err()
    );
    let mut bad_version = receipt.clone();
    bad_version.version = 1;
    assert!(matches!(
        verifier
            .claim_coherent_recovery_startup(&previous, &bad_version, OWNER_SHA256, &fixture.url)
            .await,
        Err(apexes_oms::CheckpointStoreError::Boundary)
    ));
    drop(verifier);
    let bad_registry = registry_with(
        Arc::new(MockExecutionGateway::new()),
        Arc::new(MockMarketDataProvider {
            events: vec![],
            keep_open: true,
        }),
    );
    let wrong_limits = apexes_risk::RiskLimits {
        max_daily_trade_count: Some(2),
        ..Default::default()
    };
    let wrong_checker = Arc::new(
        apexes_risk::CompositeRiskChecker::new()
            .with_pre_trade_check(Box::new(apexes_risk::LimitChecker::new(wrong_limits))),
    );
    bad_registry
        .register::<Arc<apexes_risk::CompositeRiskChecker>, ()>((), wrong_checker)
        .unwrap();
    let bad_health = Arc::new(apexes_oms::KillSwitch::managed());
    let mut bad_config = base_config();
    bad_config.ems_postgres_url = fixture.url.clone();
    bad_config.kill_switch = Some(bad_health.clone());
    bad_config.market_condition_config = Some(market_config.clone());
    let mut bad_manager = OrderManager::new(fixture.store().await, &bad_registry)
        .await
        .unwrap()
        .with_kill_switch(bad_health.clone())
        .with_spot_scope(&bad_config.instruments);
    bad_health.begin_reconciliation();
    recover_live_state(&mut bad_manager, &[AssetClass::Spot], async {
        Ok(ExchangeSnapshot::default())
    })
    .await
    .unwrap();
    assert_eq!(bad_manager.spot_inventory_fills().await.unwrap().len(), 1);
    let mut stale_watermark = receipt.clone();
    stale_watermark.fill_sequence += 1;
    assert!(matches!(
        bad_manager
            .claim_coherent_strategy_startup(
                &previous,
                &stale_watermark,
                OWNER_SHA256,
                &fixture.url
            )
            .await,
        Err(apexes_oms::CheckpointStoreError::StartupPhase)
    ));
    drop(bad_manager);
    let mismatch_health = Arc::new(apexes_oms::KillSwitch::managed());
    let mut mismatched_config = base_config();
    mismatched_config.ems_postgres_url = fixture.url.clone();
    mismatched_config.kill_switch = Some(mismatch_health.clone());
    mismatched_config.market_condition_config = Some(market_config.clone());
    mismatched_config.initial_balances =
        HashMap::from([("BTC".into(), dec!(1)), ("USDT".into(), dec!(99900))]);
    mismatched_config.initial_positions = HashMap::from([(
        "BTCUSDT".into(),
        apexes_strategy::Position {
            symbol: "BTCUSDT".into(),
            quantity: dec!(1),
            average_entry_price: dec!(100),
            leverage: None,
            margin_mode: None,
            allocated_margin: rust_decimal::Decimal::ZERO,
        },
    )]);
    let mut mismatched_manager = OrderManager::new(fixture.store().await, &bad_registry)
        .await
        .unwrap()
        .with_kill_switch(mismatch_health.clone())
        .with_spot_scope(&mismatched_config.instruments);
    mismatch_health.begin_reconciliation();
    recover_live_state(&mut mismatched_manager, &[AssetClass::Spot], async {
        Ok(ExchangeSnapshot::default())
    })
    .await
    .unwrap();
    let mismatch_selection = apexes_live_trading::CoherentRecoverySelection::new(
        RecoverySelection::new(OWNER_SHA256.into(), previous.clone(), HashMap::new()).unwrap(),
        receipt.clone(),
    )
    .unwrap();
    let (_unused_stop, mismatch_receiver) = oneshot::channel();
    let mismatch_result = run_live_trading_with_startup(
        mismatched_config,
        &bad_registry,
        StrategyStartup::RestoreCoherent {
            active: EmsBoundaryProbe::new(None),
            candidate: EmsBoundaryProbe::new(None),
            selection: Box::new(mismatch_selection),
        },
        mismatched_manager,
        futures::stream::empty(),
        mismatch_receiver,
    )
    .await;
    assert!(
        mismatch_result.is_err(),
        "changed risk policy must fail before claim"
    );
    assert!(mismatch_health.is_engaged());
    let unclaimed: i64 = sqlx::query_scalar("SELECT count(*) FROM strategy_coherent_startup_claim")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(
        unclaimed, 0,
        "a stale manager watermark must not consume the claim"
    );
    // The initial SteadyFeed emits constant-price trades. Resume with exactly
    // one distinct price and keep the stream open until the observation stop.
    // A saturated rolling window must evict its oldest sample, not grow.
    let resumed_trade = MarketEvent::Trade(apexes_core::TradeEvent {
        symbol: "BTCUSDT".into(),
        venue: Venue::Binance,
        price: dec!(101),
        quantity: dec!(1),
        side: None,
        trade_id: Some("resumed-ems-checkpoint-trade".into()),
        timestamp: chrono::Utc.with_ymd_and_hms(2026, 1, 1, 1, 0, 0).unwrap(),
    });
    let manager_registry = registry_with(
        Arc::new(MockExecutionGateway::new()),
        Arc::new(MockMarketDataProvider {
            events: vec![resumed_trade.clone()],
            keep_open: true,
        }),
    );
    let restored_risk_checker = make_risk_checker();
    manager_registry
        .register::<Arc<apexes_risk::CompositeRiskChecker>, ()>((), restored_risk_checker.clone())
        .unwrap();
    let health = Arc::new(apexes_oms::KillSwitch::managed());
    let mut manager_config = base_config();
    manager_config.reconcile_interval = Duration::from_millis(25);
    manager_config.ems_postgres_url = fixture.url.clone();
    manager_config.kill_switch = Some(health.clone());
    manager_config.initial_balances =
        HashMap::from([("BTC".into(), dec!(1)), ("USDT".into(), dec!(99900))]);
    manager_config.initial_positions = HashMap::from([(
        "BTCUSDT".into(),
        apexes_strategy::Position {
            symbol: "BTCUSDT".into(),
            quantity: dec!(1),
            average_entry_price: dec!(100),
            leverage: None,
            margin_mode: None,
            allocated_margin: rust_decimal::Decimal::ZERO,
        },
    )]);
    manager_config.market_condition_config = Some(market_config.clone());
    let mut manager = OrderManager::new(fixture.store().await, &manager_registry)
        .await
        .unwrap()
        .with_kill_switch(health.clone())
        .with_spot_scope(&manager_config.instruments);
    health.begin_reconciliation();
    recover_live_state(&mut manager, &[AssetClass::Spot], async {
        Ok(ExchangeSnapshot::default())
    })
    .await
    .unwrap();
    assert_eq!(manager.spot_inventory_fills().await.unwrap().len(), 1);
    let coherent_selection = apexes_live_trading::CoherentRecoverySelection::new(
        RecoverySelection::new(OWNER_SHA256.into(), previous.clone(), HashMap::new()).unwrap(),
        receipt.clone(),
    )
    .expect("coherent receipt is independently selected");
    let restored_callback_count = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let restored_market_trade_count = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let stop_market_trade_count = restored_market_trade_count.clone();
    let (stop, receiver) = oneshot::channel();
    let stop_driver = tokio::spawn(async move {
        tokio::time::timeout(Duration::from_secs(10), async {
            while stop_market_trade_count.load(std::sync::atomic::Ordering::Relaxed) == 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the restored market feed must deliver a trade before checkpoint stop");
        let _ = stop.send(());
    });
    let (restored_report, next_receipt, next_capture) = tokio::time::timeout(
        Duration::from_secs(20),
        run_live_trading_with_observation_capture_on_stop(
            manager_config,
            &manager_registry,
            StrategyStartup::RestoreCoherent {
                active: EmsBoundaryProbe::new(None),
                candidate: EmsBoundaryProbe::new(None)
                    .with_callback_counter(restored_callback_count.clone())
                    .with_market_trade_counter(restored_market_trade_count.clone()),
                selection: Box::new(coherent_selection.clone()),
            },
            manager,
            futures::stream::empty(),
            receiver,
        ),
    )
    .await
    .expect("coherent restored runner must start and publish its next checkpoint")
    .expect("coherent startup and callback-prefix checkpoint must succeed");
    stop_driver.await.unwrap();
    assert!(next_capture.ledger.is_some());
    assert!(
        restored_report.trades.is_empty(),
        "restored callback effects must not be replayed as a new order"
    );
    assert_eq!(
        restored_callback_count.load(std::sync::atomic::Ordering::Relaxed),
        0,
        "completed EMS callbacks must be restored from the checkpoint, not replayed"
    );
    assert_eq!(next_receipt.version, 2);
    let next_ems = next_receipt
        .ems
        .as_ref()
        .expect("restored callback prefix persists");
    assert_eq!(next_ems.parent_count, 1);
    assert_eq!(next_ems.parent_callbacks, ems_receipt.parent_callbacks);
    let mut verifier = fixture.store().await;
    let claimed = verifier
        .inspect_coherent_recovery(
            &receipt.checkpoint,
            &next_receipt,
            OWNER_SHA256,
            &fixture.url,
        )
        .await
        .expect("the next boundary retains the restored EMS callback prefix");
    let resumed_capture =
        apexes_backtest::observation_receipt::CapturedObservations::decode_durable(
            claimed
                .capture
                .as_deref()
                .expect("the resumed boundary retains a capture"),
            receipt.checkpoint.cursor,
            next_receipt.checkpoint.cursor,
        )
        .expect("the resumed capture remains canonical and cursor-bound");
    assert_eq!(
        resumed_capture.registered_risk.as_ref(),
        Some(&retained_risk)
    );
    let resumed_market = resumed_capture
        .market_monitor
        .as_ref()
        .expect("the resumed capture retains its independent market monitor");
    assert_eq!(
        restored_market_trade_count.load(std::sync::atomic::Ordering::Relaxed),
        1,
        "exactly one post-restart market trade must be admitted"
    );
    assert_eq!(retained_market.symbols.len(), 1);
    let retained_samples = retained_market.symbols[0].volatility.sample_count();
    assert!((1..=market_config.volatility_window).contains(&retained_samples));

    // Replay the known constant-price retained prefix in a separate monitor.
    // Compare complete accumulator state before and after the distinct trade:
    // this catches a reset, missing sample, or double update, including when
    // the original three-sample window was already full.
    let (_, mut expected_events, expected_read) =
        apexes_risk::MarketConditionMonitor::new(market_config.clone()).split();
    let MarketEvent::Trade(mut prior_trade) = resumed_trade.clone() else {
        unreachable!("fixture uses a trade");
    };
    prior_trade.price = dec!(100);
    prior_trade.trade_id = None;
    for _ in 0..retained_samples {
        apexes_risk::MarketConditionEventMonitor::on_market_event(
            &mut expected_events,
            &MarketEvent::Trade(prior_trade.clone()),
        )
        .unwrap();
    }
    assert_eq!(expected_read.inspect_checkpoint().unwrap(), retained_market);
    apexes_risk::MarketConditionEventMonitor::on_market_event(&mut expected_events, &resumed_trade)
        .unwrap();
    assert_eq!(
        resumed_market,
        &expected_read.inspect_checkpoint().unwrap(),
        "the post-restart trade must advance the exact retained rolling state"
    );
    assert_eq!(resumed_market.symbols[0].last_price, dec!(101));
    assert_eq!(
        resumed_market.symbols[0].volatility.sample_count(),
        (retained_samples + 1).min(market_config.volatility_window),
    );
    assert_eq!(resumed_capture, next_capture);
    assert_eq!(
        restored_risk_checker.inspect_registered_state().unwrap(),
        retained_risk,
        "the existing registered Arc must observe the restored state"
    );
    assert_eq!(claimed.orders, snapshot.orders);
    assert_eq!(claimed.fills.len(), snapshot.fills.len());
    assert_eq!(claimed.accepted_intents, snapshot.accepted_intents);
    assert_eq!(claimed.fill_delivery_order, snapshot.fill_delivery_order);
    assert_eq!(
        claimed.terminal_delivery_order,
        snapshot.terminal_delivery_order
    );
    assert_eq!(claimed.ems, snapshot.ems);
    assert!(matches!(
        verifier
            .claim_coherent_recovery_startup(&previous, &receipt, OWNER_SHA256, &fixture.url)
            .await,
        Err(apexes_oms::CheckpointStoreError::CoherentAlreadyClaimed)
    ));
    let (claim_owner, claim_predecessor, claim_receipt, claim_digest): (String, String, String, String) =
        sqlx::query_as("SELECT owner,predecessor,receipt,boundary_sha256 FROM strategy_coherent_startup_claim WHERE singleton")
            .fetch_one(&pool).await.unwrap();
    assert_eq!(claim_owner, OWNER);
    assert_eq!(claim_predecessor, serde_json::to_string(&previous).unwrap());
    assert_eq!(claim_receipt, serde_json::to_string(&receipt).unwrap());
    assert_eq!(
        claim_digest,
        format!("{:x}", sha2::Sha256::digest(claim_receipt.as_bytes()))
    );
    let (head_owner, head_receipt): (String, String) = sqlx::query_as(
        "SELECT owner,receipt FROM strategy_checkpoint_startup_claim WHERE singleton",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(head_owner, OWNER);
    assert_eq!(
        head_receipt,
        serde_json::to_string(&receipt.checkpoint).unwrap()
    );
    let inspected_claim = verifier
        .inspect_coherent_startup_claim(&previous, &receipt, OWNER_SHA256)
        .await
        .unwrap()
        .expect("the durable claim must resolve the commit outcome");
    assert_eq!(inspected_claim.owner_sha256, OWNER_SHA256);
    assert_eq!(inspected_claim.predecessor, previous);
    assert_eq!(inspected_claim.receipt, receipt);
    assert_eq!(inspected_claim.boundary_sha256, claim_digest);
    sqlx::query("UPDATE strategy_coherent_startup_claim SET boundary_sha256=$1 WHERE singleton")
        .bind("0".repeat(64))
        .execute(&pool)
        .await
        .unwrap();
    assert!(matches!(
        verifier
            .inspect_coherent_startup_claim(&previous, &receipt, OWNER_SHA256)
            .await,
        Err(apexes_oms::CheckpointStoreError::Corrupt)
    ));
    sqlx::query("UPDATE strategy_coherent_startup_claim SET boundary_sha256=$1 WHERE singleton")
        .bind(&claim_digest)
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("UPDATE strategy_coherent_startup_claim SET receipt='{}' WHERE singleton")
        .execute(&pool)
        .await
        .unwrap();
    assert!(matches!(
        verifier
            .inspect_coherent_startup_claim(&previous, &receipt, OWNER_SHA256)
            .await,
        Err(apexes_oms::CheckpointStoreError::Conflict)
            | Err(apexes_oms::CheckpointStoreError::Corrupt)
    ));
    sqlx::query("UPDATE strategy_coherent_startup_claim SET receipt=$1 WHERE singleton")
        .bind(&claim_receipt)
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("UPDATE strategy_coherent_startup_claim SET owner='wrong-owner' WHERE singleton")
        .execute(&pool)
        .await
        .unwrap();
    assert!(matches!(
        verifier
            .inspect_coherent_startup_claim(&previous, &receipt, OWNER_SHA256)
            .await,
        Err(apexes_oms::CheckpointStoreError::Owner)
    ));
    sqlx::query("UPDATE strategy_coherent_startup_claim SET owner=$1 WHERE singleton")
        .bind(OWNER)
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("UPDATE strategy_coherent_startup_claim SET predecessor='{}' WHERE singleton")
        .execute(&pool)
        .await
        .unwrap();
    assert!(matches!(
        verifier
            .inspect_coherent_startup_claim(&previous, &receipt, OWNER_SHA256)
            .await,
        Err(apexes_oms::CheckpointStoreError::Conflict)
            | Err(apexes_oms::CheckpointStoreError::Corrupt)
    ));
    sqlx::query("UPDATE strategy_coherent_startup_claim SET predecessor=$1 WHERE singleton")
        .bind(&claim_predecessor)
        .execute(&pool)
        .await
        .unwrap();
    let mut wrong_selected_boundary = receipt.clone();
    wrong_selected_boundary.journal_sha256 = "f".repeat(64);
    assert!(matches!(
        verifier
            .inspect_coherent_startup_claim(&previous, &wrong_selected_boundary, OWNER_SHA256)
            .await,
        Err(apexes_oms::CheckpointStoreError::Conflict)
    ));
    assert_eq!(snapshot.orders.len(), 1);
    assert_eq!(snapshot.orders[0].id, child);
    assert_eq!(snapshot.fills.len(), 1);
    assert!(snapshot.accepted_intents.is_empty());
    assert_eq!(snapshot.fill_delivery_order.len(), 1);
    assert_eq!(snapshot.terminal_delivery_order, vec![child.0]);
    let ems_snapshot = snapshot.ems.as_ref().expect("v2 EMS rows must be returned");
    assert_eq!(ems_snapshot.receipt, *ems_receipt);
    assert_eq!(ems_snapshot.parents.len(), 1);
    assert_eq!(ems_snapshot.child_links.len(), 1);
    assert_eq!(ems_snapshot.allocations.len(), 1);
    ems_snapshot.verify().unwrap();
    let lifecycle = ems_snapshot
        .lifecycle()
        .expect("verified EMS journal must produce a typed read-only lifecycle projection");
    assert_eq!(lifecycle.callbacks, ems_receipt.parent_callbacks);
    assert_eq!(lifecycle.parents.len(), 1);
    assert_eq!(lifecycle.parents[0].id, parent);
    assert_eq!(lifecycle.parents[0].symbol, "BTCUSDT");
    assert_eq!(lifecycle.parents[0].status, "Completed");
    assert_eq!(lifecycle.parents[0].intent_ordinal, 1);
    assert!(!lifecycle.parents[0].dispatch_pending);
    assert_eq!(lifecycle.parents[0].pending_dispatch_id, None);
    assert_eq!(lifecycle.child_links.len(), 1);
    assert_eq!(lifecycle.child_links[0].parent_order_id, parent);
    assert_eq!(lifecycle.child_links[0].child_order_id, child.0);
    assert_eq!(lifecycle.child_links[0].sequence_number, 0);
    assert_eq!(lifecycle.allocation_ids, vec![parent]);
    assert_eq!(lifecycle.allocation_rows.len(), 1);
    assert_eq!(lifecycle.parents[0].canonical_row, ems_snapshot.parents[0]);
    lifecycle.validate_orders(&snapshot.orders).unwrap();
    assert!(lifecycle.validate_orders(&[]).is_err());
    let mut mismatched_orders = snapshot.orders.clone();
    mismatched_orders[0].side = Side::Sell;
    assert!(lifecycle.validate_orders(&mismatched_orders).is_err());

    let next_coherent_selection = apexes_live_trading::CoherentRecoverySelection::new(
        RecoverySelection::new(
            OWNER_SHA256.into(),
            receipt.checkpoint.clone(),
            HashMap::new(),
        )
        .unwrap(),
        next_receipt.clone(),
    )
    .expect("next coherent checkpoint is independently selectable");
    let wallet = HashMap::from([
        (
            "BTC".into(),
            apexes_live_trading::spot_recovery::SpotWalletBalance {
                free: dec!(1),
                locked: dec!(0),
            },
        ),
        (
            "USDT".into(),
            apexes_live_trading::spot_recovery::SpotWalletBalance {
                free: dec!(100),
                locked: dec!(0),
            },
        ),
    ]);
    let instruments = base_config().instruments;
    let preview = next_coherent_selection
        .inspect(
            &mut verifier,
            &fixture.url,
            Probe::new(0),
            Probe::new(0),
            &instruments,
            &wallet,
        )
        .await
        .expect("v2 offline preview must retain typed EMS lifecycle evidence");
    let preview_ems = preview.ems_lifecycle.expect("v2 EMS projection");
    assert_eq!(preview_ems.callbacks, lifecycle.callbacks);
    assert_eq!(preview_ems.child_links, lifecycle.child_links);
    assert_eq!(preview.ems_children.len(), 1);
    assert_eq!(preview.ems_children[0].parent_order_id, parent);
    assert_eq!(preview.ems_children[0].child_order_id, child.0);
    assert_eq!(preview.ems_children[0].status, OrderStatus::Filled);
    assert_eq!(preview.ems_children[0].filled_quantity, dec!(1));
    assert_eq!(preview.ems_children[0].fills.len(), 1);
    assert_eq!(
        preview.ems_children[0].fills[0].exchange_trade_id,
        "atomic-ems-checkpoint-fill"
    );
    let mut wrong_fills = snapshot.fills.clone();
    wrong_fills[0].quantity = dec!(0.5);
    assert!(
        lifecycle
            .child_execution_views(&snapshot.orders, &wrong_fills)
            .is_err()
    );
    assert!(
        lifecycle
            .child_execution_views(&snapshot.orders, &[])
            .is_err()
    );
    let mut tampered_snapshot = ems_snapshot.clone();
    tampered_snapshot.parents[0] = tampered_snapshot.parents[0].replace("Completed", "Cancelled");
    assert!(tampered_snapshot.verify().is_err());
    let parent_json: serde_json::Value = serde_json::from_str(&ems_snapshot.parents[0]).unwrap();
    let child_link: serde_json::Value = serde_json::from_str(&ems_snapshot.child_links[0]).unwrap();
    assert_eq!(parent_json["id"], parent.to_string());
    assert_eq!(child_link["child_order_id"], child.0.to_string());
    drop(verifier);
    let second_registry = registry_with(
        Arc::new(MockExecutionGateway::new()),
        Arc::new(MockMarketDataProvider {
            events: vec![],
            keep_open: true,
        }),
    );
    let second_risk_checker = make_risk_checker();
    second_registry
        .register::<Arc<apexes_risk::CompositeRiskChecker>, ()>((), second_risk_checker.clone())
        .unwrap();
    let second_health = Arc::new(apexes_oms::KillSwitch::managed());
    let mut second_config = base_config();
    second_config.reconcile_interval = Duration::from_millis(25);
    second_config.ems_postgres_url = fixture.url.clone();
    second_config.kill_switch = Some(second_health.clone());
    second_config.market_condition_config = Some(market_config.clone());
    second_config.initial_balances =
        HashMap::from([("USDT".into(), dec!(99900)), ("BTC".into(), dec!(1))]);
    second_config.initial_positions = HashMap::from([(
        "BTCUSDT".into(),
        apexes_strategy::Position {
            symbol: "BTCUSDT".into(),
            quantity: dec!(1),
            average_entry_price: dec!(100),
            leverage: None,
            margin_mode: None,
            allocated_margin: rust_decimal::Decimal::ZERO,
        },
    )]);
    let mut second_manager = OrderManager::new(fixture.store().await, &second_registry)
        .await
        .unwrap()
        .with_kill_switch(second_health.clone())
        .with_spot_scope(&second_config.instruments);
    second_health.begin_reconciliation();
    let exchange_snapshot = ExchangeSnapshot {
        balances: second_config.initial_balances.clone(),
        positions: second_config.initial_positions.clone(),
    };
    recover_live_state(&mut second_manager, &[AssetClass::Spot], async {
        Ok(exchange_snapshot)
    })
    .await
    .unwrap();
    assert_eq!(
        second_manager.spot_inventory_fills().await.unwrap().len(),
        1
    );
    let second_selection = apexes_live_trading::CoherentRecoverySelection::new(
        RecoverySelection::new(
            OWNER_SHA256.into(),
            receipt.checkpoint.clone(),
            HashMap::new(),
        )
        .unwrap(),
        next_receipt.clone(),
    )
    .expect("the next boundary must be claimable as a new recovery generation");
    let second_callback_count = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let (second_stop, second_receiver) = oneshot::channel();
    let second_stop_driver = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(150)).await;
        let _ = second_stop.send(());
    });
    let second_report = tokio::time::timeout(
        Duration::from_secs(20),
        run_live_trading_with_startup(
            second_config,
            &second_registry,
            StrategyStartup::RestoreCoherent {
                active: EmsBoundaryProbe::new(None),
                candidate: EmsBoundaryProbe::new(None)
                    .with_callback_counter(second_callback_count.clone()),
                selection: Box::new(second_selection),
            },
            second_manager,
            futures::stream::empty(),
            second_receiver,
        ),
    )
    .await
    .expect("second coherent recovery generation must start")
    .expect("the latest boundary claim must advance exactly once");
    second_stop_driver.await.unwrap();
    assert!(second_report.trades.is_empty());
    assert_eq!(
        second_callback_count.load(std::sync::atomic::Ordering::Relaxed),
        0
    );
    assert_eq!(
        second_risk_checker.inspect_registered_state().unwrap(),
        retained_risk,
        "a subsequent process must independently reconstruct the same retained risk state"
    );
    let mut verifier = fixture.store().await;
    let latest_claim = verifier
        .inspect_coherent_startup_claim(&receipt.checkpoint, &next_receipt, OWNER_SHA256)
        .await
        .unwrap()
        .expect("the latest coherent claim must be inspectable after restart");
    assert_eq!(latest_claim.predecessor, receipt.checkpoint);
    assert_eq!(latest_claim.receipt, next_receipt);
    let latest_head: String =
        sqlx::query_scalar("SELECT receipt FROM strategy_checkpoint_startup_claim WHERE singleton")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(
        latest_head,
        serde_json::to_string(&next_receipt.checkpoint).unwrap()
    );
    verifier
        .verify_coherent_boundary(&next_receipt)
        .await
        .unwrap();
    sqlx::query("UPDATE parent_orders SET failure_reason='post-publication mutation' WHERE id=$1")
        .bind(parent)
        .execute(&pool)
        .await
        .unwrap();
    assert!(matches!(
        verifier.verify_coherent_boundary(&next_receipt).await,
        Err(apexes_oms::CheckpointStoreError::JournalChanged)
    ));
    assert!(matches!(
        verifier
            .inspect_coherent_recovery(
                &receipt.checkpoint,
                &next_receipt,
                OWNER_SHA256,
                &fixture.url
            )
            .await,
        Err(apexes_oms::CheckpointStoreError::JournalChanged)
    ));
    drop(verifier);
    pool.close().await;
    fixture.cleanup().await;
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL"]
async fn ems_checkpoint_refuses_parent_callback_phase_mismatch_and_preserves_head() {
    use apexes_ems::PostgresEms;
    use apexes_ems::postgres::OrderManagerChildOrderSink;
    use apexes_strategy::{ParentCallbackCheckpoint, PriceAndFeeScorer};

    let fixture = Fixture::new().await;
    let selection = fixture.seed().await;
    let registry = registry();
    let (mut manager, config, health) = fixture.manager(&registry).await;
    let scope = uuid::Uuid::new_v4();
    let parent = apexes_strategy::ParentOrderId(uuid::Uuid::new_v4());
    manager
        .claim_strategy_startup(selection.receipt(), OWNER_SHA256, &config.ems_postgres_url)
        .await
        .unwrap();
    let manager = Arc::new(tokio::sync::Mutex::new(manager));
    let sink = Arc::new(OrderManagerChildOrderSink::new(manager.clone()));
    let ems = PostgresEms::new(
        &config.ems_postgres_url,
        sink.clone(),
        Arc::new(PriceAndFeeScorer),
        HashMap::new(),
        None,
    )
    .await
    .unwrap();
    {
        let pool = sqlx::PgPool::connect(&fixture.url).await.unwrap();
        sqlx::query(
            "INSERT INTO parent_orders
             (id,symbol,venue,side,total_quantity,filled_quantity,algo_spec,routing,status,
              failure_reason,created_at,updated_at,intent_scope,intent_ordinal)
             VALUES ($1,'BTCUSDT','Binance','Buy',1,0,
                     '{\"kind\":\"Twap\",\"duration_secs\":1,\"slices\":1}'::jsonb,
                     '{\"kind\":\"Fixed\"}'::jsonb,'Failed','fixture failure',now(),now(),$2,1)",
        )
        .bind(parent.0)
        .bind(scope)
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO spot_parent_allocations
             (id,symbol,side,total_quantity,allocated_quantity,budget,allocated_amount,
              spend_asset,receipt_asset,commission_rate,commission_at,reference_price,
              discount_budget,allocated_discount_amount,release_requested)
             VALUES ($1,'BTCUSDT','Buy',1,0,1,0,'USDT','BTC',0.01,now(),100,0,0,TRUE)",
        )
        .bind(parent.0)
        .execute(&pool)
        .await
        .unwrap();
        pool.close().await;
    }
    health.startup_ready();
    let next = apexes_strategy::checkpoint::StateCursor {
        ordinal: cursor().ordinal + 1,
        observed_at: cursor().observed_at + chrono::TimeDelta::seconds(1),
    };
    let envelope = capture(&Probe::new(43), identity(), next).unwrap();
    let refused = manager
        .lock()
        .await
        .publish_coherent_strategy_checkpoint_with_parent_callbacks(
            selection.receipt(),
            next,
            scope,
            1,
            &envelope,
            &[ParentCallbackCheckpoint {
                parent_id: parent,
                intent_id: IntentId(1),
                phase: ParentPhase::Completed,
            }],
        )
        .await;
    assert!(matches!(
        refused,
        Err(apexes_oms::CheckpointStoreError::Boundary)
    ));
    assert!(health.is_engaged());
    assert_eq!(fixture.claim_count().await, 1);
    drop(ems);
    drop(sink);
    drop(manager);
    assert_old_head(&fixture, &selection).await;
    fixture.cleanup().await;
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL"]
async fn coherent_warmup_review_with_ems_enforces_pre_claim_gates_and_one_time_claim() {
    use apexes_live_trading::{
        CoherentRecoverySelection, IndependentLaunchPolicy, PreparedSourcePinnedCapture,
        WarmupReviewReceipt, warmup_review::encode_instruments,
    };
    use sha2::Sha256;

    let fixture = Fixture::new().await;
    let connected = OrderStore::inspect_connected_database(&fixture.url)
        .await
        .unwrap();
    let policy_sha256 = "e".repeat(64);
    let source_sha256 = "d".repeat(64);
    let mut seed_probe = EmsBoundaryProbe::new(None)
        .with_pinned_digests(identity().config_sha256, source_sha256.clone());
    seed_probe.value = 42;
    let prepared = PreparedSourcePinnedCapture::prepare_database_pinned(
        &seed_probe,
        identity(),
        cursor(),
        OWNER_SHA256.into(),
        HashMap::new(),
        policy_sha256.clone(),
        &connected,
    )
    .unwrap();

    let mut store = fixture.store().await;
    let ack = store
        .publish_strategy_checkpoint(None, &identity(), cursor(), prepared.envelope())
        .await
        .unwrap();
    drop(store);

    let dir = std::env::temp_dir().join(format!(
        "apexes-ems-coherent-warmup-{}",
        uuid::Uuid::new_v4()
    ));
    std::fs::create_dir(&dir).unwrap();
    let selection_path = dir.join("selection.json");
    prepared.retain_acknowledged(&ack, &selection_path).unwrap();
    let selection = RecoverySelection::read(&selection_path).unwrap();
    let selection_sha256 = format!(
        "{:x}",
        Sha256::digest(std::fs::read(&selection_path).unwrap())
    );
    let instruments_sha256 = format!(
        "{:x}",
        Sha256::digest(encode_instruments(&base_config().instruments).unwrap())
    );
    let warmup_review = WarmupReviewReceipt {
        schema_version: 1,
        kind: "offline_source_pinned_warmup_review".into(),
        selection_sha256,
        opening_sha256: "1".repeat(64),
        instruments_sha256,
        observations_sha256: "2".repeat(64),
        source_sha256: source_sha256.clone(),
        checkpoint: ack.clone(),
        instrument_count: base_config().instruments.len(),
        replayed_observations: 1,
        checkpoint_matches: true,
        source_completeness_verified: false,
        source_authenticity_verified: false,
        actual_runtime_continuity_verified: false,
        database_replayed: false,
        startup_authorized: false,
        execution_authorized: false,
    };

    let gateway = Arc::new(MockExecutionGateway::new());
    let runner_registry = registry_with(gateway.clone(), Arc::new(SteadyFeed));
    runner_registry
        .register::<IndependentLaunchPolicy, ()>(
            (),
            IndependentLaunchPolicy::new(policy_sha256.clone()).unwrap(),
        )
        .unwrap();
    let (manager, mut config, health) = fixture.manager(&runner_registry).await;
    config.reconcile_interval = Duration::from_millis(25);
    config.kill_switch = Some(health.clone());

    let (updates, stream) = futures::channel::mpsc::unbounded();
    let pool = sqlx::PgPool::connect(&fixture.url).await.unwrap();
    let driver_pool = pool.clone();
    let driver_gateway = gateway.clone();
    let driver = tokio::spawn(async move {
        let (child, exchange_id, quantity) = wait_for_linked_ems_child(&driver_pool).await;
        driver_gateway.set_fills_for_order(
            child,
            vec![ExchangeFill {
                exchange_trade_id: "coherent-warmup-ems-fill".into(),
                price: dec!(100),
                quantity,
                fee: dec!(0),
                fee_currency: None,
                filled_at: Utc::now(),
            }],
        );
        driver_gateway.set_exchange_state(child, OrderStatus::Filled);
        updates
            .unbounded_send(ExchangeUpdate {
                client_order_id: child,
                exchange_order_id: Some(exchange_id),
                status: OrderStatus::Filled,
            })
            .unwrap();
        child
    });

    let (stop, receiver) = oneshot::channel();
    let (_report, receipt, _captured) = tokio::time::timeout(
        Duration::from_secs(30),
        run_live_trading_with_observation_capture_on_stop(
            config,
            &runner_registry,
            StrategyStartup::RestoreWithWarmupReview {
                active: EmsBoundaryProbe::new(None)
                    .with_pinned_digests(identity().config_sha256, source_sha256.clone()),
                candidate: EmsBoundaryProbe::new(Some(stop))
                    .with_pinned_digests(identity().config_sha256, source_sha256.clone()),
                selection: Box::new(selection.clone()),
                warmup_review: Box::new(warmup_review.clone()),
            },
            manager,
            stream,
            receiver,
        ),
    )
    .await
    .unwrap()
    .unwrap();
    driver.await.unwrap();
    assert!(!health.is_engaged());
    assert_eq!(fixture.claim_count().await, 1);

    let coherent = CoherentRecoverySelection::new(selection, receipt.clone()).unwrap();

    async fn build_recovered_manager(
        fixture: &Fixture,
        reg: &Registry,
    ) -> (OrderManager, LiveTradingConfig, Arc<apexes_oms::KillSwitch>) {
        let h = Arc::new(apexes_oms::KillSwitch::managed());
        let mut c = base_config();
        c.reconcile_interval = Duration::from_millis(25);
        c.ems_postgres_url = fixture.url.clone();
        c.kill_switch = Some(h.clone());
        c.initial_balances = HashMap::from([("BTC".into(), dec!(1)), ("USDT".into(), dec!(99900))]);
        c.initial_positions = HashMap::from([(
            "BTCUSDT".into(),
            apexes_strategy::Position {
                symbol: "BTCUSDT".into(),
                quantity: dec!(1),
                average_entry_price: dec!(100),
                leverage: None,
                margin_mode: None,
                allocated_margin: rust_decimal::Decimal::ZERO,
            },
        )]);
        let mut m = OrderManager::new(fixture.store().await, reg)
            .await
            .unwrap()
            .with_kill_switch(h.clone())
            .with_spot_scope(&c.instruments);
        h.begin_reconciliation();
        recover_live_state(&mut m, &[AssetClass::Spot], async {
            Ok(ExchangeSnapshot::default())
        })
        .await
        .unwrap();
        let _ = m.spot_inventory_fills().await.unwrap();
        (m, c, h)
    }

    // Pre-claim refusals: policy, scope, and provenance mismatches must leave
    // strategy_coherent_startup_claim at 0.
    for policy in [None, Some("a".repeat(64))] {
        let bad_reg = registry();
        if let Some(digest) = policy {
            bad_reg
                .register::<IndependentLaunchPolicy, ()>(
                    (),
                    IndependentLaunchPolicy::new(digest).unwrap(),
                )
                .unwrap();
        }
        let (bad_manager, bad_config, bad_health) =
            build_recovered_manager(&fixture, &bad_reg).await;
        let (_stop, rx) = oneshot::channel();
        assert!(
            run_live_trading_with_startup(
                bad_config,
                &bad_reg,
                StrategyStartup::RestoreCoherentWithWarmupReview {
                    active: EmsBoundaryProbe::new(None)
                        .with_pinned_digests(identity().config_sha256, source_sha256.clone()),
                    candidate: EmsBoundaryProbe::new(None)
                        .with_pinned_digests(identity().config_sha256, source_sha256.clone()),
                    selection: Box::new(coherent.clone()),
                    warmup_review: Box::new(warmup_review.clone()),
                },
                bad_manager,
                futures::stream::empty(),
                rx,
            )
            .await
            .is_err()
        );
        assert!(bad_health.is_engaged());
    }

    let mut bad_scope = warmup_review.clone();
    bad_scope.instruments_sha256 = "0".repeat(64);
    let mut bad_prov = warmup_review.clone();
    bad_prov.selection_sha256 = "0".repeat(64);
    for bad_review in [bad_scope, bad_prov] {
        let (bad_manager, bad_config, bad_health) =
            build_recovered_manager(&fixture, &runner_registry).await;
        let (_stop, rx) = oneshot::channel();
        assert!(
            run_live_trading_with_startup(
                bad_config,
                &runner_registry,
                StrategyStartup::RestoreCoherentWithWarmupReview {
                    active: EmsBoundaryProbe::new(None)
                        .with_pinned_digests(identity().config_sha256, source_sha256.clone()),
                    candidate: EmsBoundaryProbe::new(None)
                        .with_pinned_digests(identity().config_sha256, source_sha256.clone()),
                    selection: Box::new(coherent.clone()),
                    warmup_review: Box::new(bad_review),
                },
                bad_manager,
                futures::stream::empty(),
                rx,
            )
            .await
            .is_err()
        );
        assert!(bad_health.is_engaged());
    }

    let coherent_claims_before: i64 =
        sqlx::query_scalar("SELECT count(*) FROM strategy_coherent_startup_claim")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(coherent_claims_before, 0);

    // Matching coherent + warmup review claims once and restores EMS callback boundary.
    let trade_count = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let stop_trade_count = trade_count.clone();
    let (stop2, rx2) = oneshot::channel();
    let stop_driver = tokio::spawn(async move {
        while stop_trade_count.load(std::sync::atomic::Ordering::Relaxed) == 0 {
            tokio::task::yield_now().await;
        }
        let _ = stop2.send(());
    });
    let (manager2, config2, health2) = build_recovered_manager(&fixture, &runner_registry).await;
    drop(health);

    let (_report2, _receipt2, _captured2) = tokio::time::timeout(
        Duration::from_secs(20),
        run_live_trading_with_observation_capture_on_stop(
            config2,
            &runner_registry,
            StrategyStartup::RestoreCoherentWithWarmupReview {
                active: EmsBoundaryProbe::new(None)
                    .with_pinned_digests(identity().config_sha256, source_sha256.clone()),
                candidate: EmsBoundaryProbe::new(None)
                    .with_pinned_digests(identity().config_sha256, source_sha256.clone())
                    .with_market_trade_counter(trade_count),
                selection: Box::new(coherent.clone()),
                warmup_review: Box::new(warmup_review.clone()),
            },
            manager2,
            futures::stream::empty(),
            rx2,
        ),
    )
    .await
    .unwrap()
    .unwrap();
    stop_driver.await.unwrap();
    assert!(!health2.is_engaged());

    let coherent_claims_after: i64 =
        sqlx::query_scalar("SELECT count(*) FROM strategy_coherent_startup_claim")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(coherent_claims_after, 1);

    // Second coherent startup with the same receipt is refused (one-time claim).
    let (manager3, config3, health3) = build_recovered_manager(&fixture, &runner_registry).await;
    let (_stop3, rx3) = oneshot::channel();
    assert!(
        run_live_trading_with_startup(
            config3,
            &runner_registry,
            StrategyStartup::RestoreCoherentWithWarmupReview {
                active: EmsBoundaryProbe::new(None)
                    .with_pinned_digests(identity().config_sha256, source_sha256.clone()),
                candidate: EmsBoundaryProbe::new(None)
                    .with_pinned_digests(identity().config_sha256, source_sha256),
                selection: Box::new(coherent),
                warmup_review: Box::new(warmup_review),
            },
            manager3,
            futures::stream::empty(),
            rx3,
        )
        .await
        .is_err()
    );
    assert!(health3.is_engaged());
    let coherent_claims_final: i64 =
        sqlx::query_scalar("SELECT count(*) FROM strategy_coherent_startup_claim")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(coherent_claims_final, 1);

    pool.close().await;
    std::fs::remove_dir_all(dir).unwrap();
    fixture.cleanup().await;
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL"]
async fn ems_checkpoint_refuses_pending_dispatch_repair_and_preserves_head() {
    use apexes_ems::PostgresEms;
    use apexes_ems::postgres::OrderManagerChildOrderSink;
    use apexes_strategy::{ParentCallbackCheckpoint, PriceAndFeeScorer};

    let fixture = Fixture::new().await;
    let selection = fixture.seed().await;
    let registry = registry();
    let (mut manager, config, health) = fixture.manager(&registry).await;
    let scope = uuid::Uuid::new_v4();
    let parent = apexes_strategy::ParentOrderId(uuid::Uuid::new_v4());
    let pending_dispatch_id = uuid::Uuid::new_v4();
    manager
        .claim_strategy_startup(selection.receipt(), OWNER_SHA256, &config.ems_postgres_url)
        .await
        .unwrap();
    let manager = Arc::new(tokio::sync::Mutex::new(manager));
    let sink = Arc::new(OrderManagerChildOrderSink::new(manager.clone()));
    let ems = PostgresEms::new(
        &config.ems_postgres_url,
        sink.clone(),
        Arc::new(PriceAndFeeScorer),
        HashMap::new(),
        None,
    )
    .await
    .unwrap();
    {
        let pool = sqlx::PgPool::connect(&fixture.url).await.unwrap();
        sqlx::query(
            "INSERT INTO parent_orders
             (id,symbol,venue,side,total_quantity,filled_quantity,algo_spec,routing,status,
              failure_reason,dispatch_pending,pending_dispatch_id,pending_dispatch_quantity,
              created_at,updated_at,intent_scope,intent_ordinal)
             VALUES ($1,'BTCUSDT','Binance','Buy',1,0,
                     '{\"kind\":\"Twap\",\"duration_secs\":1,\"slices\":1}'::jsonb,
                     '{\"kind\":\"Fixed\"}'::jsonb,'Failed','fixture failure',
                     TRUE,$3,0.5,now(),now(),$2,1)",
        )
        .bind(parent.0)
        .bind(scope)
        .bind(pending_dispatch_id)
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO spot_parent_allocations
             (id,symbol,side,total_quantity,allocated_quantity,budget,allocated_amount,
              spend_asset,receipt_asset,commission_rate,commission_at,reference_price,
              discount_budget,allocated_discount_amount,release_requested)
             VALUES ($1,'BTCUSDT','Buy',1,0,1,0,'USDT','BTC',0.01,now(),100,0,0,TRUE)",
        )
        .bind(parent.0)
        .execute(&pool)
        .await
        .unwrap();
        pool.close().await;
    }
    health.startup_ready();
    let next = apexes_strategy::checkpoint::StateCursor {
        ordinal: cursor().ordinal + 1,
        observed_at: cursor().observed_at + chrono::TimeDelta::seconds(1),
    };
    let envelope = capture(&Probe::new(43), identity(), next).unwrap();
    let refused = manager
        .lock()
        .await
        .publish_coherent_strategy_checkpoint_with_parent_callbacks(
            selection.receipt(),
            next,
            scope,
            1,
            &envelope,
            &[ParentCallbackCheckpoint {
                parent_id: parent,
                intent_id: IntentId(1),
                phase: ParentPhase::Failed,
            }],
        )
        .await;
    assert!(matches!(
        refused,
        Err(apexes_oms::CheckpointStoreError::Boundary)
    ));
    assert!(health.is_engaged());
    assert_eq!(fixture.claim_count().await, 1);
    drop(ems);
    drop(sink);
    drop(manager);
    assert_old_head(&fixture, &selection).await;
    fixture.cleanup().await;
}
