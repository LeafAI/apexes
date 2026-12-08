//! Real unified-loop capture and atomic publication of current-run callback
//! progress. Exchange and market transport are mocked; PostgreSQL is real.
use super::*;
use apexes_backtest::observation_receipt::{
    CompletedObservation, ObservationClock, ObservationReceipt,
};
use apexes_live_trading::run_live_trading_with_checkpoint_on_stop;
use apexes_strategy::{
    FillOutcome, IntentId, OrderOutcome, OrderOutcomeKind, TerminalKind, TerminalOutcome,
};

struct ExecutionProbe {
    state: Probe,
    submitted: bool,
    stop_on_attempt: bool,
    stop: Option<oneshot::Sender<()>>,
}

impl ExecutionProbe {
    fn new(stop: oneshot::Sender<()>, stop_on_attempt: bool) -> Self {
        Self {
            state: Probe::new(0),
            submitted: false,
            stop_on_attempt,
            stop: Some(stop),
        }
    }

    fn stop(&mut self) {
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(());
        }
    }
}

impl Strategy for ExecutionProbe {
    fn on_market_event(&mut self, event: &MarketEvent, ctx: &StrategyContext) -> Vec<OrderIntent> {
        self.state.on_market_event(event, ctx);
        if matches!(event, MarketEvent::Trade(_)) && !self.submitted {
            self.submitted = true;
            vec![callback_probe_intent(false)]
        } else {
            vec![]
        }
    }

    fn on_order_outcome(&mut self, outcome: &OrderOutcome<'_>) {
        assert_eq!(outcome.intent_id, Some(IntentId(1)));
        assert!(
            matches!(outcome.kind, OrderOutcomeKind::Returned { .. }),
            "{:?}",
            outcome.kind
        );
        self.state.value += 10;
        if self.stop_on_attempt {
            self.stop();
        }
    }

    fn on_fill(&mut self, outcome: &FillOutcome<'_>) {
        assert_eq!(outcome.intent_id, Some(IntentId(1)));
        self.state.value += 100;
    }

    fn on_order_terminal(&mut self, outcome: &TerminalOutcome<'_>) {
        assert_eq!(outcome.intent_id, Some(IntentId(1)));
        assert!(matches!(outcome.kind, TerminalKind::Live { .. }));
        self.state.value += 1000;
        self.stop();
    }

    fn checkpoint_schema_version(&self) -> Option<u32> {
        self.state.checkpoint_schema_version()
    }

    fn checkpoint_payload(&self) -> Result<String, CheckpointError> {
        self.state.checkpoint_payload()
    }

    fn restore_checkpoint(&mut self, state: &ValidatedState<'_>) -> Result<(), CheckpointError> {
        self.state.restore_checkpoint(state)
    }
}

fn execution_startup(
    selection: RecoverySelection,
    stop: oneshot::Sender<()>,
    stop_on_attempt: bool,
) -> StrategyStartup<ExecutionProbe> {
    StrategyStartup::Restore {
        active: ExecutionProbe {
            state: Probe::new(999),
            submitted: false,
            stop_on_attempt: false,
            stop: None,
        },
        candidate: ExecutionProbe::new(stop, stop_on_attempt),
        selection: Box::new(selection),
    }
}

async fn assert_old_head(fixture: &Fixture, selection: &RecoverySelection) {
    let mut store = fixture.store().await;
    let bytes = store
        .load_strategy_checkpoint(Some(selection.receipt()))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        bytes,
        capture(&Probe::new(42), identity(), cursor()).unwrap()
    );
    drop(store);
    let pool = sqlx::PgPool::connect(&fixture.url).await.unwrap();
    let count: i64 = sqlx::query_scalar("SELECT count(*) FROM strategy_checkpoint_boundary")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(count, 0);
    pool.close().await;
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL"]
async fn completed_direct_callbacks_and_checkpoint_commit_as_one_exact_boundary() {
    let fixture = Fixture::new().await;
    let selection = fixture.seed().await;
    let gateway = Arc::new(MockExecutionGateway::new());
    let registry = registry_with(
        gateway.clone(),
        Arc::new(MockMarketDataProvider {
            events: sample_events(),
            keep_open: true,
        }),
    );
    let risk_limits = apexes_risk::RiskLimits {
        max_daily_trade_count: Some(2),
        ..Default::default()
    };
    let make_checker = || {
        let (margin_pre, margin_position) = apexes_risk::MarginMonitor::new(dec!(1.5)).split();
        let (circuit_pre, circuit_in) = apexes_risk::CircuitBreaker::new(apexes_risk::RiskLimits {
            min_account_equity: Some(dec!(99950)),
            ..Default::default()
        })
        .split();

        apexes_risk::CompositeRiskChecker::new()
            .with_pre_trade_check(Box::new(apexes_risk::LimitChecker::new(
                risk_limits.clone(),
            )))
            .with_pre_trade_check(Box::new(apexes_risk::SymbolVenueList::new(
                apexes_risk::ListMode::Whitelist(["BTCUSDT".to_string()].into_iter().collect()),
                apexes_risk::ListMode::Whitelist([Venue::Binance].into_iter().collect()),
            )))
            .with_pre_trade_check(Box::new(apexes_risk::SelfTradePreventer))
            .with_pre_trade_check(Box::new(margin_pre))
            .with_position_monitor(Box::new(margin_position))
            .with_pre_trade_check(Box::new(circuit_pre))
            .with_in_trade_monitor(Box::new(circuit_in))
    };
    let checker = Arc::new(make_checker());
    let candidate = make_checker();
    let candidate_snapshot = candidate.inspect_registered_state().unwrap();
    registry
        .register::<Arc<apexes_risk::CompositeRiskChecker>, ()>((), checker.clone())
        .unwrap();
    let (manager, mut config, health) = fixture.manager(&registry).await;
    let mut independent_opening_balances = config
        .initial_balances
        .iter()
        .map(|(a, v)| (a.clone(), *v))
        .collect::<Vec<_>>();
    independent_opening_balances.sort_by(|a, b| a.0.cmp(&b.0));
    let mut expected_ledger_balances = config.initial_balances.clone();
    *expected_ledger_balances.entry("BTC".into()).or_default() += dec!(1);
    *expected_ledger_balances.entry("USDT".into()).or_default() -= dec!(100);
    let mut expected_ledger_balances = expected_ledger_balances.into_iter().collect::<Vec<_>>();
    expected_ledger_balances.sort_by(|a, b| a.0.cmp(&b.0));

    let market_config = apexes_risk::MarketConditionConfig {
        volatility_threshold: dec!(1000),
        jump_threshold_pct: dec!(0.10),
        sensitivity: dec!(1),
        volatility_window: 3,
        price_source: apexes_risk::PriceSource::Trade,
        account_equity_volatility_threshold: None,
        include_spot: false,
    };
    config.market_condition_config = Some(market_config.clone());
    let table = apexes_strategy::MarginTierTable {
        tiers: vec![apexes_strategy::MarginTier {
            notional_floor: dec!(0),
            max_leverage: dec!(10),
            maintenance_margin_rate: dec!(0.01),
            maintenance_amount: dec!(0),
        }],
    };
    config.margin_tiers.insert("BTCUSDT".into(), table.clone());
    let pool = sqlx::PgPool::connect(&fixture.url).await.unwrap();
    let driver_pool = pool.clone();
    let (updates, stream) = futures::channel::mpsc::unbounded();
    let driver = tokio::spawn(async move {
        let (id, exchange_id, _) =
            wait_for_callback_order(&driver_pool, uuid::Uuid::nil(), false).await;
        // Preserve an independent copy of the synthetic exchange fixture;
        // do not reconstruct the comparison evidence from the database.
        let trade = ExchangeFill {
            exchange_trade_id: "1001".into(),
            price: dec!(100),
            quantity: dec!(1),
            fee: dec!(0),
            fee_currency: None,
            filled_at: Utc::now(),
        };
        gateway.set_fills_for_order(id, vec![trade.clone()]);
        gateway.set_exchange_state(id, OrderStatus::Filled);
        updates
            .unbounded_send(ExchangeUpdate {
                client_order_id: id,
                exchange_order_id: exchange_id.clone(),
                status: OrderStatus::Filled,
            })
            .unwrap();
        (
            id,
            apexes_oms::TerminalOrderEvidence {
                client_order_id: id,
                venue: Venue::Binance,
                asset_class: AssetClass::Spot,
                symbol: "BTCUSDT".into(),
                side: Side::Buy,
                remote: apexes_oms::RemoteTerminalEvidence::Found {
                    exchange_order_id: exchange_id.unwrap(),
                    execution: apexes_oms::OrderExecutionSnapshot {
                        status: OrderStatus::Filled,
                        executed_quantity: dec!(1),
                    },
                    trades: vec![trade],
                },
            },
        )
    });
    let opening_dir =
        std::env::temp_dir().join(format!("apexes-limit-opening-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir(&opening_dir).unwrap();
    let opening_path = opening_dir.join("opening.json");
    let (opening_sender, opening_receiver) = oneshot::channel();
    let (stop, receiver) = oneshot::channel();
    let (report, receipt, captured) = tokio::time::timeout(
        Duration::from_secs(10),
        apexes_live_trading::run_live_trading_with_opening_risk_handoff_on_stop(
            config,
            &registry,
            execution_startup(selection.clone(), stop, false),
            manager,
            stream,
            receiver,
            apexes_live_trading::OpeningRiskHandoff {
                path: opening_path.clone(),
                digest: opening_sender,
            },
        ),
    )
    .await
    .unwrap()
    .unwrap();
    let opening_digest = opening_receiver.await.unwrap();
    let opening_receipt =
        apexes_live_trading::OpeningRiskReceipt::read(&opening_path, &opening_digest).unwrap();
    std::fs::remove_dir_all(opening_dir).unwrap();
    let (id, evidence) = driver.await.unwrap();
    // The supplemental fill arrives after the only market sample.
    let samples = captured.equity_observations.as_ref().unwrap();
    assert_eq!(samples.len(), 1);
    assert_eq!(samples[0].applied_fills, 0);
    assert_eq!(samples[0].observation, 1);
    assert_eq!(samples[0].valuation, Some(dec!(100000)));
    assert_eq!(samples[0].funding_boundary, cursor().observed_at);
    assert_eq!(
        samples[0].inputs,
        vec![apexes_backtest::observation_receipt::EquityBalanceInput {
            asset: "USDT".into(),
            balance: dec!(100000),
            mark: None,
        }]
    );
    captured.qualify_equity_observations(samples).unwrap();
    let mut wrong = samples.clone();
    wrong[0].applied_fills = 1;
    assert!(captured.qualify_equity_observations(&wrong).is_err());
    let acceptances = captured.order_acceptances.as_ref().unwrap();
    assert_eq!(
        acceptances,
        &vec![
            apexes_backtest::observation_receipt::OrderAcceptanceObservation {
                observation: 1,
                applied_fills: 0,
                intent_ordinal: 1,
                returned: apexes_backtest::observation_receipt::AcceptedRiskOrder::Direct(id),
                at: cursor().observed_at + chrono::TimeDelta::seconds(1),
                venue: Venue::Binance,
                symbol: "BTCUSDT".into(),
                asset_class: AssetClass::Spot,
                side: Side::Buy,
                quantity: dec!(1),
            }
        ]
    );
    captured.qualify_order_acceptances(acceptances).unwrap();
    let mut wrong_acceptances = acceptances.clone();
    wrong_acceptances[0].quantity = dec!(2);
    assert!(
        captured
            .qualify_order_acceptances(&wrong_acceptances)
            .is_err()
    );
    assert_eq!(report.trades.len(), 1);
    assert_eq!(report.trades[0].order_id, id);
    assert!(!health.is_engaged(), "{:?}", health.reason());
    assert_eq!(receipt.last_intent, 1);
    assert_eq!((receipt.order_count, receipt.fill_count), (1, 1));
    assert!(receipt.fill_sequence > 0 && receipt.terminal_sequence > 0);
    assert_eq!(receipt.checkpoint.cursor.ordinal, cursor().ordinal + 1);
    assert_eq!(
        receipt.checkpoint.cursor.observed_at,
        cursor().observed_at + chrono::TimeDelta::seconds(1)
    );
    assert_eq!(receipt.checkpoint.identity, identity());
    let (stored_scope, stored_terminal): (uuid::Uuid, i64) =
        sqlx::query_as("SELECT intent_scope,terminal_delivery_seq FROM orders WHERE id=$1")
            .bind(id.0)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(stored_scope, receipt.run_scope);
    assert_eq!(stored_terminal, receipt.terminal_sequence);
    let stored_fill: i64 = sqlx::query_scalar("SELECT delivery_seq FROM fills WHERE order_id=$1")
        .bind(id.0)
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(stored_fill, receipt.fill_sequence);

    // Reopen the acknowledged boundary under each inherited isolation
    // default, keeping the independently selected receipt unchanged.
    for (option, expected) in [
        ("repeatable%20read", "repeatable read"),
        ("serializable", "serializable"),
    ] {
        let url = format!(
            "{}&options[default_transaction_isolation]={option}",
            fixture.url
        );
        let isolation_pool = sqlx::PgPool::connect(&url).await.unwrap();
        let actual: String = sqlx::query_scalar("SHOW default_transaction_isolation")
            .fetch_one(&isolation_pool)
            .await
            .unwrap();
        assert_eq!(actual, expected);
        isolation_pool.close().await;
        let mut inspector = OrderStore::new(&url).await.unwrap();
        inspector.bind_spot_inventory(OWNER).await.unwrap();
        inspector.verify_coherent_boundary(&receipt).await.unwrap();
        let refused = commit_journal_mutation_during_head_wait(
            &pool,
            inspector.verify_coherent_boundary(&receipt),
        )
        .await;
        assert!(
            matches!(
                refused,
                Err(apexes_oms::CheckpointStoreError::JournalChanged)
            ),
            "boundary verifier accepted stale journal: {refused:?}"
        );
        inspector.verify_coherent_boundary(&receipt).await.unwrap();
        let refused = commit_journal_mutation_during_head_wait(
            &pool,
            inspector.inspect_coherent_recovery(selection.receipt(), &receipt, OWNER_SHA256, &url),
        )
        .await;
        assert!(
            matches!(
                refused,
                Err(apexes_oms::CheckpointStoreError::JournalChanged)
            ),
            "detached recovery inspector accepted stale journal"
        );
        let snapshot = inspector
            .inspect_coherent_recovery(selection.receipt(), &receipt, OWNER_SHA256, &url)
            .await
            .unwrap();
        assert_eq!(snapshot.orders.len() as i64, receipt.order_count);
        assert_eq!(snapshot.fills.len() as i64, receipt.fill_count);
        assert_eq!(fixture.claim_count().await, 1);
        drop(inspector);
    }
    let mut store = fixture.store().await;
    store.verify_coherent_boundary(&receipt).await.unwrap();
    let migration = hold_ems_schema_guard(&pool).await;
    assert!(matches!(
        store.verify_coherent_boundary(&receipt).await,
        Err(apexes_oms::CheckpointStoreError::Database)
    ));
    assert!(matches!(
        store
            .inspect_coherent_recovery(selection.receipt(), &receipt, OWNER_SHA256, &fixture.url)
            .await,
        Err(apexes_oms::CheckpointStoreError::Database)
    ));
    // This guard belongs to the bound schema, not the entire database.
    let independent = Fixture::new().await;
    let independent_selection = independent.seed().await;
    let mut independent_store = independent.store().await;
    independent_store
        .inspect_opening_checkpoint(
            independent_selection.receipt(),
            OWNER_SHA256,
            &independent.url,
        )
        .await
        .unwrap();
    drop(independent_store);
    independent.cleanup().await;
    migration.rollback().await.unwrap();
    store.verify_coherent_boundary(&receipt).await.unwrap();
    let snapshot = store
        .inspect_coherent_recovery(selection.receipt(), &receipt, OWNER_SHA256, &fixture.url)
        .await
        .unwrap();
    assert_eq!(snapshot.orders.len() as i64, receipt.order_count);
    assert_eq!(snapshot.fills.len() as i64, receipt.fill_count);
    assert_eq!(snapshot.fill_delivery_order, vec![snapshot.fills[0].id]);
    assert_eq!(
        snapshot.terminal_delivery_order,
        vec![snapshot.orders[0].id.0]
    );
    assert_eq!(fixture.claim_count().await, 1);
    for statement in [
        "LOCK TABLE strategy_checkpoint_boundary IN ROW EXCLUSIVE MODE NOWAIT",
        "LOCK TABLE strategy_checkpoint_head IN ACCESS EXCLUSIVE MODE NOWAIT",
        "LOCK TABLE orders IN ROW EXCLUSIVE MODE NOWAIT",
        "LOCK TABLE fills IN ROW EXCLUSIVE MODE NOWAIT",
    ] {
        let mut blocker = pool.begin().await.unwrap();
        sqlx::query(statement).execute(&mut *blocker).await.unwrap();
        assert!(
            tokio::time::timeout(
                Duration::from_secs(10),
                store.verify_coherent_boundary(&receipt)
            )
            .await
            .expect("boundary verification must refuse within the database bound")
            .is_err(),
            "boundary verification accepted {statement}"
        );
        assert!(
            tokio::time::timeout(
                Duration::from_secs(10),
                store.inspect_coherent_recovery(
                    selection.receipt(),
                    &receipt,
                    OWNER_SHA256,
                    &fixture.url
                )
            )
            .await
            .expect("detached inspection must refuse within the database bound")
            .is_err(),
            "detached inspection accepted {statement}"
        );
        blocker.rollback().await.unwrap();
        store.verify_coherent_boundary(&receipt).await.unwrap();
        let snapshot = store
            .inspect_coherent_recovery(selection.receipt(), &receipt, OWNER_SHA256, &fixture.url)
            .await
            .unwrap();
        assert_eq!(snapshot.orders.len() as i64, receipt.order_count);
        assert_eq!(snapshot.fills.len() as i64, receipt.fill_count);
    }
    let mut blocker = pool.begin().await.unwrap();
    sqlx::query("SELECT singleton FROM strategy_checkpoint_startup_claim FOR UPDATE")
        .execute(&mut *blocker)
        .await
        .unwrap();
    assert!(
        tokio::time::timeout(
            Duration::from_secs(10),
            store.inspect_coherent_recovery(
                selection.receipt(),
                &receipt,
                OWNER_SHA256,
                &fixture.url
            )
        )
        .await
        .expect("locked claim must refuse within the database bound")
        .is_err()
    );
    blocker.rollback().await.unwrap();
    store
        .inspect_coherent_recovery(selection.receipt(), &receipt, OWNER_SHA256, &fixture.url)
        .await
        .unwrap();
    let bytes = store
        .load_strategy_checkpoint(Some(&receipt.checkpoint))
        .await
        .unwrap()
        .unwrap();
    let mut restored = Probe::new(0);
    apexes_strategy::checkpoint::restore(
        &mut restored,
        Probe::new(0),
        &bytes,
        &identity(),
        receipt.checkpoint.cursor,
    )
    .unwrap();
    // market decision + direct attempt + fill + terminal callback.
    assert_eq!(restored.value, 42 + 1 + 10 + 100 + 1000);
    assert!(
        store
            .load_strategy_checkpoint(Some(selection.receipt()))
            .await
            .is_err()
    );
    // An exact plain retry cannot overwrite/detach the coherent evidence.
    assert!(
        store
            .publish_strategy_checkpoint(
                Some(selection.receipt()),
                &identity(),
                receipt.checkpoint.cursor,
                &bytes
            )
            .await
            .is_err()
    );
    let mut false_receipt = receipt.clone();
    false_receipt.last_intent += 1;
    assert!(
        store
            .verify_coherent_boundary(&false_receipt)
            .await
            .is_err()
    );
    // Select the actual acknowledged coherent receipt independently
    // of the database and verify a post-execution preview after reopening.
    let coherent =
        apexes_live_trading::CoherentRecoverySelection::new(selection.clone(), receipt.clone())
            .unwrap();
    let dir = std::env::temp_dir().join(format!(
        "apexes-coherent-selection-{}",
        uuid::Uuid::new_v4()
    ));
    std::fs::create_dir(&dir).unwrap();
    let path = dir.join("coherent.json");
    coherent.write_new(&path).unwrap();
    let coherent = apexes_live_trading::CoherentRecoverySelection::read(&path).unwrap();
    // Actual completed iteration capture, compared to independent
    // mock-source fixtures. The first depth event was filtered.
    use apexes_backtest::observation_receipt::{CompletedObservation, ObservationClock};
    let ledger_evidence = captured.ledger.as_ref().unwrap();
    assert_eq!(
        ledger_evidence.scope,
        vec![(Venue::Binance, "BTCUSDT".into())]
    );
    assert_eq!(ledger_evidence.balances, expected_ledger_balances);
    assert_eq!(ledger_evidence.positions.len(), 1);
    assert_eq!(ledger_evidence.positions[0].quantity, dec!(1));
    assert_eq!(ledger_evidence.positions[0].average_entry_price, dec!(100));
    assert!(ledger_evidence.realized_pnl.is_empty());
    let attribution = ledger_evidence.fee_valuation.as_ref().unwrap();
    assert_eq!(attribution.accounts.len(), 1);
    let account = &attribution.accounts[0];
    assert_eq!(account.symbol, "BTCUSDT");
    assert_eq!(account.venue, Venue::Binance);
    assert_eq!(account.base, "BTC");
    assert_eq!(account.quote, "USDT");
    assert_eq!(account.gross_quantity, dec!(1));
    assert_eq!(account.entry, dec!(100));
    assert_eq!(account.gross_realized, dec!(0));
    assert_eq!(account.historical_fee, dec!(0));
    assert_eq!(account.missing_execution_valuations, 0);
    assert!(account.fees.is_empty());
    assert!(account.external_fees.is_empty());
    let decisions = attribution.decisions.as_ref().unwrap();
    assert_eq!(decisions.len(), 1);
    let observed_fill_id = decisions[0].fill_id;
    assert_eq!(
        captured.fill_observation_prefixes.as_deref(),
        Some(
            &[apexes_live_trading::FillObservationPrefix {
                fill_id: report.trades[0].id,
                observations: 1,
            }][..]
        )
    );
    assert_eq!(decisions[0].symbol, "BTCUSDT");
    assert_eq!(decisions[0].price, dec!(100));
    assert_eq!(decisions[0].fee, dec!(0));
    assert_eq!(decisions[0].value, Some(dec!(0)));
    assert_eq!(
        decisions[0].source,
        apexes_backtest::fee_evidence::FeeDecisionSource::Zero
    );

    assert_eq!(attribution.prices.len(), 1);
    assert_eq!(attribution.prices[0].observations.len(), 1);
    assert_eq!(attribution.prices[0].observations[0].1, dec!(100));

    let registered = captured.registered_risk.as_ref().unwrap();
    assert!(!registered.has_unsupported_slots());
    let aliases = registered.aliases.as_ref().unwrap();
    assert_eq!(aliases.pre_trade, vec![None, None, None, Some(0), Some(1)]);
    assert_eq!(aliases.position, vec![Some(0)]);
    assert_eq!(aliases.in_trade, vec![Some(1)]);
    assert!(aliases.market_condition.is_empty());

    assert!(!captured.market_monitor_unqualified);
    assert!(!captured.margin_monitor_unqualified);
    let market = captured.market_monitor.as_ref().unwrap();
    assert_eq!(market.config, market_config);
    assert_eq!(market.symbols.len(), 1);
    assert_eq!(market.symbols[0].symbol, "BTCUSDT");
    assert_eq!(market.symbols[0].volatility.sample_count(), 1);
    assert_eq!(
        captured.margin_tiers.as_ref().unwrap(),
        &vec![("BTCUSDT".into(), table.clone())]
    );

    let opening_risk = captured.opening_risk.as_ref().unwrap();
    assert_eq!(
        opening_risk.registered_risk.as_ref(),
        Some(&candidate_snapshot)
    );
    assert_ne!(opening_risk.registered_risk.as_ref(), Some(registered));
    assert!(
        opening_risk
            .market_monitor
            .as_ref()
            .unwrap()
            .symbols
            .is_empty()
    );
    assert_eq!(registered, &checker.inspect_registered_state().unwrap());
    assert!(
        matches!(&registered.pre_trade[0], apexes_risk::RegisteredRiskState::Limits(s)
        if s.trade_count==1 && s.traded_volume==dec!(1) && s.limits==risk_limits)
    );
    assert_eq!(registered.pre_trade.len(), 5);
    assert!(
        matches!(&registered.pre_trade[4], apexes_risk::RegisteredRiskState::Circuit(c) if c.account_tripped)
    );
    assert_eq!(registered.in_trade[0], registered.pre_trade[4]);
    assert!(
        matches!(&registered.pre_trade[1], apexes_risk::RegisteredRiskState::SymbolVenueList(s)
        if s.symbols == apexes_risk::ListState::Whitelist(vec!["BTCUSDT".into()])
        && s.venues == apexes_risk::ListState::Whitelist(vec![Venue::Binance]))
    );
    assert_eq!(
        registered.pre_trade[2],
        apexes_risk::RegisteredRiskState::SelfTradePreventer { version: 1 }
    );
    assert!(
        matches!(&registered.pre_trade[3], apexes_risk::RegisteredRiskState::Margin(s)
        if s.warning_threshold == dec!(1.5) && s.tripped_symbols.is_empty())
    );
    assert_eq!(
        registered.position.as_ref().unwrap(),
        &vec![registered.pre_trade[3].clone()]
    );
    assert_eq!(captured.receipt.clock, ObservationClock::SourceAvailability);
    assert_eq!(captured.receipt.predecessor, selection.receipt().cursor);
    assert_eq!(captured.receipt.through, receipt.checkpoint.cursor);
    let expected_records = vec![CompletedObservation {
        cursor: receipt.checkpoint.cursor,
        event: sample_events().pop().unwrap(),
    }];
    let scope = vec![(Venue::Binance, "BTCUSDT".to_string())];
    assert_eq!(captured.scope, scope);
    assert_eq!(captured.records, expected_records);
    captured.receipt.verify(&scope, &expected_records).unwrap();
    assert!(receipt.capture_sha256.is_some());
    let recovered = coherent
        .inspect_durable_capture(&mut store, &fixture.url)
        .await
        .unwrap();
    assert_eq!(recovered, captured);
    let candidate_market = apexes_risk::MarketConditionMonitor::new(market_config.clone())
        .inspect_checkpoint()
        .unwrap();
    let independent_scope = vec![(Venue::Binance, "BTCUSDT".to_string())];
    let independent_tiers = vec![("BTCUSDT".to_string(), table)];
    recovered
        .qualify_offline_risk_candidate(
            &independent_scope,
            Some(&candidate_snapshot),
            Some(&candidate_market),
            Some(&independent_tiers),
        )
        .unwrap();
    recovered
        .qualify_isolated_risk_restoration(
            &independent_scope,
            Some(&candidate_snapshot),
            Some(&candidate_market),
            Some(&independent_tiers),
        )
        .unwrap();
    assert!(
        recovered
            .qualify_isolated_risk_restoration(
                &independent_scope,
                Some(registered),
                Some(&candidate_market),
                Some(&independent_tiers),
            )
            .is_err()
    );
    assert!(
        recovered
            .qualify_isolated_risk_restoration(
                &independent_scope,
                Some(&candidate_snapshot),
                None,
                Some(&independent_tiers),
            )
            .is_err()
    );
    assert_eq!(
        candidate_snapshot,
        candidate.inspect_registered_state().unwrap()
    );
    assert!(
        recovered
            .qualify_offline_risk_candidate(
                &independent_scope,
                Some(registered),
                Some(&candidate_market),
                Some(&independent_tiers)
            )
            .is_err()
    );
    assert!(
        recovered
            .qualify_offline_risk_candidate(
                &independent_scope,
                Some(&candidate_snapshot),
                None,
                Some(&independent_tiers)
            )
            .is_err()
    );
    assert!(
        recovered
            .qualify_offline_risk_candidate(
                &independent_scope,
                Some(&candidate_snapshot),
                Some(&candidate_market),
                None
            )
            .is_err()
    );
    assert!(
        recovered
            .qualify_offline_risk_candidate(
                &[(Venue::Binance, "ETHUSDT".into())],
                Some(&candidate_snapshot),
                Some(&candidate_market),
                Some(&independent_tiers)
            )
            .is_err()
    );

    let mut invalid_prefix = captured.clone();
    invalid_prefix.fill_observation_prefixes.as_mut().unwrap()[0].observations = 2;
    assert!(invalid_prefix.encode_durable().is_err());
    invalid_prefix
        .fill_observation_prefixes
        .as_mut()
        .unwrap()
        .clear();
    assert!(invalid_prefix.encode_durable().is_err());
    let mut legacy = captured.clone();
    legacy.fill_observation_prefixes = None;
    assert!(legacy.encode_durable().is_err());
    legacy.risk_fill_observations = None;
    let legacy_bytes = legacy.encode_durable().unwrap();
    assert_eq!(
        apexes_backtest::observation_receipt::CapturedObservations::decode_durable(
            &legacy_bytes,
            selection.receipt().cursor,
            receipt.checkpoint.cursor,
        )
        .unwrap(),
        legacy,
    );
    let original = captured.encode_durable().unwrap();
    for damaged in [Some(vec![1u8]), None] {
        sqlx::query("UPDATE strategy_checkpoint_boundary SET capture=$1 WHERE singleton")
            .bind(damaged)
            .execute(&pool)
            .await
            .unwrap();
        assert!(store.verify_coherent_boundary(&receipt).await.is_err());
        assert!(
            coherent
                .inspect_durable_capture(&mut store, &fixture.url)
                .await
                .is_err()
        );
    }
    sqlx::query("UPDATE strategy_checkpoint_boundary SET capture=$1 WHERE singleton")
        .bind(original)
        .execute(&pool)
        .await
        .unwrap();
    assert_eq!(
        coherent
            .inspect_durable_capture(&mut store, &fixture.url)
            .await
            .unwrap(),
        captured
    );
    let records = captured.records.clone();
    let history = captured.receipt.clone();
    // Equal but malformed checkpoint identities must not be accepted simply
    // because the selected cursors and envelope digests remain unchanged.
    let mut invalid_predecessor = selection.receipt().clone();
    let mut invalid_boundary = receipt.clone();
    invalid_predecessor.identity.strategy.clear();
    invalid_boundary.checkpoint.identity = invalid_predecessor.identity.clone();
    assert!(
        apexes_live_trading::ObservationBoundaryEvidence::new(
            OWNER_SHA256.into(),
            invalid_predecessor,
            invalid_boundary,
            history.clone(),
        )
        .is_err()
    );
    let retained = apexes_live_trading::ObservationBoundaryEvidence::new(
        OWNER_SHA256.into(),
        selection.receipt().clone(),
        receipt.clone(),
        history,
    )
    .unwrap();
    let observation_path = dir.join("observation.json");
    retained.write_new(&observation_path).unwrap();
    assert!(retained.write_new(&observation_path).is_err());
    let retained =
        apexes_live_trading::ObservationBoundaryEvidence::read(&observation_path).unwrap();
    // Independently preserve the exact canonical envelope digest, separate
    // from the selected committed checkpoint and journal metadata.
    let timing_path = dir.join("selected-boundary-timing.json");
    assert!(
        retained
            .retain_selected_timing_export(
                &timing_path,
                OWNER_SHA256,
                selection.receipt(),
                &receipt,
                &scope,
                &[],
            )
            .is_err()
    );
    assert!(!timing_path.exists());
    let timing_digest = retained
        .retain_selected_timing_export(
            &timing_path,
            OWNER_SHA256,
            selection.receipt(),
            &receipt,
            &scope,
            &records,
        )
        .unwrap();
    assert!(
        retained
            .retain_selected_timing_export(
                &timing_path,
                OWNER_SHA256,
                selection.receipt(),
                &receipt,
                &scope,
                &records,
            )
            .is_err()
    );
    let timing = retained
        .read_selected_timing_export(
            &timing_path,
            &timing_digest,
            OWNER_SHA256,
            selection.receipt(),
            &receipt,
            &scope,
        )
        .unwrap();
    assert_eq!(timing.receipt, captured.receipt);
    assert_eq!(timing.records, records);
    let selected_path = dir.join("selected-observation.json");
    let selected_digest = retained.retain_selected_envelope(&selected_path).unwrap();
    assert!(retained.retain_selected_envelope(&selected_path).is_err());
    assert_eq!(
        apexes_live_trading::ObservationBoundaryEvidence::read_selected_envelope(
            &selected_path,
            &selected_digest
        )
        .unwrap(),
        retained
    );
    assert!(
        apexes_live_trading::ObservationBoundaryEvidence::read_selected_envelope(
            &selected_path,
            &"0".repeat(64)
        )
        .is_err()
    );
    let mut alternative_records = records.clone();
    if let MarketEvent::Trade(t) = &mut alternative_records[0].event {
        t.price = dec!(101);
    }
    let alternative_history = apexes_backtest::observation_receipt::ObservationReceipt::build(
        selection.receipt().cursor,
        receipt.checkpoint.cursor,
        captured.receipt.clock,
        &scope,
        &alternative_records,
    )
    .unwrap();
    let alternative = apexes_live_trading::ObservationBoundaryEvidence::new(
        OWNER_SHA256.into(),
        selection.receipt().clone(),
        receipt.clone(),
        alternative_history,
    )
    .unwrap();
    let alternative_path = dir.join("alternative-observation.json");
    let alternative_digest = alternative
        .retain_selected_envelope(&alternative_path)
        .unwrap();
    assert_ne!(selected_digest, alternative_digest);
    assert!(
        apexes_live_trading::ObservationBoundaryEvidence::read_selected_envelope(
            &alternative_path,
            &selected_digest
        )
        .is_err()
    );
    assert_eq!(
        apexes_live_trading::ObservationBoundaryEvidence::read_selected_envelope(
            &alternative_path,
            &alternative_digest
        )
        .unwrap(),
        alternative
    );
    // The file digest is necessary but not sufficient: the selected bytes
    // must also have exactly the supported canonical envelope shape.
    let mut noncanonical_bytes = std::fs::read(&selected_path).unwrap();
    noncanonical_bytes.push(b' ');
    let noncanonical_path = dir.join("noncanonical-observation.json");
    std::fs::write(&noncanonical_path, &noncanonical_bytes).unwrap();
    let noncanonical_digest = {
        use sha2::{Digest, Sha256};
        format!("{:x}", Sha256::digest(&noncanonical_bytes))
    };
    assert!(
        apexes_live_trading::ObservationBoundaryEvidence::read_selected_envelope(
            &noncanonical_path,
            &noncanonical_digest
        )
        .is_err()
    );
    let mut unknown: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&selected_path).unwrap()).unwrap();
    unknown["upstream_completeness_verified"] = serde_json::Value::Bool(true);
    let unknown_bytes = serde_json::to_vec(&unknown).unwrap();
    let unknown_path = dir.join("unknown-observation.json");
    std::fs::write(&unknown_path, &unknown_bytes).unwrap();
    let unknown_digest = {
        use sha2::{Digest, Sha256};
        format!("{:x}", Sha256::digest(&unknown_bytes))
    };
    assert!(
        apexes_live_trading::ObservationBoundaryEvidence::read_selected_envelope(
            &unknown_path,
            &unknown_digest
        )
        .is_err()
    );
    let independent_observation_receipt = retained.clone();
    coherent
        .inspect_observation_evidence(&mut store, &fixture.url, &retained, &scope, &records)
        .await
        .unwrap();
    let mut altered = records.clone();
    if let MarketEvent::Trade(t) = &mut altered[0].event {
        t.price = dec!(101);
    }
    assert!(matches!(
        coherent
            .inspect_observation_evidence(&mut store, &fixture.url, &retained, &scope, &altered)
            .await,
        Err(apexes_live_trading::CoherentInspectionError::Observation(
            apexes_live_trading::ObservationEvidenceError::History(
                apexes_backtest::observation_receipt::ObservationError::Mismatch
            )
        ))
    ));
    assert!(
        coherent
            .inspect_observation_evidence(&mut store, &fixture.url, &retained, &scope, &[])
            .await
            .is_err()
    );

    // Synthetic independent risk evidence; the current stop path does
    // not yet atomically capture its actual registered risk monitors.
    let captured_at = Utc::now();
    let limit = apexes_risk::LimitStateSnapshot {
        version: 1,
        limits: apexes_risk::RiskLimits {
            max_daily_trade_count: Some(1),
            ..Default::default()
        },
        day: Some(captured_at.date_naive()),
        trade_count: 1,
        traded_volume: dec!(1),
    };
    let risk = apexes_live_trading::RiskBoundaryEvidence::new(
        OWNER_SHA256.into(),
        receipt.clone(),
        captured_at,
        limit.clone(),
        None,
    )
    .unwrap();
    let risk_path = dir.join("risk.json");
    risk.write_new(&risk_path).unwrap();
    let risk = apexes_live_trading::RiskBoundaryEvidence::read(&risk_path).unwrap();
    coherent
        .inspect_risk_evidence(&mut store, &fixture.url, &risk, captured_at, (&limit, None))
        .await
        .unwrap();
    let reset = apexes_risk::LimitStateSnapshot {
        day: None,
        trade_count: 0,
        traded_volume: dec!(0),
        ..limit.clone()
    };
    assert!(matches!(
        coherent
            .inspect_risk_evidence(&mut store, &fixture.url, &risk, captured_at, (&reset, None))
            .await,
        Err(apexes_live_trading::CoherentInspectionError::Risk(
            apexes_live_trading::RiskEvidenceError::State(apexes_risk::RiskStateError::Mismatch)
        ))
    ));

    // Independently supplied synthetic coverage for the offline preview.
    // No live exchange lookup is performed by the inspection API.
    let started = Utc::now();
    let end = started + chrono::TimeDelta::seconds(1);
    let inspected = end + chrono::TimeDelta::seconds(1);
    let window = apexes_live_trading::RecoveryEvidenceWindow {
        terminal_window: apexes_live_trading::EvidenceWindow {
            started_at: started,
            finished_at: end,
        },
        terminal_owner_fingerprint: OWNER_SHA256.into(),
        terminal_evidence_complete: true,
        terminal_orders: vec![evidence.clone()],
        open_orders: apexes_live_trading::OpenOrderCoverage {
            window: apexes_live_trading::EvidenceWindow {
                started_at: end,
                finished_at: inspected,
            },
            venue: Venue::Binance,
            asset_class: AssetClass::Spot,
            owner_fingerprint: OWNER_SHA256.into(),
            account_wide_complete: true,
            open_order_count: 0,
            foreign_order_count: 0,
        },
    };
    coherent
        .inspect_evidence_window(&mut store, &fixture.url, &window, inspected)
        .await
        .unwrap();
    assert!(matches!(
        coherent
            .inspect_evidence_window(
                &mut store,
                &fixture.url,
                &window,
                inspected + chrono::TimeDelta::seconds(61)
            )
            .await,
        Err(
            apexes_live_trading::CoherentInspectionError::EvidenceWindow(
                apexes_live_trading::EvidenceWindowError::Stale
            )
        )
    ));
    let mut incomplete = window.clone();
    incomplete.open_orders.account_wide_complete = false;
    assert!(
        coherent
            .inspect_evidence_window(&mut store, &fixture.url, &incomplete, inspected)
            .await
            .is_err()
    );
    let mut foreign = window.clone();
    foreign.open_orders.foreign_order_count = 1;
    assert!(
        coherent
            .inspect_evidence_window(&mut store, &fixture.url, &foreign, inspected)
            .await
            .is_err()
    );

    coherent
        .inspect_terminal_evidence(&mut store, &fixture.url, std::slice::from_ref(&evidence))
        .await
        .unwrap();
    let mut revised = evidence.clone();
    if let apexes_oms::RemoteTerminalEvidence::Found { trades, .. } = &mut revised.remote {
        trades[0].fee = dec!(0.01);
    }
    assert!(matches!(
        coherent
            .inspect_terminal_evidence(&mut store, &fixture.url, &[revised])
            .await,
        Err(apexes_live_trading::CoherentInspectionError::Terminal(
            apexes_oms::TerminalAuditError::Trade
        ))
    ));
    assert!(matches!(
        coherent
            .inspect_terminal_evidence(&mut store, &fixture.url, &[])
            .await,
        Err(apexes_live_trading::CoherentInspectionError::Terminal(
            apexes_oms::TerminalAuditError::MissingOrder
        ))
    ));

    let wallet = HashMap::from([
        (
            "BTC".into(),
            apexes_live_trading::spot_recovery::SpotWalletBalance {
                free: dec!(5),
                locked: dec!(0),
            },
        ),
        (
            "USDT".into(),
            apexes_live_trading::spot_recovery::SpotWalletBalance {
                free: dec!(99900),
                locked: dec!(0),
            },
        ),
    ]);
    let instruments = base_config().instruments;
    let wallet_evidence = apexes_live_trading::WalletEvidence {
        window: apexes_live_trading::EvidenceWindow {
            started_at: inspected,
            finished_at: inspected + chrono::TimeDelta::seconds(1),
        },
        owner_fingerprint: OWNER_SHA256.into(),
        venue: Venue::Binance,
        asset_class: AssetClass::Spot,
        account_wide_complete: true,
        balances: wallet.clone(),
    };
    let wallet_at = wallet_evidence.window.finished_at;
    let source = CollectionSource {
        terminal: Some(evidence.clone()),
        owner: OWNER_SHA256.into(),
        open: 0,
        wallet: Some(
            wallet
                .iter()
                .map(|(asset, balance)| {
                    (
                        asset.clone(),
                        apexes_oms::SpotEvidenceBalance {
                            free: balance.free,
                            locked: balance.locked,
                        },
                    )
                })
                .collect(),
        ),
        trades: retained_exchange_trades_for_fixture(&fixture.url, &instruments).await,
        calls: Default::default(),
    };
    let collection_strategy = serde_json::json!({"RustNative":{"name":"fixture"}});
    let collected_receipt = coherent
        .collect_spot_evidence_receipt(
            &mut store,
            &fixture.url,
            &source,
            &collection_strategy,
            &instruments,
        )
        .await
        .unwrap();
    let path = dir.join("filled-collection.json");
    collected_receipt.write_new(&path).unwrap();
    let reopened =
        apexes_live_trading::SpotCollectionReceipt::read(&path, collected_receipt.sha256())
            .unwrap();
    let historical = coherent
        .inspect_spot_collection_receipt(
            &mut store,
            &fixture.url,
            &instruments,
            &reopened,
            collected_receipt.sha256(),
        )
        .await
        .unwrap();
    assert_eq!(historical.window.terminal_orders.len(), 1);
    assert_eq!(historical.wallet.balances, wallet);
    assert_eq!(
        *source.calls.lock().unwrap(),
        vec!["terminal", "open", "wallet", "trades"]
    );
    let mut opening_wallet = wallet_evidence.clone();
    opening_wallet.window = apexes_live_trading::EvidenceWindow {
        started_at: cursor().observed_at,
        finished_at: cursor().observed_at,
    };
    opening_wallet.balances.get_mut("BTC").unwrap().free = dec!(4);
    opening_wallet.balances.get_mut("USDT").unwrap().free = dec!(100000);
    let opening = apexes_live_trading::OpeningWalletEvidence {
        predecessor: selection.receipt().clone(),
        wallet: opening_wallet,
    };
    let ledger = coherent
        .inspect_ledger_continuity(
            &mut store,
            &fixture.url,
            (Probe::new(999), Probe::new(0)),
            &instruments,
            (&opening, &window, &wallet_evidence, wallet_at),
        )
        .await
        .unwrap();
    assert_eq!(ledger.owned_positions["BTCUSDT"].quantity, dec!(1));
    // Independently expected mock fill quantity and price, not a copy
    // of the reconstructed journal preview.
    let retained = apexes_live_trading::ClosingPositionEvidence {
        version: 1,
        owner_fingerprint: wallet_evidence.owner_fingerprint.clone(),
        boundary: receipt.clone(),
        captured_at: wallet_evidence.window.finished_at,
        symbols: vec!["BTCUSDT".into()],
        positions: vec![apexes_live_trading::ClosingSpotPosition {
            symbol: "BTCUSDT".into(),
            quantity: dec!(1),
            average_entry_price: dec!(100),
        }],
    };
    coherent
        .inspect_closing_position_evidence(
            &mut store,
            &fixture.url,
            (Probe::new(0), Probe::new(0)),
            &instruments,
            (&opening, &window, &wallet_evidence, wallet_at),
            &retained,
        )
        .await
        .unwrap();
    // The existing account fixture holds four BTC outside the session.
    // It must not be accepted as an exact local-ledger reconciliation.
    assert!(matches!(
        coherent
            .inspect_captured_ledger_reconciliation(
                &mut store,
                &fixture.url,
                (Probe::new(0), Probe::new(0)),
                &instruments,
                (&opening, &window, &wallet_evidence, wallet_at),
                &retained
            )
            .await,
        Err(apexes_live_trading::CoherentInspectionError::Ledger(
            apexes_live_trading::LedgerContinuityError::CapturedLedgerMismatch
        ))
    ));
    // Independent complete account fixture for the session-only case.
    let mut exact_opening = opening.clone();
    exact_opening.wallet.balances.get_mut("BTC").unwrap().free = dec!(0);
    let mut exact_wallet = wallet_evidence.clone();
    exact_wallet.balances.get_mut("BTC").unwrap().free = dec!(1);
    coherent
        .inspect_captured_ledger_reconciliation(
            &mut store,
            &fixture.url,
            (Probe::new(0), Probe::new(0)),
            &instruments,
            (&exact_opening, &window, &exact_wallet, wallet_at),
            &retained,
        )
        .await
        .unwrap();
    coherent
        .inspect_captured_realized_pnl(
            &mut store,
            &fixture.url,
            (Probe::new(0), Probe::new(0)),
            &instruments,
            (&exact_opening, &window, &exact_wallet, wallet_at),
            &retained,
        )
        .await
        .unwrap();
    coherent
        .inspect_captured_direct_fees(
            &mut store,
            &fixture.url,
            (Probe::new(0), Probe::new(0)),
            &instruments,
            (&exact_opening, &window, &exact_wallet, wallet_at),
            &retained,
        )
        .await
        .unwrap();
    let third_asset_rates = apexes_live_trading::ThirdAssetFeeEvidence {
        version: 1,
        boundary: receipt.clone(),
        owner_fingerprint: wallet_evidence.owner_fingerprint.clone(),
        rates: vec![],
    };
    coherent
        .inspect_captured_third_asset_fees(
            &mut store,
            &fixture.url,
            (Probe::new(0), Probe::new(0)),
            &instruments,
            (&exact_opening, &window, &exact_wallet, wallet_at),
            (&retained, &third_asset_rates),
        )
        .await
        .unwrap();
    coherent
        .inspect_captured_fee_decisions(
            &mut store,
            &fixture.url,
            (Probe::new(0), Probe::new(0)),
            &instruments,
            (&exact_opening, &window, &exact_wallet, wallet_at),
            (&retained, &third_asset_rates),
        )
        .await
        .unwrap();
    coherent
        .inspect_captured_fee_bearing_pnl(
            &mut store,
            &fixture.url,
            (Probe::new(0), Probe::new(0)),
            &instruments,
            (&exact_opening, &window, &exact_wallet, wallet_at),
            (&retained, &third_asset_rates),
        )
        .await
        .unwrap();
    let marks = apexes_live_trading::ClosingFeeMarkEvidence {
        version: 1,
        boundary: receipt.clone(),
        owner_fingerprint: exact_opening.wallet.owner_fingerprint.clone(),
        rates: vec![],
        symbols: vec![apexes_live_trading::ClosingFeeRevaluation {
            symbol: "BTCUSDT".into(),
            fee_at_execution: dec!(0),
            fee_at_mark: dec!(0),
            fee_revaluation: dec!(0),
        }],
    };
    coherent
        .inspect_captured_fee_revaluation(
            &mut store,
            &fixture.url,
            (Probe::new(0), Probe::new(0)),
            &instruments,
            (&exact_opening, &window, &exact_wallet, wallet_at),
            (&retained, &third_asset_rates, &marks),
        )
        .await
        .unwrap();
    let allocation = apexes_live_trading::OpeningTrackedAssetEvidence {
        version: 1,
        predecessor: exact_opening.predecessor.clone(),
        owner_fingerprint: exact_opening.wallet.owner_fingerprint.clone(),
        captured_at: exact_opening.wallet.window.finished_at,
        balances: independent_opening_balances,
    };
    coherent
        .inspect_external_fee_ownership(
            &mut store,
            &fixture.url,
            (Probe::new(0), Probe::new(0)),
            &instruments,
            (&exact_opening, &window, &exact_wallet, wallet_at),
            (&retained, &allocation),
        )
        .await
        .unwrap();
    coherent
        .inspect_combined_fee_evidence(
            &mut store,
            &fixture.url,
            (Probe::new(0), Probe::new(0)),
            &instruments,
            (&exact_opening, &window, &exact_wallet, wallet_at),
            (&retained, &allocation, &third_asset_rates, &marks),
        )
        .await
        .unwrap();
    let scope = apexes_live_trading::ConversionScopeEvidence {
        version: 1,
        boundary: receipt.clone(),
        owner_fingerprint: exact_opening.wallet.owner_fingerprint.clone(),
        instruments: vec![apexes_live_trading::EvidenceInstrumentScope {
            venue: Venue::Binance,
            symbol: "BTCUSDT".into(),
            base: "BTC".into(),
            quote: "USDT".into(),
            role: apexes_live_trading::EvidenceInstrumentRole::StrategyInventory,
        }],
    };
    coherent
        .inspect_conversion_scope_evidence(&mut store, &fixture.url, &instruments, &scope)
        .await
        .unwrap();
    coherent
        .inspect_conversion_price_provenance(
            &mut store,
            &fixture.url,
            &instruments,
            (&scope, &independent_observation_receipt),
        )
        .await
        .unwrap();
    coherent
        .inspect_retained_fill_observation_availability(
            &mut store,
            &fixture.url,
            &instruments,
            (&scope, &independent_observation_receipt),
        )
        .await
        .unwrap();
    // Independently selected empty conversion source: the actual durable
    // journal has one fee-free fill, so no third-asset or closing rates.
    Box::pin(qualify_selected_fee_journal_fixture(
        &coherent,
        &mut store,
        &fixture.url,
        &instruments,
        (&exact_opening, &exact_wallet, &allocation),
        (&scope, &independent_observation_receipt, &window, wallet_at),
        &marks,
        false,
        vec![],
        None,
    ))
    .await;
    coherent
        .inspect_isolated_ledger_application(
            &mut store,
            &fixture.url,
            (Probe::new(0), Probe::new(0)),
            &instruments,
            (&exact_opening, &window, &exact_wallet, wallet_at),
            (
                (&retained, &allocation, &third_asset_rates, &marks),
                (&scope, &independent_observation_receipt),
            ),
        )
        .await
        .unwrap();
    let mut transition = apexes_live_trading::TransitionEvidence {
        instruments: &instruments,
        opening: &exact_opening,
        window: &window,
        closing: &exact_wallet,
        inspected_at: wallet_at,
        positions: &retained,
        allocation: &allocation,
        fees: &third_asset_rates,
        marks: &marks,
        conversion: &scope,
        observations: &independent_observation_receipt,
        registered_risk: Some(&candidate_snapshot),
        market_monitor: Some(&candidate_market),
        margin_tiers: Some(&independent_tiers),
    };
    coherent
        .inspect_independent_equity_replay(
            &mut store,
            &fixture.url,
            (Probe::new(0), Probe::new(0)),
            &transition,
        )
        .await
        .unwrap();
    coherent
        .inspect_independent_limit_replay(
            &mut store,
            &fixture.url,
            (Probe::new(0), Probe::new(0)),
            &transition,
            apexes_live_trading::OpeningRiskReceiptSelection {
                receipt: &opening_receipt,
                sha256: &opening_digest,
            },
        )
        .await
        .unwrap();
    assert!(
        coherent
            .inspect_independent_limit_replay(
                &mut store,
                &fixture.url,
                (Probe::new(0), Probe::new(0)),
                &transition,
                apexes_live_trading::OpeningRiskReceiptSelection {
                    receipt: &opening_receipt,
                    sha256: &"0".repeat(64)
                },
            )
            .await
            .is_err()
    );
    let callbacks = captured.risk_fill_observations.as_ref().unwrap();
    assert_eq!(callbacks.len(), 1);
    assert_eq!(callbacks[0].fill_id, report.trades[0].id);
    assert_eq!(callbacks[0].observations, 1);
    assert_eq!(callbacks[0].applied_fills, 1);
    assert_eq!(callbacks[0].positions, vec![("BTCUSDT".into(), dec!(1))]);
    assert_eq!(callbacks[0].balances, expected_ledger_balances);
    captured.qualify_risk_fills(callbacks).unwrap();
    let mut wrong = callbacks.clone();
    wrong[0].balances[0].1 += dec!(1);
    assert!(captured.qualify_risk_fills(&wrong).is_err());
    coherent
        .inspect_independent_circuit_replay(
            &mut store,
            &fixture.url,
            (Probe::new(0), Probe::new(0)),
            &transition,
            apexes_live_trading::OpeningRiskReceiptSelection {
                receipt: &opening_receipt,
                sha256: &opening_digest,
            },
        )
        .await
        .unwrap();
    let ticks = captured.margin_ticks.as_ref().unwrap();
    assert_eq!(ticks.len(), 1);
    assert_eq!(ticks[0].observation, 1);
    assert_eq!(ticks[0].applied_fills, 0);
    assert_eq!(ticks[0].funding_boundary, cursor().observed_at);
    assert!(ticks[0].statuses.is_empty());
    captured.qualify_margin_ticks(ticks).unwrap();
    let mut wrong_ticks = ticks.clone();
    wrong_ticks[0].applied_fills = 1;
    assert!(captured.qualify_margin_ticks(&wrong_ticks).is_err());
    coherent
        .inspect_independent_margin_replay(
            &mut store,
            &fixture.url,
            (Probe::new(0), Probe::new(0)),
            &transition,
            apexes_live_trading::OpeningRiskReceiptSelection {
                receipt: &opening_receipt,
                sha256: &opening_digest,
            },
        )
        .await
        .unwrap();
    let witness = coherent
        .inspect_offline_transition(
            &mut store,
            &fixture.url,
            (Probe::new(0), Probe::new(0)),
            &transition,
        )
        .await
        .unwrap();
    let witness_path = dir.join("offline-transition.json");
    witness.write_new(&witness_path).unwrap();
    assert!(witness.write_new(&witness_path).is_err());
    let reopened = apexes_live_trading::OfflineTransitionWitness::read(&witness_path).unwrap();
    let independently_requalified = coherent
        .inspect_offline_transition(
            &mut store,
            &fixture.url,
            (Probe::new(0), Probe::new(0)),
            &transition,
        )
        .await
        .unwrap();
    reopened.compare(&independently_requalified).unwrap();
    transition.inspected_at += chrono::TimeDelta::milliseconds(1);
    let later = coherent
        .inspect_offline_transition(
            &mut store,
            &fixture.url,
            (Probe::new(0), Probe::new(0)),
            &transition,
        )
        .await
        .unwrap();
    assert!(reopened.compare(&later).is_err());
    transition.market_monitor = None;
    assert!(
        coherent
            .inspect_offline_transition(
                &mut store,
                &fixture.url,
                (Probe::new(0), Probe::new(0)),
                &transition,
            )
            .await
            .is_err()
    );
    let mut changed: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&witness_path).unwrap()).unwrap();
    changed["body"]["evidence_sha256"] = serde_json::Value::String("0".repeat(64));
    let changed_path = dir.join("altered-transition.json");
    std::fs::write(&changed_path, serde_json::to_vec(&changed).unwrap()).unwrap();
    assert!(apexes_live_trading::OfflineTransitionWitness::read(&changed_path).is_err());
    let mut wrong_allocation = allocation.clone();
    wrong_allocation.balances[0].1 += dec!(1);
    assert!(
        coherent
            .inspect_isolated_ledger_application(
                &mut store,
                &fixture.url,
                (Probe::new(0), Probe::new(0)),
                &instruments,
                (&exact_opening, &window, &exact_wallet, wallet_at),
                (
                    (&retained, &wrong_allocation, &third_asset_rates, &marks),
                    (&scope, &independent_observation_receipt)
                ),
            )
            .await
            .is_err()
    );
    // Select the independent opening history, ending at the original
    // checkpoint. This fee-free fixture cannot prove external-fee continuity.
    let opening_cursor = apexes_strategy::checkpoint::StateCursor {
        ordinal: cursor().ordinal - 1,
        observed_at: cursor().observed_at - chrono::TimeDelta::minutes(6),
    };
    let mut opening_event = records[0].event.clone();
    if let MarketEvent::Trade(t) = &mut opening_event {
        t.timestamp = cursor().observed_at;
    } else {
        panic!("expected trade fixture");
    }
    let opening_records = vec![CompletedObservation {
        cursor: cursor(),
        event: opening_event,
    }];
    let opening_history = apexes_backtest::observation_receipt::ObservationReceipt::build(
        opening_cursor,
        cursor(),
        ObservationClock::SourceAvailability,
        &[(Venue::Binance, "BTCUSDT".into())],
        &opening_records,
    )
    .unwrap();
    let opening_receipt = apexes_live_trading::OpeningObservationEvidence::new(
        OWNER_SHA256.into(),
        selection.receipt().clone(),
        opening_history,
    )
    .unwrap();
    let opening_path = dir.join("opening-observations.json");
    opening_receipt.write_new(&opening_path).unwrap();
    assert!(opening_receipt.write_new(&opening_path).is_err());
    let opening_receipt =
        apexes_live_trading::OpeningObservationEvidence::read(&opening_path).unwrap();
    let preview = coherent
        .inspect_opening_valuation_preview(
            &mut store,
            &fixture.url,
            &instruments,
            (
                &scope,
                &independent_observation_receipt,
                &opening_receipt,
                &opening_records,
            ),
        )
        .await
        .unwrap();
    assert_eq!(preview.compared_fills, 1);
    assert_eq!(preview.missing_after_warmup, 0);
    assert!(preview.differences.is_empty());
    let mut altered_opening = opening_records.clone();
    if let MarketEvent::Trade(t) = &mut altered_opening[0].event {
        t.price += dec!(1);
    }
    assert!(
        coherent
            .inspect_opening_valuation_preview(
                &mut store,
                &fixture.url,
                &instruments,
                (
                    &scope,
                    &independent_observation_receipt,
                    &opening_receipt,
                    &altered_opening
                ),
            )
            .await
            .is_err()
    );
    let prefix = apexes_live_trading::FillObservationAvailability {
        version: 1,
        boundary: receipt.clone(),
        owner_fingerprint: exact_opening.wallet.owner_fingerprint.clone(),
        prefixes: vec![apexes_live_trading::FillObservationPrefix {
            fill_id: observed_fill_id,
            observations: 1,
        }],
    };
    coherent
        .inspect_fill_observation_availability(
            &mut store,
            &fixture.url,
            &instruments,
            (&scope, &independent_observation_receipt, &prefix),
        )
        .await
        .unwrap();
    let mut changed = retained.clone();
    changed.positions[0].average_entry_price = dec!(101);
    assert!(matches!(
        coherent
            .inspect_closing_position_evidence(
                &mut store,
                &fixture.url,
                (Probe::new(0), Probe::new(0)),
                &instruments,
                (&opening, &window, &wallet_evidence, wallet_at),
                &changed
            )
            .await,
        Err(apexes_live_trading::CoherentInspectionError::Ledger(
            apexes_live_trading::LedgerContinuityError::PositionMismatch
        ))
    ));
    let mut changed = retained.clone();
    changed.positions.clear();
    assert!(
        coherent
            .inspect_closing_position_evidence(
                &mut store,
                &fixture.url,
                (Probe::new(0), Probe::new(0)),
                &instruments,
                (&opening, &window, &wallet_evidence, wallet_at),
                &changed
            )
            .await
            .is_err()
    );
    let mut changed = retained;
    changed.symbols.push("ETHUSDT".into());
    assert!(
        coherent
            .inspect_closing_position_evidence(
                &mut store,
                &fixture.url,
                (Probe::new(0), Probe::new(0)),
                &instruments,
                (&opening, &window, &wallet_evidence, wallet_at),
                &changed
            )
            .await
            .is_err()
    );

    let mut changed_wallet = wallet_evidence.clone();
    changed_wallet.balances.get_mut("USDT").unwrap().free += dec!(1);
    assert!(matches!(
        coherent
            .inspect_ledger_continuity(
                &mut store,
                &fixture.url,
                (Probe::new(0), Probe::new(0)),
                &instruments,
                (&opening, &window, &changed_wallet, wallet_at)
            )
            .await,
        Err(apexes_live_trading::CoherentInspectionError::Ledger(
            apexes_live_trading::LedgerContinuityError::Mismatch
        ))
    ));
    let qualified = coherent
        .inspect_wallet_continuity(
            &mut store,
            &fixture.url,
            (Probe::new(999), Probe::new(0)),
            &instruments,
            (&window, &wallet_evidence, wallet_at),
        )
        .await
        .unwrap();
    assert_eq!(qualified.owned_positions["BTCUSDT"].quantity, dec!(1));
    assert_eq!(qualified.wallet_balances["BTC"].free, dec!(5));
    let mut missing = wallet_evidence.clone();
    missing.balances.remove("USDT");
    assert!(matches!(
        coherent
            .inspect_wallet_continuity(
                &mut store,
                &fixture.url,
                (Probe::new(0), Probe::new(0)),
                &instruments,
                (&window, &missing, wallet_at)
            )
            .await,
        Err(apexes_live_trading::CoherentInspectionError::Wallet(
            apexes_live_trading::WalletEvidenceError::MissingAsset
        ))
    ));
    let mut short = wallet_evidence.clone();
    short.balances.get_mut("BTC").unwrap().free = dec!(0.5);
    assert!(matches!(
        coherent
            .inspect_wallet_continuity(
                &mut store,
                &fixture.url,
                (Probe::new(0), Probe::new(0)),
                &instruments,
                (&window, &short, wallet_at)
            )
            .await,
        Err(apexes_live_trading::CoherentInspectionError::Inventory(_))
    ));
    let candidate = Probe::new(0);
    let observed = candidate.observed.clone();
    let preview = coherent
        .inspect(
            &mut store,
            &fixture.url,
            Probe::new(999),
            candidate,
            &instruments,
            &wallet,
        )
        .await
        .unwrap();
    assert_eq!(preview.cursor, receipt.checkpoint.cursor);
    assert_eq!(
        (
            preview.historical_order_count,
            preview.historical_fill_count
        ),
        (1, 1)
    );
    assert_eq!(preview.owned_positions["BTCUSDT"].quantity, dec!(1));
    assert_eq!(
        preview.owned_positions["BTCUSDT"].average_entry_price,
        dec!(100)
    );
    assert_eq!(preview.wallet_balances["BTC"].free, dec!(5));
    assert!(observed.lock().unwrap().is_empty());
    assert_eq!(fixture.claim_count().await, 1);

    let mut short = wallet.clone();
    short.get_mut("BTC").unwrap().free = dec!(0.5);
    assert!(matches!(
        coherent
            .inspect(
                &mut store,
                &fixture.url,
                Probe::new(0),
                Probe::new(0),
                &instruments,
                &short
            )
            .await,
        Err(apexes_live_trading::CoherentInspectionError::Inventory(_))
    ));
    let mut invalid_candidate = Probe::new(0);
    invalid_candidate.fail_restore = true;
    assert!(matches!(
        coherent
            .inspect(
                &mut store,
                &fixture.url,
                Probe::new(0),
                invalid_candidate,
                &instruments,
                &wallet
            )
            .await,
        Err(apexes_live_trading::CoherentInspectionError::Restore(_))
    ));
    assert!(
        coherent
            .inspect(
                &mut store,
                &fixture.url,
                Probe::new(0),
                Probe::new(0),
                &[],
                &wallet
            )
            .await
            .is_err()
    );
    assert!(
        coherent
            .inspect(
                &mut store,
                "different database selection",
                Probe::new(0),
                Probe::new(0),
                &instruments,
                &wallet
            )
            .await
            .is_err()
    );
    let wrong_owner =
        RecoverySelection::new("0".repeat(64), selection.receipt().clone(), HashMap::new())
            .unwrap();
    let wrong =
        apexes_live_trading::CoherentRecoverySelection::new(wrong_owner, receipt.clone()).unwrap();
    assert!(matches!(
        wrong
            .inspect(
                &mut store,
                &fixture.url,
                Probe::new(0),
                Probe::new(0),
                &instruments,
                &wallet
            )
            .await,
        Err(apexes_live_trading::CoherentInspectionError::Store(
            apexes_oms::CheckpointStoreError::Owner
        ))
    ));
    let mut other_receipt = selection.receipt().clone();
    other_receipt.envelope_sha256 = "0".repeat(64);
    let wrong_predecessor =
        RecoverySelection::new(OWNER_SHA256.into(), other_receipt, HashMap::new()).unwrap();
    let wrong =
        apexes_live_trading::CoherentRecoverySelection::new(wrong_predecessor, receipt.clone())
            .unwrap();
    assert!(matches!(
        wrong
            .inspect(
                &mut store,
                &fixture.url,
                Probe::new(0),
                Probe::new(0),
                &instruments,
                &wallet
            )
            .await,
        Err(apexes_live_trading::CoherentInspectionError::Store(
            apexes_oms::CheckpointStoreError::Conflict
        ))
    ));
    // A preview never enables a repeatable live startup.
    std::fs::remove_dir_all(dir).unwrap();
    // Modification with unchanged row counts and marker watermarks must
    // still invalidate the exact witness.
    sqlx::query("UPDATE orders SET updated_at=updated_at+interval '1 second' WHERE id=$1")
        .bind(id.0)
        .execute(&pool)
        .await
        .unwrap();
    assert!(matches!(
        store.verify_coherent_boundary(&receipt).await,
        Err(apexes_oms::CheckpointStoreError::JournalChanged)
    ));
    assert!(
        coherent
            .inspect(
                &mut store,
                &fixture.url,
                Probe::new(0),
                Probe::new(0),
                &instruments,
                &wallet
            )
            .await
            .is_err()
    );
    assert!(
        coherent
            .inspect_terminal_evidence(&mut store, &fixture.url, &[evidence])
            .await
            .is_err()
    );
    drop(store);
    pool.close().await;
    fixture.cleanup().await;
}

// Exercise the full read-only durable journal path with independent input
// and negative selections. Boxed at the call site to bound fixture stack.
#[allow(clippy::too_many_arguments)]
async fn qualify_selected_fee_journal_fixture(
    coherent: &apexes_live_trading::CoherentRecoverySelection,
    store: &mut OrderStore,
    url: &str,
    instruments: &[Instrument],
    wallets: (
        &apexes_live_trading::OpeningWalletEvidence,
        &apexes_live_trading::WalletEvidence,
        &apexes_live_trading::OpeningTrackedAssetEvidence,
    ),
    evidence: (
        &apexes_live_trading::ConversionScopeEvidence,
        &apexes_live_trading::ObservationBoundaryEvidence,
        &apexes_live_trading::RecoveryEvidenceWindow,
        chrono::DateTime<Utc>,
    ),
    marks: &apexes_live_trading::ClosingFeeMarkEvidence,
    consumer_clock: bool,
    rows: Vec<apexes_live_trading::recovery_fee_reference::FeeReferenceObservation>,
    full_source: Option<apexes_live_trading::recovery_fee_reference::trade_source::FeeTradeSource>,
) {
    use apexes_live_trading::{
        FeeOwnershipSelection,
        recovery_fee_journal::SelectedFeeJournalEvidence,
        recovery_fee_reference::{FeeReferenceReceipt, FeeReferenceSelection, FeeReferenceSource},
    };
    use sha2::{Digest, Sha256};
    let bytes = serde_json::to_vec(&FeeReferenceSource {
        version: 1,
        rows: rows.clone(),
    })
    .unwrap();
    let digest = format!("{:x}", Sha256::digest(&bytes));
    let owner = wallets.0.wallet.owner_fingerprint.as_str();
    let reference =
        FeeReferenceReceipt::from_source_bytes(coherent.receipt(), owner, &digest, &bytes).unwrap();
    let mut selected = SelectedFeeJournalEvidence {
        reference: &reference,
        selection: FeeReferenceSelection {
            boundary: coherent.receipt(),
            owner_sha256: owner,
            source_sha256: &digest,
            receipt_sha256: reference.sha256(),
        },
        source_bytes: &bytes,
        ownership: FeeOwnershipSelection {
            predecessor: &wallets.0.predecessor,
            opening: wallets.0,
            closing: wallets.1,
            allocation: wallets.2,
        },
        conversion_scope: evidence.0,
        observations: evidence.1,
        window: evidence.2,
        inspected_at: evidence.3,
    };
    let result = coherent
        .inspect_source_bound_fee_journal(store, url, instruments, &selected)
        .await;
    if !consumer_clock {
        assert!(matches!(
            result,
            Err(apexes_live_trading::CoherentInspectionError::Ledger(
                apexes_live_trading::LedgerContinuityError::Interval
            ))
        ));
        return;
    }
    let result = result.unwrap();
    assert_eq!(result.symbols, marks.symbols);
    assert_eq!(result.rates, marks.rates);
    if let Some(source) = full_source {
        Box::pin(consumer_fee_journal::qualify_full_trade_source(
            coherent,
            store,
            url,
            instruments,
            &selected,
            marks,
            source,
        ))
        .await;
    }
    let mut changed = bytes.clone();
    changed.push(b' ');
    selected.source_bytes = &changed;
    assert!(
        coherent
            .inspect_source_bound_fee_journal(store, url, instruments, &selected)
            .await
            .is_err()
    );
    selected.source_bytes = &bytes;
    let mut scope = evidence.0.clone();
    scope.instruments[0].base = "ETH".into();
    selected.conversion_scope = &scope;
    assert!(
        coherent
            .inspect_source_bound_fee_journal(store, url, instruments, &selected)
            .await
            .is_err()
    );
    selected.conversion_scope = evidence.0;
    selected.inspected_at = evidence.3 + chrono::TimeDelta::seconds(61);
    assert!(
        coherent
            .inspect_source_bound_fee_journal(store, url, instruments, &selected)
            .await
            .is_err()
    );
    selected.inspected_at = evidence.3;
    let mut wallet = wallets.1.clone();
    wallet.balances.get_mut("USDT").unwrap().free += dec!(1);
    selected.ownership.closing = &wallet;
    assert!(
        coherent
            .inspect_source_bound_fee_journal(store, url, instruments, &selected)
            .await
            .is_err()
    );
    selected.ownership.closing = wallets.1;
    assert!(
        coherent
            .inspect_source_bound_fee_journal(store, url, instruments, &selected)
            .await
            .is_ok()
    );
    // A plausible but unrelated unused rate must not be accepted even if
    // the source and receipt are independently rebuilt and reselected.
    let mut extra = rows.clone();
    extra.push(
        apexes_live_trading::recovery_fee_reference::FeeReferenceObservation {
            venue: Venue::Binance,
            asset: "ZZZ".into(),
            quote: "USDT".into(),
            available_at: coherent.receipt().checkpoint.cursor.observed_at,
            rate: dec!(1),
        },
    );
    let extra_bytes = serde_json::to_vec(&FeeReferenceSource {
        version: 1,
        rows: extra,
    })
    .unwrap();
    let extra_digest = format!("{:x}", Sha256::digest(&extra_bytes));
    let extra_reference = FeeReferenceReceipt::from_source_bytes(
        coherent.receipt(),
        owner,
        &extra_digest,
        &extra_bytes,
    )
    .unwrap();
    let extra_selection = SelectedFeeJournalEvidence {
        reference: &extra_reference,
        selection: FeeReferenceSelection {
            boundary: coherent.receipt(),
            owner_sha256: owner,
            source_sha256: &extra_digest,
            receipt_sha256: extra_reference.sha256(),
        },
        source_bytes: &extra_bytes,
        ownership: FeeOwnershipSelection {
            predecessor: &wallets.0.predecessor,
            opening: wallets.0,
            closing: wallets.1,
            allocation: wallets.2,
        },
        conversion_scope: evidence.0,
        observations: evidence.1,
        window: evidence.2,
        inspected_at: evidence.3,
    };
    assert!(matches!(
        coherent
            .inspect_source_bound_fee_journal(store, url, instruments, &extra_selection)
            .await,
        Err(apexes_live_trading::CoherentInspectionError::Ledger(
            apexes_live_trading::LedgerContinuityError::FeeMismatch
        ))
    ));
    if !rows.is_empty() {
        // Recompute each independent selection rather than merely damaging
        // its digest. Missing rates, wrong values and invented availability
        // cannot stand in for a captured trade.
        let mut missing = rows.clone();
        missing.remove(0);
        let mut wrong_rate = rows.clone();
        wrong_rate[0].rate += dec!(1);
        let mut wrong_time = rows.clone();
        wrong_time[0].available_at -= chrono::TimeDelta::microseconds(1);
        for changed in [missing, wrong_rate, wrong_time] {
            let bad_bytes = serde_json::to_vec(&FeeReferenceSource {
                version: 1,
                rows: changed,
            })
            .unwrap();
            let bad_digest = format!("{:x}", Sha256::digest(&bad_bytes));
            let bad_reference = FeeReferenceReceipt::from_source_bytes(
                coherent.receipt(),
                owner,
                &bad_digest,
                &bad_bytes,
            )
            .unwrap();
            let bad = SelectedFeeJournalEvidence {
                reference: &bad_reference,
                selection: FeeReferenceSelection {
                    boundary: coherent.receipt(),
                    owner_sha256: owner,
                    source_sha256: &bad_digest,
                    receipt_sha256: bad_reference.sha256(),
                },
                source_bytes: &bad_bytes,
                ownership: FeeOwnershipSelection {
                    predecessor: &wallets.0.predecessor,
                    opening: wallets.0,
                    closing: wallets.1,
                    allocation: wallets.2,
                },
                conversion_scope: evidence.0,
                observations: evidence.1,
                window: evidence.2,
                inspected_at: evidence.3,
            };
            assert!(matches!(
                coherent
                    .inspect_source_bound_fee_journal(store, url, instruments, &bad)
                    .await,
                Err(apexes_live_trading::CoherentInspectionError::Ledger(
                    apexes_live_trading::LedgerContinuityError::FeeMismatch
                ))
            ));
        }
        assert!(
            coherent
                .inspect_source_bound_fee_journal(store, url, instruments, &selected)
                .await
                .is_ok()
        );
    }
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL"]
async fn working_order_refuses_coherent_publication_and_preserves_predecessor() {
    let fixture = Fixture::new().await;
    let selection = fixture.seed().await;
    let reg = registry();
    let (manager, config, health) = fixture.manager(&reg).await;
    let (stop, receiver) = oneshot::channel();
    let staging_dir =
        std::env::temp_dir().join(format!("apexes-working-stop-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir(&staging_dir).unwrap();
    let mut staging =
        apexes_live_trading::final_stop_staging::FinalStopStaging::new(staging_dir.clone());
    let mut periodic = apexes_backtest::periodic_capture::PeriodicCapture::new(1, 4).unwrap();
    let result = tokio::time::timeout(
        Duration::from_secs(5),
        apexes_live_trading::run_live_trading_with_final_stop_staging(
            config,
            &reg,
            execution_startup(selection.clone(), stop, true),
            manager,
            futures::stream::empty(),
            receiver,
            &mut periodic,
            &mut staging,
        ),
    )
    .await
    .unwrap();
    assert!(result.is_err());
    assert!(matches!(
        staging.outcome(),
        Some(Err(
            apexes_live_trading::final_stop_staging::FinalStopRefusal::Candidate(
                apexes_backtest::periodic_capture::PeriodicRefusal::ExecutionPrefixUnavailable
            )
        ))
    ));
    assert!(staging.retained().is_empty());
    std::fs::remove_dir_all(staging_dir).unwrap();
    assert!(health.is_engaged());
    let pool = sqlx::PgPool::connect(&fixture.url).await.unwrap();
    let count: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM orders WHERE status='New' AND submission_state='Accepted'",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(count, 1);
    pool.close().await;
    assert_old_head(&fixture, &selection).await;
    fixture.cleanup().await;
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL"]
async fn commit_failure_rolls_back_both_head_and_boundary_receipt() {
    let fixture = Fixture::new().await;
    let selection = fixture.seed().await;
    let pool = sqlx::PgPool::connect(&fixture.url).await.unwrap();
    sqlx::query("CREATE FUNCTION refuse_boundary_commit() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'injected boundary commit failure'; END; $$")
        .execute(&pool).await.unwrap();
    sqlx::query("CREATE CONSTRAINT TRIGGER boundary_commit_failure AFTER INSERT ON strategy_checkpoint_boundary DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION refuse_boundary_commit()")
        .execute(&pool).await.unwrap();
    let reg = registry();
    let (manager, config, health) = fixture.manager(&reg).await;
    let candidate = Probe::new(0);
    let observed = candidate.observed.clone();
    let (stop, receiver) = oneshot::channel();
    let driver = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(300)).await;
        let _ = stop.send(());
    });
    let result = tokio::time::timeout(
        Duration::from_secs(5),
        apexes_live_trading::run_live_trading_with_observation_capture_on_stop(
            config,
            &reg,
            restore_startup(selection.clone(), candidate),
            manager,
            futures::stream::empty(),
            receiver,
        ),
    )
    .await
    .unwrap();
    driver.abort();
    assert!(
        matches!(result, Err(ApexesError::InvalidBacktestConfig { ref reason })
        if reason.contains("checkpoint database operation failed"))
    );
    assert!(health.is_engaged());
    assert_eq!(*observed.lock().unwrap(), vec![43]);
    assert_old_head(&fixture, &selection).await;
    pool.close().await;
    fixture.cleanup().await;
}

struct PeriodicProbe {
    probe: Probe,
    fail_at: Option<u64>,
}
impl Strategy for PeriodicProbe {
    fn on_market_event(&mut self, event: &MarketEvent, ctx: &StrategyContext) -> Vec<OrderIntent> {
        self.probe.on_market_event(event, ctx)
    }
    fn checkpoint_schema_version(&self) -> Option<u32> {
        Some(1)
    }
    fn checkpoint_payload(&self) -> Result<String, CheckpointError> {
        if self.fail_at == Some(self.probe.value) {
            return Err(CheckpointError::Payload);
        }
        self.probe.checkpoint_payload()
    }
    fn restore_checkpoint(&mut self, state: &ValidatedState<'_>) -> Result<(), CheckpointError> {
        self.probe.restore_checkpoint(state)
    }
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL"]
async fn periodic_candidates_are_detached_and_failed_attempts_do_not_change_terminal_publication() {
    use apexes_backtest::observation_receipt::CapturedObservations;
    use apexes_backtest::periodic_capture::{PeriodicCapture, PeriodicRefusal};
    for (fail_at, every, limit) in [(None, 2, 2), (Some(43), 1, 3)] {
        let fixture = Fixture::new().await;
        let selection = fixture.seed().await;
        let mut events = sample_events();
        for i in 2..=4 {
            let mut event = events[1].clone();
            let MarketEvent::Trade(t) = &mut event else {
                unreachable!()
            };
            t.timestamp = cursor().observed_at + chrono::TimeDelta::seconds(i);
            events.push(event);
        }
        let reg = registry_with(
            Arc::new(MockExecutionGateway::new()),
            Arc::new(MockMarketDataProvider {
                events,
                keep_open: true,
            }),
        );
        let (manager, config, health) = fixture.manager(&reg).await;
        let probe = Probe::new(0);
        let observed = probe.observed.clone();
        let startup = StrategyStartup::Restore {
            active: PeriodicProbe {
                probe: Probe::new(0),
                fail_at: None,
            },
            candidate: PeriodicProbe { probe, fail_at },
            selection: Box::new(selection.clone()),
        };
        let (stop, receiver) = oneshot::channel();
        let driver = tokio::spawn(async move {
            loop {
                if observed.lock().unwrap().len() == 4 {
                    let _ = stop.send(());
                    break;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        });
        let mut periodic = PeriodicCapture::new(every, limit).unwrap();
        let (_, terminal, captured) = tokio::time::timeout(
            Duration::from_secs(20),
            apexes_live_trading::run_live_trading_with_periodic_candidates_on_stop(
                config,
                &reg,
                startup,
                manager,
                futures::stream::empty(),
                receiver,
                &mut periodic,
            ),
        )
        .await
        .unwrap()
        .unwrap();
        driver.abort();
        assert_eq!(terminal.checkpoint.cursor.ordinal, 14);
        assert_eq!(captured.records.len(), 4);
        assert_eq!(periodic.attempts().len(), limit);
        for (i, attempt) in periodic.attempts().iter().enumerate() {
            let count = (i + 1) * every as usize;
            assert_eq!(attempt.cursor.ordinal, 10 + count as u64);
            if i == 0 && fail_at.is_some() {
                assert!(matches!(
                    attempt.result,
                    Err(PeriodicRefusal::CaptureFailed)
                ));
            } else {
                let candidate = match &attempt.result {
                    Ok(candidate) => candidate,
                    // The online read-only inspection has a strict deadline
                    // and try-lock. An unavailable execution prefix consumes
                    // this exact attempt, without affecting terminal publication.
                    Err(PeriodicRefusal::ExecutionPrefixUnavailable) => continue,
                    Err(other) => panic!("unexpected periodic refusal: {other:?}"),
                };
                assert_eq!(&candidate.predecessor, selection.receipt());
                assert_eq!(candidate.cursor, attempt.cursor);
                assert_eq!(candidate.execution.run_scope, terminal.run_scope);
                assert_eq!(candidate.execution.fill_count, 0);
                let bytes = CapturedObservations::decode_durable(
                    &candidate.observation_bytes,
                    selection.receipt().cursor,
                    attempt.cursor,
                )
                .unwrap();
                assert_eq!(bytes.records, &captured.records[..count]);
                assert!(bytes.ledger.is_some());
                assert_eq!(
                    apexes_strategy::checkpoint::verify_checkpoint(
                        &candidate.envelope,
                        &selection.receipt().identity,
                        attempt.cursor
                    )
                    .unwrap()
                    .cursor,
                    attempt.cursor
                );
            }
        }
        assert_eq!(fixture.claim_count().await, 1);
        let mut store = fixture.store().await;
        store.verify_coherent_boundary(&terminal).await.unwrap();
        assert!(!health.is_engaged());
        drop(store);
        fixture.cleanup().await;
    }
}

// Independently read the tiny fixture's complete canonical rows. This
// deliberately does not call the production witness/qualification path.
async fn periodic_fixture_journal(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    through: i64,
) -> String {
    use sha2::{Digest, Sha256};
    let orders: Vec<(uuid::Uuid, String)> = sqlx::query_as(
        "SELECT id, to_jsonb(o)::text FROM orders o WHERE intent_ordinal <= $1 ORDER BY id",
    )
    .bind(through)
    .fetch_all(&mut **tx)
    .await
    .unwrap();
    let fills: Vec<(uuid::Uuid, String)> = sqlx::query_as(
        "SELECT f.id, to_jsonb(f)::text FROM fills f JOIN orders o ON f.order_id=o.id WHERE o.intent_ordinal <= $1 ORDER BY f.id",
    ).bind(through).fetch_all(&mut **tx).await.unwrap();
    assert_eq!(orders.len(), through as usize);
    assert_eq!(fills.len(), through as usize);
    let mut hash = Sha256::new();
    hash.update(b"apexes-coherent-journal-v1\0orders\0");
    hash.update((orders.len() as i64).to_be_bytes());
    for (id, row) in orders {
        hash.update(id.as_bytes());
        hash.update(Sha256::digest(row.as_bytes()));
    }
    hash.update(b"\0fills\0");
    hash.update((fills.len() as i64).to_be_bytes());
    for (id, row) in fills {
        hash.update(id.as_bytes());
        hash.update(Sha256::digest(row.as_bytes()));
    }
    format!("{:x}", hash.finalize())
}

fn persist_periodic_candidate(
    dir: &std::path::Path,
    name: &str,
    selected: apexes_backtest::periodic_commitment::PeriodicCandidateSelection<'_>,
) -> apexes_live_trading::periodic_candidate_receipt::PeriodicCandidateReceipt {
    use apexes_live_trading::periodic_candidate_receipt::PeriodicCandidateReceipt;
    let path = dir.join(name);
    let receipt = PeriodicCandidateReceipt::seal(selected).unwrap();
    assert_eq!(receipt.sha256(), selected.sha256);
    receipt.write_new(&path).unwrap();
    assert!(receipt.write_new(&path).is_err());
    let reopened = PeriodicCandidateReceipt::read(&path, selected.sha256).unwrap();
    let c = reopened.candidate();
    let original = selected.candidate;
    assert_eq!(c.predecessor, original.predecessor);
    assert_eq!(c.cursor, original.cursor);
    assert_eq!(c.envelope, original.envelope);
    assert_eq!(c.observation_bytes, original.observation_bytes);
    assert_eq!(c.execution, original.execution);
    assert_eq!(c.commitment_sha256().unwrap(), selected.sha256);
    reopened
}

fn refuse_malformed_periodic_files(
    dir: &std::path::Path,
    selected: apexes_backtest::periodic_commitment::PeriodicCandidateSelection<'_>,
    name: &str,
) {
    use apexes_live_trading::periodic_candidate_receipt::PeriodicCandidateReceipt;
    assert!(
        PeriodicCandidateReceipt::seal(
            apexes_backtest::periodic_commitment::PeriodicCandidateSelection {
                sha256: &"0".repeat(64),
                ..selected
            }
        )
        .is_err()
    );
    let path = dir.join(name);
    assert!(PeriodicCandidateReceipt::read(&path, &"0".repeat(64)).is_err());
    let bytes = std::fs::read(&path).unwrap();
    let header_len = u32::from_be_bytes(bytes[8..12].try_into().unwrap()) as usize;
    let envelope_len = u32::from_be_bytes(bytes[12..16].try_into().unwrap()) as usize;
    let check = |name: &str, altered: &[u8]| {
        let path = dir.join(name);
        std::fs::write(&path, altered).unwrap();
        assert!(
            PeriodicCandidateReceipt::read(&path, selected.sha256).is_err(),
            "{name}"
        );
    };
    for size in [0, 19, 20, 20 + header_len - 1, bytes.len() - 1] {
        check("truncated", &bytes[..size]);
    }
    let mut trailing = bytes.clone();
    trailing.push(0);
    check("trailing", &trailing);
    let mut version = bytes.clone();
    version[7] = b'2';
    check("version", &version);
    let mut malformed = bytes.clone();
    malformed[8..12].copy_from_slice(&u32::MAX.to_be_bytes());
    check("invalid-length", &malformed);
    let mut noncanonical = bytes.clone();
    noncanonical.insert(20 + header_len, b' ');
    noncanonical[8..12].copy_from_slice(&((header_len + 1) as u32).to_be_bytes());
    check("noncanonical-header", &noncanonical);
    let mut unknown = bytes.clone();
    let extra = b"\"unknown\":0,";
    unknown.splice(21..21, extra.iter().copied());
    unknown[8..12].copy_from_slice(&((header_len + extra.len()) as u32).to_be_bytes());
    check("unknown-header-field", &unknown);
    let mut wrong_version = bytes.clone();
    let version = b"\"version\":1";
    let offset = wrong_version[20..20 + header_len]
        .windows(version.len())
        .position(|w| w == version)
        .unwrap();
    wrong_version[20 + offset + version.len() - 1] = b'2';
    check("header-version", &wrong_version);
    let mut altered = bytes.clone();
    altered[20 + header_len + envelope_len] ^= 1;
    check("altered-observation", &altered);
    let mut altered = bytes.clone();
    altered[20 + header_len] ^= 1;
    check("altered-envelope", &altered);
    let oversized = dir.join("oversized");
    std::fs::File::create(&oversized)
        .unwrap()
        .set_len(32 * 1024 * 1024 + 1)
        .unwrap();
    assert!(PeriodicCandidateReceipt::read(&oversized, selected.sha256).is_err());
    assert_eq!(std::fs::read(path).unwrap(), bytes);
}

// Drive real fill and terminal callbacks between observations.
#[tokio::test]
#[ignore = "requires isolated PostgreSQL"]
async fn periodic_candidates_cover_continued_execution_and_commit_failure() {
    exercise_periodic_candidates(None, None, false, true).await;
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL"]
async fn atomic_batch_transport_faults_resolve_without_retry() {
    use super::commit_transport::Fault;
    for fault in [
        Fault::Before,
        Fault::After,
        Fault::CancelStaging,
        Fault::CancelBefore,
        Fault::CancelAfter,
    ] {
        exercise_periodic_candidates(Some(fault), None, false, true).await;
    }
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL"]
async fn atomic_batch_publication_refuses_competing_batch_writers() {
    for lock in [
        "LOCK TABLE strategy_checkpoint_boundary IN SHARE MODE NOWAIT",
        "LOCK TABLE strategy_checkpoint_batch IN SHARE MODE NOWAIT",
        "LOCK TABLE strategy_checkpoint_batch_members IN SHARE MODE NOWAIT",
    ] {
        exercise_periodic_candidates(None, Some(lock), false, true).await;
    }
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL"]
async fn atomic_final_stop_cancellation_during_database_wait() {
    exercise_periodic_candidates(None, None, true, true).await;
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL"]
async fn ordinary_terminal_publication_refuses_competing_checkpoint_writers() {
    for lock in [
        "LOCK TABLE strategy_checkpoint_boundary IN SHARE MODE NOWAIT",
        "LOCK TABLE strategy_checkpoint_batch IN SHARE MODE NOWAIT",
        "LOCK TABLE strategy_checkpoint_batch_members IN SHARE MODE NOWAIT",
    ] {
        exercise_periodic_candidates(None, Some(lock), false, false).await;
    }
}

async fn exercise_periodic_candidates(
    transport: Option<super::commit_transport::Fault>,
    batch_lock: Option<&'static str>,
    cancel_database_wait: bool,
    atomic_contention: bool,
) {
    use apexes_backtest::observation_receipt::CapturedObservations;
    use apexes_backtest::periodic_capture::{PeriodicCapture, PeriodicRefusal};
    use apexes_live_trading::final_stop_staging::{FinalStopRefusal, FinalStopStaging};
    let ordinary_cases = [
        (false, false, false, false, false),
        (false, false, false, true, false),
        (true, false, false, true, false),
        (true, false, false, true, true),
        (false, true, false, true, false),
        (true, false, false, false, false),
        (false, true, false, false, false),
        (true, false, true, false, false),
    ];
    let transport_case = [(false, false, false, true, false)];
    let contention_case = [(true, false, false, atomic_contention, false)];
    let cases = if transport.is_some() {
        &transport_case[..]
    } else if batch_lock.is_some() || cancel_database_wait {
        &contention_case[..]
    } else {
        &ordinary_cases[..]
    };
    for &(fail_commit, collision, terminal_only, atomic, disconnect) in cases {
        let mut fixture = Fixture::new().await;
        // The before/after transport cases also qualify post-commit reads
        // against transaction-wide snapshot defaults.
        match transport {
            Some(super::commit_transport::Fault::Before) => fixture
                .url
                .push_str("&options[default_transaction_isolation]=repeatable%20read"),
            Some(super::commit_transport::Fault::After) => fixture
                .url
                .push_str("&options[default_transaction_isolation]=serializable"),
            _ => {}
        }
        let relay = if let Some(fault) = transport {
            Some(super::commit_transport::Relay::start(&fixture.url, fault).await)
        } else {
            None
        };
        let committed = transport.map_or(!fail_commit && !collision, |f| f.committed());
        let cancelled = cancel_database_wait || transport.is_some_and(|f| f.cancellation());
        let selection = fixture.seed().await;
        let pool = sqlx::PgPool::connect(&fixture.url).await.unwrap();
        if fail_commit && batch_lock.is_none() && !cancel_database_wait {
            let function = if disconnect {
                "CREATE FUNCTION refuse_periodic_commit() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN PERFORM pg_terminate_backend(pg_backend_pid()); RETURN NEW; END; $$"
            } else if terminal_only {
                "CREATE FUNCTION refuse_periodic_commit() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN IF NOT EXISTS(SELECT 1 FROM strategy_checkpoint_batch) THEN RAISE EXCEPTION 'injected periodic commit failure'; END IF; RETURN NEW; END; $$"
            } else {
                "CREATE FUNCTION refuse_periodic_commit() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'injected periodic commit failure'; END; $$"
            };
            sqlx::query(function).execute(&pool).await.unwrap();
            sqlx::query("CREATE CONSTRAINT TRIGGER periodic_commit_failure AFTER INSERT ON strategy_checkpoint_boundary DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION refuse_periodic_commit()")
                .execute(&pool).await.unwrap();
        }
        if cancel_database_wait {
            // A test-only trigger blocks the real batch INSERT after the
            // independently selected intent has been persisted. It cannot
            // interfere with startup or detached periodic capture.
            sqlx::query("CREATE FUNCTION block_batch_insert() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN PERFORM pg_advisory_xact_lock(hashtext(current_schema()), 20261130); RETURN NEW; END; $$")
                .execute(&pool).await.unwrap();
            sqlx::query("CREATE TRIGGER block_batch_insert BEFORE INSERT ON strategy_checkpoint_batch FOR EACH ROW EXECUTE FUNCTION block_batch_insert()")
                .execute(&pool).await.unwrap();
        }
        let gateway = Arc::new(MockExecutionGateway::new());
        gateway.set_spot_free_quote(dec!(100000));
        let (market_tx, market_rx) = futures::channel::mpsc::unbounded();
        let reg = registry_with(
            gateway.clone(),
            Arc::new(ProgressionFeed(std::sync::Mutex::new(Some(market_rx)))),
        );
        reg.register::<Arc<apexes_risk::CompositeRiskChecker>, ()>(
            (),
            Arc::new(registered_progression_checker(true, 2)),
        )
        .unwrap();
        let (manager, mut config, health) = if let Some(relay) = &relay {
            let proxied = Fixture {
                admin: fixture.admin.clone(),
                schema: fixture.schema.clone(),
                url: relay.url.clone(),
            };
            proxied.manager(&reg).await
        } else {
            fixture.manager(&reg).await
        };
        config.market_condition_config = Some(progression_market_config(true));
        config.initial_balances.insert("BTC".into(), dec!(0));
        // The advisory blocker affects only the test-only INSERT trigger.
        // Table contention must be introduced after the startup claim.
        let mut wait_observer = None;
        let contender = if cancel_database_wait {
            let mut tx = pool.begin().await.unwrap();
            sqlx::query("SELECT pg_advisory_xact_lock(hashtext(current_schema()), 20261130)")
                .execute(&mut *tx)
                .await
                .unwrap();
            let pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
                .fetch_one(&mut *tx)
                .await
                .unwrap();
            wait_observer = Some((pid, pool.acquire().await.unwrap()));
            Some(tx)
        } else {
            None
        };
        let (updates, stream) = futures::channel::mpsc::unbounded();
        let (terminal_tx, mut terminal_rx) = futures::channel::mpsc::unbounded();
        let (stop, receiver) = oneshot::channel();
        let probe = |stop| ProgressionProbe {
            state: Probe::new(0),
            roundtrip: true,
            accumulated: false,
            interleaved: false,
            native_sell: false,
            rounded_open: false,
            buy_quantity: dec!(1),
            sell_quantity: dec!(1),
            submitted: 0,
            completed: 0,
            terminal: terminal_tx.clone(),
            stop,
        };
        let startup = StrategyStartup::Restore {
            active: probe(None),
            candidate: probe(Some(stop)),
            selection: Box::new(selection.clone()),
        };
        let mut first = sample_events().pop().unwrap();
        if let MarketEvent::Trade(t) = &mut first {
            t.timestamp = Utc::now();
        }
        market_tx.unbounded_send(first.clone()).unwrap();
        let original_receipt = serde_json::to_string(selection.receipt()).unwrap();
        let guard_pool = pool.clone();
        let driver = tokio::spawn(async move {
            let mut sent = vec![first];
            let mut ids = vec![];
            let mut journal_digests = vec![];
            let mut publication_blocker = None;
            for ordinal in 1..=2i64 {
                let (id, exchange_id) = tokio::time::timeout(Duration::from_secs(15), async {
                    loop {
                        let row: Option<(uuid::Uuid, String)> = sqlx::query_as(
                            "SELECT id, exchange_order_id FROM orders WHERE submission_state='Accepted' AND intent_ordinal=$1 AND exchange_order_id IS NOT NULL"
                        ).bind(ordinal).fetch_optional(&pool).await.unwrap();
                        if let Some((id, exchange_id)) = row { break (OrderId(id), exchange_id); }
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                }).await.unwrap();
                if ordinal == 2
                    && let Some(lock) = batch_lock
                {
                    let mut tx = pool.begin().await.unwrap();
                    sqlx::query(lock).execute(&mut *tx).await.unwrap();
                    publication_blocker = Some(tx);
                }
                // The first candidate has already completed when the
                // second accepted order exists. The original head and
                // claim must still be byte-for-byte unchanged.
                let head: String = sqlx::query_scalar(
                    "SELECT receipt FROM strategy_checkpoint_head WHERE singleton",
                )
                .fetch_one(&pool)
                .await
                .unwrap();
                let claim: String = sqlx::query_scalar(
                    "SELECT receipt FROM strategy_checkpoint_startup_claim WHERE singleton",
                )
                .fetch_one(&pool)
                .await
                .unwrap();
                let boundaries: i64 =
                    sqlx::query_scalar("SELECT count(*) FROM strategy_checkpoint_boundary")
                        .fetch_one(&pool)
                        .await
                        .unwrap();
                assert_eq!(head, original_receipt);
                assert_eq!(claim, original_receipt);
                assert_eq!(boundaries, 0);
                let price = if ordinal == 1 { dec!(100) } else { dec!(110) };
                gateway
                    .set_spot_sell_inventory("BTC", if ordinal == 1 { dec!(1) } else { dec!(0) });
                gateway.set_spot_free_quote(if ordinal == 1 {
                    dec!(99900)
                } else {
                    dec!(100010)
                });
                gateway.set_fills_for_order(
                    id,
                    vec![ExchangeFill {
                        exchange_trade_id: format!("periodic-execution-{ordinal}"),
                        price,
                        quantity: dec!(1),
                        fee: dec!(0),
                        fee_currency: None,
                        filled_at: Utc::now(),
                    }],
                );
                gateway.set_exchange_state(id, OrderStatus::Filled);
                updates
                    .unbounded_send(ExchangeUpdate {
                        client_order_id: id,
                        exchange_order_id: Some(exchange_id),
                        status: OrderStatus::Filled,
                    })
                    .unwrap();
                assert_eq!(terminal_rx.next().await, Some(ordinal as u64));
                let mut journal = pool.begin().await.unwrap();
                journal_digests.push(periodic_fixture_journal(&mut journal, ordinal).await);
                journal.rollback().await.unwrap();
                ids.push(id);
                let mark = MarketEvent::MarkPrice(apexes_core::MarkPriceUpdate {
                    symbol: "BTCUSDT".into(),
                    venue: Venue::Binance,
                    mark_price: dec!(110),
                    timestamp: Utc::now(),
                    funding: None,
                });
                market_tx.unbounded_send(mark.clone()).unwrap();
                sent.push(mark);
                if ordinal == 1 {
                    let mut trade = sample_events().pop().unwrap();
                    if let MarketEvent::Trade(t) = &mut trade {
                        t.timestamp = Utc::now();
                        t.price = dec!(110);
                    }
                    market_tx.unbounded_send(trade.clone()).unwrap();
                    sent.push(trade);
                }
            }
            (sent, ids, journal_digests, market_tx, publication_blocker)
        });
        let staging_dir =
            std::env::temp_dir().join(format!("apexes-actual-stop-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir(&staging_dir).unwrap();
        if collision {
            std::fs::write(staging_dir.join("periodic-12.receipt"), b"untouched").unwrap();
        }
        let selection_path = staging_dir.join("selected-intent.sha256");
        let mut staging = if atomic {
            FinalStopStaging::new_atomic_publication(staging_dir.clone(), selection_path.clone())
        } else {
            FinalStopStaging::new(staging_dir.clone())
        };
        let mut periodic = PeriodicCapture::new(1, 4).unwrap();
        let result = {
            let run = apexes_live_trading::run_live_trading_with_final_stop_staging(
                config,
                &reg,
                startup,
                manager,
                stream,
                receiver,
                &mut periodic,
                &mut staging,
            );
            if let Some((pid, observer)) = &mut wait_observer {
                tokio::pin!(run);
                let observed = async {
                    loop {
                        let waiting: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE $1 = ANY(pg_blocking_pids(pid)) AND wait_event_type = 'Lock' AND wait_event = 'advisory')")
                            .bind(*pid).fetch_one(&mut **observer).await.unwrap();
                        if waiting {
                            break;
                        }
                        tokio::task::yield_now().await;
                    }
                };
                tokio::time::timeout(Duration::from_secs(25), async {
                    tokio::select! {
                        result = &mut run => panic!("runner returned before observed database cancellation: {:?}", result.err()),
                        () = observed => (),
                    }
                }).await.expect("actual batch INSERT must wait on the independent transaction");
                // The writer must retain the shared schema guard through
                // staging, not merely through its optional relation lookup.
                let mut migration = guard_pool.begin().await.unwrap();
                let acquired: bool = sqlx::query_scalar(
                    "SELECT pg_try_advisory_xact_lock(hashtext(current_schema()), $1)",
                )
                .bind(apexes_oms::store::EMS_SCHEMA_LOCK_KEY)
                .fetch_one(&mut *migration)
                .await
                .unwrap();
                assert!(!acquired, "batch INSERT wait lost the EMS schema guard");
                migration.rollback().await.unwrap();
                None
            } else if cancelled {
                let relay = relay.as_ref().unwrap();
                tokio::pin!(run);
                tokio::select! {
                    result = &mut run => panic!("runner returned before cancellation: {:?}", result.err()),
                    hit = tokio::time::timeout(Duration::from_secs(25), relay.hit()) => {
                        hit.unwrap();
                        // The pinned future is dropped at the end of this block.
                    }
                }
                None
            } else {
                Some(
                    tokio::time::timeout(Duration::from_secs(25), run)
                        .await
                        .unwrap(),
                )
            }
        };
        if let Some(tx) = contender {
            tx.rollback().await.unwrap();
        }
        drop(wait_observer);
        if cancel_database_wait {
            // Cancellation drops the actual managed writer and its lease.
            // Observe the guard becoming available rather than sleeping.
            tokio::time::timeout(Duration::from_secs(10), async {
                loop {
                    let mut migration = guard_pool.begin().await.unwrap();
                    let acquired: bool = sqlx::query_scalar(
                        "SELECT pg_try_advisory_xact_lock(hashtext(current_schema()), $1)",
                    )
                    .bind(apexes_oms::store::EMS_SCHEMA_LOCK_KEY)
                    .fetch_one(&mut *migration)
                    .await
                    .unwrap();
                    migration.rollback().await.unwrap();
                    if acquired {
                        break;
                    }
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("cancelled batch writer must release the EMS schema guard");
        }
        if let (Some(relay), Some(fault)) = (&relay, transport) {
            if cancelled {
                tokio::time::timeout(Duration::from_secs(5), relay.release())
                    .await
                    .unwrap();
            }
            relay.verify(fault);
        }
        let (sent, ids, journal_digests, _feed, publication_blocker) = driver.await.unwrap();
        if let Some(tx) = publication_blocker {
            tx.rollback().await.unwrap();
        }
        assert_eq!(ids.len(), 2);
        assert_ne!(ids[0], ids[1]);
        assert_eq!(periodic.attempts().len(), 4);
        let mut successes = vec![];
        for (i, attempt) in periodic.attempts().iter().enumerate() {
            assert_eq!(attempt.cursor.ordinal, 11 + i as u64);
            if i % 2 == 0 {
                assert!(matches!(
                    attempt.result,
                    Err(PeriodicRefusal::ExecutionPrefixUnavailable)
                ));
                continue;
            }
            let c = attempt.result.as_ref().unwrap();
            let count = i.div_ceil(2);
            assert_eq!(&c.predecessor, selection.receipt());
            assert_eq!(c.cursor, attempt.cursor);
            assert_eq!(c.execution.last_intent, count as u64);
            assert_eq!(c.execution.order_count, count as i64);
            assert_eq!(c.execution.fill_count, count as i64);
            assert_eq!(c.execution.journal_sha256, journal_digests[count - 1]);
            let captured = CapturedObservations::decode_durable(
                &c.observation_bytes,
                selection.receipt().cursor,
                c.cursor,
            )
            .unwrap();
            assert_eq!(
                captured
                    .records
                    .iter()
                    .map(|r| &r.event)
                    .collect::<Vec<_>>(),
                sent[..=i].iter().collect::<Vec<_>>()
            );
            let prefixes = captured.fill_observation_prefixes.as_ref().unwrap();
            assert_eq!(prefixes.len(), count);
            for (index, p) in prefixes.iter().enumerate() {
                assert_eq!(p.observations, 1 + index * 2);
            }
            assert_eq!(
                c.envelope,
                capture(
                    &Probe::new(42 + (i + 1) as u64 + 1110 * count as u64),
                    identity(),
                    c.cursor
                )
                .unwrap()
            );
            successes.push((c, captured));
        }
        let (earlier, early) = &successes[0];
        let (later, late) = &successes[1];
        use apexes_backtest::periodic_commitment::{
            PeriodicCandidateSelection, compare_periodic_extension,
        };
        let earlier_digest = earlier.commitment_sha256().unwrap();
        let later_digest = later.commitment_sha256().unwrap();
        let earlier_selected = PeriodicCandidateSelection {
            candidate: earlier,
            sha256: &earlier_digest,
        };
        let later_selected = PeriodicCandidateSelection {
            candidate: later,
            sha256: &later_digest,
        };
        use apexes_live_trading::periodic_candidate_receipt::{
            PeriodicCandidateReceiptSelection, compare_periodic_receipt_extension,
        };
        let receipt_dir =
            std::env::temp_dir().join(format!("apexes-periodic-receipts-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir(&receipt_dir).unwrap();
        let early_receipt = persist_periodic_candidate(&receipt_dir, "early", earlier_selected);
        let late_receipt = persist_periodic_candidate(&receipt_dir, "late", later_selected);
        let early_receipt_selected = PeriodicCandidateReceiptSelection {
            receipt: &early_receipt,
            sha256: &earlier_digest,
        };
        let late_receipt_selected = PeriodicCandidateReceiptSelection {
            receipt: &late_receipt,
            sha256: &later_digest,
        };
        compare_periodic_receipt_extension(early_receipt_selected, late_receipt_selected).unwrap();
        assert!(
            compare_periodic_receipt_extension(late_receipt_selected, early_receipt_selected)
                .is_err()
        );
        assert!(
            compare_periodic_receipt_extension(
                early_receipt_selected,
                PeriodicCandidateReceiptSelection {
                    sha256: &"0".repeat(64),
                    ..late_receipt_selected
                }
            )
            .is_err()
        );
        refuse_malformed_periodic_files(&receipt_dir, later_selected, "late");
        compare_periodic_extension(earlier_selected, later_selected).unwrap();
        assert!(compare_periodic_extension(later_selected, earlier_selected).is_err());
        assert!(
            compare_periodic_extension(
                earlier_selected,
                PeriodicCandidateSelection {
                    sha256: &"0".repeat(64),
                    ..later_selected
                }
            )
            .is_err()
        );
        assert_eq!(earlier.execution.owner_sha256, OWNER_SHA256);
        assert_eq!(later.execution.owner_sha256, OWNER_SHA256);
        assert_eq!(earlier.execution.rows.orders[0].id, ids[0].0);
        assert_eq!(earlier.execution.rows.orders[0].intent, 1);
        assert_eq!(later.execution.rows.orders.len(), 2);
        assert_eq!(later.execution.rows.fills.len(), 2);
        let mut changed = (*later).clone();
        changed
            .execution
            .rows
            .orders
            .iter_mut()
            .find(|r| r.id == ids[0].0)
            .unwrap()
            .sha256[0] ^= 1;
        changed.execution.journal_sha256 = changed.execution.rows.journal_sha256();
        let changed_digest = changed.commitment_sha256().unwrap();
        let changed_receipt = persist_periodic_candidate(
            &receipt_dir,
            "changed-old-row",
            PeriodicCandidateSelection {
                candidate: &changed,
                sha256: &changed_digest,
            },
        );
        assert!(
            compare_periodic_receipt_extension(
                early_receipt_selected,
                PeriodicCandidateReceiptSelection {
                    receipt: &changed_receipt,
                    sha256: &changed_digest
                }
            )
            .is_err()
        );
        assert!(
            compare_periodic_extension(
                earlier_selected,
                PeriodicCandidateSelection {
                    candidate: &changed,
                    sha256: &changed_digest
                }
            )
            .is_err()
        );
        let mut changed = (*later).clone();
        changed
            .execution
            .rows
            .fills
            .iter_mut()
            .find(|r| r.order_id == ids[0].0)
            .unwrap()
            .sha256[0] ^= 1;
        changed.execution.journal_sha256 = changed.execution.rows.journal_sha256();
        let changed_digest = changed.commitment_sha256().unwrap();
        assert!(
            compare_periodic_extension(
                earlier_selected,
                PeriodicCandidateSelection {
                    candidate: &changed,
                    sha256: &changed_digest
                }
            )
            .is_err()
        );
        let mut changed = (*later).clone();
        changed
            .execution
            .rows
            .fills
            .iter_mut()
            .find(|r| r.order_id == ids[1].0)
            .unwrap()
            .order_id = ids[0].0;
        let changed_digest = changed.commitment_sha256().unwrap();
        assert!(
            compare_periodic_extension(
                earlier_selected,
                PeriodicCandidateSelection {
                    candidate: &changed,
                    sha256: &changed_digest
                }
            )
            .is_err()
        );
        let mut changed = (*later).clone();
        changed.execution.owner_sha256 = "a".repeat(64);
        let changed_digest = changed.commitment_sha256().unwrap();
        assert!(
            compare_periodic_extension(
                earlier_selected,
                PeriodicCandidateSelection {
                    candidate: &changed,
                    sha256: &changed_digest
                }
            )
            .is_err()
        );
        let mut changed = (*later).clone();
        changed.envelope = capture(&Probe::new(9999), identity(), changed.cursor).unwrap();
        assert!(
            compare_periodic_extension(
                earlier_selected,
                PeriodicCandidateSelection {
                    candidate: &changed,
                    sha256: &later_digest
                }
            )
            .is_err()
        );
        let mut changed = (*later).clone();
        changed.observation_bytes.push(b' ');
        assert!(changed.commitment_sha256().is_err());
        assert_eq!(earlier.execution.run_scope, later.execution.run_scope);
        assert!(earlier.execution.fill_sequence < later.execution.fill_sequence);
        assert!(earlier.execution.terminal_sequence < later.execution.terminal_sequence);
        assert_ne!(
            earlier.execution.journal_sha256,
            later.execution.journal_sha256
        );
        assert_eq!(early.records, late.records[..2]);
        assert_eq!(
            early.fill_observation_prefixes.as_ref().unwrap(),
            &late.fill_observation_prefixes.as_ref().unwrap()[..1]
        );
        assert_eq!(early.opening_risk, late.opening_risk);
        assert!(
            early
                .opening_risk
                .as_ref()
                .unwrap()
                .registered_risk
                .is_some()
        );
        assert!(early.registered_risk.is_some());
        assert_ne!(early.registered_risk, late.registered_risk);
        assert!(early.market_monitor.is_some());
        assert_ne!(early.market_monitor, late.market_monitor);
        let early_equity = early.equity_observations.as_ref().unwrap();
        let late_equity = late.equity_observations.as_ref().unwrap();
        assert_eq!(early_equity, &late_equity[..2]);
        assert_eq!(late_equity.len(), 4);
        assert_eq!(
            late_equity
                .iter()
                .map(|s| s.applied_fills)
                .collect::<Vec<_>>(),
            vec![0, 1, 1, 2]
        );
        let early_acceptances = early.order_acceptances.as_ref().unwrap();
        let late_acceptances = late.order_acceptances.as_ref().unwrap();
        assert_eq!(early_acceptances, &late_acceptances[..1]);
        assert_eq!(late_acceptances.len(), 2);
        let early_risk_fills = early.risk_fill_observations.as_ref().unwrap();
        let late_risk_fills = late.risk_fill_observations.as_ref().unwrap();
        assert_eq!(early_risk_fills, &late_risk_fills[..1]);
        assert_eq!(late_risk_fills.len(), 2);
        for (risk_fill, prefix) in late_risk_fills
            .iter()
            .zip(late.fill_observation_prefixes.as_ref().unwrap())
        {
            assert_eq!(risk_fill.fill_id, prefix.fill_id);
            assert_eq!(risk_fill.observations, prefix.observations);
        }
        assert_eq!(
            early.margin_ticks.as_ref().unwrap(),
            &late.margin_ticks.as_ref().unwrap()[..2]
        );
        let early_ledger = early.ledger.as_ref().unwrap();
        let late_ledger = late.ledger.as_ref().unwrap();
        assert_eq!(
            early_ledger.balances,
            vec![("BTC".into(), dec!(1)), ("USDT".into(), dec!(99900))]
        );
        assert_eq!(
            late_ledger.balances,
            vec![("BTC".into(), dec!(0)), ("USDT".into(), dec!(100010))]
        );
        assert_eq!(early_ledger.positions.len(), 1);
        assert_eq!(early_ledger.positions[0].quantity, dec!(1));
        assert!(late_ledger.positions.iter().all(|p| p.quantity.is_zero()));
        assert_eq!(late_ledger.realized_pnl, vec![("BTCUSDT".into(), dec!(10))]);
        assert_ne!(early.ledger, late.ledger);
        // After both executions the selected older rows happen to be
        // unchanged in this fixture. A legitimate mutable row field
        // would invalidate that digest: demonstrate within a rolled-back
        // fixture transaction, never change the committed journal.
        let journal_pool = sqlx::PgPool::connect(&fixture.url).await.unwrap();
        let mut journal = journal_pool.begin().await.unwrap();
        assert_eq!(
            periodic_fixture_journal(&mut journal, 1).await,
            earlier.execution.journal_sha256
        );
        assert_eq!(
            periodic_fixture_journal(&mut journal, 2).await,
            later.execution.journal_sha256
        );
        sqlx::query("UPDATE orders SET updated_at=updated_at + interval '1 second' WHERE id=$1")
            .bind(ids[0].0)
            .execute(&mut *journal)
            .await
            .unwrap();
        assert_ne!(
            periodic_fixture_journal(&mut journal, 1).await,
            earlier.execution.journal_sha256
        );
        assert_ne!(
            periodic_fixture_journal(&mut journal, 2).await,
            later.execution.journal_sha256
        );
        journal.rollback().await.unwrap();
        journal_pool.close().await;
        let staged_final = if collision {
            assert_eq!(staging.outcome(), Some(&Err(FinalStopRefusal::Persistence)));
            assert!(staging.retained().is_empty());
            assert_eq!(
                std::fs::read(staging_dir.join("periodic-12.receipt")).unwrap(),
                b"untouched"
            );
            None
        } else {
            assert_eq!(staging.retained().len(), 2);
            let a = &staging.retained()[0];
            let b = &staging.retained()[1];
            assert_eq!(a.sha256, earlier_digest);
            let a_receipt =
                apexes_live_trading::periodic_candidate_receipt::PeriodicCandidateReceipt::read(
                    &a.path, &a.sha256,
                )
                .unwrap();
            let b_receipt =
                apexes_live_trading::periodic_candidate_receipt::PeriodicCandidateReceipt::read(
                    &b.path, &b.sha256,
                )
                .unwrap();
            assert_eq!(b_receipt.candidate().envelope, later.envelope);
            assert_eq!(b_receipt.candidate().execution, later.execution);
            let actual = CapturedObservations::decode_durable(
                &b_receipt.candidate().observation_bytes,
                selection.receipt().cursor,
                later.cursor,
            )
            .unwrap();
            assert_eq!(actual.records, late.records);
            assert_eq!(actual.ledger, late.ledger);
            assert_eq!(actual.opening_risk, late.opening_risk);
            assert_eq!(actual.registered_risk, late.registered_risk);
            assert_eq!(actual.market_monitor, late.market_monitor);
            assert_eq!(actual.equity_observations, late.equity_observations);
            assert_eq!(actual.order_acceptances, late.order_acceptances);
            assert_eq!(actual.risk_fill_observations, late.risk_fill_observations);
            assert_eq!(actual.margin_ticks, late.margin_ticks);
            let a = PeriodicCandidateReceiptSelection {
                receipt: &a_receipt,
                sha256: &a.sha256,
            };
            let b = PeriodicCandidateReceiptSelection {
                receipt: &b_receipt,
                sha256: &b.sha256,
            };
            let proposed =
                apexes_live_trading::periodic_batch::inspect_periodic_batch(&[a], b).unwrap();
            if cancelled {
                assert!(staging.outcome().is_none());
            } else if transport.is_some() {
                assert_eq!(
                    staging.outcome(),
                    Some(&Err(FinalStopRefusal::Publication(
                        apexes_oms::BatchPublicationError::Unknown
                    )))
                );
            } else if atomic && fail_commit {
                assert_eq!(
                    staging.outcome(),
                    Some(&Err(FinalStopRefusal::Publication(if disconnect {
                        apexes_oms::BatchPublicationError::Unknown
                    } else {
                        apexes_oms::BatchPublicationError::RolledBack
                    })))
                );
            } else if fail_commit && !terminal_only {
                assert!(matches!(
                    staging.outcome(),
                    Some(Err(FinalStopRefusal::Batch(_)))
                ));
            } else {
                assert_eq!(staging.outcome(), Some(&Ok(proposed)));
            }
            Some(b_receipt)
        };
        // Neither successful nor refused diagnostic staging commits
        // persistent acknowledgement rows.
        let pool = sqlx::PgPool::connect(&fixture.url).await.unwrap();
        for query in [
            "SELECT count(*) FROM strategy_checkpoint_batch",
            "SELECT count(*) FROM strategy_checkpoint_batch_members",
        ] {
            let count: i64 = sqlx::query_scalar(query).fetch_one(&pool).await.unwrap();
            let expected_count = if atomic && committed {
                if query.contains("members") { 2 } else { 1 }
            } else {
                0
            };
            assert_eq!(count, expected_count);
        }
        pool.close().await;
        assert_eq!(fixture.claim_count().await, 1);
        if transport.is_some() || fail_commit || (atomic && collision) {
            if cancelled {
                assert!(result.is_none());
            } else if atomic {
                assert!(
                    matches!(result.unwrap(), Err(ApexesError::InvalidBacktestConfig { ref reason }) if reason.contains("atomic periodic batch publication refused"))
                );
            } else {
                assert!(
                    matches!(result.unwrap(), Err(ApexesError::InvalidBacktestConfig { ref reason }) if reason.contains("checkpoint database operation failed"))
                );
            }
            assert!(health.is_engaged());
            if !committed {
                assert_old_head(&fixture, &selection).await;
            }
        } else {
            let (_, terminal, captured) = result.unwrap().unwrap();
            if let Some(staged) = &staged_final {
                let c = staged.candidate();
                assert_eq!(c.observation_bytes, captured.encode_durable().unwrap());
                use sha2::{Digest, Sha256};
                assert_eq!(
                    terminal.capture_sha256,
                    Some(format!("{:x}", Sha256::digest(&c.observation_bytes)))
                );
                assert_eq!(
                    terminal.checkpoint.envelope_sha256,
                    format!("{:x}", Sha256::digest(&c.envelope))
                );
            }
            assert_eq!(terminal.checkpoint.cursor, later.cursor);
            assert_eq!(terminal.run_scope, later.execution.run_scope);
            assert_eq!(terminal.last_intent, later.execution.last_intent);
            assert_eq!(terminal.order_count, later.execution.order_count);
            assert_eq!(terminal.fill_count, later.execution.fill_count);
            assert_eq!(terminal.fill_sequence, later.execution.fill_sequence);
            assert_eq!(
                terminal.terminal_sequence,
                later.execution.terminal_sequence
            );
            assert_eq!(terminal.journal_sha256, later.execution.journal_sha256);
            assert_eq!(captured.records, late.records);
            assert_eq!(
                captured.fill_observation_prefixes,
                late.fill_observation_prefixes
            );
            assert_eq!(captured.opening_risk, late.opening_risk);
            assert_eq!(captured.registered_risk, late.registered_risk);
            assert_eq!(captured.market_monitor, late.market_monitor);
            assert_eq!(captured.equity_observations, late.equity_observations);
            assert_eq!(captured.order_acceptances, late.order_acceptances);
            assert_eq!(captured.risk_fill_observations, late.risk_fill_observations);
            assert_eq!(captured.margin_ticks, late.margin_ticks);
            assert_eq!(captured.ledger, late.ledger);
            assert!(!health.is_engaged());
            let mut store = fixture.store().await;
            store.verify_coherent_boundary(&terminal).await.unwrap();
            let retained = store
                .load_strategy_checkpoint(Some(&terminal.checkpoint))
                .await
                .unwrap()
                .unwrap();
            assert_eq!(retained, later.envelope);
            drop(store);
            if !collision && !atomic {
                let proposal = staging.outcome().unwrap().as_ref().unwrap();
                super::persistent_batch_fixture::exercise(
                    &fixture,
                    &terminal,
                    proposal,
                    staging.retained(),
                )
                .await;
            }
        }
        if atomic && !collision {
            use apexes_live_trading::final_stop_staging::BatchPublicationIntent;
            let intent_digest = std::fs::read_to_string(&selection_path).unwrap();
            assert_eq!(Some(intent_digest.as_str()), staging.intent_sha256());
            let intent = BatchPublicationIntent::read(
                &staging_dir.join("batch-intent.json"),
                &intent_digest,
            )
            .unwrap();
            assert_eq!(Some(&intent), staging.attempt());
            assert!(
                BatchPublicationIntent::read(
                    &staging_dir.join("batch-intent.json"),
                    &"0".repeat(64)
                )
                .is_err()
            );
            let retained = staging.retained();
            let receipts = retained
                .iter()
                .map(|r| {
                    apexes_live_trading::periodic_candidate_receipt::PeriodicCandidateReceipt::read(
                        &r.path, &r.sha256,
                    )
                    .unwrap()
                })
                .collect::<Vec<_>>();
            let selected = receipts
                .iter()
                .zip(&intent.candidate_sha256)
                .map(|(r, d)| PeriodicCandidateReceiptSelection {
                    receipt: r,
                    sha256: d,
                })
                .collect::<Vec<_>>();
            let (last, earlier) = selected.split_last().unwrap();
            let mut store = fixture.store().await;
            let state = if !committed {
                apexes_oms::BatchCommitState::OriginalUnchanged
            } else {
                apexes_oms::BatchCommitState::Acknowledged
            };
            for _ in 0..2 {
                assert_eq!(
                    apexes_live_trading::periodic_batch::resolve_periodic_batch_commit(
                        &mut store,
                        earlier,
                        *last,
                        &intent.batch_sha256,
                        &intent.terminal
                    )
                    .await
                    .unwrap(),
                    state
                );
            }
            assert!(
                apexes_live_trading::periodic_batch::resolve_periodic_batch_commit(
                    &mut store,
                    earlier,
                    *last,
                    &"0".repeat(64),
                    &intent.terminal
                )
                .await
                .is_err()
            );
            // Unavailable locked evidence is not an unchanged state.
            let pool = sqlx::PgPool::connect(&fixture.url).await.unwrap();
            if transport.is_some() || batch_lock.is_some() {
                for statement in [
                    "SELECT singleton FROM strategy_checkpoint_startup_claim FOR UPDATE",
                    "SELECT singleton FROM strategy_checkpoint_head FOR UPDATE",
                    "LOCK TABLE orders IN ROW EXCLUSIVE MODE NOWAIT",
                    "LOCK TABLE fills IN ROW EXCLUSIVE MODE NOWAIT",
                    "LOCK TABLE spot_parent_allocations IN ROW EXCLUSIVE MODE NOWAIT",
                    "LOCK TABLE strategy_checkpoint_boundary IN ACCESS EXCLUSIVE MODE NOWAIT",
                    "LOCK TABLE strategy_checkpoint_boundary IN ROW EXCLUSIVE MODE NOWAIT",
                    "LOCK TABLE strategy_checkpoint_batch IN SHARE ROW EXCLUSIVE MODE NOWAIT",
                    "LOCK TABLE strategy_checkpoint_batch_members IN SHARE ROW EXCLUSIVE MODE NOWAIT",
                ] {
                    let mut lock = pool.begin().await.unwrap();
                    sqlx::query(statement).execute(&mut *lock).await.unwrap();
                    let refused = tokio::time::timeout(
                        Duration::from_secs(10),
                        apexes_live_trading::periodic_batch::resolve_periodic_batch_commit(
                            &mut store,
                            earlier,
                            *last,
                            &intent.batch_sha256,
                            &intent.terminal,
                        ),
                    )
                    .await
                    .expect("locked evidence must refuse within the database timeout");
                    assert!(refused.is_err(), "accepted locked evidence: {statement}");
                    lock.rollback().await.unwrap();
                    assert_eq!(
                        apexes_live_trading::periodic_batch::resolve_periodic_batch_commit(
                            &mut store,
                            earlier,
                            *last,
                            &intent.batch_sha256,
                            &intent.terminal,
                        )
                        .await
                        .unwrap(),
                        state,
                        "changed outcome after releasing {statement}"
                    );
                }
            }
            // Challenge the inspection order with two independent transactions
            // retaining locks in the reverse of its claim/head/journal/batch order.
            if transport.is_some() || batch_lock.is_some() {
                for (later_lock, earlier_lock) in [
                    (
                        "SELECT singleton FROM strategy_checkpoint_head FOR UPDATE",
                        "SELECT singleton FROM strategy_checkpoint_startup_claim FOR UPDATE",
                    ),
                    (
                        "LOCK TABLE strategy_checkpoint_batch_members IN SHARE ROW EXCLUSIVE MODE NOWAIT",
                        "LOCK TABLE orders IN ROW EXCLUSIVE MODE NOWAIT",
                    ),
                ] {
                    let mut later = pool.begin().await.unwrap();
                    sqlx::query(later_lock).execute(&mut *later).await.unwrap();
                    let mut first = pool.begin().await.unwrap();
                    sqlx::query(earlier_lock)
                        .execute(&mut *first)
                        .await
                        .unwrap();
                    let refused = tokio::time::timeout(
                        Duration::from_secs(10),
                        apexes_live_trading::periodic_batch::resolve_periodic_batch_commit(
                            &mut store,
                            earlier,
                            *last,
                            &intent.batch_sha256,
                            &intent.terminal,
                        ),
                    )
                    .await
                    .expect("opposing locks must refuse within the database timeout");
                    assert!(refused.is_err());
                    first.rollback().await.unwrap();
                    let refused = tokio::time::timeout(
                        Duration::from_secs(10),
                        apexes_live_trading::periodic_batch::resolve_periodic_batch_commit(
                            &mut store,
                            earlier,
                            *last,
                            &intent.batch_sha256,
                            &intent.terminal,
                        ),
                    )
                    .await
                    .expect("remaining later lock must refuse within the database timeout");
                    assert!(refused.is_err());
                    later.rollback().await.unwrap();
                    assert_eq!(
                        apexes_live_trading::periodic_batch::resolve_periodic_batch_commit(
                            &mut store,
                            earlier,
                            *last,
                            &intent.batch_sha256,
                            &intent.terminal,
                        )
                        .await
                        .unwrap(),
                        state,
                    );
                }
            }
            if matches!(
                transport,
                Some(
                    super::commit_transport::Fault::Before | super::commit_transport::Fault::After
                )
            ) {
                exercise_claim_head_wait_cycle(&pool, &mut store, earlier, *last, &intent, state)
                    .await;
                exercise_cancelled_head_wait(&pool, &mut store, earlier, *last, &intent, state)
                    .await;
                let migration = hold_ems_schema_guard(&pool).await;
                assert!(
                    apexes_live_trading::periodic_batch::resolve_periodic_batch_commit(
                        &mut store,
                        earlier,
                        *last,
                        &intent.batch_sha256,
                        &intent.terminal
                    )
                    .await
                    .is_err(),
                    "atomic outcome inspection accepted unavailable EMS schema evidence"
                );
                migration.rollback().await.unwrap();
                assert_eq!(
                    apexes_live_trading::periodic_batch::resolve_periodic_batch_commit(
                        &mut store,
                        earlier,
                        *last,
                        &intent.batch_sha256,
                        &intent.terminal
                    )
                    .await
                    .unwrap(),
                    state
                );
                let refused = commit_journal_mutation_during_head_wait(
                    &pool,
                    apexes_live_trading::periodic_batch::resolve_periodic_batch_commit(
                        &mut store,
                        earlier,
                        *last,
                        &intent.batch_sha256,
                        &intent.terminal,
                    ),
                )
                .await;
                assert!(
                    refused.is_err(),
                    "outcome inspection accepted stale journal: {refused:?}"
                );
                assert_eq!(
                    apexes_live_trading::periodic_batch::resolve_periodic_batch_commit(
                        &mut store,
                        earlier,
                        *last,
                        &intent.batch_sha256,
                        &intent.terminal
                    )
                    .await
                    .unwrap(),
                    state
                );
            }
            // A conflict is neither a confirmed commit nor a confirmed
            // unchanged predecessor. In particular, a partial batch
            // cannot be interpreted as rollback.
            if !committed {
                sqlx::query("INSERT INTO strategy_checkpoint_batch VALUES(TRUE,$1,$2,$3,2,1)")
                    .bind(OWNER)
                    .bind(serde_json::to_string(selection.receipt()).unwrap())
                    .bind(&intent.batch_sha256)
                    .execute(&pool)
                    .await
                    .unwrap();
            } else {
                sqlx::query("DELETE FROM strategy_checkpoint_batch_members WHERE ordinal=0")
                    .execute(&pool)
                    .await
                    .unwrap();
            }
            assert!(
                apexes_live_trading::periodic_batch::resolve_periodic_batch_commit(
                    &mut store,
                    earlier,
                    *last,
                    &intent.batch_sha256,
                    &intent.terminal
                )
                .await
                .is_err()
            );
            pool.close().await;
            drop(store);
        } else if atomic {
            assert!(staging.attempt().is_none());
            assert!(!selection_path.exists());
        }
        let reopened_early =
            apexes_live_trading::periodic_candidate_receipt::PeriodicCandidateReceipt::read(
                &receipt_dir.join("early"),
                &earlier_digest,
            )
            .unwrap();
        let reopened_late =
            apexes_live_trading::periodic_candidate_receipt::PeriodicCandidateReceipt::read(
                &receipt_dir.join("late"),
                &later_digest,
            )
            .unwrap();
        compare_periodic_receipt_extension(
            PeriodicCandidateReceiptSelection {
                receipt: &reopened_early,
                sha256: &earlier_digest,
            },
            PeriodicCandidateReceiptSelection {
                receipt: &reopened_late,
                sha256: &later_digest,
            },
        )
        .unwrap();
        if let (Some(relay), Some(fault)) = (&relay, transport) {
            relay.verify(fault);
        }
        std::fs::remove_dir_all(receipt_dir).unwrap();
        std::fs::remove_dir_all(staging_dir).unwrap();
        fixture.cleanup().await;
    }
}

// The production inspector holds the claim before waiting on the head.
// Independently observe its actual PostgreSQL wait edge before requesting
// the claim from the head owner; then observe the reverse edge as well.
async fn exercise_claim_head_wait_cycle(
    pool: &sqlx::PgPool,
    store: &mut OrderStore,
    earlier: &[apexes_live_trading::periodic_candidate_receipt::PeriodicCandidateReceiptSelection<'_>],
    final_selected: apexes_live_trading::periodic_candidate_receipt::PeriodicCandidateReceiptSelection<'_>,
    intent: &apexes_live_trading::final_stop_staging::BatchPublicationIntent,
    state: apexes_oms::BatchCommitState,
) {
    use apexes_live_trading::periodic_batch::resolve_periodic_batch_commit;
    let refused = observe_claim_head_cycle(
        pool,
        resolve_periodic_batch_commit(
            store,
            earlier,
            final_selected,
            &intent.batch_sha256,
            &intent.terminal,
        ),
    )
    .await;
    assert!(
        refused.is_err(),
        "cycle must not acknowledge unavailable evidence"
    );
    assert_eq!(
        resolve_periodic_batch_commit(
            store,
            earlier,
            final_selected,
            &intent.batch_sha256,
            &intent.terminal
        )
        .await
        .unwrap(),
        state
    );
}

// Commit a journal mutation only after observing the real checkpoint head
// wait. Restore the original journal exactly after the operation returns.
async fn commit_journal_mutation_during_head_wait<T>(
    pool: &sqlx::PgPool,
    operation: impl std::future::Future<Output = T>,
) -> T {
    let mut blocker = pool.begin().await.unwrap();
    sqlx::query("SELECT singleton FROM strategy_checkpoint_head FOR UPDATE")
        .execute(&mut *blocker)
        .await
        .unwrap();
    let pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *blocker)
        .await
        .unwrap();
    let mut observer = pool.acquire().await.unwrap();
    let mutate = async {
        loop {
            let waiting: bool = sqlx::query_scalar(
                "SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE $1=ANY(pg_blocking_pids(pid)))",
            )
            .bind(pid)
            .fetch_one(&mut *observer)
            .await
            .unwrap();
            if waiting {
                break;
            }
            tokio::task::yield_now().await;
        }
        let changed = sqlx::query("UPDATE orders SET updated_at=updated_at+interval '1 second'")
            .execute(&mut *blocker)
            .await
            .unwrap()
            .rows_affected();
        assert!(changed > 0);
        blocker.commit().await.unwrap();
        changed
    };
    let (result, changed) = tokio::time::timeout(Duration::from_secs(10), async {
        tokio::join!(operation, mutate)
    })
    .await
    .expect("actual head wait and journal commit must be observed");
    assert_eq!(
        sqlx::query("UPDATE orders SET updated_at=updated_at-interval '1 second'")
            .execute(pool)
            .await
            .unwrap()
            .rows_affected(),
        changed
    );
    result
}

async fn observe_claim_head_cycle<T>(
    pool: &sqlx::PgPool,
    operation: impl std::future::Future<Output = T>,
) -> T {
    let mut blocker = pool.begin().await.unwrap();
    let blocker_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *blocker)
        .await
        .unwrap();
    sqlx::query("SELECT singleton FROM strategy_checkpoint_head FOR UPDATE")
        .execute(&mut *blocker)
        .await
        .unwrap();
    let mut observer = pool.acquire().await.unwrap();
    let contend = async {
        let inspector_pid = loop {
            let pid: Option<i32> = sqlx::query_scalar(
                "SELECT pid FROM pg_stat_activity WHERE $1 = ANY(pg_blocking_pids(pid))",
            )
            .bind(blocker_pid)
            .fetch_optional(&mut *observer)
            .await
            .unwrap();
            if let Some(pid) = pid {
                break pid;
            }
            tokio::task::yield_now().await;
        };
        // Inspect relation locks while the actual head wait is active.
        // No batch-table access (even an MVCC read) may precede the head.
        let premature: bool = sqlx::query_scalar(
                "SELECT EXISTS(SELECT 1 FROM pg_locks WHERE pid=$1 AND granted AND relation IN ('strategy_checkpoint_batch'::regclass, 'strategy_checkpoint_batch_members'::regclass))",
            ).bind(inspector_pid).fetch_one(&mut *observer).await.unwrap();
        assert!(!premature, "batch tables were touched before the head lock");
        let reverse_wait =
            sqlx::query("SELECT singleton FROM strategy_checkpoint_startup_claim FOR UPDATE")
                .execute(&mut *blocker);
        let observe_cycle = async {
            loop {
                let cycle: bool = sqlx::query_scalar(
                    "SELECT $1 = ANY(pg_blocking_pids($2)) AND $2 = ANY(pg_blocking_pids($1))",
                )
                .bind(blocker_pid)
                .bind(inspector_pid)
                .fetch_one(&mut *observer)
                .await
                .unwrap();
                if cycle {
                    break;
                }
                tokio::task::yield_now().await;
            }
        };
        let (claimed, ()) = tokio::join!(reverse_wait, observe_cycle);
        claimed.unwrap();
        blocker.rollback().await.unwrap();
    };
    let (result, ()) = tokio::time::timeout(Duration::from_secs(10), async {
        tokio::join!(operation, contend)
    })
    .await
    .expect("both PostgreSQL wait edges must be observed and resolve within the bound");
    result
}

// Drop the actual inspection future while PostgreSQL confirms it is blocked.
// The owner-bound connection must recover its transaction state, not retry a write.
async fn exercise_cancelled_head_wait(
    pool: &sqlx::PgPool,
    store: &mut OrderStore,
    earlier: &[apexes_live_trading::periodic_candidate_receipt::PeriodicCandidateReceiptSelection<'_>],
    final_selected: apexes_live_trading::periodic_candidate_receipt::PeriodicCandidateReceiptSelection<'_>,
    intent: &apexes_live_trading::final_stop_staging::BatchPublicationIntent,
    state: apexes_oms::BatchCommitState,
) {
    use apexes_live_trading::periodic_batch::resolve_periodic_batch_commit;
    cancel_observed_head_wait(
        pool,
        resolve_periodic_batch_commit(
            store,
            earlier,
            final_selected,
            &intent.batch_sha256,
            &intent.terminal,
        ),
    )
    .await;
    // Reuse the same store. Its connection must drain the dropped transaction
    // before starting another inspection; no replacement lease is acquired.
    assert_eq!(
        tokio::time::timeout(
            Duration::from_secs(10),
            resolve_periodic_batch_commit(
                store,
                earlier,
                final_selected,
                &intent.batch_sha256,
                &intent.terminal,
            )
        )
        .await
        .unwrap()
        .unwrap(),
        state
    );
    let mut check = pool.begin().await.unwrap();
    sqlx::query("SELECT singleton FROM strategy_checkpoint_startup_claim FOR UPDATE NOWAIT")
        .execute(&mut *check)
        .await
        .unwrap();
    check.rollback().await.unwrap();
}

// Cancel only after the database independently confirms the actual wait.
async fn cancel_observed_head_wait<T: std::fmt::Debug>(
    pool: &sqlx::PgPool,
    operation: impl std::future::Future<Output = T>,
) {
    let mut blocker = pool.begin().await.unwrap();
    let blocker_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *blocker)
        .await
        .unwrap();
    sqlx::query("SELECT singleton FROM strategy_checkpoint_head FOR UPDATE")
        .execute(&mut *blocker)
        .await
        .unwrap();
    let mut observer = pool.acquire().await.unwrap();
    {
        let operation = operation;
        tokio::pin!(operation);
        let observe_wait = async {
            loop {
                let blocked: bool = sqlx::query_scalar(
                    "SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE $1 = ANY(pg_blocking_pids(pid)))",
                ).bind(blocker_pid).fetch_one(&mut *observer).await.unwrap();
                if blocked {
                    break;
                }
                tokio::task::yield_now().await;
            }
        };
        tokio::time::timeout(Duration::from_secs(10), async {
            tokio::select! {
                result = &mut operation => panic!("operation completed before cancellation: {result:?}"),
                () = observe_wait => (),
            }
        }).await.expect("must observe actual PostgreSQL wait before cancellation");
    }
    blocker.rollback().await.unwrap();
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL"]
async fn final_stop_staging_refuses_missing_earlier_boundary_and_closed_sender() {
    use apexes_live_trading::final_stop_staging::{FinalStopRefusal, FinalStopStaging};
    for explicit in [true, false] {
        let fixture = Fixture::new().await;
        let selection = fixture.seed().await;
        let reg = registry();
        let (manager, config, health) = fixture.manager(&reg).await;
        let probe = Probe::new(0);
        let observed = probe.observed.clone();
        let (stop, receiver) = oneshot::channel();
        let driver = tokio::spawn(async move {
            loop {
                if !observed.lock().unwrap().is_empty() {
                    if explicit {
                        stop.send(()).unwrap();
                    } else {
                        drop(stop);
                    }
                    break;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        });
        let dir =
            std::env::temp_dir().join(format!("apexes-refused-stop-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir(&dir).unwrap();
        let mut staging = FinalStopStaging::new(dir.clone());
        let mut periodic = apexes_backtest::periodic_capture::PeriodicCapture::new(1, 1).unwrap();
        let (_, terminal, _) = tokio::time::timeout(
            Duration::from_secs(10),
            apexes_live_trading::run_live_trading_with_final_stop_staging(
                config,
                &reg,
                restore_startup(selection.clone(), probe),
                manager,
                futures::stream::empty(),
                receiver,
                &mut periodic,
                &mut staging,
            ),
        )
        .await
        .unwrap()
        .unwrap();
        driver.await.unwrap();
        assert_eq!(terminal.checkpoint.cursor.ordinal, 11);
        // Prefix inspection is deliberately fail-closed under database
        // contention or its 250 ms deadline. Exact classification with a
        // successful terminal candidate is covered by the deterministic
        // final_stop_staging unit tests. Do not require the optional
        // inspection to succeed on a contended hosted runner.
        if explicit {
            assert!(matches!(
                staging.outcome(),
                Some(Err(
                    FinalStopRefusal::MissingEarlierCandidate
                    | FinalStopRefusal::Candidate(
                        apexes_backtest::periodic_capture::PeriodicRefusal::ExecutionPrefixUnavailable
                    )
                ))
            ), "unexpected explicit stop outcome: {:?}", staging.outcome());
        } else {
            assert_eq!(
                staging.outcome(),
                Some(&Err(FinalStopRefusal::NotExplicitStop))
            );
        }
        assert!(staging.retained().is_empty());
        assert!(!health.is_engaged());
        assert_eq!(fixture.claim_count().await, 1);
        let mut store = fixture.store().await;
        store.verify_coherent_boundary(&terminal).await.unwrap();
        drop(store);
        std::fs::remove_dir_all(dir).unwrap();
        fixture.cleanup().await;
    }
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL"]
async fn atomic_final_stop_refusal_never_falls_back_to_terminal_publication() {
    use apexes_live_trading::final_stop_staging::{FinalStopRefusal, FinalStopStaging};
    for explicit in [true, false] {
        let fixture = Fixture::new().await;
        let selection = fixture.seed().await;
        let reg = registry();
        let (manager, config, health) = fixture.manager(&reg).await;
        let probe = Probe::new(0);
        let observed = probe.observed.clone();
        let (stop, receiver) = oneshot::channel();
        let driver = tokio::spawn(async move {
            loop {
                if !observed.lock().unwrap().is_empty() {
                    if explicit {
                        stop.send(()).unwrap();
                    } else {
                        drop(stop);
                    }
                    break;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        });
        let dir = std::env::temp_dir().join(format!(
            "apexes-refused-atomic-stop-{}",
            uuid::Uuid::new_v4()
        ));
        std::fs::create_dir(&dir).unwrap();
        let selected = dir.join("selected-intent.sha256");
        let mut staging = FinalStopStaging::new_atomic_publication(dir.clone(), selected.clone());
        let mut periodic = apexes_backtest::periodic_capture::PeriodicCapture::new(1, 1).unwrap();
        let result = tokio::time::timeout(
            Duration::from_secs(10),
            apexes_live_trading::run_live_trading_with_final_stop_staging(
                config,
                &reg,
                restore_startup(selection.clone(), probe),
                manager,
                futures::stream::empty(),
                receiver,
                &mut periodic,
                &mut staging,
            ),
        )
        .await
        .unwrap();
        driver.await.unwrap();
        assert!(
            matches!(result, Err(ApexesError::InvalidBacktestConfig { ref reason }) if reason.contains("atomic periodic batch publication refused"))
        );
        // Prefix inspection is deliberately fail-closed under database
        // contention or its 250 ms deadline. Exact classification with a
        // successful terminal candidate is covered by the deterministic
        // final_stop_staging unit tests. Do not require the optional
        // inspection to succeed on a contended hosted runner.
        if explicit {
            assert!(matches!(
                staging.outcome(),
                Some(Err(
                    FinalStopRefusal::MissingEarlierCandidate
                    | FinalStopRefusal::Candidate(
                        apexes_backtest::periodic_capture::PeriodicRefusal::ExecutionPrefixUnavailable
                    )
                ))
            ), "unexpected explicit stop outcome: {:?}", staging.outcome());
        } else {
            assert_eq!(
                staging.outcome(),
                Some(&Err(FinalStopRefusal::NotExplicitStop))
            );
        }
        assert!(staging.retained().is_empty());
        assert!(staging.attempt().is_none());
        assert!(!selected.exists());
        assert!(health.is_engaged());
        assert_old_head(&fixture, &selection).await;
        assert_eq!(fixture.claim_count().await, 1);
        let pool = sqlx::PgPool::connect(&fixture.url).await.unwrap();
        let absent: bool = sqlx::query_scalar("SELECT NOT EXISTS(SELECT 1 FROM strategy_checkpoint_boundary) AND NOT EXISTS(SELECT 1 FROM strategy_checkpoint_batch) AND NOT EXISTS(SELECT 1 FROM strategy_checkpoint_batch_members)")
            .fetch_one(&pool).await.unwrap();
        assert!(absent);
        pool.close().await;
        std::fs::remove_dir_all(dir).unwrap();
        fixture.cleanup().await;
    }
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL"]
async fn consumer_timing_export_matches_independent_runtime_callbacks() {
    for existing in [false, true] {
        exercise_consumer_timing_retention(existing).await;
    }
}

async fn exercise_consumer_timing_retention(existing: bool) {
    use apexes_backtest::clock::LiveObservationPolicy;
    use apexes_backtest::observation_receipt::{CapturedObservations, ObservationTimingExport};
    use apexes_live_trading::timing_retention::{
        retain_acknowledged_timing, run_live_trading_with_timing_retention_on_stop,
    };
    let fixture = Fixture::new().await;
    let selection = fixture.seed().await;
    let predecessor = selection.receipt().cursor;
    let at = Utc::now() - chrono::TimeDelta::seconds(10);
    let mut events = sample_events();
    let MarketEvent::Trade(trade) = &mut events[1] else {
        unreachable!()
    };
    trade.timestamp = at;
    events.push(MarketEvent::Bar(apexes_core::Bar {
        symbol: "BTCUSDT".into(),
        venue: Venue::Binance,
        open: dec!(100),
        high: dec!(100),
        low: dec!(100),
        close: dec!(100),
        volume: dec!(1),
        interval: apexes_core::BarInterval::OneSecond,
        open_time: at,
        close_time: at + chrono::TimeDelta::seconds(1),
    }));
    let reg = registry_with(
        Arc::new(MockExecutionGateway::new()),
        Arc::new(MockMarketDataProvider {
            events: events.clone(),
            keep_open: true,
        }),
    );
    reg.register::<LiveObservationPolicy, ()>((), LiveObservationPolicy::ConsumerUtc)
        .unwrap();
    let (manager, mut config, health) = fixture.manager(&reg).await;
    config.initial_balances.insert("BTC".into(), dec!(0));
    let initial_balances = config.initial_balances.clone();
    let instruments = config.instruments.clone();
    let scope = config
        .instruments
        .iter()
        .map(|i| (i.venue, i.symbol.clone()))
        .collect::<Vec<_>>();
    let probe = Probe::new(0);
    let times = probe.observed_at.clone();
    let driver_times = times.clone();
    let (stop, receiver) = oneshot::channel();
    let driver = tokio::spawn(async move {
        loop {
            if driver_times.lock().unwrap().len() == 2 {
                let _ = stop.send(());
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    });
    let dir =
        std::env::temp_dir().join(format!("apexes-timing-retention-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir(&dir).unwrap();
    let path = dir.join("timing.json");
    if existing {
        std::fs::write(&path, b"existing evidence").unwrap();
    }
    let result = tokio::time::timeout(
        Duration::from_secs(20),
        run_live_trading_with_timing_retention_on_stop(
            config,
            &reg,
            restore_startup(selection.clone(), probe),
            manager,
            futures::stream::empty(),
            receiver,
            &path,
        ),
    )
    .await;
    driver.abort();
    let run = result.unwrap().unwrap();
    let boundary = run.boundary;
    let captured = run.capture;
    let times = times.lock().unwrap().clone();
    assert_eq!(times.len(), 2);
    assert!(times[0] > at && times[1] >= times[0]);
    assert!(times[1] > at + chrono::TimeDelta::seconds(1));
    let records = events
        .into_iter()
        .skip(1)
        .zip(times)
        .enumerate()
        .map(|(i, (event, observed_at))| CompletedObservation {
            cursor: StateCursor {
                ordinal: predecessor.ordinal + i as u64 + 1,
                observed_at,
            },
            event,
        })
        .collect::<Vec<_>>();
    let through = records.last().unwrap().cursor;
    assert_eq!(boundary.checkpoint.cursor, through);
    let expected = ObservationReceipt::build(
        predecessor,
        through,
        ObservationClock::ConsumerUtc,
        &scope,
        &records,
    )
    .unwrap();
    assert_eq!(captured.receipt, expected);
    let bytes = captured.encode_durable().unwrap();
    let restored = CapturedObservations::decode_durable(&bytes, predecessor, through).unwrap();
    let export = ObservationTimingExport::from_capture(&restored).unwrap();
    let bytes = export.encode(&scope).unwrap();
    if existing {
        assert_eq!(
            run.retention.unwrap_err().kind(),
            std::io::ErrorKind::AlreadyExists
        );
        assert_eq!(std::fs::read(&path).unwrap(), b"existing evidence");
        // Retrying the retained capture does not run trading again.
        let retry = dir.join("retry.json");
        assert_eq!(
            retain_acknowledged_timing(&retry, &boundary, &captured, &scope).unwrap(),
            expected
        );
        assert_eq!(std::fs::read(retry).unwrap(), bytes);
    } else {
        assert_eq!(run.retention.unwrap(), expected);
        assert_eq!(std::fs::read(&path).unwrap(), bytes);
    }
    let wrong_path = dir.join("wrong.json");
    let mut wrong = boundary.clone();
    wrong.capture_sha256 = Some("0".repeat(64));
    assert!(retain_acknowledged_timing(&wrong_path, &wrong, &captured, &scope).is_err());
    assert!(!wrong_path.exists());
    let verified = ObservationTimingExport::decode_verified(&bytes, &expected, &scope).unwrap();
    assert_eq!(verified.records, records);
    let json: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    let keys = json.as_object().unwrap();
    assert_eq!(keys.len(), 3);
    assert!(
        keys.contains_key("version")
            && keys.contains_key("receipt")
            && keys.contains_key("records")
    );
    let mut store = fixture.store().await;
    store.verify_coherent_boundary(&boundary).await.unwrap();
    let coherent =
        apexes_live_trading::CoherentRecoverySelection::new(selection.clone(), boundary.clone())
            .unwrap();
    let independent = apexes_live_trading::ObservationBoundaryEvidence::new(
        OWNER_SHA256.into(),
        selection.receipt().clone(),
        boundary.clone(),
        expected,
    )
    .unwrap();
    let closing_at = through.observed_at + chrono::TimeDelta::seconds(1);
    let wallet = |at| apexes_live_trading::WalletEvidence {
        window: apexes_live_trading::EvidenceWindow {
            started_at: at,
            finished_at: at,
        },
        owner_fingerprint: OWNER_SHA256.into(),
        venue: Venue::Binance,
        asset_class: AssetClass::Spot,
        account_wide_complete: true,
        balances: initial_balances
            .iter()
            .map(|(asset, amount)| {
                (
                    asset.clone(),
                    apexes_live_trading::spot_recovery::SpotWalletBalance {
                        free: *amount,
                        locked: dec!(0),
                    },
                )
            })
            .collect(),
    };
    let opening = apexes_live_trading::OpeningWalletEvidence {
        predecessor: selection.receipt().clone(),
        wallet: wallet(predecessor.observed_at),
    };
    let closing = wallet(closing_at);
    let mut balances = initial_balances.into_iter().collect::<Vec<_>>();
    balances.sort_by(|a, b| a.0.cmp(&b.0));
    let allocation = apexes_live_trading::OpeningTrackedAssetEvidence {
        version: 1,
        predecessor: selection.receipt().clone(),
        owner_fingerprint: OWNER_SHA256.into(),
        captured_at: predecessor.observed_at,
        balances,
    };
    let window = apexes_live_trading::RecoveryEvidenceWindow {
        terminal_window: closing.window,
        terminal_owner_fingerprint: OWNER_SHA256.into(),
        terminal_evidence_complete: true,
        terminal_orders: vec![],
        open_orders: apexes_live_trading::OpenOrderCoverage {
            window: closing.window,
            owner_fingerprint: OWNER_SHA256.into(),
            venue: Venue::Binance,
            asset_class: AssetClass::Spot,
            account_wide_complete: true,
            open_order_count: 0,
            foreign_order_count: 0,
        },
    };
    let conversion = apexes_live_trading::ConversionScopeEvidence {
        version: 1,
        boundary: boundary.clone(),
        owner_fingerprint: OWNER_SHA256.into(),
        instruments: vec![apexes_live_trading::EvidenceInstrumentScope {
            venue: Venue::Binance,
            symbol: "BTCUSDT".into(),
            base: "BTC".into(),
            quote: "USDT".into(),
            role: apexes_live_trading::EvidenceInstrumentRole::StrategyInventory,
        }],
    };
    let marks = apexes_live_trading::ClosingFeeMarkEvidence {
        version: 1,
        boundary: boundary.clone(),
        owner_fingerprint: OWNER_SHA256.into(),
        rates: vec![],
        symbols: vec![],
    };
    Box::pin(qualify_selected_fee_journal_fixture(
        &coherent,
        &mut store,
        &fixture.url,
        &instruments,
        (&opening, &closing, &allocation),
        (&conversion, &independent, &window, closing_at),
        &marks,
        true,
        vec![],
        None,
    ))
    .await;
    store.verify_coherent_boundary(&boundary).await.unwrap();
    assert_eq!(fixture.claim_count().await, 1);
    assert!(!health.is_engaged());
    drop(store);
    fixture.cleanup().await;
    std::fs::remove_dir_all(dir).unwrap();
}

mod consumer_fee_journal;

#[tokio::test]
#[ignore = "requires isolated PostgreSQL"]
async fn no_completed_market_observation_does_not_publish_a_checkpoint() {
    let fixture = Fixture::new().await;
    let selection = fixture.seed().await;
    let reg = registry_with(
        Arc::new(MockExecutionGateway::new()),
        Arc::new(MockMarketDataProvider {
            events: vec![sample_events().remove(0)],
            keep_open: true,
        }),
    );
    let (manager, config, health) = fixture.manager(&reg).await;
    let (stop, receiver) = oneshot::channel();
    let driver = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(200)).await;
        let _ = stop.send(());
    });
    let result = tokio::time::timeout(
        Duration::from_secs(5),
        apexes_live_trading::run_live_trading_with_observation_capture_on_stop(
            config,
            &reg,
            restore_startup(selection.clone(), Probe::new(0)),
            manager,
            futures::stream::empty(),
            receiver,
        ),
    )
    .await
    .unwrap();
    driver.abort();
    assert!(result.is_err());
    assert!(health.is_engaged());
    assert_old_head(&fixture, &selection).await;
    fixture.cleanup().await;
}

// Actual managed runtime, real PostgreSQL and mocked exchange transport.
struct RuntimeTimerProbe {
    value: u64,
    scheduled: bool,
    fired: bool,
    terminal: bool,
    stop: Option<oneshot::Sender<()>>,
    drop_stop: bool,
    execution_free: bool,
    reschedule_seconds: i64,
    refuse_continued_intent: bool,
    trace: Arc<std::sync::Mutex<Vec<&'static str>>>,
}

impl RuntimeTimerProbe {
    fn new(stop: Option<oneshot::Sender<()>>) -> Self {
        Self {
            value: 42,
            scheduled: false,
            fired: false,
            terminal: false,
            stop,
            drop_stop: false,
            execution_free: false,
            reschedule_seconds: 60,
            refuse_continued_intent: false,
            trace: Default::default(),
        }
    }
    fn observe(&mut self, name: &'static str, delta: u64) {
        self.value += delta;
        self.trace.lock().unwrap().push(name);
    }
    fn maybe_stop(&mut self) {
        if self.fired
            && (self.terminal || self.execution_free)
            && let Some(stop) = self.stop.take()
        {
            if self.drop_stop {
                drop(stop);
            } else {
                stop.send(()).unwrap();
            }
        }
    }
    fn replay_market(&mut self) {
        self.observe("market", 1);
        if !self.execution_free {
            self.observe("order", 10);
        }
    }

    fn no_orders(stop: Option<oneshot::Sender<()>>) -> Self {
        let mut probe = Self::new(stop);
        probe.execution_free = true;
        probe
    }
}

impl Strategy for RuntimeTimerProbe {
    fn on_market_event(&mut self, _: &MarketEvent, _: &StrategyContext) -> Vec<OrderIntent> {
        self.observe("market", 1);
        if self.execution_free && !self.refuse_continued_intent {
            vec![]
        } else {
            vec![callback_probe_intent(false)]
        }
    }
    fn on_order_outcome(&mut self, outcome: &OrderOutcome<'_>) {
        assert_eq!(outcome.intent_id, Some(IntentId(1)));
        assert!(matches!(outcome.kind, OrderOutcomeKind::Returned { .. }));
        self.observe("order", 10);
    }
    fn on_fill(&mut self, outcome: &FillOutcome<'_>) {
        assert_eq!(outcome.intent_id, Some(IntentId(1)));
        self.observe("fill", 100);
    }
    fn on_order_terminal(&mut self, outcome: &TerminalOutcome<'_>) {
        assert_eq!(outcome.intent_id, Some(IntentId(1)));
        self.observe("terminal", 1000);
        self.terminal = true;
        self.maybe_stop();
    }
    fn timer_capacity(&self) -> Option<usize> {
        Some(2)
    }
    fn update_timers(
        &mut self,
        _: &MarketEvent,
        r: &mut apexes_strategy::timer::TimerRegistration<'_>,
    ) -> Result<(), apexes_strategy::timer::TimerError> {
        if !self.scheduled {
            self.scheduled = true;
            r.schedule(r.watermark() + chrono::TimeDelta::milliseconds(50))?;
        }
        Ok(())
    }
    fn on_timer(
        &mut self,
        observation: apexes_strategy::timer::TimerObservation,
        r: &mut apexes_strategy::timer::TimerRegistration<'_>,
    ) -> Result<(), apexes_strategy::timer::TimerError> {
        self.observe("timer", 10000);
        self.fired = true;
        r.schedule(observation.observed_at + chrono::TimeDelta::seconds(self.reschedule_seconds))?;
        self.maybe_stop();
        Ok(())
    }
    fn checkpoint_schema_version(&self) -> Option<u32> {
        Some(1)
    }
    fn checkpoint_payload(&self) -> Result<String, CheckpointError> {
        Ok(self.value.to_string())
    }
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL"]
async fn managed_fresh_timer_actual_callbacks_commit_and_replay() {
    exercise_managed_fresh_timer(RuntimeTimerExercise::Commit).await;
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL"]
async fn managed_fresh_timer_refuses_dropped_stop_and_failed_retention() {
    for exercise in [
        RuntimeTimerExercise::DroppedStop,
        RuntimeTimerExercise::RetentionFailure,
        RuntimeTimerExercise::DigestRetentionFailure,
    ] {
        exercise_managed_fresh_timer(exercise).await;
    }
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL"]
async fn managed_fresh_timer_cancellation_faults_gate_without_publication() {
    exercise_managed_fresh_timer(RuntimeTimerExercise::Cancel).await;
}

#[derive(Clone, Copy)]
enum RuntimeTimerExercise {
    Commit,
    DroppedStop,
    RetentionFailure,
    DigestRetentionFailure,
    Cancel,
}

async fn exercise_managed_fresh_timer(exercise: RuntimeTimerExercise) {
    use apexes_backtest::clock::LiveObservationPolicy;
    use apexes_live_trading::{
        managed_timer_stop::run_live_trading_with_fresh_timer_checkpoint_on_stop,
        timer_attachment_retention::{RetainedTimerAttachment, retain_proposed_timer_attachment},
        timer_checkpoint_attachment::inspect_verified_attachment,
    };
    let fixture = Fixture::new().await;
    let selection = fixture.seed().await;
    let gateway = Arc::new(MockExecutionGateway::new());
    let registry = registry_with(
        gateway.clone(),
        Arc::new(MockMarketDataProvider {
            events: sample_events(),
            keep_open: true,
        }),
    );
    registry
        .register::<LiveObservationPolicy, ()>((), LiveObservationPolicy::ConsumerUtc)
        .unwrap();
    let (manager, config, health) = fixture.manager(&registry).await;
    let pool = sqlx::PgPool::connect(&fixture.url).await.unwrap();
    let driver_pool = pool.clone();
    let (updates, stream) = futures::channel::mpsc::unbounded();
    let driver = tokio::spawn(async move {
        let (id, exchange_id, _) =
            wait_for_callback_order(&driver_pool, uuid::Uuid::nil(), false).await;
        publish_mock_fill(
            &gateway,
            &updates,
            id,
            exchange_id,
            "managed-fresh-timer-fill",
        );
    });
    let (stop, receiver) = oneshot::channel();
    let (mut active, _held_stop) = if matches!(exercise, RuntimeTimerExercise::Cancel) {
        (RuntimeTimerProbe::new(None), Some(stop))
    } else {
        (RuntimeTimerProbe::new(Some(stop)), None)
    };
    active.drop_stop = matches!(exercise, RuntimeTimerExercise::DroppedStop);
    let active_trace = active.trace.clone();
    let candidate = RuntimeTimerProbe::new(None);
    let replay_trace = candidate.trace.clone();
    let directory =
        std::env::temp_dir().join(format!("apexes-managed-timer-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir(&directory).unwrap();
    let path = directory.join("proposal");
    if matches!(exercise, RuntimeTimerExercise::RetentionFailure) {
        std::fs::write(&path, b"existing evidence").unwrap();
    }
    let retained = Arc::new(std::sync::Mutex::new(None));
    let retention = retained.clone();
    let mut run = Box::pin(run_live_trading_with_fresh_timer_checkpoint_on_stop(
        config,
        &registry,
        active,
        selection.clone(),
        candidate,
        manager,
        stream,
        receiver,
        |s, _, _| {
            s.replay_market();
            Ok(())
        },
        &path,
        move |digest, _receipt| {
            if matches!(exercise, RuntimeTimerExercise::DigestRetentionFailure) {
                return Err(apexes_core::ApexesError::InvalidBacktestConfig {
                    reason: "independent digest retention refused".into(),
                });
            }
            *retention.lock().unwrap() = Some(digest.to_owned());
            Ok(())
        },
    ));
    let result =
        if matches!(exercise, RuntimeTimerExercise::Cancel) {
            let observed = async {
                loop {
                    {
                        let trace = active_trace.lock().unwrap();
                        if trace.contains(&"timer") && trace.contains(&"terminal") {
                            break;
                        }
                    }
                    tokio::task::yield_now().await;
                }
            };
            tokio::time::timeout(Duration::from_secs(20),async{
            tokio::select! {
                _ = &mut run => panic!("managed timer session ended before observed cancellation"),
                () = observed => (),
            }
        }).await.unwrap();
            None
        } else {
            Some(
                tokio::time::timeout(Duration::from_secs(20), &mut run)
                    .await
                    .unwrap(),
            )
        };
    drop(run);
    driver.await.unwrap();
    if !matches!(exercise, RuntimeTimerExercise::Commit) {
        assert!(result.is_none_or(|r| r.is_err()));
        assert!(health.is_engaged());
        assert!(retained.lock().unwrap().is_none());
        assert_eq!(fixture.claim_count().await, 1);
        assert_old_head(&fixture, &selection).await;
        if matches!(exercise, RuntimeTimerExercise::RetentionFailure) {
            assert_eq!(std::fs::read(&path).unwrap(), b"existing evidence");
        } else if matches!(exercise, RuntimeTimerExercise::DigestRetentionFailure) {
            // The durable proposal is not commit acknowledgement.
            assert!(path.exists());
        } else {
            assert!(!path.exists());
        }
        pool.close().await;
        fixture.cleanup().await;
        std::fs::remove_dir_all(directory).unwrap();
        return;
    }
    let (report, output) = result.unwrap().unwrap();
    assert_eq!(report.trades.len(), 1);
    assert_eq!(output.capture.market.records.len(), 1);
    assert_eq!(output.capture.timers.pending.capture.turns.len(), 2);
    assert_eq!(output.capture.timers.rows.len(), 2);
    assert_eq!(output.capture.timers.pending.pending.pending.len(), 1);
    let trace = active_trace.lock().unwrap().clone();
    assert_eq!(trace.len(), 5);
    assert_eq!(trace, *replay_trace.lock().unwrap());
    let digest = retained.lock().unwrap().clone().unwrap();
    assert_eq!(output.proposal_sha256, digest);
    let proposal = RetainedTimerAttachment::read_verified(&path, &digest).unwrap();
    assert_eq!(proposal.attachment(), output.attachment);
    assert_eq!(proposal.proposed(), &output.receipt);
    assert!(RetainedTimerAttachment::read_verified(&path, &"0".repeat(64)).is_err());
    assert!(
        retain_proposed_timer_attachment(
            &path,
            &proposal.selection(),
            proposal.attachment(),
            proposal.proposed()
        )
        .is_err()
    );
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(
            std::fs::metadata(&path).unwrap().permissions().mode() & 0o777,
            0o600
        );
    }
    let selected = proposal.selection();
    let changed_path = directory.join("altered");
    let mut changed = std::fs::read(&path).unwrap();
    let end = changed.len() - 1;
    changed[end] ^= 1;
    std::fs::write(&changed_path, &changed).unwrap();
    assert!(RetainedTimerAttachment::read_verified(&changed_path, &digest).is_err());
    // Even a newly selected digest cannot bless altered inner evidence.
    assert!(
        RetainedTimerAttachment::read_verified(
            &changed_path,
            &apexes_live_trading::timer_checkpoint_attachment::attachment_sha256(&changed)
        )
        .is_err()
    );
    let mut store = fixture.store().await;
    let replay = RuntimeTimerProbe::new(None);
    let readback_trace = replay.trace.clone();
    inspect_verified_attachment(
        &mut store,
        &fixture.url,
        &selected,
        proposal.proposed(),
        replay,
        |s, _, _| {
            s.replay_market();
            Ok(())
        },
    )
    .await
    .unwrap();
    assert_eq!(trace, *readback_trace.lock().unwrap());
    assert!(!health.is_engaged());
    drop(store);
    pool.close().await;
    fixture.cleanup().await;
    std::fs::remove_dir_all(directory).unwrap();
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL"]
async fn managed_fresh_timer_preflight_refuses_wrong_seed_or_missing_clock_before_claim() {
    use apexes_backtest::clock::LiveObservationPolicy;
    use apexes_live_trading::managed_timer_stop::run_live_trading_with_fresh_timer_checkpoint_on_stop;
    for case in 0..3 {
        let fixture = Fixture::new().await;
        let selection = fixture.seed().await;
        let registry = registry_with(
            Arc::new(MockExecutionGateway::new()),
            Arc::new(MockMarketDataProvider {
                events: sample_events(),
                keep_open: true,
            }),
        );
        if case != 2 {
            registry
                .register::<LiveObservationPolicy, ()>((), LiveObservationPolicy::ConsumerUtc)
                .unwrap();
        }
        let (manager, config, health) = fixture.manager(&registry).await;
        let (stop, receiver) = oneshot::channel();
        let mut active = RuntimeTimerProbe::new(Some(stop));
        let mut candidate = RuntimeTimerProbe::new(None);
        if case == 0 {
            active.value = 41;
        }
        if case == 1 {
            candidate.value = 41;
        }
        let trace = active.trace.clone();
        let path = std::env::temp_dir().join(format!(
            "apexes-refused-fresh-timer-{}",
            uuid::Uuid::new_v4()
        ));
        let result = tokio::time::timeout(
            Duration::from_secs(5),
            run_live_trading_with_fresh_timer_checkpoint_on_stop(
                config,
                &registry,
                active,
                selection.clone(),
                candidate,
                manager,
                futures::stream::empty(),
                receiver,
                |_, _, _| panic!("preflight refusal must not replay"),
                &path,
                |_, _| panic!("preflight refusal must not retain"),
            ),
        )
        .await
        .unwrap();
        assert!(result.is_err(), "case {case}");
        assert_eq!(fixture.claim_count().await, 0);
        assert!(trace.lock().unwrap().is_empty());
        assert!(health.is_engaged());
        assert!(!path.exists());
        assert_old_head(&fixture, &selection).await;
        fixture.cleanup().await;
    }
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL"]
async fn managed_timer_empty_execution_and_historical_continuation() {
    use apexes_backtest::{
        clock::LiveObservationPolicy,
        supplemental_timer_evidence::{CapturedSupplementalTimers, SupplementalTimerReceipt},
        timer_continuation::TimerContinuationReceipt,
        timer_observations::{
            CapturedPendingTimers, CapturedTimerTurns, PendingTimerReceipt, TimerReceipt, TimerTurn,
        },
    };
    use apexes_live_trading::{
        managed_timer_stop::run_live_trading_with_fresh_timer_checkpoint_on_stop,
        timer_attachment_retention::RetainedTimerAttachment,
        timer_checkpoint_attachment::{
            TimerAttachmentSelection, TimerHistoricalContinuation, encode_attachment,
            inspect_committed_timer_continuation, inspect_verified_attachment,
        },
    };
    use apexes_strategy::timer::TimerSchedule;
    let fixture = Fixture::new().await;
    let selection = fixture.seed().await;
    let registry = registry_with(
        Arc::new(MockExecutionGateway::new()),
        Arc::new(MockMarketDataProvider {
            events: sample_events(),
            keep_open: true,
        }),
    );
    registry
        .register::<LiveObservationPolicy, ()>((), LiveObservationPolicy::ConsumerUtc)
        .unwrap();
    let (manager, config, health) = fixture.manager(&registry).await;
    let (stop, receiver) = oneshot::channel();
    let active = RuntimeTimerProbe::no_orders(Some(stop));
    let trace = active.trace.clone();
    let directory =
        std::env::temp_dir().join(format!("apexes-empty-timer-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir(&directory).unwrap();
    let path = directory.join("proposal");
    let retained_digest = Arc::new(std::sync::Mutex::new(None));
    let digest_out = retained_digest.clone();
    let (report, output) = tokio::time::timeout(
        Duration::from_secs(15),
        run_live_trading_with_fresh_timer_checkpoint_on_stop(
            config,
            &registry,
            active,
            selection.clone(),
            RuntimeTimerProbe::no_orders(None),
            manager,
            futures::stream::empty(),
            receiver,
            |s, _, _| {
                s.replay_market();
                Ok(())
            },
            &path,
            move |digest, _| {
                *digest_out.lock().unwrap() = Some(digest.to_owned());
                Ok(())
            },
        ),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(*trace.lock().unwrap(), vec!["market", "timer"]);
    assert!(report.trades.is_empty());
    assert_eq!(output.capture.timers.receipt.version, 2);
    assert!(output.capture.timers.rows.is_empty());
    assert_eq!(output.capture.execution.last_intent, 0);
    assert_eq!(output.capture.execution.order_count, 0);
    assert_eq!(output.capture.execution.fill_count, 0);
    assert_eq!(
        output.capture.market.fill_observation_prefixes.as_deref(),
        Some([].as_slice())
    );
    let digest = retained_digest.lock().unwrap().clone().unwrap();
    let proposal = RetainedTimerAttachment::read_verified(&path, &digest).unwrap();
    let selected = proposal.selection();
    let mut forged = output.capture.execution.clone();
    forged.last_intent = 1;
    assert!(
        encode_attachment(
            &TimerAttachmentSelection {
                execution: &forged,
                ..selected
            },
            &output.capture.market,
            &output.capture.timers
        )
        .is_err()
    );
    let mut store = fixture.store().await;
    inspect_verified_attachment(
        &mut store,
        &fixture.url,
        &proposal.selection(),
        proposal.proposed(),
        RuntimeTimerProbe::no_orders(None),
        |s, _, _| {
            s.replay_market();
            Ok(())
        },
    )
    .await
    .unwrap();
    let previous = &output.capture.timers;
    let opening = &previous.pending.pending;
    let mut schedule = TimerSchedule::from_snapshot(opening).unwrap();
    let resumed = opening.pending[0].deadline + chrono::TimeDelta::seconds(1);
    let due = schedule.advance(resumed).unwrap();
    assert_eq!(due.len(), 1);
    assert_eq!(due[0].id, opening.pending[0].id);
    schedule
        .schedule(resumed + chrono::TimeDelta::seconds(60))
        .unwrap();
    let MarketEvent::Trade(mut trade) = sample_events().remove(1) else {
        unreachable!()
    };
    trade.timestamp = resumed;
    let turns = vec![TimerTurn {
        ordinal: 1,
        observed_at: resumed,
        due,
        market: Some(MarketEvent::Trade(trade)),
    }];
    let scope = &output.capture.market.scope;
    let timing = TimerReceipt::build(opening.watermark, opening.capacity, scope, &turns).unwrap();
    let pending = schedule.snapshot().unwrap();
    let pending_receipt = PendingTimerReceipt::build(&timing, scope, &turns, &pending).unwrap();
    let evidence = CapturedPendingTimers {
        version: 1,
        capture: CapturedTimerTurns {
            receipt: timing,
            turns,
        },
        pending,
        receipt: pending_receipt,
    };
    let receipt = SupplementalTimerReceipt::build(&evidence, scope, &[]).unwrap();
    let next = CapturedSupplementalTimers {
        version: receipt.version,
        pending: evidence,
        rows: vec![],
        receipt,
    };
    let link = TimerContinuationReceipt::build(previous, &next, scope).unwrap();
    let cursor = StateCursor {
        ordinal: output.capture.closing.cursor.ordinal + 1,
        observed_at: resumed,
    };
    let closing_bytes = capture(&Probe::new(20044), identity(), cursor).unwrap();
    let closing =
        apexes_strategy::checkpoint::verify_checkpoint(&closing_bytes, &identity(), cursor)
            .unwrap();
    let candidate = RuntimeTimerProbe::no_orders(None);
    let continued_trace = candidate.trace.clone();
    inspect_committed_timer_continuation(
        &mut store,
        &fixture.url,
        &proposal,
        TimerHistoricalContinuation {
            link: &link,
            evidence: &next,
            closing: &closing,
        },
        candidate,
        |s, _, _| {
            s.replay_market();
            Ok(())
        },
    )
    .await
    .unwrap();
    assert_eq!(
        *continued_trace.lock().unwrap(),
        vec!["market", "timer", "timer", "market"]
    );
    let mut wrong = closing.clone();
    wrong.envelope_sha256 = "0".repeat(64);
    assert!(
        inspect_committed_timer_continuation(
            &mut store,
            &fixture.url,
            &proposal,
            TimerHistoricalContinuation {
                link: &link,
                evidence: &next,
                closing: &wrong
            },
            RuntimeTimerProbe::no_orders(None),
            |s, _, _| {
                s.replay_market();
                Ok(())
            }
        )
        .await
        .is_err()
    );
    let mut wrong = link.clone();
    wrong.sha256 = "0".repeat(64);
    let candidate = RuntimeTimerProbe::no_orders(None);
    let no_trace = candidate.trace.clone();
    assert!(
        inspect_committed_timer_continuation(
            &mut store,
            &fixture.url,
            &proposal,
            TimerHistoricalContinuation {
                link: &wrong,
                evidence: &next,
                closing: &closing
            },
            candidate,
            |s, _, _| {
                s.replay_market();
                Ok(())
            }
        )
        .await
        .is_err()
    );
    assert!(no_trace.lock().unwrap().is_empty());
    assert!(!health.is_engaged());
    assert_eq!(fixture.claim_count().await, 1);
    store
        .verify_coherent_boundary(proposal.proposed())
        .await
        .unwrap();
    drop(store);
    fixture.cleanup().await;
    std::fs::remove_dir_all(directory).unwrap();
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL"]
async fn committed_timer_continued_runtime_retention_and_history() {
    use apexes_backtest::{
        clock::LiveObservationPolicy,
        continued_timer_capture::{ContinuedTimerCapture, ContinuedTimerOpening},
        timer_history::{TimerHistoryReceipt, TimerHistorySegment},
        unified_loop::UnifiedLoopConfig,
    };
    use apexes_live_trading::{
        continued_timer_diagnostic::{
            capture_committed_timer_diagnostic, inspect_committed_timer_history,
        },
        managed_timer_stop::run_live_trading_with_fresh_timer_checkpoint_on_stop,
        timer_attachment_retention::RetainedTimerAttachment,
    };
    let fixture = Fixture::new().await;
    let selection = fixture.seed().await;
    let registry = registry_with(
        Arc::new(MockExecutionGateway::new()),
        Arc::new(MockMarketDataProvider {
            events: sample_events(),
            keep_open: true,
        }),
    );
    registry
        .register::<LiveObservationPolicy, ()>((), LiveObservationPolicy::ConsumerUtc)
        .unwrap();
    let (manager, mut config, health) = fixture.manager(&registry).await;
    config.initial_balances.insert("BTC".into(), dec!(0));
    let database = OrderStore::inspect_connected_database(&fixture.url)
        .await
        .unwrap();
    let directory =
        std::env::temp_dir().join(format!("apexes-continued-runtime-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir(&directory).unwrap();
    let proposal_path = directory.join("proposal");
    let (stop, receiver) = oneshot::channel();
    let probe = |stop| {
        let mut s = RuntimeTimerProbe::no_orders(stop);
        s.reschedule_seconds = 1;
        s
    };
    let (report, output) = tokio::time::timeout(
        Duration::from_secs(15),
        run_live_trading_with_fresh_timer_checkpoint_on_stop(
            config,
            &registry,
            probe(Some(stop)),
            selection.clone(),
            probe(None),
            manager,
            futures::stream::empty(),
            receiver,
            |s, _, _| {
                s.replay_market();
                Ok(())
            },
            &proposal_path,
            |_, _| Ok(()),
        ),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(report.trades.is_empty());
    let retained =
        RetainedTimerAttachment::read_verified(&proposal_path, &output.proposal_sha256).unwrap();
    let make_config = || UnifiedLoopConfig {
        instruments: vec![btc_usdt_instrument()],
        initial_balances: output
            .capture
            .market
            .ledger
            .as_ref()
            .unwrap()
            .balances
            .iter()
            .cloned()
            .collect(),
        initial_positions: HashMap::new(),
        initial_ledger: None,
        initial_market_condition_monitor: None,
        funding_rate_bps: None,
        risk_free_return: rust_decimal::Decimal::ZERO,
        risk_checker: None,
        margin_tiers: HashMap::new(),
        market_condition_config: None,
        control: None,
        initial_prices: HashMap::new(),
        symbol_rules: HashMap::new(),
    };
    let mut store = fixture.store().await;
    let mut captures = Vec::new();
    // First resume from the actual committed state. Then run another
    // detached continuation from the independently replayed first segment.
    let candidate = probe(None);
    let trace = candidate.trace.clone();
    let (stop, receiver) = oneshot::channel();
    let driver = tokio::spawn(async move {
        loop {
            if trace.lock().unwrap().len() >= 4 {
                stop.send(()).unwrap();
                break;
            }
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    });
    let fresh_trade = || {
        let MarketEvent::Trade(mut trade) = sample_events().remove(1) else {
            unreachable!()
        };
        trade.timestamp = Utc::now();
        MarketEvent::Trade(trade)
    };
    {
        // Configuration refusal must precede even the original replay.
        let mut unsupported = make_config();
        unsupported.funding_rate_bps = Some(dec!(1));
        let (_stop, receiver) = oneshot::channel();
        let candidate = probe(None);
        let trace = candidate.trace.clone();
        let result = Box::pin(capture_committed_timer_diagnostic(
            &mut store,
            &fixture.url,
            &retained,
            candidate,
            |_, _, _| panic!("unsupported config must precede replay"),
            unsupported,
            futures::stream::empty(),
            receiver,
        ))
        .await;
        assert!(result.is_err());
        assert!(trace.lock().unwrap().is_empty());

        // No silently discarded observations in the exact detached input.
        for foreign in [false, true] {
            let MarketEvent::Trade(mut trade) = fresh_trade() else {
                unreachable!()
            };
            if foreign {
                trade.symbol = "ETHUSDT".into();
            } else {
                trade.timestamp = output.capture.closing.cursor.observed_at;
            }
            let (_stop, receiver) = oneshot::channel();
            let candidate = probe(None);
            let trace = candidate.trace.clone();
            let result = Box::pin(capture_committed_timer_diagnostic(
                &mut store,
                &fixture.url,
                &retained,
                candidate,
                |s, _, _| {
                    s.replay_market();
                    Ok(())
                },
                make_config(),
                futures::stream::iter([MarketEvent::Trade(trade)]),
                receiver,
            ))
            .await;
            assert!(
                result
                    .unwrap_err()
                    .to_string()
                    .contains("stale or foreign continuation observation")
            );
            assert_eq!(trace.lock().unwrap().len(), 2);
        }
    }
    let events = futures::stream::iter([fresh_trade()]).chain(futures::stream::pending());
    let first = tokio::time::timeout(
        Duration::from_secs(8),
        capture_committed_timer_diagnostic(
            &mut store,
            &fixture.url,
            &retained,
            candidate,
            |s, _, _| {
                s.replay_market();
                Ok(())
            },
            make_config(),
            events,
            receiver,
        ),
    )
    .await
    .unwrap()
    .unwrap();
    driver.await.unwrap();
    let previous = &output.capture.timers;
    let opening = ContinuedTimerOpening {
        checkpoint: &output.capture.closing,
        expected: &previous.receipt,
        previous,
        scope: &output.capture.market.scope,
    };
    assert_eq!(
        first
            .timers
            .pending
            .capture
            .turns
            .iter()
            .flat_map(|t| &t.due)
            .count(),
        1
    );
    assert_eq!(
        first
            .timers
            .pending
            .capture
            .turns
            .iter()
            .flat_map(|t| &t.due)
            .next()
            .unwrap()
            .id,
        previous.pending.pending.pending[0].id
    );
    assert_eq!(
        first.closing.cursor.ordinal,
        output.capture.closing.cursor.ordinal + 1
    );
    assert_eq!(
        first.timers.pending.pending.last_id,
        previous.pending.pending.last_id + 1
    );
    let first_path = directory.join("continued");
    let first_digest = first.retain_new(&first_path, &opening).unwrap();
    assert!(first.retain_new(&first_path, &opening).is_err());
    let bytes = std::fs::read(&first_path).unwrap();
    assert!(ContinuedTimerCapture::decode_verified(&bytes, &"0".repeat(64), &opening).is_err());
    let first = ContinuedTimerCapture::decode_verified(&bytes, &first_digest, &opening).unwrap();
    captures.push(first);
    let first = &captures[0];

    use apexes_live_trading::{
        recovery_lineage_inspection::inspect_recovery_lineage,
        recovery_lineage_retention::{RetainedRecoveryLineage, retain_recovery_lineage},
    };
    use apexes_oms::RecoveryTurnoverReceipt;
    let receipt = RecoveryTurnoverReceipt::build(
        &retained.selection().execution.owner_sha256,
        retained.selection().predecessor,
        retained.proposed(),
        &first.closing,
        uuid::Uuid::new_v4(),
        &first_digest,
    )
    .unwrap();
    let lineage_path = directory.join("lineage");
    let lineage_digest =
        retain_recovery_lineage(&lineage_path, &receipt, &retained, first).unwrap();
    assert!(retain_recovery_lineage(&lineage_path, &receipt, &retained, first).is_err());
    assert!(
        RetainedRecoveryLineage::read_verified(&lineage_path, &"0".repeat(64), &retained).is_err()
    );
    let lineage =
        RetainedRecoveryLineage::read_verified(&lineage_path, &lineage_digest, &retained).unwrap();
    assert_eq!(lineage.receipt(), &receipt);
    assert_eq!(lineage.continuation(), first);
    Box::pin(qualify_lineage_account_fixture(
        &fixture, &mut store, &selection, &retained, &lineage, &database, &directory,
    ))
    .await;
    let replay = probe(None);
    let lineage_trace = replay.trace.clone();
    inspect_recovery_lineage(
        &mut store,
        &fixture.url,
        &retained,
        &lineage,
        replay,
        |s, _, _| {
            s.replay_market();
            Ok(())
        },
    )
    .await
    .unwrap();
    assert_eq!(lineage_trace.lock().unwrap().len(), 4);
    let mut invalid = receipt.clone();
    invalid.next.run_scope = invalid.previous.run_scope;
    assert!(invalid.verify().is_err());
    assert!(
        retain_recovery_lineage(&directory.join("invalid"), &invalid, &retained, first).is_err()
    );
    let mut bytes = std::fs::read(&lineage_path).unwrap();
    bytes.push(b' ');
    let digest = apexes_live_trading::timer_checkpoint_attachment::attachment_sha256(&bytes);
    assert!(RetainedRecoveryLineage::decode_verified(&bytes, &digest, &retained).is_err());
    let mut forged = first.clone();
    forged.market.ledger.as_mut().unwrap().balances[0].1 += rust_decimal::Decimal::ONE;
    let digest = apexes_live_trading::timer_checkpoint_attachment::attachment_sha256(
        &forged.encode_durable(&opening).unwrap(),
    );
    let forged_receipt = RecoveryTurnoverReceipt::build(
        &receipt.owner_sha256,
        &receipt.original_claim,
        &receipt.previous,
        &forged.closing,
        receipt.next.run_scope,
        &digest,
    )
    .unwrap();
    let path = directory.join("forged-ledger");
    let digest = retain_recovery_lineage(&path, &forged_receipt, &retained, &forged).unwrap();
    let forged = RetainedRecoveryLineage::read_verified(&path, &digest, &retained).unwrap();
    let replay = probe(None);
    let trace = replay.trace.clone();
    assert!(
        inspect_recovery_lineage(
            &mut store,
            &fixture.url,
            &retained,
            &forged,
            replay,
            |_, _, _| panic!("ledger mismatch must precede replay")
        )
        .await
        .is_err()
    );
    assert!(trace.lock().unwrap().is_empty());
    let replay = probe(None);
    let trace = replay.trace.clone();
    assert!(
        inspect_recovery_lineage(
            &mut store,
            &fixture.url,
            &retained,
            &lineage,
            replay,
            |s, _, _| {
                s.replay_market();
                if s.trace.lock().unwrap().len() > 2 {
                    s.value += 1;
                }
                Ok(())
            }
        )
        .await
        .is_err()
    );
    assert_eq!(trace.lock().unwrap().len(), 4);
    assert_eq!(fixture.claim_count().await, 1);
    store
        .verify_coherent_boundary(retained.proposed())
        .await
        .unwrap();

    let mut candidate = probe(None);
    apexes_backtest::supplemental_timer_evidence::qualify_supplemental_timer_replay(
        &previous.receipt,
        &previous.pending,
        opening.scope,
        &previous.rows,
        &mut candidate,
        |s, _, _| {
            s.replay_market();
            Ok(())
        },
    )
    .unwrap();
    apexes_backtest::timer_continuation::qualify_continued_timer_replay(
        &first.link,
        previous,
        &first.timers,
        opening.scope,
        &mut candidate,
        |s, _, _| {
            s.replay_market();
            Ok(())
        },
    )
    .unwrap();
    let trace = candidate.trace.clone();
    let (stop, receiver) = oneshot::channel();
    let driver = tokio::spawn(async move {
        loop {
            if trace.lock().unwrap().len() >= 6 {
                stop.send(()).unwrap();
                break;
            }
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    });
    let second = tokio::time::timeout(
        Duration::from_secs(8),
        apexes_backtest::continued_timer_capture::capture_continued_timer_diagnostic(
            make_config(),
            futures::stream::iter([fresh_trade()]).chain(futures::stream::pending()),
            candidate,
            ContinuedTimerOpening {
                checkpoint: &first.closing,
                expected: &first.timers.receipt,
                previous: &first.timers,
                scope: opening.scope,
            },
            receiver,
        ),
    )
    .await
    .unwrap()
    .unwrap();
    driver.await.unwrap();
    use apexes_live_trading::timer_history_retention::read_timer_segment_payload;
    use sha2::{Digest, Sha256};
    let segment_path = directory.join("first-segment.json");
    first
        .timers
        .retain_verified_new(&segment_path, &first.link.next, opening.scope)
        .unwrap();
    let segment_bytes = std::fs::read(&segment_path).unwrap();
    let segment_hash = format!("{:x}", Sha256::digest(&segment_bytes));
    let selected_first = read_timer_segment_payload(
        &segment_path,
        &segment_hash,
        &first.link.next,
        opening.scope,
    )
    .unwrap();
    assert_eq!(selected_first, first.timers);
    assert!(
        read_timer_segment_payload(
            &segment_path,
            &"0".repeat(64),
            &first.link.next,
            opening.scope
        )
        .is_err()
    );
    assert!(
        read_timer_segment_payload(
            &segment_path,
            &segment_hash,
            &second.link.next,
            opening.scope
        )
        .is_err()
    );
    let mut noncanonical = segment_bytes;
    noncanonical.push(b' ');
    let altered_segment = directory.join("altered-segment.json");
    std::fs::write(&altered_segment, &noncanonical).unwrap();
    let altered_hash = format!("{:x}", Sha256::digest(&noncanonical));
    assert!(
        read_timer_segment_payload(
            &altered_segment,
            &altered_hash,
            &first.link.next,
            opening.scope
        )
        .is_err()
    );
    let second_path = directory.join("second-segment.json");
    second
        .timers
        .retain_verified_new(&second_path, &second.link.next, opening.scope)
        .unwrap();
    let second_hash = format!("{:x}", Sha256::digest(std::fs::read(&second_path).unwrap()));
    let selected_second =
        read_timer_segment_payload(&second_path, &second_hash, &second.link.next, opening.scope)
            .unwrap();
    assert_eq!(selected_second, second.timers);
    assert!(
        read_timer_segment_payload(
            &second_path,
            &segment_hash,
            &second.link.next,
            opening.scope
        )
        .is_err()
    );
    assert!(
        read_timer_segment_payload(&second_path, &second_hash, &first.link.next, opening.scope)
            .is_err()
    );
    use apexes_live_trading::timer_history_retention::{
        TimerSegmentPayloadSelection, read_timer_segment_payloads,
    };
    let selected = [
        TimerSegmentPayloadSelection {
            path: &segment_path,
            sha256: &segment_hash,
            receipt: &first.link.next,
        },
        TimerSegmentPayloadSelection {
            path: &second_path,
            sha256: &second_hash,
            receipt: &second.link.next,
        },
    ];
    use apexes_live_trading::timer_history_retention::read_timer_segment_payloads_with_budget;
    // A later malformed selection must be refused before trying to read
    // even the first segment, whose path is deliberately absent.
    let mut malformed = second.link.next.clone();
    malformed.sha256 = "A".repeat(64);
    let absent = directory.join("absent-segment.json");
    let invalid_set = [
        TimerSegmentPayloadSelection {
            path: &absent,
            sha256: &segment_hash,
            receipt: &first.link.next,
        },
        TimerSegmentPayloadSelection {
            path: &second_path,
            sha256: &second_hash,
            receipt: &malformed,
        },
    ];
    let refusal = read_timer_segment_payloads(&invalid_set, previous, opening.scope)
        .unwrap_err()
        .to_string();
    assert!(
        refusal.contains("timer transcript does not match the selected receipt"),
        "{refusal}"
    );
    let refusal = read_timer_segment_payload(&absent, &second_hash, &malformed, opening.scope)
        .unwrap_err()
        .to_string();
    assert!(
        refusal.contains("timer transcript does not match the selected receipt"),
        "{refusal}"
    );
    let invalid_file_digest = [
        TimerSegmentPayloadSelection {
            path: &absent,
            sha256: &segment_hash,
            receipt: &first.link.next,
        },
        TimerSegmentPayloadSelection {
            path: &second_path,
            sha256: "bad",
            receipt: &second.link.next,
        },
    ];
    let refusal = read_timer_segment_payloads(&invalid_file_digest, previous, opening.scope)
        .unwrap_err()
        .to_string();
    assert!(
        refusal.contains("invalid selected segment digest"),
        "{refusal}"
    );
    let exact_budget = previous.encode_durable(opening.scope).unwrap().len()
        + std::fs::metadata(&segment_path).unwrap().len() as usize
        + std::fs::metadata(&second_path).unwrap().len() as usize;
    assert!(
        read_timer_segment_payloads_with_budget(
            &selected,
            previous,
            opening.scope,
            exact_budget - 1
        )
        .is_err()
    );
    assert!(
        read_timer_segment_payloads_with_budget(&selected, previous, opening.scope, 0).is_err()
    );
    let exact_payloads =
        read_timer_segment_payloads_with_budget(&selected, previous, opening.scope, exact_budget)
            .unwrap();
    let payloads = read_timer_segment_payloads(&selected, previous, opening.scope).unwrap();
    assert_eq!(payloads, exact_payloads);
    assert_eq!(payloads, vec![selected_first, selected_second]);
    assert!(read_timer_segment_payloads(&[], previous, opening.scope).is_err());
    let too_many: Vec<_> = (0..=apexes_backtest::timer_history::MAX_SEGMENTS)
        .map(|_| TimerSegmentPayloadSelection {
            path: &segment_path,
            sha256: &segment_hash,
            receipt: &first.link.next,
        })
        .collect();
    assert!(read_timer_segment_payloads(&too_many, previous, opening.scope).is_err());
    let segments = [
        TimerHistorySegment {
            link: &first.link,
            evidence: &payloads[0],
            closing: &first.closing,
        },
        TimerHistorySegment {
            link: &second.link,
            evidence: &payloads[1],
            closing: &second.closing,
        },
    ];
    let history =
        TimerHistoryReceipt::build(opening.checkpoint, previous, opening.scope, &segments).unwrap();
    use apexes_live_trading::timer_history_retention::{read_timer_history, retain_timer_history};
    let history_path = directory.join("history.json");
    let history_digest =
        retain_timer_history(&history_path, &history, &retained, &segments).unwrap();
    assert!(retain_timer_history(&history_path, &history, &retained, &segments).is_err());
    assert!(read_timer_history(&history_path, &"0".repeat(64), &retained, &segments).is_err());
    assert!(read_timer_history(&history_path, &history_digest, &retained, &segments[..1]).is_err());
    let history = read_timer_history(&history_path, &history_digest, &retained, &segments).unwrap();
    let mut altered = std::fs::read(&history_path).unwrap();
    altered.push(b' ');
    let altered_path = directory.join("altered-history.json");
    std::fs::write(&altered_path, &altered).unwrap();
    let altered_digest = format!("{:x}", Sha256::digest(&altered));
    assert!(read_timer_history(&altered_path, &history_digest, &retained, &segments).is_err());
    assert!(read_timer_history(&altered_path, &altered_digest, &retained, &segments).is_err());
    let canonical = std::fs::read_to_string(&history_path).unwrap();
    let wrong_original = canonical.replacen(retained.file_sha256(), &"0".repeat(64), 1);
    assert_ne!(canonical, wrong_original);
    let wrong_original_path = directory.join("wrong-original-history.json");
    std::fs::write(&wrong_original_path, wrong_original.as_bytes()).unwrap();
    let wrong_original_digest = format!("{:x}", Sha256::digest(wrong_original.as_bytes()));
    assert!(
        read_timer_history(
            &wrong_original_path,
            &wrong_original_digest,
            &retained,
            &segments
        )
        .is_err()
    );
    let oversized_path = directory.join("oversized-history.json");
    std::fs::write(&oversized_path, vec![b' '; 32 * 1024 + 1]).unwrap();
    assert!(read_timer_history(&oversized_path, &history_digest, &retained, &segments).is_err());

    let replay = probe(None);
    let trace = replay.trace.clone();
    inspect_committed_timer_history(
        &mut store,
        &fixture.url,
        &retained,
        &history,
        &segments,
        replay,
        |s, _, _| {
            s.replay_market();
            Ok(())
        },
    )
    .await
    .unwrap();
    assert_eq!(trace.lock().unwrap().len(), 6);
    let bad_segments = [TimerHistorySegment {
        link: &second.link,
        evidence: &second.timers,
        closing: &second.closing,
    }];
    let replay = probe(None);
    let trace = replay.trace.clone();
    assert!(
        inspect_committed_timer_history(
            &mut store,
            &fixture.url,
            &retained,
            &history,
            &bad_segments,
            replay,
            |s, _, _| {
                s.replay_market();
                Ok(())
            }
        )
        .await
        .is_err()
    );
    assert!(trace.lock().unwrap().is_empty());

    // Even the final segment's malformed receipt must be refused before
    // replaying the original or any intermediate strategy callback.
    let mut malformed_closing = second.closing.clone();
    malformed_closing.envelope_sha256 = "F".repeat(64);
    let malformed_segments = [
        TimerHistorySegment {
            link: &first.link,
            evidence: &first.timers,
            closing: &first.closing,
        },
        TimerHistorySegment {
            link: &second.link,
            evidence: &second.timers,
            closing: &malformed_closing,
        },
    ];
    assert!(
        TimerHistoryReceipt::build(
            opening.checkpoint,
            previous,
            opening.scope,
            &malformed_segments
        )
        .is_err()
    );
    let replay = probe(None);
    let trace = replay.trace.clone();
    assert!(
        inspect_committed_timer_history(
            &mut store,
            &fixture.url,
            &retained,
            &history,
            &malformed_segments,
            replay,
            |s, _, _| {
                s.replay_market();
                Ok(())
            },
        )
        .await
        .is_err()
    );
    assert!(trace.lock().unwrap().is_empty());

    // No order-capable runtime is supplied, even when the strategy emits
    // an intent; the shared loop must abort rather than record a rejection.
    let mut candidate = probe(None);
    candidate.refuse_continued_intent = true;
    let (_stop, receiver) = oneshot::channel();
    let result = tokio::time::timeout(
        Duration::from_secs(5),
        capture_committed_timer_diagnostic(
            &mut store,
            &fixture.url,
            &retained,
            candidate,
            |s, _, _| {
                s.replay_market();
                Ok(())
            },
            make_config(),
            futures::stream::iter([fresh_trade()]).chain(futures::stream::pending()),
            receiver,
        ),
    )
    .await
    .unwrap();
    assert!(result.is_err());
    assert_eq!(fixture.claim_count().await, 1);
    store
        .verify_coherent_boundary(retained.proposed())
        .await
        .unwrap();
    assert!(!health.is_engaged());
    drop(store);
    fixture.cleanup().await;
    std::fs::remove_dir_all(directory).unwrap();
}

// A read-only source with a distinct trailing open-order response.
struct LineageAccountSource {
    owner: String,
    wallet: HashMap<String, apexes_oms::SpotEvidenceBalance>,
    after: usize,
    calls: std::sync::Mutex<Vec<&'static str>>,
}

#[async_trait::async_trait]
impl apexes_oms::SpotEvidenceSource for LineageAccountSource {
    fn owner_fingerprint(&self, _: &serde_json::Value, _: &[Instrument]) -> Result<String, String> {
        Ok(self.owner.clone())
    }
    async fn terminal_order(&self, _: &Order) -> Result<apexes_oms::TerminalOrderEvidence, String> {
        panic!("execution-free evidence must not query individual orders")
    }
    async fn account_open_order_count(&self) -> Result<usize, String> {
        let mut calls = self.calls.lock().unwrap();
        let after = calls.contains(&"wallet");
        calls.push("open");
        Ok(if after { self.after } else { 0 })
    }
    async fn account_open_orders(&self) -> Result<Vec<apexes_oms::SpotOpenOrderEvidence>, String> {
        let mut calls = self.calls.lock().unwrap();
        let after = calls.contains(&"wallet");
        calls.push("open");
        drop(calls);
        Ok((0..if after { self.after } else { 0 })
            .map(|index| apexes_oms::SpotOpenOrderEvidence {
                client_order_id: format!("manual-{index}"),
                exchange_order_id: (index + 1).to_string(),
                symbol: "BTCUSDT".into(),
                side: apexes_core::Side::Buy,
                order_type: apexes_core::OrderType::Limit,
                original_quantity: rust_decimal_macros::dec!(1),
                executed_quantity: rust_decimal_macros::dec!(0),
                price: Some(rust_decimal_macros::dec!(100)),
                stop_price: None,
                status: apexes_core::OrderStatus::New,
            })
            .collect())
    }
    async fn account_trades(
        &self,
        _: &[Instrument],
    ) -> Result<Vec<apexes_oms::SpotAccountTradeEvidence>, String> {
        self.calls.lock().unwrap().push("trades");
        Ok(Vec::new())
    }
    async fn account_wallet(
        &self,
    ) -> Result<HashMap<String, apexes_oms::SpotEvidenceBalance>, String> {
        self.calls.lock().unwrap().push("wallet");
        Ok(self.wallet.clone())
    }
}

async fn qualify_lineage_account_fixture(
    fixture: &Fixture,
    store: &mut OrderStore,
    selection: &RecoverySelection,
    original: &apexes_live_trading::timer_attachment_retention::RetainedTimerAttachment,
    lineage: &apexes_live_trading::recovery_lineage_retention::RetainedRecoveryLineage,
    database: &apexes_oms::ConnectedDatabaseIdentity,
    directory: &std::path::Path,
) {
    use apexes_live_trading::{
        CoherentRecoverySelection,
        recovery_lineage_account::{
            LineageAccountReceipt, LineageAccountSelection, collect_lineage_account,
        },
        recovery_lineage_account_retention::inspect_lineage_account,
    };
    use apexes_oms::SpotEvidenceBalance;
    let boundary =
        CoherentRecoverySelection::new(selection.clone(), original.proposed().clone()).unwrap();
    let instruments = [btc_usdt_instrument()];
    let selected = LineageAccountSelection {
        boundary: &boundary,
        original,
        lineage,
        instruments: &instruments,
        database,
    };
    let mut source = LineageAccountSource {
        owner: OWNER_SHA256.into(),
        wallet: lineage
            .continuation()
            .market
            .ledger
            .as_ref()
            .unwrap()
            .balances
            .iter()
            .map(|(asset, amount)| {
                (
                    asset.clone(),
                    SpotEvidenceBalance {
                        free: *amount,
                        locked: dec!(0),
                    },
                )
            })
            .collect(),
        after: 0,
        calls: Default::default(),
    };
    // Untracked holdings do not get added to the strategy allocation.
    source.wallet.insert(
        "BNB".into(),
        SpotEvidenceBalance {
            free: dec!(1),
            locked: dec!(0),
        },
    );
    let strategy_ref = serde_json::json!({"RustNative":{"name":"fixture"}});
    let probe = || {
        let mut s = RuntimeTimerProbe::no_orders(None);
        s.reschedule_seconds = 1;
        s
    };
    let market = |s: &mut RuntimeTimerProbe, _: &MarketEvent, _: chrono::DateTime<Utc>| {
        s.replay_market();
        Ok(())
    };
    let receipt = collect_lineage_account(
        store,
        &fixture.url,
        &selected,
        probe(),
        market,
        &source,
        &strategy_ref,
    )
    .await
    .unwrap();
    assert_eq!(
        *source.calls.lock().unwrap(),
        vec!["open", "wallet", "trades", "open"]
    );
    let path = directory.join("lineage-account");
    receipt.write_new(&path).unwrap();
    assert!(receipt.write_new(&path).is_err());
    let digest = receipt.sha256().to_owned();
    let read = LineageAccountReceipt::read_verified(&path, &digest).unwrap();
    assert!(LineageAccountReceipt::read_verified(&path, &"0".repeat(64)).is_err());
    let mut bytes = std::fs::read(&path).unwrap();
    bytes.push(b' ');
    assert!(LineageAccountReceipt::decode_verified(&bytes, &digest).is_err());
    inspect_lineage_account(
        store,
        &fixture.url,
        &selected,
        &read,
        &digest,
        probe(),
        market,
    )
    .await
    .unwrap();
    assert!(
        inspect_lineage_account(
            store,
            &fixture.url,
            &selected,
            &read,
            &"0".repeat(64),
            probe(),
            market
        )
        .await
        .is_err()
    );
    use apexes_live_trading::recovery_lineage_freshness::{
        LineageEvidenceAge, SelectedAccountObservation, inspect_recent_lineage_account,
        inspect_stable_lineage_account_pair,
    };
    let age = LineageEvidenceAge::new(chrono::TimeDelta::seconds(60)).unwrap();
    assert!(read.verify_recent_at(age, Utc::now()).is_ok());
    assert!(
        read.verify_recent_at(age, Utc::now() + chrono::TimeDelta::seconds(61))
            .is_err()
    );
    assert!(
        read.verify_recent_at(age, Utc::now() - chrono::TimeDelta::seconds(61))
            .is_err()
    );
    inspect_recent_lineage_account(
        store,
        &fixture.url,
        &selected,
        &read,
        &digest,
        probe(),
        market,
        age,
    )
    .await
    .unwrap();
    source.calls.lock().unwrap().clear();
    let second = collect_lineage_account(
        store,
        &fixture.url,
        &selected,
        probe(),
        market,
        &source,
        &strategy_ref,
    )
    .await
    .unwrap();
    let earlier = || SelectedAccountObservation {
        receipt: &read,
        sha256: &digest,
    };
    let later = || SelectedAccountObservation {
        receipt: &second,
        sha256: second.sha256(),
    };
    inspect_stable_lineage_account_pair(
        store,
        &fixture.url,
        &selected,
        earlier(),
        later(),
        probe(),
        market,
        age,
    )
    .await
    .unwrap();
    let candidate = probe();
    let trace = candidate.trace.clone();
    assert!(
        inspect_stable_lineage_account_pair(
            store,
            &fixture.url,
            &selected,
            earlier(),
            earlier(),
            candidate,
            market,
            age
        )
        .await
        .is_err()
    );
    assert!(trace.lock().unwrap().is_empty());
    assert!(
        inspect_stable_lineage_account_pair(
            store,
            &fixture.url,
            &selected,
            later(),
            earlier(),
            probe(),
            market,
            age
        )
        .await
        .is_err()
    );
    // A change in an untracked account asset is detectable by a pair even
    // though both individual tracked balance comparisons succeed.
    source.calls.lock().unwrap().clear();
    source.wallet.get_mut("BNB").unwrap().free += dec!(1);
    let changed = collect_lineage_account(
        store,
        &fixture.url,
        &selected,
        probe(),
        market,
        &source,
        &strategy_ref,
    )
    .await
    .unwrap();
    let candidate = probe();
    let trace = candidate.trace.clone();
    assert!(
        inspect_stable_lineage_account_pair(
            store,
            &fixture.url,
            &selected,
            earlier(),
            SelectedAccountObservation {
                receipt: &changed,
                sha256: changed.sha256()
            },
            candidate,
            market,
            age
        )
        .await
        .is_err()
    );
    assert!(trace.lock().unwrap().is_empty());
    source.wallet.get_mut("BNB").unwrap().free -= dec!(1);
    source.calls.lock().unwrap().clear();
    source.after = 1;
    assert!(
        collect_lineage_account(
            store,
            &fixture.url,
            &selected,
            probe(),
            market,
            &source,
            &strategy_ref
        )
        .await
        .is_err()
    );
    assert_eq!(
        *source.calls.lock().unwrap(),
        vec!["open", "wallet", "trades", "open"]
    );
    source.after = 0;
    source.calls.lock().unwrap().clear();
    source.wallet.get_mut("USDT").unwrap().free += dec!(1);
    assert!(
        collect_lineage_account(
            store,
            &fixture.url,
            &selected,
            probe(),
            market,
            &source,
            &strategy_ref
        )
        .await
        .is_err()
    );
    assert_eq!(
        *source.calls.lock().unwrap(),
        vec!["open", "wallet", "trades"]
    );
    source.calls.lock().unwrap().clear();
    source.wallet.get_mut("USDT").unwrap().free -= dec!(1);
    source.owner = "0".repeat(64);
    assert!(
        collect_lineage_account(
            store,
            &fixture.url,
            &selected,
            probe(),
            market,
            &source,
            &strategy_ref
        )
        .await
        .is_err()
    );
    assert!(source.calls.lock().unwrap().is_empty());
    source.owner = OWNER_SHA256.into();
    let wrong = apexes_oms::ConnectedDatabaseIdentity::from_sha256("0".repeat(64)).unwrap();
    let wrong_selection = LineageAccountSelection {
        database: &wrong,
        ..selected
    };
    let candidate = probe();
    let trace = candidate.trace.clone();
    assert!(
        collect_lineage_account(
            store,
            &fixture.url,
            &wrong_selection,
            candidate,
            market,
            &source,
            &strategy_ref
        )
        .await
        .is_err()
    );
    assert!(trace.lock().unwrap().is_empty());
    assert!(source.calls.lock().unwrap().is_empty());
    source.wallet.remove("BTC");
    assert!(
        collect_lineage_account(
            store,
            &fixture.url,
            &selected,
            probe(),
            market,
            &source,
            &strategy_ref
        )
        .await
        .is_err()
    );
    assert_eq!(
        *source.calls.lock().unwrap(),
        vec!["open", "wallet", "trades"]
    );
    source.calls.lock().unwrap().clear();
    source.wallet.insert(
        "BTC".into(),
        SpotEvidenceBalance {
            free: dec!(0),
            locked: dec!(0),
        },
    );
    source.wallet.get_mut("BNB").unwrap().locked = dec!(1);
    assert!(
        collect_lineage_account(
            store,
            &fixture.url,
            &selected,
            probe(),
            market,
            &source,
            &strategy_ref
        )
        .await
        .is_err()
    );
    assert_eq!(
        *source.calls.lock().unwrap(),
        vec!["open", "wallet", "trades"]
    );
    source.calls.lock().unwrap().clear();
    source.wallet.get_mut("BNB").unwrap().locked = dec!(0);
    let mut foreign = btc_usdt_instrument();
    foreign.symbol = "ETHUSDT".into();
    let wrong_scope = [foreign];
    let wrong_selection = LineageAccountSelection {
        instruments: &wrong_scope,
        ..selected
    };
    let candidate = probe();
    let trace = candidate.trace.clone();
    assert!(
        collect_lineage_account(
            store,
            &fixture.url,
            &wrong_selection,
            candidate,
            market,
            &source,
            &strategy_ref
        )
        .await
        .is_err()
    );
    assert!(trace.lock().unwrap().is_empty());
    assert!(source.calls.lock().unwrap().is_empty());
    let mut competitor = OrderStore::new(&fixture.url).await.unwrap();
    assert!(competitor.bind_spot_inventory(OWNER).await.is_err());
    drop(competitor);
    store.verify_connected_database(database).await.unwrap();
    assert_eq!(fixture.claim_count().await, 1);
    store
        .verify_coherent_boundary(original.proposed())
        .await
        .unwrap();
}

// Controlled real PostgreSQL attachment write, not a timer-enabled live run.
#[tokio::test]
#[ignore = "requires isolated PostgreSQL"]
async fn combined_timer_attachment_rollback_preserves_claim_head_and_journal() {
    exercise_combined_timer_attachment(AttachmentExercise::Rollback).await;
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL"]
async fn combined_timer_attachment_commit_and_independent_readback() {
    exercise_combined_timer_attachment(AttachmentExercise::Commit).await;
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL"]
async fn combined_timer_attachment_write_refusal_consumes_claim() {
    exercise_combined_timer_attachment(AttachmentExercise::Refusal).await;
}

#[derive(Clone, Copy)]
enum AttachmentExercise {
    Rollback,
    Commit,
    Refusal,
    Cancel,
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL"]
async fn combined_timer_attachment_cancelled_write_consumes_claim() {
    exercise_combined_timer_attachment(AttachmentExercise::Cancel).await;
}

struct AttachmentReplayProbe {
    value: u64,
    start: chrono::DateTime<Utc>,
    divergent: bool,
}

impl Strategy for AttachmentReplayProbe {
    fn on_market_event(&mut self, _: &MarketEvent, _: &StrategyContext) -> Vec<OrderIntent> {
        unreachable!("fixture supplies the isolated market path")
    }
    fn checkpoint_schema_version(&self) -> Option<u32> {
        Some(1)
    }
    fn checkpoint_payload(&self) -> Result<String, CheckpointError> {
        Ok(self.value.to_string())
    }
    fn timer_capacity(&self) -> Option<usize> {
        Some(2)
    }
    fn initialize_timers(
        &mut self,
        r: &mut apexes_strategy::timer::TimerRegistration<'_>,
    ) -> Result<(), apexes_strategy::timer::TimerError> {
        r.schedule(self.start + chrono::TimeDelta::seconds(1))?;
        Ok(())
    }
    fn on_timer(
        &mut self,
        _: apexes_strategy::timer::TimerObservation,
        r: &mut apexes_strategy::timer::TimerRegistration<'_>,
    ) -> Result<(), apexes_strategy::timer::TimerError> {
        self.value += 1000;
        r.schedule(self.start + chrono::TimeDelta::seconds(3))?;
        Ok(())
    }
    fn on_fill(&mut self, _: &FillOutcome<'_>) {
        self.value += 100;
    }
    fn on_order_terminal(&mut self, _: &TerminalOutcome<'_>) {
        self.value += if self.divergent { 10001 } else { 10000 };
    }
}

async fn exercise_combined_timer_attachment(exercise: AttachmentExercise) {
    use apexes_backtest::{
        PortfolioLedger,
        observation_receipt::{CapturedObservations, FillObservationPrefix},
        supplemental_timer_evidence::{
            CapturedSupplementalTimers, SupplementalCallback, SupplementalCallbackRow,
            SupplementalTimerReceipt,
        },
        timer_observations::{
            CapturedPendingTimers, CapturedTimerTurns, PendingTimerReceipt, TimerReceipt, TimerTurn,
        },
    };
    use apexes_live_trading::timer_checkpoint_attachment::{
        TimerAttachmentSelection, attachment_sha256, encode_attachment,
        inspect_verified_attachment, proposed_boundary, publish_verified_attachment,
        stage_attachment_rollback,
    };
    let fixture = Fixture::new().await;
    let selection = fixture.seed().await;
    let gateway = Arc::new(MockExecutionGateway::new());
    let registry = registry_with(
        gateway.clone(),
        Arc::new(MockMarketDataProvider {
            events: vec![],
            keep_open: true,
        }),
    );
    let (mut manager, config, health) = fixture.manager(&registry).await;
    let pool = sqlx::PgPool::connect(&fixture.url).await.unwrap();
    create_empty_ems_tables(&pool).await;
    manager
        .claim_strategy_startup(selection.receipt(), OWNER_SHA256, &config.ems_postgres_url)
        .await
        .unwrap();
    health.startup_ready();
    let run_scope = uuid::Uuid::new_v4();
    let id = manager
        .submit_correlated_order(
            callback_probe_intent(false),
            &HashMap::new(),
            &config.initial_balances,
            apexes_oms::IntentLink {
                run_scope,
                intent_id: IntentId(1),
            },
        )
        .await
        .unwrap();
    let exchange_id = manager.open_orders()[&id].exchange_order_id.clone();
    let (updates, _stream) = futures::channel::mpsc::unbounded();
    publish_mock_fill(
        &gateway,
        &updates,
        id,
        exchange_id.clone(),
        "timer-attachment-fill",
    );
    manager
        .apply_exchange_update(id, exchange_id, OrderStatus::Filled)
        .await
        .unwrap();
    let batch = manager.durable_fill_batch().await.unwrap();
    assert_eq!(batch.len(), 1);
    let fill = batch[0].clone();
    manager.acknowledge_fill_batch(&[fill.id], true).await;
    manager.acknowledge_fill_notifications(&[fill.id], true);
    let terminals = manager.ready_terminal_batch().await;
    assert_eq!(terminals.len(), 1);
    let order = terminals[0].order.clone();
    manager.acknowledge_terminal_batch(&[id]);
    let at = Utc::now().max(order.updated_at).max(fill.filled_at);
    let through = StateCursor {
        ordinal: cursor().ordinal + 1,
        observed_at: at,
    };
    let mut event = sample_events().pop().unwrap();
    if let MarketEvent::Trade(trade) = &mut event {
        trade.timestamp = at;
    }
    let records = vec![CompletedObservation {
        cursor: through,
        event: event.clone(),
    }];
    let scope = vec![(Venue::Binance, "BTCUSDT".into())];
    let mut ledger = PortfolioLedger::new(
        config
            .instruments
            .iter()
            .map(|i| (i.symbol.clone(), i.clone()))
            .collect(),
        config.initial_balances.clone(),
    );
    ledger.observe_spot_price("BTCUSDT", at, fill.price);
    ledger.apply_fill(&fill).unwrap();
    let market = CapturedObservations {
        receipt: ObservationReceipt::build(
            cursor(),
            through,
            ObservationClock::ConsumerUtc,
            &scope,
            &records,
        )
        .unwrap(),
        scope: scope.clone(),
        records,
        registered_risk: None,
        market_monitor_unqualified: false,
        margin_monitor_unqualified: false,
        market_monitor: None,
        margin_tiers: None,
        funding_settlements: None,
        ledger: Some(ledger.inspect_evidence().unwrap()),
        opening_ledger: None,
        fill_observation_prefixes: Some(vec![FillObservationPrefix {
            fill_id: fill.id,
            observations: 1,
        }]),
        opening_risk: None,
        closing_risk_captured_at: None,
        equity_observations: None,
        order_acceptances: None,
        risk_fill_observations: None,
        margin_ticks: None,
    };
    let start = at - chrono::TimeDelta::seconds(2);
    let mut schedule = apexes_strategy::timer::TimerSchedule::new(start, 2).unwrap();
    schedule
        .schedule(start + chrono::TimeDelta::seconds(1))
        .unwrap();
    let due = schedule
        .advance(start + chrono::TimeDelta::seconds(1))
        .unwrap();
    schedule
        .schedule(at + chrono::TimeDelta::seconds(1))
        .unwrap();
    schedule.advance(at).unwrap();
    let turns = vec![
        TimerTurn {
            ordinal: 1,
            observed_at: start + chrono::TimeDelta::seconds(1),
            due,
            market: None,
        },
        TimerTurn {
            ordinal: 2,
            observed_at: at,
            due: vec![],
            market: Some(event),
        },
    ];
    let receipt = TimerReceipt::build(start, 2, &scope, &turns).unwrap();
    let pending = schedule.snapshot().unwrap();
    let pending_receipt = PendingTimerReceipt::build(&receipt, &scope, &turns, &pending).unwrap();
    let pending = CapturedPendingTimers {
        version: 1,
        capture: CapturedTimerTurns { receipt, turns },
        pending,
        receipt: pending_receipt,
    };
    let rows = vec![
        SupplementalCallbackRow {
            ordinal: 1,
            after_turn: 2,
            at,
            callback: SupplementalCallback::Fill {
                fill,
                intent_id: Some(1),
                parent_id: None,
                parent_executed_quantity: None,
            },
        },
        SupplementalCallbackRow {
            ordinal: 2,
            after_turn: 2,
            at,
            callback: SupplementalCallback::Terminal {
                order,
                intent_id: Some(1),
                parent_id: None,
                dispatch_id: None,
            },
        },
    ];
    let timer = SupplementalTimerReceipt::build(&pending, &scope, &rows).unwrap();
    let timers = CapturedSupplementalTimers {
        version: 1,
        pending,
        rows,
        receipt: timer.clone(),
    };
    let envelope = capture(&Probe::new(11153), identity(), through).unwrap();
    let closing =
        apexes_strategy::checkpoint::verify_checkpoint(&envelope, &identity(), through).unwrap();
    let execution = manager
        .inspect_periodic_candidate_prefix(selection.receipt(), through, run_scope, 1, &envelope)
        .await
        .unwrap();
    let selected = TimerAttachmentSelection {
        predecessor: selection.receipt(),
        closing: &closing,
        execution: &execution,
        timer: &timer,
        scope: &scope,
    };
    let bytes = encode_attachment(&selected, &market, &timers).unwrap();
    let digest = attachment_sha256(&bytes);
    assert!(
        stage_attachment_rollback(&mut manager, &selected, &envelope, &bytes, &"0".repeat(64))
            .await
            .is_err()
    );
    for _ in 0..2 {
        stage_attachment_rollback(&mut manager, &selected, &envelope, &bytes, &digest)
            .await
            .unwrap();
        let retained: Vec<u8> =
            sqlx::query_scalar("SELECT envelope FROM strategy_checkpoint_head WHERE singleton")
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(
            retained,
            capture(&Probe::new(42), identity(), cursor()).unwrap()
        );
        let boundaries: i64 =
            sqlx::query_scalar("SELECT count(*) FROM strategy_checkpoint_boundary")
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(boundaries, 0);
        assert_eq!(fixture.claim_count().await, 1);
        assert_eq!(
            manager
                .inspect_periodic_candidate_prefix(
                    selection.receipt(),
                    through,
                    run_scope,
                    1,
                    &envelope
                )
                .await
                .unwrap(),
            execution
        );
        assert!(!health.is_engaged());
    }
    let mut forged = execution.clone();
    forged.rows.orders[0].sha256[0] ^= 1;
    forged.journal_sha256 = forged.rows.journal_sha256();
    let forged_selected = TimerAttachmentSelection {
        execution: &forged,
        ..selected
    };
    let forged_bytes = encode_attachment(&forged_selected, &market, &timers).unwrap();
    assert!(
        stage_attachment_rollback(
            &mut manager,
            &forged_selected,
            &envelope,
            &forged_bytes,
            &attachment_sha256(&forged_bytes)
        )
        .await
        .is_err()
    );
    let mut blocker = pool.begin().await.unwrap();
    sqlx::query("LOCK TABLE strategy_checkpoint_boundary IN ROW EXCLUSIVE MODE NOWAIT")
        .execute(&mut *blocker)
        .await
        .unwrap();
    assert!(
        stage_attachment_rollback(&mut manager, &selected, &envelope, &bytes, &digest)
            .await
            .is_err()
    );
    blocker.rollback().await.unwrap();
    assert_eq!(fixture.claim_count().await, 1);
    assert!(!health.is_engaged());
    if matches!(exercise, AttachmentExercise::Commit) {
        let candidate = |divergent| AttachmentReplayProbe {
            value: 42,
            start,
            divergent,
        };
        let market_path =
            |s: &mut AttachmentReplayProbe, _: &MarketEvent, _: chrono::DateTime<Utc>| {
                s.value += 11; // model complete market decision and order-attempt callback
                Ok(())
            };
        let mut bad_timers = timers.clone();
        if let SupplementalCallback::Fill { fill, .. } = &mut bad_timers.rows[0].callback {
            fill.price += dec!(1);
        }
        bad_timers.receipt =
            SupplementalTimerReceipt::build(&bad_timers.pending, &scope, &bad_timers.rows).unwrap();
        let bad_selected = TimerAttachmentSelection {
            timer: &bad_timers.receipt,
            ..selected
        };
        let bad_bytes = encode_attachment(&bad_selected, &market, &bad_timers).unwrap();
        assert!(
            publish_verified_attachment(
                &mut manager,
                &bad_selected,
                &envelope,
                &bad_bytes,
                &attachment_sha256(&bad_bytes),
                candidate(false),
                market_path
            )
            .await
            .is_err()
        );
        assert!(
            publish_verified_attachment(
                &mut manager,
                &selected,
                &envelope,
                &bytes,
                &digest,
                candidate(true),
                market_path
            )
            .await
            .is_err()
        );
        let before: Vec<u8> =
            sqlx::query_scalar("SELECT envelope FROM strategy_checkpoint_head WHERE singleton")
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(
            before,
            capture(&Probe::new(42), identity(), cursor()).unwrap()
        );
        assert_eq!(fixture.claim_count().await, 1);
        assert!(!health.is_engaged());
        let expected = proposed_boundary(&selected, &digest).unwrap();
        let acknowledged = publish_verified_attachment(
            &mut manager,
            &selected,
            &envelope,
            &bytes,
            &digest,
            candidate(false),
            market_path,
        )
        .await
        .unwrap();
        assert_eq!(acknowledged, expected);
        assert!(!health.is_engaged());
        assert!(
            publish_verified_attachment(
                &mut manager,
                &selected,
                &envelope,
                &bytes,
                &digest,
                candidate(false),
                market_path
            )
            .await
            .is_err()
        );
        drop(manager);
        let mut store = fixture.store().await;
        inspect_verified_attachment(
            &mut store,
            &fixture.url,
            &selected,
            &expected,
            candidate(false),
            market_path,
        )
        .await
        .unwrap();
        let mut wrong = expected.clone();
        wrong.capture_sha256 = Some("0".repeat(64));
        assert!(
            inspect_verified_attachment(
                &mut store,
                &fixture.url,
                &selected,
                &wrong,
                candidate(false),
                market_path
            )
            .await
            .is_err()
        );
        assert!(
            inspect_verified_attachment(
                &mut store,
                &fixture.url,
                &selected,
                &expected,
                candidate(true),
                market_path
            )
            .await
            .is_err()
        );
        let stored: Vec<u8> =
            sqlx::query_scalar("SELECT capture FROM strategy_checkpoint_boundary WHERE singleton")
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(stored, bytes);
        assert_eq!(fixture.claim_count().await, 1);
        drop(store);
    } else {
        if matches!(exercise, AttachmentExercise::Refusal) {
            // The detached preflight has already qualified the genuine journal.
            // Exercise the lower-level write boundary with a forged selection:
            // the transaction must independently reject it and consume the
            // local attempt even though no checkpoint has been published.
            assert!(
                manager
                    .publish_selected_coherent_attachment(
                        selection.receipt(),
                        through,
                        &envelope,
                        &forged_bytes,
                        &forged
                    )
                    .await
                    .is_err()
            );
            assert!(health.is_engaged());
            assert!(
                manager
                    .publish_selected_coherent_attachment(
                        selection.receipt(),
                        through,
                        &envelope,
                        &bytes,
                        &execution
                    )
                    .await
                    .is_err()
            );
            assert_eq!(fixture.claim_count().await, 1);
        } else if matches!(exercise, AttachmentExercise::Cancel) {
            cancel_observed_head_wait(
                &pool,
                manager.publish_selected_coherent_attachment(
                    selection.receipt(),
                    through,
                    &envelope,
                    &bytes,
                    &execution,
                ),
            )
            .await;
            assert!(health.is_engaged());
            assert!(
                manager
                    .publish_selected_coherent_attachment(
                        selection.receipt(),
                        through,
                        &envelope,
                        &bytes,
                        &execution
                    )
                    .await
                    .is_err()
            );
            assert_eq!(fixture.claim_count().await, 1);
        }
        drop(manager);
        assert_old_head(&fixture, &selection).await;
    }
    pool.close().await;
    fixture.cleanup().await;
}

// The actual locked journal is qualified against separately constructed
// test-only observation evidence; this does not model live replay provenance.
#[tokio::test]
#[ignore = "requires isolated PostgreSQL"]
async fn periodic_extension_requires_fresh_locked_execution() {
    exercise_periodic_extension(None, None, false).await;
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL"]
async fn atomic_writer_refuses_observed_claim_head_cycle() {
    exercise_periodic_extension(Some(false), None, false).await;
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL"]
async fn atomic_writer_cancellation_consumes_claim_and_preserves_head() {
    exercise_periodic_extension(Some(true), None, false).await;
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL"]
async fn atomic_writer_refuses_journal_committed_during_head_wait() {
    for isolation in ["repeatable%20read", "serializable"] {
        exercise_periodic_extension(None, Some(isolation), false).await;
    }
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL"]
async fn atomic_writer_refuses_inflight_ems_schema_initialization() {
    exercise_periodic_extension(None, None, true).await;
}

async fn exercise_periodic_extension(
    publication_cancel: Option<bool>,
    snapshot: Option<&str>,
    schema_guard: bool,
) {
    use apexes_backtest::{
        PortfolioLedger,
        observation_receipt::{CapturedObservations, FillObservationPrefix},
        periodic_capture::PeriodicCandidate,
        periodic_commitment::{
            PeriodicCandidateSelection, PeriodicCommitmentError, compare_periodic_extension,
        },
    };
    use apexes_live_trading::periodic_extension::qualify_periodic_extension;
    let mut fixture = Fixture::new().await;
    if let Some(isolation) = snapshot {
        fixture.url.push_str(&format!(
            "&options[default_transaction_isolation]={isolation}"
        ));
    }
    let selection = fixture.seed().await;
    let gateway = Arc::new(MockExecutionGateway::new());
    let registry = registry_with(
        gateway.clone(),
        Arc::new(MockMarketDataProvider {
            events: vec![],
            keep_open: true,
        }),
    );
    let (mut manager, config, health) = fixture.manager(&registry).await;
    manager
        .claim_strategy_startup(selection.receipt(), OWNER_SHA256, &config.ems_postgres_url)
        .await
        .unwrap();
    health.startup_ready();
    let scope = uuid::Uuid::new_v4();
    let mut ledger = PortfolioLedger::new(
        config
            .instruments
            .iter()
            .map(|i| (i.symbol.clone(), i.clone()))
            .collect(),
        config.initial_balances.clone(),
    );
    let records = (1..=3)
        .map(|i| {
            let mut event = sample_events().pop().unwrap();
            let at = cursor().observed_at + chrono::TimeDelta::seconds(i);
            if let MarketEvent::Trade(t) = &mut event {
                t.timestamp = at;
            }
            CompletedObservation {
                cursor: StateCursor {
                    ordinal: cursor().ordinal + i as u64,
                    observed_at: at,
                },
                event,
            }
        })
        .collect::<Vec<_>>();
    let make_candidate = |count: usize, execution, ledger: &PortfolioLedger, prefixes| {
        let through = records[count - 1].cursor;
        let event_scope = vec![(Venue::Binance, "BTCUSDT".into())];
        let capture = CapturedObservations {
            receipt: ObservationReceipt::build(
                cursor(),
                through,
                ObservationClock::SourceAvailability,
                &event_scope,
                &records[..count],
            )
            .unwrap(),
            scope: event_scope,
            records: records[..count].to_vec(),
            registered_risk: None,
            market_monitor_unqualified: false,
            margin_monitor_unqualified: false,
            market_monitor: None,
            margin_tiers: None,
            funding_settlements: None,
            ledger: Some(ledger.inspect_evidence().unwrap()),
            opening_ledger: None,
            fill_observation_prefixes: Some(prefixes),
            opening_risk: Some(apexes_backtest::observation_receipt::OpeningRiskSnapshot {
                captured_at: cursor().observed_at,
                registered_risk: None,
                market_monitor: None,
            }),
            closing_risk_captured_at: Some(through.observed_at),
            equity_observations: Some(vec![]),
            order_acceptances: Some(vec![]),
            risk_fill_observations: Some(vec![]),
            margin_ticks: Some(vec![]),
        };
        PeriodicCandidate {
            predecessor: selection.receipt().clone(),
            cursor: through,
            envelope: apexes_strategy::checkpoint::capture(
                &Probe::new(42 + count as u64),
                identity(),
                through,
            )
            .unwrap(),
            observation_bytes: capture.encode_durable().unwrap(),
            execution,
        }
    };
    let first = records[0].cursor;
    let first_envelope = capture(&Probe::new(43), identity(), first).unwrap();
    let empty = manager
        .inspect_periodic_candidate_prefix(selection.receipt(), first, scope, 0, &first_envelope)
        .await
        .unwrap();
    let prefix_pool = sqlx::PgPool::connect(&fixture.url).await.unwrap();
    create_empty_ems_tables(&prefix_pool).await;
    for statement in [
        "LOCK TABLE parent_orders IN ROW EXCLUSIVE MODE NOWAIT",
        "LOCK TABLE parent_order_children IN ROW EXCLUSIVE MODE NOWAIT",
        "LOCK TABLE strategy_checkpoint_boundary IN ROW EXCLUSIVE MODE NOWAIT",
        "LOCK TABLE strategy_checkpoint_batch IN ROW EXCLUSIVE MODE NOWAIT",
        "LOCK TABLE strategy_checkpoint_batch_members IN ROW EXCLUSIVE MODE NOWAIT",
        "SELECT singleton FROM strategy_checkpoint_head FOR UPDATE",
        "SELECT singleton FROM strategy_checkpoint_startup_claim FOR UPDATE",
    ] {
        let mut blocker = prefix_pool.begin().await.unwrap();
        sqlx::query(statement).execute(&mut *blocker).await.unwrap();
        assert!(
            tokio::time::timeout(
                Duration::from_secs(10),
                manager.inspect_periodic_candidate_prefix(
                    selection.receipt(),
                    first,
                    scope,
                    0,
                    &first_envelope
                )
            )
            .await
            .expect("prefix inspection must refuse within the database bound")
            .is_err(),
            "prefix inspection accepted {statement}"
        );
        blocker.rollback().await.unwrap();
        assert_eq!(
            manager
                .inspect_periodic_candidate_prefix(
                    selection.receipt(),
                    first,
                    scope,
                    0,
                    &first_envelope
                )
                .await
                .unwrap(),
            empty
        );
        assert!(!health.is_engaged());
    }
    prefix_pool.close().await;
    let earlier = make_candidate(1, empty.clone(), &ledger, vec![]);
    let earlier_digest = earlier.commitment_sha256().unwrap();
    let earlier_selected = PeriodicCandidateSelection {
        candidate: &earlier,
        sha256: &earlier_digest,
    };
    use apexes_live_trading::periodic_candidate_receipt::{
        PeriodicCandidateReceipt, PeriodicCandidateReceiptSelection,
        qualify_periodic_receipt_extension,
    };
    let receipt_dir = std::env::temp_dir().join(format!(
        "apexes-periodic-fresh-receipts-{}",
        uuid::Uuid::new_v4()
    ));
    std::fs::create_dir(&receipt_dir).unwrap();
    let early_receipt = persist_periodic_candidate(&receipt_dir, "early", earlier_selected);
    let early_receipt_selected = PeriodicCandidateReceiptSelection {
        receipt: &early_receipt,
        sha256: &earlier_digest,
    };
    let second = records[1].cursor;
    let second_envelope = capture(&Probe::new(44), identity(), second).unwrap();
    let second_empty = make_candidate(2, empty, &ledger, vec![]);
    let second_empty_digest = second_empty.commitment_sha256().unwrap();
    let second_empty_selected = PeriodicCandidateSelection {
        candidate: &second_empty,
        sha256: &second_empty_digest,
    };
    let empty_receipt =
        persist_periodic_candidate(&receipt_dir, "empty-later", second_empty_selected);
    let empty_receipt_selected = PeriodicCandidateReceiptSelection {
        receipt: &empty_receipt,
        sha256: &second_empty_digest,
    };
    qualify_periodic_receipt_extension(
        &mut manager,
        early_receipt_selected,
        empty_receipt_selected,
    )
    .await
    .unwrap();
    qualify_periodic_extension(&mut manager, earlier_selected, second_empty_selected)
        .await
        .unwrap();
    let id = manager
        .submit_correlated_order(
            callback_probe_intent(false),
            &HashMap::new(),
            &config.initial_balances,
            apexes_oms::IntentLink {
                run_scope: scope,
                intent_id: IntentId(1),
            },
        )
        .await
        .unwrap();
    assert_eq!(
        qualify_periodic_extension(&mut manager, earlier_selected, second_empty_selected).await,
        Err(PeriodicCommitmentError::FreshInspection)
    );
    let exchange_id = manager.open_orders()[&id].exchange_order_id.clone();
    let (updates, _stream) = futures::channel::mpsc::unbounded();
    publish_mock_fill(
        &gateway,
        &updates,
        id,
        exchange_id.clone(),
        "periodic-fresh-fill",
    );
    manager
        .apply_exchange_update(id, exchange_id, OrderStatus::Filled)
        .await
        .unwrap();
    let staged = manager.durable_fill_batch().await.unwrap();
    assert_eq!(staged.len(), 1);
    ledger.apply_fill(&staged[0]).unwrap();
    let fill_ids = [staged[0].id];
    manager.acknowledge_fill_batch(&fill_ids, true).await;
    manager.acknowledge_fill_notifications(&fill_ids, true);
    assert_eq!(manager.ready_terminal_batch().await.len(), 1);
    manager.acknowledge_terminal_batch(&[id]);
    let completed = manager
        .inspect_periodic_candidate_prefix(selection.receipt(), second, scope, 1, &second_envelope)
        .await
        .unwrap();
    let later = make_candidate(
        2,
        completed,
        &ledger,
        vec![FillObservationPrefix {
            fill_id: fill_ids[0],
            observations: 1,
        }],
    );
    let later_digest = later.commitment_sha256().unwrap();
    let later_selected = PeriodicCandidateSelection {
        candidate: &later,
        sha256: &later_digest,
    };
    qualify_periodic_extension(&mut manager, earlier_selected, later_selected)
        .await
        .unwrap();
    assert_eq!(
        qualify_periodic_extension(&mut manager, earlier_selected, second_empty_selected).await,
        Err(PeriodicCommitmentError::FreshInspection)
    );
    let late_receipt = persist_periodic_candidate(&receipt_dir, "executed-later", later_selected);
    let late_receipt_selected = PeriodicCandidateReceiptSelection {
        receipt: &late_receipt,
        sha256: &later_digest,
    };
    qualify_periodic_receipt_extension(&mut manager, early_receipt_selected, late_receipt_selected)
        .await
        .unwrap();
    assert_eq!(
        qualify_periodic_receipt_extension(
            &mut manager,
            early_receipt_selected,
            empty_receipt_selected
        )
        .await,
        Err(PeriodicCommitmentError::FreshInspection)
    );
    assert_eq!(
        qualify_periodic_receipt_extension(
            &mut manager,
            early_receipt_selected,
            PeriodicCandidateReceiptSelection {
                sha256: &"0".repeat(64),
                ..late_receipt_selected
            }
        )
        .await,
        Err(PeriodicCommitmentError::Digest)
    );
    let mut forged = later.clone();
    forged.execution.rows.orders[0].sha256[0] ^= 1;
    forged.execution.journal_sha256 = forged.execution.rows.journal_sha256();
    let forged_digest = forged.commitment_sha256().unwrap();
    let forged_selected = PeriodicCandidateSelection {
        candidate: &forged,
        sha256: &forged_digest,
    };
    compare_periodic_extension(earlier_selected, forged_selected).unwrap();
    assert_eq!(
        qualify_periodic_extension(&mut manager, earlier_selected, forged_selected).await,
        Err(PeriodicCommitmentError::FreshInspection)
    );
    let forged_receipt = persist_periodic_candidate(&receipt_dir, "forged", forged_selected);
    assert!(PeriodicCandidateReceipt::read(&receipt_dir.join("forged"), &later_digest).is_err());
    assert_eq!(
        qualify_periodic_receipt_extension(
            &mut manager,
            early_receipt_selected,
            PeriodicCandidateReceiptSelection {
                receipt: &forged_receipt,
                sha256: &forged_digest
            }
        )
        .await,
        Err(PeriodicCommitmentError::FreshInspection)
    );
    let pool = sqlx::PgPool::connect(&fixture.url).await.unwrap();
    let mut lease = pool.begin().await.unwrap();
    sqlx::query(
        "SELECT singleton FROM strategy_checkpoint_startup_claim WHERE singleton FOR UPDATE",
    )
    .fetch_one(&mut *lease)
    .await
    .unwrap();
    assert_eq!(
        qualify_periodic_extension(&mut manager, earlier_selected, later_selected).await,
        Err(PeriodicCommitmentError::FreshInspection)
    );
    assert_eq!(
        qualify_periodic_receipt_extension(
            &mut manager,
            early_receipt_selected,
            late_receipt_selected
        )
        .await,
        Err(PeriodicCommitmentError::FreshInspection)
    );
    lease.rollback().await.unwrap();
    pool.close().await;
    qualify_periodic_extension(&mut manager, earlier_selected, later_selected)
        .await
        .unwrap();
    qualify_periodic_receipt_extension(&mut manager, early_receipt_selected, late_receipt_selected)
        .await
        .unwrap();
    assert!(!health.is_engaged());
    // Select a strictly later final observation with the same completed
    // execution prefix. The final capture is test-constructed, not an
    // assertion of real live-loop quiescence.
    use apexes_live_trading::periodic_batch::{
        PeriodicBatchError, inspect_periodic_batch, qualify_periodic_batch,
    };
    let final_cursor = records[2].cursor;
    let final_envelope = capture(&Probe::new(45), identity(), final_cursor).unwrap();
    let final_execution = manager
        .inspect_periodic_candidate_prefix(
            selection.receipt(),
            final_cursor,
            scope,
            1,
            &final_envelope,
        )
        .await
        .unwrap();
    let final_candidate = make_candidate(
        3,
        final_execution,
        &ledger,
        vec![FillObservationPrefix {
            fill_id: fill_ids[0],
            observations: 1,
        }],
    );
    let final_digest = final_candidate.commitment_sha256().unwrap();
    let final_receipt = persist_periodic_candidate(
        &receipt_dir,
        "final",
        PeriodicCandidateSelection {
            candidate: &final_candidate,
            sha256: &final_digest,
        },
    );
    let final_selected = PeriodicCandidateReceiptSelection {
        receipt: &final_receipt,
        sha256: &final_digest,
    };
    let periodic = [early_receipt_selected, late_receipt_selected];
    let proposal = inspect_periodic_batch(&periodic, final_selected).unwrap();
    assert_eq!(
        proposal,
        qualify_periodic_batch(&mut manager, &periodic, final_selected)
            .await
            .unwrap()
    );
    assert_eq!(proposal.predecessor(), selection.receipt());
    assert_eq!(proposal.owner_sha256(), OWNER_SHA256);
    assert_eq!(proposal.run_scope(), scope);
    assert_eq!(proposal.members().len(), 3);
    assert_eq!(proposal.proposed_head().cursor, final_cursor);
    assert_eq!(
        proposal
            .members()
            .iter()
            .map(|m| m.candidate_sha256.as_str())
            .collect::<Vec<_>>(),
        vec![
            earlier_digest.as_str(),
            later_digest.as_str(),
            final_digest.as_str()
        ]
    );
    assert_eq!(
        inspect_periodic_batch(&[], final_selected),
        Err(PeriodicBatchError::Capacity)
    );
    assert_eq!(
        inspect_periodic_batch(&[early_receipt_selected; 17], final_selected),
        Err(PeriodicBatchError::Capacity)
    );
    assert!(
        inspect_periodic_batch(
            &[late_receipt_selected, early_receipt_selected],
            final_selected
        )
        .is_err()
    );
    assert!(inspect_periodic_batch(&periodic, late_receipt_selected).is_err());
    assert!(
        inspect_periodic_batch(
            &[early_receipt_selected, early_receipt_selected],
            final_selected
        )
        .is_err()
    );
    assert!(
        inspect_periodic_batch(
            &periodic,
            PeriodicCandidateReceiptSelection {
                sha256: &"0".repeat(64),
                ..final_selected
            }
        )
        .is_err()
    );
    let competing = inspect_periodic_batch(&[early_receipt_selected], final_selected).unwrap();
    assert_ne!(competing.sha256(), proposal.sha256());
    assert_eq!(competing.proposed_head(), proposal.proposed_head());
    let attachments = ["early", "executed-later", "final"]
        .map(|name| std::fs::read(receipt_dir.join(name)).unwrap());
    let competing_attachments = [attachments[0].clone(), attachments[2].clone()];
    super::periodic_batch_model::exercise(
        &fixture.url,
        &proposal,
        &attachments,
        &competing,
        &competing_attachments,
    )
    .await;
    assert_eq!(
        proposal,
        qualify_periodic_batch(&mut manager, &periodic, final_selected)
            .await
            .unwrap()
    );
    assert!(!health.is_engaged());
    use apexes_live_trading::periodic_batch::stage_periodic_batch_rollback;
    assert_eq!(
        stage_periodic_batch_rollback(&mut manager, &periodic, final_selected)
            .await
            .unwrap(),
        proposal
    );
    assert_eq!(
        stage_periodic_batch_rollback(&mut manager, &periodic, final_selected)
            .await
            .unwrap(),
        proposal
    );
    assert!(!health.is_engaged());
    // Bypass the live wrapper and independently challenge OMS's
    // exact framing and batch commitment validation.
    let selected = [
        early_receipt_selected,
        late_receipt_selected,
        final_selected,
    ];
    let mut members = selected
        .iter()
        .zip(&attachments)
        .zip(proposal.members())
        .map(|((s, bytes), m)| {
            let c = s.receipt.candidate();
            apexes_oms::RollbackBatchMember {
                checkpoint: &m.checkpoint,
                execution: &c.execution,
                envelope: &c.envelope,
                capture: &c.observation_bytes,
                attachment: bytes,
                candidate_sha256: s.sha256,
                attachment_sha256: &m.attachment_sha256,
            }
        })
        .collect::<Vec<_>>();
    if publication_cancel.is_some() || snapshot.is_some() || schema_guard {
        let pool = sqlx::PgPool::connect(&fixture.url).await.unwrap();
        let publication =
            manager.publish_periodic_batch(selection.receipt(), &members, proposal.sha256());
        if schema_guard {
            let migration = hold_ems_schema_guard(&pool).await;
            assert_eq!(
                publication.await,
                Err(apexes_oms::BatchPublicationError::RolledBack)
            );
            migration.rollback().await.unwrap();
        } else if snapshot.is_some() {
            let result = commit_journal_mutation_during_head_wait(&pool, publication).await;
            assert_eq!(result, Err(apexes_oms::BatchPublicationError::RolledBack));
        } else if publication_cancel == Some(true) {
            cancel_observed_head_wait(&pool, publication).await;
        } else {
            let result = observe_claim_head_cycle(&pool, publication).await;
            assert_eq!(result, Err(apexes_oms::BatchPublicationError::RolledBack));
        }
        assert!(health.is_engaged());
        assert_eq!(
            manager
                .publish_periodic_batch(selection.receipt(), &members, proposal.sha256())
                .await,
            Err(apexes_oms::BatchPublicationError::NotAttempted)
        );
        drop(manager);
        let mut store = fixture.store().await;
        let terminal = apexes_live_trading::periodic_batch::expected_batch_terminal(&proposal);
        assert_eq!(
            apexes_live_trading::periodic_batch::resolve_periodic_batch_commit(
                &mut store,
                &periodic,
                final_selected,
                proposal.sha256(),
                &terminal
            )
            .await
            .unwrap(),
            apexes_oms::BatchCommitState::OriginalUnchanged
        );
        drop(store);
        assert_old_head(&fixture, &selection).await;
        assert_eq!(fixture.claim_count().await, 1);
        pool.close().await;
        std::fs::remove_dir_all(receipt_dir).unwrap();
        fixture.cleanup().await;
        return;
    }
    assert!(
        manager
            .stage_periodic_batch_rollback(selection.receipt(), &members, &"0".repeat(64))
            .await
            .is_err()
    );
    let mut mutated = attachments[0].clone();
    mutated[0] ^= 1;
    use sha2::{Digest, Sha256};
    let mutated_digest = format!("{:x}", Sha256::digest(&mutated));
    members[0].attachment = &mutated;
    members[0].attachment_sha256 = &mutated_digest;
    assert!(
        manager
            .stage_periodic_batch_rollback(selection.receipt(), &members, proposal.sha256())
            .await
            .is_err()
    );
    let forged_selected = PeriodicCandidateReceiptSelection {
        receipt: &forged_receipt,
        sha256: &forged_digest,
    };
    assert!(inspect_periodic_batch(&[early_receipt_selected], forged_selected).is_ok());
    assert!(
        stage_periodic_batch_rollback(&mut manager, &[early_receipt_selected], forged_selected)
            .await
            .is_err()
    );
    // Inspect from another connection without acquiring the inventory lease.
    let pool = sqlx::PgPool::connect(&fixture.url).await.unwrap();
    let original = serde_json::to_string(selection.receipt()).unwrap();
    let assert_original = || async {
        let head: (String, String) =
            sqlx::query_as("SELECT owner,receipt FROM strategy_checkpoint_head WHERE singleton")
                .fetch_one(&pool)
                .await
                .unwrap();
        let claim: (String, String) = sqlx::query_as(
            "SELECT owner,receipt FROM strategy_checkpoint_startup_claim WHERE singleton",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(head, (OWNER.to_owned(), original.clone()));
        assert_eq!(claim, head);
        let envelope: Vec<u8> =
            sqlx::query_scalar("SELECT envelope FROM strategy_checkpoint_head WHERE singleton")
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(
            format!("{:x}", Sha256::digest(&envelope)),
            selection.receipt().envelope_sha256
        );

        let count: i64 = sqlx::query_scalar("SELECT count(*) FROM strategy_checkpoint_boundary")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(count, 0);
        for query in [
            "SELECT count(*) FROM strategy_checkpoint_batch",
            "SELECT count(*) FROM strategy_checkpoint_batch_members",
        ] {
            let count: i64 = sqlx::query_scalar(query).fetch_one(&pool).await.unwrap();
            assert_eq!(count, 0);
        }
    };
    assert_original().await;
    // Invalid digests, real claim/head/journal lock contention, and
    // injected mutation or deferred failure on the actual boundary.
    assert!(
        stage_periodic_batch_rollback(
            &mut manager,
            &periodic,
            PeriodicCandidateReceiptSelection {
                sha256: &"0".repeat(64),
                ..final_selected
            }
        )
        .await
        .is_err()
    );
    for lock in [
        "SELECT singleton FROM strategy_checkpoint_startup_claim WHERE singleton FOR UPDATE",
        "SELECT singleton FROM strategy_checkpoint_head WHERE singleton FOR UPDATE",
        "LOCK TABLE orders IN ACCESS EXCLUSIVE MODE NOWAIT",
        "LOCK TABLE strategy_checkpoint_batch_members IN ACCESS EXCLUSIVE MODE NOWAIT",
    ] {
        let mut tx = pool.begin().await.unwrap();
        sqlx::query(lock).execute(&mut *tx).await.unwrap();
        assert!(
            stage_periodic_batch_rollback(&mut manager, &periodic, final_selected)
                .await
                .is_err()
        );
        tx.rollback().await.unwrap();
        assert_original().await;
        assert!(!health.is_engaged());
    }
    sqlx::query("CREATE FUNCTION alter_staged_batch_member() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN NEW.attachment = decode('00','hex'); RETURN NEW; END; $$")
        .execute(&pool).await.unwrap();
    sqlx::query("CREATE TRIGGER alter_staged_batch_member BEFORE INSERT ON strategy_checkpoint_batch_members FOR EACH ROW EXECUTE FUNCTION alter_staged_batch_member()")
        .execute(&pool).await.unwrap();
    assert!(
        stage_periodic_batch_rollback(&mut manager, &periodic, final_selected)
            .await
            .is_err()
    );
    assert_original().await;
    assert!(!health.is_engaged());
    sqlx::query("DROP TRIGGER alter_staged_batch_member ON strategy_checkpoint_batch_members")
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("CREATE FUNCTION alter_staged_periodic_boundary() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN NEW.capture = decode('00','hex'); RETURN NEW; END; $$")
        .execute(&pool).await.unwrap();
    sqlx::query("CREATE TRIGGER alter_staged_periodic_boundary BEFORE INSERT ON strategy_checkpoint_boundary FOR EACH ROW EXECUTE FUNCTION alter_staged_periodic_boundary()")
        .execute(&pool).await.unwrap();
    assert!(
        stage_periodic_batch_rollback(&mut manager, &periodic, final_selected)
            .await
            .is_err()
    );
    assert_original().await;
    assert!(!health.is_engaged());
    sqlx::query("DROP TRIGGER alter_staged_periodic_boundary ON strategy_checkpoint_boundary")
        .execute(&pool)
        .await
        .unwrap();
    assert_eq!(
        stage_periodic_batch_rollback(&mut manager, &periodic, final_selected)
            .await
            .unwrap(),
        proposal
    );
    assert_original().await;
    pool.close().await;
    // Both valid files were created before attempting terminal publication.
    // A deferred failure must leave their contents intact but never
    // turn them into an acknowledged checkpoint or fallback claim.
    let earlier_bytes = std::fs::read(receipt_dir.join("early")).unwrap();
    let later_bytes = std::fs::read(receipt_dir.join("executed-later")).unwrap();
    let pool = sqlx::PgPool::connect(&fixture.url).await.unwrap();
    sqlx::query("CREATE FUNCTION refuse_durable_periodic_commit() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'injected durable periodic terminal failure'; END; $$")
        .execute(&pool).await.unwrap();
    sqlx::query("CREATE CONSTRAINT TRIGGER durable_periodic_commit_failure AFTER INSERT ON strategy_checkpoint_boundary DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION refuse_durable_periodic_commit()")
        .execute(&pool).await.unwrap();
    pool.close().await;
    // Deferred trigger must be forced inside the rollback-only stage.
    assert!(
        stage_periodic_batch_rollback(&mut manager, &periodic, final_selected)
            .await
            .is_err()
    );
    assert!(!health.is_engaged());
    let error = manager
        .publish_coherent_strategy_checkpoint_with_capture(
            selection.receipt(),
            second,
            scope,
            1,
            &later.envelope,
            Some(&later.observation_bytes),
        )
        .await
        .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("checkpoint database operation failed")
    );
    assert!(health.is_engaged());
    let reopened_earlier =
        PeriodicCandidateReceipt::read(&receipt_dir.join("early"), &earlier_digest).unwrap();
    let reopened_later =
        PeriodicCandidateReceipt::read(&receipt_dir.join("executed-later"), &later_digest).unwrap();
    let a = PeriodicCandidateReceiptSelection {
        receipt: &reopened_earlier,
        sha256: &earlier_digest,
    };
    let b = PeriodicCandidateReceiptSelection {
        receipt: &reopened_later,
        sha256: &later_digest,
    };
    apexes_live_trading::periodic_candidate_receipt::compare_periodic_receipt_extension(a, b)
        .unwrap();
    assert_eq!(
        qualify_periodic_receipt_extension(&mut manager, a, b).await,
        Err(PeriodicCommitmentError::FreshInspection)
    );
    assert_eq!(
        std::fs::read(receipt_dir.join("early")).unwrap(),
        earlier_bytes
    );
    assert_eq!(
        std::fs::read(receipt_dir.join("executed-later")).unwrap(),
        later_bytes
    );
    assert_eq!(
        inspect_periodic_batch(&periodic, final_selected).unwrap(),
        proposal
    );
    assert_eq!(
        qualify_periodic_batch(&mut manager, &periodic, final_selected).await,
        Err(PeriodicBatchError::Evidence(
            PeriodicCommitmentError::FreshInspection
        ))
    );
    drop(manager);
    assert_old_head(&fixture, &selection).await;
    assert_eq!(fixture.claim_count().await, 1);
    std::fs::remove_dir_all(receipt_dir).unwrap();
    fixture.cleanup().await;
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL"]
async fn incomplete_fill_and_terminal_callback_prefixes_never_publish() {
    // Each interruption uses a separate owner and one-time claim. An
    // incomplete prefix may not be promoted merely by inventing an envelope.
    for interruption in 0..=4 {
        let fixture = Fixture::new().await;
        let selection = fixture.seed().await;
        let gateway = Arc::new(MockExecutionGateway::new());
        let registry = registry_with(
            gateway.clone(),
            Arc::new(MockMarketDataProvider {
                events: vec![],
                keep_open: true,
            }),
        );
        let (mut manager, config, health) = fixture.manager(&registry).await;
        manager
            .claim_strategy_startup(selection.receipt(), OWNER_SHA256, &config.ems_postgres_url)
            .await
            .unwrap();
        health.startup_ready();
        let scope = uuid::Uuid::new_v4();
        let id = manager
            .submit_correlated_order(
                callback_probe_intent(false),
                &HashMap::new(),
                &config.initial_balances,
                apexes_oms::IntentLink {
                    run_scope: scope,
                    intent_id: IntentId(1),
                },
            )
            .await
            .unwrap();
        let next = StateCursor {
            ordinal: cursor().ordinal + 1,
            observed_at: cursor().observed_at + chrono::TimeDelta::seconds(1),
        };
        let envelope = capture(&Probe::new(43), identity(), next).unwrap();
        assert!(manager.open_orders().contains_key(&id));
        assert!(
            manager
                .inspect_periodic_candidate_prefix(selection.receipt(), next, scope, 1, &envelope)
                .await
                .is_err()
        );
        assert!(!health.is_engaged());
        let exchange_id = manager.open_orders()[&id].exchange_order_id.clone();
        let (updates, _stream) = futures::channel::mpsc::unbounded();
        publish_mock_fill(
            &gateway,
            &updates,
            id,
            exchange_id.clone(),
            "interrupted-fill",
        );
        manager
            .apply_exchange_update(id, exchange_id, OrderStatus::Filled)
            .await
            .unwrap();
        assert!(manager.open_orders().is_empty());
        assert!(
            manager
                .inspect_periodic_candidate_prefix(selection.receipt(), next, scope, 1, &envelope)
                .await
                .is_err()
        );
        assert!(!health.is_engaged());
        let staged = manager.durable_fill_batch().await.unwrap();
        assert_eq!(staged.len(), 1);
        let ids = [staged[0].id];
        if interruption >= 1 {
            manager.acknowledge_fill_batch(&ids, true).await;
        }
        if interruption >= 2 {
            manager.acknowledge_fill_notifications(&ids, true);
        }
        if interruption >= 3 {
            let batch = manager.ready_terminal_batch().await;
            assert_eq!(batch.len(), 1);
        }
        if interruption == 4 {
            manager.acknowledge_terminal_batch(&[id]);
            let candidate = manager
                .inspect_periodic_candidate_prefix(selection.receipt(), next, scope, 1, &envelope)
                .await
                .unwrap();
            assert_eq!(candidate.order_count, 1);
            assert_eq!(candidate.fill_count, 1);
            assert_eq!(candidate.last_intent, 1);
            assert_eq!(
                candidate,
                manager
                    .inspect_periodic_candidate_prefix(
                        selection.receipt(),
                        next,
                        scope,
                        1,
                        &envelope
                    )
                    .await
                    .unwrap()
            );
            let lease_pool = sqlx::PgPool::connect(&fixture.url).await.unwrap();
            let mut lease = lease_pool.begin().await.unwrap();
            sqlx::query("SELECT singleton FROM strategy_checkpoint_startup_claim WHERE singleton FOR UPDATE")
                .fetch_one(&mut *lease).await.unwrap();
            assert!(
                manager
                    .inspect_periodic_candidate_prefix(
                        selection.receipt(),
                        next,
                        scope,
                        1,
                        &envelope
                    )
                    .await
                    .is_err()
            );
            assert!(!health.is_engaged());
            lease.rollback().await.unwrap();
            lease_pool.close().await;
            assert_eq!(
                candidate,
                manager
                    .inspect_periodic_candidate_prefix(
                        selection.receipt(),
                        next,
                        scope,
                        1,
                        &envelope
                    )
                    .await
                    .unwrap()
            );
            let terminal = manager
                .publish_coherent_strategy_checkpoint(
                    selection.receipt(),
                    next,
                    scope,
                    1,
                    &envelope,
                )
                .await
                .unwrap();
            assert_eq!(terminal.journal_sha256, candidate.journal_sha256);
            assert_eq!(terminal.fill_sequence, candidate.fill_sequence);
            assert_eq!(terminal.terminal_sequence, candidate.terminal_sequence);
            assert!(!health.is_engaged());
            drop(manager);
            let mut store = fixture.store().await;
            store.verify_coherent_boundary(&terminal).await.unwrap();
            assert_eq!(fixture.claim_count().await, 1);
            drop(store);
            fixture.cleanup().await;
            continue;
        }
        assert!(!health.is_engaged());
        assert!(
            manager
                .inspect_periodic_candidate_prefix(selection.receipt(), next, scope, 1, &envelope)
                .await
                .is_err()
        );
        assert!(
            !health.is_engaged(),
            "candidate refusal must not fault the gate"
        );
        assert!(
            matches!(
                manager
                    .publish_coherent_strategy_checkpoint(
                        selection.receipt(),
                        next,
                        scope,
                        1,
                        &envelope
                    )
                    .await,
                Err(apexes_oms::CheckpointStoreError::Boundary)
            ),
            "interruption {interruption}"
        );
        assert!(health.is_engaged());
        drop(manager);
        assert_old_head(&fixture, &selection).await;
        fixture.cleanup().await;
    }
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL"]
async fn zero_fill_terminal_callback_is_included_in_the_coherent_boundary() {
    let fixture = Fixture::new().await;
    let selection = fixture.seed().await;
    let gateway = Arc::new(MockExecutionGateway::new());
    let reg = registry_with(
        gateway.clone(),
        Arc::new(MockMarketDataProvider {
            events: sample_events(),
            keep_open: true,
        }),
    );
    let (manager, config, health) = fixture.manager(&reg).await;
    let pool = sqlx::PgPool::connect(&fixture.url).await.unwrap();
    let (updates, stream) = futures::channel::mpsc::unbounded();
    let driver = tokio::spawn(async move {
        let (id, exchange_id, _) = wait_for_callback_order(&pool, uuid::Uuid::nil(), false).await;
        gateway.set_exchange_state(id, OrderStatus::Cancelled);
        updates
            .unbounded_send(ExchangeUpdate {
                client_order_id: id,
                exchange_order_id: exchange_id,
                status: OrderStatus::Cancelled,
            })
            .unwrap();
    });
    let (stop, receiver) = oneshot::channel();
    let (report, receipt) = tokio::time::timeout(
        Duration::from_secs(10),
        run_live_trading_with_checkpoint_on_stop(
            config,
            &reg,
            execution_startup(selection, stop, false),
            manager,
            stream,
            receiver,
        ),
    )
    .await
    .unwrap()
    .unwrap();
    driver.await.unwrap();
    assert!(report.trades.is_empty());
    assert!(!health.is_engaged());
    assert_eq!(
        (
            receipt.order_count,
            receipt.fill_count,
            receipt.fill_sequence
        ),
        (1, 0, 0)
    );
    assert!(receipt.terminal_sequence > 0);
    let mut store = fixture.store().await;
    assert!(receipt.capture_sha256.is_none());
    store.verify_coherent_boundary(&receipt).await.unwrap();
    let bytes = store
        .load_strategy_checkpoint(Some(&receipt.checkpoint))
        .await
        .unwrap()
        .unwrap();
    let mut restored = Probe::new(0);
    apexes_strategy::checkpoint::restore(
        &mut restored,
        Probe::new(0),
        &bytes,
        &identity(),
        receipt.checkpoint.cursor,
    )
    .unwrap();
    assert_eq!(restored.value, 42 + 1 + 10 + 1000);
    drop(store);
    fixture.cleanup().await;
}

struct FlatTransitionFixture {
    selection: apexes_live_trading::CoherentRecoverySelection,
    instruments: Vec<Instrument>,
    records: Vec<apexes_backtest::observation_receipt::CompletedObservation>,
    opening_risk_receipt: apexes_live_trading::OpeningRiskReceipt,
    opening_risk_digest: String,
    closing_risk_receipt: apexes_live_trading::ClosingRiskReceipt,
    closing_risk_digest: String,
    opening: apexes_live_trading::OpeningWalletEvidence,
    window: apexes_live_trading::RecoveryEvidenceWindow,
    closing: apexes_live_trading::WalletEvidence,
    positions: apexes_live_trading::ClosingPositionEvidence,
    allocation: apexes_live_trading::OpeningTrackedAssetEvidence,
    fees: apexes_live_trading::ThirdAssetFeeEvidence,
    marks: apexes_live_trading::ClosingFeeMarkEvidence,
    conversion: apexes_live_trading::ConversionScopeEvidence,
    observations: apexes_live_trading::ObservationBoundaryEvidence,
}

impl FlatTransitionFixture {
    fn evidence(&self) -> apexes_live_trading::TransitionEvidence<'_> {
        apexes_live_trading::TransitionEvidence {
            instruments: &self.instruments,
            opening: &self.opening,
            window: &self.window,
            closing: &self.closing,
            inspected_at: self.closing.window.finished_at,
            positions: &self.positions,
            allocation: &self.allocation,
            fees: &self.fees,
            marks: &self.marks,
            conversion: &self.conversion,
            observations: &self.observations,
            registered_risk: None,
            market_monitor: None,
            margin_tiers: None,
        }
    }
}

async fn flat_boundary(fixture: &Fixture, previous: RecoverySelection) -> FlatTransitionFixture {
    let at = previous.receipt().cursor.observed_at + chrono::TimeDelta::seconds(10);
    flat_boundary_at(fixture, previous, at).await
}

async fn flat_boundary_at(
    fixture: &Fixture,
    previous: RecoverySelection,
    at: chrono::DateTime<Utc>,
) -> FlatTransitionFixture {
    flat_boundary_with_checker(fixture, previous, at, None).await
}

async fn flat_boundary_with_checker(
    fixture: &Fixture,
    previous: RecoverySelection,
    at: chrono::DateTime<Utc>,
    checker: Option<Arc<apexes_risk::CompositeRiskChecker>>,
) -> FlatTransitionFixture {
    Box::pin(flat_boundary_with_quote(
        fixture,
        previous,
        at,
        checker,
        dec!(100000),
        dec!(0),
        None,
    ))
    .await
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum MarkHistory {
    Opening,
    MultiAsset,
    MultiExpired,
    MultiReplacement,
    MultiReordered,
    Expired,
    Replacement,
    Reordered,
}

fn multi_asset_instruments() -> Vec<Instrument> {
    let mut instruments = base_config().instruments;
    let mut bnb = instruments[0].clone();
    bnb.symbol = "BNBUSDT".into();
    bnb.base_currency = Some("BNB".into());
    instruments.push(bnb);
    instruments
}

async fn flat_boundary_with_quote(
    fixture: &Fixture,
    previous: RecoverySelection,
    at: chrono::DateTime<Utc>,
    checker: Option<Arc<apexes_risk::CompositeRiskChecker>>,
    quote: rust_decimal::Decimal,
    base: rust_decimal::Decimal,
    mark_history: Option<MarkHistory>,
) -> FlatTransitionFixture {
    use apexes_backtest::observation_receipt::{
        CompletedObservation, ObservationClock, ObservationReceipt,
    };
    use apexes_live_trading as live;
    let start = previous.receipt().cursor.observed_at;
    let multi = matches!(
        mark_history,
        Some(
            MarkHistory::MultiAsset
                | MarkHistory::MultiExpired
                | MarkHistory::MultiReplacement
                | MarkHistory::MultiReordered
        )
    );
    let instruments = if multi {
        multi_asset_instruments()
    } else {
        base_config().instruments
    };
    let mut tracked = vec![("BTC".to_string(), base), ("USDT".to_string(), quote)];
    if multi {
        tracked.insert(0, ("BNB".into(), dec!(1)));
    }
    let mut event = sample_events().pop().unwrap();
    if let MarketEvent::Trade(trade) = &mut event {
        trade.timestamp = at;
    } else {
        panic!("trade fixture expected");
    }
    let mark = |timestamp, mark_price| {
        MarketEvent::MarkPrice(apexes_core::MarkPriceUpdate {
            symbol: "BTCUSDT".into(),
            venue: Venue::Binance,
            mark_price,
            timestamp,
            funding: None,
        })
    };
    let mut expected_marks = vec![];
    let events = if let Some(history) = mark_history {
        let mut events = vec![mark(at, dec!(110))];
        expected_marks.push(dec!(110));
        let (trade_at, price) = match history {
            MarkHistory::Opening | MarkHistory::MultiAsset => {
                (at + chrono::TimeDelta::microseconds(1), dec!(110))
            }
            MarkHistory::MultiExpired => (at + chrono::TimeDelta::seconds(12), dec!(110)),
            MarkHistory::MultiReplacement => {
                let replacement_at = at + chrono::TimeDelta::seconds(12);
                let mut replacement = mark(replacement_at, dec!(310));
                let MarketEvent::MarkPrice(update) = &mut replacement else {
                    unreachable!()
                };
                update.symbol = "BNBUSDT".into();
                events.push(replacement);
                expected_marks.push(dec!(110));
                (
                    replacement_at + chrono::TimeDelta::microseconds(1),
                    dec!(110),
                )
            }
            MarkHistory::MultiReordered => {
                events.push(mark(at - chrono::TimeDelta::seconds(1), dec!(120)));
                expected_marks.push(dec!(120));
                (at + chrono::TimeDelta::seconds(1), dec!(120))
            }
            MarkHistory::Expired => (at + chrono::TimeDelta::seconds(301), dec!(110)),
            MarkHistory::Replacement => {
                events.push(mark(at + chrono::TimeDelta::seconds(301), dec!(120)));
                expected_marks.push(dec!(120));
                (at + chrono::TimeDelta::seconds(302), dec!(120))
            }
            MarkHistory::Reordered => {
                events.push(mark(at - chrono::TimeDelta::seconds(1), dec!(120)));
                expected_marks.push(dec!(120));
                (at + chrono::TimeDelta::seconds(1), dec!(120))
            }
        };
        let MarketEvent::Trade(mut trade) = event else {
            panic!("trade fixture")
        };
        trade.timestamp = trade_at;
        trade.price = price;
        if multi {
            // Readiness requires executable-market observations for both
            // instruments; a MarkPrice alone does not establish readiness.
            events.push(MarketEvent::Trade(trade.clone()));
            expected_marks.push(price);
            trade.symbol = "BNBUSDT".into();
            trade.price = dec!(300);
            trade.timestamp += chrono::TimeDelta::microseconds(1);
        }
        events.push(MarketEvent::Trade(trade));
        expected_marks.push(price);
        events
    } else {
        vec![event]
    };
    let event_count = events.len();
    let delayed = matches!(
        mark_history,
        Some(
            MarkHistory::Expired
                | MarkHistory::Replacement
                | MarkHistory::MultiExpired
                | MarkHistory::MultiReplacement
                | MarkHistory::MultiReordered
        )
    );
    let (market_tx, market_rx) = futures::channel::mpsc::unbounded();
    let provider: Arc<dyn MarketDataProvider> = if delayed {
        market_tx.unbounded_send(events[0].clone()).unwrap();
        Arc::new(ProgressionFeed(std::sync::Mutex::new(Some(market_rx))))
    } else {
        Arc::new(MockMarketDataProvider {
            events: events.clone(),
            keep_open: true,
        })
    };
    let registry = registry_with(Arc::new(MockExecutionGateway::new()), provider);
    let consumer_clock = matches!(
        mark_history,
        Some(
            MarkHistory::Expired
                | MarkHistory::Replacement
                | MarkHistory::Reordered
                | MarkHistory::MultiExpired
                | MarkHistory::MultiReplacement
                | MarkHistory::MultiReordered
        )
    );
    if consumer_clock {
        registry
            .register::<apexes_backtest::clock::LiveObservationPolicy, ()>(
                (),
                apexes_backtest::clock::LiveObservationPolicy::ConsumerUtc,
            )
            .unwrap();
    }
    if let Some(checker) = checker {
        registry
            .register::<Arc<apexes_risk::CompositeRiskChecker>, ()>((), checker)
            .unwrap();
    }
    let (manager, mut config, _) = fixture
        .manager_with_instruments(&registry, instruments)
        .await;
    config.initial_balances = tracked.iter().cloned().collect();
    if multi {
        config.initial_prices.insert("BNBUSDT".into(), dec!(300));
    }
    if mark_history.is_some() {
        // Report valuation uses a different map. It does not seed risk marks.
        config.initial_prices.insert("BTCUSDT".into(), dec!(110));
    }
    let instruments = config.instruments.clone();
    let candidate = Probe::new(0);
    let observed = candidate.observed.clone();
    let callback_times = candidate.observed_at.clone();
    let (stop, receiver) = oneshot::channel();
    // Wait for the restored strategy to process the actual market event.
    // The unified loop completes its current iteration before honoring
    // stop; sleeping for a fixed time can stop during slow CI startup.
    let later_events = events[1..].to_vec();
    let driver = tokio::spawn(async move {
        if delayed {
            while observed.lock().unwrap().is_empty() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            for event in later_events {
                let source_at = match &event {
                    MarketEvent::MarkPrice(m) => m.timestamp,
                    MarketEvent::Trade(t) => t.timestamp,
                    _ => unreachable!(),
                };
                // Keep the initial source fresh, then let it expire without
                // inserting an intermediate valuation sample.
                let delay = (source_at - Utc::now()).to_std().unwrap_or_default();
                tokio::time::sleep(delay + Duration::from_millis(10)).await;
                market_tx.unbounded_send(event).unwrap();
            }
        }
        loop {
            if observed.lock().unwrap().len() == event_count {
                let _ = stop.send(());
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    });
    let dir = std::env::temp_dir().join(format!("apexes-risk-opening-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir(&dir).unwrap();
    let path = dir.join("opening.json");
    let (digest_sender, digest_receiver) = oneshot::channel();
    let closing_path = dir.join("closing.json");
    let (closing_sender, closing_receiver) = oneshot::channel();
    let boundary_result = tokio::time::timeout(
        Duration::from_secs(20),
        live::run_live_trading_with_risk_boundary_handoffs_on_stop(
            config,
            &registry,
            restore_startup(previous.clone(), candidate),
            manager,
            futures::stream::empty(),
            receiver,
            live::RiskBoundaryHandoffs {
                opening: live::OpeningRiskHandoff {
                    path: path.clone(),
                    digest: digest_sender,
                },
                closing: live::ClosingRiskHandoff {
                    path: closing_path.clone(),
                    digest: closing_sender,
                },
            },
        ),
    )
    .await;
    driver.abort();
    let (_, boundary, capture) = boundary_result.unwrap().unwrap();
    if mark_history.is_some() {
        use apexes_backtest::observation_receipt::EquityBalanceInput;
        let samples = capture.equity_observations.as_ref().unwrap();
        assert_eq!(samples.len(), expected_marks.len());
        for (index, (sample, price)) in samples.iter().zip(expected_marks).enumerate() {
            let bnb_mark = (mark_history == Some(MarkHistory::MultiReplacement) && index > 0)
                .then_some(dec!(310));
            let equity = quote
                + base * price
                + if multi {
                    bnb_mark.unwrap_or(dec!(1))
                } else {
                    dec!(0)
                };
            assert_eq!(sample.applied_fills, 0);
            assert_eq!(sample.valuation, Some(equity));
            assert_eq!(sample.dispatched, equity);
            let mut expected_inputs = vec![
                EquityBalanceInput {
                    asset: "BTC".into(),
                    balance: base,
                    mark: Some(price),
                },
                EquityBalanceInput {
                    asset: "USDT".into(),
                    balance: quote,
                    mark: None,
                },
            ];
            if multi {
                // Actual cold ledger uses unit fallback for the unmarked
                // BNB balance, not the separate seeded reporting price.
                expected_inputs.insert(
                    0,
                    EquityBalanceInput {
                        asset: "BNB".into(),
                        balance: dec!(1),
                        mark: bnb_mark,
                    },
                );
            }
            assert_eq!(sample.inputs, expected_inputs);
        }
        let ledger = capture.ledger.as_ref().unwrap();
        assert!(ledger.positions.is_empty());
        assert_eq!(ledger.balances, tracked);
    }
    let opening_risk_digest = digest_receiver.await.unwrap();
    let opening_risk_receipt = live::OpeningRiskReceipt::read(&path, &opening_risk_digest).unwrap();
    assert!(live::OpeningRiskReceipt::read(&path, &"0".repeat(64)).is_err());
    let selection =
        live::CoherentRecoverySelection::new(previous.clone(), boundary.clone()).unwrap();
    let mut store = fixture.store().await;
    let inspected = selection
        .inspect_opening_risk_receipt(
            &mut store,
            &fixture.url,
            &opening_risk_receipt,
            &opening_risk_digest,
        )
        .await
        .unwrap();
    assert_eq!(Some(inspected), capture.opening_risk);
    let closing_risk_digest = closing_receiver.await.unwrap();
    let closing_risk_receipt =
        live::ClosingRiskReceipt::read(&closing_path, &closing_risk_digest).unwrap();
    assert!(live::ClosingRiskReceipt::read(&closing_path, &"0".repeat(64)).is_err());
    let closing = selection
        .inspect_closing_risk_receipt(
            &mut store,
            &fixture.url,
            &closing_risk_receipt,
            &closing_risk_digest,
        )
        .await
        .unwrap();
    assert_eq!(Some(closing.captured_at), capture.closing_risk_captured_at);
    assert_eq!(closing.registered_risk, capture.registered_risk);
    assert_eq!(closing.market_monitor, capture.market_monitor);
    let mut tampered: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&closing_path).unwrap()).unwrap();
    tampered["body"]["owner_fingerprint"] = serde_json::json!("0".repeat(64));
    let tampered_path = dir.join("tampered.json");
    std::fs::write(&tampered_path, serde_json::to_vec(&tampered).unwrap()).unwrap();
    assert!(live::ClosingRiskReceipt::read(&tampered_path, &closing_risk_digest).is_err());
    drop(store);
    std::fs::remove_dir_all(dir).unwrap();
    let times = callback_times.lock().unwrap().clone();
    assert_eq!(times.len(), events.len());
    if consumer_clock {
        // Check that the intended negative case is not accidentally an
        // already expired opening sample, including on a slower runner.
        let age = times[0] - at;
        assert!((chrono::TimeDelta::zero()..=chrono::TimeDelta::minutes(5)).contains(&age));
        assert!(times.windows(2).all(|pair| pair[0] <= pair[1]));
        match mark_history.unwrap() {
            MarkHistory::Expired => {
                assert!(times[1] - at > chrono::TimeDelta::minutes(5));
            }
            MarkHistory::Replacement => {
                assert!(times[1] - at > chrono::TimeDelta::minutes(5));
                let MarketEvent::MarkPrice(replacement) = &events[1] else {
                    unreachable!()
                };
                assert!(replacement.timestamp > at);
                for time in &times[1..] {
                    assert!(
                        (chrono::TimeDelta::zero()..=chrono::TimeDelta::minutes(5))
                            .contains(&(*time - replacement.timestamp))
                    );
                }
            }
            MarkHistory::Reordered => {
                let MarketEvent::MarkPrice(reordered) = &events[1] else {
                    unreachable!()
                };
                assert!(reordered.timestamp < at);
                assert!(
                    (chrono::TimeDelta::zero()..=chrono::TimeDelta::minutes(5))
                        .contains(&(times[1] - reordered.timestamp))
                );
            }
            MarkHistory::MultiExpired | MarkHistory::MultiReplacement => {
                let bnb_source = start - chrono::TimeDelta::seconds(280);
                assert!(times[0] - bnb_source <= chrono::TimeDelta::minutes(5));
                assert!(times[1] - bnb_source > chrono::TimeDelta::minutes(5));
                if mark_history == Some(MarkHistory::MultiReplacement) {
                    let MarketEvent::MarkPrice(replacement) = &events[1] else {
                        unreachable!()
                    };
                    assert_eq!(replacement.symbol, "BNBUSDT");
                    assert!(times[1] >= replacement.timestamp);
                    assert!(
                        times
                            .last()
                            .unwrap()
                            .signed_duration_since(replacement.timestamp)
                            <= chrono::TimeDelta::minutes(5)
                    );
                }
            }
            MarkHistory::MultiReordered => {
                let MarketEvent::MarkPrice(reordered) = &events[1] else {
                    unreachable!()
                };
                assert!(reordered.timestamp < at);
                assert!(times[1] - reordered.timestamp <= chrono::TimeDelta::minutes(5));
            }
            MarkHistory::Opening | MarkHistory::MultiAsset => unreachable!(),
        }
    }
    let records = events
        .into_iter()
        .enumerate()
        .map(|(i, event)| {
            let observed_at = times[i];
            CompletedObservation {
                cursor: StateCursor {
                    ordinal: previous.receipt().cursor.ordinal + i as u64 + 1,
                    observed_at,
                },
                event,
            }
        })
        .collect::<Vec<_>>();
    let expected_cursor = records.last().unwrap().cursor;
    assert_eq!(boundary.checkpoint.cursor, expected_cursor);
    assert_eq!((boundary.order_count, boundary.fill_count), (0, 0));
    let point = |at| live::EvidenceWindow {
        started_at: at,
        finished_at: at,
    };
    let wallet = |at| live::WalletEvidence {
        window: point(at),
        owner_fingerprint: OWNER_SHA256.into(),
        venue: Venue::Binance,
        asset_class: AssetClass::Spot,
        account_wide_complete: true,
        balances: tracked
            .iter()
            .map(|(asset, amount)| {
                (
                    asset.clone(),
                    live::spot_recovery::SpotWalletBalance {
                        free: *amount,
                        locked: dec!(0),
                    },
                )
            })
            .collect(),
    };
    let opening_at = start + chrono::TimeDelta::seconds(3);
    let end = expected_cursor.observed_at;
    let closing_at = end + chrono::TimeDelta::seconds(2);
    let opening = live::OpeningWalletEvidence {
        predecessor: previous.receipt().clone(),
        wallet: wallet(opening_at),
    };
    let window = live::RecoveryEvidenceWindow {
        terminal_window: point(end),
        terminal_owner_fingerprint: OWNER_SHA256.into(),
        terminal_evidence_complete: true,
        terminal_orders: vec![],
        open_orders: live::OpenOrderCoverage {
            window: point(end + chrono::TimeDelta::seconds(1)),
            venue: Venue::Binance,
            asset_class: AssetClass::Spot,
            owner_fingerprint: OWNER_SHA256.into(),
            account_wide_complete: true,
            open_order_count: 0,
            foreign_order_count: 0,
        },
    };
    let scope = instruments
        .iter()
        .map(|i| (i.venue, i.symbol.clone()))
        .collect::<Vec<_>>();
    let mut symbols = scope.iter().map(|(_, s)| s.clone()).collect::<Vec<_>>();
    symbols.sort();
    let conversion_scope = symbols
        .iter()
        .map(|symbol| {
            let i = instruments.iter().find(|i| &i.symbol == symbol).unwrap();
            live::EvidenceInstrumentScope {
                venue: i.venue,
                symbol: symbol.clone(),
                base: i.base_currency.clone().unwrap(),
                quote: i.quote_currency.clone().unwrap(),
                role: live::EvidenceInstrumentRole::StrategyInventory,
            }
        })
        .collect();
    let history = ObservationReceipt::build(
        previous.receipt().cursor,
        expected_cursor,
        if consumer_clock {
            ObservationClock::ConsumerUtc
        } else {
            ObservationClock::SourceAvailability
        },
        &scope,
        &records,
    )
    .unwrap();
    FlatTransitionFixture {
        selection: live::CoherentRecoverySelection::new(previous.clone(), boundary.clone())
            .unwrap(),
        instruments,
        records,
        opening_risk_receipt,
        opening_risk_digest,
        closing_risk_receipt,
        closing_risk_digest,
        opening,
        window,
        closing: wallet(closing_at),
        positions: live::ClosingPositionEvidence {
            version: 1,
            owner_fingerprint: OWNER_SHA256.into(),
            boundary: boundary.clone(),
            captured_at: closing_at,
            symbols,
            positions: vec![],
        },
        allocation: live::OpeningTrackedAssetEvidence {
            version: 1,
            predecessor: previous.receipt().clone(),
            owner_fingerprint: OWNER_SHA256.into(),
            captured_at: opening_at,
            balances: tracked,
        },
        fees: live::ThirdAssetFeeEvidence {
            version: 1,
            boundary: boundary.clone(),
            owner_fingerprint: OWNER_SHA256.into(),
            rates: vec![],
        },
        marks: live::ClosingFeeMarkEvidence {
            version: 1,
            boundary: boundary.clone(),
            owner_fingerprint: OWNER_SHA256.into(),
            rates: vec![],
            symbols: vec![],
        },
        conversion: live::ConversionScopeEvidence {
            version: 1,
            boundary: boundary.clone(),
            owner_fingerprint: OWNER_SHA256.into(),
            instruments: conversion_scope,
        },
        observations: live::ObservationBoundaryEvidence::new(
            OWNER_SHA256.into(),
            previous.receipt().clone(),
            boundary,
            history,
        )
        .unwrap(),
    }
}

#[test]
#[ignore = "requires isolated PostgreSQL"]
fn nonzero_direct_execution_qualifies_complete_risk_progression() {
    exercise_execution_progression(false, None);
}

#[test]
#[ignore = "requires isolated PostgreSQL"]
fn roundtrip_qualifies_post_fill_equity_and_flat_boundary() {
    exercise_execution_progression(true, None);
}

struct ProgressionFeed(
    std::sync::Mutex<Option<futures::channel::mpsc::UnboundedReceiver<MarketEvent>>>,
);

#[async_trait::async_trait]
impl MarketDataProvider for ProgressionFeed {
    async fn subscribe(
        &self,
        _: &[Instrument],
    ) -> Result<BoxStream<'static, MarketEvent>, ApexesError> {
        Ok(Box::pin(
            self.0
                .lock()
                .unwrap()
                .take()
                .expect("single upstream subscription"),
        ))
    }
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL"]
async fn managed_mark_histories_qualify_replacement_and_refuse_expiry_or_reordering() {
    use apexes_live_trading as live;
    use apexes_oms::SpotEvidenceBalance;

    for history in [
        MarkHistory::Expired,
        MarkHistory::Replacement,
        MarkHistory::Reordered,
    ] {
        let fixture = Fixture::new().await;
        let previous = fixture.seed().await;
        let mut store = fixture.store().await;
        let base = dec!(0.498498);
        let quote = dec!(99955);
        let tracked = vec![("BTC".to_string(), base), ("USDT".to_string(), quote)];
        let source = CollectionSource {
            terminal: None,
            owner: OWNER_SHA256.into(),
            open: 0,
            wallet: Some(
                tracked
                    .iter()
                    .map(|(asset, amount)| {
                        (
                            asset.clone(),
                            SpotEvidenceBalance {
                                free: *amount,
                                locked: dec!(0),
                            },
                        )
                    })
                    .collect(),
            ),
            trades: Vec::new(),
            calls: Default::default(),
        };
        let strategy = serde_json::json!({"RustNative":{"name":"fixture"}});
        let instruments = base_config().instruments;
        let opening = previous
            .collect_opening_spot_receipt(
                &mut store,
                &fixture.url,
                &source,
                &strategy,
                &instruments,
                &tracked,
            )
            .await
            .unwrap();
        assert_eq!(fixture.claim_count().await, 0);
        drop(store);
        let checker = registered_progression_checker(true, 2);
        let pristine = checker.inspect_registered_state().unwrap();
        let at = Utc::now()
            - chrono::TimeDelta::seconds(if history == MarkHistory::Reordered {
                10
            } else {
                290
            });
        let mut run = Box::pin(flat_boundary_with_quote(
            &fixture,
            previous,
            at,
            Some(Arc::new(checker)),
            quote,
            base,
            Some(history),
        ))
        .await;
        let mut store = fixture.store().await;
        let closing = run
            .selection
            .collect_spot_evidence_receipt(
                &mut store,
                &fixture.url,
                &source,
                &strategy,
                &run.instruments,
            )
            .await
            .unwrap();
        let retained = run
            .selection
            .inspect_spot_collection_receipt(
                &mut store,
                &fixture.url,
                &run.instruments,
                &closing,
                closing.sha256(),
            )
            .await
            .unwrap();
        run.positions.captured_at = retained.wallet.window.finished_at;
        let inputs = live::ReceiptTransitionEvidence {
            instruments: &run.instruments,
            collections: live::OpeningClosingEvidenceSelection {
                opening: &opening,
                opening_sha256: opening.sha256(),
                tracked_balances: &tracked,
                closing: &closing,
                closing_sha256: closing.sha256(),
            },
            positions: &run.positions,
            fees: &run.fees,
            marks: &run.marks,
            conversion: &run.conversion,
            observations: &run.observations,
            registered_risk: Some(&pristine),
            market_monitor: None,
            margin_tiers: None,
        };
        let handoffs = || live::RiskProgressionHandoffSelection {
            opening: live::OpeningRiskReceiptSelection {
                receipt: &run.opening_risk_receipt,
                sha256: &run.opening_risk_digest,
            },
            closing: live::ClosingRiskReceiptSelection {
                receipt: &run.closing_risk_receipt,
                sha256: &run.closing_risk_digest,
            },
        };
        let transition = Box::pin(run.selection.inspect_receipt_bound_transition(
            &mut store,
            &fixture.url,
            (Probe::new(0), Probe::new(0)),
            &inputs,
        ))
        .await
        .unwrap();
        let result = Box::pin(run.selection.inspect_receipt_bound_risk_progression(
            &mut store,
            &fixture.url,
            (Probe::new(0), Probe::new(0)),
            &inputs,
            handoffs(),
        ))
        .await;
        if history == MarkHistory::Replacement {
            let witness = result.unwrap();
            let dir =
                std::env::temp_dir().join(format!("apexes-mark-witness-{}", uuid::Uuid::new_v4()));
            std::fs::create_dir(&dir).unwrap();
            let path = dir.join("progression.json");
            witness.write_new(&path).unwrap();
            assert!(witness.write_new(&path).is_err());
            assert!(live::RiskProgressionWitness::read(&path, &"0".repeat(64)).is_err());
            let reopened = live::RiskProgressionWitness::read(&path, witness.sha256()).unwrap();
            reopened
                .compare(
                    &Box::pin(run.selection.inspect_receipt_bound_risk_progression(
                        &mut store,
                        &fixture.url,
                        (Probe::new(0), Probe::new(0)),
                        &inputs,
                        handoffs(),
                    ))
                    .await
                    .unwrap(),
                )
                .unwrap();
            std::fs::remove_dir_all(dir).unwrap();
        } else {
            assert!(
                matches!(
                    result,
                    Err(live::CoherentInspectionError::Ledger(
                        live::LedgerContinuityError::EquityMismatch
                    ))
                ),
                "{history:?}: {result:?}"
            );
        }
        transition
            .compare(
                &Box::pin(run.selection.inspect_receipt_bound_transition(
                    &mut store,
                    &fixture.url,
                    (Probe::new(0), Probe::new(0)),
                    &inputs,
                ))
                .await
                .unwrap(),
            )
            .unwrap();
        assert_eq!(fixture.claim_count().await, 1);
        store
            .verify_coherent_boundary(run.selection.receipt())
            .await
            .unwrap();
        drop(store);
        fixture.cleanup().await;
    }
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL"]
async fn managed_multi_asset_opening_preview_qualifies_but_cold_progression_refuses() {
    use apexes_backtest::observation_receipt::{
        CompletedObservation, EquityBalanceInput, ObservationClock, ObservationReceipt,
    };
    use apexes_live_trading as live;
    use apexes_oms::SpotEvidenceBalance;
    let fixture = Fixture::new().await;
    let mut store = fixture.store().await;
    let mut state_identity = identity();
    state_identity.scope = "live:strategy-restore-owner:BNBUSDT,BTCUSDT".into();
    let checkpoint_cursor = StateCursor {
        ordinal: 10,
        observed_at: Utc::now() - chrono::TimeDelta::seconds(10),
    };
    let envelope = capture(&Probe::new(42), state_identity.clone(), checkpoint_cursor).unwrap();
    let receipt = store
        .publish_strategy_checkpoint(None, &state_identity, checkpoint_cursor, &envelope)
        .await
        .unwrap();
    let previous = RecoverySelection::new(OWNER_SHA256.into(), receipt, HashMap::new()).unwrap();
    let instruments = multi_asset_instruments();
    let tracked = vec![
        ("BNB".to_string(), dec!(1)),
        ("BTC".to_string(), dec!(4)),
        ("USDT".to_string(), dec!(1000)),
    ];
    let source = CollectionSource {
        terminal: None,
        owner: OWNER_SHA256.into(),
        open: 0,
        wallet: Some(
            tracked
                .iter()
                .map(|(asset, amount)| {
                    (
                        asset.clone(),
                        SpotEvidenceBalance {
                            free: *amount,
                            locked: dec!(0),
                        },
                    )
                })
                .collect(),
        ),
        trades: Vec::new(),
        calls: Default::default(),
    };
    let strategy = serde_json::json!({"RustNative":{"name":"fixture"}});
    let opening = previous
        .collect_opening_spot_receipt(
            &mut store,
            &fixture.url,
            &source,
            &strategy,
            &instruments,
            &tracked,
        )
        .await
        .unwrap();
    assert_eq!(fixture.claim_count().await, 0);
    let scope = instruments
        .iter()
        .map(|i| (i.venue, i.symbol.clone()))
        .collect::<Vec<_>>();
    let record = |ordinal, seconds, symbol: &str, price| {
        let timestamp = checkpoint_cursor.observed_at + chrono::TimeDelta::seconds(seconds);
        CompletedObservation {
            cursor: StateCursor {
                ordinal,
                observed_at: timestamp,
            },
            event: MarketEvent::MarkPrice(apexes_core::MarkPriceUpdate {
                venue: Venue::Binance,
                symbol: symbol.into(),
                mark_price: price,
                timestamp,
                funding: None,
            }),
        }
    };
    let make_history = |records: &[CompletedObservation]| {
        let history = ObservationReceipt::build(
            StateCursor {
                ordinal: checkpoint_cursor.ordinal - records.len() as u64,
                observed_at: checkpoint_cursor.observed_at - chrono::TimeDelta::seconds(400),
            },
            checkpoint_cursor,
            ObservationClock::SourceAvailability,
            &scope,
            records,
        )
        .unwrap();
        live::OpeningObservationEvidence::new(
            OWNER_SHA256.into(),
            previous.receipt().clone(),
            history,
        )
        .unwrap()
    };
    let records = vec![
        record(9, -10, "BTCUSDT", dec!(100)),
        record(10, 0, "BNBUSDT", dec!(300)),
    ];
    let evidence = make_history(&records);
    let missing_records = vec![record(10, 0, "BTCUSDT", dec!(100))];
    let missing = make_history(&missing_records);
    let stale_records = vec![
        record(9, -301, "BNBUSDT", dec!(300)),
        record(10, 0, "BTCUSDT", dec!(100)),
    ];
    let stale = make_history(&stale_records);
    let expires_records = vec![
        record(9, -299, "BNBUSDT", dec!(300)),
        record(10, 0, "BTCUSDT", dec!(100)),
    ];
    let expires = make_history(&expires_records);
    let dir = std::env::temp_dir().join(format!("apexes-multi-opening-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir(&dir).unwrap();
    let path = dir.join("opening-observations.json");
    evidence.write_new(&path).unwrap();
    assert!(evidence.write_new(&path).is_err());
    let reopened = live::OpeningObservationEvidence::read(&path).unwrap();
    assert_eq!(reopened, evidence);
    let mark_evidence = live::OpeningMarkEvidenceSelection {
        opening: &opening,
        opening_sha256: opening.sha256(),
        tracked_balances: &tracked,
        instruments: &instruments,
        history: &reopened,
        records: &records,
    };
    let mark_receipt = previous
        .inspect_opening_mark_receipt(mark_evidence)
        .unwrap();
    assert_eq!(mark_receipt.equity(), dec!(1700));
    assert_eq!(mark_receipt.collected_at(), opening.collected_at());
    assert_eq!(
        mark_receipt.inputs(),
        &[
            EquityBalanceInput {
                asset: "BNB".into(),
                balance: dec!(1),
                mark: Some(dec!(300))
            },
            EquityBalanceInput {
                asset: "BTC".into(),
                balance: dec!(4),
                mark: Some(dec!(100))
            },
            EquityBalanceInput {
                asset: "USDT".into(),
                balance: dec!(1000),
                mark: None
            },
        ]
    );
    assert_eq!(
        mark_receipt.marks(),
        &[
            live::OpeningMarkSource {
                asset: "BNB".into(),
                venue: Venue::Binance,
                symbol: "BNBUSDT".into(),
                price: dec!(300),
                source_at: checkpoint_cursor.observed_at
            },
            live::OpeningMarkSource {
                asset: "BTC".into(),
                venue: Venue::Binance,
                symbol: "BTCUSDT".into(),
                price: dec!(100),
                source_at: checkpoint_cursor.observed_at - chrono::TimeDelta::seconds(10)
            },
        ]
    );
    let mark_path = dir.join("opening-marks.json");
    mark_receipt.write_new(&mark_path).unwrap();
    assert!(mark_receipt.write_new(&mark_path).is_err());
    assert!(live::OpeningMarkReceipt::read(&mark_path, &"0".repeat(64)).is_err());
    let sealed = live::OpeningMarkReceipt::read(&mark_path, mark_receipt.sha256()).unwrap();
    sealed
        .requalify(&previous, mark_evidence, mark_receipt.sha256())
        .unwrap();
    assert!(
        sealed
            .requalify(&previous, mark_evidence, &"0".repeat(64))
            .is_err()
    );
    for (history, rows) in [
        (&missing, missing_records.as_slice()),
        (&stale, stale_records.as_slice()),
        (&expires, expires_records.as_slice()),
    ] {
        let result = previous.inspect_opening_mark_receipt(live::OpeningMarkEvidenceSelection {
            history,
            records: rows,
            ..mark_evidence
        });
        assert!(
            matches!(
                result,
                Err(live::CoherentInspectionError::Ledger(
                    live::LedgerContinuityError::EquityMismatch
                ))
            ),
            "{result:?}"
        );
    }
    let altered_marks = vec![
        record(9, -10, "BTCUSDT", dec!(100)),
        record(10, 0, "BNBUSDT", dec!(301)),
    ];
    assert!(
        previous
            .inspect_opening_mark_receipt(live::OpeningMarkEvidenceSelection {
                records: &altered_marks,
                ..mark_evidence
            })
            .is_err()
    );
    let alternate_history = make_history(&altered_marks);
    let alternate = live::OpeningMarkEvidenceSelection {
        history: &alternate_history,
        records: &altered_marks,
        ..mark_evidence
    };
    assert_eq!(
        previous
            .inspect_opening_mark_receipt(alternate)
            .unwrap()
            .equity(),
        dec!(1701)
    );
    assert!(
        sealed
            .requalify(&previous, alternate, mark_receipt.sha256())
            .is_err()
    );
    let mut changed_allocation = tracked.clone();
    changed_allocation[0].1 = dec!(2);
    assert!(
        previous
            .inspect_opening_mark_receipt(live::OpeningMarkEvidenceSelection {
                tracked_balances: &changed_allocation,
                ..mark_evidence
            })
            .is_err()
    );
    assert!(
        previous
            .inspect_opening_mark_receipt(live::OpeningMarkEvidenceSelection {
                opening_sha256: &"0".repeat(64),
                ..mark_evidence
            })
            .is_err()
    );
    assert!(
        previous
            .inspect_opening_mark_receipt(live::OpeningMarkEvidenceSelection {
                instruments: &instruments[..1],
                ..mark_evidence
            })
            .is_err()
    );
    // A changed receipt body cannot pass the independent digest selection.
    let mut tampered: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&mark_path).unwrap()).unwrap();
    tampered["body"]["marks"][0]["price"] = serde_json::json!("301");
    let tampered_path = dir.join("tampered-marks.json");
    std::fs::write(&tampered_path, serde_json::to_vec(&tampered).unwrap()).unwrap();
    assert!(live::OpeningMarkReceipt::read(&tampered_path, mark_receipt.sha256()).is_err());
    assert_eq!(fixture.claim_count().await, 0);
    let prior_selection = previous.clone();
    drop(store);
    let checker = registered_progression_checker(true, 2);
    let pristine = checker.inspect_registered_state().unwrap();
    let at = Utc::now();
    let mut run = Box::pin(flat_boundary_with_quote(
        &fixture,
        previous,
        at,
        Some(Arc::new(checker)),
        dec!(1000),
        dec!(4),
        Some(MarkHistory::MultiAsset),
    ))
    .await;
    let mut store = fixture.store().await;
    let closing = run
        .selection
        .collect_spot_evidence_receipt(&mut store, &fixture.url, &source, &strategy, &instruments)
        .await
        .unwrap();
    let retained = run
        .selection
        .inspect_spot_collection_receipt(
            &mut store,
            &fixture.url,
            &instruments,
            &closing,
            closing.sha256(),
        )
        .await
        .unwrap();
    run.positions.captured_at = retained.wallet.window.finished_at;
    let inputs = live::ReceiptTransitionEvidence {
        instruments: &run.instruments,
        collections: live::OpeningClosingEvidenceSelection {
            opening: &opening,
            opening_sha256: opening.sha256(),
            tracked_balances: &tracked,
            closing: &closing,
            closing_sha256: closing.sha256(),
        },
        positions: &run.positions,
        fees: &run.fees,
        marks: &run.marks,
        conversion: &run.conversion,
        observations: &run.observations,
        registered_risk: Some(&pristine),
        market_monitor: None,
        margin_tiers: None,
    };
    let handoffs = || live::RiskProgressionHandoffSelection {
        opening: live::OpeningRiskReceiptSelection {
            receipt: &run.opening_risk_receipt,
            sha256: &run.opening_risk_digest,
        },
        closing: live::ClosingRiskReceiptSelection {
            receipt: &run.closing_risk_receipt,
            sha256: &run.closing_risk_digest,
        },
    };
    let transition = Box::pin(run.selection.inspect_receipt_bound_transition(
        &mut store,
        &fixture.url,
        (Probe::new(0), Probe::new(0)),
        &inputs,
    ))
    .await
    .unwrap();
    let preview = Box::pin(run.selection.inspect_multi_asset_opening_equity_preview(
        &mut store,
        &fixture.url,
        (Probe::new(0), Probe::new(0)),
        &inputs,
        (&reopened, &records),
    ))
    .await
    .unwrap();
    assert_eq!(preview.first_equity, dec!(1740));
    assert_eq!(preview.first_observed_at, at);
    assert_eq!(
        preview.first_mark_sources,
        vec![
            ("BNB".into(), checkpoint_cursor.observed_at),
            ("BTC".into(), at)
        ]
    );
    assert_eq!(
        preview.first_inputs,
        vec![
            EquityBalanceInput {
                asset: "BNB".into(),
                balance: dec!(1),
                mark: Some(dec!(300))
            },
            EquityBalanceInput {
                asset: "BTC".into(),
                balance: dec!(4),
                mark: Some(dec!(110))
            },
            EquityBalanceInput {
                asset: "USDT".into(),
                balance: dec!(1000),
                mark: None
            },
        ]
    );
    assert_eq!(preview.retained_first.valuation, Some(dec!(1441)));
    assert_eq!(preview.retained_first.dispatched, dec!(1441));
    assert_eq!(preview.retained_first.inputs[0].mark, None);
    assert!(!preview.matches_retained());
    let seed = live::SeededFirstEquitySelection {
        receipt: &sealed,
        receipt_sha256: mark_receipt.sha256(),
        history: &reopened,
        records: &records,
    };
    let seeded = Box::pin(run.selection.inspect_seeded_first_equity(
        &mut store,
        &fixture.url,
        (Probe::new(0), Probe::new(0)),
        &inputs,
        seed,
    ))
    .await
    .unwrap();
    assert_eq!(seeded.opening_mark_sha256, mark_receipt.sha256());
    assert_eq!(seeded.transition_sha256, transition.sha256());
    assert_eq!(
        seeded.first_cursor,
        StateCursor {
            ordinal: checkpoint_cursor.ordinal + 1,
            observed_at: at,
        }
    );
    assert_eq!(seeded.equity, preview);
    assert_eq!(
        seeded.first_marks,
        vec![
            live::OpeningMarkSource {
                asset: "BNB".into(),
                venue: Venue::Binance,
                symbol: "BNBUSDT".into(),
                price: dec!(300),
                source_at: checkpoint_cursor.observed_at
            },
            live::OpeningMarkSource {
                asset: "BTC".into(),
                venue: Venue::Binance,
                symbol: "BTCUSDT".into(),
                price: dec!(110),
                source_at: at
            },
        ]
    );
    let execution_on_no_order = Box::pin(run.selection.inspect_seeded_execution_equity(
        &mut store,
        &fixture.url,
        (Probe::new(0), Probe::new(0)),
        &inputs,
        seed,
    ))
    .await;
    assert!(
        matches!(
            execution_on_no_order,
            Err(live::CoherentInspectionError::Ledger(
                live::LedgerContinuityError::Execution
            ))
        ),
        "{execution_on_no_order:?}"
    );
    let seeded_history = Box::pin(run.selection.inspect_seeded_equity_history(
        &mut store,
        &fixture.url,
        (Probe::new(0), Probe::new(0)),
        &inputs,
        seed,
    ))
    .await
    .unwrap();
    assert_eq!(
        seeded_history.opening_mark_sha256,
        seeded.opening_mark_sha256
    );
    assert_eq!(seeded_history.transition_sha256, seeded.transition_sha256);
    assert_eq!(seeded_history.samples.len(), 3);
    for (i, sample) in seeded_history.samples.iter().enumerate() {
        assert_eq!(
            sample.cursor,
            StateCursor {
                ordinal: checkpoint_cursor.ordinal + i as u64 + 1,
                observed_at: at + chrono::TimeDelta::microseconds(i as i64),
            }
        );
        assert_eq!(sample.equity, dec!(1740));
        assert_eq!(sample.inputs, seeded.equity.first_inputs);
        assert_eq!(sample.marks, seeded.first_marks);
        let mut expected_actual = seeded.equity.retained_first.clone();
        expected_actual.observation = i + 1;
        assert_eq!(sample.retained, expected_actual);
    }
    assert!(
        Box::pin(run.selection.inspect_seeded_equity_history(
            &mut store,
            &fixture.url,
            (Probe::new(0), Probe::new(0)),
            &inputs,
            live::SeededFirstEquitySelection {
                receipt_sha256: &"0".repeat(64),
                ..seed
            },
        ))
        .await
        .is_err()
    );
    let alternate_receipt = prior_selection
        .inspect_opening_mark_receipt(alternate)
        .unwrap();
    for invalid in [
        live::SeededFirstEquitySelection {
            receipt_sha256: &"0".repeat(64),
            ..seed
        },
        live::SeededFirstEquitySelection {
            history: &alternate_history,
            records: &altered_marks,
            ..seed
        },
        live::SeededFirstEquitySelection {
            receipt: &alternate_receipt,
            ..seed
        },
        live::SeededFirstEquitySelection {
            receipt: &alternate_receipt,
            receipt_sha256: alternate_receipt.sha256(),
            ..seed
        },
        live::SeededFirstEquitySelection {
            records: &altered_marks,
            ..seed
        },
        live::SeededFirstEquitySelection {
            history: &missing,
            records: &missing_records,
            ..seed
        },
        live::SeededFirstEquitySelection {
            history: &stale,
            records: &stale_records,
            ..seed
        },
    ] {
        assert!(
            Box::pin(run.selection.inspect_seeded_first_equity(
                &mut store,
                &fixture.url,
                (Probe::new(0), Probe::new(0)),
                &inputs,
                invalid,
            ))
            .await
            .is_err()
        );
    }
    // A different independently selected valid receipt is a different
    // counterfactual, not a match for the original selected result.
    let alternate_seeded = Box::pin(run.selection.inspect_seeded_first_equity(
        &mut store,
        &fixture.url,
        (Probe::new(0), Probe::new(0)),
        &inputs,
        live::SeededFirstEquitySelection {
            receipt: &alternate_receipt,
            receipt_sha256: alternate_receipt.sha256(),
            history: &alternate_history,
            records: &altered_marks,
        },
    ))
    .await
    .unwrap();
    assert_eq!(alternate_seeded.equity.first_equity, dec!(1741));
    assert_eq!(alternate_seeded.transition_sha256, seeded.transition_sha256);
    assert_ne!(
        alternate_seeded.opening_mark_sha256,
        seeded.opening_mark_sha256
    );
    assert_eq!(
        alternate_seeded.equity.retained_first,
        seeded.equity.retained_first
    );

    for (selected, rows) in [
        (&missing, missing_records.as_slice()),
        (&stale, stale_records.as_slice()),
        (&expires, expires_records.as_slice()),
    ] {
        let refused = Box::pin(run.selection.inspect_multi_asset_opening_equity_preview(
            &mut store,
            &fixture.url,
            (Probe::new(0), Probe::new(0)),
            &inputs,
            (selected, rows),
        ))
        .await;
        assert!(
            matches!(
                refused,
                Err(live::CoherentInspectionError::Ledger(
                    live::LedgerContinuityError::EquityMismatch
                ))
            ),
            "{refused:?}"
        );
    }
    let altered = vec![
        record(9, -10, "BTCUSDT", dec!(100)),
        record(10, 0, "BNBUSDT", dec!(301)),
    ];
    assert!(
        Box::pin(run.selection.inspect_multi_asset_opening_equity_preview(
            &mut store,
            &fixture.url,
            (Probe::new(0), Probe::new(0)),
            &inputs,
            (&reopened, &altered),
        ))
        .await
        .is_err()
    );
    let actual = Box::pin(run.selection.inspect_receipt_bound_risk_progression(
        &mut store,
        &fixture.url,
        (Probe::new(0), Probe::new(0)),
        &inputs,
        handoffs(),
    ))
    .await;
    assert!(
        matches!(
            actual,
            Err(live::CoherentInspectionError::Ledger(
                live::LedgerContinuityError::EquityMismatch
            ))
        ),
        "{actual:?}"
    );
    transition
        .compare(
            &Box::pin(run.selection.inspect_receipt_bound_transition(
                &mut store,
                &fixture.url,
                (Probe::new(0), Probe::new(0)),
                &inputs,
            ))
            .await
            .unwrap(),
        )
        .unwrap();
    // Reopen the independent receipt and rerun after the negative cases;
    // neither the durable capture nor the selected evidence may change.
    let reopened_again = live::OpeningObservationEvidence::read(&path).unwrap();
    assert_eq!(reopened_again, evidence);
    assert_eq!(
        preview,
        Box::pin(run.selection.inspect_multi_asset_opening_equity_preview(
            &mut store,
            &fixture.url,
            (Probe::new(0), Probe::new(0)),
            &inputs,
            (&reopened_again, &records),
        ))
        .await
        .unwrap()
    );
    sealed
        .requalify(&prior_selection, mark_evidence, mark_receipt.sha256())
        .unwrap();
    let reopened_seed = live::OpeningMarkReceipt::read(&mark_path, mark_receipt.sha256()).unwrap();
    assert_eq!(
        seeded,
        Box::pin(run.selection.inspect_seeded_first_equity(
            &mut store,
            &fixture.url,
            (Probe::new(0), Probe::new(0)),
            &inputs,
            live::SeededFirstEquitySelection {
                receipt: &reopened_seed,
                history: &reopened_again,
                ..seed
            },
        ))
        .await
        .unwrap()
    );
    assert_eq!(
        seeded_history,
        Box::pin(run.selection.inspect_seeded_equity_history(
            &mut store,
            &fixture.url,
            (Probe::new(0), Probe::new(0)),
            &inputs,
            live::SeededFirstEquitySelection {
                receipt: &reopened_seed,
                history: &reopened_again,
                ..seed
            },
        ))
        .await
        .unwrap()
    );
    assert_eq!(fixture.claim_count().await, 1);
    store
        .verify_coherent_boundary(run.selection.receipt())
        .await
        .unwrap();
    std::fs::remove_dir_all(dir).unwrap();
    drop(store);
    fixture.cleanup().await;
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL"]
async fn managed_seeded_multi_asset_histories_qualify_replacement_and_refuse_expiry_or_regression()
{
    for history in [
        MarkHistory::MultiReplacement,
        MarkHistory::MultiExpired,
        MarkHistory::MultiReordered,
    ] {
        Box::pin(exercise_seeded_mark_history(history)).await;
    }
}

async fn exercise_seeded_mark_history(history: MarkHistory) {
    use apexes_backtest::observation_receipt::{
        CompletedObservation, EquityBalanceInput, ObservationClock, ObservationReceipt,
    };
    use apexes_live_trading as live;
    use apexes_oms::SpotEvidenceBalance;
    let fixture = Fixture::new().await;
    let mut store = fixture.store().await;
    let mut state_identity = identity();
    state_identity.scope = "live:strategy-restore-owner:BNBUSDT,BTCUSDT".into();
    let checkpoint_cursor = StateCursor {
        ordinal: 10,
        observed_at: Utc::now() - chrono::TimeDelta::seconds(10),
    };
    let envelope = capture(&Probe::new(42), state_identity.clone(), checkpoint_cursor).unwrap();
    let receipt = store
        .publish_strategy_checkpoint(None, &state_identity, checkpoint_cursor, &envelope)
        .await
        .unwrap();
    let previous = RecoverySelection::new(OWNER_SHA256.into(), receipt, HashMap::new()).unwrap();
    let instruments = multi_asset_instruments();
    let tracked = vec![
        ("BNB".to_string(), dec!(1)),
        ("BTC".to_string(), dec!(4)),
        ("USDT".to_string(), dec!(1000)),
    ];
    let source = CollectionSource {
        terminal: None,
        owner: OWNER_SHA256.into(),
        open: 0,
        wallet: Some(
            tracked
                .iter()
                .map(|(asset, amount)| {
                    (
                        asset.clone(),
                        SpotEvidenceBalance {
                            free: *amount,
                            locked: dec!(0),
                        },
                    )
                })
                .collect(),
        ),
        trades: Vec::new(),
        calls: Default::default(),
    };
    let strategy = serde_json::json!({"RustNative":{"name":"fixture"}});
    let opening = previous
        .collect_opening_spot_receipt(
            &mut store,
            &fixture.url,
            &source,
            &strategy,
            &instruments,
            &tracked,
        )
        .await
        .unwrap();
    let bnb_source = checkpoint_cursor.observed_at
        - chrono::TimeDelta::seconds(if history == MarkHistory::MultiReordered {
            10
        } else {
            280
        });
    let record = |ordinal, timestamp, symbol: &str, price| CompletedObservation {
        cursor: StateCursor {
            ordinal,
            observed_at: timestamp,
        },
        event: MarketEvent::MarkPrice(apexes_core::MarkPriceUpdate {
            venue: Venue::Binance,
            symbol: symbol.into(),
            mark_price: price,
            timestamp,
            funding: None,
        }),
    };
    let records = vec![
        record(9, bnb_source, "BNBUSDT", dec!(300)),
        record(10, checkpoint_cursor.observed_at, "BTCUSDT", dec!(100)),
    ];
    let scope = instruments
        .iter()
        .map(|i| (i.venue, i.symbol.clone()))
        .collect::<Vec<_>>();
    let selected = live::OpeningObservationEvidence::new(
        OWNER_SHA256.into(),
        previous.receipt().clone(),
        ObservationReceipt::build(
            StateCursor {
                ordinal: 8,
                observed_at: checkpoint_cursor.observed_at - chrono::TimeDelta::seconds(400),
            },
            checkpoint_cursor,
            ObservationClock::SourceAvailability,
            &scope,
            &records,
        )
        .unwrap(),
    )
    .unwrap();
    let dir = std::env::temp_dir().join(format!("apexes-seeded-history-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir(&dir).unwrap();
    let history_path = dir.join("history.json");
    selected.write_new(&history_path).unwrap();
    let selected = live::OpeningObservationEvidence::read(&history_path).unwrap();
    let mark_evidence = live::OpeningMarkEvidenceSelection {
        opening: &opening,
        opening_sha256: opening.sha256(),
        tracked_balances: &tracked,
        instruments: &instruments,
        history: &selected,
        records: &records,
    };
    let marks = previous
        .inspect_opening_mark_receipt(mark_evidence)
        .unwrap();
    assert_eq!(marks.equity(), dec!(1700));
    let mark_path = dir.join("marks.json");
    marks.write_new(&mark_path).unwrap();
    assert!(marks.write_new(&mark_path).is_err());
    let sealed = live::OpeningMarkReceipt::read(&mark_path, marks.sha256()).unwrap();
    assert_eq!(fixture.claim_count().await, 0);
    let prior = previous.clone();
    drop(store);
    let checker = registered_progression_checker(true, 2);
    let pristine = checker.inspect_registered_state().unwrap();
    let at = Utc::now();
    let mut run = Box::pin(flat_boundary_with_quote(
        &fixture,
        previous,
        at,
        Some(Arc::new(checker)),
        dec!(1000),
        dec!(4),
        Some(history),
    ))
    .await;
    let mut store = fixture.store().await;
    let closing = run
        .selection
        .collect_spot_evidence_receipt(&mut store, &fixture.url, &source, &strategy, &instruments)
        .await
        .unwrap();
    let retained = run
        .selection
        .inspect_spot_collection_receipt(
            &mut store,
            &fixture.url,
            &instruments,
            &closing,
            closing.sha256(),
        )
        .await
        .unwrap();
    run.positions.captured_at = retained.wallet.window.finished_at;
    let inputs = live::ReceiptTransitionEvidence {
        instruments: &run.instruments,
        collections: live::OpeningClosingEvidenceSelection {
            opening: &opening,
            opening_sha256: opening.sha256(),
            tracked_balances: &tracked,
            closing: &closing,
            closing_sha256: closing.sha256(),
        },
        positions: &run.positions,
        fees: &run.fees,
        marks: &run.marks,
        conversion: &run.conversion,
        observations: &run.observations,
        registered_risk: Some(&pristine),
        market_monitor: None,
        margin_tiers: None,
    };
    let transition = Box::pin(run.selection.inspect_receipt_bound_transition(
        &mut store,
        &fixture.url,
        (Probe::new(0), Probe::new(0)),
        &inputs,
    ))
    .await
    .unwrap();
    let seed = live::SeededFirstEquitySelection {
        receipt: &sealed,
        receipt_sha256: marks.sha256(),
        history: &selected,
        records: &records,
    };
    let first = Box::pin(run.selection.inspect_seeded_first_equity(
        &mut store,
        &fixture.url,
        (Probe::new(0), Probe::new(0)),
        &inputs,
        seed,
    ))
    .await
    .unwrap();
    assert_eq!(first.equity.first_equity, dec!(1740));
    assert_eq!(first.equity.retained_first.valuation, Some(dec!(1441)));
    assert_eq!(first.first_cursor, run.records[0].cursor);
    assert_eq!(first.first_marks[0].source_at, bnb_source);
    assert_eq!(first.first_marks[1].source_at, at);
    let result = Box::pin(run.selection.inspect_seeded_equity_history(
        &mut store,
        &fixture.url,
        (Probe::new(0), Probe::new(0)),
        &inputs,
        seed,
    ))
    .await;
    if history == MarkHistory::MultiReplacement {
        let qualified = result.unwrap();
        assert_eq!(qualified.opening_mark_sha256, marks.sha256());
        assert_eq!(qualified.transition_sha256, transition.sha256());
        assert_eq!(qualified.samples.len(), 4);
        let replacement_at = at + chrono::TimeDelta::seconds(12);
        for (i, sample) in qualified.samples.iter().enumerate() {
            assert_eq!(sample.cursor, run.records[i].cursor);
            let bnb_mark = if i == 0 { dec!(300) } else { dec!(310) };
            let expected = vec![
                EquityBalanceInput {
                    asset: "BNB".into(),
                    balance: dec!(1),
                    mark: Some(bnb_mark),
                },
                EquityBalanceInput {
                    asset: "BTC".into(),
                    balance: dec!(4),
                    mark: Some(dec!(110)),
                },
                EquityBalanceInput {
                    asset: "USDT".into(),
                    balance: dec!(1000),
                    mark: None,
                },
            ];
            assert_eq!(sample.inputs, expected);
            assert_eq!(sample.equity, dec!(1440) + bnb_mark);
            let mut expected_marks = first.first_marks.clone();
            if i > 0 {
                expected_marks[0].price = dec!(310);
                expected_marks[0].source_at = replacement_at;
            }
            assert_eq!(sample.marks, expected_marks);
            assert_eq!(sample.retained.observation, i + 1);
            assert_eq!(sample.retained.applied_fills, 0);
            assert_eq!(
                sample.retained.valuation,
                Some(if i == 0 { dec!(1441) } else { dec!(1750) })
            );
            assert_eq!(
                sample.retained.dispatched,
                sample.retained.valuation.unwrap()
            );
            let mut actual = expected;
            if i == 0 {
                actual[0].mark = None;
            }
            assert_eq!(sample.retained.inputs, actual);
        }
        let reopened = live::OpeningMarkReceipt::read(&mark_path, marks.sha256()).unwrap();
        let reopened_history = live::OpeningObservationEvidence::read(&history_path).unwrap();
        assert_eq!(
            qualified,
            Box::pin(run.selection.inspect_seeded_equity_history(
                &mut store,
                &fixture.url,
                (Probe::new(0), Probe::new(0)),
                &inputs,
                live::SeededFirstEquitySelection {
                    receipt: &reopened,
                    history: &reopened_history,
                    ..seed
                },
            ))
            .await
            .unwrap()
        );
    } else {
        assert!(
            matches!(
                result,
                Err(live::CoherentInspectionError::Ledger(
                    live::LedgerContinuityError::EquityMismatch
                ))
            ),
            "{history:?}: {result:?}"
        );
    }
    let actual = Box::pin(run.selection.inspect_receipt_bound_risk_progression(
        &mut store,
        &fixture.url,
        (Probe::new(0), Probe::new(0)),
        &inputs,
        live::RiskProgressionHandoffSelection {
            opening: live::OpeningRiskReceiptSelection {
                receipt: &run.opening_risk_receipt,
                sha256: &run.opening_risk_digest,
            },
            closing: live::ClosingRiskReceiptSelection {
                receipt: &run.closing_risk_receipt,
                sha256: &run.closing_risk_digest,
            },
        },
    ))
    .await;
    assert!(
        matches!(
            actual,
            Err(live::CoherentInspectionError::Ledger(
                live::LedgerContinuityError::EquityMismatch
            ))
        ),
        "{actual:?}"
    );
    sealed
        .requalify(&prior, mark_evidence, marks.sha256())
        .unwrap();
    transition
        .compare(
            &Box::pin(run.selection.inspect_receipt_bound_transition(
                &mut store,
                &fixture.url,
                (Probe::new(0), Probe::new(0)),
                &inputs,
            ))
            .await
            .unwrap(),
        )
        .unwrap();
    assert_eq!(fixture.claim_count().await, 1);
    store
        .verify_coherent_boundary(run.selection.receipt())
        .await
        .unwrap();
    std::fs::remove_dir_all(dir).unwrap();
    drop(store);
    fixture.cleanup().await;
}

struct ProgressionProbe {
    state: Probe,
    roundtrip: bool,
    accumulated: bool,
    interleaved: bool,
    native_sell: bool,
    rounded_open: bool,
    buy_quantity: rust_decimal::Decimal,
    sell_quantity: rust_decimal::Decimal,
    submitted: u64,
    completed: u64,
    terminal: futures::channel::mpsc::UnboundedSender<u64>,
    stop: Option<oneshot::Sender<()>>,
}

impl Strategy for ProgressionProbe {
    fn on_market_event(&mut self, event: &MarketEvent, ctx: &StrategyContext) -> Vec<OrderIntent> {
        self.state.on_market_event(event, ctx);
        let count = if self.rounded_open {
            2
        } else if self.native_sell {
            3
        } else if self.accumulated {
            4
        } else if self.roundtrip {
            2
        } else {
            1
        };
        if self.roundtrip && self.completed == count && matches!(event, MarketEvent::MarkPrice(_)) {
            if self.rounded_open {
                assert_eq!(ctx.positions["BTCUSDT"].quantity, dec!(0.498498));
            } else {
                assert!(ctx.positions.values().all(|p| p.quantity.is_zero()));
            }
            self.stop.take().unwrap().send(()).unwrap();
        }
        if matches!(event, MarketEvent::Trade(t) if t.symbol == "BTCUSDT") && self.submitted < count
        {
            assert_eq!(self.submitted, self.completed);
            let mut intent = callback_probe_intent(false);
            intent.quantity = self.buy_quantity;
            if self.native_sell {
                match self.submitted {
                    0 => {}
                    1 | 2 => {
                        let (owned, quantity) = if self.submitted == 1 {
                            (dec!(0.998998), dec!(0.5))
                        } else {
                            (dec!(0.498498), dec!(0.498))
                        };
                        assert_eq!(ctx.positions["BTCUSDT"].quantity, owned);
                        intent.side = Side::Sell;
                        intent.quantity = quantity;
                    }
                    _ => unreachable!(),
                }
            } else if self.interleaved {
                match self.submitted {
                    0 => {}
                    1 => {
                        assert_eq!(ctx.positions["BTCUSDT"].quantity, dec!(0.999));
                        intent.side = Side::Sell;
                        intent.quantity = dec!(0.5);
                    }
                    2 => {
                        assert_eq!(ctx.positions["BTCUSDT"].quantity, dec!(0.499));
                        intent.order_type = OrderType::Limit;
                        intent.price = Some(dec!(103));
                    }
                    3 => {
                        assert_eq!(ctx.positions["BTCUSDT"].quantity, dec!(1.498));
                        intent.side = Side::Sell;
                        intent.quantity = dec!(1.498);
                    }
                    _ => unreachable!(),
                }
            } else if self.accumulated {
                match self.submitted {
                    0 => {}
                    1 => {
                        assert_eq!(ctx.positions["BTCUSDT"].quantity, dec!(0.999));
                        // The mock market-buy cap is 100; the second buy
                        // explicitly reserves its actual higher limit.
                        intent.order_type = OrderType::Limit;
                        intent.price = Some(dec!(102));
                    }
                    2 | 3 => {
                        let (owned, quantity) = if self.submitted == 2 {
                            (dec!(1.998), dec!(0.5))
                        } else {
                            (dec!(1.498), dec!(1.498))
                        };
                        assert_eq!(ctx.positions["BTCUSDT"].quantity, owned);
                        intent.side = Side::Sell;
                        intent.quantity = quantity;
                    }
                    _ => unreachable!(),
                }
            } else if self.submitted == 1 {
                assert_eq!(ctx.positions["BTCUSDT"].quantity, self.sell_quantity);
                intent.side = Side::Sell;
                intent.quantity = self.sell_quantity;
            }
            self.submitted += 1;
            return vec![intent];
        }
        vec![]
    }

    fn on_order_outcome(&mut self, outcome: &OrderOutcome<'_>) {
        assert_eq!(outcome.intent_id, Some(IntentId(self.submitted)));
        assert!(
            matches!(outcome.kind, OrderOutcomeKind::Returned { .. }),
            "{:?}",
            outcome.kind
        );
        self.state.value += 10;
    }

    fn on_fill(&mut self, outcome: &FillOutcome<'_>) {
        assert_eq!(outcome.intent_id, Some(IntentId(self.submitted)));
        self.state.value += 100;
    }

    fn on_order_terminal(&mut self, outcome: &TerminalOutcome<'_>) {
        assert_eq!(outcome.intent_id, Some(IntentId(self.submitted)));
        assert!(matches!(outcome.kind, TerminalKind::Live { .. }));
        self.completed += 1;
        self.state.value += 1000;
        self.terminal.unbounded_send(self.completed).unwrap();
        if !self.roundtrip {
            self.stop.take().unwrap().send(()).unwrap();
        }
    }

    fn checkpoint_schema_version(&self) -> Option<u32> {
        self.state.checkpoint_schema_version()
    }
    fn checkpoint_payload(&self) -> Result<String, CheckpointError> {
        self.state.checkpoint_payload()
    }
    fn restore_checkpoint(&mut self, state: &ValidatedState<'_>) -> Result<(), CheckpointError> {
        self.state.restore_checkpoint(state)
    }
}

async fn retained_exchange_trades_for_fixture(
    postgres_url: &str,
    instruments: &[Instrument],
) -> Vec<apexes_oms::SpotAccountTradeEvidence> {
    #[derive(sqlx::FromRow)]
    struct Row {
        exchange_trade_id: String,
        exchange_order_id: String,
        symbol: String,
        side: String,
        price: rust_decimal::Decimal,
        quantity: rust_decimal::Decimal,
        fee: rust_decimal::Decimal,
        fee_currency: Option<String>,
        filled_at: chrono::DateTime<Utc>,
    }
    let pool = sqlx::PgPool::connect(postgres_url).await.unwrap();
    let rows: Vec<Row> = sqlx::query_as(
        "SELECT f.exchange_trade_id,o.exchange_order_id,f.symbol,f.side,f.price,
                f.quantity,f.fee,f.fee_currency,f.filled_at
         FROM fills f JOIN orders o ON o.id=f.order_id
         ORDER BY f.symbol,length(f.exchange_trade_id),f.exchange_trade_id",
    )
    .fetch_all(&pool)
    .await
    .unwrap();
    pool.close().await;
    rows.into_iter()
        .map(|row| apexes_oms::SpotAccountTradeEvidence {
            exchange_trade_id: row.exchange_trade_id,
            exchange_order_id: row.exchange_order_id,
            symbol: row.symbol.clone(),
            side: match row.side.as_str() {
                "Buy" => Side::Buy,
                "Sell" => Side::Sell,
                other => panic!("unexpected fixture side {other}"),
            },
            price: row.price,
            quantity: row.quantity,
            fee: row.fee,
            fee_currency: row.fee_currency.unwrap_or_else(|| {
                instruments
                    .iter()
                    .find(|i| i.symbol == row.symbol)
                    .and_then(|i| i.quote_currency.clone())
                    .unwrap_or_else(|| "USDT".into())
            }),
            filled_at: row.filled_at,
        })
        .collect()
}

struct ProgressionClosingSource {
    source: CollectionSource,
    terminals: Vec<apexes_oms::TerminalOrderEvidence>,
    trades: Vec<apexes_oms::SpotAccountTradeEvidence>,
}

#[async_trait::async_trait]
impl apexes_oms::SpotEvidenceSource for ProgressionClosingSource {
    fn owner_fingerprint(
        &self,
        strategy: &serde_json::Value,
        instruments: &[Instrument],
    ) -> Result<String, String> {
        self.source.owner_fingerprint(strategy, instruments)
    }
    async fn terminal_order(
        &self,
        order: &Order,
    ) -> Result<apexes_oms::TerminalOrderEvidence, String> {
        self.terminals
            .iter()
            .find(|t| t.client_order_id == order.id)
            .cloned()
            .ok_or("unexpected order".into())
    }
    async fn account_open_order_count(&self) -> Result<usize, String> {
        self.source.account_open_order_count().await
    }
    async fn account_open_orders(&self) -> Result<Vec<apexes_oms::SpotOpenOrderEvidence>, String> {
        self.source.account_open_orders().await
    }
    async fn account_trades(
        &self,
        _: &[Instrument],
    ) -> Result<Vec<apexes_oms::SpotAccountTradeEvidence>, String> {
        Ok(self.trades.clone())
    }
    async fn account_wallet(
        &self,
    ) -> Result<HashMap<String, apexes_oms::SpotEvidenceBalance>, String> {
        self.source.account_wallet().await
    }
}

#[test]
#[ignore = "requires isolated PostgreSQL"]
fn executed_flat_boundary_qualifies_progression_successor() {
    exercise_execution_progression(true, Some(SuccessorCoverage::Limits));
}

#[test]
#[ignore = "requires isolated PostgreSQL"]
fn executed_flat_boundary_qualifies_all_registered_risk_successor() {
    exercise_execution_progression(true, Some(SuccessorCoverage::Registered));
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum SuccessorCoverage {
    Limits,
    Registered,
    Executed,
    FeeBearing,
    BaseFee,
    RepeatingBaseFee,
    Accumulated,
    Interleaved,
    NativeSell,
    RoundedOpen,
}

impl SuccessorCoverage {
    fn two_executed(self) -> bool {
        matches!(
            self,
            Self::Executed
                | Self::FeeBearing
                | Self::BaseFee
                | Self::RepeatingBaseFee
                | Self::Accumulated
                | Self::Interleaved
                | Self::NativeSell
        )
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ExecutionReuse {
    Disjoint,
    Trade,
    Order,
}

struct ExecutedPredecessor<'a> {
    fixture: &'a Fixture,
    store: &'a mut OrderStore,
    selection: &'a apexes_live_trading::CoherentRecoverySelection,
    evidence: &'a apexes_live_trading::ReceiptTransitionEvidence<'a>,
    progression: &'a apexes_live_trading::RiskProgressionWitness,
    handoffs: apexes_live_trading::RiskProgressionHandoffSelection<'a>,
    first_at: chrono::DateTime<Utc>,
    terminals: &'a [apexes_oms::TerminalOrderEvidence],
    reuse: ExecutionReuse,
}

#[test]
#[ignore = "requires isolated PostgreSQL"]
fn two_executed_flat_boundaries_qualify_disjoint_progression_successor() {
    exercise_execution_progression(true, Some(SuccessorCoverage::Executed));
}

#[test]
#[ignore = "requires isolated PostgreSQL"]
fn fee_bearing_flat_boundaries_qualify_net_progression_successor() {
    exercise_execution_progression(true, Some(SuccessorCoverage::FeeBearing));
}

#[test]
#[ignore = "requires isolated PostgreSQL"]
fn base_fee_flat_boundaries_qualify_net_inventory_successor() {
    exercise_execution_progression(true, Some(SuccessorCoverage::BaseFee));
}

#[test]
#[ignore = "requires isolated PostgreSQL"]
fn repeating_cost_basis_qualifies_bounded_flat_successor() {
    exercise_execution_progression(true, Some(SuccessorCoverage::RepeatingBaseFee));
}

#[test]
#[ignore = "requires isolated PostgreSQL"]
fn accumulated_rounding_qualifies_managed_four_fill_successor() {
    exercise_execution_progression(true, Some(SuccessorCoverage::Accumulated));
}

#[test]
#[ignore = "requires isolated PostgreSQL"]
fn interleaved_rounding_qualifies_managed_four_fill_successor() {
    exercise_execution_progression(true, Some(SuccessorCoverage::Interleaved));
}

#[test]
#[ignore = "requires isolated PostgreSQL"]
fn native_sell_commission_qualifies_managed_rounded_successor() {
    exercise_execution_progression(true, Some(SuccessorCoverage::NativeSell));
}

#[test]
#[ignore = "requires isolated PostgreSQL"]
fn managed_rounded_open_boundary_qualifies_inspection_but_refuses_successor() {
    exercise_execution_progression(true, Some(SuccessorCoverage::RoundedOpen));
}

// Only the registered limits are seeded by the test's independently known
// historical acceptance callbacks. No live risk restore API is introduced.
fn successor_limit_checker() -> apexes_risk::CompositeRiskChecker {
    apexes_risk::CompositeRiskChecker::new().with_pre_trade_check(Box::new(
        apexes_risk::LimitChecker::new(apexes_risk::RiskLimits {
            max_daily_trade_count: Some(2),
            ..Default::default()
        }),
    ))
}

fn progression_market_config(roundtrip: bool) -> apexes_risk::MarketConditionConfig {
    apexes_risk::MarketConditionConfig {
        volatility_window: 3,
        volatility_threshold: if roundtrip { dec!(1000) } else { dec!(1) },
        jump_threshold_pct: if roundtrip { dec!(0.5) } else { dec!(0.05) },
        sensitivity: dec!(1),
        price_source: apexes_risk::PriceSource::Trade,
        account_equity_volatility_threshold: Some(if roundtrip { dec!(1000) } else { dec!(1) }),
        include_spot: true,
    }
}

fn registered_progression_checker(
    roundtrip: bool,
    daily_capacity: u32,
) -> apexes_risk::CompositeRiskChecker {
    let (cpre, cin) = apexes_risk::CircuitBreaker::new(apexes_risk::RiskLimits {
        min_account_equity: Some(if roundtrip { dec!(99000) } else { dec!(99950) }),
        ..Default::default()
    })
    .split();
    let (mpre, mevent, _) =
        apexes_risk::MarketConditionMonitor::new(progression_market_config(roundtrip)).split();
    let (margin_pre, margin_position) = apexes_risk::MarginMonitor::new(dec!(1.5)).split();
    apexes_risk::CompositeRiskChecker::new()
        .with_pre_trade_check(Box::new(apexes_risk::LimitChecker::new(
            apexes_risk::RiskLimits {
                max_daily_trade_count: Some(daily_capacity),
                ..Default::default()
            },
        )))
        .with_pre_trade_check(Box::new(cpre))
        .with_in_trade_monitor(Box::new(cin))
        .with_pre_trade_check(Box::new(mpre))
        .with_market_condition_monitor(Box::new(mevent))
        .with_pre_trade_check(Box::new(margin_pre))
        .with_position_monitor(Box::new(margin_position))
}

fn exercise_execution_progression(roundtrip: bool, successor: Option<SuccessorCoverage>) {
    exercise_progression_fixture(roundtrip, successor, false, false);
}

// The debug multi-store fixture recursively retains large recovery futures.
// Match the existing scoped threaded qualification rather than increasing
// the suite's default stack or modifying production runtime stack settings.
fn exercise_progression_fixture(
    roundtrip: bool,
    successor: Option<SuccessorCoverage>,
    seeded_multi: bool,
    seeded_local: bool,
) {
    std::thread::Builder::new()
        .stack_size(16 * 1024 * 1024)
        .spawn(move || {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(run_execution_progression(
                    roundtrip,
                    successor,
                    None,
                    seeded_multi,
                    seeded_local,
                    SeededChain::Single,
                ));
        })
        .unwrap()
        .join()
        .unwrap();
}

#[test]
#[ignore = "requires isolated PostgreSQL"]
fn managed_multi_asset_seeded_execution_qualifies_native_and_quote_fees() {
    exercise_progression_fixture(true, Some(SuccessorCoverage::BaseFee), true, false);
}

#[test]
#[ignore = "requires isolated PostgreSQL"]
fn managed_seeded_execution_qualifies_separate_local_market_monitor() {
    exercise_progression_fixture(true, Some(SuccessorCoverage::BaseFee), true, true);
}

async fn verify_remaining_seeded_risk<'a, 'b>(
    selection: &apexes_live_trading::CoherentRecoverySelection,
    store: &mut apexes_oms::OrderStore,
    url: &str,
    dir: &std::path::Path,
    risk_evidence: &impl Fn() -> apexes_live_trading::SeededMarketRiskEvidence<'a>,
    selected: apexes_live_trading::RemainingSeededRiskSelection<'b>,
    captured: &apexes_backtest::observation_receipt::CapturedObservations,
) {
    use apexes_live_trading as live;
    use apexes_risk::RegisteredRiskState as R;
    let instances = || {
        (
            (Probe::new(0), Probe::new(0)),
            (Probe::new(0), Probe::new(0)),
        )
    };
    let qualified = Box::pin(selection.inspect_remaining_seeded_risk(
        store,
        url,
        instances(),
        risk_evidence(),
        selected,
    ))
    .await
    .unwrap();
    let aggregate = selected.combined.receipt.projection();
    assert_eq!(qualified.combined_sha256, selected.combined.sha256);
    assert_eq!(
        qualified.execution_sha256,
        aggregate.circuit.execution_sha256
    );
    assert_eq!(
        qualified.opening_risk_sha256,
        aggregate.circuit.opening_risk_sha256
    );
    assert_eq!(
        qualified.closing_risk_sha256,
        aggregate.circuit.closing_risk_sha256
    );
    assert_eq!(qualified.through, aggregate.boundary.checkpoint.cursor);
    assert_eq!(
        qualified.acceptances,
        *captured.order_acceptances.as_ref().unwrap()
    );
    assert_eq!(
        qualified.margin_ticks,
        *captured.margin_ticks.as_ref().unwrap()
    );
    assert_eq!(qualified.acceptances.len(), 2);
    for (i, a) in qualified.acceptances.iter().enumerate() {
        assert_eq!(a.symbol, "BTCUSDT");
        assert_eq!(a.observation, [2, 4][i]);
        assert_eq!(a.applied_fills, i);
        assert_eq!(a.intent_ordinal, (i + 1) as u64);
        assert_eq!(a.quantity, [dec!(1.001), dec!(1)][i]);
        assert_eq!(a.side, [Side::Buy, Side::Sell][i]);
    }
    assert_eq!(qualified.margin_ticks.len(), 5);
    for (i, t) in qualified.margin_ticks.iter().enumerate() {
        assert_eq!(t.observation, i + 1);
        assert_eq!(t.applied_fills, [0, 0, 1, 1, 2][i]);
        assert!(t.statuses.is_empty());
    }
    let start = captured
        .opening_risk
        .as_ref()
        .unwrap()
        .registered_risk
        .as_ref()
        .unwrap();
    let end = captured.registered_risk.as_ref().unwrap();
    assert_eq!(
        qualified
            .actual_slots
            .iter()
            .map(|s| s.registration.clone())
            .collect::<Vec<_>>(),
        aggregate.unprojected_slots
    );
    assert_eq!(qualified.actual_slots.len(), 3);
    assert_eq!(qualified.actual_slots[0].opening, start.pre_trade[0]);
    assert_eq!(qualified.actual_slots[0].closing, end.pre_trade[0]);
    assert!(
        matches!(&qualified.actual_slots[0].opening, R::Limits(s) if s.trade_count == 0 && s.traded_volume.is_zero())
    );
    assert!(
        matches!(&qualified.actual_slots[0].closing, R::Limits(s) if s.trade_count == 2 && s.traded_volume == dec!(2.001))
    );
    assert_eq!(qualified.actual_slots[1].opening, start.pre_trade[3]);
    assert_eq!(qualified.actual_slots[1].closing, end.pre_trade[3]);
    assert_eq!(
        qualified.actual_slots[2].opening,
        start.position.as_ref().unwrap()[0]
    );
    assert_eq!(
        qualified.actual_slots[2].closing,
        end.position.as_ref().unwrap()[0]
    );
    assert_eq!(
        qualified.actual_slots[1].opening,
        qualified.actual_slots[2].opening
    );
    assert_eq!(
        qualified.actual_slots[1].closing,
        qualified.actual_slots[2].closing
    );
    assert!(
        matches!(&qualified.actual_slots[1].closing, R::Margin(s) if s.tripped_symbols.is_empty())
    );
    assert_eq!(
        qualified,
        Box::pin(selection.inspect_remaining_seeded_risk(
            store,
            url,
            instances(),
            risk_evidence(),
            selected,
        ))
        .await
        .unwrap()
    );
    let wrong_digest = "0".repeat(64);
    let bad = live::RemainingSeededRiskSelection {
        combined: live::CombinedSeededRiskReceiptSelection {
            sha256: &wrong_digest,
            ..selected.combined
        },
        ..selected
    };
    assert!(
        Box::pin(selection.inspect_remaining_seeded_risk(
            store,
            url,
            instances(),
            risk_evidence(),
            bad,
        ))
        .await
        .is_err()
    );
    Box::pin(verify_remaining_receipt(
        selection,
        store,
        url,
        dir,
        risk_evidence,
        selected,
        &qualified,
    ))
    .await;
}

async fn verify_remaining_receipt<'a, 'b>(
    selection: &apexes_live_trading::CoherentRecoverySelection,
    store: &mut apexes_oms::OrderStore,
    url: &str,
    dir: &std::path::Path,
    risk_evidence: &impl Fn() -> apexes_live_trading::SeededMarketRiskEvidence<'a>,
    selected: apexes_live_trading::RemainingSeededRiskSelection<'b>,
    qualified: &apexes_live_trading::RemainingSeededRiskQualification,
) {
    use apexes_live_trading as live;
    use apexes_risk::RegisteredRiskState as R;
    let instances = || {
        (
            (Probe::new(0), Probe::new(0)),
            (Probe::new(0), Probe::new(0)),
        )
    };
    let receipt = Box::pin(selection.inspect_remaining_seeded_risk_receipt(
        store,
        url,
        instances(),
        risk_evidence(),
        selected,
    ))
    .await
    .unwrap();
    assert_eq!(receipt.qualification(), qualified);
    let path = dir.join("remaining-seeded-risk.json");
    receipt.write_new(&path).unwrap();
    assert!(receipt.write_new(&path).is_err());
    assert!(live::RemainingSeededRiskReceipt::read(&path, &"0".repeat(64)).is_err());
    let reopened = live::RemainingSeededRiskReceipt::read(&path, receipt.sha256()).unwrap();
    assert_eq!(reopened, receipt);
    let retained = live::RemainingSeededRiskReceiptSelection {
        receipt: &reopened,
        sha256: receipt.sha256(),
    };
    Box::pin(selection.requalify_remaining_seeded_risk_receipt(
        store,
        url,
        instances(),
        risk_evidence(),
        selected,
        retained,
    ))
    .await
    .unwrap();
    assert!(
        Box::pin(selection.requalify_remaining_seeded_risk_receipt(
            store,
            url,
            instances(),
            risk_evidence(),
            selected,
            live::RemainingSeededRiskReceiptSelection {
                sha256: &"0".repeat(64),
                ..retained
            },
        ))
        .await
        .is_err()
    );
    let bytes = std::fs::read_to_string(&path).unwrap();
    let body = bytes
        .strip_prefix("{\"body\":")
        .unwrap()
        .rsplit_once(",\"sha256\":")
        .unwrap()
        .0;
    let original = serde_json::to_string(qualified).unwrap();
    let reseal = |changed: &live::RemainingSeededRiskQualification, name: &str| {
        use sha2::{Digest, Sha256};
        let changed_body = body.replace(
            &format!("\"qualification\":{original}"),
            &format!(
                "\"qualification\":{}",
                serde_json::to_string(changed).unwrap()
            ),
        );
        assert_ne!(body, changed_body);
        let mut hash = Sha256::new();
        hash.update(b"apexes-remaining-seeded-risk-receipt-v1:");
        hash.update(changed_body.as_bytes());
        let digest = format!("{:x}", hash.finalize());
        let path = dir.join(format!("{name}.json"));
        std::fs::write(
            &path,
            format!("{{\"body\":{changed_body},\"sha256\":\"{digest}\"}}"),
        )
        .unwrap();
        (path, digest)
    };
    let mut changed = qualified.clone();
    changed.acceptances.pop();
    let (path, digest) = reseal(&changed, "remaining-missing-acceptance");
    assert!(live::RemainingSeededRiskReceipt::read(&path, &digest).is_err());
    let mut changed = qualified.clone();
    changed.acceptances[0].quantity += dec!(1);
    let (path, digest) = reseal(&changed, "remaining-wrong-volume");
    assert!(live::RemainingSeededRiskReceipt::read(&path, &digest).is_err());
    let mut changed = qualified.clone();
    changed.margin_ticks[0].applied_fills = 1;
    let (path, digest) = reseal(&changed, "remaining-wrong-prefix");
    assert!(live::RemainingSeededRiskReceipt::read(&path, &digest).is_err());
    let mut changed = qualified.clone();
    changed.margin_ticks[0].funding_boundary += chrono::TimeDelta::hours(8);
    let (path, digest) = reseal(&changed, "remaining-wrong-funding");
    assert!(live::RemainingSeededRiskReceipt::read(&path, &digest).is_err());
    let mut changed = qualified.clone();
    changed.actual_slots.pop();
    let (path, digest) = reseal(&changed, "remaining-missing-slot");
    assert!(live::RemainingSeededRiskReceipt::read(&path, &digest).is_err());
    let mut changed = qualified.clone();
    if let R::Margin(m) = &mut changed.actual_slots[1].opening {
        m.warning_threshold += dec!(1);
    } else {
        panic!("expected margin");
    }
    changed.actual_slots[1].closing = changed.actual_slots[1].opening.clone();
    let (path, digest) = reseal(&changed, "remaining-alias-conflict");
    assert!(live::RemainingSeededRiskReceipt::read(&path, &digest).is_err());
    // Structurally plausible but false actual order identity.
    let mut changed = qualified.clone();
    changed.acceptances[0].returned =
        apexes_backtest::observation_receipt::AcceptedRiskOrder::Direct(apexes_core::OrderId(
            uuid::Uuid::new_v4(),
        ));
    let (path, digest) = reseal(&changed, "remaining-false-acceptance");
    assert!(live::RemainingSeededRiskReceipt::read(&path, receipt.sha256()).is_err());
    let forged = live::RemainingSeededRiskReceipt::read(&path, &digest).unwrap();
    assert!(
        Box::pin(selection.requalify_remaining_seeded_risk_receipt(
            store,
            url,
            instances(),
            risk_evidence(),
            selected,
            live::RemainingSeededRiskReceiptSelection {
                receipt: &forged,
                sha256: &digest
            },
        ))
        .await
        .is_err()
    );
    // Consistent alias state with a different configuration still cannot qualify.
    let mut changed = qualified.clone();
    for s in &mut changed.actual_slots[1..] {
        if let R::Margin(m) = &mut s.opening {
            m.warning_threshold += dec!(1);
        } else {
            panic!("expected margin");
        }
        s.closing = s.opening.clone();
    }
    let (path, digest) = reseal(&changed, "remaining-false-configuration");
    let forged = live::RemainingSeededRiskReceipt::read(&path, &digest).unwrap();
    assert!(
        Box::pin(selection.requalify_remaining_seeded_risk_receipt(
            store,
            url,
            instances(),
            risk_evidence(),
            selected,
            live::RemainingSeededRiskReceiptSelection {
                receipt: &forged,
                sha256: &digest
            },
        ))
        .await
        .is_err()
    );
    let path = dir.join("remaining-noncanonical.json");
    std::fs::write(&path, format!("{bytes}\n")).unwrap();
    assert!(live::RemainingSeededRiskReceipt::read(&path, receipt.sha256()).is_err());
    let path = dir.join("remaining-oversized.json");
    std::fs::File::create(&path)
        .unwrap()
        .set_len(16 * 1024 * 1024 + 1)
        .unwrap();
    assert!(live::RemainingSeededRiskReceipt::read(&path, receipt.sha256()).is_err());
    assert_eq!(
        receipt,
        Box::pin(selection.inspect_remaining_seeded_risk_receipt(
            store,
            url,
            instances(),
            risk_evidence(),
            selected,
        ))
        .await
        .unwrap()
    );
}

// Keep the aggregate receipt assertions off the already large shared
// execution-progression future (including non-seeded successor cases).
async fn verify_combined_seeded_risk_receipt<'a>(
    selection: &apexes_live_trading::CoherentRecoverySelection,
    store: &mut apexes_oms::OrderStore,
    url: &str,
    dir: &std::path::Path,
    risk_evidence: impl Fn() -> apexes_live_trading::SeededMarketRiskEvidence<'a>,
    combined_selection: apexes_live_trading::CombinedSeededRiskSelection<'a>,
    expected: (
        &apexes_live_trading::CombinedSeededRiskProjection,
        apexes_live_trading::SeededCircuitRiskReceiptSelection<'a>,
        &apexes_backtest::observation_receipt::CapturedObservations,
    ),
) {
    use apexes_live_trading as live;
    use live::UnprojectedRiskKind as Kind;
    let (combined, forged_component, captured) = expected;
    let instances = || {
        (
            (Probe::new(0), Probe::new(0)),
            (Probe::new(0), Probe::new(0)),
        )
    };
    assert_eq!(combined.registration_counts, [4, 1, 1, 1]);
    let aggregate = Box::pin(selection.inspect_combined_seeded_risk_receipt(
        store,
        url,
        instances(),
        risk_evidence(),
        combined_selection,
    ))
    .await
    .unwrap();
    assert_eq!(aggregate.projection(), *combined);
    let aggregate_path = dir.join("combined-seeded-risk.json");
    aggregate.write_new(&aggregate_path).unwrap();
    assert!(aggregate.write_new(&aggregate_path).is_err());
    assert!(live::CombinedSeededRiskReceipt::read(&aggregate_path, &"0".repeat(64)).is_err());
    let reopened =
        live::CombinedSeededRiskReceipt::read(&aggregate_path, aggregate.sha256()).unwrap();
    assert_eq!(reopened, aggregate);
    let selected = live::CombinedSeededRiskReceiptSelection {
        receipt: &reopened,
        sha256: aggregate.sha256(),
    };
    Box::pin(selection.requalify_combined_seeded_risk_receipt(
        store,
        url,
        instances(),
        risk_evidence(),
        combined_selection,
        selected,
    ))
    .await
    .unwrap();
    assert!(
        Box::pin(selection.requalify_combined_seeded_risk_receipt(
            store,
            url,
            instances(),
            risk_evidence(),
            combined_selection,
            live::CombinedSeededRiskReceiptSelection {
                sha256: &"0".repeat(64),
                ..selected
            },
        ))
        .await
        .is_err()
    );
    Box::pin(verify_remaining_seeded_risk(
        selection,
        store,
        url,
        dir,
        &risk_evidence,
        live::RemainingSeededRiskSelection {
            combined: selected,
            components: combined_selection,
        },
        captured,
    ))
    .await;
    let aggregate_bytes = std::fs::read_to_string(&aggregate_path).unwrap();
    let aggregate_body = aggregate_bytes
        .strip_prefix("{\"body\":")
        .unwrap()
        .rsplit_once(",\"sha256\":")
        .unwrap()
        .0;
    let reseal = |body: &str, name: &str| {
        use sha2::{Digest, Sha256};
        let mut hash = Sha256::new();
        hash.update(b"apexes-combined-seeded-risk-receipt-v1:");
        hash.update(body.as_bytes());
        let digest = format!("{:x}", hash.finalize());
        let path = dir.join(format!("{name}.json"));
        std::fs::write(
            &path,
            format!("{{\"body\":{body},\"sha256\":\"{digest}\"}}"),
        )
        .unwrap();
        (path, digest)
    };
    let coverage_json = serde_json::to_string(&combined.unprojected_slots).unwrap();
    let change_coverage = |rows: &[live::UnprojectedRiskSlot]| {
        let changed = aggregate_body.replace(
            &format!("\"unprojected_slots\":{coverage_json}"),
            &format!(
                "\"unprojected_slots\":{}",
                serde_json::to_string(rows).unwrap()
            ),
        );
        assert_ne!(changed, aggregate_body);
        changed
    };
    let mut missing = combined.unprojected_slots.clone();
    missing.pop();
    let (path, digest) = reseal(&change_coverage(&missing), "combined-missing-slot");
    assert!(live::CombinedSeededRiskReceipt::read(&path, &digest).is_err());
    let mut overlap = combined.unprojected_slots.clone();
    overlap[0].index = 1;
    let (path, digest) = reseal(&change_coverage(&overlap), "combined-overlapping-slot");
    assert!(live::CombinedSeededRiskReceipt::read(&path, &digest).is_err());
    let mut collision = combined.unprojected_slots.clone();
    collision[1].alias = combined.circuit.actual_closing[0].alias;
    collision[2].alias = collision[1].alias;
    let (path, digest) = reseal(&change_coverage(&collision), "combined-cross-kind-alias");
    assert!(live::CombinedSeededRiskReceipt::read(&path, &digest).is_err());
    // Structurally plausible coverage is not proof of the
    // independently selected actual registration.
    let mut alternate = combined.unprojected_slots.clone();
    alternate[0].kind = Kind::SymbolVenueList;
    let (path, digest) = reseal(&change_coverage(&alternate), "combined-false-coverage");
    assert!(live::CombinedSeededRiskReceipt::read(&path, aggregate.sha256()).is_err());
    let forged = live::CombinedSeededRiskReceipt::read(&path, &digest).unwrap();
    assert!(
        Box::pin(selection.requalify_combined_seeded_risk_receipt(
            store,
            url,
            instances(),
            risk_evidence(),
            combined_selection,
            live::CombinedSeededRiskReceiptSelection {
                receipt: &forged,
                sha256: &digest
            },
        ))
        .await
        .is_err()
    );
    // Valid nested digest and common metadata are insufficient.
    let old_circuit = serde_json::to_string(combined_selection.circuit.receipt).unwrap();
    let replacement = serde_json::to_string(forged_component.receipt).unwrap();
    let changed = aggregate_body.replace(
        &format!("\"circuit\":{old_circuit}"),
        &format!("\"circuit\":{replacement}"),
    );
    assert_ne!(changed, aggregate_body);
    let (path, digest) = reseal(&changed, "combined-false-component");
    let forged = live::CombinedSeededRiskReceipt::read(&path, &digest).unwrap();
    let forged_selection = live::CombinedSeededRiskReceiptSelection {
        receipt: &forged,
        sha256: &digest,
    };
    for components in [
        combined_selection,
        live::CombinedSeededRiskSelection {
            circuit: live::SeededCircuitRiskReceiptSelection {
                receipt: forged_component.receipt,
                sha256: forged_component.sha256,
            },
            ..combined_selection
        },
    ] {
        assert!(
            Box::pin(selection.requalify_combined_seeded_risk_receipt(
                store,
                url,
                instances(),
                risk_evidence(),
                components,
                forged_selection,
            ))
            .await
            .is_err()
        );
    }
    let path = dir.join("combined-noncanonical.json");
    std::fs::write(&path, format!("{aggregate_bytes}\n")).unwrap();
    assert!(live::CombinedSeededRiskReceipt::read(&path, aggregate.sha256()).is_err());
    let path = dir.join("combined-oversized.json");
    std::fs::File::create(&path)
        .unwrap()
        .set_len(16 * 1024 * 1024 + 1)
        .unwrap();
    assert!(live::CombinedSeededRiskReceipt::read(&path, aggregate.sha256()).is_err());
    assert_eq!(
        aggregate,
        Box::pin(selection.inspect_combined_seeded_risk_receipt(
            store,
            url,
            instances(),
            risk_evidence(),
            combined_selection,
        ))
        .await
        .unwrap()
    );
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum SeededChainCase {
    Actual,
    ProjectedOpening,
    ReusedTrade,
    NonadjacentTrade,
    AlteredHistory,
    NonadjacentHistory,
    AlteredPrehistory,
    NonadjacentPrehistory,
}

fn reborrow_seeded_run<'a>(
    run: &'a mut apexes_live_trading::SeededRiskSuccessorRun<'_, Probe>,
) -> apexes_live_trading::SeededRiskSuccessorRun<'a, Probe> {
    use apexes_live_trading as live;
    let e = &run.evidence;
    live::SeededRiskSuccessorRun {
        selection: run.selection,
        store: &mut *run.store,
        ems_postgres_url: run.ems_postgres_url,
        strategies: (
            (Probe::new(0), Probe::new(0)),
            (Probe::new(0), Probe::new(0)),
        ),
        evidence: live::SeededMarketRiskEvidence {
            transition: e.transition,
            seed: e.seed,
            execution: e.execution,
            handoffs: live::RiskProgressionHandoffSelection {
                opening: live::OpeningRiskReceiptSelection {
                    receipt: e.handoffs.opening.receipt,
                    sha256: e.handoffs.opening.sha256,
                },
                closing: live::ClosingRiskReceiptSelection {
                    receipt: e.handoffs.closing.receipt,
                    sha256: e.handoffs.closing.sha256,
                },
            },
        },
        selected: run.selected,
        remaining: run.remaining,
    }
}

struct SeededSequenceAncestor<'a> {
    run: apexes_live_trading::SeededRiskSuccessorRun<'a, Probe>,
    captured: &'a apexes_backtest::observation_receipt::CapturedObservations,
    link: apexes_live_trading::SeededRiskSuccessorReceiptSelection<'a>,
}

struct SeededChainPrior<'a> {
    run: apexes_live_trading::SeededRiskSuccessorRun<'a, Probe>,
    captured: &'a apexes_backtest::observation_receipt::CapturedObservations,
    history_start: StateCursor,
    case: SeededChainCase,
    ancestor: Option<Box<SeededSequenceAncestor<'a>>>,
}

enum SeededChain<'a> {
    Single,
    First,
    Next(Box<SeededChainPrior<'a>>),
}

#[inline(never)]
fn boxed_verify_seeded_chain<'a>(
    selection: &'a apexes_live_trading::CoherentRecoverySelection,
    store: &'a mut apexes_oms::OrderStore,
    url: &'a str,
    dir: &'a std::path::Path,
    inputs: (
        &'a apexes_live_trading::ReceiptTransitionEvidence<'a>,
        apexes_live_trading::SeededFirstEquitySelection<'a>,
        apexes_live_trading::RiskProgressionHandoffSelection<'a>,
    ),
    retained: (
        &'a apexes_backtest::observation_receipt::CapturedObservations,
        StateCursor,
    ),
    chain: SeededChain<'a>,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + 'a>> {
    Box::pin(verify_seeded_chain(
        selection, store, url, dir, inputs, retained, chain,
    ))
}

async fn verify_seeded_chain<'a>(
    selection: &apexes_live_trading::CoherentRecoverySelection,
    store: &mut apexes_oms::OrderStore,
    url: &str,
    dir: &std::path::Path,
    inputs: (
        &apexes_live_trading::ReceiptTransitionEvidence<'a>,
        apexes_live_trading::SeededFirstEquitySelection<'a>,
        apexes_live_trading::RiskProgressionHandoffSelection<'a>,
    ),
    retained: (
        &apexes_backtest::observation_receipt::CapturedObservations,
        StateCursor,
    ),
    chain: SeededChain<'_>,
) {
    use apexes_live_trading as live;
    let (transition, seed, handoffs) = inputs;
    let instances = || {
        (
            (Probe::new(0), Probe::new(0)),
            (Probe::new(0), Probe::new(0)),
        )
    };
    let execution = Box::pin(selection.inspect_seeded_execution_receipt(
        store,
        url,
        (Probe::new(0), Probe::new(0)),
        transition,
        seed,
    ))
    .await
    .unwrap();
    let path = dir.join("chain-execution.json");
    execution.write_new(&path).unwrap();
    let execution_reopened = live::SeededExecutionReceipt::read(&path, execution.sha256()).unwrap();
    let evidence = || live::SeededMarketRiskEvidence {
        transition,
        seed,
        execution: live::SeededExecutionReceiptSelection {
            receipt: &execution_reopened,
            sha256: execution.sha256(),
        },
        handoffs: live::RiskProgressionHandoffSelection {
            opening: live::OpeningRiskReceiptSelection {
                receipt: handoffs.opening.receipt,
                sha256: handoffs.opening.sha256,
            },
            closing: live::ClosingRiskReceiptSelection {
                receipt: handoffs.closing.receipt,
                sha256: handoffs.closing.sha256,
            },
        },
    };
    let market = Box::pin(selection.inspect_seeded_market_risk_receipt(
        store,
        url,
        (Probe::new(0), Probe::new(0)),
        evidence(),
    ))
    .await
    .unwrap();
    let path = dir.join("chain-market.json");
    market.write_new(&path).unwrap();
    let market_reopened = live::SeededMarketRiskReceipt::read(&path, market.sha256()).unwrap();
    let circuit = Box::pin(selection.inspect_seeded_circuit_risk_receipt(
        store,
        url,
        (Probe::new(0), Probe::new(0)),
        evidence(),
    ))
    .await
    .unwrap();
    let path = dir.join("chain-circuit.json");
    circuit.write_new(&path).unwrap();
    let circuit_reopened = live::SeededCircuitRiskReceipt::read(&path, circuit.sha256()).unwrap();
    let components = live::CombinedSeededRiskSelection {
        market: live::SeededMarketRiskReceiptSelection {
            receipt: &market_reopened,
            sha256: market.sha256(),
        },
        circuit: live::SeededCircuitRiskReceiptSelection {
            receipt: &circuit_reopened,
            sha256: circuit.sha256(),
        },
    };
    let combined = Box::pin(selection.inspect_combined_seeded_risk_receipt(
        store,
        url,
        instances(),
        evidence(),
        components,
    ))
    .await
    .unwrap();
    let path = dir.join("chain-combined.json");
    combined.write_new(&path).unwrap();
    let combined_reopened =
        live::CombinedSeededRiskReceipt::read(&path, combined.sha256()).unwrap();
    let selected = live::RemainingSeededRiskSelection {
        combined: live::CombinedSeededRiskReceiptSelection {
            receipt: &combined_reopened,
            sha256: combined.sha256(),
        },
        components,
    };
    let remaining = Box::pin(selection.inspect_remaining_seeded_risk_receipt(
        store,
        url,
        instances(),
        evidence(),
        selected,
    ))
    .await
    .unwrap();
    let path = dir.join("chain-remaining.json");
    remaining.write_new(&path).unwrap();
    let remaining_reopened =
        live::RemainingSeededRiskReceipt::read(&path, remaining.sha256()).unwrap();
    let mut run = live::SeededRiskSuccessorRun {
        selection,
        store,
        ems_postgres_url: url,
        strategies: instances(),
        evidence: evidence(),
        selected,
        remaining: live::RemainingSeededRiskReceiptSelection {
            receipt: &remaining_reopened,
            sha256: remaining.sha256(),
        },
    };
    match chain {
        SeededChain::First => {
            for case in [
                SeededChainCase::Actual,
                SeededChainCase::ProjectedOpening,
                SeededChainCase::ReusedTrade,
                SeededChainCase::AlteredHistory,
                SeededChainCase::AlteredPrehistory,
            ] {
                run_execution_progression(
                    true,
                    Some(SuccessorCoverage::BaseFee),
                    None,
                    true,
                    false,
                    SeededChain::Next(Box::new(SeededChainPrior {
                        run: reborrow_seeded_run(&mut run),
                        captured: retained.0,
                        history_start: retained.1,
                        case,
                        ancestor: None,
                    })),
                )
                .await;
            }
        }
        SeededChain::Next(mut prior) => {
            if let Some(mut ancestor) = prior.ancestor.take() {
                Box::pin(verify_seeded_sequence(
                    &mut ancestor,
                    &mut prior.run,
                    &mut run,
                    dir,
                    prior.case,
                ))
                .await;
                return;
            }
            let prior_sha = prior.run.remaining.sha256.to_owned();
            let prior_risk = prior.run.selected.combined.receipt.projection();
            let next_risk = run.selected.combined.receipt.projection();
            let result = Box::pin(live::inspect_seeded_risk_successor(
                reborrow_seeded_run(&mut prior.run),
                reborrow_seeded_run(&mut run),
            ))
            .await;
            if prior.case != SeededChainCase::Actual {
                assert!(
                    Box::pin(live::inspect_seeded_risk_successor_receipt(
                        reborrow_seeded_run(&mut prior.run),
                        reborrow_seeded_run(&mut run),
                    ))
                    .await
                    .is_err()
                );
            }
            match prior.case {
                SeededChainCase::ProjectedOpening => {
                    assert!(
                        matches!(
                            result,
                            Err(live::SuccessorInspectionError::Link(
                                live::SuccessorContinuityError::RiskState
                            ))
                        ),
                        "{result:?}"
                    );
                    return;
                }
                SeededChainCase::ReusedTrade => {
                    assert!(
                        matches!(
                            result,
                            Err(live::SuccessorInspectionError::Link(
                                live::SuccessorContinuityError::ExecutionOverlap
                            ))
                        ),
                        "{result:?}"
                    );
                    return;
                }
                SeededChainCase::AlteredHistory | SeededChainCase::AlteredPrehistory => {
                    assert!(
                        matches!(
                            result,
                            Err(live::SuccessorInspectionError::Link(
                                live::SuccessorContinuityError::OpeningHistory
                            ))
                        ),
                        "{result:?}"
                    );
                    return;
                }
                SeededChainCase::Actual => (),
                SeededChainCase::NonadjacentTrade
                | SeededChainCase::NonadjacentHistory
                | SeededChainCase::NonadjacentPrehistory => {
                    unreachable!()
                }
            }
            let linked = result.unwrap();
            // A different independently selected outer digest cannot qualify.
            let wrong = "0".repeat(64);
            let mut bad = reborrow_seeded_run(&mut run);
            bad.remaining.sha256 = &wrong;
            assert!(
                Box::pin(live::inspect_seeded_risk_successor(
                    reborrow_seeded_run(&mut prior.run),
                    bad
                ))
                .await
                .is_err()
            );
            assert_eq!(
                linked,
                Box::pin(live::inspect_seeded_risk_successor(
                    reborrow_seeded_run(&mut prior.run),
                    reborrow_seeded_run(&mut run),
                ))
                .await
                .unwrap()
            );
            assert!(
                Box::pin(live::inspect_seeded_risk_successor(
                    reborrow_seeded_run(&mut run),
                    reborrow_seeded_run(&mut prior.run),
                ))
                .await
                .is_err()
            );
            Box::pin(verify_seeded_successor_receipt(
                &mut prior.run,
                &mut run,
                dir,
            ))
            .await;
            assert_eq!(
                linked.opening_history_overlap.prior_boundary,
                prior_risk.boundary
            );
            let agreement = linked.opening_history_agreement.as_ref().unwrap();
            assert_eq!(agreement.count, 2);
            assert_eq!(
                agreement.earlier_opening_mark_sha256,
                prior_risk.opening_mark_sha256
            );
            assert_eq!(
                agreement.later_opening_mark_sha256,
                next_risk.opening_mark_sha256
            );
            assert_eq!(linked.opening_history_overlap.count, 5);
            assert_eq!(
                linked.opening_history_overlap.opening_mark_sha256,
                next_risk.opening_mark_sha256
            );
            assert_eq!(linked.prior_remaining_sha256, prior_sha);
            assert_eq!(linked.next_remaining_sha256, remaining.sha256());
            assert_eq!(linked.prior, prior_risk);
            assert_eq!(linked.next, next_risk);
            assert_eq!(
                linked.prior_closing.registered_risk,
                linked.next_opening.registered_risk
            );
            assert_eq!(
                linked.prior_closing.market_monitor,
                linked.next_opening.market_monitor
            );
            assert_eq!(linked.prior.boundary.checkpoint, linked.next.predecessor);
            assert_ne!(
                linked.prior.market.projected,
                linked.prior.market.actual_closing
            );
            assert_ne!(
                linked.next.market.projected,
                linked.next.market.actual_closing
            );
            assert_eq!(remaining.qualification().acceptances.len(), 2);
            assert!(matches!(&remaining.qualification().actual_slots[0].closing,
                apexes_risk::RegisteredRiskState::Limits(s) if s.trade_count==4 && s.traded_volume==dec!(4.002)));
            let link = Box::pin(live::inspect_seeded_risk_successor_receipt(
                reborrow_seeded_run(&mut prior.run),
                reborrow_seeded_run(&mut run),
            ))
            .await
            .unwrap();
            let path = dir.join("sequence-first-link.json");
            link.write_new(&path).unwrap();
            let reopened = live::SeededRiskSuccessorReceipt::read(&path, link.sha256()).unwrap();
            for case in [
                SeededChainCase::Actual,
                SeededChainCase::NonadjacentTrade,
                SeededChainCase::NonadjacentHistory,
                SeededChainCase::NonadjacentPrehistory,
            ] {
                run_execution_progression(
                    true,
                    Some(SuccessorCoverage::BaseFee),
                    None,
                    true,
                    false,
                    SeededChain::Next(Box::new(SeededChainPrior {
                        run: reborrow_seeded_run(&mut run),
                        captured: retained.0,
                        history_start: retained.1,
                        case,
                        ancestor: Some(Box::new(SeededSequenceAncestor {
                            run: reborrow_seeded_run(&mut prior.run),
                            captured: prior.captured,
                            link: live::SeededRiskSuccessorReceiptSelection {
                                receipt: &reopened,
                                sha256: link.sha256(),
                            },
                        })),
                    })),
                )
                .await;
            }
        }
        SeededChain::Single => unreachable!(),
    }
}

fn sequence_run<'a>(
    run: &'a mut apexes_live_trading::SeededRiskSuccessorRun<'_, Probe>,
) -> apexes_live_trading::SeededRiskSequenceRun<'a> {
    apexes_live_trading::SeededRiskSequenceRun {
        selection: run.selection,
        store: &mut *run.store,
        ems_postgres_url: run.ems_postgres_url,
        evidence: run.evidence,
        selected: run.selected,
        remaining: run.remaining,
    }
}

async fn verify_seeded_sequence(
    ancestor: &mut SeededSequenceAncestor<'_>,
    middle: &mut apexes_live_trading::SeededRiskSuccessorRun<'_, Probe>,
    last: &mut apexes_live_trading::SeededRiskSuccessorRun<'_, Probe>,
    dir: &std::path::Path,
    case: SeededChainCase,
) {
    use apexes_live_trading as live;
    let result = Box::pin(live::inspect_seeded_risk_successor_receipt(
        reborrow_seeded_run(middle),
        reborrow_seeded_run(last),
    ))
    .await;
    // The first capture is now also covered by the middle opening
    // history, so the stricter adjacent gate detects this earlier.
    if case == SeededChainCase::NonadjacentHistory {
        assert!(
            matches!(
                result,
                Err(live::SuccessorInspectionError::Link(
                    live::SuccessorContinuityError::OpeningHistory
                ))
            ),
            "{result:?}"
        );
        return;
    }
    let link = result.unwrap();
    let path = dir.join("sequence-second-link.json");
    link.write_new(&path).unwrap();
    let reopened = live::SeededRiskSuccessorReceipt::read(&path, link.sha256()).unwrap();
    let links = [
        ancestor.link,
        live::SeededRiskSuccessorReceiptSelection {
            receipt: &reopened,
            sha256: link.sha256(),
        },
    ];
    let expected = [
        ancestor.run.selected.combined.receipt.projection(),
        middle.selected.combined.receipt.projection(),
        last.selected.combined.receipt.projection(),
    ];
    let remaining = [
        ancestor.run.remaining.sha256.to_owned(),
        middle.remaining.sha256.to_owned(),
        last.remaining.sha256.to_owned(),
    ];
    let mut runs = [
        sequence_run(&mut ancestor.run),
        sequence_run(middle),
        sequence_run(last),
    ];
    let instances = |_| {
        (
            (Probe::new(0), Probe::new(0)),
            (Probe::new(0), Probe::new(0)),
        )
    };
    let result = Box::pin(live::inspect_seeded_risk_sequence(
        &mut runs, &links, instances,
    ))
    .await;
    if case == SeededChainCase::NonadjacentTrade {
        assert!(
            matches!(
                result,
                Err(live::SuccessorInspectionError::Link(
                    live::SuccessorContinuityError::ExecutionOverlap
                ))
            ),
            "{result:?}"
        );
        assert!(matches!(
            Box::pin(live::inspect_seeded_risk_sequence_receipt(
                &mut runs, &links, instances
            ))
            .await,
            Err(live::SuccessorInspectionError::Link(
                live::SuccessorContinuityError::ExecutionOverlap
            ))
        ));
        return;
    }
    if case == SeededChainCase::NonadjacentPrehistory {
        assert!(
            matches!(
                result,
                Err(live::SuccessorInspectionError::Link(
                    live::SuccessorContinuityError::OpeningHistory
                ))
            ),
            "{result:?}"
        );
        assert!(matches!(
            Box::pin(live::inspect_seeded_risk_sequence_receipt(
                &mut runs, &links, instances
            ))
            .await,
            Err(live::SuccessorInspectionError::Link(
                live::SuccessorContinuityError::OpeningHistory
            ))
        ));
        return;
    }
    let qualified = result.unwrap();
    assert_eq!(qualified.opening_history_agreements.len(), 3);
    for (row, (older, later, count)) in
        qualified
            .opening_history_agreements
            .iter()
            .zip([(0, 1, 2), (0, 2, 3), (1, 2, 7)])
    {
        assert_eq!(row.count, count);
        assert_eq!(
            row.earlier_opening_mark_sha256,
            expected[older].opening_mark_sha256
        );
        assert_eq!(
            row.later_opening_mark_sha256,
            expected[later].opening_mark_sha256
        );
        assert_eq!(
            row.earlier_execution_sha256,
            expected[older].circuit.execution_sha256
        );
        assert_eq!(
            row.later_execution_sha256,
            expected[later].circuit.execution_sha256
        );
        assert_eq!(row.through, expected[older].predecessor.cursor);
        assert_eq!(row.observations_sha256.len(), 64);
    }
    assert_eq!(qualified.opening_history_overlaps.len(), 3);
    for (row, (older, later)) in
        qualified
            .opening_history_overlaps
            .iter()
            .zip([(0, 1), (0, 2), (1, 2)])
    {
        assert_eq!(row.prior_boundary, expected[older].boundary);
        assert_eq!(row.predecessor, expected[older].predecessor.cursor);
        assert_eq!(row.through, expected[older].boundary.checkpoint.cursor);
        assert_eq!(row.count, 5);
        assert_eq!(row.opening_mark_sha256, expected[later].opening_mark_sha256);
        assert_eq!(
            row.execution_sha256,
            expected[later].circuit.execution_sha256
        );
        assert_eq!(row.observations_sha256.len(), 64);
    }
    assert_eq!(
        qualified.opening_history_overlaps[0].observations_sha256,
        qualified.opening_history_overlaps[1].observations_sha256
    );

    Box::pin(verify_seeded_sequence_receipt(
        &mut runs, &links, dir, &qualified,
    ))
    .await;

    assert_eq!(qualified.runs, expected);
    assert_eq!(qualified.remaining_sha256s, remaining);
    assert_eq!(
        qualified.successor_sha256s,
        [links[0].sha256, links[1].sha256]
    );
    assert_eq!(
        qualified,
        Box::pin(live::inspect_seeded_risk_sequence(
            &mut runs, &links, instances
        ))
        .await
        .unwrap()
    );
    let wrong = "0".repeat(64);
    for bad in [
        [links[1], links[0]],
        [links[0], links[0]],
        [
            links[0],
            live::SeededRiskSuccessorReceiptSelection {
                sha256: &wrong,
                ..links[1]
            },
        ],
    ] {
        assert!(
            Box::pin(live::inspect_seeded_risk_sequence(
                &mut runs, &bad, instances
            ))
            .await
            .is_err()
        );
    }
    assert!(
        Box::pin(live::inspect_seeded_risk_sequence(
            &mut runs,
            &links[..1],
            instances
        ))
        .await
        .is_err()
    );
    assert!(
        Box::pin(live::inspect_seeded_risk_sequence(
            &mut runs[..2],
            &links[..1],
            instances
        ))
        .await
        .is_err()
    );
    // A canonical resealed link can be locally well-formed yet refer
    // to a different middle witness. Refuse before replaying any run.
    {
        use sha2::{Digest, Sha256};
        let bytes = std::fs::read_to_string(&path).unwrap();
        let body = bytes
            .strip_prefix("{\"body\":")
            .unwrap()
            .rsplit_once(",\"sha256\":")
            .unwrap()
            .0;
        let changed = body.replace(&remaining[1], &"f".repeat(64));
        assert_ne!(changed, body);
        let mut hash = Sha256::new();
        hash.update(b"apexes-seeded-risk-successor-v1:");
        hash.update(changed.as_bytes());
        let digest = format!("{:x}", hash.finalize());
        let path = dir.join("sequence-substituted-middle.json");
        std::fs::write(
            &path,
            format!("{{\"body\":{changed},\"sha256\":\"{digest}\"}}"),
        )
        .unwrap();
        let forged = live::SeededRiskSuccessorReceipt::read(&path, &digest).unwrap();
        let bad = [
            links[0],
            live::SeededRiskSuccessorReceiptSelection {
                receipt: &forged,
                sha256: &digest,
            },
        ];
        let mut calls = 0;
        assert!(
            Box::pin(live::inspect_seeded_risk_sequence(&mut runs, &bad, |i| {
                calls += 1;
                instances(i)
            }))
            .await
            .is_err()
        );
        assert_eq!(calls, 0);
    }
    runs.swap(0, 1);
    assert!(
        Box::pin(live::inspect_seeded_risk_sequence(
            &mut runs, &links, instances
        ))
        .await
        .is_err()
    );
    runs.swap(0, 1);
    assert!(
        matches!(&runs[2].remaining.receipt.qualification().actual_slots[0].closing,
        apexes_risk::RegisteredRiskState::Limits(s) if s.trade_count==6 && s.traded_volume==dec!(6.003))
    );
    assert!(
        qualified
            .runs
            .iter()
            .all(|r| r.market.projected != r.market.actual_closing)
    );
}

async fn verify_seeded_sequence_receipt(
    runs: &mut [apexes_live_trading::SeededRiskSequenceRun<'_>],
    links: &[apexes_live_trading::SeededRiskSuccessorReceiptSelection<'_>],
    dir: &std::path::Path,
    qualified: &apexes_live_trading::SeededRiskSequenceQualification,
) {
    use apexes_live_trading as live;
    use sha2::{Digest, Sha256};
    let instances = |_| {
        (
            (Probe::new(0), Probe::new(0)),
            (Probe::new(0), Probe::new(0)),
        )
    };
    let receipt = Box::pin(live::inspect_seeded_risk_sequence_receipt(
        runs, links, instances,
    ))
    .await
    .unwrap();
    assert_eq!(
        receipt.boundaries().collect::<Vec<_>>(),
        runs.iter()
            .map(|r| r.selection.receipt())
            .collect::<Vec<_>>()
    );
    assert_eq!(
        receipt.execution_identities(),
        qualified.execution_identities
    );
    assert_eq!(
        receipt
            .successor_receipts()
            .iter()
            .map(|r| r.sha256())
            .collect::<Vec<_>>(),
        qualified.successor_sha256s
    );
    assert!(
        receipt
            .execution_identities()
            .iter()
            .all(|r| r.order_count == 2
                && r.exchange_order_count == 2
                && r.trade_count == 2
                && r.fill_count == 2)
    );
    let path = dir.join("seeded-risk-sequence.json");
    receipt.write_new(&path).unwrap();
    assert!(receipt.write_new(&path).is_err());
    assert!(live::SeededRiskSequenceReceipt::read(&path, &"0".repeat(64)).is_err());
    let reopened = live::SeededRiskSequenceReceipt::read(&path, receipt.sha256()).unwrap();
    assert_eq!(reopened, receipt);
    let selected = live::SeededRiskSequenceReceiptSelection {
        receipt: &reopened,
        sha256: receipt.sha256(),
    };
    Box::pin(verify_opening_history_sequence_receipt(
        runs,
        links,
        selected,
        dir,
        &qualified.opening_history_overlaps,
    ))
    .await;
    Box::pin(live::requalify_seeded_risk_sequence_receipt(
        runs, links, instances, selected,
    ))
    .await
    .unwrap();
    assert!(
        Box::pin(live::requalify_seeded_risk_sequence_receipt(
            runs,
            links,
            instances,
            live::SeededRiskSequenceReceiptSelection {
                sha256: &"0".repeat(64),
                ..selected
            }
        ))
        .await
        .is_err()
    );
    assert!(
        Box::pin(live::requalify_seeded_risk_sequence_receipt(
            runs,
            &links[..1],
            instances,
            selected
        ))
        .await
        .is_err()
    );
    let bytes = std::fs::read_to_string(&path).unwrap();
    let body = bytes
        .strip_prefix("{\"body\":")
        .unwrap()
        .rsplit_once(",\"sha256\":")
        .unwrap()
        .0;
    let reseal = |changed: &str, name: &str| {
        assert_ne!(changed, body);
        let mut hash = Sha256::new();
        hash.update(b"apexes-seeded-risk-sequence-v1:");
        hash.update(changed.as_bytes());
        let digest = format!("{:x}", hash.finalize());
        let path = dir.join(format!("{name}.json"));
        std::fs::write(
            &path,
            format!("{{\"body\":{changed},\"sha256\":\"{digest}\"}}"),
        )
        .unwrap();
        (path, digest)
    };
    let identities = receipt.execution_identities();
    let original_ids = serde_json::to_string(identities).unwrap();
    let original_links = serde_json::to_string(receipt.successor_receipts()).unwrap();
    let change_ids = |rows: &[live::SeededRunExecutionIdentity]| {
        body.replace(
            &format!("\"execution_identities\":{original_ids}"),
            &format!(
                "\"execution_identities\":{}",
                serde_json::to_string(rows).unwrap()
            ),
        )
    };
    let change_links = |rows: &[live::SeededRiskSuccessorReceipt]| {
        body.replace(
            &format!("\"links\":{original_links}"),
            &format!("\"links\":{}", serde_json::to_string(rows).unwrap()),
        )
    };
    let mut invalid = identities.to_vec();
    invalid[1].fill_count += 1;
    let (path, digest) = reseal(&change_ids(&invalid), "sequence-invalid-fill-count");
    assert!(live::SeededRiskSequenceReceipt::read(&path, &digest).is_err());
    let mut invalid = identities.to_vec();
    invalid[2].sha256 = invalid[0].sha256.clone();
    let (path, digest) = reseal(
        &change_ids(&invalid),
        "sequence-repeated-execution-commitment",
    );
    assert!(live::SeededRiskSequenceReceipt::read(&path, &digest).is_err());
    let (path, digest) = reseal(&change_ids(&identities[..2]), "sequence-missing-identities");
    assert!(live::SeededRiskSequenceReceipt::read(&path, &digest).is_err());
    let mut invalid = receipt.successor_receipts().to_vec();
    invalid.swap(0, 1);
    let (path, digest) = reseal(&change_links(&invalid), "sequence-reordered-links");
    assert!(live::SeededRiskSequenceReceipt::read(&path, &digest).is_err());
    invalid[0] = invalid[1].clone();
    let (path, digest) = reseal(&change_links(&invalid), "sequence-duplicated-links");
    assert!(live::SeededRiskSequenceReceipt::read(&path, &digest).is_err());
    // A syntactically valid commitment is not proof of the identity set.
    let mut invalid = identities.to_vec();
    invalid[1].sha256 = "f".repeat(64);
    let (path, digest) = reseal(&change_ids(&invalid), "sequence-false-execution-commitment");
    let forged = live::SeededRiskSequenceReceipt::read(&path, &digest).unwrap();
    assert!(live::SeededRiskSequenceReceipt::read(&path, receipt.sha256()).is_err());
    assert!(
        Box::pin(live::requalify_seeded_risk_sequence_receipt(
            runs,
            links,
            instances,
            live::SeededRiskSequenceReceiptSelection {
                receipt: &forged,
                sha256: &digest
            }
        ))
        .await
        .is_err()
    );
    let path = dir.join("sequence-noncanonical.json");
    std::fs::write(&path, format!("{bytes}\n")).unwrap();
    assert!(live::SeededRiskSequenceReceipt::read(&path, receipt.sha256()).is_err());
    let path = dir.join("sequence-oversized.json");
    std::fs::File::create(&path)
        .unwrap()
        .set_len(2 * 1024 * 1024 + 1)
        .unwrap();
    assert!(live::SeededRiskSequenceReceipt::read(&path, receipt.sha256()).is_err());
    assert_eq!(
        receipt,
        Box::pin(live::inspect_seeded_risk_sequence_receipt(
            runs, links, instances
        ))
        .await
        .unwrap()
    );
}

async fn verify_history_agreement_successor(
    prior: &mut apexes_live_trading::SeededRiskSuccessorRun<'_, Probe>,
    next: &mut apexes_live_trading::SeededRiskSuccessorRun<'_, Probe>,
    source: apexes_live_trading::SeededRiskSuccessorReceiptSelection<'_>,
    overlap: apexes_live_trading::OpeningHistoryOverlapReceiptSelection<'_>,
    dir: &std::path::Path,
) {
    use apexes_live_trading as live;
    let receipt = Box::pin(live::inspect_opening_history_successor_agreement_receipt(
        reborrow_seeded_run(prior),
        reborrow_seeded_run(next),
        source,
        overlap,
    ))
    .await
    .unwrap();
    assert_eq!(receipt.source_sha256(), overlap.sha256);
    assert_eq!(receipt.agreements().len(), 1);
    assert_eq!(receipt.agreements()[0].count, 2);
    assert_eq!(
        receipt.agreements()[0].through,
        prior
            .selected
            .combined
            .receipt
            .projection()
            .predecessor
            .cursor
    );
    let path = dir.join("history-agreement-successor.json");
    receipt.write_new(&path).unwrap();
    assert!(receipt.write_new(&path).is_err());
    let reopened = live::OpeningHistoryAgreementReceipt::read(&path, receipt.sha256()).unwrap();
    assert_eq!(receipt, reopened);
    let selected = live::OpeningHistoryAgreementReceiptSelection {
        receipt: &reopened,
        sha256: receipt.sha256(),
    };
    {
        let a = prior
            .selection
            .inspect_durable_capture(prior.store, prior.ems_postgres_url)
            .await
            .unwrap();
        let b = next
            .selection
            .inspect_durable_capture(next.store, next.ems_postgres_url)
            .await
            .unwrap();
        let mut records = prior.evidence.seed.records.to_vec();
        records.extend(a.records);
        records.extend(b.records);
        let depth_start = records.last().unwrap().cursor;
        let source_events = reference_depth_events(depth_start.observed_at);
        for (i, event) in source_events.iter().cloned().enumerate() {
            let MarketEvent::Depth(d) = &event else {
                unreachable!()
            };
            records.push(CompletedObservation {
                cursor: StateCursor {
                    ordinal: depth_start.ordinal + i as u64 + 1,
                    observed_at: d.timestamp,
                },
                event,
            });
        }
        let scope = prior
            .evidence
            .transition
            .instruments
            .iter()
            .map(|i| (i.venue, i.symbol.clone()))
            .collect::<Vec<_>>();
        let start = StateCursor {
            ordinal: 7,
            observed_at: records[0].cursor.observed_at - chrono::TimeDelta::seconds(50),
        };
        let reference = build_reference_history(
            OWNER_SHA256,
            &scope,
            start,
            ObservationClock::SourceAvailability,
            &records,
        );
        let selected = live::ReferenceSuccessorSelection {
            source,
            overlap,
            agreement: selected,
        };
        let qualified = Box::pin(live::inspect_reference_observation_successor(
            reborrow_seeded_run(prior),
            reborrow_seeded_run(next),
            selected,
            live::ReferenceObservationSelection {
                receipt: &reference,
                sha256: reference.sha256(),
                records: &records,
            },
        ))
        .await
        .unwrap();
        assert_eq!(qualified.distinct_covered_observations, 13);
        assert_eq!(qualified.reference_only.len(), 1);
        assert_eq!(qualified.reference_only[0].count, 2);
        assert_eq!(qualified.runs.len(), 2);
        let evidence = live::ReferenceObservationSelection {
            receipt: &reference,
            sha256: reference.sha256(),
            records: &records,
        };
        let sealed = Box::pin(live::inspect_reference_successor_coverage_receipt(
            reborrow_seeded_run(prior),
            reborrow_seeded_run(next),
            selected,
            evidence,
        ))
        .await
        .unwrap();
        assert_eq!(sealed.qualification(), &qualified);
        let path = dir.join("reference-coverage-successor.json");
        sealed.write_new(&path).unwrap();
        assert!(sealed.write_new(&path).is_err());
        let reopened = live::ReferenceCoverageReceipt::read(&path, sealed.sha256()).unwrap();
        assert_eq!(sealed, reopened);
        Box::pin(live::requalify_reference_successor_coverage_receipt(
            reborrow_seeded_run(prior),
            reborrow_seeded_run(next),
            selected,
            evidence,
            live::ReferenceCoverageReceiptSelection {
                receipt: &reopened,
                sha256: sealed.sha256(),
            },
        ))
        .await
        .unwrap();
        let (journal, manifest, journal_sha, manifest_sha) =
            source_fixture(&reference_depth_events(depth_start.observed_at));
        let sources = [live::DepthSourceSelection {
            journal: &journal,
            journal_sha256: &journal_sha,
            manifest: &manifest,
            manifest_sha256: &manifest_sha,
            source_id: &manifest.definition.source_id,
            events: &source_events,
        }];
        let depth = live::ReferenceDepthSourceSelection {
            reference: evidence,
            coverage: live::ReferenceCoverageReceiptSelection {
                receipt: &reopened,
                sha256: sealed.sha256(),
            },
            sources: &sources,
        };
        let receipt = Box::pin(live::inspect_reference_successor_depth_source_receipt(
            reborrow_seeded_run(prior),
            reborrow_seeded_run(next),
            selected,
            depth,
        ))
        .await
        .unwrap();
        assert_eq!(
            receipt
                .qualification()
                .ranges
                .iter()
                .map(|r| (r.kind, r.count))
                .collect::<Vec<_>>(),
            vec![
                (live::SourceRangeKind::CoveredUnsupported, 13),
                (live::SourceRangeKind::ReferenceOnlyDepth, 2)
            ]
        );
        let path = dir.join("reference-depth-source-successor.json");
        receipt.write_new(&path).unwrap();
        assert!(receipt.write_new(&path).is_err());
        let reopened = live::ReferenceDepthSourceReceipt::read(&path, receipt.sha256()).unwrap();
        assert_eq!(receipt, reopened);
        Box::pin(live::requalify_reference_successor_depth_source_receipt(
            reborrow_seeded_run(prior),
            reborrow_seeded_run(next),
            selected,
            depth,
            live::ReferenceDepthSourceReceiptSelection {
                receipt: &reopened,
                sha256: receipt.sha256(),
            },
        ))
        .await
        .unwrap();
    }
    Box::pin(live::requalify_opening_history_successor_agreement_receipt(
        reborrow_seeded_run(prior),
        reborrow_seeded_run(next),
        source,
        overlap,
        selected,
    ))
    .await
    .unwrap();
    assert!(
        Box::pin(live::requalify_opening_history_successor_agreement_receipt(
            reborrow_seeded_run(prior),
            reborrow_seeded_run(next),
            source,
            live::OpeningHistoryOverlapReceiptSelection {
                sha256: &"0".repeat(64),
                ..overlap
            },
            selected,
        ))
        .await
        .is_err()
    );
}

fn build_reference_history(
    owner: &str,
    scope: &[(Venue, String)],
    start: StateCursor,
    clock: ObservationClock,
    records: &[CompletedObservation],
) -> apexes_live_trading::ReferenceObservationReceipt {
    let history =
        ObservationReceipt::build(start, records.last().unwrap().cursor, clock, scope, records)
            .unwrap();
    apexes_live_trading::ReferenceObservationReceipt::new(owner.into(), scope, history, records)
        .unwrap()
}

async fn verify_reference_history_sequence(
    runs: &mut [apexes_live_trading::SeededRiskSequenceRun<'_>],
    links: &[apexes_live_trading::SeededRiskSuccessorReceiptSelection<'_>],
    selected: apexes_live_trading::ReferenceSequenceSelection<'_>,
    dir: &std::path::Path,
) {
    use apexes_live_trading as live;
    let instances = |_| {
        (
            (Probe::new(0), Probe::new(0)),
            (Probe::new(0), Probe::new(0)),
        )
    };
    let mut records = runs[0].evidence.seed.records.to_vec();
    let start = StateCursor {
        ordinal: 7,
        observed_at: records[0].cursor.observed_at - chrono::TimeDelta::seconds(50),
    };
    let scope = runs[0]
        .evidence
        .transition
        .instruments
        .iter()
        .map(|i| (i.venue, i.symbol.clone()))
        .collect::<Vec<_>>();
    let mut original_captures = Vec::new();
    for run in runs.iter_mut() {
        let capture = run
            .selection
            .inspect_durable_capture(run.store, run.ems_postgres_url)
            .await
            .unwrap();
        original_captures.push(capture.receipt);
        records.extend(capture.records);
    }
    let through = records.last().unwrap().cursor;
    let mut extra = records.last().unwrap().clone();
    extra.cursor.ordinal += 1;
    extra.cursor.observed_at += chrono::TimeDelta::seconds(1);
    extra.event = MarketEvent::MarkPrice(apexes_core::MarkPriceUpdate {
        symbol: "BTCUSDT".into(),
        venue: Venue::Binance,
        mark_price: dec!(110),
        timestamp: extra.cursor.observed_at,
        funding: None,
    });
    records.push(extra);
    let depth_start = records.last().unwrap().cursor;
    for (i, event) in reference_depth_events(depth_start.observed_at)
        .into_iter()
        .enumerate()
    {
        let MarketEvent::Depth(d) = &event else {
            unreachable!()
        };
        records.push(CompletedObservation {
            cursor: StateCursor {
                ordinal: depth_start.ordinal + i as u64 + 1,
                observed_at: d.timestamp,
            },
            event,
        });
    }

    let reference = build_reference_history(
        OWNER_SHA256,
        &scope,
        start,
        ObservationClock::SourceAvailability,
        &records,
    );
    let path = dir.join("independent-reference-history.json");
    reference.write_new(&path).unwrap();
    assert!(reference.write_new(&path).is_err());
    assert!(live::ReferenceObservationReceipt::read(&path, &"0".repeat(64)).is_err());
    let reopened = live::ReferenceObservationReceipt::read(&path, reference.sha256()).unwrap();
    assert_eq!(reference, reopened);
    let evidence = live::ReferenceObservationSelection {
        receipt: &reopened,
        sha256: reference.sha256(),
        records: &records,
    };
    let qualified = Box::pin(live::inspect_reference_observation_sequence(
        runs, links, instances, selected, evidence,
    ))
    .await
    .unwrap();
    assert_eq!(qualified.agreement_sha256, selected.agreement.sha256);
    assert_eq!(qualified.reference_sha256, reference.sha256());
    assert_eq!(qualified.distinct_covered_observations, 18);
    assert_eq!(
        qualified.reference_only,
        vec![live::ReferenceOnlyRange {
            predecessor: through,
            through: records.last().unwrap().cursor,
            count: 3
        }]
    );
    assert_eq!(
        qualified
            .runs
            .iter()
            .map(|r| r.capture.clone())
            .collect::<Vec<_>>(),
        original_captures
    );
    assert_eq!(
        qualified
            .runs
            .iter()
            .map(|r| r.opening.count)
            .collect::<Vec<_>>(),
        vec![3, 7, 13]
    );
    assert!(
        Box::pin(live::inspect_reference_observation_sequence(
            runs,
            links,
            instances,
            selected,
            live::ReferenceObservationSelection {
                sha256: &"0".repeat(64),
                ..evidence
            }
        ))
        .await
        .is_err()
    );
    Box::pin(verify_reference_coverage_sequence(
        runs, links, selected, evidence, &qualified, dir,
    ))
    .await;
    let mut changed = records.clone();
    let MarketEvent::MarkPrice(mark) = &mut changed[0].event else {
        panic!("obsolete mark expected")
    };
    mark.mark_price = dec!(98);
    let mut changed_capture = records.clone();
    let MarketEvent::Trade(trade) = &mut changed_capture[3].event else {
        panic!("retained trade expected")
    };
    trade.quantity += dec!(1);
    let mut wrong_scope = scope.clone();
    wrong_scope.push((Venue::Binance, "ETHUSDT".into()));
    for (owner, scope, start, clock, rows) in [
        (
            OWNER_SHA256,
            scope.as_slice(),
            start,
            ObservationClock::SourceAvailability,
            changed.as_slice(),
        ),
        (
            OWNER_SHA256,
            scope.as_slice(),
            start,
            ObservationClock::SourceAvailability,
            changed_capture.as_slice(),
        ),
        (
            OWNER_SHA256,
            scope.as_slice(),
            records[0].cursor,
            ObservationClock::SourceAvailability,
            &records[1..],
        ),
        (
            OWNER_SHA256,
            scope.as_slice(),
            start,
            ObservationClock::SourceAvailability,
            &records[..records.len() - 4],
        ),
        (
            OWNER_SHA256,
            scope.as_slice(),
            start,
            ObservationClock::ConsumerUtc,
            records.as_slice(),
        ),
        (
            OWNER_SHA256,
            wrong_scope.as_slice(),
            start,
            ObservationClock::SourceAvailability,
            records.as_slice(),
        ),
        (
            "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
            scope.as_slice(),
            start,
            ObservationClock::SourceAvailability,
            records.as_slice(),
        ),
    ] {
        let alternate = build_reference_history(owner, scope, start, clock, rows);
        assert!(
            Box::pin(live::inspect_reference_observation_sequence(
                runs,
                links,
                instances,
                selected,
                live::ReferenceObservationSelection {
                    receipt: &alternate,
                    sha256: alternate.sha256(),
                    records: rows
                },
            ))
            .await
            .is_err()
        );
    }
    assert_eq!(
        qualified,
        Box::pin(live::inspect_reference_observation_sequence(
            runs, links, instances, selected, evidence
        ))
        .await
        .unwrap()
    );
}

fn reference_depth_events(at: chrono::DateTime<chrono::Utc>) -> Vec<MarketEvent> {
    use apexes_core::{DepthSourceRange, DepthUpdate, PriceLevel};
    vec![
        MarketEvent::Depth(DepthUpdate {
            source: None,
            asset_class: None,
            symbol: "BTCUSDT".into(),
            venue: Venue::Binance,
            bids: vec![PriceLevel {
                price: dec!(109),
                quantity: dec!(1),
            }],
            asks: vec![PriceLevel {
                price: dec!(111),
                quantity: dec!(2),
            }],
            sequence: Some(100),
            source_range: None,
            is_snapshot: true,
            timestamp: at + chrono::TimeDelta::seconds(1),
        }),
        MarketEvent::Depth(DepthUpdate {
            source: None,
            asset_class: None,
            symbol: "BTCUSDT".into(),
            venue: Venue::Binance,
            bids: vec![PriceLevel {
                price: dec!(109),
                quantity: dec!(3),
            }],
            asks: vec![],
            sequence: Some(101),
            source_range: Some(DepthSourceRange {
                first: 101,
                last: 101,
                previous_final: None,
            }),
            is_snapshot: false,
            timestamp: at + chrono::TimeDelta::seconds(2),
        }),
    ]
}

fn source_fixture(
    events: &[MarketEvent],
) -> (
    apexes_backtest::collector_receipts::CollectorEvidence,
    apexes_backtest::historical_dataset::DatasetManifest,
    String,
    String,
) {
    use apexes_backtest::{
        collector_receipts::CollectorEvidence,
        historical_dataset::{DatasetDefinition, DatasetStream, StreamKind, seal_dataset},
    };
    use sha2::{Digest, Sha256};
    let run_id = "12345678-1234-4234-8234-123456789abc";
    let id = format!("binance-raw:spot:{run_id}");
    let MarketEvent::Depth(first) = &events[0] else {
        unreachable!()
    };
    let MarketEvent::Depth(last) = events.last().unwrap() else {
        unreachable!()
    };
    let hash = format!("{:x}", Sha256::digest(serde_json::to_vec(events).unwrap()));
    let journal = format!(
        "{}\n{}\n{}\n{}\n",
        serde_json::json!({"kind":"header","schema_version":1,"run_id":run_id,"symbol":"BTCUSDT","market":"spot","started_at":first.timestamp-chrono::TimeDelta::seconds(1)}),
        serde_json::json!({"kind":"intent","batch_index":0,"expected_count":events.len(),"payload_sha256":hash,"invalidations":0}),
        serde_json::json!({"kind":"commit","batch_index":0}),
        serde_json::json!({"kind":"terminal","stopped":true,"reason":null,"committed_batches":1}),
    );
    let manifest = seal_dataset(
        DatasetDefinition {
            dataset_id: "reference-source-test".into(),
            version: "v1".into(),
            source_id: id,
            start_day: first.timestamp.date_naive(),
            end_day_exclusive: last.timestamp.date_naive().succ_opt().unwrap(),
            streams: vec![DatasetStream {
                venue: Venue::Binance,
                symbol: "BTCUSDT".into(),
                kind: StreamKind::Depth,
            }],
        },
        events,
    )
    .unwrap();
    let journal_sha = format!("{:x}", Sha256::digest(journal.as_bytes()));
    let manifest_sha = apexes_live_trading::depth_source_manifest_sha256(&manifest).unwrap();
    (
        CollectorEvidence { journal },
        manifest,
        journal_sha,
        manifest_sha,
    )
}

async fn verify_reference_depth_source_sequence(
    runs: &mut [apexes_live_trading::SeededRiskSequenceRun<'_>],
    links: &[apexes_live_trading::SeededRiskSuccessorReceiptSelection<'_>],
    original: apexes_live_trading::ReferenceSequenceSelection<'_>,
    reference: apexes_live_trading::ReferenceObservationSelection<'_>,
    coverage: apexes_live_trading::ReferenceCoverageReceiptSelection<'_>,
    dir: &std::path::Path,
) {
    use apexes_live_trading as live;
    let instances = |_| {
        (
            (Probe::new(0), Probe::new(0)),
            (Probe::new(0), Probe::new(0)),
        )
    };
    // Independently construct the mocked original collector export, not
    // from the reference's depth payloads.
    let start = reference.records[reference.records.len() - 3].cursor;
    let events = reference_depth_events(start.observed_at);
    let (journal, manifest, journal_sha, manifest_sha) = source_fixture(&events);
    let path = dir.join("reference-depth-original.jsonl");
    std::fs::write(&path, &journal.journal).unwrap();
    let retained = apexes_backtest::collector_receipts::CollectorEvidence {
        journal: std::fs::read_to_string(&path).unwrap(),
    };
    let selected = live::DepthSourceSelection {
        journal: &retained,
        journal_sha256: &journal_sha,
        manifest: &manifest,
        manifest_sha256: &manifest_sha,
        source_id: &manifest.definition.source_id,
        events: &events,
    };
    let qualified = Box::pin(live::inspect_reference_sequence_depth_sources(
        runs,
        links,
        instances,
        original,
        reference,
        coverage,
        &[selected],
    ))
    .await
    .unwrap();
    assert_eq!(qualified.coverage_sha256, coverage.sha256);
    assert_eq!(qualified.reference_sha256, reference.sha256);
    assert_eq!(qualified.sources.len(), 1);
    let source = &qualified.sources[0];
    assert!(
        !source.collector.independently_attested
            && !source.collector.upstream_completeness_verified
    );
    assert_eq!(source.matches.len(), 2);
    assert_eq!(source.matches[0].source_event_index, 0);
    assert_eq!(source.matches[1].sequence, Some(101));
    assert_eq!(
        qualified
            .ranges
            .iter()
            .map(|r| (r.kind, r.count))
            .collect::<Vec<_>>(),
        vec![
            (live::SourceRangeKind::CoveredUnsupported, 18),
            (live::SourceRangeKind::ReferenceOnlyUnsupported, 1),
            (live::SourceRangeKind::ReferenceOnlyDepth, 2),
        ]
    );
    Box::pin(verify_sealed_depth_source_sequence(
        runs,
        links,
        original,
        live::ReferenceDepthSourceSelection {
            reference,
            coverage,
            sources: &[selected],
        },
        &qualified,
        dir,
    ))
    .await;
    for sources in [
        vec![],
        vec![selected, selected],
        vec![live::DepthSourceSelection {
            journal_sha256: &"0".repeat(64),
            ..selected
        }],
        vec![live::DepthSourceSelection {
            manifest_sha256: &"0".repeat(64),
            ..selected
        }],
    ] {
        assert!(
            Box::pin(live::inspect_reference_sequence_depth_sources(
                runs, links, instances, original, reference, coverage, &sources
            ))
            .await
            .is_err()
        );
    }
    assert!(
        Box::pin(live::inspect_reference_sequence_depth_sources(
            runs,
            links,
            instances,
            original,
            reference,
            live::ReferenceCoverageReceiptSelection {
                sha256: &"0".repeat(64),
                ..coverage
            },
            &[selected]
        ))
        .await
        .is_err()
    );
    // Fully reseal an independently consistent alternative capture.
    let mut changed = events.clone();
    let MarketEvent::Depth(d) = &mut changed[1] else {
        unreachable!()
    };
    d.bids[0].quantity = dec!(4);
    let (j, m, jsha, msha) = source_fixture(&changed);
    assert!(
        Box::pin(live::inspect_reference_sequence_depth_sources(
            runs,
            links,
            instances,
            original,
            reference,
            coverage,
            &[live::DepthSourceSelection {
                journal: &j,
                journal_sha256: &jsha,
                manifest: &m,
                manifest_sha256: &msha,
                source_id: &m.definition.source_id,
                events: &changed
            }]
        ))
        .await
        .is_err()
    );
    assert_eq!(
        qualified,
        Box::pin(live::inspect_reference_sequence_depth_sources(
            runs,
            links,
            instances,
            original,
            reference,
            coverage,
            &[selected]
        ))
        .await
        .unwrap()
    );
}

async fn verify_sealed_depth_source_sequence(
    runs: &mut [apexes_live_trading::SeededRiskSequenceRun<'_>],
    links: &[apexes_live_trading::SeededRiskSuccessorReceiptSelection<'_>],
    original: apexes_live_trading::ReferenceSequenceSelection<'_>,
    source: apexes_live_trading::ReferenceDepthSourceSelection<'_>,
    expected: &apexes_live_trading::ReferenceSourceQualification,
    dir: &std::path::Path,
) {
    use apexes_live_trading as live;
    use sha2::{Digest, Sha256};
    let instances = |_| {
        (
            (Probe::new(0), Probe::new(0)),
            (Probe::new(0), Probe::new(0)),
        )
    };
    let receipt = Box::pin(live::inspect_reference_sequence_depth_source_receipt(
        runs, links, instances, original, source,
    ))
    .await
    .unwrap();
    assert_eq!(receipt.qualification(), expected);
    let path = dir.join("reference-depth-source-receipt.json");
    receipt.write_new(&path).unwrap();
    assert!(receipt.write_new(&path).is_err());
    assert!(live::ReferenceDepthSourceReceipt::read(&path, &"0".repeat(64)).is_err());
    let reopened = live::ReferenceDepthSourceReceipt::read(&path, receipt.sha256()).unwrap();
    assert_eq!(receipt, reopened);
    let selected = live::ReferenceDepthSourceReceiptSelection {
        receipt: &reopened,
        sha256: receipt.sha256(),
    };
    Box::pin(live::requalify_reference_sequence_depth_source_receipt(
        runs, links, instances, original, source, selected,
    ))
    .await
    .unwrap();
    assert!(
        Box::pin(live::requalify_reference_sequence_depth_source_receipt(
            runs,
            &links[..1],
            instances,
            original,
            source,
            selected
        ))
        .await
        .is_err()
    );
    assert!(
        Box::pin(live::requalify_reference_sequence_depth_source_receipt(
            runs,
            links,
            instances,
            original,
            live::ReferenceDepthSourceSelection {
                sources: &[],
                ..source
            },
            selected
        ))
        .await
        .is_err()
    );
    assert!(
        Box::pin(live::requalify_reference_sequence_depth_source_receipt(
            runs,
            links,
            instances,
            original,
            live::ReferenceDepthSourceSelection {
                sources: &[live::DepthSourceSelection {
                    journal_sha256: &"0".repeat(64),
                    ..source.sources[0]
                }],
                ..source
            },
            selected
        ))
        .await
        .is_err()
    );
    assert!(
        Box::pin(live::requalify_reference_sequence_depth_source_receipt(
            runs,
            links,
            instances,
            original,
            source,
            live::ReferenceDepthSourceReceiptSelection {
                sha256: &"0".repeat(64),
                ..selected
            }
        ))
        .await
        .is_err()
    );
    let bytes = std::fs::read_to_string(&path).unwrap();
    let body = bytes
        .strip_prefix("{\"body\":")
        .unwrap()
        .rsplit_once(",\"sha256\":")
        .unwrap()
        .0;
    let serialized = serde_json::to_string(expected).unwrap();
    let mut missing = expected.clone();
    missing.sources[0].matches.remove(0);
    let mut reordered = expected.clone();
    reordered.sources[0].matches.swap(0, 1);
    let mut index = expected.clone();
    index.sources[0].matches[1].source_event_index = 0;
    let mut native = expected.clone();
    native.sources[0].matches[1].sequence = Some(102);
    let mut gap = expected.clone();
    gap.ranges.remove(1);
    let mut kind = expected.clone();
    kind.ranges[2].kind = live::SourceRangeKind::CoveredDepth;
    let mut attested = expected.clone();
    attested.sources[0].collector.independently_attested = true;
    let mut forged = expected.clone();
    forged.sources[0].manifest_sha256 = "e".repeat(64);
    for (i, q) in [
        missing, reordered, index, native, gap, kind, attested, forged,
    ]
    .iter()
    .enumerate()
    {
        let changed = body.replace(&serialized, &serde_json::to_string(q).unwrap());
        assert_ne!(changed, body);
        let mut hash = Sha256::new();
        hash.update(b"apexes-reference-depth-source-receipt-v1:");
        hash.update(changed.as_bytes());
        let digest = format!("{:x}", hash.finalize());
        let path = dir.join(format!("source-receipt-alternate-{i}.json"));
        std::fs::write(
            &path,
            format!("{{\"body\":{changed},\"sha256\":\"{digest}\"}}"),
        )
        .unwrap();
        if i < 7 {
            assert!(live::ReferenceDepthSourceReceipt::read(&path, &digest).is_err());
        } else {
            let alternate = live::ReferenceDepthSourceReceipt::read(&path, &digest).unwrap();
            assert!(
                Box::pin(live::requalify_reference_sequence_depth_source_receipt(
                    runs,
                    links,
                    instances,
                    original,
                    source,
                    live::ReferenceDepthSourceReceiptSelection {
                        receipt: &alternate,
                        sha256: &digest
                    }
                ))
                .await
                .is_err()
            );
        }
    }
    let path = dir.join("source-receipt-noncanonical.json");
    std::fs::write(&path, format!("{bytes}\n")).unwrap();
    assert!(live::ReferenceDepthSourceReceipt::read(&path, receipt.sha256()).is_err());
    let path = dir.join("source-receipt-oversized.json");
    std::fs::File::create(&path)
        .unwrap()
        .set_len(16 * 1024 * 1024 + 1)
        .unwrap();
    assert!(live::ReferenceDepthSourceReceipt::read(&path, receipt.sha256()).is_err());
    assert_eq!(
        receipt,
        Box::pin(live::inspect_reference_sequence_depth_source_receipt(
            runs, links, instances, original, source
        ))
        .await
        .unwrap()
    );
}

async fn verify_reference_coverage_sequence(
    runs: &mut [apexes_live_trading::SeededRiskSequenceRun<'_>],
    links: &[apexes_live_trading::SeededRiskSuccessorReceiptSelection<'_>],
    source: apexes_live_trading::ReferenceSequenceSelection<'_>,
    reference: apexes_live_trading::ReferenceObservationSelection<'_>,
    expected: &apexes_live_trading::ReferenceObservationQualification,
    dir: &std::path::Path,
) {
    use apexes_live_trading as live;
    use sha2::{Digest, Sha256};
    let instances = |_| {
        (
            (Probe::new(0), Probe::new(0)),
            (Probe::new(0), Probe::new(0)),
        )
    };
    let receipt = Box::pin(live::inspect_reference_sequence_coverage_receipt(
        runs, links, instances, source, reference,
    ))
    .await
    .unwrap();
    assert_eq!(receipt.qualification(), expected);
    let path = dir.join("reference-coverage-sequence.json");
    receipt.write_new(&path).unwrap();
    assert!(receipt.write_new(&path).is_err());
    assert!(live::ReferenceCoverageReceipt::read(&path, &"0".repeat(64)).is_err());
    let reopened = live::ReferenceCoverageReceipt::read(&path, receipt.sha256()).unwrap();
    assert_eq!(receipt, reopened);
    let selected = live::ReferenceCoverageReceiptSelection {
        receipt: &reopened,
        sha256: receipt.sha256(),
    };
    Box::pin(live::requalify_reference_sequence_coverage_receipt(
        runs, links, instances, source, reference, selected,
    ))
    .await
    .unwrap();
    assert!(
        Box::pin(live::requalify_reference_sequence_coverage_receipt(
            runs,
            &links[..1],
            instances,
            source,
            reference,
            selected
        ))
        .await
        .is_err()
    );
    assert!(
        Box::pin(live::requalify_reference_sequence_coverage_receipt(
            runs,
            links,
            instances,
            source,
            live::ReferenceObservationSelection {
                sha256: &"0".repeat(64),
                ..reference
            },
            selected
        ))
        .await
        .is_err()
    );
    assert!(
        Box::pin(live::requalify_reference_sequence_coverage_receipt(
            runs,
            links,
            instances,
            source,
            reference,
            live::ReferenceCoverageReceiptSelection {
                sha256: &"0".repeat(64),
                ..selected
            }
        ))
        .await
        .is_err()
    );
    Box::pin(verify_reference_depth_source_sequence(
        runs, links, source, reference, selected, dir,
    ))
    .await;
    let bytes = std::fs::read_to_string(&path).unwrap();
    let body = bytes
        .strip_prefix("{\"body\":")
        .unwrap()
        .rsplit_once(",\"sha256\":")
        .unwrap()
        .0;
    let original = serde_json::to_string(expected).unwrap();
    let mut missing = expected.clone();
    missing.runs.remove(1);
    let mut reordered = expected.clone();
    reordered.runs.swap(0, 1);
    let mut union = expected.clone();
    union.distinct_covered_observations += 1;
    let mut complement = expected.clone();
    complement.reference_only.clear();
    let mut gap = expected.clone();
    gap.reference_only[0].predecessor.observed_at += chrono::TimeDelta::microseconds(1);
    let mut wrong_source = expected.clone();
    wrong_source.runs[1].opening_history_sha256 = "e".repeat(64);
    let mut wrong_capture = expected.clone();
    wrong_capture.runs[1].capture.sha256 = "f".repeat(64);
    for (i, coverage) in [
        missing,
        reordered,
        union,
        complement,
        gap,
        wrong_source,
        wrong_capture,
    ]
    .iter()
    .enumerate()
    {
        let changed = body.replace(&original, &serde_json::to_string(coverage).unwrap());
        assert_ne!(changed, body);
        let mut hash = Sha256::new();
        hash.update(b"apexes-reference-coverage-receipt-v1:");
        hash.update(changed.as_bytes());
        let digest = format!("{:x}", hash.finalize());
        let file = dir.join(format!("reference-coverage-alternate-{i}.json"));
        std::fs::write(
            &file,
            format!("{{\"body\":{changed},\"sha256\":\"{digest}\"}}"),
        )
        .unwrap();
        if i < 6 {
            assert!(live::ReferenceCoverageReceipt::read(&file, &digest).is_err());
        } else {
            let alternate = live::ReferenceCoverageReceipt::read(&file, &digest).unwrap();
            assert!(
                Box::pin(live::requalify_reference_sequence_coverage_receipt(
                    runs,
                    links,
                    instances,
                    source,
                    reference,
                    live::ReferenceCoverageReceiptSelection {
                        receipt: &alternate,
                        sha256: &digest
                    }
                ))
                .await
                .is_err()
            );
        }
    }
    let file = dir.join("reference-coverage-noncanonical.json");
    std::fs::write(&file, format!("{bytes}\n")).unwrap();
    assert!(live::ReferenceCoverageReceipt::read(&file, receipt.sha256()).is_err());
    let file = dir.join("reference-coverage-oversized.json");
    std::fs::File::create(&file)
        .unwrap()
        .set_len(10 * 1024 * 1024 + 1)
        .unwrap();
    assert!(live::ReferenceCoverageReceipt::read(&file, receipt.sha256()).is_err());
    assert_eq!(
        receipt,
        Box::pin(live::inspect_reference_sequence_coverage_receipt(
            runs, links, instances, source, reference
        ))
        .await
        .unwrap()
    );
}

async fn verify_history_agreement_sequence(
    runs: &mut [apexes_live_trading::SeededRiskSequenceRun<'_>],
    links: &[apexes_live_trading::SeededRiskSuccessorReceiptSelection<'_>],
    source: apexes_live_trading::SeededRiskSequenceReceiptSelection<'_>,
    overlap: apexes_live_trading::OpeningHistoryOverlapReceiptSelection<'_>,
    dir: &std::path::Path,
) {
    use apexes_live_trading as live;
    let instances = |_| {
        (
            (Probe::new(0), Probe::new(0)),
            (Probe::new(0), Probe::new(0)),
        )
    };
    let receipt = Box::pin(live::inspect_opening_history_sequence_agreement_receipt(
        runs, links, instances, source, overlap,
    ))
    .await
    .unwrap();
    assert_eq!(receipt.source_sha256(), overlap.sha256);
    assert_eq!(
        receipt
            .agreements()
            .iter()
            .map(|r| r.count)
            .collect::<Vec<_>>(),
        vec![2, 3, 7]
    );
    let path = dir.join("history-agreement-sequence.json");
    receipt.write_new(&path).unwrap();
    assert!(receipt.write_new(&path).is_err());
    assert!(live::OpeningHistoryAgreementReceipt::read(&path, &"0".repeat(64)).is_err());
    let reopened = live::OpeningHistoryAgreementReceipt::read(&path, receipt.sha256()).unwrap();
    assert_eq!(receipt, reopened);
    let selected = live::OpeningHistoryAgreementReceiptSelection {
        receipt: &reopened,
        sha256: receipt.sha256(),
    };
    Box::pin(verify_reference_history_sequence(
        runs,
        links,
        live::ReferenceSequenceSelection {
            source,
            overlap,
            agreement: selected,
        },
        dir,
    ))
    .await;
    Box::pin(live::requalify_opening_history_sequence_agreement_receipt(
        runs, links, instances, source, overlap, selected,
    ))
    .await
    .unwrap();
    assert!(
        Box::pin(live::requalify_opening_history_sequence_agreement_receipt(
            runs,
            &links[..1],
            instances,
            source,
            overlap,
            selected
        ))
        .await
        .is_err()
    );
    assert!(
        Box::pin(live::requalify_opening_history_sequence_agreement_receipt(
            runs,
            links,
            instances,
            source,
            overlap,
            live::OpeningHistoryAgreementReceiptSelection {
                sha256: &"0".repeat(64),
                ..selected
            }
        ))
        .await
        .is_err()
    );
    assert!(
        Box::pin(live::requalify_opening_history_sequence_agreement_receipt(
            runs,
            links,
            instances,
            live::SeededRiskSequenceReceiptSelection {
                sha256: &"0".repeat(64),
                ..source
            },
            overlap,
            selected
        ))
        .await
        .is_err()
    );
    assert!(
        Box::pin(live::requalify_opening_history_sequence_agreement_receipt(
            runs,
            links,
            instances,
            source,
            live::OpeningHistoryOverlapReceiptSelection {
                sha256: &"0".repeat(64),
                ..overlap
            },
            selected
        ))
        .await
        .is_err()
    );
    let bytes = std::fs::read_to_string(&path).unwrap();
    let body = bytes
        .strip_prefix("{\"body\":")
        .unwrap()
        .rsplit_once(",\"sha256\":")
        .unwrap()
        .0;
    let original = serde_json::to_string(receipt.agreements()).unwrap();
    let mut missing = receipt.agreements().to_vec();
    missing.remove(1);
    let mut reordered = receipt.agreements().to_vec();
    reordered.swap(0, 1);
    let mut count = receipt.agreements().to_vec();
    count[1].count -= 1;
    let mut wrong_history = receipt.agreements().to_vec();
    wrong_history[1].earlier_history_sha256 = "a".repeat(64);
    let mut wrong_mark = receipt.agreements().to_vec();
    wrong_mark[1].later_opening_mark_sha256 = "b".repeat(64);
    let mut wrong_commitment = receipt.agreements().to_vec();
    wrong_commitment[1].observations_sha256 = "c".repeat(64);
    for (i, rows) in [
        missing,
        reordered,
        count,
        wrong_history,
        wrong_mark,
        wrong_commitment,
    ]
    .iter()
    .enumerate()
    {
        use sha2::{Digest, Sha256};
        let changed = body.replace(&original, &serde_json::to_string(rows).unwrap());
        assert_ne!(changed, body);
        let mut hash = Sha256::new();
        hash.update(b"apexes-opening-history-agreement-receipt-v1:");
        hash.update(changed.as_bytes());
        let digest = format!("{:x}", hash.finalize());
        let file = dir.join(format!("agreement-alternate-{i}.json"));
        std::fs::write(
            &file,
            format!("{{\"body\":{changed},\"sha256\":\"{digest}\"}}"),
        )
        .unwrap();
        if i < 5 {
            assert!(live::OpeningHistoryAgreementReceipt::read(&file, &digest).is_err());
        } else {
            let alternate = live::OpeningHistoryAgreementReceipt::read(&file, &digest).unwrap();
            assert!(
                Box::pin(live::requalify_opening_history_sequence_agreement_receipt(
                    runs,
                    links,
                    instances,
                    source,
                    overlap,
                    live::OpeningHistoryAgreementReceiptSelection {
                        receipt: &alternate,
                        sha256: &digest
                    },
                ))
                .await
                .is_err()
            );
        }
    }
    let file = dir.join("agreement-noncanonical.json");
    std::fs::write(&file, format!("{bytes}\n")).unwrap();
    assert!(live::OpeningHistoryAgreementReceipt::read(&file, receipt.sha256()).is_err());
    let file = dir.join("agreement-oversized.json");
    std::fs::File::create(&file)
        .unwrap()
        .set_len(8 * 1024 * 1024 + 1)
        .unwrap();
    assert!(live::OpeningHistoryAgreementReceipt::read(&file, receipt.sha256()).is_err());
    assert_eq!(
        receipt,
        Box::pin(live::inspect_opening_history_sequence_agreement_receipt(
            runs, links, instances, source, overlap
        ))
        .await
        .unwrap()
    );
}

async fn verify_opening_history_successor_receipt(
    prior: &mut apexes_live_trading::SeededRiskSuccessorRun<'_, Probe>,
    next: &mut apexes_live_trading::SeededRiskSuccessorRun<'_, Probe>,
    source: apexes_live_trading::SeededRiskSuccessorReceiptSelection<'_>,
    dir: &std::path::Path,
) {
    use apexes_live_trading as live;
    let receipt = Box::pin(live::inspect_opening_history_successor_receipt(
        reborrow_seeded_run(prior),
        reborrow_seeded_run(next),
        source,
    ))
    .await
    .unwrap();
    assert_eq!(receipt.source_sha256(), source.sha256);
    assert_eq!(receipt.overlaps().len(), 1);
    assert_eq!(
        receipt.overlaps()[0].prior_boundary,
        *prior.selection.receipt()
    );
    assert_eq!(receipt.overlaps()[0].count, 5);
    let path = dir.join("opening-history-successor.json");
    receipt.write_new(&path).unwrap();
    assert!(receipt.write_new(&path).is_err());
    assert!(live::OpeningHistoryOverlapReceipt::read(&path, &"0".repeat(64)).is_err());
    let reopened = live::OpeningHistoryOverlapReceipt::read(&path, receipt.sha256()).unwrap();
    assert_eq!(reopened, receipt);
    let selected = live::OpeningHistoryOverlapReceiptSelection {
        receipt: &reopened,
        sha256: receipt.sha256(),
    };
    Box::pin(verify_history_agreement_successor(
        prior, next, source, selected, dir,
    ))
    .await;
    Box::pin(live::requalify_opening_history_successor_receipt(
        reborrow_seeded_run(prior),
        reborrow_seeded_run(next),
        source,
        selected,
    ))
    .await
    .unwrap();
    assert!(
        Box::pin(live::requalify_opening_history_successor_receipt(
            reborrow_seeded_run(prior),
            reborrow_seeded_run(next),
            live::SeededRiskSuccessorReceiptSelection {
                sha256: &"0".repeat(64),
                ..source
            },
            selected,
        ))
        .await
        .is_err()
    );
}

async fn verify_opening_history_sequence_receipt(
    runs: &mut [apexes_live_trading::SeededRiskSequenceRun<'_>],
    links: &[apexes_live_trading::SeededRiskSuccessorReceiptSelection<'_>],
    source: apexes_live_trading::SeededRiskSequenceReceiptSelection<'_>,
    dir: &std::path::Path,
    expected: &[apexes_live_trading::OpeningHistoryOverlap],
) {
    use apexes_live_trading as live;
    let instances = |_| {
        (
            (Probe::new(0), Probe::new(0)),
            (Probe::new(0), Probe::new(0)),
        )
    };
    let receipt = Box::pin(live::inspect_opening_history_sequence_receipt(
        runs, links, instances, source,
    ))
    .await
    .unwrap();
    assert_eq!(receipt.source_sha256(), source.sha256);
    assert_eq!(receipt.overlaps(), expected);
    assert_eq!(receipt.overlaps().len(), 3);
    let path = dir.join("opening-history-sequence.json");
    receipt.write_new(&path).unwrap();
    assert!(receipt.write_new(&path).is_err());
    assert!(live::OpeningHistoryOverlapReceipt::read(&path, &"0".repeat(64)).is_err());
    let reopened = live::OpeningHistoryOverlapReceipt::read(&path, receipt.sha256()).unwrap();
    assert_eq!(reopened, receipt);
    let selected = live::OpeningHistoryOverlapReceiptSelection {
        receipt: &reopened,
        sha256: receipt.sha256(),
    };
    Box::pin(verify_history_agreement_sequence(
        runs, links, source, selected, dir,
    ))
    .await;
    Box::pin(live::requalify_opening_history_sequence_receipt(
        runs, links, instances, source, selected,
    ))
    .await
    .unwrap();
    assert!(
        Box::pin(live::requalify_opening_history_sequence_receipt(
            runs,
            links,
            instances,
            source,
            live::OpeningHistoryOverlapReceiptSelection {
                sha256: &"0".repeat(64),
                ..selected
            },
        ))
        .await
        .is_err()
    );
    assert!(
        Box::pin(live::requalify_opening_history_sequence_receipt(
            runs,
            &links[..1],
            instances,
            source,
            selected
        ))
        .await
        .is_err()
    );
    assert!(
        Box::pin(live::requalify_opening_history_sequence_receipt(
            runs,
            links,
            instances,
            live::SeededRiskSequenceReceiptSelection {
                sha256: &"0".repeat(64),
                ..source
            },
            selected,
        ))
        .await
        .is_err()
    );
    let bytes = std::fs::read(&path).unwrap();
    // Corrupt only the new test receipt; originals remain untouched.
    let body = std::str::from_utf8(&bytes)
        .unwrap()
        .strip_prefix("{\"body\":")
        .unwrap()
        .rsplit_once(",\"sha256\":")
        .unwrap()
        .0;
    let original = serde_json::to_string(expected).unwrap();
    let mut missing = expected.to_vec();
    missing.remove(1);
    let mut reordered = expected.to_vec();
    reordered.swap(0, 1);
    let mut count = expected.to_vec();
    count[1].count -= 1;
    let mut anchor = expected.to_vec();
    anchor[1].predecessor.observed_at += chrono::TimeDelta::microseconds(1);
    let mut wrong_mark = expected.to_vec();
    wrong_mark[1].opening_mark_sha256 = "f".repeat(64);
    let mut wrong_commitment = expected.to_vec();
    wrong_commitment[1].observations_sha256 = "e".repeat(64);
    for (n, rows) in [
        missing,
        reordered,
        count,
        anchor,
        wrong_mark,
        wrong_commitment,
    ]
    .iter()
    .enumerate()
    {
        use sha2::{Digest, Sha256};
        let changed = body.replace(&original, &serde_json::to_string(rows).unwrap());
        assert_ne!(changed, body);
        let mut hash = Sha256::new();
        hash.update(b"apexes-opening-history-overlap-receipt-v1:");
        hash.update(changed.as_bytes());
        let digest = format!("{:x}", hash.finalize());
        let file = dir.join(format!("overlap-invalid-{n}.json"));
        std::fs::write(
            &file,
            format!("{{\"body\":{changed},\"sha256\":\"{digest}\"}}"),
        )
        .unwrap();
        if n < 5 {
            assert!(live::OpeningHistoryOverlapReceipt::read(&file, &digest).is_err());
        } else {
            assert!(live::OpeningHistoryOverlapReceipt::read(&file, receipt.sha256()).is_err());
            let alternate = live::OpeningHistoryOverlapReceipt::read(&file, &digest).unwrap();
            assert!(
                Box::pin(live::requalify_opening_history_sequence_receipt(
                    runs,
                    links,
                    instances,
                    source,
                    live::OpeningHistoryOverlapReceiptSelection {
                        receipt: &alternate,
                        sha256: &digest
                    },
                ))
                .await
                .is_err()
            );
        }
    }
    let noncanonical = dir.join("overlap-noncanonical.json");
    let mut changed = bytes.clone();
    changed.push(b'\n');
    std::fs::write(&noncanonical, changed).unwrap();
    assert!(live::OpeningHistoryOverlapReceipt::read(&noncanonical, receipt.sha256()).is_err());
    let oversized = dir.join("overlap-oversized.json");
    std::fs::File::create(&oversized)
        .unwrap()
        .set_len(4 * 1024 * 1024 + 1)
        .unwrap();
    assert!(live::OpeningHistoryOverlapReceipt::read(&oversized, receipt.sha256()).is_err());
    assert_eq!(
        receipt,
        Box::pin(live::inspect_opening_history_sequence_receipt(
            runs, links, instances, source
        ))
        .await
        .unwrap()
    );
}

async fn verify_seeded_successor_receipt(
    prior: &mut apexes_live_trading::SeededRiskSuccessorRun<'_, Probe>,
    next: &mut apexes_live_trading::SeededRiskSuccessorRun<'_, Probe>,
    dir: &std::path::Path,
) {
    use apexes_live_trading as live;
    use sha2::{Digest, Sha256};
    let receipt = Box::pin(live::inspect_seeded_risk_successor_receipt(
        reborrow_seeded_run(prior),
        reborrow_seeded_run(next),
    ))
    .await
    .unwrap();
    assert_eq!(receipt.prior_boundary(), prior.selection.receipt());
    assert_eq!(receipt.next_boundary(), next.selection.receipt());
    let path = dir.join("seeded-risk-successor.json");
    receipt.write_new(&path).unwrap();
    assert!(receipt.write_new(&path).is_err());
    assert!(live::SeededRiskSuccessorReceipt::read(&path, &"0".repeat(64)).is_err());
    let reopened = live::SeededRiskSuccessorReceipt::read(&path, receipt.sha256()).unwrap();
    assert_eq!(reopened, receipt);
    let chosen = live::SeededRiskSuccessorReceiptSelection {
        receipt: &reopened,
        sha256: receipt.sha256(),
    };
    Box::pin(verify_opening_history_successor_receipt(
        prior, next, chosen, dir,
    ))
    .await;
    Box::pin(live::requalify_seeded_risk_successor_receipt(
        reborrow_seeded_run(prior),
        reborrow_seeded_run(next),
        chosen,
    ))
    .await
    .unwrap();
    assert!(
        Box::pin(live::requalify_seeded_risk_successor_receipt(
            reborrow_seeded_run(prior),
            reborrow_seeded_run(next),
            live::SeededRiskSuccessorReceiptSelection {
                sha256: &"0".repeat(64),
                ..chosen
            },
        ))
        .await
        .is_err()
    );
    let bytes = std::fs::read_to_string(&path).unwrap();
    let body = bytes
        .strip_prefix("{\"body\":")
        .unwrap()
        .rsplit_once(",\"sha256\":")
        .unwrap()
        .0;
    let parsed: serde_json::Value = serde_json::from_str(body).unwrap();
    let reseal = |changed: &str, name: &str| {
        assert_ne!(changed, body);
        let mut hash = Sha256::new();
        hash.update(b"apexes-seeded-risk-successor-v1:");
        hash.update(changed.as_bytes());
        let digest = format!("{:x}", hash.finalize());
        let path = dir.join(format!("{name}.json"));
        std::fs::write(
            &path,
            format!("{{\"body\":{changed},\"sha256\":\"{digest}\"}}"),
        )
        .unwrap();
        (path, digest)
    };
    let field = |key: &str, value: &serde_json::Value| format!("\"{key}\":{value}");
    let change = |key: &str, old: &serde_json::Value, new: &serde_json::Value| {
        body.replacen(&field(key, old), &field(key, new), 1)
    };
    for (name, changed) in [
        (
            "successor-reused-witness",
            body.replace(next.remaining.sha256, prior.remaining.sha256),
        ),
        (
            "successor-reused-scope",
            body.replace(
                &next.selection.receipt().run_scope.to_string(),
                &prior.selection.receipt().run_scope.to_string(),
            ),
        ),
        (
            "successor-late-retention",
            change(
                "prior_closing_retained_at",
                &parsed["prior_closing_retained_at"],
                &parsed["next"]["closing_collected_at"],
            ),
        ),
        (
            "successor-bad-digest",
            change(
                "configuration_sha256",
                &parsed["configuration_sha256"],
                &serde_json::json!("bad"),
            ),
        ),
    ] {
        let (path, digest) = reseal(&changed, name);
        assert!(
            live::SeededRiskSuccessorReceipt::read(&path, &digest).is_err(),
            "{name}"
        );
    }
    let old = serde_json::to_string(&prior.selection.receipt().checkpoint).unwrap();
    let different = serde_json::to_string(&next.selection.receipt().checkpoint).unwrap();
    let changed = body.replacen(
        &format!("\"predecessor\":{old}"),
        &format!("\"predecessor\":{different}"),
        1,
    );
    let (path, digest) = reseal(&changed, "successor-broken-link");
    assert!(live::SeededRiskSuccessorReceipt::read(&path, &digest).is_err());
    // Plausible but false independently selected digests can be resealed;
    // the external source evidence must still reproduce the entire receipt.
    for (name, changed) in [
        (
            "successor-false-config",
            change(
                "configuration_sha256",
                &parsed["configuration_sha256"],
                &serde_json::json!("f".repeat(64)),
            ),
        ),
        (
            "successor-false-state",
            change(
                "actual_handoff_state_sha256",
                &parsed["actual_handoff_state_sha256"],
                &serde_json::json!("e".repeat(64)),
            ),
        ),
        (
            "successor-false-component",
            body.replace(next.selected.components.market.sha256, &"d".repeat(64)),
        ),
        (
            "successor-false-handoff",
            body.replace(next.evidence.handoffs.opening.sha256, &"c".repeat(64)),
        ),
    ] {
        let (path, digest) = reseal(&changed, name);
        assert!(live::SeededRiskSuccessorReceipt::read(&path, receipt.sha256()).is_err());
        let forged = live::SeededRiskSuccessorReceipt::read(&path, &digest).unwrap();
        assert!(
            Box::pin(live::requalify_seeded_risk_successor_receipt(
                reborrow_seeded_run(prior),
                reborrow_seeded_run(next),
                live::SeededRiskSuccessorReceiptSelection {
                    receipt: &forged,
                    sha256: &digest
                },
            ))
            .await
            .is_err(),
            "{name}"
        );
    }
    let path = dir.join("successor-noncanonical.json");
    std::fs::write(&path, format!("{bytes}\n")).unwrap();
    assert!(live::SeededRiskSuccessorReceipt::read(&path, receipt.sha256()).is_err());
    let path = dir.join("successor-oversized.json");
    std::fs::File::create(&path)
        .unwrap()
        .set_len(64 * 1024 + 1)
        .unwrap();
    assert!(live::SeededRiskSuccessorReceipt::read(&path, receipt.sha256()).is_err());
    assert_eq!(
        receipt,
        Box::pin(live::inspect_seeded_risk_successor_receipt(
            reborrow_seeded_run(prior),
            reborrow_seeded_run(next),
        ))
        .await
        .unwrap()
    );
}

#[test]
#[ignore = "requires isolated PostgreSQL"]
fn seeded_risk_successor_qualifies_two_actual_flat_executions() {
    // Scoped to this recursively nested multi-store fixture, not the
    // production runtime or the test suite's default stack settings.
    std::thread::Builder::new()
        .stack_size(16 * 1024 * 1024)
        .spawn(|| {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(run_execution_progression(
                    true,
                    Some(SuccessorCoverage::BaseFee),
                    None,
                    true,
                    false,
                    SeededChain::First,
                ));
        })
        .unwrap()
        .join()
        .unwrap();
}

#[inline(never)]
fn run_execution_progression<'a>(
    roundtrip: bool,
    successor: Option<SuccessorCoverage>,
    predecessor: Option<ExecutedPredecessor<'a>>,
    seeded_multi: bool,
    seeded_local: bool,
    chain: SeededChain<'a>,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + 'a>> {
    Box::pin(run_execution_progression_inner(
        roundtrip,
        successor,
        predecessor,
        seeded_multi,
        seeded_local,
        chain,
    ))
}

async fn run_execution_progression_inner(
    roundtrip: bool,
    successor: Option<SuccessorCoverage>,
    predecessor: Option<ExecutedPredecessor<'_>>,
    seeded_multi: bool,
    seeded_local: bool,
    mut chain: SeededChain<'_>,
) {
    use apexes_backtest::observation_receipt::{
        CompletedObservation, ObservationClock, ObservationReceipt,
    };
    use apexes_live_trading as live;
    use apexes_oms::SpotEvidenceBalance;
    let fixture = Fixture::new().await;
    let rounded_open = successor == Some(SuccessorCoverage::RoundedOpen);
    let native_sell = rounded_open || successor == Some(SuccessorCoverage::NativeSell);
    let interleaved = successor == Some(SuccessorCoverage::Interleaved);
    let accumulated = interleaved || successor == Some(SuccessorCoverage::Accumulated);
    let repeating =
        native_sell || accumulated || successor == Some(SuccessorCoverage::RepeatingBaseFee);
    let base_fee = repeating || successor == Some(SuccessorCoverage::BaseFee);
    let fee_bearing = base_fee || successor == Some(SuccessorCoverage::FeeBearing);
    let buy_fee = if native_sell {
        dec!(0.001002)
    } else if base_fee {
        dec!(0.001)
    } else if fee_bearing {
        dec!(0.10)
    } else {
        dec!(0)
    };
    let buy_quantity = if base_fee && !repeating {
        dec!(1.001)
    } else {
        dec!(1)
    };
    let sell_quantity = if repeating { dec!(0.999) } else { dec!(1) };
    let buy_cost = buy_quantity * dec!(100);
    let sell_fee = if fee_bearing {
        sell_quantity * dec!(0.11)
    } else {
        dec!(0)
    };
    let buy_quote_fee = if base_fee { dec!(0) } else { buy_fee };
    let buy_fee_value = if base_fee {
        buy_fee * dec!(100)
    } else {
        buy_fee
    };
    let total_fee = if rounded_open {
        dec!(0.1552)
    } else if native_sell {
        dec!(0.20002)
    } else if interleaved {
        dec!(0.39282)
    } else if accumulated {
        dec!(0.39182)
    } else {
        buy_fee_value + sell_fee
    };
    let marked_fee = if rounded_open {
        dec!(0.16522)
    } else if native_sell {
        dec!(0.18)
    } else if accumulated {
        dec!(0.36982)
    } else if base_fee {
        buy_fee * dec!(110) + sell_fee
    } else {
        total_fee
    };
    let post_buy_gain = sell_quantity * dec!(110) - buy_cost - buy_quote_fee;
    let net = if rounded_open {
        dec!(-45)
    } else if native_sell {
        dec!(-0.18)
    } else if interleaved {
        dec!(-13.36982)
    } else if accumulated {
        dec!(-12.36982)
    } else {
        post_buy_gain - sell_fee
    };
    let count = if rounded_open {
        2
    } else if native_sell {
        3
    } else if accumulated {
        4
    } else if roundtrip {
        2
    } else {
        1
    };
    let third_run = matches!(&chain,SeededChain::Next(prior) if prior.ancestor.is_some());
    let chain_run = !matches!(chain, SeededChain::Single);
    let mut predecessor = predecessor;
    let prior_checkpoint = match &mut chain {
        SeededChain::Next(prior) => Some((prior.run.selection, &mut *prior.run.store)),
        _ => predecessor
            .as_mut()
            .map(|prior| (prior.selection, &mut *prior.store)),
    };
    let (previous, quote) = if let Some((prior_selection, prior_store)) = prior_checkpoint {
        let checkpoint = &prior_selection.receipt().checkpoint;
        let bytes = prior_store
            .load_strategy_checkpoint(Some(checkpoint))
            .await
            .unwrap()
            .unwrap();
        let receipt = fixture
            .store()
            .await
            .publish_strategy_checkpoint(None, &checkpoint.identity, checkpoint.cursor, &bytes)
            .await
            .unwrap();
        assert_eq!(&receipt, checkpoint);
        (
            RecoverySelection::new(OWNER_SHA256.into(), receipt, HashMap::new()).unwrap(),
            dec!(100000) + net * if third_run { dec!(2) } else { dec!(1) },
        )
    } else if seeded_multi {
        let mut identity = identity();
        identity.scope = "live:strategy-restore-owner:BNBUSDT,BTCUSDT".into();
        let cursor = StateCursor {
            ordinal: 10,
            observed_at: Utc::now() - chrono::TimeDelta::seconds(10),
        };
        let envelope = capture(&Probe::new(42), identity.clone(), cursor).unwrap();
        let receipt = fixture
            .store()
            .await
            .publish_strategy_checkpoint(None, &identity, cursor, &envelope)
            .await
            .unwrap();
        (
            RecoverySelection::new(OWNER_SHA256.into(), receipt, HashMap::new()).unwrap(),
            dec!(100000),
        )
    } else {
        (fixture.seed().await, dec!(100000))
    };
    let instruments = if seeded_multi {
        multi_asset_instruments()
    } else {
        base_config().instruments
    };
    let strategy = serde_json::json!({"RustNative":{"name":"fixture"}});
    let mut tracked = vec![("BTC".into(), dec!(0)), ("USDT".into(), quote)];
    if seeded_multi {
        tracked.insert(0, ("BNB".into(), dec!(1)));
    }
    let scope = instruments
        .iter()
        .map(|i| (i.venue, i.symbol.clone()))
        .collect::<Vec<_>>();
    let mut source = CollectionSource {
        terminal: None,
        owner: OWNER_SHA256.into(),
        open: 0,
        wallet: Some(
            tracked
                .iter()
                .map(|(a, v): &(String, rust_decimal::Decimal)| {
                    (
                        a.clone(),
                        SpotEvidenceBalance {
                            free: *v,
                            locked: dec!(0),
                        },
                    )
                })
                .collect(),
        ),
        trades: Vec::new(),
        calls: Default::default(),
    };
    let mut store = fixture.store().await;
    if fee_bearing && predecessor.is_some() {
        let gross_allocation = vec![
            ("BTC".into(), dec!(0)),
            (
                "USDT".into(),
                if native_sell {
                    dec!(100000.02)
                } else if interleaved {
                    dec!(99987)
                } else if accumulated {
                    dec!(99988)
                } else {
                    dec!(100010)
                },
            ),
        ];
        assert!(matches!(
            previous
                .collect_opening_spot_receipt(
                    &mut store,
                    &fixture.url,
                    &source,
                    &strategy,
                    &instruments,
                    &gross_allocation,
                )
                .await,
            Err(live::OpeningCollectionError::Allocation(
                live::LedgerContinuityError::Balance
            ))
        ));
        assert_eq!(fixture.claim_count().await, 0);
    }
    let opening_wallet = previous
        .collect_opening_spot_receipt(
            &mut store,
            &fixture.url,
            &source,
            &strategy,
            &instruments,
            &tracked,
        )
        .await
        .unwrap();
    assert_eq!(fixture.claim_count().await, 0);
    let dir = std::env::temp_dir().join(format!(
        "apexes-nonzero-progression-{}",
        uuid::Uuid::new_v4()
    ));
    std::fs::create_dir(&dir).unwrap();
    let seeded = if seeded_multi {
        let cursor = previous.receipt().cursor;
        let pre = |ordinal, observed_at, symbol: &str, price| CompletedObservation {
            cursor: StateCursor {
                ordinal,
                observed_at,
            },
            event: MarketEvent::MarkPrice(apexes_core::MarkPriceUpdate {
                symbol: symbol.into(),
                venue: Venue::Binance,
                mark_price: price,
                timestamp: observed_at,
                funding: None,
            }),
        };
        let mut records = vec![
            pre(
                9,
                cursor.observed_at - chrono::TimeDelta::seconds(10),
                "BNBUSDT",
                dec!(300),
            ),
            pre(10, cursor.observed_at, "BTCUSDT", dec!(100)),
        ];
        // Include an obsolete BTC mark before the useful opening marks.
        // It is superseded before valuation, but remains exact prehistory.
        if matches!(chain, SeededChain::First) {
            records.insert(
                0,
                pre(
                    8,
                    cursor.observed_at - chrono::TimeDelta::seconds(350),
                    "BTCUSDT",
                    dec!(99),
                ),
            );
        }
        let (records, history_start) = if let SeededChain::Next(prior) = &chain {
            let mut all = prior.run.evidence.seed.records.to_vec();
            all.extend(prior.captured.records.iter().cloned());
            let mut start = prior.history_start;
            if let Some(ancestor) = &prior.ancestor {
                // Reintroduce the independently retained older history
                // before the shortened middle history's cursor.
                let prefix = ancestor.run.evidence.seed.records.first().unwrap().clone();
                assert_eq!(prefix.cursor, start);
                all.insert(0, prefix);
                start = StateCursor {
                    ordinal: 7,
                    observed_at: ancestor.run.evidence.seed.records[0].cursor.observed_at
                        - chrono::TimeDelta::seconds(50),
                };
            } else if prior.case != SeededChainCase::AlteredPrehistory {
                // Drop only the obsolete mark, not the usable BNB mark.
                start = all.remove(0).cursor;
            }
            if matches!(
                prior.case,
                SeededChainCase::AlteredPrehistory | SeededChainCase::NonadjacentPrehistory
            ) {
                let MarketEvent::MarkPrice(mark) = &mut all[0].event else {
                    panic!("expected old BTC mark");
                };
                mark.mark_price = dec!(98);
            }

            // Alter the retained trade quantity without altering its mark or time.
            if matches!(
                prior.case,
                SeededChainCase::AlteredHistory | SeededChainCase::NonadjacentHistory
            ) {
                let ordinal = if prior.case == SeededChainCase::NonadjacentHistory {
                    prior.ancestor.as_ref().unwrap().captured.records[0]
                        .cursor
                        .ordinal
                } else {
                    prior.captured.records[0].cursor.ordinal
                };
                let record = all
                    .iter_mut()
                    .find(|r| r.cursor.ordinal == ordinal)
                    .unwrap();
                let MarketEvent::Trade(trade) = &mut record.event else {
                    panic!("expected retained BNB trade");
                };
                trade.quantity += dec!(1);
            }

            (all, start)
        } else {
            (
                records,
                StateCursor {
                    ordinal: if chain_run { 7 } else { 8 },
                    observed_at: cursor.observed_at - chrono::TimeDelta::seconds(400),
                },
            )
        };
        let history = live::OpeningObservationEvidence::new(
            OWNER_SHA256.into(),
            previous.receipt().clone(),
            ObservationReceipt::build(
                history_start,
                cursor,
                ObservationClock::SourceAvailability,
                &scope,
                &records,
            )
            .unwrap(),
        )
        .unwrap();
        let marks = previous
            .inspect_opening_mark_receipt(live::OpeningMarkEvidenceSelection {
                opening: &opening_wallet,
                opening_sha256: opening_wallet.sha256(),
                tracked_balances: &tracked,
                instruments: &instruments,
                history: &history,
                records: &records,
            })
            .unwrap();
        assert_eq!(marks.equity(), quote + dec!(300));
        history.write_new(&dir.join("seed-history.json")).unwrap();
        marks.write_new(&dir.join("seed-marks.json")).unwrap();
        assert!(marks.write_new(&dir.join("seed-marks.json")).is_err());
        Some((records, marks, history_start))
    } else {
        None
    };
    drop(store);
    let mut event = sample_events().pop().unwrap();
    let at = Utc::now();
    assert!(at > opening_wallet.collected_at());
    let MarketEvent::Trade(trade) = &mut event else {
        panic!("trade fixture");
    };
    trade.timestamp = at;
    let gateway = Arc::new(MockExecutionGateway::new());
    gateway.set_spot_free_quote(quote);
    if native_sell {
        gateway.set_spot_commission(dec!(0.001002), Some("BTC"));
    } else if fee_bearing {
        gateway.set_spot_commission(dec!(0.001), None);
    }
    let reuse = match &chain {
        SeededChain::Next(prior)
            if matches!(
                prior.case,
                SeededChainCase::ReusedTrade | SeededChainCase::NonadjacentTrade
            ) =>
        {
            ExecutionReuse::Trade
        }
        _ => predecessor
            .as_ref()
            .map_or(ExecutionReuse::Disjoint, |p| p.reuse),
    };
    let second_run = predecessor.is_some() || matches!(chain, SeededChain::Next(_));
    // Program a repeated exchange order identity through real mock
    // submission, not by editing durable evidence after execution.
    if reuse == ExecutionReuse::Order {
        let apexes_oms::RemoteTerminalEvidence::Found {
            exchange_order_id, ..
        } = &predecessor.as_ref().unwrap().terminals[0].remote
        else {
            panic!("terminal fixture");
        };
        gateway.program_next_submit_outcome(GatewayOutcome::Accepted {
            exchange_order_id: exchange_order_id.clone(),
        });
    }
    let (market_tx, market_rx) = futures::channel::mpsc::unbounded();
    let mut initial_events = vec![];
    if seeded_multi {
        let mut bnb = event.clone();
        let MarketEvent::Trade(t) = &mut bnb else {
            unreachable!()
        };
        t.symbol = "BNBUSDT".into();
        t.price = dec!(300);
        t.timestamp = at - chrono::TimeDelta::microseconds(1);
        market_tx.unbounded_send(bnb.clone()).unwrap();
        initial_events.push(bnb);
    }
    market_tx.unbounded_send(event.clone()).unwrap();
    initial_events.push(event.clone());
    let registry = registry_with(
        gateway.clone(),
        Arc::new(ProgressionFeed(std::sync::Mutex::new(Some(market_rx)))),
    );
    let (terminal_tx, mut terminal_rx) = futures::channel::mpsc::unbounded();
    let market = progression_market_config(roundtrip);
    let make_checker = || {
        if successor == Some(SuccessorCoverage::Limits) {
            successor_limit_checker()
        } else {
            registered_progression_checker(
                roundtrip,
                if chain_run {
                    6
                } else if rounded_open {
                    2
                } else if native_sell {
                    6
                } else if accumulated {
                    8
                } else if successor.is_some_and(SuccessorCoverage::two_executed) {
                    4
                } else {
                    2
                },
            )
        }
    };
    let pristine = make_checker().inspect_registered_state().unwrap();
    let checker = if let SeededChain::Next(prior) = &chain {
        // Test-only independent callback reconstruction. The negative
        // fixture deliberately substitutes a hypothetical equity history.
        let checker = make_checker();
        for capture in prior
            .ancestor
            .as_ref()
            .map(|a| a.captured)
            .into_iter()
            .chain(std::iter::once(prior.captured))
        {
            for (i, record) in capture.records.iter().enumerate() {
                checker.on_market_event(&record.event).unwrap();
                let equity = if prior.case == SeededChainCase::ProjectedOpening {
                    [
                        dec!(100300),
                        dec!(100300),
                        dec!(100309.9),
                        dec!(100309.9),
                        dec!(100309.79),
                    ][i]
                } else {
                    capture.equity_observations.as_ref().unwrap()[i].dispatched
                };
                checker.on_equity_update(equity).unwrap();
            }
            for accepted in capture.order_acceptances.as_ref().unwrap() {
                let mut intent = callback_probe_intent(false);
                intent.side = accepted.side;
                intent.quantity = accepted.quantity;
                checker.on_order_accepted(&intent, accepted.at);
            }
        }
        let reconstructed = checker.inspect_registered_state().unwrap();
        if prior.case == SeededChainCase::ProjectedOpening {
            assert_ne!(
                reconstructed,
                *prior.captured.registered_risk.as_ref().unwrap()
            );
            assert_eq!(
                reconstructed.inspect_market_slots().unwrap(),
                prior
                    .run
                    .selected
                    .combined
                    .receipt
                    .projection()
                    .market
                    .projected
            );
        } else {
            assert_eq!(
                reconstructed,
                *prior.captured.registered_risk.as_ref().unwrap()
            );
        }
        checker
    } else if let Some(prior) = predecessor.as_ref() {
        seed_executed_risk(
            successor.unwrap(),
            ExecutedSuccessorCase::Matching,
            prior.first_at,
        )
    } else {
        make_checker()
    };
    registry
        .register::<Arc<apexes_risk::CompositeRiskChecker>, ()>((), Arc::new(checker))
        .unwrap();
    let (manager, mut config, health) = fixture
        .manager_with_instruments(&registry, instruments.clone())
        .await;
    if seeded_multi {
        config.initial_balances.insert("BNB".into(), dec!(1));
        config.initial_prices.insert("BNBUSDT".into(), dec!(300));
    }
    config.initial_balances.insert("BTC".into(), dec!(0));
    config.initial_balances.insert("USDT".into(), quote);
    // Use a distinct local configuration to detect accidental reuse of
    // registered monitor state or configuration.
    let local_config = if seeded_local {
        apexes_risk::MarketConditionConfig {
            volatility_window: 4,
            price_source: apexes_risk::PriceSource::MarkPrice,
            ..market.clone()
        }
    } else {
        market.clone()
    };
    config.market_condition_config =
        (successor.is_none() || seeded_local).then_some(local_config.clone());
    let pristine_local = config.market_condition_config.as_ref().map(|c| {
        let (_, _, local) = apexes_risk::MarketConditionMonitor::new(c.clone()).split();
        local.inspect_checkpoint().unwrap()
    });
    let pool = sqlx::PgPool::connect(&fixture.url).await.unwrap();
    let (updates, stream) = futures::channel::mpsc::unbounded();
    let mut sent = initial_events;
    let driver = tokio::spawn(async move {
        let mut terminals = Vec::new();
        for ordinal in 1..=count {
            let scripted = if native_sell {
                Some(match ordinal {
                    1 => (
                        Side::Buy,
                        dec!(1),
                        dec!(100),
                        dec!(0.001002),
                        "BTC",
                        dec!(0.998998),
                        dec!(-100),
                    ),
                    2 => (
                        Side::Sell,
                        dec!(0.5),
                        dec!(110),
                        dec!(0.0005),
                        "BTC",
                        dec!(0.498498),
                        dec!(-45),
                    ),
                    3 => (
                        Side::Sell,
                        dec!(0.498),
                        dec!(90),
                        dec!(0.000498),
                        "BTC",
                        dec!(0),
                        dec!(-0.18),
                    ),
                    _ => unreachable!(),
                })
            } else if interleaved {
                Some(match ordinal {
                    1 => (
                        Side::Buy,
                        dec!(1),
                        dec!(100),
                        dec!(0.001),
                        "BTC",
                        dec!(0.999),
                        dec!(-100),
                    ),
                    2 => (
                        Side::Sell,
                        dec!(0.5),
                        dec!(110),
                        dec!(0.055),
                        "USDT",
                        dec!(0.499),
                        dec!(-45.055),
                    ),
                    3 => (
                        Side::Buy,
                        dec!(1),
                        dec!(103),
                        dec!(0.001),
                        "BTC",
                        dec!(1.498),
                        dec!(-148.055),
                    ),
                    4 => (
                        Side::Sell,
                        dec!(1.498),
                        dec!(90),
                        dec!(0.13482),
                        "USDT",
                        dec!(0),
                        dec!(-13.36982),
                    ),
                    _ => unreachable!(),
                })
            } else if accumulated {
                Some(match ordinal {
                    1 => (
                        Side::Buy,
                        dec!(1),
                        dec!(100),
                        dec!(0.001),
                        "BTC",
                        dec!(0.999),
                        dec!(-100),
                    ),
                    2 => (
                        Side::Buy,
                        dec!(1),
                        dec!(102),
                        dec!(0.001),
                        "BTC",
                        dec!(1.998),
                        dec!(-202),
                    ),
                    3 => (
                        Side::Sell,
                        dec!(0.5),
                        dec!(110),
                        dec!(0.055),
                        "USDT",
                        dec!(1.498),
                        dec!(-147.055),
                    ),
                    4 => (
                        Side::Sell,
                        dec!(1.498),
                        dec!(90),
                        dec!(0.13482),
                        "USDT",
                        dec!(0),
                        dec!(-12.36982),
                    ),
                    _ => unreachable!(),
                })
            } else {
                None
            };
            let (id, exchange_id) = tokio::time::timeout(Duration::from_secs(15), async {
                loop {
                    let row: Option<(uuid::Uuid, String)> = sqlx::query_as(
                        "SELECT id, exchange_order_id FROM orders WHERE submission_state='Accepted' AND intent_ordinal=$1 AND exchange_order_id IS NOT NULL",
                    ).bind(ordinal).fetch_optional(&pool).await.unwrap();
                    if let Some((id, exchange_id)) = row { break (OrderId(id), exchange_id); }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            }).await.expect("expected accepted direct order");
            let mut trade = ExchangeFill {
                exchange_trade_id: if third_run && reuse != ExecutionReuse::Trade {
                    (3000_i64 + ordinal).to_string()
                } else if second_run && reuse != ExecutionReuse::Trade {
                    (2000_i64 + ordinal).to_string()
                } else {
                    (1000_i64 + ordinal).to_string()
                },
                price: if ordinal == 1 { dec!(100) } else { dec!(110) },
                quantity: if ordinal == 1 {
                    buy_quantity
                } else {
                    sell_quantity
                },
                fee: if ordinal == 1 { buy_fee } else { sell_fee },
                fee_currency: fee_bearing.then(|| {
                    if base_fee && ordinal == 1 {
                        "BTC".into()
                    } else {
                        "USDT".into()
                    }
                }),
                filled_at: Utc::now(),
            };
            if let Some((_, quantity, price, fee, asset, _, _)) = scripted {
                trade.quantity = quantity;
                trade.price = price;
                trade.fee = fee;
                trade.fee_currency = Some(asset.into());
            }
            // Reflect the exchange-side settled wallet independently of
            // the local durable position; managed sell preflight checks both.
            gateway
                .set_spot_sell_inventory("BTC", if ordinal == 1 { sell_quantity } else { dec!(0) });
            gateway.set_spot_free_quote(if ordinal == 1 {
                quote - buy_cost - buy_quote_fee
            } else {
                quote + net
            });
            if let Some((_, _, _, _, _, inventory, delta)) = scripted {
                gateway.set_spot_sell_inventory("BTC", inventory);
                gateway.set_spot_free_quote(quote + delta);
            }
            gateway.set_fills_for_order(id, vec![trade.clone()]);
            gateway.set_exchange_state(id, OrderStatus::Filled);
            updates
                .unbounded_send(ExchangeUpdate {
                    client_order_id: id,
                    exchange_order_id: Some(exchange_id.clone()),
                    status: OrderStatus::Filled,
                })
                .unwrap();
            terminals.push(apexes_oms::TerminalOrderEvidence {
                client_order_id: id,
                venue: Venue::Binance,
                asset_class: AssetClass::Spot,
                symbol: "BTCUSDT".into(),
                side: scripted.map_or(if ordinal == 1 { Side::Buy } else { Side::Sell }, |s| s.0),
                remote: apexes_oms::RemoteTerminalEvidence::Found {
                    exchange_order_id: exchange_id,
                    execution: apexes_oms::OrderExecutionSnapshot {
                        status: OrderStatus::Filled,
                        executed_quantity: trade.quantity,
                    },
                    trades: vec![trade],
                },
            });
            assert_eq!(terminal_rx.next().await, Some(ordinal as u64));
            if native_sell && ordinal == 1 {
                gateway.set_spot_commission(dec!(0.001), Some("BTC"));
            }
            if roundtrip {
                // Only send a new observation after the actual strategy
                // terminal callback (and hence applied fill callback).
                let next_price = if native_sell {
                    if ordinal == 1 || rounded_open {
                        dec!(110)
                    } else {
                        dec!(90)
                    }
                } else if interleaved {
                    match ordinal {
                        1 => dec!(110),
                        2 => dec!(103),
                        _ => dec!(90),
                    }
                } else if accumulated {
                    match ordinal {
                        1 => dec!(102),
                        2 => dec!(110),
                        _ => dec!(90),
                    }
                } else {
                    dec!(110)
                };
                let mark = MarketEvent::MarkPrice(apexes_core::MarkPriceUpdate {
                    symbol: "BTCUSDT".into(),
                    venue: Venue::Binance,
                    mark_price: next_price,
                    timestamp: Utc::now(),
                    funding: None,
                });
                market_tx.unbounded_send(mark.clone()).unwrap();
                sent.push(mark);
                if ordinal < count {
                    let mut trade = sample_events().pop().unwrap();
                    let MarketEvent::Trade(t) = &mut trade else {
                        panic!("trade fixture");
                    };
                    t.timestamp = Utc::now();
                    t.price = next_price;
                    market_tx.unbounded_send(trade.clone()).unwrap();
                    sent.push(trade);
                }
            }
        }
        // Keep the market channel open through the final observation and stop.
        (terminals, sent, market_tx)
    });
    let op = dir.join("opening-risk.json");
    let cp = dir.join("closing-risk.json");
    let (os, or) = oneshot::channel();
    let (cs, cr) = oneshot::channel();
    let (stop, receiver) = oneshot::channel();
    let (report, boundary, captured) = Box::pin(tokio::time::timeout(
        Duration::from_secs(20),
        live::run_live_trading_with_risk_boundary_handoffs_on_stop(
            config,
            &registry,
            StrategyStartup::Restore {
                active: ProgressionProbe {
                    state: Probe::new(999),
                    roundtrip,
                    accumulated,
                    interleaved,
                    native_sell,
                    rounded_open,
                    buy_quantity,
                    sell_quantity,
                    submitted: 0,
                    completed: 0,
                    terminal: terminal_tx.clone(),
                    stop: None,
                },
                candidate: ProgressionProbe {
                    state: Probe::new(0),
                    roundtrip,
                    accumulated,
                    interleaved,
                    native_sell,
                    rounded_open,
                    buy_quantity,
                    sell_quantity,
                    submitted: 0,
                    completed: 0,
                    terminal: terminal_tx,
                    stop: Some(stop),
                },
                selection: Box::new(previous.clone()),
            },
            manager,
            stream,
            receiver,
            live::RiskBoundaryHandoffs {
                opening: live::OpeningRiskHandoff {
                    path: op.clone(),
                    digest: os,
                },
                closing: live::ClosingRiskHandoff {
                    path: cp.clone(),
                    digest: cs,
                },
            },
        ),
    ))
    .await
    .unwrap()
    .unwrap();
    assert!(!health.is_engaged());
    assert_eq!((boundary.order_count, boundary.fill_count), (count, count));
    assert_eq!(report.trades.len(), count as usize);
    let (terminals, sent, _keep_open) = driver.await.unwrap();
    let od = or.await.unwrap();
    let cd = cr.await.unwrap();
    let opening_risk = live::OpeningRiskReceipt::read(&op, &od).unwrap();
    let closing_risk = live::ClosingRiskReceipt::read(&cp, &cd).unwrap();
    source.wallet = Some(HashMap::from([
        (
            "BTC".into(),
            SpotEvidenceBalance {
                free: if rounded_open {
                    dec!(0.498498)
                } else if roundtrip {
                    dec!(0)
                } else {
                    dec!(1)
                },
                locked: dec!(0),
            },
        ),
        (
            "USDT".into(),
            SpotEvidenceBalance {
                free: if roundtrip {
                    quote + net
                } else {
                    quote - buy_cost - buy_quote_fee
                },
                locked: dec!(0),
            },
        ),
    ]));
    if seeded_multi {
        source.wallet.as_mut().unwrap().insert(
            "BNB".into(),
            SpotEvidenceBalance {
                free: dec!(1),
                locked: dec!(0),
            },
        );
    }
    let selection =
        live::CoherentRecoverySelection::new(previous.clone(), boundary.clone()).unwrap();
    let mut store = fixture.store().await;
    let trades = retained_exchange_trades_for_fixture(&fixture.url, &instruments).await;
    let source = ProgressionClosingSource {
        source,
        terminals,
        trades,
    };
    let closing_wallet = selection
        .collect_spot_evidence_receipt(&mut store, &fixture.url, &source, &strategy, &instruments)
        .await
        .unwrap();
    let retained = selection
        .inspect_spot_collection_receipt(
            &mut store,
            &fixture.url,
            &instruments,
            &closing_wallet,
            closing_wallet.sha256(),
        )
        .await
        .unwrap();
    let positions = live::ClosingPositionEvidence {
        version: 1,
        owner_fingerprint: OWNER_SHA256.into(),
        boundary: boundary.clone(),
        captured_at: retained.wallet.window.finished_at,
        symbols: if seeded_multi {
            vec!["BNBUSDT".into(), "BTCUSDT".into()]
        } else {
            vec!["BTCUSDT".into()]
        },
        positions: if rounded_open {
            vec![live::ClosingSpotPosition {
                symbol: "BTCUSDT".into(),
                quantity: dec!(0.498498),
                average_entry_price: dec!(100) / dec!(0.998998),
            }]
        } else if roundtrip {
            vec![]
        } else {
            vec![live::ClosingSpotPosition {
                symbol: "BTCUSDT".into(),
                quantity: dec!(1),
                average_entry_price: dec!(100),
            }]
        },
    };
    let fees = live::ThirdAssetFeeEvidence {
        version: 1,
        boundary: boundary.clone(),
        owner_fingerprint: OWNER_SHA256.into(),
        rates: vec![],
    };
    let marks = live::ClosingFeeMarkEvidence {
        version: 1,
        boundary: boundary.clone(),
        owner_fingerprint: OWNER_SHA256.into(),
        rates: if base_fee {
            let last_trade = sent
                .iter()
                .rev()
                .find_map(|e| match e {
                    MarketEvent::Trade(t) => Some(t),
                    _ => None,
                })
                .unwrap();
            vec![live::ClosingFeeMarkRate {
                venue: Venue::Binance,
                asset: "BTC".into(),
                quote: "USDT".into(),
                observed_at: last_trade.timestamp,
                rate: last_trade.price,
            }]
        } else {
            vec![]
        },
        symbols: vec![live::ClosingFeeRevaluation {
            symbol: "BTCUSDT".into(),
            fee_at_execution: total_fee,
            fee_at_mark: marked_fee,
            fee_revaluation: marked_fee - total_fee,
        }],
    };
    let conversion = live::ConversionScopeEvidence {
        version: 1,
        boundary: boundary.clone(),
        owner_fingerprint: OWNER_SHA256.into(),
        instruments: {
            let mut scopes = instruments
                .iter()
                .map(|i| live::EvidenceInstrumentScope {
                    venue: i.venue,
                    symbol: i.symbol.clone(),
                    base: i.base_currency.clone().unwrap(),
                    quote: i.quote_currency.clone().unwrap(),
                    role: live::EvidenceInstrumentRole::StrategyInventory,
                })
                .collect::<Vec<_>>();
            scopes.sort_by(|a, b| a.symbol.cmp(&b.symbol));
            scopes
        },
    };
    let records: Vec<_> = sent
        .into_iter()
        .enumerate()
        .map(|(i, event)| {
            let observed_at = match &event {
                MarketEvent::Trade(t) => t.timestamp,
                MarketEvent::MarkPrice(m) => m.timestamp,
                _ => panic!("unexpected event"),
            };
            CompletedObservation {
                cursor: StateCursor {
                    ordinal: previous.receipt().cursor.ordinal + i as u64 + 1,
                    observed_at,
                },
                event,
            }
        })
        .collect();
    let expected_cursor = records.last().unwrap().cursor;
    assert_eq!(boundary.checkpoint.cursor, expected_cursor);
    let history = ObservationReceipt::build(
        previous.receipt().cursor,
        expected_cursor,
        ObservationClock::SourceAvailability,
        &scope,
        &records,
    )
    .unwrap();
    let observations = live::ObservationBoundaryEvidence::new(
        OWNER_SHA256.into(),
        previous.receipt().clone(),
        boundary.clone(),
        history,
    )
    .unwrap();
    let inputs = live::ReceiptTransitionEvidence {
        instruments: &instruments,
        collections: live::OpeningClosingEvidenceSelection {
            opening: &opening_wallet,
            opening_sha256: opening_wallet.sha256(),
            tracked_balances: &tracked,
            closing: &closing_wallet,
            closing_sha256: closing_wallet.sha256(),
        },
        positions: &positions,
        fees: &fees,
        marks: &marks,
        conversion: &conversion,
        observations: &observations,
        registered_risk: Some(&pristine),
        market_monitor: pristine_local.as_ref(),
        margin_tiers: None,
    };
    let handoffs = || live::RiskProgressionHandoffSelection {
        opening: live::OpeningRiskReceiptSelection {
            receipt: &opening_risk,
            sha256: &od,
        },
        closing: live::ClosingRiskReceiptSelection {
            receipt: &closing_risk,
            sha256: &cd,
        },
    };
    if let Some((pre_records, seed_marks, history_start)) = seeded {
        let history_path = dir.join("seed-history.json");
        let mark_path = dir.join("seed-marks.json");
        let history = live::OpeningObservationEvidence::read(&history_path).unwrap();
        let sealed = live::OpeningMarkReceipt::read(&mark_path, seed_marks.sha256()).unwrap();
        let seed = live::SeededFirstEquitySelection {
            receipt: &sealed,
            receipt_sha256: seed_marks.sha256(),
            history: &history,
            records: &pre_records,
        };
        if !matches!(chain, SeededChain::Single) {
            boxed_verify_seeded_chain(
                &selection,
                &mut store,
                &fixture.url,
                &dir,
                (&inputs, seed, handoffs()),
                (&captured, history_start),
                chain,
            )
            .await;
            assert_eq!(fixture.claim_count().await, 1);
            store
                .verify_coherent_boundary(selection.receipt())
                .await
                .unwrap();
            std::fs::remove_dir_all(dir).unwrap();
            drop(store);
            fixture.cleanup().await;
            return;
        }
        let transition = Box::pin(selection.inspect_receipt_bound_transition(
            &mut store,
            &fixture.url,
            (Probe::new(0), Probe::new(0)),
            &inputs,
        ))
        .await
        .unwrap();
        let projected = Box::pin(selection.inspect_seeded_execution_equity(
            &mut store,
            &fixture.url,
            (Probe::new(0), Probe::new(0)),
            &inputs,
            seed,
        ))
        .await
        .unwrap();
        assert_eq!(projected.opening_mark_sha256, seed_marks.sha256());
        assert_eq!(projected.transition_sha256, transition.sha256());
        assert_eq!(projected.samples.len(), 5);
        use apexes_backtest::observation_receipt::EquityBalanceInput;
        let bnb_source = pre_records[0].cursor.observed_at;
        for (i, sample) in projected.samples.iter().enumerate() {
            assert_eq!(sample.cursor, records[i].cursor);
            assert_eq!(
                sample.equity,
                [
                    dec!(100300),
                    dec!(100300),
                    dec!(100309.9),
                    dec!(100309.9),
                    dec!(100309.79)
                ][i]
            );
            assert_eq!(
                sample.retained.valuation,
                Some(
                    [
                        dec!(100001),
                        dec!(100001),
                        dec!(100010.9),
                        dec!(100010.9),
                        dec!(100010.79)
                    ][i]
                )
            );
            assert_eq!(sample.retained.applied_fills, [0, 0, 1, 1, 2][i]);
            assert_eq!(
                sample.retained,
                captured.equity_observations.as_ref().unwrap()[i]
            );
            let mut expected = vec![EquityBalanceInput {
                asset: "BNB".into(),
                balance: dec!(1),
                mark: Some(dec!(300)),
            }];
            if i == 2 || i == 3 {
                expected.push(EquityBalanceInput {
                    asset: "BTC".into(),
                    balance: dec!(1),
                    mark: Some(dec!(110)),
                });
            }
            expected.push(EquityBalanceInput {
                asset: "USDT".into(),
                balance: [
                    dec!(100000),
                    dec!(100000),
                    dec!(99899.9),
                    dec!(99899.9),
                    dec!(100009.79),
                ][i],
                mark: None,
            });
            assert_eq!(sample.inputs, expected);
            let mut actual_inputs = expected.clone();
            actual_inputs[0].mark = None;
            assert_eq!(sample.retained.inputs, actual_inputs);
            assert_eq!(
                sample.retained.dispatched,
                sample.retained.valuation.unwrap()
            );
            assert_eq!(sample.retained.observation, i + 1);
            let mut mark_sources = vec![live::OpeningMarkSource {
                asset: "BNB".into(),
                venue: Venue::Binance,
                symbol: "BNBUSDT".into(),
                price: dec!(300),
                source_at: bnb_source,
            }];
            if i == 2 || i == 3 {
                mark_sources.push(live::OpeningMarkSource {
                    asset: "BTC".into(),
                    venue: Venue::Binance,
                    symbol: "BTCUSDT".into(),
                    price: dec!(110),
                    source_at: records[2].cursor.observed_at,
                });
            }
            assert_eq!(sample.marks, mark_sources);
        }
        assert_eq!(
            captured
                .fill_observation_prefixes
                .as_ref()
                .unwrap()
                .iter()
                .map(|p| p.observations)
                .collect::<Vec<_>>(),
            vec![2, 4]
        );
        assert_eq!(
            captured.ledger.as_ref().unwrap().balances,
            vec![
                ("BNB".into(), dec!(1)),
                ("BTC".into(), dec!(0)),
                ("USDT".into(), dec!(100009.79))
            ]
        );
        assert!(
            Box::pin(selection.inspect_seeded_equity_history(
                &mut store,
                &fixture.url,
                (Probe::new(0), Probe::new(0)),
                &inputs,
                seed
            ))
            .await
            .is_err()
        );
        assert!(
            Box::pin(selection.inspect_seeded_execution_equity(
                &mut store,
                &fixture.url,
                (Probe::new(0), Probe::new(0)),
                &inputs,
                live::SeededFirstEquitySelection {
                    receipt_sha256: &"0".repeat(64),
                    ..seed
                }
            ))
            .await
            .is_err()
        );
        let cold = Box::pin(selection.inspect_receipt_bound_risk_progression(
            &mut store,
            &fixture.url,
            (Probe::new(0), Probe::new(0)),
            &inputs,
            handoffs(),
        ))
        .await;
        assert!(
            matches!(
                cold,
                Err(live::CoherentInspectionError::Ledger(
                    live::LedgerContinuityError::EquityMismatch
                ))
            ),
            "{cold:?}"
        );
        let ledger = captured.ledger.as_ref().unwrap();
        assert!(ledger.positions.iter().all(|p| p.quantity.is_zero()));
        let attribution = ledger.fee_valuation.as_ref().unwrap();
        let account = attribution
            .accounts
            .iter()
            .find(|a| a.symbol == "BTCUSDT")
            .unwrap();
        assert_eq!(account.historical_fee, dec!(0.21));
        assert_eq!(
            account.fees,
            vec![("BTC".into(), dec!(0.001)), ("USDT".into(), dec!(0.11))]
        );
        let decisions = attribution.decisions.as_ref().unwrap();
        assert_eq!(decisions.len(), 2);
        assert_eq!(decisions[0].asset, "BTC");
        assert_eq!(decisions[0].fee, dec!(0.001));
        assert_eq!(decisions[0].value, Some(dec!(0.10)));
        assert_eq!(
            decisions[0].source,
            apexes_backtest::fee_evidence::FeeDecisionSource::Base
        );
        assert_eq!(decisions[1].asset, "USDT");
        assert_eq!(decisions[1].fee, dec!(0.11));
        assert_eq!(decisions[1].value, Some(dec!(0.11)));
        assert_eq!(
            decisions[1].source,
            apexes_backtest::fee_evidence::FeeDecisionSource::Quote
        );
        assert!(decisions.iter().all(|d| !d.external_fee));
        let reopened = live::OpeningMarkReceipt::read(&mark_path, seed_marks.sha256()).unwrap();
        assert_eq!(
            projected,
            Box::pin(selection.inspect_seeded_execution_equity(
                &mut store,
                &fixture.url,
                (Probe::new(0), Probe::new(0)),
                &inputs,
                live::SeededFirstEquitySelection {
                    receipt: &reopened,
                    ..seed
                }
            ))
            .await
            .unwrap()
        );
        let witness = Box::pin(selection.inspect_seeded_execution_receipt(
            &mut store,
            &fixture.url,
            (Probe::new(0), Probe::new(0)),
            &inputs,
            seed,
        ))
        .await
        .unwrap();
        assert_eq!(witness.history(), &projected);
        assert_eq!(
            witness.fill_prefixes(),
            captured.fill_observation_prefixes.as_deref().unwrap()
        );
        let path = dir.join("seeded-execution.json");
        witness.write_new(&path).unwrap();
        assert!(witness.write_new(&path).is_err());
        assert!(live::SeededExecutionReceipt::read(&path, &"0".repeat(64)).is_err());
        let retained_witness = live::SeededExecutionReceipt::read(&path, witness.sha256()).unwrap();
        assert_eq!(retained_witness, witness);
        let chosen = live::SeededExecutionReceiptSelection {
            receipt: &retained_witness,
            sha256: witness.sha256(),
        };
        Box::pin(selection.requalify_seeded_execution_receipt(
            &mut store,
            &fixture.url,
            (Probe::new(0), Probe::new(0)),
            &inputs,
            live::SeededFirstEquitySelection {
                receipt: &reopened,
                ..seed
            },
            chosen,
        ))
        .await
        .unwrap();
        assert!(
            Box::pin(selection.requalify_seeded_execution_receipt(
                &mut store,
                &fixture.url,
                (Probe::new(0), Probe::new(0)),
                &inputs,
                seed,
                live::SeededExecutionReceiptSelection {
                    sha256: &"0".repeat(64),
                    ..chosen
                },
            ))
            .await
            .is_err()
        );
        let risk_evidence = || live::SeededMarketRiskEvidence {
            transition: &inputs,
            seed,
            execution: chosen,
            handoffs: handoffs(),
        };
        let circuit = Box::pin(selection.inspect_seeded_circuit_risk(
            &mut store,
            &fixture.url,
            (Probe::new(0), Probe::new(0)),
            risk_evidence(),
        ))
        .await
        .unwrap();
        assert_eq!(circuit.execution_sha256, witness.sha256());
        assert_eq!(circuit.transition_sha256, transition.sha256());
        assert_eq!(circuit.opening_risk_sha256, od);
        assert_eq!(circuit.closing_risk_sha256, cd);
        assert_eq!(circuit.through, expected_cursor);
        assert_eq!(circuit.callbacks.len(), 2);
        let retained_callbacks = captured.risk_fill_observations.as_ref().unwrap();
        for (i, c) in circuit.callbacks.iter().enumerate() {
            assert_eq!(&c.retained, &retained_callbacks[i]);
            assert_eq!(c.retained.applied_fills, i + 1);
            assert_eq!(c.retained.observations, [2, 4][i]);
            assert_eq!(c.cursor, records[[1, 3][i]].cursor);
            assert_eq!(c.symbol, "BTCUSDT");
            assert_eq!(c.quantity, [dec!(1), dec!(0)][i]);
            assert_eq!(
                c.actual_unpriced_balance,
                [dec!(99901.9), dec!(100010.79)][i]
            );
            assert_eq!(c.seeded_equity, [dec!(100299.9), dec!(100309.79)][i]);
            let mut expected = vec![EquityBalanceInput {
                asset: "BNB".into(),
                balance: dec!(1),
                mark: Some(dec!(300)),
            }];
            let mut sources = vec![("BNB".into(), pre_records[0].cursor.observed_at)];
            if i == 0 {
                expected.push(EquityBalanceInput {
                    asset: "BTC".into(),
                    balance: dec!(1),
                    mark: Some(dec!(100)),
                });
                sources.push(("BTC".into(), pre_records[1].cursor.observed_at));
            }
            expected.push(EquityBalanceInput {
                asset: "USDT".into(),
                balance: [dec!(99899.9), dec!(100009.79)][i],
                mark: None,
            });
            assert_eq!(c.inputs, expected);
            assert_eq!(c.mark_sources, sources);
        }
        // The buy callback predates the next BTC mark; it must not
        // inherit the post-buy sample's 110 mark.
        assert_ne!(
            circuit.callbacks[0].seeded_equity,
            projected.samples[2].equity
        );
        assert_eq!(circuit.projected.len(), 2);
        assert_eq!(circuit.projected, circuit.actual_closing);
        assert_eq!(
            circuit.actual_closing,
            captured
                .registered_risk
                .as_ref()
                .unwrap()
                .inspect_circuit_slots()
                .unwrap()
        );
        assert_eq!(circuit.projected[0].alias, circuit.projected[1].alias);
        assert_eq!(
            (circuit.projected[0].pre_trade, circuit.projected[0].index),
            (true, 1)
        );
        assert_eq!(
            (circuit.projected[1].pre_trade, circuit.projected[1].index),
            (false, 0)
        );
        assert!(!circuit.projected[0].state.account_tripped);
        assert_eq!(
            circuit,
            Box::pin(selection.inspect_seeded_circuit_risk(
                &mut store,
                &fixture.url,
                (Probe::new(0), Probe::new(0)),
                risk_evidence(),
            ))
            .await
            .unwrap()
        );
        assert!(
            Box::pin(selection.inspect_seeded_circuit_risk(
                &mut store,
                &fixture.url,
                (Probe::new(0), Probe::new(0)),
                live::SeededMarketRiskEvidence {
                    execution: live::SeededExecutionReceiptSelection {
                        sha256: &"0".repeat(64),
                        ..chosen
                    },
                    ..risk_evidence()
                },
            ))
            .await
            .is_err()
        );
        let (retained_circuit, circuit_digest, forged_circuit, forged_circuit_digest) = {
            let receipt = Box::pin(selection.inspect_seeded_circuit_risk_receipt(
                &mut store,
                &fixture.url,
                (Probe::new(0), Probe::new(0)),
                risk_evidence(),
            ))
            .await
            .unwrap();
            assert_eq!(receipt.projection(), &circuit);
            assert_eq!(receipt.fill_prefixes(), witness.fill_prefixes());
            let path = dir.join("seeded-circuit-risk.json");
            receipt.write_new(&path).unwrap();
            assert!(receipt.write_new(&path).is_err());
            assert!(live::SeededCircuitRiskReceipt::read(&path, &"0".repeat(64)).is_err());
            let reopened = live::SeededCircuitRiskReceipt::read(&path, receipt.sha256()).unwrap();
            assert_eq!(reopened, receipt);
            let selected = live::SeededCircuitRiskReceiptSelection {
                receipt: &reopened,
                sha256: receipt.sha256(),
            };
            Box::pin(selection.requalify_seeded_circuit_risk_receipt(
                &mut store,
                &fixture.url,
                (Probe::new(0), Probe::new(0)),
                risk_evidence(),
                selected,
            ))
            .await
            .unwrap();
            assert!(
                Box::pin(selection.requalify_seeded_circuit_risk_receipt(
                    &mut store,
                    &fixture.url,
                    (Probe::new(0), Probe::new(0)),
                    risk_evidence(),
                    live::SeededCircuitRiskReceiptSelection {
                        sha256: &"0".repeat(64),
                        ..selected
                    },
                ))
                .await
                .is_err()
            );
            let bytes = std::fs::read_to_string(&path).unwrap();
            let body = bytes
                .strip_prefix("{\"body\":")
                .unwrap()
                .rsplit_once(",\"sha256\":")
                .unwrap()
                .0;
            let reseal = |body: &str, name: &str| {
                use sha2::{Digest, Sha256};
                let mut hash = Sha256::new();
                hash.update(b"apexes-seeded-circuit-risk-receipt-v1:");
                hash.update(body.as_bytes());
                let digest = format!("{:x}", hash.finalize());
                let path = dir.join(format!("{name}.json"));
                std::fs::write(
                    &path,
                    format!("{{\"body\":{body},\"sha256\":\"{digest}\"}}"),
                )
                .unwrap();
                (path, digest)
            };
            let callbacks = serde_json::to_string(&circuit.callbacks).unwrap();
            let change_callbacks = |changed: &[live::SeededCircuitCallback]| {
                let result = body.replace(
                    &format!("\"callbacks\":{callbacks}"),
                    &format!("\"callbacks\":{}", serde_json::to_string(changed).unwrap()),
                );
                assert_ne!(body, result);
                result
            };
            // Self-consistent, freshly resealed false mark provenance.
            let mut changed = circuit.callbacks.clone();
            changed[0].mark_sources[0].1 += chrono::TimeDelta::seconds(1);
            let (path, digest) = reseal(&change_callbacks(&changed), "circuit-false-provenance");
            assert!(live::SeededCircuitRiskReceipt::read(&path, receipt.sha256()).is_err());
            let forged = live::SeededCircuitRiskReceipt::read(&path, &digest).unwrap();
            assert!(
                Box::pin(selection.requalify_seeded_circuit_risk_receipt(
                    &mut store,
                    &fixture.url,
                    (Probe::new(0), Probe::new(0)),
                    risk_evidence(),
                    live::SeededCircuitRiskReceiptSelection {
                        receipt: &forged,
                        sha256: &digest
                    },
                ))
                .await
                .is_err()
            );
            let mut changed = circuit.callbacks.clone();
            changed[0].seeded_equity += dec!(1);
            let (path, digest) = reseal(&change_callbacks(&changed), "circuit-wrong-equity");
            assert!(live::SeededCircuitRiskReceipt::read(&path, &digest).is_err());
            let mut changed = circuit.callbacks.clone();
            changed[0].actual_unpriced_balance += dec!(1);
            let (path, digest) = reseal(&change_callbacks(&changed), "circuit-wrong-floor");
            assert!(live::SeededCircuitRiskReceipt::read(&path, &digest).is_err());
            let mut changed = circuit.callbacks.clone();
            changed[0].quantity += dec!(1);
            let (path, digest) = reseal(&change_callbacks(&changed), "circuit-wrong-position");
            assert!(live::SeededCircuitRiskReceipt::read(&path, &digest).is_err());
            let mut changed = circuit.callbacks.clone();
            changed[0].retained.applied_fills = 2;
            let (path, digest) = reseal(&change_callbacks(&changed), "circuit-wrong-prefix");
            assert!(live::SeededCircuitRiskReceipt::read(&path, &digest).is_err());
            let mut changed = circuit.callbacks.clone();
            changed.reverse();
            let (path, digest) = reseal(&change_callbacks(&changed), "circuit-reversed");
            assert!(live::SeededCircuitRiskReceipt::read(&path, &digest).is_err());
            let mut changed = circuit.callbacks.clone();
            changed.pop();
            let (path, digest) = reseal(&change_callbacks(&changed), "circuit-missing");
            assert!(live::SeededCircuitRiskReceipt::read(&path, &digest).is_err());
            let projected_json = serde_json::to_string(&circuit.projected).unwrap();
            let mut changed = circuit.projected.clone();
            changed[0].state.account_tripped = !changed[0].state.account_tripped;
            let malformed = body.replace(
                &format!("\"projected\":{projected_json}"),
                &format!("\"projected\":{}", serde_json::to_string(&changed).unwrap()),
            );
            assert_ne!(body, malformed);
            let (path, digest) = reseal(&malformed, "circuit-alias-conflict");
            assert!(live::SeededCircuitRiskReceipt::read(&path, &digest).is_err());
            // An internally consistent alternative closing state is still
            // not proof of actual replay.
            changed[1].state.account_tripped = changed[0].state.account_tripped;
            let forged = body.replace(
                &format!("\"projected\":{projected_json}"),
                &format!("\"projected\":{}", serde_json::to_string(&changed).unwrap()),
            );
            assert_ne!(body, forged);
            let (path, digest) = reseal(&forged, "circuit-forged-closing");
            let forged = live::SeededCircuitRiskReceipt::read(&path, &digest).unwrap();
            assert!(
                Box::pin(selection.requalify_seeded_circuit_risk_receipt(
                    &mut store,
                    &fixture.url,
                    (Probe::new(0), Probe::new(0)),
                    risk_evidence(),
                    live::SeededCircuitRiskReceiptSelection {
                        receipt: &forged,
                        sha256: &digest
                    },
                ))
                .await
                .is_err()
            );
            let path = dir.join("circuit-noncanonical.json");
            std::fs::write(&path, format!("{bytes}\n")).unwrap();
            assert!(live::SeededCircuitRiskReceipt::read(&path, receipt.sha256()).is_err());
            let path = dir.join("circuit-oversized.json");
            std::fs::File::create(&path)
                .unwrap()
                .set_len(16 * 1024 * 1024 + 1)
                .unwrap();
            assert!(live::SeededCircuitRiskReceipt::read(&path, receipt.sha256()).is_err());
            assert_eq!(
                receipt,
                Box::pin(selection.inspect_seeded_circuit_risk_receipt(
                    &mut store,
                    &fixture.url,
                    (Probe::new(0), Probe::new(0)),
                    risk_evidence(),
                ))
                .await
                .unwrap()
            );
            (reopened, receipt.sha256().to_owned(), forged, digest)
        };
        let risk = Box::pin(selection.inspect_seeded_market_risk(
            &mut store,
            &fixture.url,
            (Probe::new(0), Probe::new(0)),
            risk_evidence(),
        ))
        .await
        .unwrap();
        assert_eq!(risk.execution_sha256, witness.sha256());
        assert_eq!(risk.transition_sha256, transition.sha256());
        assert_eq!(risk.opening_risk_sha256, od);
        assert_eq!(risk.closing_risk_sha256, cd);
        assert_eq!(risk.through, expected_cursor);
        assert_eq!(risk.projected.len(), 2);
        assert_eq!(risk.actual_closing.len(), 2);
        assert_eq!(risk.projected[0].state, risk.projected[1].state);
        assert_eq!(risk.projected[0].alias, risk.projected[1].alias);
        assert!(risk.projected[0].pre_trade);
        assert_eq!(risk.projected[0].index, 2);
        assert!(!risk.projected[1].pre_trade);
        assert_eq!(risk.projected[1].index, 0);
        assert_ne!(risk.projected, risk.actual_closing);
        // Independently script both market monitor histories using the
        // expected callback values, not the returned projected rows.
        use apexes_risk::MarketConditionEventMonitor;
        let reference = |config: apexes_risk::MarketConditionConfig,
                         equities: [rust_decimal::Decimal; 5]| {
            let (_, mut monitor, read) = apexes_risk::MarketConditionMonitor::new(config).split();
            for (record, equity) in records.iter().zip(equities) {
                let _ = monitor.on_market_event(&record.event);
                let _ = read.on_equity_update(equity);
            }
            read.inspect_checkpoint().unwrap()
        };
        let expected_seeded = reference(
            progression_market_config(true),
            [
                dec!(100300),
                dec!(100300),
                dec!(100309.9),
                dec!(100309.9),
                dec!(100309.79),
            ],
        );
        let expected_actual = reference(
            progression_market_config(true),
            [
                dec!(100001),
                dec!(100001),
                dec!(100010.9),
                dec!(100010.9),
                dec!(100010.79),
            ],
        );
        assert_eq!(risk.projected[0].state, expected_seeded);
        assert_eq!(risk.actual_closing[0].state, expected_actual);
        assert_eq!(
            risk.projected[0].state.symbols,
            risk.actual_closing[0].state.symbols
        );
        assert_eq!(
            risk,
            Box::pin(selection.inspect_seeded_market_risk(
                &mut store,
                &fixture.url,
                (Probe::new(0), Probe::new(0)),
                risk_evidence(),
            ))
            .await
            .unwrap()
        );
        if seeded_local {
            let expected_local = reference(
                local_config.clone(),
                [
                    dec!(100300),
                    dec!(100300),
                    dec!(100309.9),
                    dec!(100309.9),
                    dec!(100309.79),
                ],
            );
            let expected_actual_local = reference(
                local_config.clone(),
                [
                    dec!(100001),
                    dec!(100001),
                    dec!(100010.9),
                    dec!(100010.9),
                    dec!(100010.79),
                ],
            );
            assert_eq!(risk.projected_local.as_ref(), Some(&expected_local));
            assert_eq!(
                risk.actual_closing_local.as_ref(),
                Some(&expected_actual_local)
            );
            assert_eq!(
                captured.market_monitor.as_ref(),
                Some(&expected_actual_local)
            );
            assert_ne!(expected_local, expected_actual_local);
            assert_ne!(expected_local.config, expected_seeded.config);
            assert_ne!(expected_local.symbols, expected_seeded.symbols);
            let absent = live::ReceiptTransitionEvidence {
                market_monitor: None,
                ..inputs
            };
            let wrong = live::ReceiptTransitionEvidence {
                market_monitor: Some(&expected_local),
                ..inputs
            };
            let (_, _, fresh_wrong) =
                apexes_risk::MarketConditionMonitor::new(progression_market_config(true)).split();
            let fresh_wrong = fresh_wrong.inspect_checkpoint().unwrap();
            let substituted = live::ReceiptTransitionEvidence {
                market_monitor: Some(&fresh_wrong),
                ..inputs
            };
            for bad_inputs in [&absent, &wrong, &substituted] {
                assert!(
                    Box::pin(selection.inspect_seeded_market_risk(
                        &mut store,
                        &fixture.url,
                        (Probe::new(0), Probe::new(0)),
                        live::SeededMarketRiskEvidence {
                            transition: bad_inputs,
                            ..risk_evidence()
                        },
                    ))
                    .await
                    .is_err()
                );
            }
        } else {
            assert!(risk.projected_local.is_none());
            assert!(risk.actual_closing_local.is_none());
            let (_, _, extra) =
                apexes_risk::MarketConditionMonitor::new(local_config.clone()).split();
            let extra = extra.inspect_checkpoint().unwrap();
            let unexpected = live::ReceiptTransitionEvidence {
                market_monitor: Some(&extra),
                ..inputs
            };
            assert!(
                Box::pin(selection.inspect_seeded_market_risk(
                    &mut store,
                    &fixture.url,
                    (Probe::new(0), Probe::new(0)),
                    live::SeededMarketRiskEvidence {
                        transition: &unexpected,
                        ..risk_evidence()
                    },
                ))
                .await
                .is_err()
            );
        }
        for bad in [
            live::SeededMarketRiskEvidence {
                execution: live::SeededExecutionReceiptSelection {
                    sha256: &"0".repeat(64),
                    ..chosen
                },
                ..risk_evidence()
            },
            live::SeededMarketRiskEvidence {
                handoffs: live::RiskProgressionHandoffSelection {
                    opening: live::OpeningRiskReceiptSelection {
                        receipt: &opening_risk,
                        sha256: &"0".repeat(64),
                    },
                    closing: handoffs().closing,
                },
                ..risk_evidence()
            },
            live::SeededMarketRiskEvidence {
                handoffs: live::RiskProgressionHandoffSelection {
                    opening: handoffs().opening,
                    closing: live::ClosingRiskReceiptSelection {
                        receipt: &closing_risk,
                        sha256: &"0".repeat(64),
                    },
                },
                ..risk_evidence()
            },
        ] {
            assert!(
                Box::pin(selection.inspect_seeded_market_risk(
                    &mut store,
                    &fixture.url,
                    (Probe::new(0), Probe::new(0)),
                    bad,
                ))
                .await
                .is_err()
            );
        }
        {
            let market_receipt = Box::pin(selection.inspect_seeded_market_risk_receipt(
                &mut store,
                &fixture.url,
                (Probe::new(0), Probe::new(0)),
                risk_evidence(),
            ))
            .await
            .unwrap();
            assert_eq!(market_receipt.projection(), &risk);
            let market_path = dir.join("seeded-market-risk.json");
            market_receipt.write_new(&market_path).unwrap();
            assert!(market_receipt.write_new(&market_path).is_err());
            assert!(live::SeededMarketRiskReceipt::read(&market_path, &"0".repeat(64)).is_err());
            let retained_market =
                live::SeededMarketRiskReceipt::read(&market_path, market_receipt.sha256()).unwrap();
            assert_eq!(retained_market, market_receipt);
            let selected_market = live::SeededMarketRiskReceiptSelection {
                receipt: &retained_market,
                sha256: market_receipt.sha256(),
            };
            Box::pin(selection.requalify_seeded_market_risk_receipt(
                &mut store,
                &fixture.url,
                (Probe::new(0), Probe::new(0)),
                risk_evidence(),
                selected_market,
            ))
            .await
            .unwrap();
            assert!(
                Box::pin(selection.requalify_seeded_market_risk_receipt(
                    &mut store,
                    &fixture.url,
                    (Probe::new(0), Probe::new(0)),
                    risk_evidence(),
                    live::SeededMarketRiskReceiptSelection {
                        sha256: &"0".repeat(64),
                        ..selected_market
                    },
                ))
                .await
                .is_err()
            );
            let combined_selection = live::CombinedSeededRiskSelection {
                market: selected_market,
                circuit: live::SeededCircuitRiskReceiptSelection {
                    receipt: &retained_circuit,
                    sha256: &circuit_digest,
                },
            };
            let instances = || {
                (
                    (Probe::new(0), Probe::new(0)),
                    (Probe::new(0), Probe::new(0)),
                )
            };
            let combined = Box::pin(selection.inspect_combined_seeded_risk(
                &mut store,
                &fixture.url,
                instances(),
                risk_evidence(),
                combined_selection,
            ))
            .await
            .unwrap();
            assert_eq!(combined.market, risk);
            assert_eq!(combined.circuit, circuit);
            assert_eq!(combined.market_sha256, market_receipt.sha256());
            assert_eq!(combined.circuit_sha256, circuit_digest);
            assert_eq!(combined.boundary, *selection.receipt());
            assert_eq!(combined.predecessor, *previous.receipt());
            assert_eq!(combined.owner_fingerprint, OWNER_SHA256);
            assert_eq!(combined.opening_mark_sha256, seed.receipt_sha256);
            assert_eq!(combined.unprojected_slots.len(), 3);
            use live::{RiskSlotRole as Role, UnprojectedRiskKind as Kind};
            assert_eq!(
                combined
                    .unprojected_slots
                    .iter()
                    .map(|s| (s.role, s.index, s.kind))
                    .collect::<Vec<_>>(),
                vec![
                    (Role::PreTrade, 0, Kind::Limits),
                    (Role::PreTrade, 3, Kind::Margin),
                    (Role::Position, 0, Kind::Margin)
                ]
            );
            assert_eq!(
                combined.unprojected_slots[1].alias,
                combined.unprojected_slots[2].alias
            );
            assert_eq!(
                combined,
                Box::pin(selection.inspect_combined_seeded_risk(
                    &mut store,
                    &fixture.url,
                    instances(),
                    risk_evidence(),
                    combined_selection,
                ))
                .await
                .unwrap()
            );
            for bad in [
                live::CombinedSeededRiskSelection {
                    market: live::SeededMarketRiskReceiptSelection {
                        sha256: &"0".repeat(64),
                        ..selected_market
                    },
                    ..combined_selection
                },
                live::CombinedSeededRiskSelection {
                    circuit: live::SeededCircuitRiskReceiptSelection {
                        sha256: &"0".repeat(64),
                        ..combined_selection.circuit
                    },
                    ..combined_selection
                },
                live::CombinedSeededRiskSelection {
                    circuit: live::SeededCircuitRiskReceiptSelection {
                        receipt: &forged_circuit,
                        sha256: &forged_circuit_digest,
                    },
                    ..combined_selection
                },
            ] {
                assert!(
                    Box::pin(selection.inspect_combined_seeded_risk(
                        &mut store,
                        &fixture.url,
                        instances(),
                        risk_evidence(),
                        bad,
                    ))
                    .await
                    .is_err()
                );
            }
            Box::pin(verify_combined_seeded_risk_receipt(
                &selection,
                &mut store,
                &fixture.url,
                &dir,
                risk_evidence,
                combined_selection,
                (
                    &combined,
                    live::SeededCircuitRiskReceiptSelection {
                        receipt: &forged_circuit,
                        sha256: &forged_circuit_digest,
                    },
                    &captured,
                ),
            ))
            .await;
            let market_bytes = std::fs::read_to_string(&market_path).unwrap();
            let market_body = market_bytes
                .strip_prefix("{\"body\":")
                .unwrap()
                .rsplit_once(",\"sha256\":")
                .unwrap()
                .0;
            let reseal_market = |body: &str, name: &str| {
                use sha2::{Digest, Sha256};
                let mut hash = Sha256::new();
                hash.update(b"apexes-seeded-market-risk-receipt-v1:");
                hash.update(body.as_bytes());
                let digest = format!("{:x}", hash.finalize());
                let path = dir.join(format!("{name}.json"));
                std::fs::write(
                    &path,
                    format!("{{\"body\":{body},\"sha256\":\"{digest}\"}}"),
                )
                .unwrap();
                (path, digest)
            };
            // Substituting actual snapshots for the projected ones can be
            // structurally consistent. It must fail fresh qualification.
            let projection_json = serde_json::to_string(&risk.projected).unwrap();
            let actual_json = serde_json::to_string(&risk.actual_closing).unwrap();
            let substituted = market_body.replace(
                &format!("\"projected\":{projection_json}"),
                &format!("\"projected\":{actual_json}"),
            );
            assert_ne!(market_body, substituted);
            let (path, digest) = reseal_market(&substituted, "market-substitution");
            assert!(live::SeededMarketRiskReceipt::read(&path, market_receipt.sha256()).is_err());
            let substituted = live::SeededMarketRiskReceipt::read(&path, &digest).unwrap();
            assert!(
                Box::pin(selection.requalify_seeded_market_risk_receipt(
                    &mut store,
                    &fixture.url,
                    (Probe::new(0), Probe::new(0)),
                    risk_evidence(),
                    live::SeededMarketRiskReceiptSelection {
                        receipt: &substituted,
                        sha256: &digest
                    },
                ))
                .await
                .is_err()
            );
            // A changed handoff digest alone also cannot establish provenance.
            assert!(
                Box::pin(selection.inspect_combined_seeded_risk(
                    &mut store,
                    &fixture.url,
                    instances(),
                    risk_evidence(),
                    live::CombinedSeededRiskSelection {
                        market: live::SeededMarketRiskReceiptSelection {
                            receipt: &substituted,
                            sha256: &digest
                        },
                        ..combined_selection
                    },
                ))
                .await
                .is_err()
            );
            let bad_handoff = market_body.replace(&cd, &"f".repeat(64));
            assert_ne!(market_body, bad_handoff);
            let (path, digest) = reseal_market(&bad_handoff, "market-bad-handoff");
            let substituted = live::SeededMarketRiskReceipt::read(&path, &digest).unwrap();
            assert!(
                Box::pin(selection.requalify_seeded_market_risk_receipt(
                    &mut store,
                    &fixture.url,
                    (Probe::new(0), Probe::new(0)),
                    risk_evidence(),
                    live::SeededMarketRiskReceiptSelection {
                        receipt: &substituted,
                        sha256: &digest
                    },
                ))
                .await
                .is_err()
            );
            assert!(
                Box::pin(selection.inspect_combined_seeded_risk(
                    &mut store,
                    &fixture.url,
                    instances(),
                    risk_evidence(),
                    live::CombinedSeededRiskSelection {
                        market: live::SeededMarketRiskReceiptSelection {
                            receipt: &substituted,
                            sha256: &digest
                        },
                        ..combined_selection
                    },
                ))
                .await
                .is_err()
            );
            let mut malformed = risk.projected.clone();
            malformed[0].alias = 511;
            let changed = market_body.replace(
                &format!("\"projected\":{projection_json}"),
                &format!(
                    "\"projected\":{}",
                    serde_json::to_string(&malformed).unwrap()
                ),
            );
            assert_ne!(market_body, changed);
            let (path, digest) = reseal_market(&changed, "market-bad-alias");
            assert!(live::SeededMarketRiskReceipt::read(&path, &digest).is_err());
            if seeded_local {
                let local = serde_json::to_string(&risk.projected_local).unwrap();
                let actual_local = serde_json::to_string(&risk.actual_closing_local).unwrap();
                let missing = market_body.replace(
                    &format!("\"projected_local\":{local}"),
                    "\"projected_local\":null",
                );
                assert_ne!(market_body, missing);
                let (path, digest) = reseal_market(&missing, "market-missing-local");
                assert!(live::SeededMarketRiskReceipt::read(&path, &digest).is_err());
                let substituted = market_body.replace(
                    &format!("\"projected_local\":{local}"),
                    &format!("\"projected_local\":{actual_local}"),
                );
                assert_ne!(market_body, substituted);
                let (path, digest) = reseal_market(&substituted, "market-local-substitution");
                let substituted = live::SeededMarketRiskReceipt::read(&path, &digest).unwrap();
                assert!(
                    Box::pin(selection.requalify_seeded_market_risk_receipt(
                        &mut store,
                        &fixture.url,
                        (Probe::new(0), Probe::new(0)),
                        risk_evidence(),
                        live::SeededMarketRiskReceiptSelection {
                            receipt: &substituted,
                            sha256: &digest
                        },
                    ))
                    .await
                    .is_err()
                );
            }
            let noncanonical_market = dir.join("market-noncanonical.json");
            std::fs::write(&noncanonical_market, format!("{market_bytes}\n")).unwrap();
            assert!(
                live::SeededMarketRiskReceipt::read(&noncanonical_market, market_receipt.sha256())
                    .is_err()
            );
            let oversized_market = dir.join("market-oversized.json");
            std::fs::File::create(&oversized_market)
                .unwrap()
                .set_len(16 * 1024 * 1024 + 1)
                .unwrap();
            assert!(
                live::SeededMarketRiskReceipt::read(&oversized_market, market_receipt.sha256())
                    .is_err()
            );
            assert_eq!(
                market_receipt,
                Box::pin(selection.inspect_seeded_market_risk_receipt(
                    &mut store,
                    &fixture.url,
                    (Probe::new(0), Probe::new(0)),
                    risk_evidence(),
                ))
                .await
                .unwrap()
            );
        }
        // Valid canonical bytes with a recomputed digest are not independent
        // provenance. Change a source timestamp within its freshness window.
        let bytes = std::fs::read_to_string(&path).unwrap();
        let body = bytes
            .strip_prefix("{\"body\":")
            .unwrap()
            .rsplit_once(",\"sha256\":")
            .unwrap()
            .0;
        let old_source = format!(
            "\"source_at\":{}",
            serde_json::to_string(&bnb_source).unwrap()
        );
        let new_source = format!(
            "\"source_at\":{}",
            serde_json::to_string(&(bnb_source + chrono::TimeDelta::seconds(1))).unwrap()
        );
        assert!(body.contains(&old_source));
        use sha2::{Digest, Sha256};
        let reseal = |body: &str, path: &std::path::Path| {
            let mut hash = Sha256::new();
            hash.update(b"apexes-seeded-execution-equity-receipt-v1:");
            hash.update(body.as_bytes());
            let digest = format!("{:x}", hash.finalize());
            std::fs::write(path, format!("{{\"body\":{body},\"sha256\":\"{digest}\"}}")).unwrap();
            digest
        };
        let forged_body = body.replace(&old_source, &new_source);
        let forged_path = dir.join("forged-execution.json");
        let forged_digest = reseal(&forged_body, &forged_path);
        assert!(live::SeededExecutionReceipt::read(&forged_path, witness.sha256()).is_err());
        let forged = live::SeededExecutionReceipt::read(&forged_path, &forged_digest).unwrap();
        assert!(
            Box::pin(selection.requalify_seeded_execution_receipt(
                &mut store,
                &fixture.url,
                (Probe::new(0), Probe::new(0)),
                &inputs,
                seed,
                live::SeededExecutionReceiptSelection {
                    receipt: &forged,
                    sha256: &forged_digest
                },
            ))
            .await
            .is_err()
        );
        // Even with a correctly recomputed checksum, malformed application
        // prefixes, sample arithmetic and cursor coverage fail structurally.
        let prefix = witness.fill_prefixes();
        let first_id = serde_json::to_string(&prefix[0].fill_id).unwrap();
        let second_id = serde_json::to_string(&prefix[1].fill_id).unwrap();
        for (name, changed) in [
            ("duplicate-fill", body.replace(&second_id, &first_id)),
            (
                "out-of-range-prefix",
                body.replacen("\"observations\":4", "\"observations\":6", 1),
            ),
            (
                "wrong-sample-equity",
                body.replacen("\"equity\":\"100300\"", "\"equity\":\"100301\"", 1),
            ),
            (
                "wrong-sample-ordinal",
                body.replacen("\"observation\":1", "\"observation\":2", 1),
            ),
        ] {
            assert_ne!(changed, body);
            let malformed = dir.join(format!("{name}.json"));
            let digest = reseal(&changed, &malformed);
            assert!(
                live::SeededExecutionReceipt::read(&malformed, &digest).is_err(),
                "{name}"
            );
        }
        // A different selected transition digest is structurally possible
        // but cannot be substituted for the actual qualified transition.
        let altered_transition = body.replace(transition.sha256(), &"f".repeat(64));
        assert_ne!(altered_transition, body);
        let altered_path = dir.join("altered-transition.json");
        let altered_digest = reseal(&altered_transition, &altered_path);
        let altered = live::SeededExecutionReceipt::read(&altered_path, &altered_digest).unwrap();
        assert!(
            Box::pin(selection.requalify_seeded_execution_receipt(
                &mut store,
                &fixture.url,
                (Probe::new(0), Probe::new(0)),
                &inputs,
                seed,
                live::SeededExecutionReceiptSelection {
                    receipt: &altered,
                    sha256: &altered_digest
                },
            ))
            .await
            .is_err()
        );
        let noncanonical = dir.join("noncanonical-execution.json");
        std::fs::write(&noncanonical, format!("{bytes}\n")).unwrap();
        assert!(live::SeededExecutionReceipt::read(&noncanonical, witness.sha256()).is_err());
        let oversized = dir.join("oversized-execution.json");
        std::fs::File::create(&oversized)
            .unwrap()
            .set_len(16 * 1024 * 1024 + 1)
            .unwrap();
        assert!(live::SeededExecutionReceipt::read(&oversized, witness.sha256()).is_err());
        // A fresh independent issue must still reproduce the original bytes.
        assert_eq!(
            witness,
            Box::pin(selection.inspect_seeded_execution_receipt(
                &mut store,
                &fixture.url,
                (Probe::new(0), Probe::new(0)),
                &inputs,
                seed,
            ))
            .await
            .unwrap()
        );
        transition
            .compare(
                &Box::pin(selection.inspect_receipt_bound_transition(
                    &mut store,
                    &fixture.url,
                    (Probe::new(0), Probe::new(0)),
                    &inputs,
                ))
                .await
                .unwrap(),
            )
            .unwrap();
        assert_eq!(fixture.claim_count().await, 1);
        store
            .verify_coherent_boundary(selection.receipt())
            .await
            .unwrap();
        std::fs::remove_dir_all(dir).unwrap();
        drop(store);
        fixture.cleanup().await;
        return;
    }
    let witness = Box::pin(selection.inspect_receipt_bound_risk_progression(
        &mut store,
        &fixture.url,
        (Probe::new(0), Probe::new(0)),
        &inputs,
        handoffs(),
    ))
    .await
    .unwrap();
    assert_eq!(
        captured.order_acceptances.as_ref().unwrap().len(),
        count as usize
    );
    assert_eq!(
        captured.risk_fill_observations.as_ref().unwrap().len(),
        count as usize
    );
    assert_eq!(
        captured.equity_observations.as_ref().unwrap()[0].valuation,
        Some(quote)
    );
    assert!(
        captured.margin_ticks.as_ref().unwrap()[0]
            .statuses
            .is_empty()
    );
    let risk = captured.registered_risk.as_ref().unwrap();
    let cumulative_count = count * if second_run { 2 } else { 1 };
    let cumulative_volume = if rounded_open {
        dec!(1.5)
    } else if native_sell {
        dec!(1.998) * if second_run { dec!(2) } else { dec!(1) }
    } else if accumulated {
        dec!(3.998) * if second_run { dec!(2) } else { dec!(1) }
    } else if base_fee {
        (buy_quantity + sell_quantity) * if second_run { dec!(2) } else { dec!(1) }
    } else {
        rust_decimal::Decimal::from(cumulative_count)
    };
    assert!(
        matches!(&risk.pre_trade[0], apexes_risk::RegisteredRiskState::Limits(s) if s.trade_count == cumulative_count as u32 && s.traded_volume == cumulative_volume)
    );
    if successor != Some(SuccessorCoverage::Limits) {
        assert!(
            matches!(&risk.pre_trade[1], apexes_risk::RegisteredRiskState::Circuit(s) if s.account_tripped != roundtrip)
        );
        assert!(
            matches!(&risk.pre_trade[2], apexes_risk::RegisteredRiskState::MarketCondition(s) if s.symbols.len()==1)
        );
    }
    if rounded_open {
        let samples = captured.equity_observations.as_ref().unwrap();
        assert_eq!(
            samples.iter().map(|s| s.applied_fills).collect::<Vec<_>>(),
            vec![0, 1, 1, 2]
        );
        assert_eq!(
            samples
                .iter()
                .map(|s| s.valuation.unwrap())
                .collect::<Vec<_>>(),
            [
                dec!(100000),
                dec!(100009.88978),
                dec!(100009.88978),
                dec!(100009.83478)
            ]
        );
        let ledger = captured.ledger.as_ref().unwrap();
        assert_eq!(
            ledger.balances,
            vec![("BTC".into(), dec!(0.498498)), ("USDT".into(), dec!(99955))]
        );
        let basis = dec!(100) / dec!(0.998998);
        let realized = (dec!(110) - basis) * dec!(0.5) - basis * dec!(0.0005);
        assert_eq!(ledger.positions[0].quantity, dec!(0.498498));
        assert_eq!(ledger.positions[0].average_entry_price, basis);
        assert_eq!(ledger.realized_pnl, vec![("BTCUSDT".into(), realized)]);
        let attribution = ledger.fee_valuation.as_ref().unwrap();
        let account = &attribution.accounts[0];
        assert_eq!(account.gross_quantity, dec!(0.5));
        assert_eq!(account.entry, dec!(100));
        assert_eq!(account.gross_realized, dec!(5));
        assert_eq!(account.historical_fee, total_fee);
        assert_eq!(account.fees, vec![("BTC".into(), dec!(0.001502))]);
        assert_eq!(
            account.gross_realized + account.gross_quantity * dec!(10) - marked_fee,
            dec!(9.83478)
        );
        let decisions = attribution.decisions.as_ref().unwrap();
        assert_eq!(decisions.len(), 2);
        for (d, (fee, value)) in decisions
            .iter()
            .zip([(dec!(0.001002), dec!(0.1002)), (dec!(0.0005), dec!(0.055))])
        {
            assert_eq!(d.asset, "BTC");
            assert_eq!(d.fee, fee);
            assert_eq!(d.value, Some(value));
            assert_eq!(
                d.source,
                apexes_backtest::fee_evidence::FeeDecisionSource::Base
            );
            assert!(!d.external_fee);
        }
        assert_eq!(
            captured
                .risk_fill_observations
                .as_ref()
                .unwrap()
                .iter()
                .map(|f| f.positions.clone())
                .collect::<Vec<_>>(),
            vec![
                vec![("BTCUSDT".into(), dec!(0.998998))],
                vec![("BTCUSDT".into(), dec!(0.498498))]
            ]
        );
        assert_eq!(
            captured
                .fill_observation_prefixes
                .as_ref()
                .unwrap()
                .iter()
                .map(|p| p.observations)
                .collect::<Vec<_>>(),
            vec![1, 3]
        );
    } else if native_sell {
        let samples = captured.equity_observations.as_ref().unwrap();
        assert_eq!(
            samples.iter().map(|s| s.applied_fills).collect::<Vec<_>>(),
            vec![0, 1, 1, 2, 2, 3]
        );
        assert_eq!(
            samples
                .iter()
                .map(|s| s.valuation.unwrap())
                .collect::<Vec<_>>(),
            [
                dec!(0),
                dec!(9.88978),
                dec!(9.88978),
                dec!(-0.13518),
                dec!(-0.13518),
                dec!(-0.18)
            ]
            .map(|d| quote + d)
        );
        let ledger = captured.ledger.as_ref().unwrap();
        assert!(ledger.positions.iter().all(|p| p.quantity.is_zero()));
        assert_eq!(
            ledger.balances,
            vec![("BTC".into(), dec!(0)), ("USDT".into(), quote + net)]
        );
        let basis = dec!(100) / dec!(0.998998);
        let mut realized = (dec!(110) - basis) * dec!(0.5);
        realized -= basis * dec!(0.0005);
        realized += (dec!(90) - basis) * dec!(0.498);
        realized -= basis * dec!(0.000498);
        assert_eq!(ledger.positions[0].average_entry_price, basis);
        assert_eq!(ledger.realized_pnl, vec![("BTCUSDT".into(), realized)]);
        let attribution = ledger.fee_valuation.as_ref().unwrap();
        let account = &attribution.accounts[0];
        assert_eq!(account.gross_quantity, dec!(0.002));
        assert_eq!(account.gross_realized, dec!(0.02));
        assert_eq!(account.entry, dec!(100));
        assert_eq!(account.historical_fee, total_fee);
        assert_eq!(account.fees, vec![("BTC".into(), dec!(0.002))]);
        assert_eq!(
            account.gross_realized + account.gross_quantity * (dec!(90) - account.entry)
                - marked_fee,
            net
        );
        assert_eq!(account.missing_execution_valuations, 0);
        assert!(account.external_fees.is_empty());
        let decisions = attribution.decisions.as_ref().unwrap();
        assert_eq!(decisions.len(), 3);
        for (d, (fee, value)) in decisions.iter().zip([
            (dec!(0.001002), dec!(0.1002)),
            (dec!(0.0005), dec!(0.055)),
            (dec!(0.000498), dec!(0.04482)),
        ]) {
            assert_eq!(d.asset, "BTC");
            assert_eq!(d.fee, fee);
            assert_eq!(d.value, Some(value));
            assert_eq!(
                d.source,
                apexes_backtest::fee_evidence::FeeDecisionSource::Base
            );
            assert!(!d.external_fee);
        }
        assert_eq!(
            captured
                .risk_fill_observations
                .as_ref()
                .unwrap()
                .iter()
                .map(|f| f
                    .positions
                    .iter()
                    .find(|(s, _)| s == "BTCUSDT")
                    .map_or(dec!(0), |(_, q)| *q))
                .collect::<Vec<_>>(),
            vec![dec!(0.998998), dec!(0.498498), dec!(0)]
        );
        assert_eq!(
            captured
                .fill_observation_prefixes
                .as_ref()
                .unwrap()
                .iter()
                .map(|p| p.observations)
                .collect::<Vec<_>>(),
            vec![1, 3, 5]
        );
    } else if accumulated {
        let samples = captured.equity_observations.as_ref().unwrap();
        assert_eq!(
            samples.iter().map(|s| s.applied_fills).collect::<Vec<_>>(),
            vec![0, 1, 1, 2, 2, 3, 3, 4]
        );
        assert_eq!(
            samples
                .iter()
                .map(|s| s.valuation.unwrap())
                .collect::<Vec<_>>(),
            if interleaved {
                [
                    dec!(0),
                    dec!(9.89),
                    dec!(9.89),
                    dec!(6.342),
                    dec!(6.342),
                    dec!(-13.235),
                    dec!(-13.235),
                    dec!(-13.36982),
                ]
            } else {
                [
                    dec!(0),
                    dec!(1.898),
                    dec!(1.898),
                    dec!(17.78),
                    dec!(17.78),
                    dec!(-12.235),
                    dec!(-12.235),
                    dec!(-12.36982),
                ]
            }
            .map(|d| quote + d)
        );
        let ledger = captured.ledger.as_ref().unwrap();
        assert!(ledger.positions.iter().all(|p| p.quantity.is_zero()));
        assert_eq!(
            ledger.balances,
            vec![("BTC".into(), dec!(0)), ("USDT".into(), quote + net)]
        );
        let attribution = ledger.fee_valuation.as_ref().unwrap();
        let account = &attribution.accounts[0];
        assert_eq!(account.gross_quantity, dec!(0.002));
        assert_eq!(
            account.gross_realized,
            if interleaved {
                dec!(-12.976)
            } else {
                dec!(-11.978)
            }
        );
        assert_eq!(
            account.entry,
            if interleaved { dec!(102) } else { dec!(101) }
        );
        assert_eq!(account.historical_fee, total_fee);
        assert_eq!(
            account.fees,
            vec![("BTC".into(), dec!(0.002)), ("USDT".into(), dec!(0.18982))]
        );
        assert_eq!(
            account.gross_realized + account.gross_quantity * (dec!(90) - account.entry)
                - marked_fee,
            net
        );
        assert_eq!(account.missing_execution_valuations, 0);
        assert!(account.external_fees.is_empty());
        let decisions = attribution.decisions.as_ref().unwrap();
        assert_eq!(decisions.len(), 4);
        use apexes_backtest::fee_evidence::FeeDecisionSource;
        let expected_decisions = if interleaved {
            [
                ("BTC", dec!(0.001), dec!(0.1), FeeDecisionSource::Base),
                ("USDT", dec!(0.055), dec!(0.055), FeeDecisionSource::Quote),
                ("BTC", dec!(0.001), dec!(0.103), FeeDecisionSource::Base),
                (
                    "USDT",
                    dec!(0.13482),
                    dec!(0.13482),
                    FeeDecisionSource::Quote,
                ),
            ]
        } else {
            [
                ("BTC", dec!(0.001), dec!(0.1), FeeDecisionSource::Base),
                ("BTC", dec!(0.001), dec!(0.102), FeeDecisionSource::Base),
                ("USDT", dec!(0.055), dec!(0.055), FeeDecisionSource::Quote),
                (
                    "USDT",
                    dec!(0.13482),
                    dec!(0.13482),
                    FeeDecisionSource::Quote,
                ),
            ]
        };
        for (decision, (asset, fee, value, expected_source)) in
            decisions.iter().zip(expected_decisions)
        {
            assert_eq!(decision.asset, asset);
            assert_eq!(decision.fee, fee);
            assert_eq!(decision.value, Some(value));
            assert_eq!(decision.source, expected_source);
            assert!(!decision.external_fee);
        }
        // The locked runtime rounds book value at the intermediate
        // acquisition. The independent reference already qualified the
        // retained basis and P&L exactly.
        let first_basis = dec!(100) / dec!(0.999);
        let (basis, partial_basis) = if interleaved {
            (
                (dec!(0.499) * first_basis + dec!(103)) / dec!(1.498),
                first_basis,
            )
        } else {
            let basis = (dec!(0.999) * first_basis + dec!(102)) / dec!(1.998);
            (basis, basis)
        };
        let realized = (dec!(110) - partial_basis) * dec!(0.5) + (dec!(90) - basis) * dec!(1.498);
        assert_eq!(ledger.positions[0].average_entry_price, basis);
        assert_eq!(ledger.realized_pnl, vec![("BTCUSDT".into(), realized)]);
        assert_eq!(
            captured
                .risk_fill_observations
                .as_ref()
                .unwrap()
                .iter()
                .map(|f| f
                    .positions
                    .iter()
                    .find(|(s, _)| s == "BTCUSDT")
                    .map_or(dec!(0), |(_, q)| *q))
                .collect::<Vec<_>>(),
            if interleaved {
                vec![dec!(0.999), dec!(0.499), dec!(1.498), dec!(0)]
            } else {
                vec![dec!(0.999), dec!(1.998), dec!(1.498), dec!(0)]
            }
        );
        assert_eq!(
            captured
                .fill_observation_prefixes
                .as_ref()
                .unwrap()
                .iter()
                .map(|p| p.observations)
                .collect::<Vec<_>>(),
            vec![1, 3, 5, 7]
        );
    } else if roundtrip {
        let samples = captured.equity_observations.as_ref().unwrap();
        assert_eq!(
            samples.iter().map(|s| s.applied_fills).collect::<Vec<_>>(),
            vec![0, 1, 1, 2]
        );
        assert_eq!(
            samples
                .iter()
                .map(|s| s.valuation.unwrap())
                .collect::<Vec<_>>(),
            vec![
                quote,
                quote + post_buy_gain,
                quote + post_buy_gain,
                quote + net
            ]
        );
        assert_eq!(
            samples[1].inputs,
            vec![
                apexes_backtest::observation_receipt::EquityBalanceInput {
                    asset: "BTC".into(),
                    balance: sell_quantity,
                    mark: Some(dec!(110))
                },
                apexes_backtest::observation_receipt::EquityBalanceInput {
                    asset: "USDT".into(),
                    balance: quote - buy_cost - buy_quote_fee,
                    mark: None
                },
            ]
        );
        let ledger = captured.ledger.as_ref().unwrap();
        assert!(ledger.positions.iter().all(|p| p.quantity.is_zero()));
        let ledger_realized = (dec!(110) - buy_cost / sell_quantity) * sell_quantity;
        assert_eq!(
            ledger.realized_pnl,
            vec![("BTCUSDT".into(), ledger_realized)]
        );
        if fee_bearing {
            use apexes_backtest::fee_evidence::FeeDecisionSource;
            let attribution = ledger.fee_valuation.as_ref().unwrap();
            let account = &attribution.accounts[0];
            assert_eq!(account.gross_quantity, buy_quantity - sell_quantity);
            assert_eq!(account.gross_realized, dec!(10) * sell_quantity);
            let expected_fees = if base_fee {
                vec![("BTC".into(), buy_fee), ("USDT".into(), sell_fee)]
            } else {
                vec![("USDT".into(), total_fee)]
            };
            assert_eq!(account.fees, expected_fees);
            assert_eq!(account.historical_fee, total_fee);
            if base_fee {
                if repeating {
                    assert_eq!(
                        ledger.positions[0].average_entry_price,
                        dec!(100.10010010010010010010010010)
                    );
                    assert_eq!(ledger_realized, dec!(9.89));
                    assert_eq!(total_fee, dec!(0.20989));
                    assert_eq!(marked_fee, dec!(0.21989));
                    assert_eq!(net, dec!(9.78011));
                } else {
                    assert_eq!(ledger_realized, dec!(9.90));
                    assert_eq!(total_fee, dec!(0.21));
                    assert_eq!(marked_fee, dec!(0.22));
                    assert_eq!(net, dec!(9.79));
                }
                assert_eq!(account.gross_quantity, dec!(0.001));
                assert_eq!(
                    captured.risk_fill_observations.as_ref().unwrap()[0].positions,
                    vec![("BTCUSDT".into(), sell_quantity)]
                );
            }
            assert_eq!(
                account.gross_realized + account.gross_quantity * dec!(10) - marked_fee,
                net
            );
            assert_eq!(account.missing_execution_valuations, 0);
            assert!(account.external_fees.is_empty());
            let decisions = attribution.decisions.as_ref().unwrap();
            assert_eq!(decisions.len(), 2);
            for (i, (decision, fee)) in decisions.iter().zip([buy_fee, sell_fee]).enumerate() {
                let is_base = base_fee && i == 0;
                assert_eq!(decision.asset, if is_base { "BTC" } else { "USDT" });
                assert_eq!(decision.fee, fee);
                assert_eq!(
                    decision.value,
                    Some(if is_base { buy_fee_value } else { fee })
                );
                assert_eq!(
                    decision.source,
                    if is_base {
                        FeeDecisionSource::Base
                    } else {
                        FeeDecisionSource::Quote
                    }
                );
                assert!(!decision.external_fee);
            }
        }
        assert_eq!(
            ledger.balances,
            vec![("BTC".into(), dec!(0)), ("USDT".into(), quote + net)]
        );
        assert_eq!(
            captured
                .fill_observation_prefixes
                .as_ref()
                .unwrap()
                .iter()
                .map(|p| p.observations)
                .collect::<Vec<_>>(),
            vec![1, 3]
        );
    }
    if fee_bearing {
        // Independently retained fee totals must match both actual fill
        // attribution and the selected closing mark evidence.
        let mut wrong_marks = marks.clone();
        if base_fee {
            // Keeping the execution fee valuation at the closing mark
            // would erase the actual base-fee revaluation.
            wrong_marks.symbols[0].fee_at_mark = total_fee;
            wrong_marks.symbols[0].fee_revaluation = dec!(0);
        } else {
            wrong_marks.symbols[0].fee_at_execution = dec!(0);
            wrong_marks.symbols[0].fee_at_mark = dec!(0);
        }
        let wrong_inputs = live::ReceiptTransitionEvidence {
            instruments: inputs.instruments,
            collections: live::OpeningClosingEvidenceSelection {
                opening: &opening_wallet,
                opening_sha256: opening_wallet.sha256(),
                tracked_balances: &tracked,
                closing: &closing_wallet,
                closing_sha256: closing_wallet.sha256(),
            },
            positions: &positions,
            fees: &fees,
            marks: &wrong_marks,
            conversion: &conversion,
            observations: &observations,
            registered_risk: Some(&pristine),
            market_monitor: pristine_local.as_ref(),
            margin_tiers: None,
        };
        assert!(matches!(
            Box::pin(selection.inspect_receipt_bound_risk_progression(
                &mut store,
                &fixture.url,
                (Probe::new(0), Probe::new(0)),
                &wrong_inputs,
                handoffs(),
            ))
            .await,
            Err(live::CoherentInspectionError::Ledger(
                live::LedgerContinuityError::FeeMismatch
            ))
        ));
        assert_eq!(fixture.claim_count().await, 1);
    }
    let path = dir.join("witness.json");
    witness.write_new(&path).unwrap();
    let reopened = live::RiskProgressionWitness::read(&path, witness.sha256()).unwrap();
    reopened
        .compare(
            &Box::pin(selection.inspect_receipt_bound_risk_progression(
                &mut store,
                &fixture.url,
                (Probe::new(0), Probe::new(0)),
                &inputs,
                handoffs(),
            ))
            .await
            .unwrap(),
        )
        .unwrap();
    if let Some(prior) = predecessor {
        Box::pin(qualify_two_executed_boundaries(
            prior,
            &fixture,
            &mut store,
            &selection,
            &inputs,
            &reopened,
            handoffs(),
            &source.terminals,
            quote + net,
            &dir,
        ))
        .await;
    } else if successor.is_some_and(SuccessorCoverage::two_executed) {
        let cases = if fee_bearing {
            vec![ExecutionReuse::Disjoint]
        } else {
            vec![
                ExecutionReuse::Disjoint,
                ExecutionReuse::Trade,
                ExecutionReuse::Order,
            ]
        };
        for reuse in cases {
            run_execution_progression(
                true,
                successor,
                Some(ExecutedPredecessor {
                    fixture: &fixture,
                    store: &mut store,
                    selection: &selection,
                    evidence: &inputs,
                    progression: &reopened,
                    handoffs: handoffs(),
                    first_at: at,
                    terminals: &source.terminals,
                    reuse,
                }),
                false,
                false,
                SeededChain::Single,
            )
            .await;
        }
    } else if let Some(coverage) = successor {
        let cases = if coverage == SuccessorCoverage::RoundedOpen {
            vec![
                ExecutedSuccessorCase::MissingOpeningMark,
                ExecutedSuccessorCase::Matching,
            ]
        } else if coverage == SuccessorCoverage::Registered {
            vec![
                ExecutedSuccessorCase::Matching,
                ExecutedSuccessorCase::ResetMarket,
                ExecutedSuccessorCase::ChangedCircuit,
                ExecutedSuccessorCase::ChangedMargin,
            ]
        } else {
            vec![
                ExecutedSuccessorCase::Matching,
                ExecutedSuccessorCase::ResetRisk,
                ExecutedSuccessorCase::AlteredAllocation,
            ]
        };
        for case in cases {
            Box::pin(qualify_executed_successor(
                &fixture,
                &mut store,
                &selection,
                &inputs,
                &reopened,
                handoffs(),
                &source.source,
                at,
                coverage,
                case,
                &dir,
            ))
            .await;
        }
    }
    assert_eq!(fixture.claim_count().await, 1);
    store.verify_coherent_boundary(&boundary).await.unwrap();
    drop(store);
    std::fs::remove_dir_all(dir).unwrap();
    fixture.cleanup().await;
}

// Independently qualify both retained histories before linking them. A
// repeated exchange identity is valid within either isolated store but
// cannot be counted twice across the successor boundary.
#[allow(clippy::too_many_arguments)]
async fn qualify_two_executed_boundaries(
    prior: ExecutedPredecessor<'_>,
    next: &Fixture,
    store: &mut OrderStore,
    selection: &apexes_live_trading::CoherentRecoverySelection,
    inputs: &apexes_live_trading::ReceiptTransitionEvidence<'_>,
    progression: &apexes_live_trading::RiskProgressionWitness,
    handoffs: apexes_live_trading::RiskProgressionHandoffSelection<'_>,
    terminals: &[apexes_oms::TerminalOrderEvidence],
    closing_equity: rust_decimal::Decimal,
    dir: &std::path::Path,
) {
    use apexes_live_trading as live;
    let previous_risk = prior
        .selection
        .inspect_closing_risk_receipt(
            prior.store,
            &prior.fixture.url,
            prior.handoffs.closing.receipt,
            prior.handoffs.closing.sha256,
        )
        .await
        .unwrap();
    let opening_risk = selection
        .inspect_opening_risk_receipt(
            store,
            &next.url,
            handoffs.opening.receipt,
            handoffs.opening.sha256,
        )
        .await
        .unwrap();
    assert_eq!(previous_risk.registered_risk, opening_risk.registered_risk);
    let closing_risk = selection
        .inspect_closing_risk_receipt(
            store,
            &next.url,
            handoffs.closing.receipt,
            handoffs.closing.sha256,
        )
        .await
        .unwrap();
    let opening = opening_risk.registered_risk.unwrap();
    let closing = closing_risk.registered_risk.unwrap();
    assert_eq!(opening.aliases, closing.aliases);
    let prior_volume: rust_decimal::Decimal = prior
        .terminals
        .iter()
        .flat_map(|o| match &o.remote {
            apexes_oms::RemoteTerminalEvidence::Found { trades, .. } => trades.as_slice(),
            _ => panic!("expected terminal fill"),
        })
        .map(|f| f.quantity)
        .sum();
    let next_volume: rust_decimal::Decimal = terminals
        .iter()
        .flat_map(|o| match &o.remote {
            apexes_oms::RemoteTerminalEvidence::Found { trades, .. } => trades.as_slice(),
            _ => panic!("expected terminal fill"),
        })
        .map(|f| f.quantity)
        .sum();
    assert!(
        matches!(&opening.pre_trade[0], apexes_risk::RegisteredRiskState::Limits(s)
        if s.trade_count == prior.terminals.len() as u32 && s.traded_volume == prior_volume)
    );
    assert!(
        matches!(&closing.pre_trade[0], apexes_risk::RegisteredRiskState::Limits(s)
        if s.trade_count == (prior.terminals.len() + terminals.len()) as u32 && s.traded_volume == prior_volume + next_volume)
    );
    assert_ne!(opening.pre_trade[2], closing.pre_trade[2]);
    assert!(
        matches!(&closing.pre_trade[2], apexes_risk::RegisteredRiskState::MarketCondition(s)
        if s.symbols.len() == 1 && s.symbols[0].last_price == if terminals.len() >= 3 { dec!(90) } else { dec!(110) }
        && s.equity_volatility.as_ref().and_then(|e| e.last()) == Some(closing_equity))
    );
    assert_eq!(opening.pre_trade[1], closing.pre_trade[1]);
    assert_eq!(opening.pre_trade[3], closing.pre_trade[3]);
    for p in prior.terminals {
        assert!(
            terminals
                .iter()
                .all(|n| n.client_order_id != p.client_order_id)
        );
    }
    let execution_ids = |orders: &[apexes_oms::TerminalOrderEvidence]| {
        let mut exchange = std::collections::HashSet::new();
        let mut trades = std::collections::HashSet::new();
        for order in orders {
            let apexes_oms::RemoteTerminalEvidence::Found {
                exchange_order_id,
                trades: fills,
                ..
            } = &order.remote
            else {
                panic!("expected filled order");
            };
            assert!(exchange.insert(exchange_order_id.clone()));
            for fill in fills {
                assert!(trades.insert(fill.exchange_trade_id.clone()));
            }
        }
        (exchange, trades)
    };
    let (po, pt) = execution_ids(prior.terminals);
    let (no, nt) = execution_ids(terminals);
    assert_eq!(
        po.intersection(&no).count(),
        usize::from(prior.reuse == ExecutionReuse::Order)
    );
    assert_eq!(
        pt.intersection(&nt).count(),
        if prior.reuse == ExecutionReuse::Trade {
            2
        } else {
            0
        }
    );
    let prior_transition = Box::pin(prior.selection.inspect_receipt_bound_transition(
        prior.store,
        &prior.fixture.url,
        (Probe::new(0), Probe::new(0)),
        prior.evidence,
    ))
    .await
    .unwrap();
    let next_transition = Box::pin(selection.inspect_receipt_bound_transition(
        store,
        &next.url,
        (Probe::new(0), Probe::new(0)),
        inputs,
    ))
    .await
    .unwrap();
    macro_rules! pair {
        () => {
            Box::pin(live::inspect_progression_bound_successor_receipt(
                live::ProgressionBoundSuccessorRun {
                    run: live::ReceiptBoundSuccessorRun {
                        selection: prior.selection,
                        store: prior.store,
                        ems_postgres_url: &prior.fixture.url,
                        strategies: (Probe::new(0), Probe::new(0)),
                        evidence: prior.evidence,
                        witness: &prior_transition,
                        witness_sha256: prior_transition.sha256(),
                    },
                    progression_strategies: (Probe::new(0), Probe::new(0)),
                    progression: prior.progression,
                    progression_sha256: prior.progression.sha256(),
                    handoffs: live::RiskProgressionHandoffSelection {
                        opening: live::OpeningRiskReceiptSelection {
                            receipt: prior.handoffs.opening.receipt,
                            sha256: prior.handoffs.opening.sha256,
                        },
                        closing: live::ClosingRiskReceiptSelection {
                            receipt: prior.handoffs.closing.receipt,
                            sha256: prior.handoffs.closing.sha256,
                        },
                    },
                },
                live::ProgressionBoundSuccessorRun {
                    run: live::ReceiptBoundSuccessorRun {
                        selection,
                        store,
                        ems_postgres_url: &next.url,
                        strategies: (Probe::new(0), Probe::new(0)),
                        evidence: inputs,
                        witness: &next_transition,
                        witness_sha256: next_transition.sha256(),
                    },
                    progression_strategies: (Probe::new(0), Probe::new(0)),
                    progression,
                    progression_sha256: progression.sha256(),
                    handoffs: live::RiskProgressionHandoffSelection {
                        opening: live::OpeningRiskReceiptSelection {
                            receipt: handoffs.opening.receipt,
                            sha256: handoffs.opening.sha256,
                        },
                        closing: live::ClosingRiskReceiptSelection {
                            receipt: handoffs.closing.receipt,
                            sha256: handoffs.closing.sha256,
                        },
                    },
                },
            ))
            .await
        };
    }
    let result = pair!();
    if prior.reuse == ExecutionReuse::Disjoint {
        let receipt = result.unwrap();
        let path = dir.join("two-executed-successor.json");
        receipt.write_new(&path).unwrap();
        assert!(receipt.write_new(&path).is_err());
        assert!(live::ProgressionBoundSuccessorReceipt::read(&path, &"0".repeat(64)).is_err());
        let reopened =
            live::ProgressionBoundSuccessorReceipt::read(&path, receipt.sha256()).unwrap();
        reopened.compare(&pair!().unwrap()).unwrap();
    } else {
        assert!(
            matches!(
                result,
                Err(live::SuccessorInspectionError::Link(
                    live::SuccessorContinuityError::ExecutionOverlap
                ))
            ),
            "{result:?}"
        );
    }
    assert_eq!(prior.fixture.claim_count().await, 1);
    assert_eq!(next.claim_count().await, 1);
    prior
        .store
        .verify_coherent_boundary(prior.selection.receipt())
        .await
        .unwrap();
    store
        .verify_coherent_boundary(selection.receipt())
        .await
        .unwrap();
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ExecutedSuccessorCase {
    Matching,
    MissingOpeningMark,
    ResetRisk,
    AlteredAllocation,
    ResetMarket,
    ChangedCircuit,
    ChangedMargin,
}

// Reproduce only independently scripted historical inputs, not a snapshot.
// The positive flat Spot margin state is untripped; a synthetic breached
// historical margin tick is used only to qualify a negative successor.
fn seed_executed_risk(
    coverage: SuccessorCoverage,
    case: ExecutedSuccessorCase,
    at: chrono::DateTime<Utc>,
) -> apexes_risk::CompositeRiskChecker {
    let checker = match coverage {
        SuccessorCoverage::Limits => successor_limit_checker(),
        SuccessorCoverage::Registered => registered_progression_checker(true, 2),
        SuccessorCoverage::NativeSell => registered_progression_checker(true, 6),
        SuccessorCoverage::RoundedOpen => registered_progression_checker(true, 2),
        SuccessorCoverage::Accumulated | SuccessorCoverage::Interleaved => {
            registered_progression_checker(true, 8)
        }
        SuccessorCoverage::Executed
        | SuccessorCoverage::FeeBearing
        | SuccessorCoverage::BaseFee
        | SuccessorCoverage::RepeatingBaseFee => registered_progression_checker(true, 4),
    };
    if case == ExecutedSuccessorCase::ResetRisk {
        return checker;
    }
    if coverage == SuccessorCoverage::RoundedOpen {
        for (side, quantity) in [(Side::Buy, dec!(1)), (Side::Sell, dec!(0.5))] {
            let mut intent = callback_probe_intent(false);
            intent.side = side;
            intent.quantity = quantity;
            checker.on_order_accepted(&intent, at);
        }
        let mut event = sample_events().pop().unwrap();
        for price in [dec!(100), dec!(110)] {
            let MarketEvent::Trade(trade) = &mut event else {
                panic!("trade fixture");
            };
            trade.timestamp = at;
            trade.price = price;
            checker.on_market_event(&event).unwrap();
        }
        for equity in [
            dec!(100000),
            dec!(100009.88978),
            dec!(100009.88978),
            dec!(100009.83478),
        ] {
            checker.on_equity_update(equity).unwrap();
        }
        return checker;
    }
    if coverage == SuccessorCoverage::NativeSell {
        for (side, quantity) in [
            (Side::Buy, dec!(1)),
            (Side::Sell, dec!(0.5)),
            (Side::Sell, dec!(0.498)),
        ] {
            let mut intent = callback_probe_intent(false);
            intent.side = side;
            intent.quantity = quantity;
            checker.on_order_accepted(&intent, at);
        }
        let mut event = sample_events().pop().unwrap();
        for price in [dec!(100), dec!(110), dec!(90)] {
            let MarketEvent::Trade(trade) = &mut event else {
                panic!("trade fixture");
            };
            trade.timestamp = at;
            trade.price = price;
            checker.on_market_event(&event).unwrap();
        }
        for equity in [
            dec!(100000),
            dec!(100009.88978),
            dec!(100009.88978),
            dec!(99999.86482),
            dec!(99999.86482),
            dec!(99999.82),
        ] {
            checker.on_equity_update(equity).unwrap();
        }
        return checker;
    }
    if matches!(
        coverage,
        SuccessorCoverage::Accumulated | SuccessorCoverage::Interleaved
    ) {
        let interleaved = coverage == SuccessorCoverage::Interleaved;
        for (side, quantity) in if interleaved {
            [
                (Side::Buy, dec!(1)),
                (Side::Sell, dec!(0.5)),
                (Side::Buy, dec!(1)),
                (Side::Sell, dec!(1.498)),
            ]
        } else {
            [
                (Side::Buy, dec!(1)),
                (Side::Buy, dec!(1)),
                (Side::Sell, dec!(0.5)),
                (Side::Sell, dec!(1.498)),
            ]
        } {
            let mut intent = callback_probe_intent(false);
            intent.side = side;
            intent.quantity = quantity;
            checker.on_order_accepted(&intent, at);
        }
        let mut event = sample_events().pop().unwrap();
        for price in if interleaved {
            [dec!(100), dec!(110), dec!(103), dec!(90)]
        } else {
            [dec!(100), dec!(102), dec!(110), dec!(90)]
        } {
            let MarketEvent::Trade(trade) = &mut event else {
                panic!("trade fixture");
            };
            trade.timestamp = at;
            trade.price = price;
            checker.on_market_event(&event).unwrap();
        }
        for equity in if interleaved {
            [
                dec!(100000),
                dec!(100009.89),
                dec!(100009.89),
                dec!(100006.342),
                dec!(100006.342),
                dec!(99986.765),
                dec!(99986.765),
                dec!(99986.63018),
            ]
        } else {
            [
                dec!(100000),
                dec!(100001.898),
                dec!(100001.898),
                dec!(100017.78),
                dec!(100017.78),
                dec!(99987.765),
                dec!(99987.765),
                dec!(99987.63018),
            ]
        } {
            checker.on_equity_update(equity).unwrap();
        }
        return checker;
    }
    let mut buy = callback_probe_intent(false);
    if coverage == SuccessorCoverage::BaseFee {
        buy.quantity = dec!(1.001);
    }
    let mut sell = buy.clone();
    sell.side = Side::Sell;
    if coverage == SuccessorCoverage::BaseFee {
        sell.quantity = dec!(1);
    } else if coverage == SuccessorCoverage::RepeatingBaseFee {
        sell.quantity = dec!(0.999);
    }
    checker.on_order_accepted(&buy, at);
    checker.on_order_accepted(&sell, at);
    if coverage == SuccessorCoverage::Limits {
        return checker;
    }
    if case != ExecutedSuccessorCase::ResetMarket {
        let mut event = sample_events().pop().unwrap();
        for price in [dec!(100), dec!(110)] {
            let MarketEvent::Trade(trade) = &mut event else {
                panic!("trade fixture");
            };
            trade.timestamp = at;
            trade.price = price;
            checker.on_market_event(&event).unwrap();
        }
        let equity_history = if coverage == SuccessorCoverage::RepeatingBaseFee {
            [
                dec!(100000),
                dec!(100009.89),
                dec!(100009.89),
                dec!(100009.78011),
            ]
        } else if matches!(
            coverage,
            SuccessorCoverage::BaseFee | SuccessorCoverage::FeeBearing
        ) {
            [
                dec!(100000),
                dec!(100009.90),
                dec!(100009.90),
                dec!(100009.79),
            ]
        } else {
            [dec!(100000), dec!(100010), dec!(100010), dec!(100010)]
        };
        for equity in equity_history {
            checker.on_equity_update(equity).unwrap();
        }
    }
    // At the flat boundary the registered circuit is untripped. A
    // different independently valid opening circuit state must refuse.
    if case == ExecutedSuccessorCase::ChangedCircuit {
        let fill = apexes_core::Fill {
            id: apexes_core::FillId(uuid::Uuid::new_v4()),
            order_id: OrderId(uuid::Uuid::new_v4()),
            symbol: "BTCUSDT".into(),
            venue: Venue::Binance,
            side: Side::Sell,
            price: dec!(110),
            quantity: dec!(1),
            fee: dec!(0),
            fee_currency: None,
            filled_at: at,
            leverage: None,
            margin_mode: None,
        };
        assert!(
            checker
                .on_fill(
                    &fill,
                    &HashMap::new(),
                    &HashMap::from([("USDT".into(), dec!(98000))])
                )
                .is_err()
        );
    }
    if case == ExecutedSuccessorCase::ChangedMargin {
        assert!(
            checker
                .on_tick(&HashMap::from([(
                    "BTCUSDT".into(),
                    apexes_strategy::PositionMarginStatus {
                        margin_ratio: Some(dec!(1.2)),
                        liquidation_price: None,
                    }
                )]))
                .is_err()
        );
    }
    checker
}

// Each successor uses its own store, wallet collection, callbacks and
// receipt selection. A reset is independently qualified but cannot
// continue the prior run; a smaller allocation fails opening collection.
#[allow(clippy::too_many_arguments)]
async fn qualify_executed_successor(
    first: &Fixture,
    first_store: &mut OrderStore,
    prior: &apexes_live_trading::CoherentRecoverySelection,
    prior_inputs: &apexes_live_trading::ReceiptTransitionEvidence<'_>,
    prior_progression: &apexes_live_trading::RiskProgressionWitness,
    prior_handoffs: apexes_live_trading::RiskProgressionHandoffSelection<'_>,
    source: &CollectionSource,
    at: chrono::DateTime<Utc>,
    coverage: SuccessorCoverage,
    case: ExecutedSuccessorCase,
    dir: &std::path::Path,
) {
    use apexes_live_trading as live;
    let second = Fixture::new().await;
    let boundary = prior.receipt();
    let bytes = first_store
        .load_strategy_checkpoint(Some(&boundary.checkpoint))
        .await
        .unwrap()
        .unwrap();
    let mut store = second.store().await;
    let receipt = store
        .publish_strategy_checkpoint(
            None,
            &boundary.checkpoint.identity,
            boundary.checkpoint.cursor,
            &bytes,
        )
        .await
        .unwrap();
    assert_eq!(receipt, boundary.checkpoint);
    let previous = RecoverySelection::new(OWNER_SHA256.into(), receipt, HashMap::new()).unwrap();
    let rounded_open = coverage == SuccessorCoverage::RoundedOpen;
    let base = if rounded_open {
        dec!(0.498498)
    } else {
        dec!(0)
    };
    let quote = if rounded_open {
        dec!(99955)
    } else if case == ExecutedSuccessorCase::AlteredAllocation {
        dec!(100009)
    } else {
        dec!(100010)
    };
    let tracked = vec![("BTC".into(), base), ("USDT".into(), quote)];
    let strategy = serde_json::json!({"RustNative":{"name":"fixture"}});
    let opening = previous
        .collect_opening_spot_receipt(
            &mut store,
            &second.url,
            source,
            &strategy,
            prior_inputs.instruments,
            &tracked,
        )
        .await;
    assert_eq!(second.claim_count().await, 0);
    if case == ExecutedSuccessorCase::AlteredAllocation {
        assert!(matches!(
            opening,
            Err(live::OpeningCollectionError::Allocation(
                live::LedgerContinuityError::Balance
            ))
        ));
        assert_eq!(first.claim_count().await, 1);
        first_store
            .verify_coherent_boundary(boundary)
            .await
            .unwrap();
        drop(store);
        second.cleanup().await;
        return;
    }
    let opening = opening.unwrap();
    drop(store);
    let checker = Arc::new(seed_executed_risk(coverage, case, at));
    let mut next = Box::pin(flat_boundary_with_quote(
        &second,
        previous,
        Utc::now(),
        Some(checker),
        quote,
        base,
        (rounded_open && case == ExecutedSuccessorCase::Matching).then_some(MarkHistory::Opening),
    ))
    .await;
    let mut store = second.store().await;
    let closing = next
        .selection
        .collect_spot_evidence_receipt(
            &mut store,
            &second.url,
            source,
            &strategy,
            &next.instruments,
        )
        .await
        .unwrap();
    let retained = next
        .selection
        .inspect_spot_collection_receipt(
            &mut store,
            &second.url,
            &next.instruments,
            &closing,
            closing.sha256(),
        )
        .await
        .unwrap();
    next.positions.captured_at = retained.wallet.window.finished_at;
    let next_inputs = live::ReceiptTransitionEvidence {
        instruments: &next.instruments,
        collections: live::OpeningClosingEvidenceSelection {
            opening: &opening,
            opening_sha256: opening.sha256(),
            tracked_balances: &tracked,
            closing: &closing,
            closing_sha256: closing.sha256(),
        },
        positions: &next.positions,
        fees: &next.fees,
        marks: &next.marks,
        conversion: &next.conversion,
        observations: &next.observations,
        registered_risk: prior_inputs.registered_risk,
        market_monitor: None,
        margin_tiers: None,
    };
    let handoffs = || live::RiskProgressionHandoffSelection {
        opening: live::OpeningRiskReceiptSelection {
            receipt: &next.opening_risk_receipt,
            sha256: &next.opening_risk_digest,
        },
        closing: live::ClosingRiskReceiptSelection {
            receipt: &next.closing_risk_receipt,
            sha256: &next.closing_risk_digest,
        },
    };
    if coverage == SuccessorCoverage::Registered {
        let prior_state = prior
            .inspect_closing_risk_receipt(
                first_store,
                &first.url,
                prior_handoffs.closing.receipt,
                prior_handoffs.closing.sha256,
            )
            .await
            .unwrap()
            .registered_risk
            .unwrap();
        let next_state = next
            .selection
            .inspect_opening_risk_receipt(
                &mut store,
                &second.url,
                &next.opening_risk_receipt,
                &next.opening_risk_digest,
            )
            .await
            .unwrap()
            .registered_risk
            .unwrap();
        assert_eq!(prior_state.aliases, next_state.aliases);
        assert_eq!(prior_state.pre_trade.len(), 4);
        assert_eq!(next_state.pre_trade.len(), 4);
        // Shared aliases are validated by each independent progression.
        // Check that each negative case changes only its intended slot.
        let differing_slots: Vec<_> = prior_state
            .pre_trade
            .iter()
            .zip(&next_state.pre_trade)
            .enumerate()
            .filter_map(|(i, (a, b))| (a != b).then_some(i))
            .collect();
        let expected = match case {
            ExecutedSuccessorCase::Matching => vec![],
            ExecutedSuccessorCase::ResetMarket => vec![2],
            ExecutedSuccessorCase::ChangedCircuit => vec![1],
            ExecutedSuccessorCase::ChangedMargin => vec![3],
            _ => panic!("unexpected registered successor case"),
        };
        assert_eq!(differing_slots, expected);
    }
    let prior_transition = Box::pin(prior.inspect_receipt_bound_transition(
        first_store,
        &first.url,
        (Probe::new(0), Probe::new(0)),
        prior_inputs,
    ))
    .await
    .unwrap();
    let next_transition = Box::pin(next.selection.inspect_receipt_bound_transition(
        &mut store,
        &second.url,
        (Probe::new(0), Probe::new(0)),
        &next_inputs,
    ))
    .await
    .unwrap();

    if rounded_open && case == ExecutedSuccessorCase::MissingOpeningMark {
        // A cold comparison run owns no position, but retains the same
        // nonzero wallet allocation. Its transition qualifies independently.
        // Without a causal opening mark its risk progression must refuse.
        assert!(matches!(
            Box::pin(next.selection.inspect_receipt_bound_risk_progression(
                &mut store,
                &second.url,
                (Probe::new(0), Probe::new(0)),
                &next_inputs,
                handoffs(),
            ))
            .await,
            Err(live::CoherentInspectionError::Ledger(
                live::LedgerContinuityError::EquityMismatch
            ))
        ));
        let result = Box::pin(live::inspect_receipt_bound_successor(
            live::ReceiptBoundSuccessorRun {
                selection: prior,
                store: first_store,
                ems_postgres_url: &first.url,
                strategies: (Probe::new(0), Probe::new(0)),
                evidence: prior_inputs,
                witness: &prior_transition,
                witness_sha256: prior_transition.sha256(),
            },
            live::ReceiptBoundSuccessorRun {
                selection: &next.selection,
                store: &mut store,
                ems_postgres_url: &second.url,
                strategies: (Probe::new(0), Probe::new(0)),
                evidence: &next_inputs,
                witness: &next_transition,
                witness_sha256: next_transition.sha256(),
            },
        ))
        .await;
        assert!(
            matches!(
                result,
                Err(live::SuccessorInspectionError::Link(
                    live::SuccessorContinuityError::Inventory
                ))
            ),
            "{result:?}"
        );
        assert_eq!(first.claim_count().await, 1);
        assert_eq!(second.claim_count().await, 1);
        first_store
            .verify_coherent_boundary(boundary)
            .await
            .unwrap();
        store
            .verify_coherent_boundary(next.selection.receipt())
            .await
            .unwrap();
        drop(store);
        second.cleanup().await;
        return;
    }
    let next_progression = Box::pin(next.selection.inspect_receipt_bound_risk_progression(
        &mut store,
        &second.url,
        (Probe::new(0), Probe::new(0)),
        &next_inputs,
        handoffs(),
    ))
    .await
    .unwrap();
    macro_rules! pair {
        () => {
            Box::pin(live::inspect_progression_bound_successor_receipt(
                live::ProgressionBoundSuccessorRun {
                    run: live::ReceiptBoundSuccessorRun {
                        selection: prior,
                        store: first_store,
                        ems_postgres_url: &first.url,
                        strategies: (Probe::new(0), Probe::new(0)),
                        evidence: prior_inputs,
                        witness: &prior_transition,
                        witness_sha256: prior_transition.sha256(),
                    },
                    progression_strategies: (Probe::new(0), Probe::new(0)),
                    progression: prior_progression,
                    progression_sha256: prior_progression.sha256(),
                    handoffs: live::RiskProgressionHandoffSelection {
                        opening: live::OpeningRiskReceiptSelection {
                            receipt: prior_handoffs.opening.receipt,
                            sha256: prior_handoffs.opening.sha256,
                        },
                        closing: live::ClosingRiskReceiptSelection {
                            receipt: prior_handoffs.closing.receipt,
                            sha256: prior_handoffs.closing.sha256,
                        },
                    },
                },
                live::ProgressionBoundSuccessorRun {
                    run: live::ReceiptBoundSuccessorRun {
                        selection: &next.selection,
                        store: &mut store,
                        ems_postgres_url: &second.url,
                        strategies: (Probe::new(0), Probe::new(0)),
                        evidence: &next_inputs,
                        witness: &next_transition,
                        witness_sha256: next_transition.sha256(),
                    },
                    progression_strategies: (Probe::new(0), Probe::new(0)),
                    progression: &next_progression,
                    progression_sha256: next_progression.sha256(),
                    handoffs: handoffs(),
                },
            ))
            .await
        };
    }
    let result = pair!();
    if rounded_open {
        assert!(
            matches!(
                result,
                Err(live::SuccessorInspectionError::Link(
                    live::SuccessorContinuityError::Inventory
                ))
            ),
            "{result:?}"
        );
        assert!(!dir.join("executed-successor.json").exists());
    } else if case != ExecutedSuccessorCase::Matching {
        assert!(
            matches!(
                result,
                Err(live::SuccessorInspectionError::Link(
                    live::SuccessorContinuityError::RiskState
                ))
            ),
            "{result:?}"
        );
    } else {
        let receipt = result.unwrap();
        let path = dir.join("executed-successor.json");
        receipt.write_new(&path).unwrap();
        assert!(receipt.write_new(&path).is_err());
        assert!(live::ProgressionBoundSuccessorReceipt::read(&path, &"0".repeat(64)).is_err());
        let reopened =
            live::ProgressionBoundSuccessorReceipt::read(&path, receipt.sha256()).unwrap();
        reopened.compare(&pair!().unwrap()).unwrap();
    }
    assert_eq!(first.claim_count().await, 1);
    assert_eq!(second.claim_count().await, 1);
    first_store
        .verify_coherent_boundary(boundary)
        .await
        .unwrap();
    store
        .verify_coherent_boundary(next.selection.receipt())
        .await
        .unwrap();
    drop(store);
    second.cleanup().await;
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL"]
async fn independently_preserved_flat_successor_boundaries_refuse_unrestored_ledger_qualification()
{
    use apexes_live_trading as live;
    let first = Fixture::new().await;
    let second = Fixture::new().await;
    let a = flat_boundary(&first, first.seed().await).await;
    let mut first_store = first.store().await;
    let boundary = a.selection.receipt();
    let bytes = first_store
        .load_strategy_checkpoint(Some(&boundary.checkpoint))
        .await
        .unwrap()
        .unwrap();
    // Seed a separate disposable test store, not a second claim in the first.
    let mut second_store = second.store().await;
    let receipt = second_store
        .publish_strategy_checkpoint(
            None,
            &boundary.checkpoint.identity,
            boundary.checkpoint.cursor,
            &bytes,
        )
        .await
        .unwrap();
    assert_eq!(receipt, boundary.checkpoint);
    drop(second_store);
    let b = flat_boundary(
        &second,
        RecoverySelection::new(OWNER_SHA256.into(), receipt, HashMap::new()).unwrap(),
    )
    .await;
    let mut second_store = second.store().await;
    let ae = a.evidence();
    let be = b.evidence();
    let aw = a
        .selection
        .inspect_offline_transition(
            &mut first_store,
            &first.url,
            (Probe::new(0), Probe::new(0)),
            &ae,
        )
        .await
        .unwrap();
    let bw = b
        .selection
        .inspect_offline_transition(
            &mut second_store,
            &second.url,
            (Probe::new(0), Probe::new(0)),
            &be,
        )
        .await
        .unwrap();
    // The cold-start fixture retains no opening-ledger snapshot. The restored
    // ledger successor path must refuse it rather than treating a closing
    // capture as proof that this run actually opened from the prior ledger.
    let (prior_capture, prior_fills) = a
        .selection
        .inspect_durable_capture_with_fills(&mut first_store, &first.url)
        .await
        .unwrap();
    let (next_capture, next_fills) = b
        .selection
        .inspect_durable_capture_with_fills(&mut second_store, &second.url)
        .await
        .unwrap();
    assert_eq!(
        prior_capture.receipt.through,
        a.selection.receipt().checkpoint.cursor
    );
    assert_eq!(
        next_capture.receipt.through,
        b.selection.receipt().checkpoint.cursor
    );
    assert!(prior_fills.is_empty());
    assert!(next_fills.is_empty());
    live::inspect_offline_successor(
        live::SuccessorRun {
            selection: &a.selection,
            store: &mut first_store,
            ems_postgres_url: &first.url,
            strategies: (Probe::new(0), Probe::new(0)),
            evidence: &ae,
            witness: &aw,
        },
        live::SuccessorRun {
            selection: &b.selection,
            store: &mut second_store,
            ems_postgres_url: &second.url,
            strategies: (Probe::new(0), Probe::new(0)),
            evidence: &be,
            witness: &bw,
        },
    )
    .await
    .unwrap();
    assert!(
        live::inspect_offline_successor_with_restored_ledger(
            live::SuccessorRun {
                selection: &a.selection,
                store: &mut first_store,
                ems_postgres_url: &first.url,
                strategies: (Probe::new(0), Probe::new(0)),
                evidence: &ae,
                witness: &aw,
            },
            live::SuccessorRun {
                selection: &b.selection,
                store: &mut second_store,
                ems_postgres_url: &second.url,
                strategies: (Probe::new(0), Probe::new(0)),
                evidence: &be,
                witness: &bw,
            },
        )
        .await
        .is_err(),
        "a cold-start successor without retained opening-ledger evidence must refuse",
    );
    // Even an otherwise valid witness from the other run cannot substitute.
    assert!(
        live::inspect_offline_successor(
            live::SuccessorRun {
                selection: &a.selection,
                store: &mut first_store,
                ems_postgres_url: &first.url,
                strategies: (Probe::new(0), Probe::new(0)),
                evidence: &ae,
                witness: &aw,
            },
            live::SuccessorRun {
                selection: &b.selection,
                store: &mut second_store,
                ems_postgres_url: &second.url,
                strategies: (Probe::new(0), Probe::new(0)),
                evidence: &be,
                witness: &aw,
            },
        )
        .await
        .is_err()
    );
    assert_eq!(first.claim_count().await, 1);
    assert_eq!(second.claim_count().await, 1);
    first_store
        .verify_coherent_boundary(a.selection.receipt())
        .await
        .unwrap();
    second_store
        .verify_coherent_boundary(b.selection.receipt())
        .await
        .unwrap();
    drop(first_store);
    drop(second_store);
    first.cleanup().await;
    second.cleanup().await;
}

struct CollectionSource {
    terminal: Option<apexes_oms::TerminalOrderEvidence>,
    owner: String,
    open: usize,
    wallet: Option<HashMap<String, apexes_oms::SpotEvidenceBalance>>,
    trades: Vec<apexes_oms::SpotAccountTradeEvidence>,
    calls: std::sync::Mutex<Vec<&'static str>>,
}

#[async_trait::async_trait]
impl apexes_oms::SpotEvidenceSource for CollectionSource {
    fn owner_fingerprint(&self, _: &serde_json::Value, _: &[Instrument]) -> Result<String, String> {
        Ok(self.owner.clone())
    }
    async fn terminal_order(&self, _: &Order) -> Result<apexes_oms::TerminalOrderEvidence, String> {
        self.calls.lock().unwrap().push("terminal");
        self.terminal
            .clone()
            .ok_or("unexpected terminal lookup".into())
    }
    async fn account_open_order_count(&self) -> Result<usize, String> {
        self.calls.lock().unwrap().push("open");
        Ok(self.open)
    }
    async fn account_open_orders(&self) -> Result<Vec<apexes_oms::SpotOpenOrderEvidence>, String> {
        self.calls.lock().unwrap().push("open");
        Ok((0..self.open)
            .map(|index| apexes_oms::SpotOpenOrderEvidence {
                client_order_id: format!("manual-{index}"),
                exchange_order_id: (index + 1).to_string(),
                symbol: "BTCUSDT".into(),
                side: apexes_core::Side::Buy,
                order_type: apexes_core::OrderType::Limit,
                original_quantity: rust_decimal_macros::dec!(1),
                executed_quantity: rust_decimal_macros::dec!(0),
                price: Some(rust_decimal_macros::dec!(100)),
                stop_price: None,
                status: apexes_core::OrderStatus::New,
            })
            .collect())
    }
    async fn account_trades(
        &self,
        _: &[Instrument],
    ) -> Result<Vec<apexes_oms::SpotAccountTradeEvidence>, String> {
        self.calls.lock().unwrap().push("trades");
        Ok(self.trades.clone())
    }
    async fn account_wallet(
        &self,
    ) -> Result<HashMap<String, apexes_oms::SpotEvidenceBalance>, String> {
        self.calls.lock().unwrap().push("wallet");
        self.wallet.clone().ok_or("wallet unavailable".into())
    }
}

struct OverrideAccountTradeSource<'a> {
    source: &'a CollectionSource,
    trades: Result<Vec<apexes_oms::SpotAccountTradeEvidence>, String>,
}

#[async_trait::async_trait]
impl apexes_oms::SpotEvidenceSource for OverrideAccountTradeSource<'_> {
    fn owner_fingerprint(
        &self,
        strategy: &serde_json::Value,
        instruments: &[Instrument],
    ) -> Result<String, String> {
        self.source.owner_fingerprint(strategy, instruments)
    }
    async fn terminal_order(
        &self,
        order: &Order,
    ) -> Result<apexes_oms::TerminalOrderEvidence, String> {
        self.source.terminal_order(order).await
    }
    async fn account_open_order_count(&self) -> Result<usize, String> {
        self.source.account_open_order_count().await
    }
    async fn account_open_orders(&self) -> Result<Vec<apexes_oms::SpotOpenOrderEvidence>, String> {
        self.source.account_open_orders().await
    }
    async fn account_trades(
        &self,
        _: &[Instrument],
    ) -> Result<Vec<apexes_oms::SpotAccountTradeEvidence>, String> {
        self.source.calls.lock().unwrap().push("trades");
        self.trades.clone()
    }
    async fn account_wallet(
        &self,
    ) -> Result<HashMap<String, apexes_oms::SpotEvidenceBalance>, String> {
        self.source.account_wallet().await
    }
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL"]
async fn read_only_collection_refuses_owner_mismatch_open_orders_and_incomplete_wallet() {
    use apexes_live_trading as live;
    use apexes_oms::SpotEvidenceBalance;
    let fixture = Fixture::new().await;
    let a = flat_boundary(&fixture, fixture.seed().await).await;
    let mut store = fixture.store().await;
    let strategy = serde_json::json!({"RustNative":{"name":"fixture"}});
    let balances = HashMap::from([
        (
            "BTC".into(),
            SpotEvidenceBalance {
                free: dec!(0),
                locked: dec!(0),
            },
        ),
        (
            "USDT".into(),
            SpotEvidenceBalance {
                free: dec!(100000),
                locked: dec!(0),
            },
        ),
    ]);
    let mut source = CollectionSource {
        terminal: None,
        owner: "0".repeat(64),
        open: 0,
        wallet: Some(balances.clone()),
        trades: Vec::new(),
        calls: Default::default(),
    };
    assert!(matches!(
        a.selection
            .collect_spot_evidence(&mut store, &fixture.url, &source, &strategy, &a.instruments)
            .await,
        Err(live::SpotCollectionError::Owner)
    ));
    assert!(source.calls.lock().unwrap().is_empty());
    source.owner = OWNER_SHA256.into();
    source.open = 1;
    assert!(matches!(
        a.selection
            .collect_spot_evidence(&mut store, &fixture.url, &source, &strategy, &a.instruments)
            .await,
        Err(live::SpotCollectionError::OpenOrders(_))
    ));
    assert_eq!(*source.calls.lock().unwrap(), vec!["open"]);
    source.calls.lock().unwrap().clear();
    source.open = 0;
    source.wallet = None;
    assert!(matches!(
        a.selection
            .collect_spot_evidence(&mut store, &fixture.url, &source, &strategy, &a.instruments)
            .await,
        Err(live::SpotCollectionError::Source)
    ));
    source.wallet = Some(HashMap::from([("USDT".into(), balances["USDT"])]));
    assert!(
        a.selection
            .collect_spot_evidence(&mut store, &fixture.url, &source, &strategy, &a.instruments)
            .await
            .is_err()
    );
    source.wallet = Some(balances);
    source.calls.lock().unwrap().clear();
    let unavailable = OverrideAccountTradeSource {
        source: &source,
        trades: Err("account trade history unavailable".into()),
    };
    assert!(matches!(
        a.selection
            .collect_spot_evidence(
                &mut store,
                &fixture.url,
                &unavailable,
                &strategy,
                &a.instruments
            )
            .await,
        Err(live::SpotCollectionError::Source)
    ));
    assert_eq!(
        *source.calls.lock().unwrap(),
        vec!["open", "wallet", "trades"]
    );
    source.calls.lock().unwrap().clear();
    let untracked = OverrideAccountTradeSource {
        source: &source,
        trades: Ok(vec![apexes_oms::SpotAccountTradeEvidence {
            exchange_trade_id: "7".into(),
            exchange_order_id: "91".into(),
            symbol: "BTCUSDT".into(),
            side: Side::Buy,
            price: dec!(100),
            quantity: dec!(0.01),
            fee: dec!(0),
            fee_currency: "USDT".into(),
            filled_at: Utc::now(),
        }]),
    };
    assert!(matches!(
        a.selection
            .collect_spot_evidence(
                &mut store,
                &fixture.url,
                &untracked,
                &strategy,
                &a.instruments
            )
            .await,
        Err(live::SpotCollectionError::InvalidEvidence)
    ));
    assert_eq!(
        *source.calls.lock().unwrap(),
        vec!["open", "wallet", "trades"]
    );
    source.calls.lock().unwrap().clear();
    let result = a
        .selection
        .collect_spot_evidence(&mut store, &fixture.url, &source, &strategy, &a.instruments)
        .await
        .unwrap();
    let receipt = a
        .selection
        .collect_spot_evidence_receipt(&mut store, &fixture.url, &source, &strategy, &a.instruments)
        .await
        .unwrap();
    let digest = receipt.sha256().to_owned();
    let dir = std::env::temp_dir().join(format!("apexes-spot-collection-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir(&dir).unwrap();
    let path = dir.join("collection.json");
    receipt.write_new(&path).unwrap();
    assert!(receipt.write_new(&path).is_err());
    assert!(live::SpotCollectionReceipt::read(&path, &"0".repeat(64)).is_err());
    let reopened = live::SpotCollectionReceipt::read(&path, &digest).unwrap();
    let historical = a
        .selection
        .inspect_spot_collection_receipt(
            &mut store,
            &fixture.url,
            &a.instruments,
            &reopened,
            &digest,
        )
        .await
        .unwrap();
    assert_eq!(historical.inspected_at, receipt.collected_at());
    assert_eq!(historical.wallet.balances, result.wallet.balances);
    assert_eq!(historical.account_trades, result.account_trades);
    assert_eq!(receipt.account_trade_count(), 0);
    assert!(receipt.account_trades().is_empty());
    assert!(
        receipt.account_trades_window().started_at <= receipt.account_trades_window().finished_at
    );
    assert!(result.account_trades_window.finished_at <= result.inspected_at);
    assert!(
        a.selection
            .inspect_spot_collection_receipt(&mut store, &fixture.url, &[], &reopened, &digest,)
            .await
            .is_err()
    );
    assert!(
        a.selection
            .inspect_spot_collection_receipt(
                &mut store,
                &fixture.url,
                &a.instruments,
                &reopened,
                &"0".repeat(64),
            )
            .await
            .is_err()
    );
    let bytes = std::fs::read(&path).unwrap();
    let mut changed: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    changed["body"]["wallet"]["balances"][0][1]["free"] = serde_json::json!("123");
    let altered = dir.join("altered.json");
    std::fs::write(&altered, serde_json::to_vec(&changed).unwrap()).unwrap();
    assert!(live::SpotCollectionReceipt::read(&altered, &digest).is_err());
    let mut injected: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    injected["body"]["account_trades"]["trades"] = serde_json::json!([{
        "exchange_trade_id": "7", "exchange_order_id": "91", "symbol": "BTCUSDT",
        "side": "Buy", "price": "100", "quantity": "0.01", "fee": "0.001",
        "fee_currency": "USDT", "filled_at": "2026-12-05T00:00:00Z"
    }]);
    let injected_path = dir.join("injected-trade.json");
    std::fs::write(&injected_path, serde_json::to_vec(&injected).unwrap()).unwrap();
    assert!(live::SpotCollectionReceipt::read(&injected_path, &digest).is_err());
    let noncanonical = dir.join("noncanonical.json");
    let mut padded = bytes;
    padded.push(b' ');
    std::fs::write(&noncanonical, padded).unwrap();
    assert!(live::SpotCollectionReceipt::read(&noncanonical, &digest).is_err());
    std::fs::remove_dir_all(dir).unwrap();
    assert!(result.window.terminal_orders.is_empty());
    assert_eq!(result.wallet.balances["BTC"].free, dec!(0));
    assert!(result.window.open_orders.window.finished_at <= result.wallet.window.started_at);
    assert!(result.wallet.window.finished_at <= result.inspected_at);
    assert_eq!(fixture.claim_count().await, 1);
    store
        .verify_coherent_boundary(a.selection.receipt())
        .await
        .unwrap();
    drop(store);
    fixture.cleanup().await;
}

// Match the EMS relation names and actual parent schema; only the child
// existence predicate is used by these tests (no EMS scheduler is started).
async fn create_empty_ems_tables(pool: &sqlx::PgPool) {
    sqlx::query(apexes_ems::postgres::PARENT_ORDERS_TABLE_DDL)
        .execute(pool)
        .await
        .unwrap();
    sqlx::query("CREATE TABLE parent_order_children (parent_order_id UUID NOT NULL REFERENCES parent_orders(id), child_order_id UUID NOT NULL, sequence_number INT NOT NULL, created_at TIMESTAMPTZ NOT NULL, PRIMARY KEY(parent_order_id, child_order_id))").execute(pool).await.unwrap();
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL"]
async fn opening_admission_rechecks_history_committed_during_owner_wait() {
    for (option, expected) in [
        ("repeatable%20read", "repeatable read"),
        ("serializable", "serializable"),
    ] {
        for claim in [false, true] {
            let mut fixture = Fixture::new().await;
            fixture
                .url
                .push_str(&format!("&options[default_transaction_isolation]={option}"));
            let selection = fixture.seed().await;
            let pool = sqlx::PgPool::connect(&fixture.url).await.unwrap();
            let isolation: String = sqlx::query_scalar("SHOW default_transaction_isolation")
                .fetch_one(&pool)
                .await
                .unwrap();
            assert_eq!(isolation, expected);
            create_empty_ems_tables(&pool).await;
            if claim {
                let reg = registry();
                let (mut manager, config, health) = fixture.manager(&reg).await;
                let result = commit_history_during_owner_wait(
                    &pool,
                    manager.claim_strategy_startup(
                        selection.receipt(),
                        OWNER_SHA256,
                        &config.ems_postgres_url,
                    ),
                )
                .await;
                assert!(
                    matches!(
                        result,
                        Err(apexes_oms::CheckpointStoreError::ExecutionHistory)
                    ),
                    "startup claim used stale history: {result:?}"
                );
                assert!(health.is_engaged());
                drop(manager);
            } else {
                let mut store = fixture.store().await;
                let result = commit_history_during_owner_wait(
                    &pool,
                    store.inspect_opening_checkpoint(
                        selection.receipt(),
                        OWNER_SHA256,
                        &fixture.url,
                    ),
                )
                .await;
                assert!(
                    matches!(
                        result,
                        Err(apexes_oms::CheckpointStoreError::ExecutionHistory)
                    ),
                    "opening inspection used stale history: {result:?}"
                );
                drop(store);
            }
            assert_eq!(fixture.claim_count().await, 0);
            assert_old_head(&fixture, &selection).await;
            pool.close().await;
            fixture.cleanup().await;
        }
    }
}

async fn commit_history_during_owner_wait<T>(
    pool: &sqlx::PgPool,
    operation: impl std::future::Future<Output = T>,
) -> T {
    commit_ems_history_during_wait(
        pool,
        "SELECT singleton FROM spot_inventory_owner FOR UPDATE",
        operation,
    )
    .await
}

async fn commit_ems_history_during_wait<T>(
    pool: &sqlx::PgPool,
    lock: &'static str,
    operation: impl std::future::Future<Output = T>,
) -> T {
    let mut blocker = pool.begin().await.unwrap();
    sqlx::query(lock).execute(&mut *blocker).await.unwrap();
    let pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *blocker)
        .await
        .unwrap();
    let mut observer = pool.acquire().await.unwrap();
    let commit_history = async {
        loop {
            let waiting: bool = sqlx::query_scalar(
                "SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE $1=ANY(pg_blocking_pids(pid)))",
            )
            .bind(pid)
            .fetch_one(&mut *observer)
            .await
            .unwrap();
            if waiting {
                break;
            }
            tokio::task::yield_now().await;
        }
        sqlx::query("INSERT INTO parent_orders (id,symbol,venue,side,total_quantity,filled_quantity,algo_spec,routing,status,created_at,updated_at) VALUES ($1,'BTCUSDT','Binance','Buy',1,0,'{}','{}','Cancelled',now(),now())").bind(uuid::Uuid::new_v4()).execute(&mut *blocker).await.unwrap();
        blocker.commit().await.unwrap();
    };
    let (result, ()) = tokio::time::timeout(Duration::from_secs(10), async {
        tokio::join!(operation, commit_history)
    })
    .await
    .expect("actual database wait and committed history must be observed");
    result
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL"]
async fn ordinary_terminal_and_periodic_prefix_refuse_ems_history_committed_during_head_wait() {
    for isolation in ["repeatable%20read", "serializable"] {
        let mut fixture = Fixture::new().await;
        fixture.url.push_str(&format!(
            "&options[default_transaction_isolation]={isolation}"
        ));
        let selection = fixture.seed().await;
        let reg = registry();
        let (mut manager, config, health) = fixture.manager(&reg).await;
        manager
            .claim_strategy_startup(selection.receipt(), OWNER_SHA256, &config.ems_postgres_url)
            .await
            .unwrap();
        health.startup_ready();
        let scope = uuid::Uuid::new_v4();
        let next = StateCursor {
            ordinal: cursor().ordinal + 1,
            observed_at: cursor().observed_at + chrono::TimeDelta::seconds(1),
        };
        let envelope = capture(&Probe::new(43), identity(), next).unwrap();
        let pool = sqlx::PgPool::connect(&fixture.url).await.unwrap();
        create_empty_ems_tables(&pool).await;
        let before = manager
            .inspect_periodic_candidate_prefix(selection.receipt(), next, scope, 0, &envelope)
            .await
            .unwrap();
        let lock = "SELECT singleton FROM strategy_checkpoint_head FOR UPDATE";
        let refused = commit_ems_history_during_wait(
            &pool,
            lock,
            manager.inspect_periodic_candidate_prefix(
                selection.receipt(),
                next,
                scope,
                0,
                &envelope,
            ),
        )
        .await;
        assert!(
            matches!(refused, Err(apexes_oms::CheckpointStoreError::Boundary)),
            "periodic prefix accepted stale EMS history: {refused:?}"
        );
        assert!(!health.is_engaged());
        assert_eq!(
            sqlx::query("DELETE FROM parent_orders")
                .execute(&pool)
                .await
                .unwrap()
                .rows_affected(),
            1
        );
        assert_eq!(
            manager
                .inspect_periodic_candidate_prefix(selection.receipt(), next, scope, 0, &envelope)
                .await
                .unwrap(),
            before
        );
        let refused = commit_ems_history_during_wait(
            &pool,
            lock,
            manager.publish_coherent_strategy_checkpoint(
                selection.receipt(),
                next,
                scope,
                0,
                &envelope,
            ),
        )
        .await;
        assert!(
            matches!(refused, Err(apexes_oms::CheckpointStoreError::Boundary)),
            "ordinary terminal accepted stale EMS history: {refused:?}"
        );
        assert!(health.is_engaged());
        drop(manager);
        assert_old_head(&fixture, &selection).await;
        assert_eq!(fixture.claim_count().await, 1);
        pool.close().await;
        fixture.cleanup().await;
    }
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL"]
async fn managed_multi_instrument_readiness_and_early_stop() {
    for complete in [false, true] {
        let fixture = Fixture::new().await;
        let mut store = fixture.store().await;
        let mut state_identity = identity();
        state_identity.scope = "live:strategy-restore-owner:BNBUSDT,BTCUSDT".into();
        let envelope = capture(&Probe::new(42), state_identity.clone(), cursor()).unwrap();
        let receipt = store
            .publish_strategy_checkpoint(None, &state_identity, cursor(), &envelope)
            .await
            .unwrap();
        let selection =
            RecoverySelection::new(OWNER_SHA256.into(), receipt, HashMap::new()).unwrap();
        drop(store);
        let (market_tx, market_rx) = futures::channel::mpsc::unbounded();
        let reg = registry_with(
            Arc::new(MockExecutionGateway::new()),
            Arc::new(ProgressionFeed(std::sync::Mutex::new(Some(market_rx)))),
        );
        let (manager, config, health) = fixture
            .manager_with_instruments(&reg, multi_asset_instruments())
            .await;
        let probe = Probe::new(0);
        let observed = probe.observed.clone();
        let (stop, receiver) = oneshot::channel();
        let mut run = Box::pin(run_live_trading_with_startup(
            config,
            &reg,
            restore_startup(selection.clone(), probe),
            manager,
            futures::stream::empty(),
            receiver,
        ));
        let driver = async {
            let mut btc = sample_events().pop().unwrap();
            if let MarketEvent::Trade(t) = &mut btc {
                t.timestamp = Utc::now();
            }
            let mut stale_bnb = btc.clone();
            if let MarketEvent::Trade(t) = &mut stale_bnb {
                t.symbol = "BNBUSDT".into();
                t.timestamp = cursor().observed_at;
            }
            market_tx.unbounded_send(stale_bnb).unwrap();
            market_tx.unbounded_send(btc.clone()).unwrap();
            while observed.lock().unwrap().is_empty() {
                tokio::task::yield_now().await;
            }
            assert_eq!(health.phase(), Some(apexes_oms::SessionPhase::Reconciling));
            assert!(health.blocks_submissions());
            let mut bnb = btc;
            if let MarketEvent::Trade(t) = &mut bnb {
                t.symbol = "BNBUSDT".into();
                t.timestamp = Utc::now();
            }
            if complete {
                market_tx.unbounded_send(bnb).unwrap();
                while observed.lock().unwrap().len() < 2 {
                    tokio::task::yield_now().await;
                }
                assert_eq!(health.phase(), Some(apexes_oms::SessionPhase::Running));
                assert!(!health.blocks_submissions());
            }
            stop.send(()).unwrap();
            market_tx
        };
        let feed = tokio::time::timeout(Duration::from_secs(10), async { tokio::select! { _ = &mut run => panic!("runner exited before controlled stop"), feed = driver => feed } }).await.unwrap();
        assert!(
            tokio::time::timeout(Duration::from_secs(10), run)
                .await
                .unwrap()
                .is_ok()
        );
        drop(feed);
        if complete {
            assert!(!health.is_engaged());
        } else {
            assert!(
                health.is_engaged(),
                "early stop left incomplete startup able to become ready"
            );
            health.startup_ready();
            assert!(health.blocks_submissions());
        }
        assert_eq!(fixture.claim_count().await, 1);
        let mut store = fixture.store().await;
        assert_eq!(
            store
                .load_strategy_checkpoint(Some(selection.receipt()))
                .await
                .unwrap()
                .unwrap(),
            envelope
        );
        drop(store);
        let pool = sqlx::PgPool::connect(&fixture.url).await.unwrap();
        assert_eq!(
            sqlx::query_scalar::<_, i64>("SELECT count(*) FROM strategy_checkpoint_boundary")
                .fetch_one(&pool)
                .await
                .unwrap(),
            0
        );
        pool.close().await;
        fixture.cleanup().await;
    }
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL"]
async fn managed_startup_feed_faults_and_mark_only_coverage() {
    for case in [
        "closure",
        "mark",
        "invalidation",
        "pre-boundary-invalidation",
        "wrong-venue",
        "wrong-symbol",
        "pre-boundary-wrong-venue",
    ] {
        let fixture = Fixture::new().await;
        let selection = fixture.seed().await;
        let (market_tx, market_rx) = futures::channel::mpsc::unbounded();
        let reg = registry_with(
            Arc::new(MockExecutionGateway::new()),
            Arc::new(ProgressionFeed(std::sync::Mutex::new(Some(market_rx)))),
        );
        let (manager, config, health) = fixture.manager(&reg).await;
        let probe = Probe::new(0);
        let observed = probe.observed.clone();
        let (stop, receiver) = oneshot::channel();
        let mut run = Box::pin(run_live_trading_with_startup(
            config,
            &reg,
            restore_startup(selection.clone(), probe),
            manager,
            futures::stream::empty(),
            receiver,
        ));
        if case == "closure" {
            drop(market_tx);
            assert!(
                tokio::time::timeout(Duration::from_secs(5), &mut run)
                    .await
                    .expect("upstream closure must terminate the runner")
                    .is_ok()
            );
            assert!(observed.lock().unwrap().is_empty());
        } else {
            let driver = async {
                let event = if case == "mark" {
                    MarketEvent::MarkPrice(apexes_core::MarkPriceUpdate {
                        symbol: "BTCUSDT".into(),
                        venue: Venue::Binance,
                        mark_price: dec!(100),
                        timestamp: Utc::now(),
                        funding: None,
                    })
                } else if case.contains("wrong-") {
                    let mut event = sample_events().pop().unwrap();
                    if let MarketEvent::Trade(t) = &mut event {
                        if case.contains("wrong-venue") {
                            t.venue = Venue::Okx;
                        } else {
                            t.symbol = "UNSUBSCRIBED".into();
                        }
                        t.timestamp = if case.starts_with("pre-boundary") {
                            cursor().observed_at
                        } else {
                            Utc::now()
                        };
                    } else {
                        panic!("expected trade fixture");
                    }
                    event
                } else {
                    MarketEvent::Depth(DepthUpdate {
                        source: None,
                        asset_class: None,
                        symbol: "BTCUSDT".into(),
                        venue: Venue::Binance,
                        bids: vec![],
                        asks: vec![],
                        sequence: None,
                        source_range: None,
                        is_snapshot: true,
                        timestamp: if case == "pre-boundary-invalidation" {
                            cursor().observed_at
                        } else {
                            Utc::now()
                        },
                    })
                };
                market_tx.unbounded_send(event).unwrap();
                if case == "mark" {
                    while observed.lock().unwrap().is_empty() {
                        tokio::task::yield_now().await;
                    }
                    assert_eq!(health.phase(), Some(apexes_oms::SessionPhase::Reconciling));
                    assert!(!health.is_engaged());
                } else {
                    while !health.is_engaged() {
                        tokio::task::yield_now().await;
                    }
                    if case.contains("wrong-") {
                        assert!(
                            health
                                .reason()
                                .unwrap()
                                .contains("market data source mismatch")
                        );
                        assert!(observed.lock().unwrap().is_empty());
                        health.startup_ready();
                        assert!(health.blocks_submissions());
                    } else {
                        assert!(health.reason().unwrap().contains("invalidated"));
                    }
                }
                assert!(health.blocks_submissions());
                stop.send(()).unwrap();
                market_tx
            };
            let feed = tokio::time::timeout(Duration::from_secs(10), async { tokio::select! { _ = &mut run => panic!("runner ended before controlled stop for {case}"), feed = driver => feed } }).await.unwrap();
            assert!(
                tokio::time::timeout(Duration::from_secs(10), &mut run)
                    .await
                    .unwrap()
                    .is_ok()
            );
            drop(feed);
        }
        drop(run);
        assert!(
            health.is_engaged(),
            "startup did not latch health for {case}"
        );
        health.startup_ready();
        assert!(health.blocks_submissions());
        assert_eq!(fixture.claim_count().await, 1);
        assert_old_head(&fixture, &selection).await;
        fixture.cleanup().await;
    }
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL"]
async fn managed_startup_lagged_feed_refuses_readiness() {
    let fixture = Fixture::new().await;
    let selection = fixture.seed().await;
    let reg = Registry::new();
    reg.register::<Arc<dyn ExecutionGateway>, ()>((), Arc::new(MockExecutionGateway::new()))
        .unwrap();
    let mut event = sample_events().pop().unwrap();
    if let MarketEvent::Trade(t) = &mut event {
        t.timestamp = Utc::now();
    }
    // An immediately ready burst runs in one forwarding-task poll on this
    // current-thread runtime, overflowing the actual broadcast receiver.
    let bus = Arc::new(MarketEventBus::new_with_capacity(
        Box::new(MockMarketDataProvider {
            events: vec![event; 16],
            keep_open: true,
        }),
        1,
    ));
    reg.register::<Arc<MarketEventBus>, Venue>(Venue::Binance, bus)
        .unwrap();
    let (manager, config, health) = fixture.manager(&reg).await;
    let probe = Probe::new(0);
    let observed = probe.observed.clone();
    let (stop, receiver) = oneshot::channel();
    let mut run = Box::pin(run_live_trading_with_startup(
        config,
        &reg,
        restore_startup(selection.clone(), probe),
        manager,
        futures::stream::empty(),
        receiver,
    ));
    let driver = async {
        while observed.lock().unwrap().is_empty() {
            tokio::task::yield_now().await;
        }
        assert!(health.is_engaged());
        assert!(health.reason().unwrap().contains("market data gap"));
        assert!(health.blocks_submissions());
        stop.send(()).unwrap();
    };
    tokio::time::timeout(Duration::from_secs(10), async { tokio::select! { _ = &mut run => panic!("runner ended before lagged feed was observed"), () = driver => () } }).await.unwrap();
    assert!(
        tokio::time::timeout(Duration::from_secs(10), run)
            .await
            .unwrap()
            .is_ok()
    );
    health.startup_ready();
    assert!(health.blocks_submissions());
    assert_eq!(fixture.claim_count().await, 1);
    assert_old_head(&fixture, &selection).await;
    fixture.cleanup().await;
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL"]
async fn managed_legacy_startup_requires_coverage_by_venue() {
    for case in 0..4 {
        let closed = case == 1;
        let misrouted = case >= 2;
        let fixture = Fixture::new().await;
        let (btc_tx, btc_rx) = futures::channel::mpsc::unbounded();
        let (other_tx, other_rx) = futures::channel::mpsc::unbounded();
        let reg = registry_with(
            Arc::new(MockExecutionGateway::new()),
            Arc::new(ProgressionFeed(std::sync::Mutex::new(Some(btc_rx)))),
        );
        reg.register::<Arc<MarketEventBus>, Venue>(
            Venue::Okx,
            Arc::new(MarketEventBus::new(Box::new(ArcProviderAdapter(Arc::new(
                ProgressionFeed(std::sync::Mutex::new(Some(other_rx))),
            ))))),
        )
        .unwrap();
        let mut instruments = base_config().instruments;
        let mut other = instruments[0].clone();
        other.venue = Venue::Okx;
        instruments.push(other);
        let (manager, config, health) = fixture.manager_with_instruments(&reg, instruments).await;
        let probe = Probe::new(0);
        let observed = probe.observed.clone();
        let (stop, receiver) = oneshot::channel();
        let mut run = Box::pin(run_live_trading_with_startup(
            config,
            &reg,
            StrategyStartup::Legacy(probe),
            manager,
            futures::stream::empty(),
            receiver,
        ));
        let driver = async {
            let mut trade = sample_events().pop().unwrap();
            if let MarketEvent::Trade(t) = &mut trade {
                t.timestamp = Utc::now();
            }
            btc_tx.unbounded_send(trade.clone()).unwrap();
            while observed.lock().unwrap().is_empty() {
                tokio::task::yield_now().await;
            }
            assert_eq!(health.phase(), Some(apexes_oms::SessionPhase::Reconciling));
            assert!(health.blocks_submissions());
            let other = if closed {
                drop(other_tx);
                while !health.is_engaged() {
                    tokio::task::yield_now().await;
                }
                assert!(health.reason().unwrap().contains("stream closed"));
                assert!(health.blocks_submissions());
                None
            } else if misrouted {
                if let MarketEvent::Trade(t) = &mut trade {
                    if case == 2 {
                        t.venue = Venue::Okx;
                    } else {
                        t.symbol = "UNSUBSCRIBED".into();
                    }
                    t.timestamp = Utc::now();
                }
                btc_tx.unbounded_send(trade).unwrap();
                while !health.is_engaged() && observed.lock().unwrap().len() < 2 {
                    tokio::task::yield_now().await;
                }
                assert!(health.is_engaged(), "misrouted event must fault health");
                assert!(
                    health
                        .reason()
                        .unwrap()
                        .contains("market data source mismatch")
                );
                assert!(health.blocks_submissions());
                assert_eq!(observed.lock().unwrap().len(), 1);
                Some(other_tx)
            } else {
                if let MarketEvent::Trade(t) = &mut trade {
                    t.venue = Venue::Okx;
                    t.timestamp = Utc::now();
                }
                other_tx.unbounded_send(trade).unwrap();
                while observed.lock().unwrap().len() < 2 {
                    tokio::task::yield_now().await;
                }
                assert_eq!(health.phase(), Some(apexes_oms::SessionPhase::Running));
                assert!(!health.blocks_submissions());
                Some(other_tx)
            };
            stop.send(()).unwrap();
            (btc_tx, other)
        };
        let feeds = tokio::time::timeout(Duration::from_secs(10), async { tokio::select! { _ = &mut run => panic!("runner ended before controlled multi-venue stop"), feeds = driver => feeds } }).await.unwrap();
        assert!(
            tokio::time::timeout(Duration::from_secs(10), run)
                .await
                .unwrap()
                .is_ok()
        );
        drop(feeds);
        assert_eq!(health.is_engaged(), closed || misrouted);
        assert_eq!(fixture.claim_count().await, 0);
        fixture.cleanup().await;
    }
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL"]
async fn restored_runtime_connection_loss_latches_managed_health() {
    use super::commit_transport::{Fault, Relay};
    let fixture = Fixture::new().await;
    let original = fixture.seed().await;
    let relay = Relay::start(&fixture.url, Fault::Before).await;
    let connected = OrderStore::inspect_connected_database(&relay.url)
        .await
        .unwrap();
    let selection = RecoverySelection::new_database_pinned(
        OWNER_SHA256.into(),
        original.receipt().clone(),
        HashMap::new(),
        "d".repeat(64),
        "e".repeat(64),
        &connected,
    )
    .unwrap();
    let (market_tx, market_rx) = futures::channel::mpsc::unbounded();
    let reg = registry_with(
        Arc::new(MockExecutionGateway::new()),
        Arc::new(ProgressionFeed(std::sync::Mutex::new(Some(market_rx)))),
    );
    reg.register::<apexes_live_trading::IndependentLaunchPolicy, ()>(
        (),
        apexes_live_trading::IndependentLaunchPolicy::new("e".repeat(64)).unwrap(),
    )
    .unwrap();
    let health = Arc::new(apexes_oms::KillSwitch::managed());
    let mut config = base_config();
    config.ems_postgres_url = relay.url.clone();
    config.kill_switch = Some(health.clone());
    config.reconcile_interval = Duration::from_millis(100);
    let mut store =
        OrderStore::new_qualified_with_health(&relay.url, &connected, Some(health.clone()))
            .await
            .unwrap();
    store.bind_spot_inventory(OWNER).await.unwrap();
    let mut manager = OrderManager::new(store, &reg)
        .await
        .unwrap()
        .with_kill_switch(health.clone())
        .with_spot_scope(&config.instruments);
    health.begin_reconciliation();
    recover_live_state(&mut manager, &[AssetClass::Spot], async {
        Ok(ExchangeSnapshot::default())
    })
    .await
    .unwrap();
    assert!(manager.spot_inventory_fills().await.unwrap().is_empty());
    let mut active = Probe::new(999);
    let mut candidate = Probe::new(0);
    for instance in [&mut active, &mut candidate] {
        instance.config_digest = Some(identity().config_sha256);
        instance.source_digest = Some("d".repeat(64));
    }
    let observed = candidate.observed.clone();
    let (stop, receiver) = oneshot::channel();
    let mut run = Box::pin(run_live_trading_with_startup(
        config,
        &reg,
        StrategyStartup::Restore {
            active,
            candidate,
            selection: Box::new(selection.clone()),
        },
        manager,
        futures::stream::empty(),
        receiver,
    ));
    let driver = async {
        let mut event = sample_events().pop().unwrap();
        if let MarketEvent::Trade(t) = &mut event {
            t.timestamp = Utc::now();
        }
        market_tx.unbounded_send(event).unwrap();
        while observed.lock().unwrap().is_empty() || health.blocks_submissions() {
            tokio::task::yield_now().await;
        }
        assert_eq!(health.phase(), Some(apexes_oms::SessionPhase::Running));
        drop(relay);
        health.wait_engaged().await;
        assert!(health.blocks_submissions());
        health.startup_ready();
        assert!(health.blocks_submissions());
        stop.send(()).unwrap();
        market_tx
    };
    let feed = tokio::time::timeout(Duration::from_secs(15), async { tokio::select! { _ = &mut run => panic!("restored runner ended before controlled connection loss"), feed = driver => feed } }).await.unwrap();
    let _result = tokio::time::timeout(Duration::from_secs(15), &mut run)
        .await
        .expect("runner stop bounded after connection loss");
    drop(run);
    drop(feed);
    assert!(health.is_engaged());
    assert_eq!(fixture.claim_count().await, 1);
    assert_old_head(&fixture, &selection).await;
    fixture.cleanup().await;
}

struct PendingStartupFeed {
    reached: Arc<tokio::sync::Notify>,
    during_subscribe: bool,
}

#[async_trait]
impl MarketDataProvider for PendingStartupFeed {
    async fn subscribe(
        &self,
        _: &[Instrument],
    ) -> Result<BoxStream<'static, MarketEvent>, ApexesError> {
        if self.during_subscribe {
            self.reached.notify_one();
            return futures::future::pending().await;
        }
        let reached = self.reached.clone();
        Ok(Box::pin(futures::stream::poll_fn(move |_| {
            reached.notify_one();
            std::task::Poll::Pending
        })))
    }
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL"]
async fn managed_startup_cancellation_faults_before_readiness() {
    for stage in 0..3 {
        let fixture = Fixture::new().await;
        let selection = fixture.seed().await;
        let reached = Arc::new(tokio::sync::Notify::new());
        let reg = registry_with(
            Arc::new(MockExecutionGateway::new()),
            Arc::new(PendingStartupFeed {
                reached: reached.clone(),
                during_subscribe: stage == 1,
            }),
        );
        let (manager, config, health) = fixture.manager(&reg).await;
        let probe = Probe::new(0);
        let observed = probe.observed.clone();
        let (stop, receiver) = oneshot::channel();
        let run = run_live_trading_with_startup(
            config,
            &reg,
            restore_startup(selection.clone(), probe),
            manager,
            futures::stream::empty(),
            receiver,
        );
        let pool = sqlx::PgPool::connect(&fixture.url).await.unwrap();
        if stage == 0 {
            cancel_observed_head_wait(&pool, async { run.await.map(|_| ()) }).await;
        } else {
            let mut run = Box::pin(run);
            tokio::select! {
                _ = &mut run => panic!("runner returned before startup cancellation stage {stage}"),
                hit = tokio::time::timeout(Duration::from_secs(10), reached.notified()) => hit.unwrap(),
            }
            drop(run);
        }
        drop(stop);
        assert!(observed.lock().unwrap().is_empty());
        assert!(
            health.is_engaged(),
            "startup cancellation did not latch health at stage {stage}"
        );
        health.startup_ready();
        assert!(health.blocks_submissions());
        assert_eq!(fixture.claim_count().await, i64::from(stage != 0));
        assert_old_head(&fixture, &selection).await;
        pool.close().await;
        fixture.cleanup().await;
    }
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL"]
async fn managed_startup_faults_on_claim_commit_interruption() {
    use super::commit_transport::{Fault, Relay};
    for fault in [
        Fault::Before,
        Fault::After,
        Fault::CancelStaging,
        Fault::CancelBefore,
        Fault::CancelAfter,
    ] {
        let fixture = Fixture::new().await;
        let selection = fixture.seed().await;
        let relay = Relay::start_startup_claim(&fixture.url, fault).await;
        let proxied = Fixture {
            admin: fixture.admin.clone(),
            schema: fixture.schema.clone(),
            url: relay.url.clone(),
        };
        let reg = registry();
        let (manager, config, health) = proxied.manager(&reg).await;
        let probe = Probe::new(0);
        let observed = probe.observed.clone();
        let (stop, receiver) = oneshot::channel();
        let mut run = Box::pin(run_live_trading_with_startup(
            config,
            &reg,
            restore_startup(selection.clone(), probe),
            manager,
            futures::stream::empty(),
            receiver,
        ));
        if fault.cancellation() {
            tokio::select! {
                _ = &mut run => panic!("runner returned before claim interruption"),
                hit = tokio::time::timeout(Duration::from_secs(10), relay.hit()) => hit.unwrap(),
            }
            drop(run);
            tokio::time::timeout(Duration::from_secs(5), relay.release())
                .await
                .unwrap();
        } else {
            assert!(
                tokio::time::timeout(Duration::from_secs(10), run)
                    .await
                    .unwrap()
                    .is_err()
            );
        }
        drop(stop);
        relay.verify(fault);
        assert!(observed.lock().unwrap().is_empty());
        assert!(
            health.is_engaged(),
            "claim interruption did not latch health: {fault:?}"
        );
        health.startup_ready();
        assert!(health.blocks_submissions());
        drop(relay);
        // Reopen independently rather than reusing any uncertain connection.
        let mut store = fixture.store().await;
        let opening = store
            .inspect_opening_checkpoint(selection.receipt(), OWNER_SHA256, &fixture.url)
            .await;
        assert_eq!(
            opening.is_ok(),
            !fault.committed(),
            "unexpected opening qualification: {fault:?}"
        );
        drop(store);
        assert_eq!(fixture.claim_count().await, i64::from(fault.committed()));
        assert_old_head(&fixture, &selection).await;
        let (manager, config, health) = fixture.manager(&reg).await;
        let probe = Probe::new(0);
        let observed = probe.observed.clone();
        let result = run_startup(
            config,
            &reg,
            restore_startup(selection.clone(), probe),
            manager,
        )
        .await;
        if fault.committed() {
            assert!(result.is_err());
            assert!(health.is_engaged());
            assert!(observed.lock().unwrap().is_empty());
        } else {
            assert!(
                result.is_ok(),
                "fresh independently qualified startup refused after exact rollback"
            );
            assert!(!health.is_engaged());
            assert!(!observed.lock().unwrap().is_empty());
        }
        assert_eq!(fixture.claim_count().await, 1);
        assert_old_head(&fixture, &selection).await;
        fixture.cleanup().await;
    }
}

struct RefusedStartupFeed;

#[async_trait]
impl MarketDataProvider for RefusedStartupFeed {
    async fn subscribe(
        &self,
        _: &[Instrument],
    ) -> Result<BoxStream<'static, MarketEvent>, ApexesError> {
        Err(ApexesError::SubscriptionFailed {
            symbol: "BTCUSDT".into(),
            venue: Venue::Binance,
            reason: "injected startup subscription refusal".into(),
            source_detail: None,
        })
    }
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL"]
async fn managed_startup_subscription_refusal_consumes_claim_and_latches_health() {
    let fixture = Fixture::new().await;
    let selection = fixture.seed().await;
    let reg = registry_with(
        Arc::new(MockExecutionGateway::new()),
        Arc::new(RefusedStartupFeed),
    );
    let (manager, config, health) = fixture.manager(&reg).await;
    let probe = Probe::new(0);
    let observed = probe.observed.clone();
    assert!(
        run_startup(
            config,
            &reg,
            restore_startup(selection.clone(), probe),
            manager
        )
        .await
        .is_err()
    );
    assert!(observed.lock().unwrap().is_empty());
    assert!(health.is_engaged());
    health.startup_ready();
    assert!(health.blocks_submissions());
    assert_eq!(fixture.claim_count().await, 1);
    assert_old_head(&fixture, &selection).await;
    let reg = registry();
    let (manager, config, health) = fixture.manager(&reg).await;
    assert!(
        run_startup(
            config,
            &reg,
            restore_startup(selection.clone(), Probe::new(0)),
            manager
        )
        .await
        .is_err()
    );
    assert!(health.is_engaged());
    assert_eq!(fixture.claim_count().await, 1);
    fixture.cleanup().await;
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL"]
async fn managed_startup_faults_on_ems_migration_commit_interruption() {
    use super::commit_transport::{Fault, Relay};
    for fault in [
        Fault::Before,
        Fault::After,
        Fault::CancelBefore,
        Fault::CancelAfter,
    ] {
        let fixture = Fixture::new().await;
        let selection = fixture.seed().await;
        let relay = Relay::start_ems_migration(&fixture.url, fault).await;
        let proxied = Fixture {
            admin: fixture.admin.clone(),
            schema: fixture.schema.clone(),
            url: relay.url.clone(),
        };
        let reg = registry();
        let (manager, config, health) = proxied.manager(&reg).await;
        let probe = Probe::new(0);
        let observed = probe.observed.clone();
        let (stop, receiver) = oneshot::channel();
        let mut run = Box::pin(run_live_trading_with_startup(
            config,
            &reg,
            restore_startup(selection.clone(), probe),
            manager,
            futures::stream::empty(),
            receiver,
        ));
        if fault.cancellation() {
            tokio::select! {
                _ = &mut run => panic!("runner returned before migration commit interruption"),
                hit = tokio::time::timeout(Duration::from_secs(10), relay.hit()) => hit.unwrap(),
            }
            drop(run);
            tokio::time::timeout(Duration::from_secs(5), relay.release())
                .await
                .unwrap();
        } else {
            assert!(
                tokio::time::timeout(Duration::from_secs(10), run)
                    .await
                    .unwrap()
                    .is_err()
            );
        }
        drop(stop);
        relay.verify(fault);
        assert!(observed.lock().unwrap().is_empty());
        assert!(
            health.is_engaged(),
            "managed gate was not faulted for {fault:?}"
        );
        health.startup_ready();
        assert!(health.blocks_submissions());
        drop(relay);
        assert_eq!(fixture.claim_count().await, 1);
        assert_old_head(&fixture, &selection).await;
        let (manager, config, health) = fixture.manager(&reg).await;
        let probe = Probe::new(0);
        let observed = probe.observed.clone();
        assert!(
            run_startup(
                config,
                &reg,
                restore_startup(selection.clone(), probe),
                manager
            )
            .await
            .is_err()
        );
        assert!(health.is_engaged());
        assert!(observed.lock().unwrap().is_empty());
        assert_eq!(fixture.claim_count().await, 1);
        fixture.cleanup().await;
    }
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL"]
async fn ems_migration_commit_transport_faults_preserve_exact_schema_outcomes() {
    use super::commit_transport::{Fault, Relay};
    for fault in [
        Fault::Before,
        Fault::After,
        Fault::CancelBefore,
        Fault::CancelAfter,
    ] {
        let fixture = Fixture::new().await;
        let selection = fixture.seed().await;
        let reg = registry();
        let (manager, _, health) = fixture.manager(&reg).await;
        let manager = Arc::new(tokio::sync::Mutex::new(manager));
        let sink = Arc::new(apexes_ems::OrderManagerChildOrderSink::new(manager.clone()));
        let relay = Relay::start_ems_migration(&fixture.url, fault).await;
        let mut init = Box::pin(apexes_ems::PostgresEms::new_with_kill_switch(
            &relay.url,
            sink.clone(),
            Arc::new(apexes_strategy::PriceAndFeeScorer),
            Default::default(),
            None,
            Some(health.clone()),
        ));
        if fault.cancellation() {
            tokio::select! {
                _ = &mut init => panic!("EMS constructor returned before withheld commit acknowledgement"),
                hit = tokio::time::timeout(Duration::from_secs(10), relay.hit()) => hit.unwrap(),
            }
            drop(init);
            tokio::time::timeout(Duration::from_secs(5), relay.release())
                .await
                .unwrap();
        } else {
            assert!(
                tokio::time::timeout(Duration::from_secs(10), init)
                    .await
                    .unwrap()
                    .is_err()
            );
        }
        relay.verify(fault);
        let pool = sqlx::PgPool::connect(&fixture.url).await.unwrap();
        // The guard's release makes the observed schema outcome stable
        // against the abandoned constructor transaction.
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                let mut inspection = pool.begin().await.unwrap();
                let acquired: bool = sqlx::query_scalar(
                    "SELECT pg_try_advisory_xact_lock_shared(hashtext(current_schema()), $1)",
                )
                .bind(apexes_oms::store::EMS_SCHEMA_LOCK_KEY)
                .fetch_one(&mut *inspection)
                .await
                .unwrap();
                if acquired {
                    for relation in [
                        "parent_orders",
                        "parent_order_children",
                        "idx_parent_scoped_intent",
                        "idx_parent_children_dispatch",
                    ] {
                        let exists: bool = sqlx::query_scalar("SELECT to_regclass($1) IS NOT NULL")
                            .bind(relation)
                            .fetch_one(&mut *inspection)
                            .await
                            .unwrap();
                        assert_eq!(
                            exists,
                            fault.committed(),
                            "unexpected {relation} outcome for {fault:?}"
                        );
                    }
                    inspection.rollback().await.unwrap();
                    break;
                }
                inspection.rollback().await.unwrap();
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert_eq!(fixture.claim_count().await, 0);
        for relation in ["orders", "fills"] {
            let count: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
                "SELECT count(*) FROM {relation}"
            )))
            .fetch_one(&pool)
            .await
            .unwrap();
            assert_eq!(count, 0);
        }
        drop(sink);
        drop(manager);
        drop(relay);
        assert_old_head(&fixture, &selection).await;
        let (manager, _, health) = fixture.manager(&reg).await;
        let manager = Arc::new(tokio::sync::Mutex::new(manager));
        let sink = Arc::new(apexes_ems::OrderManagerChildOrderSink::new(manager.clone()));
        // A fresh explicit initialization (not an implicit retry) must
        // succeed for either exact schema outcome.
        let ems = apexes_ems::PostgresEms::new_with_kill_switch(
            &fixture.url,
            sink.clone(),
            Arc::new(apexes_strategy::PriceAndFeeScorer),
            Default::default(),
            None,
            Some(health),
        )
        .await
        .unwrap();
        assert_eq!(
            sqlx::query_scalar::<_, i64>("SELECT count(*) FROM parent_orders")
                .fetch_one(&pool)
                .await
                .unwrap(),
            0
        );
        assert_eq!(
            sqlx::query_scalar::<_, i64>("SELECT count(*) FROM parent_order_children")
                .fetch_one(&pool)
                .await
                .unwrap(),
            0
        );
        drop(ems);
        drop(sink);
        drop(manager);
        assert_old_head(&fixture, &selection).await;
        assert_eq!(fixture.claim_count().await, 0);
        pool.close().await;
        fixture.cleanup().await;
    }
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL"]
async fn opening_admission_refuses_inflight_ems_schema_initialization() {
    let fixture = Fixture::new().await;
    let selection = fixture.seed().await;
    let mut store = fixture.store().await;
    let pool = sqlx::PgPool::connect(&fixture.url).await.unwrap();
    let mut migration = pool.begin().await.unwrap();
    sqlx::query("SELECT pg_advisory_xact_lock(hashtext(current_schema()), $1)")
        .bind(apexes_oms::store::EMS_SCHEMA_LOCK_KEY)
        .execute(&mut *migration)
        .await
        .unwrap();
    sqlx::query(apexes_ems::postgres::PARENT_ORDERS_TABLE_DDL)
        .execute(&mut *migration)
        .await
        .unwrap();
    assert!(
        !sqlx::query_scalar::<_, bool>("SELECT to_regclass('parent_orders') IS NOT NULL")
            .fetch_one(&pool)
            .await
            .unwrap()
    );
    assert!(
        store
            .inspect_opening_checkpoint(selection.receipt(), OWNER_SHA256, &fixture.url)
            .await
            .is_err(),
        "opening inspection accepted uncommitted EMS schema initialization"
    );
    migration.rollback().await.unwrap();
    store
        .inspect_opening_checkpoint(selection.receipt(), OWNER_SHA256, &fixture.url)
        .await
        .unwrap();
    drop(store);
    let reg = registry();
    let (mut manager, config, health) = fixture.manager(&reg).await;
    let migration = hold_ems_schema_guard(&pool).await;
    assert!(matches!(
        manager
            .claim_strategy_startup(selection.receipt(), OWNER_SHA256, &config.ems_postgres_url)
            .await,
        Err(apexes_oms::CheckpointStoreError::Database)
    ));
    assert!(health.is_engaged());
    migration.rollback().await.unwrap();
    drop(manager);
    assert_eq!(fixture.claim_count().await, 0);
    assert_old_head(&fixture, &selection).await;
    let (mut manager, config, health) = fixture.manager(&reg).await;
    manager
        .claim_strategy_startup(selection.receipt(), OWNER_SHA256, &config.ems_postgres_url)
        .await
        .unwrap();
    health.startup_ready();
    let scope = uuid::Uuid::new_v4();
    let next = StateCursor {
        ordinal: cursor().ordinal + 1,
        observed_at: cursor().observed_at + chrono::TimeDelta::seconds(1),
    };
    let envelope = capture(&Probe::new(43), identity(), next).unwrap();
    let before = manager
        .inspect_periodic_candidate_prefix(selection.receipt(), next, scope, 0, &envelope)
        .await
        .unwrap();
    let migration = hold_ems_schema_guard(&pool).await;
    assert!(matches!(
        manager
            .inspect_periodic_candidate_prefix(selection.receipt(), next, scope, 0, &envelope)
            .await,
        Err(apexes_oms::CheckpointStoreError::Database)
    ));
    assert!(!health.is_engaged());
    migration.rollback().await.unwrap();
    assert_eq!(
        manager
            .inspect_periodic_candidate_prefix(selection.receipt(), next, scope, 0, &envelope)
            .await
            .unwrap(),
        before
    );
    let migration = hold_ems_schema_guard(&pool).await;
    assert!(matches!(
        manager
            .publish_coherent_strategy_checkpoint(selection.receipt(), next, scope, 0, &envelope)
            .await,
        Err(apexes_oms::CheckpointStoreError::Database)
    ));
    assert!(health.is_engaged());
    migration.rollback().await.unwrap();
    drop(manager);
    assert_eq!(fixture.claim_count().await, 1);
    assert_old_head(&fixture, &selection).await;
    pool.close().await;
    fixture.cleanup().await;
}

async fn hold_ems_schema_guard(pool: &sqlx::PgPool) -> sqlx::Transaction<'_, sqlx::Postgres> {
    let mut migration = pool.begin().await.unwrap();
    sqlx::query("SELECT pg_advisory_xact_lock(hashtext(current_schema()), $1)")
        .bind(apexes_oms::store::EMS_SCHEMA_LOCK_KEY)
        .execute(&mut *migration)
        .await
        .unwrap();
    migration
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL"]
async fn opening_admission_refuses_unavailable_empty_evidence() {
    for statement in [
        "LOCK TABLE parent_orders IN ROW EXCLUSIVE MODE NOWAIT",
        "LOCK TABLE parent_order_children IN ROW EXCLUSIVE MODE NOWAIT",
        "LOCK TABLE orders IN ROW EXCLUSIVE MODE NOWAIT",
        "LOCK TABLE fills IN ROW EXCLUSIVE MODE NOWAIT",
        "LOCK TABLE spot_parent_allocations IN ROW EXCLUSIVE MODE NOWAIT",
        "LOCK TABLE strategy_checkpoint_startup_claim IN ROW EXCLUSIVE MODE NOWAIT",
        "LOCK TABLE strategy_checkpoint_boundary IN ROW EXCLUSIVE MODE NOWAIT",
        "LOCK TABLE strategy_checkpoint_batch IN ROW EXCLUSIVE MODE NOWAIT",
        "LOCK TABLE strategy_checkpoint_batch_members IN ROW EXCLUSIVE MODE NOWAIT",
    ] {
        let fixture = Fixture::new().await;
        let selection = fixture.seed().await;
        let pool = sqlx::PgPool::connect(&fixture.url).await.unwrap();
        create_empty_ems_tables(&pool).await;
        let mut store = fixture.store().await;
        let mut blocker = pool.begin().await.unwrap();
        sqlx::query(statement).execute(&mut *blocker).await.unwrap();
        assert!(
            tokio::time::timeout(
                Duration::from_secs(10),
                store.inspect_opening_checkpoint(selection.receipt(), OWNER_SHA256, &fixture.url)
            )
            .await
            .unwrap()
            .is_err(),
            "opening inspection accepted {statement}"
        );
        blocker.rollback().await.unwrap();
        store
            .inspect_opening_checkpoint(selection.receipt(), OWNER_SHA256, &fixture.url)
            .await
            .unwrap();
        drop(store);
        let reg = registry();
        let (mut manager, config, health) = fixture.manager(&reg).await;
        let mut blocker = pool.begin().await.unwrap();
        sqlx::query(statement).execute(&mut *blocker).await.unwrap();
        assert!(
            tokio::time::timeout(
                Duration::from_secs(10),
                manager.claim_strategy_startup(
                    selection.receipt(),
                    OWNER_SHA256,
                    &config.ems_postgres_url
                )
            )
            .await
            .unwrap()
            .is_err(),
            "startup claim accepted {statement}"
        );
        blocker.rollback().await.unwrap();
        assert!(health.is_engaged());
        drop(manager);
        assert_eq!(fixture.claim_count().await, 0);
        assert_old_head(&fixture, &selection).await;
        let mut store = fixture.store().await;
        store
            .inspect_opening_checkpoint(selection.receipt(), OWNER_SHA256, &fixture.url)
            .await
            .unwrap();
        drop(store);
        pool.close().await;
        fixture.cleanup().await;
    }
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL"]
async fn opening_collection_requires_unclaimed_checkpoint_and_independent_allocation() {
    use apexes_live_trading as live;
    use apexes_oms::SpotEvidenceBalance;
    let fixture = Fixture::new().await;
    let selection = fixture.seed().await;
    let mut store = fixture.store().await;
    let instruments = base_config().instruments;
    let strategy = serde_json::json!({"RustNative":{"name":"fixture"}});
    let balances = HashMap::from([
        (
            "BTC".into(),
            SpotEvidenceBalance {
                free: dec!(0),
                locked: dec!(0),
            },
        ),
        (
            "USDT".into(),
            SpotEvidenceBalance {
                free: dec!(100000),
                locked: dec!(0),
            },
        ),
        (
            "BNB".into(),
            SpotEvidenceBalance {
                free: dec!(3),
                locked: dec!(0),
            },
        ),
    ]);
    let tracked = vec![("BTC".into(), dec!(0)), ("USDT".into(), dec!(100000))];
    let mut source = CollectionSource {
        terminal: None,
        owner: "0".repeat(64),
        open: 0,
        wallet: Some(balances.clone()),
        trades: Vec::new(),
        calls: Default::default(),
    };
    assert!(matches!(
        selection
            .collect_opening_spot_evidence(
                &mut store,
                &fixture.url,
                &source,
                &strategy,
                &instruments,
                &tracked,
            )
            .await,
        Err(live::OpeningCollectionError::Owner)
    ));
    assert!(source.calls.lock().unwrap().is_empty());
    source.owner = OWNER_SHA256.into();
    assert!(
        selection
            .collect_opening_spot_evidence(
                &mut store,
                "wrong-db",
                &source,
                &strategy,
                &instruments,
                &tracked,
            )
            .await
            .is_err()
    );
    assert!(source.calls.lock().unwrap().is_empty());
    source.open = 1;
    assert!(matches!(
        selection
            .collect_opening_spot_evidence(
                &mut store,
                &fixture.url,
                &source,
                &strategy,
                &instruments,
                &tracked,
            )
            .await,
        Err(live::OpeningCollectionError::OpenOrders)
    ));
    assert_eq!(*source.calls.lock().unwrap(), vec!["open"]);
    source.open = 0;
    source.calls.lock().unwrap().clear();
    let wrong = vec![("BTC".into(), dec!(0)), ("USDT".into(), dec!(99999))];
    assert!(matches!(
        selection
            .collect_opening_spot_evidence(
                &mut store,
                &fixture.url,
                &source,
                &strategy,
                &instruments,
                &wrong,
            )
            .await,
        Err(live::OpeningCollectionError::Allocation(_))
    ));
    source.wallet.as_mut().unwrap().remove("BTC");
    assert!(
        selection
            .collect_opening_spot_evidence(
                &mut store,
                &fixture.url,
                &source,
                &strategy,
                &instruments,
                &tracked,
            )
            .await
            .is_err()
    );
    source.wallet = Some(balances.clone());
    source
        .wallet
        .as_mut()
        .unwrap()
        .get_mut("BNB")
        .unwrap()
        .locked = dec!(1);
    assert!(
        selection
            .collect_opening_spot_evidence(
                &mut store,
                &fixture.url,
                &source,
                &strategy,
                &instruments,
                &tracked,
            )
            .await
            .is_err()
    );
    source.wallet = Some(balances);
    source.calls.lock().unwrap().clear();
    let result = selection
        .collect_opening_spot_evidence(
            &mut store,
            &fixture.url,
            &source,
            &strategy,
            &instruments,
            &tracked,
        )
        .await
        .unwrap();
    assert_eq!(
        *source.calls.lock().unwrap(),
        vec!["open", "wallet", "open"]
    );
    assert_eq!(result.opening.predecessor, *selection.receipt());
    assert_eq!(result.allocation.balances, tracked);
    assert_eq!(result.opening.wallet.balances["BNB"].free, dec!(3));
    assert!(result.open_before.finished_at <= result.opening.wallet.window.started_at);
    assert!(result.opening.wallet.window.finished_at <= result.open_after.started_at);
    assert!(result.open_after.finished_at <= result.inspected_at);
    assert_eq!(fixture.claim_count().await, 0);
    store
        .inspect_opening_checkpoint(selection.receipt(), OWNER_SHA256, &fixture.url)
        .await
        .unwrap();
    let receipt = selection
        .collect_opening_spot_receipt(
            &mut store,
            &fixture.url,
            &source,
            &strategy,
            &instruments,
            &tracked,
        )
        .await
        .unwrap();
    let digest = receipt.sha256().to_owned();
    let dir = std::env::temp_dir().join(format!("apexes-opening-receipt-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir(&dir).unwrap();
    let path = dir.join("opening.json");
    receipt.write_new(&path).unwrap();
    assert!(receipt.write_new(&path).is_err());
    assert!(live::OpeningCollectionReceipt::read(&path, &"0".repeat(64)).is_err());
    let reopened = live::OpeningCollectionReceipt::read(&path, &digest).unwrap();
    let mut modified: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    modified["body"]["allocation"]["balances"][0][1] = serde_json::json!("123");
    let altered = dir.join("altered.json");
    std::fs::write(&altered, serde_json::to_vec(&modified).unwrap()).unwrap();
    assert!(live::OpeningCollectionReceipt::read(&altered, &digest).is_err());
    let mut padded = std::fs::read(&path).unwrap();
    padded.push(b' ');
    let noncanonical = dir.join("noncanonical.json");
    std::fs::write(&noncanonical, padded).unwrap();
    assert!(live::OpeningCollectionReceipt::read(&noncanonical, &digest).is_err());
    drop(store);
    tokio::time::sleep(Duration::from_millis(5)).await;
    let a = flat_boundary_at(&fixture, selection.clone(), Utc::now()).await;
    let mut store = fixture.store().await;
    let closing = a
        .selection
        .collect_spot_evidence_receipt(&mut store, &fixture.url, &source, &strategy, &instruments)
        .await
        .unwrap();
    let pair = |tracked| live::OpeningClosingEvidenceSelection {
        opening: &reopened,
        opening_sha256: &digest,
        tracked_balances: tracked,
        closing: &closing,
        closing_sha256: closing.sha256(),
    };
    let historical = a
        .selection
        .inspect_opening_collection_receipt(&mut store, &fixture.url, &instruments, pair(&tracked))
        .await
        .unwrap();
    assert_eq!(historical.inspected_at, receipt.collected_at());
    assert_eq!(historical.allocation.balances, tracked);
    assert_eq!(historical.opening.wallet.balances["BNB"].free, dec!(3));
    assert!(
        a.selection
            .inspect_opening_collection_receipt(
                &mut store,
                &fixture.url,
                &instruments,
                pair(&wrong),
            )
            .await
            .is_err()
    );
    assert!(
        a.selection
            .inspect_opening_collection_receipt(&mut store, &fixture.url, &[], pair(&tracked),)
            .await
            .is_err()
    );
    std::fs::remove_dir_all(dir).unwrap();
    source.calls.lock().unwrap().clear();
    assert!(
        selection
            .collect_opening_spot_evidence(
                &mut store,
                &fixture.url,
                &source,
                &strategy,
                &instruments,
                &tracked,
            )
            .await
            .is_err()
    );
    assert!(source.calls.lock().unwrap().is_empty());
    assert_eq!(fixture.claim_count().await, 1);
    store
        .verify_coherent_boundary(a.selection.receipt())
        .await
        .unwrap();
    drop(store);
    fixture.cleanup().await;
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL"]
async fn receipt_bound_transition_requires_both_selected_collections_and_full_qualification() {
    use apexes_live_trading as live;
    use apexes_oms::SpotEvidenceBalance;
    let fixture = Fixture::new().await;
    let selection = fixture.seed().await;
    let mut store = fixture.store().await;
    let instruments = base_config().instruments;
    let strategy = serde_json::json!({"RustNative":{"name":"fixture"}});
    let tracked: Vec<(String, rust_decimal::Decimal)> =
        vec![("BTC".into(), dec!(0)), ("USDT".into(), dec!(100000))];
    let source = CollectionSource {
        terminal: None,
        owner: OWNER_SHA256.into(),
        open: 0,
        wallet: Some(
            tracked
                .iter()
                .map(|(asset, free)| {
                    (
                        asset.clone(),
                        SpotEvidenceBalance {
                            free: *free,
                            locked: dec!(0),
                        },
                    )
                })
                .collect(),
        ),
        trades: Vec::new(),
        calls: Default::default(),
    };
    let opening = selection
        .collect_opening_spot_receipt(
            &mut store,
            &fixture.url,
            &source,
            &strategy,
            &instruments,
            &tracked,
        )
        .await
        .unwrap();
    let alternate_opening = selection
        .collect_opening_spot_receipt(
            &mut store,
            &fixture.url,
            &source,
            &strategy,
            &instruments,
            &tracked,
        )
        .await
        .unwrap();
    assert_ne!(opening.sha256(), alternate_opening.sha256());
    assert_eq!(fixture.claim_count().await, 0);
    drop(store);
    tokio::time::sleep(Duration::from_millis(5)).await;
    let mut run = flat_boundary_at(&fixture, selection, Utc::now()).await;
    let mut store = fixture.store().await;
    let closing = run
        .selection
        .collect_spot_evidence_receipt(&mut store, &fixture.url, &source, &strategy, &instruments)
        .await
        .unwrap();
    let retained = run
        .selection
        .inspect_spot_collection_receipt(
            &mut store,
            &fixture.url,
            &instruments,
            &closing,
            closing.sha256(),
        )
        .await
        .unwrap();
    // Mock independent position observation within the closing wallet window.
    run.positions.captured_at = retained.wallet.window.finished_at;
    let mut inputs = live::ReceiptTransitionEvidence {
        instruments: &instruments,
        collections: live::OpeningClosingEvidenceSelection {
            opening: &opening,
            opening_sha256: opening.sha256(),
            tracked_balances: &tracked,
            closing: &closing,
            closing_sha256: closing.sha256(),
        },
        positions: &run.positions,
        fees: &run.fees,
        marks: &run.marks,
        conversion: &run.conversion,
        observations: &run.observations,
        registered_risk: None,
        market_monitor: None,
        margin_tiers: None,
    };
    let witness = run
        .selection
        .inspect_receipt_bound_transition(
            &mut store,
            &fixture.url,
            (Probe::new(0), Probe::new(0)),
            &inputs,
        )
        .await
        .unwrap();
    let dir =
        std::env::temp_dir().join(format!("apexes-bound-transition-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir(&dir).unwrap();
    let path = dir.join("witness.json");
    witness.write_new(&path).unwrap();
    assert!(witness.write_new(&path).is_err());
    assert!(live::ReceiptBoundTransitionWitness::read(&path, &"0".repeat(64)).is_err());
    assert!(live::OfflineTransitionWitness::read(&path).is_err());
    let reopened = live::ReceiptBoundTransitionWitness::read(&path, witness.sha256()).unwrap();
    let requalified = run
        .selection
        .inspect_receipt_bound_transition(
            &mut store,
            &fixture.url,
            (Probe::new(0), Probe::new(0)),
            &inputs,
        )
        .await
        .unwrap();
    reopened.compare(&requalified).unwrap();
    inputs.collections.opening = &alternate_opening;
    assert!(
        run.selection
            .inspect_receipt_bound_transition(
                &mut store,
                &fixture.url,
                (Probe::new(0), Probe::new(0)),
                &inputs,
            )
            .await
            .is_err()
    );
    inputs.collections.opening_sha256 = alternate_opening.sha256();
    let alternate = run
        .selection
        .inspect_receipt_bound_transition(
            &mut store,
            &fixture.url,
            (Probe::new(0), Probe::new(0)),
            &inputs,
        )
        .await
        .unwrap();
    assert!(reopened.compare(&alternate).is_err());
    inputs.collections.closing_sha256 = opening.sha256();
    assert!(
        run.selection
            .inspect_receipt_bound_transition(
                &mut store,
                &fixture.url,
                (Probe::new(0), Probe::new(0)),
                &inputs,
            )
            .await
            .is_err()
    );
    inputs.collections.closing_sha256 = closing.sha256();
    let mut wrong = run.positions.clone();
    wrong.owner_fingerprint = "0".repeat(64);
    inputs.positions = &wrong;
    assert!(
        run.selection
            .inspect_receipt_bound_transition(
                &mut store,
                &fixture.url,
                (Probe::new(0), Probe::new(0)),
                &inputs,
            )
            .await
            .is_err()
    );
    let mut modified: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    modified["body"]["opening_sha256"] = serde_json::json!(alternate_opening.sha256());
    let altered = dir.join("altered.json");
    std::fs::write(&altered, serde_json::to_vec(&modified).unwrap()).unwrap();
    assert!(live::ReceiptBoundTransitionWitness::read(&altered, witness.sha256()).is_err());
    assert_eq!(fixture.claim_count().await, 1);
    store
        .verify_coherent_boundary(run.selection.receipt())
        .await
        .unwrap();
    std::fs::remove_dir_all(dir).unwrap();
    drop(store);
    fixture.cleanup().await;
}

#[test]
#[ignore = "requires isolated PostgreSQL"]
fn receipt_bound_successor_requalifies_two_preserved_runs_and_rejects_late_closing() {
    // This recovery graph holds several large strategy and evidence values
    // across awaits. Keep its test-only stack budget explicit, as in the
    // paired retained/reset handoff qualification below.
    std::thread::Builder::new()
        .name("receipt-bound-successor".into())
        .stack_size(64 * 1024 * 1024)
        .spawn(|| {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("build recovery test runtime")
                .block_on(exercise_receipt_bound_successor(RiskPairMode::Absent));
        })
        .expect("spawn large-stack recovery test thread")
        .join()
        .expect("receipt-bound successor recovery fixture thread");
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum RiskPairMode {
    Absent,
    Retained,
    Reset,
}

#[test]
#[ignore = "requires isolated PostgreSQL"]
fn dual_handoff_qualifies_nonzero_registered_risk_and_rejects_reset() {
    // This fixture intentionally traverses two complete recovery graphs.
    // Give libtest's synchronous test thread enough stack for the nested
    // state machines; the future is not Send because strategies are local.
    std::thread::Builder::new()
        .name("dual-handoff-recovery".into())
        .stack_size(32 * 1024 * 1024)
        .spawn(|| {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("build recovery test runtime")
                .block_on(async {
                    exercise_receipt_bound_successor(RiskPairMode::Retained).await;
                    exercise_receipt_bound_successor(RiskPairMode::Reset).await;
                });
        })
        .expect("spawn large-stack recovery test thread")
        .join()
        .expect("dual recovery fixture thread");
}

// Test-only initial historical risk state, constructed through built-in
// callbacks rather than checkpoint DTO mutation.
fn risk_pair_checker(seed: bool, previous_events: usize) -> Arc<apexes_risk::CompositeRiskChecker> {
    use apexes_risk::{
        CircuitBreaker, CompositeRiskChecker, LimitChecker, MarginMonitor, MarketConditionConfig,
        MarketConditionMonitor, PriceSource, RiskLimits,
    };
    let limits = RiskLimits {
        max_daily_trade_count: Some(5),
        min_account_equity: Some(dec!(10)),
        ..Default::default()
    };
    let (cpre, cin) = CircuitBreaker::new(limits.clone()).split();
    let (mpre, mevent, _) = MarketConditionMonitor::new(MarketConditionConfig {
        volatility_window: 3,
        volatility_threshold: dec!(1),
        jump_threshold_pct: dec!(0.05),
        sensitivity: dec!(1),
        price_source: PriceSource::Trade,
        account_equity_volatility_threshold: Some(dec!(1)),
        include_spot: true,
    })
    .split();
    let (margin_pre, margin_position) = MarginMonitor::new(dec!(1.5)).split();
    let checker = Arc::new(
        CompositeRiskChecker::new()
            .with_pre_trade_check(Box::new(LimitChecker::new(limits)))
            .with_pre_trade_check(Box::new(cpre))
            .with_pre_trade_check(Box::new(mpre))
            .with_in_trade_monitor(Box::new(cin))
            .with_market_condition_monitor(Box::new(mevent))
            .with_pre_trade_check(Box::new(margin_pre))
            .with_position_monitor(Box::new(margin_position)),
    );
    if seed {
        let at = cursor().observed_at;
        checker.on_order_accepted(&callback_probe_intent(false), at);
        let fill = apexes_core::Fill {
            id: apexes_core::FillId(uuid::Uuid::new_v4()),
            order_id: OrderId(uuid::Uuid::new_v4()),
            symbol: "BTCUSDT".into(),
            venue: Venue::Binance,
            side: Side::Buy,
            price: dec!(100),
            quantity: dec!(1),
            fee: dec!(0),
            fee_currency: None,
            filled_at: at,
            leverage: None,
            margin_mode: None,
        };
        assert!(
            checker
                .on_fill(&fill, &HashMap::new(), &HashMap::new())
                .is_err()
        );
        assert!(
            checker
                .on_tick(&HashMap::from([(
                    "BTCUSDT".into(),
                    apexes_strategy::PositionMarginStatus {
                        margin_ratio: Some(dec!(1.2)),
                        liquidation_price: None,
                    }
                )]))
                .is_err()
        );
        for equity in [dec!(90000), dec!(95000)]
            .into_iter()
            .chain(std::iter::repeat_n(dec!(100000), previous_events))
        {
            let _ = checker.on_equity_update(equity);
        }
        let mut event = sample_events().pop().unwrap();
        for price in [dec!(90), dec!(95)]
            .into_iter()
            .chain(std::iter::repeat_n(dec!(100), previous_events))
        {
            let MarketEvent::Trade(trade) = &mut event else {
                panic!("trade fixture")
            };
            trade.price = price;
            let _ = checker.on_market_event(&event);
        }
    }
    checker
}

async fn exercise_receipt_bound_successor(mode: RiskPairMode) {
    use apexes_live_trading as live;
    use apexes_oms::SpotEvidenceBalance;
    let first = Fixture::new().await;
    let second = Fixture::new().await;
    let instruments = base_config().instruments;
    let strategy = serde_json::json!({"RustNative":{"name":"fixture"}});
    let tracked: Vec<(String, rust_decimal::Decimal)> =
        vec![("BTC".into(), dec!(0)), ("USDT".into(), dec!(100000))];
    let source = CollectionSource {
        terminal: None,
        owner: OWNER_SHA256.into(),
        open: 0,
        wallet: Some(
            tracked
                .iter()
                .map(|(asset, free)| {
                    (
                        asset.clone(),
                        SpotEvidenceBalance {
                            free: *free,
                            locked: dec!(0),
                        },
                    )
                })
                .collect(),
        ),
        trades: Vec::new(),
        calls: Default::default(),
    };
    let previous = first.seed().await;
    let mut first_store = first.store().await;
    let ao = previous
        .collect_opening_spot_receipt(
            &mut first_store,
            &first.url,
            &source,
            &strategy,
            &instruments,
            &tracked,
        )
        .await
        .unwrap();
    drop(first_store);
    tokio::time::sleep(Duration::from_millis(5)).await;
    let pristine = (mode != RiskPairMode::Absent).then(|| {
        risk_pair_checker(false, 0)
            .inspect_registered_state()
            .unwrap()
    });
    let a_checker = (mode != RiskPairMode::Absent).then(|| risk_pair_checker(true, 0));
    let mut a = flat_boundary_with_checker(&first, previous, Utc::now(), a_checker).await;
    let mut first_store = first.store().await;
    let ac = a
        .selection
        .collect_spot_evidence_receipt(
            &mut first_store,
            &first.url,
            &source,
            &strategy,
            &instruments,
        )
        .await
        .unwrap();
    let retained = a
        .selection
        .inspect_spot_collection_receipt(
            &mut first_store,
            &first.url,
            &instruments,
            &ac,
            ac.sha256(),
        )
        .await
        .unwrap();
    a.positions.captured_at = retained.wallet.window.finished_at;

    let boundary = a.selection.receipt();
    let bytes = first_store
        .load_strategy_checkpoint(Some(&boundary.checkpoint))
        .await
        .unwrap()
        .unwrap();
    let mut second_store = second.store().await;
    let receipt = second_store
        .publish_strategy_checkpoint(
            None,
            &boundary.checkpoint.identity,
            boundary.checkpoint.cursor,
            &bytes,
        )
        .await
        .unwrap();
    assert_eq!(receipt, boundary.checkpoint);
    let previous = RecoverySelection::new(OWNER_SHA256.into(), receipt, HashMap::new()).unwrap();
    let bo = previous
        .collect_opening_spot_receipt(
            &mut second_store,
            &second.url,
            &source,
            &strategy,
            &instruments,
            &tracked,
        )
        .await
        .unwrap();
    drop(second_store);
    tokio::time::sleep(Duration::from_millis(5)).await;
    let b_checker = (mode != RiskPairMode::Absent)
        .then(|| risk_pair_checker(mode == RiskPairMode::Retained, 1));
    let mut b = flat_boundary_with_checker(&second, previous, Utc::now(), b_checker).await;
    let mut second_store = second.store().await;
    let bc = b
        .selection
        .collect_spot_evidence_receipt(
            &mut second_store,
            &second.url,
            &source,
            &strategy,
            &instruments,
        )
        .await
        .unwrap();
    let retained = b
        .selection
        .inspect_spot_collection_receipt(
            &mut second_store,
            &second.url,
            &instruments,
            &bc,
            bc.sha256(),
        )
        .await
        .unwrap();
    b.positions.captured_at = retained.wallet.window.finished_at;
    fn inputs<'a>(
        run: &'a FlatTransitionFixture,
        opening: &'a live::OpeningCollectionReceipt,
        closing: &'a live::SpotCollectionReceipt,
        tracked: &'a [(String, rust_decimal::Decimal)],
        pristine: Option<&'a apexes_risk::RegisteredRiskSnapshot>,
    ) -> live::ReceiptTransitionEvidence<'a> {
        live::ReceiptTransitionEvidence {
            instruments: &run.instruments,
            collections: live::OpeningClosingEvidenceSelection {
                opening,
                opening_sha256: opening.sha256(),
                tracked_balances: tracked,
                closing,
                closing_sha256: closing.sha256(),
            },
            positions: &run.positions,
            fees: &run.fees,
            marks: &run.marks,
            conversion: &run.conversion,
            observations: &run.observations,
            registered_risk: pristine,
            market_monitor: None,
            margin_tiers: None,
        }
    }
    let ae = inputs(&a, &ao, &ac, &tracked, pristine.as_ref());
    let be = inputs(&b, &bo, &bc, &tracked, pristine.as_ref());
    let aw = a
        .selection
        .inspect_receipt_bound_transition(
            &mut first_store,
            &first.url,
            (Probe::new(0), Probe::new(0)),
            &ae,
        )
        .await
        .unwrap();
    let bw = b
        .selection
        .inspect_receipt_bound_transition(
            &mut second_store,
            &second.url,
            (Probe::new(0), Probe::new(0)),
            &be,
        )
        .await
        .unwrap();
    macro_rules! check_pair {
        ($a:expr, $aw:expr, $ad:expr, $bw:expr, $bd:expr) => {
            live::inspect_receipt_bound_successor(
                live::ReceiptBoundSuccessorRun {
                    selection: &a.selection,
                    store: &mut first_store,
                    ems_postgres_url: &first.url,
                    strategies: (Probe::new(0), Probe::new(0)),
                    evidence: $a,
                    witness: $aw,
                    witness_sha256: $ad,
                },
                live::ReceiptBoundSuccessorRun {
                    selection: &b.selection,
                    store: &mut second_store,
                    ems_postgres_url: &second.url,
                    strategies: (Probe::new(0), Probe::new(0)),
                    evidence: &be,
                    witness: $bw,
                    witness_sha256: $bd,
                },
            )
            .await
        };
    }
    check_pair!(&ae, &aw, aw.sha256(), &bw, bw.sha256()).unwrap();
    assert!(check_pair!(&ae, &aw, &"0".repeat(64), &bw, bw.sha256()).is_err());
    assert!(check_pair!(&ae, &aw, aw.sha256(), &aw, aw.sha256()).is_err());

    assert!(
        b.selection
            .inspect_closing_risk_receipt(
                &mut second_store,
                &second.url,
                &a.closing_risk_receipt,
                &a.closing_risk_digest,
            )
            .await
            .is_err()
    );
    b.selection
        .inspect_closing_risk_receipt(
            &mut second_store,
            &second.url,
            &b.closing_risk_receipt,
            &b.closing_risk_digest,
        )
        .await
        .unwrap();
    let independent = b
        .selection
        .inspect_opening_risk_receipt(
            &mut second_store,
            &second.url,
            &b.opening_risk_receipt,
            &b.opening_risk_digest,
        )
        .await
        .unwrap();
    assert!(
        b.selection
            .inspect_opening_risk_receipt(
                &mut second_store,
                &second.url,
                &a.opening_risk_receipt,
                &a.opening_risk_digest,
            )
            .await
            .is_err()
    );
    fn handoffs(run: &FlatTransitionFixture) -> live::RiskProgressionHandoffSelection<'_> {
        live::RiskProgressionHandoffSelection {
            opening: live::OpeningRiskReceiptSelection {
                receipt: &run.opening_risk_receipt,
                sha256: &run.opening_risk_digest,
            },
            closing: live::ClosingRiskReceiptSelection {
                receipt: &run.closing_risk_receipt,
                sha256: &run.closing_risk_digest,
            },
        }
    }
    if mode != RiskPairMode::Absent {
        for (run, store, url, evidence) in [
            (&a, &mut first_store, first.url.as_str(), &ae),
            (&b, &mut second_store, second.url.as_str(), &be),
        ] {
            run.selection
                .inspect_independent_market_replay(
                    store,
                    url,
                    (Probe::new(0), Probe::new(0)),
                    evidence,
                    live::OpeningRiskReceiptSelection {
                        receipt: &run.opening_risk_receipt,
                        sha256: &run.opening_risk_digest,
                    },
                )
                .await
                .unwrap();
        }
        assert!(
            b.selection
                .inspect_independent_market_replay(
                    &mut second_store,
                    &second.url,
                    (Probe::new(0), Probe::new(0)),
                    &be,
                    live::OpeningRiskReceiptSelection {
                        receipt: &a.opening_risk_receipt,
                        sha256: &a.opening_risk_digest,
                    },
                )
                .await
                .is_err()
        );
    }
    if mode == RiskPairMode::Absent {
        assert!(
            a.selection
                .inspect_receipt_bound_risk_progression(
                    &mut first_store,
                    &first.url,
                    (Probe::new(0), Probe::new(0)),
                    &ae,
                    handoffs(&a),
                )
                .await
                .is_err()
        );
    } else {
        let first_result = a
            .selection
            .inspect_receipt_bound_risk_progression(
                &mut first_store,
                &first.url,
                (Probe::new(0), Probe::new(0)),
                &ae,
                handoffs(&a),
            )
            .await
            .unwrap();
        let second_result = b
            .selection
            .inspect_receipt_bound_risk_progression(
                &mut second_store,
                &second.url,
                (Probe::new(0), Probe::new(0)),
                &be,
                handoffs(&b),
            )
            .await
            .unwrap();
        assert_ne!(first_result.sha256(), second_result.sha256());
        assert!(first_result.compare(&second_result).is_err());
        let dir = std::env::temp_dir().join(format!("apexes-progression-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir(&dir).unwrap();
        let path = dir.join("progression.json");
        second_result.write_new(&path).unwrap();
        assert!(second_result.write_new(&path).is_err());
        let reopened = live::RiskProgressionWitness::read(&path, second_result.sha256()).unwrap();
        assert!(live::RiskProgressionWitness::read(&path, first_result.sha256()).is_err());
        assert!(live::ReceiptBoundTransitionWitness::read(&path, second_result.sha256()).is_err());
        reopened
            .compare(
                &b.selection
                    .inspect_receipt_bound_risk_progression(
                        &mut second_store,
                        &second.url,
                        (Probe::new(0), Probe::new(0)),
                        &be,
                        handoffs(&b),
                    )
                    .await
                    .unwrap(),
            )
            .unwrap();
        let mut wrong = handoffs(&b);
        wrong.closing = handoffs(&a).closing;
        assert!(
            b.selection
                .inspect_receipt_bound_risk_progression(
                    &mut second_store,
                    &second.url,
                    (Probe::new(0), Probe::new(0)),
                    &be,
                    wrong,
                )
                .await
                .is_err()
        );
        let mut wrong = handoffs(&b);
        wrong.opening.sha256 = first_result.sha256();
        assert!(
            b.selection
                .inspect_receipt_bound_risk_progression(
                    &mut second_store,
                    &second.url,
                    (Probe::new(0), Probe::new(0)),
                    &be,
                    wrong,
                )
                .await
                .is_err()
        );
        macro_rules! progression_pair {
            ($prior:expr, $prior_digest:expr, $next:expr, $next_digest:expr) => {
                Box::pin(live::inspect_progression_bound_successor_receipt(
                    live::ProgressionBoundSuccessorRun {
                        run: live::ReceiptBoundSuccessorRun {
                            selection: &a.selection,
                            store: &mut first_store,
                            ems_postgres_url: &first.url,
                            strategies: (Probe::new(0), Probe::new(0)),
                            evidence: &ae,
                            witness: &aw,
                            witness_sha256: aw.sha256(),
                        },
                        progression_strategies: (Probe::new(0), Probe::new(0)),
                        progression: $prior,
                        progression_sha256: $prior_digest,
                        handoffs: handoffs(&a),
                    },
                    live::ProgressionBoundSuccessorRun {
                        run: live::ReceiptBoundSuccessorRun {
                            selection: &b.selection,
                            store: &mut second_store,
                            ems_postgres_url: &second.url,
                            strategies: (Probe::new(0), Probe::new(0)),
                            evidence: &be,
                            witness: &bw,
                            witness_sha256: bw.sha256(),
                        },
                        progression_strategies: (Probe::new(0), Probe::new(0)),
                        progression: $next,
                        progression_sha256: $next_digest,
                        handoffs: handoffs(&b),
                    },
                ))
                .await
            };
        }
        let pair = progression_pair!(
            &first_result,
            first_result.sha256(),
            &reopened,
            second_result.sha256()
        );
        if mode == RiskPairMode::Retained {
            let pair = pair.unwrap();
            let pair_path = dir.join("progression-successor.json");
            pair.write_new(&pair_path).unwrap();
            assert!(pair.write_new(&pair_path).is_err());
            let retained =
                live::ProgressionBoundSuccessorReceipt::read(&pair_path, pair.sha256()).unwrap();
            assert!(
                live::ProgressionBoundSuccessorReceipt::read(&pair_path, first_result.sha256())
                    .is_err()
            );
            assert!(
                live::DualRiskHandoffSuccessorReceipt::read(&pair_path, pair.sha256()).is_err()
            );
            retained
                .compare(
                    &progression_pair!(
                        &first_result,
                        first_result.sha256(),
                        &reopened,
                        second_result.sha256()
                    )
                    .unwrap(),
                )
                .unwrap();
            assert!(
                progression_pair!(
                    &first_result,
                    &"0".repeat(64),
                    &reopened,
                    second_result.sha256()
                )
                .is_err()
            );
            assert!(
                progression_pair!(
                    &reopened,
                    second_result.sha256(),
                    &first_result,
                    first_result.sha256()
                )
                .is_err()
            );
            assert!(
                progression_pair!(
                    &first_result,
                    first_result.sha256(),
                    &first_result,
                    first_result.sha256()
                )
                .is_err()
            );
            let mut tampered: serde_json::Value =
                serde_json::from_slice(&std::fs::read(&pair_path).unwrap()).unwrap();
            tampered["body"]["prior_progression_sha256"] = serde_json::json!("0".repeat(64));
            let changed = dir.join("changed-successor.json");
            std::fs::write(&changed, serde_json::to_vec(&tampered).unwrap()).unwrap();
            assert!(live::ProgressionBoundSuccessorReceipt::read(&changed, pair.sha256()).is_err());
        } else {
            assert!(matches!(
                pair,
                Err(live::SuccessorInspectionError::Link(
                    live::SuccessorContinuityError::RiskState
                ))
            ));
        }
        std::fs::remove_dir_all(dir).unwrap();
    }
    if mode != RiskPairMode::Absent {
        use apexes_risk::RegisteredRiskState;
        let closing = a
            .selection
            .inspect_closing_risk_receipt(
                &mut first_store,
                &first.url,
                &a.closing_risk_receipt,
                &a.closing_risk_digest,
            )
            .await
            .unwrap();
        let prior_opening = a
            .selection
            .inspect_opening_risk_receipt(
                &mut first_store,
                &first.url,
                &a.opening_risk_receipt,
                &a.opening_risk_digest,
            )
            .await
            .unwrap();
        let prior_opening = prior_opening.registered_risk.as_ref().unwrap();
        assert!(
            matches!(&prior_opening.pre_trade[2], RegisteredRiskState::MarketCondition(s)
            if s.symbols[0].last_price == dec!(95) && s.symbols[0].volatility.sample_count() == 2
                && s.equity_volatility.as_ref().is_some_and(|w| w.sample_count() == 2 && w.last() == Some(dec!(95000))))
        );
        let retained = closing.registered_risk.as_ref().unwrap();
        assert!(
            matches!(&retained.pre_trade[0], RegisteredRiskState::Limits(s) if s.trade_count == 1 && s.traded_volume == dec!(1))
        );
        assert!(
            matches!(&retained.pre_trade[1], RegisteredRiskState::Circuit(s) if s.account_tripped)
        );
        assert!(
            matches!(&retained.pre_trade[2], RegisteredRiskState::MarketCondition(s) if s.symbols.len() == 1 && s.symbols[0].volatility.sample_count() == 3)
        );
        assert_eq!(retained.in_trade[0], retained.pre_trade[1]);
        assert!(
            matches!(&retained.pre_trade[3], RegisteredRiskState::Margin(s) if s.tripped_symbols == vec!["BTCUSDT".to_string()])
        );
        assert_eq!(
            retained.position.as_ref().unwrap()[0],
            retained.pre_trade[3]
        );
        assert_eq!(
            retained.market_condition.as_ref().unwrap()[0],
            retained.pre_trade[2]
        );
        assert_ne!(prior_opening.pre_trade[2], retained.pre_trade[2]);
        assert!(
            matches!(&retained.pre_trade[2], RegisteredRiskState::MarketCondition(s)
            if s.symbols[0].last_price == dec!(100)
                && s.equity_volatility.as_ref().is_some_and(|w| w.sample_count() == 3 && w.last() == Some(dec!(100000)))
                && s.account_wide_reduce_fraction.is_some())
        );
        let next_closing = b
            .selection
            .inspect_closing_risk_receipt(
                &mut second_store,
                &second.url,
                &b.closing_risk_receipt,
                &b.closing_risk_digest,
            )
            .await
            .unwrap();
        assert_ne!(next_closing.registered_risk, independent.registered_risk);
        if mode == RiskPairMode::Reset {
            assert!(
                matches!(&next_closing.registered_risk.as_ref().unwrap().pre_trade[2],
                RegisteredRiskState::MarketCondition(s)
                if s.symbols.len() == 1 && s.symbols[0].volatility.sample_count() == 1
                    && s.equity_volatility.as_ref().is_some_and(|w| w.sample_count() == 1 && w.last() == Some(dec!(100000))))
            );
        }
        let opening = independent.registered_risk.as_ref().unwrap();
        if mode == RiskPairMode::Retained {
            assert_eq!(opening, retained);
        } else {
            assert_eq!(Some(opening), pristine.as_ref());
        }
        let qualified = live::inspect_dual_risk_handoff_successor_receipt(
            live::ReceiptBoundSuccessorRun {
                selection: &a.selection,
                store: &mut first_store,
                ems_postgres_url: &first.url,
                strategies: (Probe::new(0), Probe::new(0)),
                evidence: &ae,
                witness: &aw,
                witness_sha256: aw.sha256(),
            },
            live::ReceiptBoundSuccessorRun {
                selection: &b.selection,
                store: &mut second_store,
                ems_postgres_url: &second.url,
                strategies: (Probe::new(0), Probe::new(0)),
                evidence: &be,
                witness: &bw,
                witness_sha256: bw.sha256(),
            },
            live::DualRiskHandoffSelection {
                prior_closing: live::ClosingRiskReceiptSelection {
                    receipt: &a.closing_risk_receipt,
                    sha256: &a.closing_risk_digest,
                },
                next_opening: live::OpeningRiskReceiptSelection {
                    receipt: &b.opening_risk_receipt,
                    sha256: &b.opening_risk_digest,
                },
            },
        )
        .await;
        if mode == RiskPairMode::Retained {
            qualified.unwrap();
        } else {
            assert!(matches!(
                qualified,
                Err(live::SuccessorInspectionError::Link(
                    live::SuccessorContinuityError::RiskState
                ))
            ));
        }
        assert_eq!(first.claim_count().await, 1);
        assert_eq!(second.claim_count().await, 1);
        first_store
            .verify_coherent_boundary(a.selection.receipt())
            .await
            .unwrap();
        second_store
            .verify_coherent_boundary(b.selection.receipt())
            .await
            .unwrap();
        drop(first_store);
        drop(second_store);
        first.cleanup().await;
        second.cleanup().await;
        return;
    }
    assert!(independent.registered_risk.is_none());
    assert!(independent.market_monitor.is_none());
    macro_rules! check_risk_pair {
        ($function:ident, $opening:expr) => {
            live::$function(
                live::ReceiptBoundSuccessorRun {
                    selection: &a.selection,
                    store: &mut first_store,
                    ems_postgres_url: &first.url,
                    strategies: (Probe::new(0), Probe::new(0)),
                    evidence: &ae,
                    witness: &aw,
                    witness_sha256: aw.sha256(),
                },
                live::ReceiptBoundSuccessorRun {
                    selection: &b.selection,
                    store: &mut second_store,
                    ems_postgres_url: &second.url,
                    strategies: (Probe::new(0), Probe::new(0)),
                    evidence: &be,
                    witness: &bw,
                    witness_sha256: bw.sha256(),
                },
                $opening,
            )
            .await
        };
    }
    check_risk_pair!(inspect_receipt_bound_risk_successor, &independent).unwrap();
    let mut changed = independent.clone();
    changed.captured_at += chrono::TimeDelta::milliseconds(1);
    assert!(matches!(
        check_risk_pair!(inspect_receipt_bound_risk_successor, &changed),
        Err(live::SuccessorInspectionError::Link(
            live::SuccessorContinuityError::RiskState
        ))
    ));
    let receipt = check_risk_pair!(inspect_risk_bound_successor_receipt, &independent).unwrap();
    let dir = std::env::temp_dir().join(format!("apexes-risk-successor-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir(&dir).unwrap();
    let path = dir.join("successor.json");
    receipt.write_new(&path).unwrap();
    assert!(receipt.write_new(&path).is_err());
    assert!(live::RiskBoundSuccessorReceipt::read(&path, &"0".repeat(64)).is_err());
    let reopened = live::RiskBoundSuccessorReceipt::read(&path, receipt.sha256()).unwrap();
    let requalified = check_risk_pair!(inspect_risk_bound_successor_receipt, &independent).unwrap();
    reopened.compare(&requalified).unwrap();
    assert!(check_risk_pair!(inspect_risk_bound_successor_receipt, &changed).is_err());
    let bytes = std::fs::read(&path).unwrap();
    let mut altered: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    altered["body"]["next_witness_sha256"] = serde_json::json!("f".repeat(64));
    let altered_path = dir.join("altered.json");
    std::fs::write(&altered_path, serde_json::to_vec(&altered).unwrap()).unwrap();
    assert!(live::RiskBoundSuccessorReceipt::read(&altered_path, receipt.sha256()).is_err());
    let mut padded = bytes;
    padded.push(b' ');
    let noncanonical = dir.join("noncanonical.json");
    std::fs::write(&noncanonical, padded).unwrap();
    assert!(live::RiskBoundSuccessorReceipt::read(&noncanonical, receipt.sha256()).is_err());
    let handoff = check_risk_pair!(
        inspect_risk_handoff_successor_receipt,
        live::OpeningRiskReceiptSelection {
            receipt: &b.opening_risk_receipt,
            sha256: &b.opening_risk_digest,
        }
    )
    .unwrap();
    let handoff_path = dir.join("handoff.json");
    handoff.write_new(&handoff_path).unwrap();
    assert!(handoff.write_new(&handoff_path).is_err());
    assert!(live::RiskHandoffSuccessorReceipt::read(&handoff_path, &"0".repeat(64)).is_err());
    assert!(live::RiskBoundSuccessorReceipt::read(&handoff_path, handoff.sha256()).is_err());
    assert!(live::RiskHandoffSuccessorReceipt::read(&path, receipt.sha256()).is_err());
    let reopened_handoff =
        live::RiskHandoffSuccessorReceipt::read(&handoff_path, handoff.sha256()).unwrap();
    let qualified_handoff = check_risk_pair!(
        inspect_risk_handoff_successor_receipt,
        live::OpeningRiskReceiptSelection {
            receipt: &b.opening_risk_receipt,
            sha256: &b.opening_risk_digest,
        }
    )
    .unwrap();
    reopened_handoff.compare(&qualified_handoff).unwrap();
    assert!(
        check_risk_pair!(
            inspect_risk_handoff_successor_receipt,
            live::OpeningRiskReceiptSelection {
                receipt: &b.opening_risk_receipt,
                sha256: &a.opening_risk_digest,
            }
        )
        .is_err()
    );
    assert!(
        check_risk_pair!(
            inspect_risk_handoff_successor_receipt,
            live::OpeningRiskReceiptSelection {
                receipt: &a.opening_risk_receipt,
                sha256: &a.opening_risk_digest,
            }
        )
        .is_err()
    );
    let mut changed_handoff: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&handoff_path).unwrap()).unwrap();
    changed_handoff["body"]["opening_handoff_sha256"] = serde_json::json!(&a.opening_risk_digest);
    let changed_handoff_path = dir.join("changed-handoff.json");
    std::fs::write(
        &changed_handoff_path,
        serde_json::to_vec(&changed_handoff).unwrap(),
    )
    .unwrap();
    assert!(
        live::RiskHandoffSuccessorReceipt::read(&changed_handoff_path, handoff.sha256()).is_err()
    );
    macro_rules! check_dual {
        ($closing:expr, $closing_sha:expr, $opening:expr, $opening_sha:expr) => {
            check_risk_pair!(
                inspect_dual_risk_handoff_successor_receipt,
                live::DualRiskHandoffSelection {
                    prior_closing: live::ClosingRiskReceiptSelection {
                        receipt: $closing,
                        sha256: $closing_sha,
                    },
                    next_opening: live::OpeningRiskReceiptSelection {
                        receipt: $opening,
                        sha256: $opening_sha,
                    },
                }
            )
        };
    }
    let dual = check_dual!(
        &a.closing_risk_receipt,
        &a.closing_risk_digest,
        &b.opening_risk_receipt,
        &b.opening_risk_digest
    )
    .unwrap();
    let dual_path = dir.join("dual.json");
    dual.write_new(&dual_path).unwrap();
    assert!(dual.write_new(&dual_path).is_err());
    assert!(live::DualRiskHandoffSuccessorReceipt::read(&dual_path, &"0".repeat(64)).is_err());
    assert!(live::DualRiskHandoffSuccessorReceipt::read(&handoff_path, handoff.sha256()).is_err());
    assert!(live::RiskHandoffSuccessorReceipt::read(&dual_path, dual.sha256()).is_err());
    let reopened_dual =
        live::DualRiskHandoffSuccessorReceipt::read(&dual_path, dual.sha256()).unwrap();
    let requalified_dual = check_dual!(
        &a.closing_risk_receipt,
        &a.closing_risk_digest,
        &b.opening_risk_receipt,
        &b.opening_risk_digest
    )
    .unwrap();
    reopened_dual.compare(&requalified_dual).unwrap();
    assert!(
        check_dual!(
            &a.closing_risk_receipt,
            &b.closing_risk_digest,
            &b.opening_risk_receipt,
            &b.opening_risk_digest
        )
        .is_err()
    );
    assert!(
        check_dual!(
            &b.closing_risk_receipt,
            &b.closing_risk_digest,
            &b.opening_risk_receipt,
            &b.opening_risk_digest
        )
        .is_err()
    );
    assert!(
        check_dual!(
            &a.closing_risk_receipt,
            &a.closing_risk_digest,
            &a.opening_risk_receipt,
            &a.opening_risk_digest
        )
        .is_err()
    );
    let mut changed_dual: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&dual_path).unwrap()).unwrap();
    changed_dual["body"]["closing_handoff_sha256"] = serde_json::json!(&b.closing_risk_digest);
    let changed_dual_path = dir.join("changed-dual.json");
    std::fs::write(
        &changed_dual_path,
        serde_json::to_vec(&changed_dual).unwrap(),
    )
    .unwrap();
    assert!(
        live::DualRiskHandoffSuccessorReceipt::read(&changed_dual_path, dual.sha256()).is_err()
    );
    std::fs::remove_dir_all(dir).unwrap();
    // A later valid collection of the prior boundary cannot prove
    // continuity into the already completed successor opening interval.
    let late = a
        .selection
        .collect_spot_evidence_receipt(
            &mut first_store,
            &first.url,
            &source,
            &strategy,
            &instruments,
        )
        .await
        .unwrap();
    let retained = a
        .selection
        .inspect_spot_collection_receipt(
            &mut first_store,
            &first.url,
            &instruments,
            &late,
            late.sha256(),
        )
        .await
        .unwrap();
    a.positions.captured_at = retained.wallet.window.finished_at;
    let late_inputs = inputs(&a, &ao, &late, &tracked, pristine.as_ref());
    let late_witness = a
        .selection
        .inspect_receipt_bound_transition(
            &mut first_store,
            &first.url,
            (Probe::new(0), Probe::new(0)),
            &late_inputs,
        )
        .await
        .unwrap();
    assert!(matches!(
        check_pair!(
            &late_inputs,
            &late_witness,
            late_witness.sha256(),
            &bw,
            bw.sha256()
        ),
        Err(live::SuccessorInspectionError::Link(
            live::SuccessorContinuityError::Interval
        ))
    ));
    assert_eq!(first.claim_count().await, 1);
    assert_eq!(second.claim_count().await, 1);
    first_store
        .verify_coherent_boundary(a.selection.receipt())
        .await
        .unwrap();
    second_store
        .verify_coherent_boundary(b.selection.receipt())
        .await
        .unwrap();
    drop(first_store);
    drop(second_store);
    first.cleanup().await;
    second.cleanup().await;
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL"]
async fn opening_risk_handoff_refuses_existing_file_before_callbacks() {
    use apexes_live_trading as live;
    let fixture = Fixture::new().await;
    let selection = fixture.seed().await;
    let registry = registry();
    let (manager, config, health) = fixture.manager(&registry).await;
    let candidate = Probe::new(0);
    let observed = candidate.observed.clone();
    let (_stop, receiver) = oneshot::channel();
    let (digest, selected) = oneshot::channel();
    let dir = std::env::temp_dir().join(format!(
        "apexes-opening-risk-collision-{}",
        uuid::Uuid::new_v4()
    ));
    std::fs::create_dir(&dir).unwrap();
    let path = dir.join("opening.json");
    std::fs::write(&path, b"independently retained").unwrap();
    let result = tokio::time::timeout(
        Duration::from_secs(20),
        live::run_live_trading_with_opening_risk_handoff_on_stop(
            config,
            &registry,
            restore_startup(selection.clone(), candidate),
            manager,
            futures::stream::empty(),
            receiver,
            live::OpeningRiskHandoff {
                path: path.clone(),
                digest,
            },
        ),
    )
    .await
    .unwrap();
    assert!(
        matches!(result, Err(ApexesError::InvalidBacktestConfig { ref reason })
        if reason.contains("opening risk handoff refused"))
    );
    assert!(selected.await.is_err());
    assert!(observed.lock().unwrap().is_empty());
    assert!(health.is_engaged());
    assert_eq!(std::fs::read(&path).unwrap(), b"independently retained");
    assert_old_head(&fixture, &selection).await;
    assert_eq!(fixture.claim_count().await, 1);
    std::fs::remove_dir_all(dir).unwrap();
    fixture.cleanup().await;
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL"]
async fn closing_risk_handoff_collision_preserves_acknowledged_boundary() {
    use apexes_live_trading as live;
    let fixture = Fixture::new().await;
    let selection = fixture.seed().await;
    let registry = registry();
    let (manager, config, health) = fixture.manager(&registry).await;
    let candidate = Probe::new(0);
    let observed = candidate.observed.clone();
    let observed_driver = observed.clone();
    let (stop, receiver) = oneshot::channel();
    let driver = tokio::spawn(async move {
        loop {
            if !observed_driver.lock().unwrap().is_empty() {
                let _ = stop.send(());
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    });
    let (opening_sender, opening_selected) = oneshot::channel();
    let (closing_sender, closing_selected) = oneshot::channel();
    let dir = std::env::temp_dir().join(format!(
        "apexes-closing-risk-collision-{}",
        uuid::Uuid::new_v4()
    ));
    std::fs::create_dir(&dir).unwrap();
    let path = dir.join("closing.json");
    std::fs::write(&path, b"independently retained").unwrap();
    let result = tokio::time::timeout(
        Duration::from_secs(20),
        live::run_live_trading_with_risk_boundary_handoffs_on_stop(
            config,
            &registry,
            restore_startup(selection.clone(), candidate),
            manager,
            futures::stream::empty(),
            receiver,
            live::RiskBoundaryHandoffs {
                opening: live::OpeningRiskHandoff {
                    path: dir.join("opening.json"),
                    digest: opening_sender,
                },
                closing: live::ClosingRiskHandoff {
                    path: path.clone(),
                    digest: closing_sender,
                },
            },
        ),
    )
    .await;
    driver.abort();
    assert!(
        matches!(result.unwrap(), Err(ApexesError::InvalidBacktestConfig { ref reason })
        if reason.contains("closing risk handoff refused after acknowledged checkpoint commit"))
    );
    assert!(opening_selected.await.is_ok());
    assert!(closing_selected.await.is_err());
    assert!(!observed.lock().unwrap().is_empty());
    assert!(health.is_engaged());
    assert_eq!(std::fs::read(&path).unwrap(), b"independently retained");
    let mut store = fixture.store().await;
    assert!(
        store
            .load_strategy_checkpoint(Some(selection.receipt()))
            .await
            .is_err()
    );
    drop(store);
    let pool = sqlx::PgPool::connect(&fixture.url).await.unwrap();
    let count: i64 = sqlx::query_scalar("SELECT count(*) FROM strategy_checkpoint_boundary")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(count, 1);
    pool.close().await;
    assert_eq!(fixture.claim_count().await, 1);
    std::fs::remove_dir_all(dir).unwrap();
    fixture.cleanup().await;
}

mod ems_checkpoint;

#[tokio::test]
#[ignore = "requires isolated PostgreSQL"]
async fn periodic_candidate_binds_exact_ems_parent_callback_prefix() {
    let fixture = Fixture::new().await;
    let selection = fixture.seed().await;
    let reg = registry();
    let (mut manager, config, health) = fixture.manager(&reg).await;
    manager
        .claim_strategy_startup(selection.receipt(), OWNER_SHA256, &config.ems_postgres_url)
        .await
        .unwrap();
    health.startup_ready();

    let scope = uuid::Uuid::new_v4();
    let next = StateCursor {
        ordinal: cursor().ordinal + 1,
        observed_at: cursor().observed_at + chrono::TimeDelta::seconds(1),
    };
    let envelope = capture(&Probe::new(43), identity(), next).unwrap();
    let pool = sqlx::PgPool::connect(&fixture.url).await.unwrap();
    create_empty_ems_tables(&pool).await;
    sqlx::query("ALTER TABLE parent_orders ADD COLUMN IF NOT EXISTS intent_scope UUID, ADD COLUMN IF NOT EXISTS intent_ordinal NUMERIC(20,0), ADD COLUMN IF NOT EXISTS pending_dispatch_id UUID, ADD COLUMN IF NOT EXISTS pending_dispatch_quantity NUMERIC")
        .execute(&pool).await.unwrap();
    sqlx::query("ALTER TABLE parent_order_children ADD COLUMN IF NOT EXISTS dispatch_id UUID")
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("ALTER TABLE orders ADD COLUMN IF NOT EXISTS ems_parent_id UUID, ADD COLUMN IF NOT EXISTS ems_dispatch_id UUID")
        .execute(&pool).await.unwrap();

    let parent_id = uuid::Uuid::new_v4();
    sqlx::query("INSERT INTO parent_orders (id,symbol,venue,side,total_quantity,filled_quantity,algo_spec,routing,status,dispatch_pending,created_at,updated_at,intent_scope,intent_ordinal,pending_dispatch_id,pending_dispatch_quantity) VALUES ($1,'BTCUSDT','Binance','Buy',1,0,'{}','{}','Failed',FALSE,now(),now(),$2,1,NULL,NULL)")
        .bind(parent_id).bind(scope).execute(&pool).await.unwrap();
    sqlx::query("INSERT INTO spot_parent_allocations (id,symbol,side,total_quantity,allocated_quantity,budget,allocated_amount,spend_asset,receipt_asset,discount_asset,commission_rate,commission_at,reference_price,discount_budget,allocated_discount_amount,release_requested) VALUES ($1,'BTCUSDT','Buy',1,0,100,0,'USDT','BTC',NULL,0,now(),100,0,0,TRUE)")
        .bind(parent_id).execute(&pool).await.unwrap();

    let callbacks = [apexes_strategy::ParentCallbackCheckpoint {
        parent_id: apexes_strategy::ParentOrderId(parent_id),
        intent_id: apexes_strategy::IntentId(1),
        phase: apexes_strategy::ParentPhase::Failed,
    }];
    let prefix = manager
        .inspect_periodic_candidate_prefix_with_parent_callbacks(
            selection.receipt(),
            next,
            scope,
            1,
            &envelope,
            &callbacks,
        )
        .await
        .unwrap();
    assert!(prefix.valid_rows());
    let ems = prefix.ems.as_ref().unwrap();
    assert_eq!(
        (ems.parent_count, ems.child_count, ems.allocation_count),
        (1, 0, 1)
    );
    assert_eq!(ems.parent_callbacks.len(), 1);
    assert_eq!(ems.parent_callbacks[0].parent_id, parent_id);
    assert_eq!(ems.parent_callbacks[0].intent_ordinal, 1);
    assert_eq!(ems.parent_callbacks[0].phase, "failed");

    let mut wrong_phase = callbacks;
    wrong_phase[0].phase = apexes_strategy::ParentPhase::Completed;
    assert!(
        manager
            .inspect_periodic_candidate_prefix_with_parent_callbacks(
                selection.receipt(),
                next,
                scope,
                1,
                &envelope,
                &wrong_phase,
            )
            .await
            .is_err()
    );
    assert!(
        manager
            .inspect_periodic_candidate_prefix(selection.receipt(), next, scope, 1, &envelope)
            .await
            .is_err(),
        "direct-only inspection must not erase an existing EMS parent"
    );
    assert!(!health.is_engaged());
    drop(manager);
    pool.close().await;
    fixture.cleanup().await;
}
