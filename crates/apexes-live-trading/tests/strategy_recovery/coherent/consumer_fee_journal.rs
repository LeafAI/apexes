//! Consumer-clock fee-bearing journal qualification with independently
//! recorded callback times and exchange execution evidence.
use super::*;
use apexes_live_trading as live;
use std::sync::atomic::{AtomicBool, Ordering};

struct FeeProbe {
    inner: ExecutionProbe,
    terminal: Arc<AtomicBool>,
}

impl FeeProbe {
    fn new() -> Self {
        Self {
            inner: ExecutionProbe {
                state: Probe::new(0),
                submitted: false,
                stop_on_attempt: false,
                stop: None,
            },
            terminal: Default::default(),
        }
    }
}

impl Strategy for FeeProbe {
    fn on_market_event(&mut self, event: &MarketEvent, ctx: &StrategyContext) -> Vec<OrderIntent> {
        self.inner.on_market_event(event, ctx)
    }
    fn on_order_outcome(&mut self, outcome: &OrderOutcome<'_>) {
        self.inner.on_order_outcome(outcome);
    }
    fn on_fill(&mut self, outcome: &FillOutcome<'_>) {
        self.inner.on_fill(outcome);
    }
    fn on_order_terminal(&mut self, outcome: &TerminalOutcome<'_>) {
        self.inner.on_order_terminal(outcome);
        self.terminal.store(true, Ordering::Release);
    }
    fn checkpoint_schema_version(&self) -> Option<u32> {
        self.inner.checkpoint_schema_version()
    }
    fn checkpoint_payload(&self) -> Result<String, CheckpointError> {
        self.inner.checkpoint_payload()
    }
    fn restore_checkpoint(&mut self, state: &ValidatedState<'_>) -> Result<(), CheckpointError> {
        self.inner.restore_checkpoint(state)
    }
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL"]
async fn consumer_clock_quote_fee_qualifies_selected_durable_journal() {
    let fixture = Fixture::new().await;
    let predecessor = fixture.seed().await;
    let gateway = Arc::new(MockExecutionGateway::new());
    let (market_tx, market_rx) = futures::channel::mpsc::unbounded();
    let registry = registry_with(
        gateway.clone(),
        Arc::new(ProgressionFeed(std::sync::Mutex::new(Some(market_rx)))),
    );
    registry
        .register::<apexes_backtest::clock::LiveObservationPolicy, ()>(
            (),
            apexes_backtest::clock::LiveObservationPolicy::ConsumerUtc,
        )
        .unwrap();
    let (manager, mut config, health) = fixture.manager(&registry).await;
    config.initial_balances.insert("BTC".into(), dec!(0));
    let instruments = config.instruments.clone();
    let scope = vec![(Venue::Binance, "BTCUSDT".into())];
    let candidate = FeeProbe::new();
    let times = candidate.inner.state.observed_at.clone();
    let callback_times = times.clone();
    let terminal = candidate.terminal.clone();
    let (stop, receiver) = oneshot::channel();
    let (updates, stream) = futures::channel::mpsc::unbounded();
    let pool = sqlx::PgPool::connect(&fixture.url).await.unwrap();
    let driver_pool = pool.clone();
    let mut events = sample_events();
    let at = Utc::now() - chrono::TimeDelta::seconds(1);
    let MarketEvent::Trade(trade) = &mut events[1] else {
        unreachable!()
    };
    trade.timestamp = at;
    let first = events[1].clone();
    for event in events {
        market_tx.unbounded_send(event).unwrap();
    }
    let driver = tokio::spawn(async move {
        let (id, exchange_id, _) =
            wait_for_callback_order(&driver_pool, uuid::Uuid::nil(), false).await;
        let trade = ExchangeFill {
            exchange_trade_id: "consumer-quote-fee".into(),
            price: dec!(100),
            quantity: dec!(1),
            fee: dec!(0.1),
            fee_currency: Some("USDT".into()),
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
        while !terminal.load(Ordering::Acquire) {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        let mut last = first.clone();
        let MarketEvent::Trade(t) = &mut last else {
            unreachable!()
        };
        t.timestamp = Utc::now();
        t.price = dec!(110);
        market_tx.unbounded_send(last.clone()).unwrap();
        while callback_times.lock().unwrap().len() < 2 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        stop.send(()).unwrap();
        let evidence = apexes_oms::TerminalOrderEvidence {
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
                trades: vec![trade.clone()],
            },
        };
        (vec![first, last], trade, evidence, market_tx, updates)
    });
    let run = tokio::time::timeout(
        Duration::from_secs(30),
        live::run_live_trading_with_observation_capture_on_stop(
            config,
            &registry,
            StrategyStartup::Restore {
                active: FeeProbe::new(),
                candidate,
                selection: Box::new(predecessor.clone()),
            },
            manager,
            stream,
            receiver,
        ),
    )
    .await;
    if run.is_err() {
        driver.abort();
    }
    let (report, boundary, captured) = run.unwrap().unwrap();
    let (events, trade, terminal, _market_tx, _updates) = driver.await.unwrap();
    assert_eq!((boundary.order_count, boundary.fill_count), (1, 1));
    assert_eq!(report.trades.len(), 1);
    let times = times.lock().unwrap().clone();
    assert_eq!(times.len(), 2);
    assert!(
        times[0] < trade.filled_at && trade.filled_at < times[1],
        "callbacks={times:?}, fill={:?}, receipt={:?}",
        trade.filled_at,
        captured.receipt
    );
    let records = events
        .into_iter()
        .zip(times)
        .enumerate()
        .map(|(i, (event, observed_at))| CompletedObservation {
            cursor: StateCursor {
                ordinal: predecessor.receipt().cursor.ordinal + i as u64 + 1,
                observed_at,
            },
            event,
        })
        .collect::<Vec<_>>();
    let through = records.last().unwrap().cursor;
    let expected = ObservationReceipt::build(
        predecessor.receipt().cursor,
        through,
        ObservationClock::ConsumerUtc,
        &scope,
        &records,
    )
    .unwrap();
    assert_eq!(captured.receipt, expected);
    assert_eq!(
        captured.fill_observation_prefixes.as_ref().unwrap()[0].observations,
        1
    );
    let independent = live::ObservationBoundaryEvidence::new(
        OWNER_SHA256.into(),
        predecessor.receipt().clone(),
        boundary.clone(),
        expected,
    )
    .unwrap();
    let coherent =
        live::CoherentRecoverySelection::new(predecessor.clone(), boundary.clone()).unwrap();
    let inspected = Utc::now();
    let wallet = |at, btc, usdt| live::WalletEvidence {
        window: live::EvidenceWindow {
            started_at: at,
            finished_at: at,
        },
        owner_fingerprint: OWNER_SHA256.into(),
        venue: Venue::Binance,
        asset_class: AssetClass::Spot,
        account_wide_complete: true,
        balances: [("BTC", btc), ("USDT", usdt)]
            .into_iter()
            .map(|(asset, free)| {
                (
                    asset.into(),
                    live::spot_recovery::SpotWalletBalance {
                        free,
                        locked: dec!(0),
                    },
                )
            })
            .collect(),
    };
    let opening = live::OpeningWalletEvidence {
        predecessor: predecessor.receipt().clone(),
        wallet: wallet(
            predecessor.receipt().cursor.observed_at,
            dec!(0),
            dec!(100000),
        ),
    };
    let closing = wallet(inspected, dec!(1), dec!(99899.9));
    let allocation = live::OpeningTrackedAssetEvidence {
        version: 1,
        predecessor: predecessor.receipt().clone(),
        owner_fingerprint: OWNER_SHA256.into(),
        captured_at: opening.wallet.window.finished_at,
        balances: vec![("BTC".into(), dec!(0)), ("USDT".into(), dec!(100000))],
    };
    let window = live::RecoveryEvidenceWindow {
        terminal_window: closing.window,
        terminal_owner_fingerprint: OWNER_SHA256.into(),
        terminal_evidence_complete: true,
        terminal_orders: vec![terminal],
        open_orders: live::OpenOrderCoverage {
            window: closing.window,
            owner_fingerprint: OWNER_SHA256.into(),
            venue: Venue::Binance,
            asset_class: AssetClass::Spot,
            account_wide_complete: true,
            open_order_count: 0,
            foreign_order_count: 0,
        },
    };
    let conversion = live::ConversionScopeEvidence {
        version: 1,
        boundary: boundary.clone(),
        owner_fingerprint: OWNER_SHA256.into(),
        instruments: vec![live::EvidenceInstrumentScope {
            venue: Venue::Binance,
            symbol: "BTCUSDT".into(),
            base: "BTC".into(),
            quote: "USDT".into(),
            role: live::EvidenceInstrumentRole::StrategyInventory,
        }],
    };
    let marks = live::ClosingFeeMarkEvidence {
        version: 1,
        boundary: boundary.clone(),
        owner_fingerprint: OWNER_SHA256.into(),
        rates: vec![],
        symbols: vec![live::ClosingFeeRevaluation {
            symbol: "BTCUSDT".into(),
            fee_at_execution: dec!(0.1),
            fee_at_mark: dec!(0.1),
            fee_revaluation: dec!(0),
        }],
    };
    let mut store = fixture.store().await;
    Box::pin(qualify_selected_fee_journal_fixture(
        &coherent,
        &mut store,
        &fixture.url,
        &instruments,
        (&opening, &closing, &allocation),
        (&conversion, &independent, &window, inspected),
        &marks,
        true,
    ))
    .await;
    store.verify_coherent_boundary(&boundary).await.unwrap();
    assert_eq!(fixture.claim_count().await, 1);
    assert!(!health.is_engaged());
    drop(store);
    pool.close().await;
    fixture.cleanup().await;
}
