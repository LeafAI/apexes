//! Consumer-clock fee-bearing journal qualification with independently
//! recorded callback times and exchange execution evidence.
use super::*;
use apexes_live_trading as live;
use live::recovery_fee_reference::FeeReferenceObservation;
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
        if matches!(event, MarketEvent::Trade(t) if t.symbol != "BTCUSDT") {
            self.inner.state.on_market_event(event, ctx)
        } else {
            self.inner.on_market_event(event, ctx)
        }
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
    exercise_consumer_fee_journal(FeeCase::Quote).await;
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL"]
async fn consumer_clock_base_fee_qualifies_selected_durable_journal() {
    exercise_consumer_fee_journal(FeeCase::Base).await;
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL"]
async fn consumer_clock_third_asset_fee_qualifies_selected_durable_journal() {
    exercise_consumer_fee_journal(FeeCase::Third).await;
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum FeeCase {
    Quote,
    Base,
    Third,
}

async fn exercise_consumer_fee_journal(case: FeeCase) {
    let base_fee = case == FeeCase::Base;
    let third_fee = case == FeeCase::Third;
    let fixture = Fixture::new().await;
    let predecessor = {
        let mut store = fixture.store().await;
        let cursor = StateCursor {
            observed_at: Utc::now() - chrono::TimeDelta::seconds(5),
            ..cursor()
        };
        let envelope = capture(&Probe::new(42), identity(), cursor).unwrap();
        let receipt = store
            .publish_strategy_checkpoint(None, &identity(), cursor, &envelope)
            .await
            .unwrap();
        RecoverySelection::new(OWNER_SHA256.into(), receipt, HashMap::new()).unwrap()
    };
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
    let (manager, mut config, health) = if third_fee {
        fixture
            .manager_with_instruments(&registry, multi_asset_instruments())
            .await
    } else {
        fixture.manager(&registry).await
    };
    config.initial_balances.insert("BTC".into(), dec!(0));
    let instruments = config.instruments.clone();
    let scope = instruments
        .iter()
        .map(|i| (i.venue, i.symbol.clone()))
        .collect::<Vec<_>>();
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
    trade.timestamp =
        chrono::DateTime::<Utc>::from_timestamp_millis(at.timestamp_millis()).unwrap();
    trade.trade_id = Some("100".into());
    trade.side = Some(Side::Buy);
    let first = events[1].clone();
    let mut initial_records = vec![first.clone()];
    if third_fee {
        let mut bnb = first.clone();
        let MarketEvent::Trade(t) = &mut bnb else {
            unreachable!()
        };
        t.symbol = "BNBUSDT".into();
        t.price = dec!(300);
        t.timestamp -= chrono::TimeDelta::milliseconds(100);
        events.insert(1, bnb.clone());
        initial_records.insert(0, bnb);
    }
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
            fee: if base_fee || third_fee {
                dec!(0.001)
            } else {
                dec!(0.1)
            },
            fee_currency: Some(
                match case {
                    FeeCase::Base => "BTC",
                    FeeCase::Quote => "USDT",
                    FeeCase::Third => "BNB",
                }
                .into(),
            ),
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
        t.timestamp =
            chrono::DateTime::<Utc>::from_timestamp_millis(Utc::now().timestamp_millis()).unwrap();
        t.price = dec!(110);
        t.trade_id = Some("101".into());
        if third_fee {
            let mut bnb = last.clone();
            let MarketEvent::Trade(t) = &mut bnb else {
                unreachable!()
            };
            t.symbol = "BNBUSDT".into();
            t.price = dec!(400);
            market_tx.unbounded_send(bnb.clone()).unwrap();
            initial_records.push(bnb);
        }
        market_tx.unbounded_send(last.clone()).unwrap();
        initial_records.push(last);
        while callback_times.lock().unwrap().len() < initial_records.len() {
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
        (initial_records, trade, evidence, market_tx, updates)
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
    let expected_prefix = if third_fee { 2 } else { 1 };
    assert_eq!(times.len(), expected_prefix * 2);
    assert!(
        times[expected_prefix - 1] < trade.filled_at && trade.filled_at < times[expected_prefix],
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
        expected_prefix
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
    tokio::time::sleep(Duration::from_millis(5)).await;
    let inspected = Utc::now();
    let wallet = |at, btc, usdt, bnb| live::WalletEvidence {
        window: live::EvidenceWindow {
            started_at: at,
            finished_at: at,
        },
        owner_fingerprint: OWNER_SHA256.into(),
        venue: Venue::Binance,
        asset_class: AssetClass::Spot,
        account_wide_complete: true,
        balances: [("BTC", btc), ("USDT", usdt), ("BNB", bnb)]
            .into_iter()
            .filter(|(asset, _)| *asset != "BNB" || third_fee)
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
            dec!(1),
        ),
    };
    let closing = if base_fee {
        wallet(inspected, dec!(0.999), dec!(99900), dec!(0))
    } else if third_fee {
        wallet(inspected, dec!(1), dec!(99900), dec!(0.999))
    } else {
        wallet(inspected, dec!(1), dec!(99899.9), dec!(0))
    };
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
    let mut conversion = live::ConversionScopeEvidence {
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
    if third_fee {
        conversion.instruments.insert(
            0,
            live::EvidenceInstrumentScope {
                venue: Venue::Binance,
                symbol: "BNBUSDT".into(),
                base: "BNB".into(),
                quote: "USDT".into(),
                role: live::EvidenceInstrumentRole::ConversionOnly,
            },
        );
    }
    let MarketEvent::Trade(last) = &records.last().unwrap().event else {
        unreachable!()
    };
    let rows = if base_fee {
        assert!(last.timestamp < through.observed_at);
        records
            .iter()
            .map(|r| {
                let MarketEvent::Trade(t) = &r.event else {
                    unreachable!()
                };
                FeeReferenceObservation {
                    venue: Venue::Binance,
                    asset: "BTC".into(),
                    quote: "USDT".into(),
                    available_at: r.cursor.observed_at,
                    rate: t.price,
                }
            })
            .collect()
    } else if third_fee {
        [0, 2]
            .into_iter()
            .map(|i| {
                let r = &records[i];
                let MarketEvent::Trade(t) = &r.event else {
                    unreachable!()
                };
                assert!(t.timestamp < r.cursor.observed_at);
                FeeReferenceObservation {
                    venue: Venue::Binance,
                    asset: "BNB".into(),
                    quote: "USDT".into(),
                    available_at: r.cursor.observed_at,
                    rate: t.price,
                }
            })
            .collect()
    } else {
        vec![]
    };
    let marks = live::ClosingFeeMarkEvidence {
        version: 1,
        boundary: boundary.clone(),
        owner_fingerprint: OWNER_SHA256.into(),
        rates: if base_fee {
            vec![live::ClosingFeeMarkRate {
                venue: Venue::Binance,
                asset: "BTC".into(),
                quote: "USDT".into(),
                observed_at: last.timestamp,
                rate: dec!(110),
            }]
        } else if third_fee {
            let MarketEvent::Trade(t) = &records[2].event else {
                unreachable!()
            };
            vec![live::ClosingFeeMarkRate {
                venue: Venue::Binance,
                asset: "BNB".into(),
                quote: "USDT".into(),
                observed_at: t.timestamp,
                rate: dec!(400),
            }]
        } else {
            vec![]
        },
        symbols: vec![live::ClosingFeeRevaluation {
            symbol: "BTCUSDT".into(),
            fee_at_execution: if third_fee { dec!(0.3) } else { dec!(0.1) },
            fee_at_mark: if base_fee {
                dec!(0.11)
            } else if third_fee {
                dec!(0.4)
            } else {
                dec!(0.1)
            },
            fee_revaluation: if base_fee {
                dec!(0.01)
            } else if third_fee {
                dec!(0.1)
            } else {
                dec!(0)
            },
        }],
    };
    let mut source_trades = records
        .iter()
        .filter_map(|r| match &r.event {
            MarketEvent::Trade(t) => Some(t.clone()),
            _ => None,
        })
        .collect::<Vec<_>>();
    source_trades.sort_by(|a, b| (&a.symbol, &a.trade_id).cmp(&(&b.symbol, &b.trade_id)));
    let full_source = live::recovery_fee_reference::trade_source::FeeTradeSource {
        version: 1,
        source_id: "independent-fixture".into(),
        owner_sha256: OWNER_SHA256.into(),
        predecessor: predecessor.receipt().clone(),
        boundary: boundary.clone(),
        trades: source_trades,
    };
    qualify_raw_trade_sequence(&full_source, &instruments, inspected);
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
        rows,
        Some(full_source),
    ))
    .await;
    store.verify_coherent_boundary(&boundary).await.unwrap();
    assert_eq!(fixture.claim_count().await, 1);
    assert!(!health.is_engaged());
    drop(store);
    pool.close().await;
    fixture.cleanup().await;
}

pub(super) async fn qualify_full_trade_source(
    coherent: &live::CoherentRecoverySelection,
    store: &mut OrderStore,
    url: &str,
    instruments: &[Instrument],
    selected: &live::recovery_fee_journal::SelectedFeeJournalEvidence<'_>,
    marks: &live::ClosingFeeMarkEvidence,
    source: live::recovery_fee_reference::trade_source::FeeTradeSource,
) {
    use live::recovery_fee_reference::trade_source::FeeTradeSourceSelection;
    use sha2::{Digest, Sha256};
    let bytes = source.encode().unwrap();
    let digest = format!("{:x}", Sha256::digest(&bytes));
    let selection = FeeTradeSourceSelection {
        bytes: &bytes,
        sha256: &digest,
        source_id: &source.source_id,
    };
    let dir = std::env::temp_dir().join(format!("apexes-trade-source-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir(&dir).unwrap();
    let path = dir.join("source.json");
    source.write_new(&path).unwrap();
    assert!(source.write_new(&path).is_err());
    assert_eq!(
        live::recovery_fee_reference::trade_source::FeeTradeSource::read_verified(
            &path,
            &digest,
            &source.source_id
        )
        .unwrap()
        .encode()
        .unwrap(),
        bytes
    );
    let mut noncanonical = bytes.clone();
    noncanonical.push(b' ');
    let noncanonical_digest = format!("{:x}", Sha256::digest(&noncanonical));
    assert!(
        FeeTradeSourceSelection {
            bytes: &noncanonical,
            sha256: &noncanonical_digest,
            source_id: &source.source_id
        }
        .decode()
        .is_err()
    );
    assert!(
        FeeTradeSourceSelection {
            source_id: "different-source",
            ..selection
        }
        .decode()
        .is_err()
    );
    let mut duplicate = source.clone();
    duplicate.trades.insert(0, duplicate.trades[0].clone());
    assert!(duplicate.encode().is_err());
    let mut missing_id = source.clone();
    missing_id.trades[0].trade_id = None;
    assert!(missing_id.encode().is_err());
    std::fs::remove_dir_all(dir).unwrap();
    let result = Box::pin(coherent.inspect_full_trade_source_fee_journal(
        store,
        url,
        instruments,
        selected,
        selection,
    ))
    .await
    .unwrap();
    assert_eq!(result.rates, marks.rates);
    assert_eq!(result.symbols, marks.symbols);
    Box::pin(qualify_composed_sequence(
        coherent,
        store,
        url,
        instruments,
        selected,
        marks,
        &source,
    ))
    .await;
    let mut changed = source.clone();
    changed.trades[0].quantity += dec!(1);
    let mut missing = source.clone();
    missing.trades.remove(0);
    let mut side = source.clone();
    side.trades[0].side = Some(Side::Sell);
    let mut source_time = source.clone();
    source_time.trades[0].timestamp += chrono::TimeDelta::microseconds(1);
    let mut extra = source.clone();
    let mut trade = extra.trades.last().unwrap().clone();
    trade.trade_id = Some("999".into());
    extra.trades.push(trade);
    for bad in [changed, missing, side, source_time, extra] {
        let bytes = bad.encode().unwrap();
        let digest = format!("{:x}", Sha256::digest(&bytes));
        let selection = FeeTradeSourceSelection {
            bytes: &bytes,
            sha256: &digest,
            source_id: &source.source_id,
        };
        assert!(
            Box::pin(coherent.inspect_full_trade_source_fee_journal(
                store,
                url,
                instruments,
                selected,
                selection
            ))
            .await
            .is_err()
        );
    }
}

fn qualify_raw_trade_sequence(
    source: &live::recovery_fee_reference::trade_source::FeeTradeSource,
    instruments: &[Instrument],
    inspected_at: chrono::DateTime<Utc>,
) {
    use live::recovery_fee_reference::trade_source::{
        FeeTradeSourceSelection,
        sequence::{RawTradeSequenceCoverage, RawTradeSequenceSelection},
    };
    use sha2::{Digest, Sha256};
    let bytes = source.encode().unwrap();
    let digest = format!("{:x}", Sha256::digest(&bytes));
    let selection = FeeTradeSourceSelection {
        bytes: &bytes,
        sha256: &digest,
        source_id: &source.source_id,
    };
    let coverage = raw_trade_coverage(source, instruments, digest.clone());
    let verify = |c: &RawTradeSequenceCoverage| {
        let bytes = c.encode().unwrap();
        let digest = format!("{:x}", Sha256::digest(&bytes));
        RawTradeSequenceSelection {
            bytes: &bytes,
            sha256: &digest,
        }
        .verify_source(selection, instruments, inspected_at)
    };
    verify(&coverage).unwrap();
    let coverage_bytes = coverage.encode().unwrap();
    let coverage_digest = format!("{:x}", Sha256::digest(&coverage_bytes));
    let dir = std::env::temp_dir().join(format!("apexes-sequence-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir(&dir).unwrap();
    let path = dir.join("sequence.json");
    coverage.write_new(&path).unwrap();
    assert!(coverage.write_new(&path).is_err());
    assert_eq!(
        RawTradeSequenceCoverage::read_verified(&path, &coverage_digest)
            .unwrap()
            .encode()
            .unwrap(),
        coverage_bytes
    );
    assert!(RawTradeSequenceCoverage::read_verified(&path, &"f".repeat(64)).is_err());
    let mut noncanonical = coverage_bytes.clone();
    noncanonical.push(b' ');
    let digest = format!("{:x}", Sha256::digest(&noncanonical));
    assert!(
        RawTradeSequenceSelection {
            bytes: &noncanonical,
            sha256: &digest
        }
        .decode()
        .is_err()
    );
    std::fs::remove_file(path).unwrap();
    std::fs::remove_dir(dir).unwrap();
    let mut gap = coverage.clone();
    gap.brackets[0].after.trade_id = Some("103".into());
    assert!(verify(&gap).is_err());
    let mut early = coverage.clone();
    early.brackets[0].after.timestamp = source.boundary.checkpoint.cursor.observed_at;
    assert!(verify(&early).is_err());
    let mut future = coverage.clone();
    future.brackets[0].after.timestamp = inspected_at + chrono::TimeDelta::seconds(1);
    assert!(verify(&future).is_err());
    let mut wrong = coverage.clone();
    wrong.source_sha256 = "a".repeat(64);
    assert!(verify(&wrong).is_err());
    let mut invalid = coverage.clone();
    invalid.brackets[0].before.trade_id = Some("099".into());
    assert!(invalid.encode().is_err());
    let mut omitted = source.clone();
    omitted.trades.remove(0);
    let omitted_bytes = omitted.encode().unwrap();
    let omitted_digest = format!("{:x}", Sha256::digest(&omitted_bytes));
    let mut rebuilt = coverage.clone();
    rebuilt.source_sha256 = omitted_digest.clone();
    assert!(
        rebuilt
            .compare(
                FeeTradeSourceSelection {
                    bytes: &omitted_bytes,
                    sha256: &omitted_digest,
                    source_id: &source.source_id
                },
                instruments,
                inspected_at
            )
            .is_err()
    );
    let mut quiet = instruments[0].clone();
    quiet.symbol = "ETHUSDT".into();
    quiet.base_currency = Some("ETH".into());
    let mut scope = instruments.to_vec();
    scope.push(quiet);
    assert!(coverage.compare(selection, &scope, inspected_at).is_err());
    let mut quiet_bracket = coverage.brackets[0].clone();
    quiet_bracket.before.symbol = "ETHUSDT".into();
    quiet_bracket.after.symbol = "ETHUSDT".into();
    quiet_bracket.after.trade_id = Some("100".into());
    let mut complete = coverage.clone();
    complete.brackets.push(quiet_bracket);
    complete
        .brackets
        .sort_by(|a, b| a.before.symbol.cmp(&b.before.symbol));
    complete.compare(selection, &scope, inspected_at).unwrap();
}

fn raw_trade_coverage(
    source: &live::recovery_fee_reference::trade_source::FeeTradeSource,
    instruments: &[Instrument],
    digest: String,
) -> live::recovery_fee_reference::trade_source::sequence::RawTradeSequenceCoverage {
    use live::recovery_fee_reference::trade_source::sequence::{
        RawTradeBracket, RawTradeSequenceCoverage,
    };
    let mut brackets = Vec::new();
    for i in instruments {
        let mut before = source
            .trades
            .iter()
            .find(|t| t.symbol == i.symbol)
            .unwrap()
            .clone();
        let mut after = before.clone();
        before.trade_id = Some("99".into());
        before.timestamp = chrono::DateTime::<Utc>::from_timestamp_millis(
            source.predecessor.cursor.observed_at.timestamp_millis(),
        )
        .unwrap();
        after.trade_id = Some("102".into());
        after.timestamp = chrono::DateTime::<Utc>::from_timestamp_millis(
            source
                .boundary
                .checkpoint
                .cursor
                .observed_at
                .timestamp_millis()
                + 1,
        )
        .unwrap();
        brackets.push(RawTradeBracket { before, after });
    }
    brackets.sort_by(|a, b| a.before.symbol.cmp(&b.before.symbol));
    RawTradeSequenceCoverage {
        version: 1,
        source_sha256: digest,
        source_id: source.source_id.clone(),
        brackets,
    }
}

#[allow(clippy::too_many_arguments)]
async fn qualify_composed_sequence(
    coherent: &live::CoherentRecoverySelection,
    store: &mut OrderStore,
    url: &str,
    instruments: &[Instrument],
    selected: &live::recovery_fee_journal::SelectedFeeJournalEvidence<'_>,
    marks: &live::ClosingFeeMarkEvidence,
    source: &live::recovery_fee_reference::trade_source::FeeTradeSource,
) {
    use live::recovery_fee_reference::trade_source::{
        FeeTradeSourceSelection,
        sequence::{RawTradeSequenceSelection, SequenceQualifiedTradeSelection},
    };
    use sha2::{Digest, Sha256};
    let bytes = source.encode().unwrap();
    let digest = format!("{:x}", Sha256::digest(&bytes));
    let coverage = raw_trade_coverage(source, instruments, digest.clone());
    let coverage_bytes = coverage.encode().unwrap();
    let coverage_digest = format!("{:x}", Sha256::digest(&coverage_bytes));
    let pair = SequenceQualifiedTradeSelection {
        source: FeeTradeSourceSelection {
            bytes: &bytes,
            sha256: &digest,
            source_id: &source.source_id,
        },
        coverage: RawTradeSequenceSelection {
            bytes: &coverage_bytes,
            sha256: &coverage_digest,
        },
    };
    let result = Box::pin(coherent.inspect_sequence_qualified_fee_journal(
        store,
        url,
        instruments,
        selected,
        pair,
    ))
    .await
    .unwrap();
    assert_eq!(result.rates, marks.rates);
    assert_eq!(result.symbols, marks.symbols);
    Box::pin(qualify_wire_journal(
        coherent,
        store,
        url,
        instruments,
        selected,
        marks,
        source,
        &coverage,
        pair,
    ))
    .await;
    let mut gap = coverage.clone();
    gap.brackets[0].after.trade_id = Some("103".into());
    let gap_bytes = gap.encode().unwrap();
    let gap_digest = format!("{:x}", Sha256::digest(&gap_bytes));
    let bad_pair = SequenceQualifiedTradeSelection {
        coverage: RawTradeSequenceSelection {
            bytes: &gap_bytes,
            sha256: &gap_digest,
        },
        ..pair
    };
    assert!(
        Box::pin(coherent.inspect_sequence_qualified_fee_journal(
            store,
            url,
            instruments,
            selected,
            bad_pair
        ))
        .await
        .is_err()
    );
    let mut changed = source.clone();
    changed.trades[0].quantity += dec!(1);
    let changed_bytes = changed.encode().unwrap();
    let changed_digest = format!("{:x}", Sha256::digest(&changed_bytes));
    let changed_coverage = raw_trade_coverage(&changed, instruments, changed_digest.clone());
    let changed_coverage_bytes = changed_coverage.encode().unwrap();
    let changed_coverage_digest = format!("{:x}", Sha256::digest(&changed_coverage_bytes));
    let changed_pair = SequenceQualifiedTradeSelection {
        source: FeeTradeSourceSelection {
            bytes: &changed_bytes,
            sha256: &changed_digest,
            source_id: &changed.source_id,
        },
        coverage: RawTradeSequenceSelection {
            bytes: &changed_coverage_bytes,
            sha256: &changed_coverage_digest,
        },
    };
    changed_pair
        .verify(instruments, selected.inspected_at)
        .unwrap();
    assert!(
        Box::pin(coherent.inspect_sequence_qualified_fee_journal(
            store,
            url,
            instruments,
            selected,
            changed_pair
        ))
        .await
        .is_err()
    );
}

#[allow(clippy::too_many_arguments)]
async fn qualify_wire_journal(
    coherent: &live::CoherentRecoverySelection,
    store: &mut OrderStore,
    url: &str,
    instruments: &[Instrument],
    selected: &live::recovery_fee_journal::SelectedFeeJournalEvidence<'_>,
    marks: &live::ClosingFeeMarkEvidence,
    source: &live::recovery_fee_reference::trade_source::FeeTradeSource,
    coverage: &live::recovery_fee_reference::trade_source::sequence::RawTradeSequenceCoverage,
    pair: live::recovery_fee_reference::trade_source::sequence::SequenceQualifiedTradeSelection<'_>,
) {
    use live::recovery_fee_reference::trade_source::wire::RawSpotWireSelection;
    use serde_json::json;
    use sha2::{Digest, Sha256};
    // Synthetic wire fixture, not an independently acquired exchange transcript.
    let rows: Vec<_> = source.trades.iter().chain(coverage.brackets.iter().flat_map(|b| [&b.before, &b.after])).map(|t| {
        let ms = t.timestamp.timestamp_millis();
        json!({"e":"trade", "E":ms, "s":t.symbol, "t":t.trade_id.as_deref().unwrap().parse::<u64>().unwrap(), "p":t.price.to_string(), "q":t.quantity.to_string(), "T":ms, "m":t.side == Some(Side::Sell), "M":true})
    }).collect();
    let bytes = serde_json::to_vec(&rows).unwrap();
    let digest = format!("{:x}", Sha256::digest(&bytes));
    let result = Box::pin(coherent.inspect_wire_qualified_fee_journal(
        store,
        url,
        instruments,
        selected,
        pair,
        RawSpotWireSelection {
            bytes: &bytes,
            sha256: &digest,
        },
    ))
    .await
    .unwrap();
    assert_eq!(result.rates, marks.rates);
    assert_eq!(result.symbols, marks.symbols);
    use apexes_core::binance_network::BinanceNetwork;
    use live::recovery_fee_reference::trade_source::collector::{
        CollectorCompletion, CollectorSelection,
    };
    let network = BinanceNetwork::Testnet;
    let start = source.predecessor.cursor.observed_at;
    let end = source.boundary.checkpoint.cursor.observed_at;
    let mut outputs = Vec::new();
    let retained_dir =
        std::env::temp_dir().join(format!("apexes-manifest-journal-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir(&retained_dir).unwrap();
    let mut entries = Vec::new();
    for instrument in instruments {
        let mut scoped: Vec<_> = rows
            .iter()
            .filter(|r| r["s"].as_str() == Some(instrument.symbol.as_str()))
            .cloned()
            .collect();
        scoped.sort_by_key(|r| r["t"].as_u64().unwrap());
        let wire = serde_json::to_vec(&scoped).unwrap();
        let receipt = CollectorCompletion {
            version: 1,
            network,
            symbol: instrument.symbol.clone(),
            start,
            end,
            started_at: start - chrono::TimeDelta::seconds(1),
            finished_at: selected.inspected_at,
            wire_sha256: format!("{:x}", Sha256::digest(&wire)),
            wire_bytes: wire.len(),
            upstream_completeness_verified: false,
        };
        let receipt_bytes = serde_json::to_vec(&receipt).unwrap();
        let receipt_digest = format!("{:x}", Sha256::digest(&receipt_bytes));
        let child = retained_dir.join(&instrument.symbol);
        std::fs::create_dir(&child).unwrap();
        std::fs::write(child.join("completion.json"), &receipt_bytes).unwrap();
        std::fs::write(child.join("trades.json"), &wire).unwrap();
        entries.push(json!({"symbol":instrument.symbol,"completion_sha256":receipt_digest}));
        outputs.push(
            CollectorSelection {
                receipt_sha256: &receipt_digest,
                network,
                symbol: &instrument.symbol,
                start,
                end,
                inspected_at: selected.inspected_at,
            }
            .verify(&receipt_bytes, wire)
            .unwrap(),
        );
    }
    let refs: Vec<_> = outputs.iter().collect();
    let qualified = Box::pin(coherent.inspect_collector_qualified_fee_journal(
        store,
        url,
        instruments,
        selected,
        pair,
        network,
        &refs,
    ))
    .await
    .unwrap();
    assert_eq!(qualified.rates, marks.rates);
    assert_eq!(qualified.symbols, marks.symbols);
    assert!(
        Box::pin(coherent.inspect_collector_qualified_fee_journal(
            store,
            url,
            instruments,
            selected,
            pair,
            BinanceNetwork::Mainnet,
            &refs
        ))
        .await
        .is_err()
    );
    assert!(
        Box::pin(coherent.inspect_collector_qualified_fee_journal(
            store,
            url,
            instruments,
            selected,
            pair,
            network,
            &refs[..refs.len() - 1]
        ))
        .await
        .is_err()
    );
    if instruments.len() > 1 {
        use live::recovery_fee_reference::trade_source::collector::manifest::CollectorManifestSelection;
        // CLI field order is part of the canonical receipt contract.
        #[derive(serde::Serialize)]
        struct Entry {
            symbol: String,
            completion_sha256: String,
        }
        #[derive(serde::Serialize)]
        struct Manifest {
            version: u32,
            network: BinanceNetwork,
            start: chrono::DateTime<Utc>,
            end: chrono::DateTime<Utc>,
            entries: Vec<Entry>,
            upstream_completeness_verified: bool,
        }
        let manifest_bytes = serde_json::to_vec(&Manifest {
            version: 1,
            network,
            start,
            end,
            entries: entries
                .iter()
                .map(|e| Entry {
                    symbol: e["symbol"].as_str().unwrap().into(),
                    completion_sha256: e["completion_sha256"].as_str().unwrap().into(),
                })
                .collect(),
            upstream_completeness_verified: false,
        })
        .unwrap();
        let hash = format!("{:x}", Sha256::digest(&manifest_bytes));
        let symbols: Vec<_> = instruments.iter().map(|i| i.symbol.clone()).collect();
        let manifest = CollectorManifestSelection {
            sha256: &hash,
            network,
            symbols: &symbols,
            start,
            end,
            inspected_at: selected.inspected_at,
        };
        assert!(
            Box::pin(coherent.inspect_manifest_qualified_fee_journal(
                store,
                url,
                instruments,
                selected,
                pair,
                &manifest,
                &retained_dir
            ))
            .await
            .is_err()
        );
        std::fs::write(retained_dir.join("set-completion.json"), &manifest_bytes).unwrap();
        let qualified = Box::pin(coherent.inspect_manifest_qualified_fee_journal(
            store,
            url,
            instruments,
            selected,
            pair,
            &manifest,
            &retained_dir,
        ))
        .await
        .unwrap();
        assert_eq!(qualified.rates, marks.rates);
        assert_eq!(qualified.symbols, marks.symbols);
        std::fs::write(retained_dir.join(&symbols[0]).join("trades.json"), b"[]").unwrap();
        assert!(
            Box::pin(coherent.inspect_manifest_qualified_fee_journal(
                store,
                url,
                instruments,
                selected,
                pair,
                &manifest,
                &retained_dir
            ))
            .await
            .is_err()
        );
    }
    std::fs::remove_dir_all(retained_dir).unwrap();
    let mut changed = rows.clone();
    changed[0]["q"] = json!("999");
    let mut missing = rows.clone();
    missing.pop();
    for bad in [changed, missing] {
        let bytes = serde_json::to_vec(&bad).unwrap();
        let digest = format!("{:x}", Sha256::digest(&bytes));
        assert!(
            Box::pin(coherent.inspect_wire_qualified_fee_journal(
                store,
                url,
                instruments,
                selected,
                pair,
                RawSpotWireSelection {
                    bytes: &bytes,
                    sha256: &digest
                }
            ))
            .await
            .is_err()
        );
    }
}
