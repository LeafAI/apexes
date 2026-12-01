use std::{
    collections::{BTreeMap, HashMap},
    path::PathBuf,
};

use apexes_backtest::{
    BacktestConfig, BacktestReport, CostModel, EventLatencyPolicy, FeeRates, FlatFeeSchedule,
    InMemoryMarketDataSource, ReplaySpeed, SimulatedFeeReport,
    historical_dataset::{DatasetDefinition, DatasetStream, StreamKind, seal_observation_dataset},
    replay_identity::ReplayIdentityPolicy,
    run_backtest,
};
use apexes_core::{
    AssetClass, Bar, BarInterval, DepthUpdate, Instrument, MarketEvent, MarketType, PriceLevel,
    TradeEvent, Venue, registry::Registry,
};
use apexes_optimize::constrained::{
    Constraints, Metrics, ParameterGrid, SearchPlan, SearchReceipt, TrainingWindow, TrialInput,
    TrialOutcome, pareto_front,
};
use apexes_research::{Artifact, ArtifactKind, Experiment, ResearchError, ResearchStore};
use apexes_strategy::drift_dsl::DriftScriptStrategy;
use chrono::{Duration, NaiveDate, TimeZone, Utc};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use serde::{Deserialize, Serialize};

struct Fixture {
    root: PathBuf,
    store: ResearchStore,
}

impl Fixture {
    fn new() -> Self {
        // The existing research store creates the root. Use a unique
        // test directory rather than depend on the current working tree.
        let root = std::env::temp_dir().join(format!(
            "apexes-constrained-search-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let store = ResearchStore::new(root.join("artifacts")).unwrap();
        Self { root, store }
    }

    fn retain(&self, kind: ArtifactKind, bytes: Vec<u8>) -> String {
        self.store
            .put(&Artifact::new(kind, "fixture", "1", BTreeMap::new(), bytes).unwrap())
            .unwrap()
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.root);
    }
}

fn at(seconds: i64) -> chrono::DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 1, 1, 0, 0, 0).unwrap() + Duration::seconds(seconds)
}

fn window() -> TrainingWindow {
    TrainingWindow {
        start_ms: at(0).timestamp_millis(),
        end_ms: at(60).timestamp_millis(),
    }
}

fn trade(seconds: i64, price: Decimal) -> MarketEvent {
    MarketEvent::Trade(TradeEvent {
        symbol: "BTCUSDT".into(),
        venue: Venue::Binance,
        price,
        quantity: dec!(1),
        side: None,
        trade_id: None,
        timestamp: at(seconds),
    })
}

fn training_events() -> Vec<MarketEvent> {
    let mut events = vec![MarketEvent::Depth(DepthUpdate {
        symbol: "BTCUSDT".into(),
        venue: Venue::Binance,
        bids: vec![PriceLevel {
            price: dec!(99),
            quantity: dec!(10),
        }],
        asks: vec![PriceLevel {
            price: dec!(101),
            quantity: dec!(10),
        }],
        sequence: Some(1),
        source_range: None,
        is_snapshot: true,
        timestamp: at(0),
    })];
    events.extend([
        trade(1, dec!(100)),
        trade(2, dec!(110)),
        trade(3, dec!(120)),
        trade(4, dec!(130)),
        trade(5, dec!(100)),
    ]);
    events
}

fn constraints() -> Constraints {
    Constraints {
        max_drawdown: dec!(0.2),
        max_turnover: dec!(100),
        min_trades: 1,
    }
}

fn metric(pnl: Decimal, drawdown: Decimal, turnover: Decimal, count: u64) -> Option<Metrics> {
    Some(Metrics {
        net_pnl: pnl,
        drawdown,
        turnover,
        trade_count: count,
    })
}

#[test]
fn grid_is_bounded_ordered_and_rejects_duplicates_before_expansion() {
    let mut grid = ParameterGrid {
        axes: BTreeMap::from([
            ("b".into(), vec![dec!(3), dec!(2)]),
            ("a".into(), vec![dec!(8), dec!(1)]),
        ]),
        max_trials: 4,
    };
    let combinations = grid.combinations().unwrap();
    assert_eq!(combinations.len(), 4);
    assert_eq!(
        combinations[0],
        BTreeMap::from([("a".into(), dec!(1)), ("b".into(), dec!(2))])
    );
    assert_eq!(
        combinations[3],
        BTreeMap::from([("a".into(), dec!(8)), ("b".into(), dec!(3))])
    );
    grid.max_trials = 3;
    assert!(grid.combinations().is_err());
    grid.max_trials = 4;
    grid.axes.insert("a".into(), vec![dec!(1.0), dec!(1)]);
    assert!(grid.combinations().is_err());
    grid.axes.clear();
    assert!(grid.combinations().is_err());
}

#[test]
fn pareto_excludes_infeasible_and_failed_trials_and_preserves_ties() {
    let metrics = [
        metric(dec!(5), dec!(0.1), dec!(20), 2),
        metric(dec!(8), dec!(0.15), dec!(30), 3),
        metric(dec!(4), dec!(0.1), dec!(20), 2),
        metric(dec!(100), dec!(0.3), dec!(20), 2),
        metric(dec!(5), dec!(0.1), dec!(20), 2),
        metric(dec!(100), dec!(0.1), dec!(20), 0),
        None,
    ];
    assert_eq!(pareto_front(&metrics, constraints()), vec![0, 1, 4]);
    assert!(pareto_front(&[None], constraints()).is_empty());
}

#[test]
fn training_rejects_holdout_and_bar_crossings_and_regressions() {
    let mut events = training_events();
    assert_eq!(
        window()
            .decode(&serde_json::to_vec(&events).unwrap())
            .unwrap(),
        events
    );
    events.push(trade(60, dec!(999)));
    assert!(
        window()
            .decode(&serde_json::to_vec(&events).unwrap())
            .is_err()
    );
    events.pop();
    events.swap(1, 2);
    assert!(
        window()
            .decode(&serde_json::to_vec(&events).unwrap())
            .is_err()
    );
    let bar = MarketEvent::Bar(Bar {
        symbol: "BTCUSDT".into(),
        venue: Venue::Binance,
        open: dec!(100),
        high: dec!(100),
        low: dec!(100),
        close: dec!(100),
        volume: dec!(1),
        interval: BarInterval::OneMinute,
        open_time: at(0),
        close_time: at(60),
    });
    assert!(
        window()
            .decode(&serde_json::to_vec(&[bar]).unwrap())
            .is_err()
    );
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct FixedConfig {
    cash: Decimal,
    maker_bps: Decimal,
    taker_bps: Decimal,
    delay_ms: u32,
}

fn plan(fixture: &Fixture, events: &[MarketEvent]) -> SearchPlan {
    let strategy = fixture.retain(
        ArtifactKind::Strategy,
        include_bytes!("fixtures/threshold_strategy.drift").to_vec(),
    );
    let dataset = fixture.retain(ArtifactKind::Dataset, serde_json::to_vec(events).unwrap());
    let hypothesis = fixture.retain(ArtifactKind::Hypothesis, b"threshold sensitivity".to_vec());
    let configuration = fixture.retain(
        ArtifactKind::Configuration,
        serde_json::to_vec(&FixedConfig {
            cash: dec!(1000),
            maker_bps: dec!(2),
            taker_bps: dec!(10),
            delay_ms: 500,
        })
        .unwrap(),
    );
    SearchPlan {
        base: Experiment::new(
            strategy,
            dataset,
            hypothesis,
            configuration,
            "fixture-v1",
            42,
        )
        .unwrap(),
        window: window(),
        grid: ParameterGrid {
            axes: BTreeMap::from([(
                "threshold".into(),
                vec![dec!(999), dec!(105), dec!(115), dec!(0)],
            )]),
            max_trials: 4,
        },
        constraints: constraints(),
        fees: SimulatedFeeReport {
            rates_by_venue: BTreeMap::from([(
                "Binance".into(),
                FeeRates {
                    maker_bps: dec!(2),
                    taker_bps: dec!(10),
                },
            )]),
        },
        latency: EventLatencyPolicy { delay_ms: 500 },
    }
}

fn replay(input: &TrialInput<'_>, script: &std::path::Path) -> Result<BacktestReport, String> {
    assert_eq!(input.runtime, "fixture-v1");
    assert_eq!(input.seed, 42);
    assert_eq!(input.window, window());
    // Simulate a deterministic evaluator refusal for one candidate.
    if input.params["threshold"].is_zero() {
        return Err("fixture refusal".into());
    }
    let fixed: FixedConfig =
        serde_json::from_slice(input.configuration.content()).map_err(|e| e.to_string())?;
    std::fs::write(script, input.strategy.content()).map_err(|e| e.to_string())?;
    let rt = tokio::runtime::Runtime::new().map_err(|e| e.to_string())?;
    let _guard = rt.enter();
    let registry = Registry::new();
    registry
        .register::<_, ()>(
            (),
            EventLatencyPolicy {
                delay_ms: fixed.delay_ms,
            },
        )
        .unwrap();
    let manifest = seal_observation_dataset(
        DatasetDefinition {
            dataset_id: "training-fixture".into(),
            version: "1".into(),
            source_id: "synthetic".into(),
            start_day: at(0).date_naive(),
            end_day_exclusive: at(0).date_naive().succ_opt().unwrap(),
            streams: [StreamKind::Depth, StreamKind::Trade]
                .into_iter()
                .map(|kind| DatasetStream {
                    symbol: "BTCUSDT".into(),
                    venue: Venue::Binance,
                    kind,
                })
                .collect(),
        },
        input.events,
    )?;
    registry.register::<_, ()>((), manifest).unwrap();
    registry
        .register::<_, ()>(
            (),
            ReplayIdentityPolicy {
                namespace: "00000000-0000-0000-0000-000000000042".parse().unwrap(),
            },
        )
        .unwrap();
    let strategy = DriftScriptStrategy::from_file_with_params(
        script,
        input.params.clone().into_iter().collect(),
    )
    .map_err(|e| e.to_string())?;
    let source = InMemoryMarketDataSource::from_observation_ordered(input.events.to_vec())
        .map_err(|e| e.to_string())?;
    let config = BacktestConfig {
        instruments: vec![
            Instrument::new(
                "BTCUSDT",
                MarketType::Crypto,
                Venue::Binance,
                AssetClass::Spot,
                Some("BTC".into()),
                Some("USDT".into()),
                dec!(0.01),
                dec!(0.0001),
                dec!(1),
            )
            .unwrap(),
        ],
        date_range: NaiveDate::from_ymd_opt(2026, 1, 1).unwrap()
            ..NaiveDate::from_ymd_opt(2026, 1, 2).unwrap(),
        initial_balances: HashMap::from([("USDT".into(), fixed.cash)]),
        cost_model: CostModel {
            fee_schedule: Box::new(FlatFeeSchedule {
                maker_bps: fixed.maker_bps,
                taker_bps: fixed.taker_bps,
            }),
            funding_rate_bps: None,
        },
        speed: ReplaySpeed::AsFastAsPossible,
        queue_position_factor: Decimal::ZERO,
        risk_free_return: Decimal::ZERO,
        margin_tiers: HashMap::new(),
        market_condition_config: None,
        control: None,
    };
    futures::executor::block_on(run_backtest(config, &registry, source, strategy))
        .map_err(|e| e.to_string())
}

#[test]
fn retained_search_replays_real_drift_trials_and_refuses_missing_evidence() {
    let fixture = Fixture::new();
    let plan = plan(&fixture, &training_events());
    let script = fixture.root.join("retained.drift");
    let result = plan
        .run(&fixture.store, |input| replay(input, &script))
        .unwrap();
    let (receipt, restored) = SearchReceipt::load(&fixture.store, &result).unwrap();
    assert_eq!(restored, plan);
    assert_eq!(receipt.trials.len(), 4);
    assert!(receipt.trials[0].metrics.is_none());
    assert!(receipt.trials[1].feasible);
    assert!(receipt.trials[2].feasible);
    assert!(!receipt.trials[3].feasible);
    assert!(!receipt.pareto.is_empty());
    let retained = fixture
        .store
        .inspect_result(&receipt.trials[1].result_id)
        .unwrap();
    let outcome: TrialOutcome = serde_json::from_slice(retained.output()).unwrap();
    let TrialOutcome::Evaluated { report, .. } = outcome else {
        panic!("expected evaluated trial");
    };
    assert!(report["trades"].as_array().unwrap().iter().all(|fill| {
        serde_json::from_value::<Decimal>(fill["fee"].clone()).unwrap() > Decimal::ZERO
    }));
    SearchReceipt::verify(&fixture.store, &result, |input| replay(input, &script)).unwrap();
    assert!(matches!(
        SearchReceipt::verify(&fixture.store, &result, |_| Err("changed executor".into())),
        Err(ResearchError::ReplayMismatch)
    ));
    std::fs::remove_file(
        fixture
            .root
            .join("artifacts")
            .join(format!("{}.json", receipt.trials[0].result_id)),
    )
    .unwrap();
    assert!(SearchReceipt::load(&fixture.store, &result).is_err());
}

#[test]
fn mixed_dataset_is_refused_before_any_evaluator_invocation() {
    let fixture = Fixture::new();
    let mut events = training_events();
    events.push(trade(60, dec!(999)));
    let plan = plan(&fixture, &events);
    let result = plan.run(&fixture.store, |_| {
        panic!("must not evaluate mixed dataset")
    });
    assert!(result.is_err());
}

#[test]
fn reports_with_unpinned_fees_or_outside_training_are_never_selected() {
    let fixture = Fixture::new();
    let plan = plan(&fixture, &training_events());
    let script = fixture.root.join("retained.drift");
    let result = plan
        .run(&fixture.store, |input| {
            let mut report = replay(input, &script)?;
            if input.params["threshold"] == dec!(105) {
                report.simulated_fees = None;
            } else {
                report.equity_curve.push((at(60), dec!(1000)));
            }
            Ok(report)
        })
        .unwrap();
    let (receipt, _) = SearchReceipt::load(&fixture.store, &result).unwrap();
    assert!(receipt.pareto.is_empty());
    assert!(receipt.trials.iter().all(|trial| !trial.feasible));
}
