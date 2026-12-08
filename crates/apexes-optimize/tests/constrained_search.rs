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
    Constraints, Metrics, ParameterGrid, Parameters, PinnedTrialExecutor, SearchPlan,
    SearchReceipt, TrainingWindow, TrialInput, TrialOutcome, TrialStatus, pareto_front,
    profile_selected_axis, review_selected_trial,
};
use apexes_optimize::walk_forward::{
    Acceptance, Fold, Period, Scenario, ValidationPlan, ValidationReceipt, Verdict,
};
use apexes_research::{
    Artifact, ArtifactKind, Experiment, ResearchError, ResearchStore, RuntimeManifest,
};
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
        source: None,
        asset_class: None,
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

fn pinned_runtime_manifest(executable: &[u8]) -> RuntimeManifest {
    RuntimeManifest::from_bytes(
        executable,
        include_bytes!("../../../Cargo.lock"),
        "rustc 1.99.0",
        &format!("{}-{}", std::env::consts::ARCH, std::env::consts::OS),
        &["apexes-optimize".into()],
    )
    .unwrap()
}

fn pinned_test_runtime_manifest() -> RuntimeManifest {
    let compiler = std::process::Command::new("rustc")
        .args(["+1.99.0", "-vV"])
        .output()
        .unwrap();
    assert!(compiler.status.success(), "pinned Rust 1.99.0 is required");
    let compiler = String::from_utf8(compiler.stdout).unwrap();
    let release = compiler
        .lines()
        .find_map(|line| line.strip_prefix("release: "))
        .map(|release| format!("rustc {release}"))
        .unwrap();
    let target = compiler
        .lines()
        .find_map(|line| line.strip_prefix("host: "))
        .unwrap()
        .to_owned();
    let lockfile = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../Cargo.lock");
    RuntimeManifest::from_files(
        std::env::current_exe().unwrap(),
        lockfile,
        &release,
        &target,
        &["apexes-optimize".into()],
    )
    .unwrap()
}

fn pinned_search_plan(
    fixture: &Fixture,
    events: &[MarketEvent],
    manifest: &RuntimeManifest,
) -> SearchPlan {
    let mut plan = plan(fixture, events);
    let runtime_id = fixture.store.put(&manifest.to_artifact().unwrap()).unwrap();
    plan.base = Experiment::new_with_runtime_artifact(
        plan.base.strategy().to_owned(),
        plan.base.dataset().to_owned(),
        plan.base.hypothesis().to_owned(),
        plan.base.configuration().to_owned(),
        runtime_id,
        plan.base.seed(),
    )
    .unwrap();
    plan
}

struct PinnedFixtureExecutor {
    manifest: RuntimeManifest,
    script: PathBuf,
    calls: Vec<Parameters>,
    rotate_after_first: bool,
    diverge_first_trial: bool,
    diverged: bool,
    refuse_all: bool,
}

impl PinnedTrialExecutor for PinnedFixtureExecutor {
    fn runtime_manifest(&self) -> &RuntimeManifest {
        &self.manifest
    }

    fn execute_trial(&mut self, input: &TrialInput<'_>) -> Result<BacktestReport, String> {
        self.calls.push(input.params.clone());
        if self.refuse_all {
            return Err("fixture evaluator refusal".into());
        }
        let mut result = replay(input, &self.script);
        if self.diverge_first_trial
            && !self.diverged
            && let Ok(report) = &mut result
        {
            report.overall.total_pnl += dec!(1);
            self.diverged = true;
        }
        if self.rotate_after_first && self.calls.len() == 1 {
            self.manifest = pinned_runtime_manifest(b"runtime-changed-after-first-trial");
        }
        result
    }
}

fn replay(input: &TrialInput<'_>, script: &std::path::Path) -> Result<BacktestReport, String> {
    if let Some(runtime_manifest) = input.runtime_manifest {
        assert_eq!(input.runtime.len(), 64);
        assert_eq!(runtime_manifest.toolchain(), "rustc 1.99.0");
    } else {
        assert_eq!(input.runtime, "fixture-v1");
    }
    assert_eq!(input.seed, 42);
    assert!(input.window.start_ms >= at(0).timestamp_millis());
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
    let before = artifact_names(&fixture);
    let sensitivity = review_selected_trial(&fixture.store, &result, 1).unwrap();
    assert_eq!(sensitivity.selected_trial, receipt.trials[1]);
    assert_eq!(sensitivity.search_result_id, result);
    assert_eq!(sensitivity.plan_id, receipt.plan_id);
    assert!(!sensitivity.pinned_runtime);
    assert_eq!(sensitivity.axes.len(), 1);
    assert_eq!(sensitivity.axes[0].axis, "threshold");
    let lower = sensitivity.axes[0].lower.as_ref().unwrap();
    let upper = sensitivity.axes[0].upper.as_ref().unwrap();
    assert_eq!(lower.trial_index, 0);
    assert_eq!(lower.status, TrialStatus::Refused);
    assert_eq!(lower.result_id, receipt.trials[0].result_id);
    assert_eq!(upper.trial_index, 2);
    assert_eq!(upper.status, TrialStatus::Feasible);
    assert_eq!(upper.metrics, receipt.trials[2].metrics);
    assert!(upper.objective_relation.is_some());
    assert_eq!(sensitivity.neighbor_count, 2);
    assert_eq!(sensitivity.feasible_neighbors, 1);
    assert_eq!(sensitivity.refused_neighbors, 1);
    assert_eq!(
        sensitivity,
        review_selected_trial(&fixture.store, &result, 1).unwrap()
    );
    assert!(review_selected_trial(&fixture.store, &result, 4).is_err());
    let profile = profile_selected_axis(&fixture.store, &result, "threshold").unwrap();
    assert_eq!(profile.search_result_id, result);
    assert_eq!(profile.plan_id, receipt.plan_id);
    assert!(!profile.pinned_runtime);
    assert_eq!(profile.overall.trials, 4);
    assert_eq!(profile.overall.refused, 1);
    assert_eq!(profile.overall.feasible, 2);
    assert_eq!(profile.overall.infeasible, 1);
    assert_eq!(profile.overall.violations.total(), 1);
    assert_eq!(profile.overall.on_global_pareto_front, receipt.pareto.len());
    assert_eq!(profile.trials_per_level, 1);
    for (index, level) in profile.levels.iter().enumerate() {
        let trial = &receipt.trials[index];
        assert_eq!(level.value, trial.parameters["threshold"]);
        assert_eq!(level.summary.feasible, usize::from(trial.feasible));
        assert_eq!(
            level.summary.on_global_pareto_front,
            usize::from(receipt.pareto.contains(&index))
        );
        assert_eq!(
            level
                .summary
                .evaluated_ranges
                .map(|range| range.net_pnl.min),
            trial.metrics.map(|m| m.net_pnl)
        );
    }
    assert!(profile.retained_training_closure_verified);
    assert!(!profile.strategy_reexecuted && !profile.holdout_evaluated);
    assert_eq!(
        profile,
        profile_selected_axis(&fixture.store, &result, "threshold").unwrap()
    );
    assert!(profile_selected_axis(&fixture.store, &result, "unknown").is_err());
    assert_eq!(artifact_names(&fixture), before);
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
    assert!(review_selected_trial(&fixture.store, &result, 3).is_err());
    assert!(profile_selected_axis(&fixture.store, &result, "threshold").is_err());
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

#[test]
fn pinned_search_checks_runtime_before_execution_and_retains_version_two_for_every_trial() {
    let fixture = Fixture::new();
    let events = training_events();
    let manifest = pinned_test_runtime_manifest();
    let plan = pinned_search_plan(&fixture, &events, &manifest);

    let before_admission = artifact_names(&fixture);
    let mut legacy_calls = 0;
    assert!(matches!(
        plan.run(&fixture.store, |_| {
            legacy_calls += 1;
            panic!("legacy closure must not bypass runtime attestation")
        }),
        Err(ResearchError::RuntimeIdentityRequired)
    ));
    assert_eq!(legacy_calls, 0);
    assert_eq!(artifact_names(&fixture), before_admission);

    let mut legacy_plan = plan.clone();
    legacy_plan.base = Experiment::new(
        legacy_plan.base.strategy().to_owned(),
        legacy_plan.base.dataset().to_owned(),
        legacy_plan.base.hypothesis().to_owned(),
        legacy_plan.base.configuration().to_owned(),
        "legacy-runtime-label",
        legacy_plan.base.seed(),
    )
    .unwrap();
    assert!(matches!(
        legacy_plan.run_pinned(
            &fixture.store,
            &mut PinnedFixtureExecutor {
                manifest: manifest.clone(),
                script: fixture.root.join("wrong-mode.drift"),
                calls: Vec::new(),
                rotate_after_first: false,
                diverge_first_trial: false,
                diverged: false,
                refuse_all: false,
            }
        ),
        Err(ResearchError::RuntimeIdentityRequired)
    ));

    let mut mismatched = PinnedFixtureExecutor {
        manifest: pinned_runtime_manifest(b"different-optimizer-executable"),
        script: fixture.root.join("mismatched.drift"),
        calls: Vec::new(),
        rotate_after_first: false,
        diverge_first_trial: false,
        diverged: false,
        refuse_all: false,
    };
    let before_mismatched_runtime = artifact_names(&fixture);
    assert!(matches!(
        plan.run_pinned(&fixture.store, &mut mismatched),
        Err(ResearchError::RuntimeIdentityMismatch)
    ));
    assert!(mismatched.calls.is_empty());
    assert_eq!(artifact_names(&fixture), before_mismatched_runtime);

    let mut executor = PinnedFixtureExecutor {
        manifest: manifest.clone(),
        script: fixture.root.join("pinned-search.drift"),
        calls: Vec::new(),
        rotate_after_first: false,
        diverge_first_trial: false,
        diverged: false,
        refuse_all: false,
    };
    let result = plan.run_pinned(&fixture.store, &mut executor).unwrap();
    assert_eq!(executor.calls.len(), 4);
    let (receipt, retained_plan) = SearchReceipt::load(&fixture.store, &result).unwrap();
    assert_eq!(retained_plan, plan);
    assert_eq!(receipt.trials.len(), 4);
    for trial in &receipt.trials {
        let experiment = fixture.store.inspect_result(&trial.result_id).unwrap();
        assert!(experiment.experiment().uses_pinned_runtime());
        assert_eq!(
            experiment.experiment().runtime_artifact_id(),
            plan.base.runtime_artifact_id()
        );
    }
    assert_eq!(
        receipt
            .trials
            .iter()
            .filter(|trial| trial.metrics.is_none())
            .count(),
        1
    );
    assert!(!receipt.trials.iter().all(|trial| trial.feasible));

    let before = artifact_names(&fixture);
    let review = review_selected_trial(&fixture.store, &result, 1).unwrap();
    assert!(review.pinned_runtime);
    let profile = profile_selected_axis(&fixture.store, &result, "threshold").unwrap();
    assert!(profile.pinned_runtime);
    assert_eq!(profile.overall.trials, receipt.trials.len());
    assert_eq!(profile.overall.refused, 1);
    assert_eq!(profile.overall.on_global_pareto_front, receipt.pareto.len());
    assert_eq!(
        profile.overall.violations.total(),
        profile.overall.infeasible
    );
    assert_eq!(review.selected_trial, receipt.trials[1]);
    assert_eq!(
        review.axes[0].lower.as_ref().unwrap().result_id,
        receipt.trials[0].result_id
    );
    assert_eq!(executor.calls.len(), 4);
    assert_eq!(artifact_names(&fixture), before);

    // A caller cannot replace one retained v2 trial with an otherwise valid
    // v1 result whose free-form runtime label happens to contain the same ID.
    let retained = fixture
        .store
        .inspect_result(&receipt.trials[0].result_id)
        .unwrap();
    let experiment = retained.experiment();
    let downgraded = Experiment::new(
        experiment.strategy().to_owned(),
        experiment.dataset().to_owned(),
        experiment.hypothesis().to_owned(),
        experiment.configuration().to_owned(),
        experiment.runtime(),
        experiment.seed(),
    )
    .unwrap();
    let downgraded_result = fixture
        .store
        .run(&downgraded, |_| Ok(retained.output().to_vec()))
        .unwrap();
    let mut forged_receipt = receipt.clone();
    forged_receipt.trials[0].result_id = downgraded_result;
    let forged_search = fixture
        .store
        .put(
            &Artifact::new(
                ArtifactKind::Result,
                "constrained-search-result",
                "1",
                BTreeMap::new(),
                serde_json::to_vec(&forged_receipt).unwrap(),
            )
            .unwrap(),
        )
        .unwrap();
    assert!(matches!(
        SearchReceipt::load(&fixture.store, &forged_search),
        Err(ResearchError::Integrity)
    ));

    assert!(matches!(
        SearchReceipt::replay_check(&fixture.store, &result, |_| {
            panic!("legacy replay must not bypass pinned runtime identity")
        }),
        Err(ResearchError::RuntimeIdentityRequired)
    ));
    let mut replay_mismatch = PinnedFixtureExecutor {
        manifest: pinned_runtime_manifest(b"wrong-replay-executable"),
        script: fixture.root.join("wrong-replay.drift"),
        calls: Vec::new(),
        rotate_after_first: false,
        diverge_first_trial: false,
        diverged: false,
        refuse_all: false,
    };
    assert!(matches!(
        SearchReceipt::replay_check_pinned(&fixture.store, &result, &mut replay_mismatch),
        Err(ResearchError::RuntimeIdentityMismatch)
    ));
    assert!(replay_mismatch.calls.is_empty());

    let before_replay = artifact_names(&fixture);
    let replay =
        SearchReceipt::replay_check_pinned(&fixture.store, &result, &mut executor).unwrap();
    assert!(replay.matched());
    assert_eq!(replay.trials.len(), 4);
    assert_eq!(artifact_names(&fixture), before_replay);

    let destination = ResearchStore::new(fixture.root.join("independent-search-store")).unwrap();
    SearchReceipt::copy_to(&fixture.store, &result, &destination).unwrap();
    let (copied, copied_plan) = SearchReceipt::load(&destination, &result).unwrap();
    assert_eq!(copied, receipt);
    assert_eq!(
        copied_plan.base.runtime_artifact_id(),
        plan.base.runtime_artifact_id()
    );
    std::fs::remove_dir_all(fixture.root.join("artifacts")).unwrap();
    SearchReceipt::verify_pinned(&destination, &result, &mut executor).unwrap();
}

#[test]
fn pinned_search_rechecks_executor_runtime_before_every_trial() {
    let fixture = Fixture::new();
    let events = training_events();
    let manifest = pinned_test_runtime_manifest();
    let plan = pinned_search_plan(&fixture, &events, &manifest);
    let mut executor = PinnedFixtureExecutor {
        manifest,
        script: fixture.root.join("rotating-runtime.drift"),
        calls: Vec::new(),
        rotate_after_first: true,
        diverge_first_trial: false,
        diverged: false,
        refuse_all: false,
    };
    let error = plan.run_pinned(&fixture.store, &mut executor).unwrap_err();
    assert!(matches!(error, ResearchError::Execution(_)));
    assert_eq!(executor.calls.len(), 1);
}

#[test]
fn walk_forward_legacy_executor_refuses_pinned_templates_before_invocation() {
    let fixture = Fixture::new();
    let mut validation = validation_plan(&fixture);
    let manifest = pinned_runtime_manifest(b"walk-forward-executable-v1");
    let runtime_id = fixture.store.put(&manifest.to_artifact().unwrap()).unwrap();
    validation.template.base = Experiment::new_with_runtime_artifact(
        validation.template.base.strategy().to_owned(),
        validation.template.base.dataset().to_owned(),
        validation.template.base.hypothesis().to_owned(),
        validation.template.base.configuration().to_owned(),
        runtime_id,
        validation.template.base.seed(),
    )
    .unwrap();
    let mut invocations = 0;
    assert!(matches!(
        validation.run(&fixture.store, |_| {
            invocations += 1;
            panic!("walk-forward must not downgrade pinned stages to v1")
        }),
        Err(ResearchError::RuntimeIdentityRequired)
    ));
    assert_eq!(invocations, 0);

    let legacy = validation_plan(&fixture);
    let mut pinned_calls = PinnedFixtureExecutor {
        manifest: pinned_runtime_manifest(b"walk-forward-runtime-v1"),
        script: fixture.root.join("legacy-base-pinned-api.drift"),
        calls: Vec::new(),
        rotate_after_first: false,
        diverge_first_trial: false,
        diverged: false,
        refuse_all: false,
    };
    assert!(matches!(
        legacy.run_pinned(&fixture.store, &mut pinned_calls),
        Err(ResearchError::RuntimeIdentityRequired)
    ));
    assert!(pinned_calls.calls.is_empty());
}

fn period(fixture: &Fixture, start: i64, flat: bool) -> Period {
    let mut events = training_events();
    for event in &mut events {
        match event {
            MarketEvent::Depth(depth) => depth.timestamp += Duration::seconds(start),
            MarketEvent::Trade(trade) => {
                trade.timestamp += Duration::seconds(start);
                if flat {
                    trade.price = dec!(100);
                }
            }
            _ => unreachable!(),
        }
    }
    Period {
        dataset: fixture.retain(ArtifactKind::Dataset, serde_json::to_vec(&events).unwrap()),
        window: TrainingWindow {
            start_ms: at(start).timestamp_millis(),
            end_ms: at(start + 60).timestamp_millis(),
        },
    }
}

fn validation_plan(fixture: &Fixture) -> ValidationPlan {
    let mut template = plan(fixture, &training_events());
    let training = period(fixture, 0, false);
    let first_forward = period(fixture, 61, false);
    let second_forward = period(fixture, 122, false);
    let final_training = second_forward.clone();
    template.base = Experiment::new(
        template.base.strategy().into(),
        final_training.dataset.clone(),
        template.base.hypothesis().into(),
        template.base.configuration().into(),
        template.base.runtime(),
        template.base.seed(),
    )
    .unwrap();
    template.window = final_training.window;
    let stress_config = fixture.retain(
        ArtifactKind::Configuration,
        serde_json::to_vec(&FixedConfig {
            cash: dec!(1000),
            maker_bps: dec!(4),
            taker_bps: dec!(20),
            delay_ms: 600,
        })
        .unwrap(),
    );
    ValidationPlan {
        template,
        folds: vec![
            Fold {
                training,
                forward: first_forward.clone(),
            },
            Fold {
                training: first_forward,
                forward: second_forward,
            },
        ],
        final_training,
        holdout: period(fixture, 183, false),
        scenarios: vec![
            Scenario::Cost {
                name: "higher-cost".into(),
                configuration: stress_config,
                fees: SimulatedFeeReport {
                    rates_by_venue: BTreeMap::from([(
                        "Binance".into(),
                        FeeRates {
                            maker_bps: dec!(4),
                            taker_bps: dec!(20),
                        },
                    )]),
                },
                latency: EventLatencyPolicy { delay_ms: 600 },
            },
            Scenario::Regime {
                name: "separate-regime".into(),
                period: period(fixture, 244, false),
            },
        ],
        acceptance: Acceptance {
            constraints: constraints(),
            min_net_pnl: dec!(-100),
        },
        embargo_ms: 1000,
        max_evaluations: 17,
    }
}

fn pinned_validation_plan(fixture: &Fixture) -> (ValidationPlan, RuntimeManifest) {
    let mut validation = validation_plan(fixture);
    let manifest = pinned_test_runtime_manifest();
    let runtime_id = fixture.store.put(&manifest.to_artifact().unwrap()).unwrap();
    validation.template.base = Experiment::new_with_runtime_artifact(
        validation.template.base.strategy().to_owned(),
        validation.template.base.dataset().to_owned(),
        validation.template.base.hypothesis().to_owned(),
        validation.template.base.configuration().to_owned(),
        runtime_id,
        validation.template.base.seed(),
    )
    .unwrap();
    (validation, manifest)
}

fn assert_validation_searches_are_pinned(
    store: &ResearchStore,
    receipt: &ValidationReceipt,
    runtime_id: &str,
) {
    let mut result_ids = Vec::new();
    for fold in &receipt.folds {
        result_ids.push(fold.selection.training_result.as_str());
        if let Some(result) = &fold.forward.result {
            result_ids.push(result);
        }
    }
    result_ids.push(receipt.final_selection.training_result.as_str());
    if let Some(result) = &receipt.holdout.result {
        result_ids.push(result);
    }
    for case in &receipt.stress {
        if let Some(result) = &case.result {
            result_ids.push(result);
        }
    }
    assert!(!result_ids.is_empty());
    for result_id in result_ids {
        let (search, plan) = SearchReceipt::load(store, result_id).unwrap();
        assert!(plan.base.uses_pinned_runtime());
        assert_eq!(plan.base.runtime_artifact_id(), Some(runtime_id));
        assert!(!search.trials.is_empty());
        for trial in &search.trials {
            let result = store.inspect_result(&trial.result_id).unwrap();
            assert!(result.experiment().uses_pinned_runtime());
            assert_eq!(result.experiment().runtime_artifact_id(), Some(runtime_id));
        }
    }
}

#[test]
fn walk_forward_freezes_final_selection_before_holdout_and_replays_all_cases() {
    let fixture = Fixture::new();
    let validation = validation_plan(&fixture);
    let script = fixture.root.join("walk-forward.drift");
    let mut calls = Vec::new();
    let result = validation
        .run(&fixture.store, |input| {
            calls.push((input.window, input.params.clone()));
            replay(input, &script)
        })
        .unwrap();
    let (receipt, restored) = ValidationReceipt::load(&fixture.store, &result).unwrap();
    assert_eq!(validation, restored);
    let (training_search, _) =
        SearchReceipt::load(&fixture.store, &receipt.folds[0].selection.training_result).unwrap();
    let evaluated_trial = training_search
        .trials
        .iter()
        .find(|trial| trial.metrics.is_some())
        .expect("accepted search has an evaluated trial");
    let trial_output = fixture
        .store
        .inspect_result(&evaluated_trial.result_id)
        .unwrap();
    let trial_value: serde_json::Value = serde_json::from_slice(trial_output.output()).unwrap();
    assert_eq!(
        trial_value["report"]["producer"],
        apexes_backtest::report::REPORT_PRODUCER
    );
    assert_eq!(
        trial_value["report"]["schema_version"],
        apexes_backtest::report::REPORT_SCHEMA_VERSION
    );
    assert_eq!(receipt.verdict, Verdict::Accepted);
    assert_eq!(calls.len(), 17);
    assert_eq!(calls[4].0, validation.folds[0].forward.window);
    assert_eq!(calls[9].0, validation.folds[1].forward.window);
    let frozen = receipt.final_selection.parameters.as_ref().unwrap();
    for (index, expected) in [
        (14, validation.holdout.window),
        (15, validation.holdout.window),
        (
            16,
            match &validation.scenarios[1] {
                Scenario::Regime { period, .. } => period.window,
                _ => unreachable!(),
            },
        ),
    ] {
        assert_eq!(calls[index].0, expected);
        assert_eq!(&calls[index].1, frozen);
    }
    assert_eq!(
        fixture
            .store
            .get(&receipt.frozen_selection_id)
            .unwrap()
            .name(),
        "walk-forward-frozen-selection"
    );
    ValidationReceipt::verify(&fixture.store, &result, |input| replay(input, &script)).unwrap();
    // An independently supplied aggregate cannot claim a different verdict.
    let mut forged = receipt;
    forged.verdict = Verdict::Rejected;
    let forged_id = fixture
        .store
        .put(
            &Artifact::new(
                ArtifactKind::Result,
                "walk-forward-result",
                "1",
                BTreeMap::new(),
                serde_json::to_vec(&forged).unwrap(),
            )
            .unwrap(),
        )
        .unwrap();
    assert!(matches!(
        ValidationReceipt::load(&fixture.store, &forged_id),
        Err(ResearchError::Integrity)
    ));
}

#[test]
fn walk_forward_unseen_regime_refusal_does_not_retune_final_candidate() {
    let fixture = Fixture::new();
    let mut validation = validation_plan(&fixture);
    let script = fixture.root.join("walk-forward.drift");
    let baseline = validation
        .run(&fixture.store, |input| replay(input, &script))
        .unwrap();
    let (baseline, _) = ValidationReceipt::load(&fixture.store, &baseline).unwrap();
    validation.scenarios[1] = Scenario::Regime {
        name: "flat-regime".into(),
        period: period(&fixture, 244, true),
    };
    let result = validation
        .run(&fixture.store, |input| replay(input, &script))
        .unwrap();
    let (receipt, _) = ValidationReceipt::load(&fixture.store, &result).unwrap();
    assert_eq!(receipt.final_selection, baseline.final_selection);
    assert_eq!(receipt.holdout, baseline.holdout);
    assert_eq!(receipt.stress[1].verdict, Verdict::Rejected);
    assert_eq!(receipt.verdict, Verdict::Rejected);
}

#[test]
fn pinned_walk_forward_preserves_runtime_across_every_stage_and_independent_transfer() {
    use apexes_optimize::walk_forward::{ReproductionStatus, ValidationStage};

    let source = Fixture::new();
    let destination = Fixture::new();
    let (validation, manifest) = pinned_validation_plan(&source);
    let runtime_id = validation
        .template
        .base
        .runtime_artifact_id()
        .unwrap()
        .to_owned();

    let before_legacy = artifact_names(&source);
    let mut legacy_calls = 0;
    assert!(matches!(
        validation.run(&source.store, |_| {
            legacy_calls += 1;
            panic!("legacy closure must not run a pinned walk-forward plan")
        }),
        Err(ResearchError::RuntimeIdentityRequired)
    ));
    assert_eq!(legacy_calls, 0);
    assert_eq!(artifact_names(&source), before_legacy);

    let mut mismatched = PinnedFixtureExecutor {
        manifest: pinned_runtime_manifest(b"wrong-walk-forward-executable"),
        script: source.root.join("wrong-walk.drift"),
        calls: Vec::new(),
        rotate_after_first: false,
        diverge_first_trial: false,
        diverged: false,
        refuse_all: false,
    };
    assert!(matches!(
        validation.run_pinned(&source.store, &mut mismatched),
        Err(ResearchError::RuntimeIdentityMismatch)
    ));
    assert!(mismatched.calls.is_empty());
    assert_eq!(artifact_names(&source), before_legacy);

    let mut executor = PinnedFixtureExecutor {
        manifest: manifest.clone(),
        script: source.root.join("pinned-walk.drift"),
        calls: Vec::new(),
        rotate_after_first: false,
        diverge_first_trial: false,
        diverged: false,
        refuse_all: false,
    };
    let result = validation.run_pinned(&source.store, &mut executor).unwrap();
    assert_eq!(executor.calls.len(), 17);

    let (receipt, retained_plan) = ValidationReceipt::load(&source.store, &result).unwrap();
    assert_eq!(retained_plan, validation);
    assert_eq!(receipt.verdict, Verdict::Accepted);
    assert_eq!(receipt.folds.len(), 2);
    assert_eq!(receipt.stress.len(), 2);
    assert!(
        receipt
            .folds
            .iter()
            .all(|fold| fold.forward.result.is_some())
    );
    assert!(receipt.holdout.result.is_some());
    assert!(receipt.stress.iter().all(|case| case.result.is_some()));
    assert_validation_searches_are_pinned(&source.store, &receipt, &runtime_id);

    assert!(matches!(
        ValidationReceipt::replay_check(&source.store, &result, |_| {
            panic!("legacy replay must refuse a pinned validation receipt")
        }),
        Err(ResearchError::RuntimeIdentityRequired)
    ));
    let mut wrong_replay = PinnedFixtureExecutor {
        manifest: pinned_runtime_manifest(b"another-walk-forward-executable"),
        script: source.root.join("wrong-replay.drift"),
        calls: Vec::new(),
        rotate_after_first: false,
        diverge_first_trial: false,
        diverged: false,
        refuse_all: false,
    };
    assert!(matches!(
        ValidationReceipt::replay_check_pinned(&source.store, &result, &mut wrong_replay),
        Err(ResearchError::RuntimeIdentityMismatch)
    ));
    assert!(wrong_replay.calls.is_empty());

    let before_replay = artifact_names(&source);
    let check =
        ValidationReceipt::replay_check_pinned(&source.store, &result, &mut executor).unwrap();
    assert!(check.matched());
    assert_eq!(check.retained_verdict, Verdict::Accepted);
    assert_eq!(check.stages.len(), 8);
    assert_eq!(check.stages[5].stage, ValidationStage::Holdout);
    assert!(
        check
            .stages
            .iter()
            .all(|stage| stage.status == ReproductionStatus::Matched)
    );
    assert_eq!(executor.calls.len(), 34);
    assert_eq!(artifact_names(&source), before_replay);

    ValidationReceipt::copy_to(&source.store, &result, &destination.store).unwrap();
    let copied_before = artifact_names(&destination);
    ValidationReceipt::copy_to(&source.store, &result, &destination.store).unwrap();
    assert_eq!(artifact_names(&destination), copied_before);
    assert!(destination.store.get(&runtime_id).is_ok());
    std::fs::remove_dir_all(source.root.join("artifacts")).unwrap();
    drop(source);
    let mut independent = PinnedFixtureExecutor {
        manifest,
        script: destination.root.join("independent-pinned-walk.drift"),
        calls: Vec::new(),
        rotate_after_first: false,
        diverge_first_trial: false,
        diverged: false,
        refuse_all: false,
    };
    ValidationReceipt::verify_pinned(&destination.store, &result, &mut independent).unwrap();
    assert_eq!(independent.calls.len(), 17);
    assert_eq!(artifact_names(&destination), copied_before);
}

#[test]
fn pinned_walk_forward_blocks_holdout_and_stress_after_training_replay_diverges() {
    use apexes_optimize::walk_forward::{ReproductionStatus, ValidationStage};

    let fixture = Fixture::new();
    let (validation, manifest) = pinned_validation_plan(&fixture);
    let mut executor = PinnedFixtureExecutor {
        manifest: manifest.clone(),
        script: fixture.root.join("walk-divergence.drift"),
        calls: Vec::new(),
        rotate_after_first: false,
        diverge_first_trial: false,
        diverged: false,
        refuse_all: false,
    };
    let result = validation
        .run_pinned(&fixture.store, &mut executor)
        .unwrap();
    let before_replay = artifact_names(&fixture);

    let mut divergent = PinnedFixtureExecutor {
        manifest,
        script: fixture.root.join("walk-divergence-replay.drift"),
        calls: Vec::new(),
        rotate_after_first: false,
        diverge_first_trial: true,
        diverged: false,
        refuse_all: false,
    };
    let check =
        ValidationReceipt::replay_check_pinned(&fixture.store, &result, &mut divergent).unwrap();
    assert!(!check.matched());
    assert_eq!(check.retained_verdict, Verdict::Accepted);
    assert_eq!(divergent.calls.len(), 4);
    assert_eq!(
        check.stages[0].stage,
        ValidationStage::FoldTraining { index: 0 }
    );
    assert_eq!(check.stages[0].status, ReproductionStatus::Diverged);
    assert!(
        check.stages[0]
            .search
            .as_ref()
            .is_some_and(|search| !search.matched())
    );
    assert!(
        check.stages[1..]
            .iter()
            .all(|stage| stage.status == ReproductionStatus::Blocked && stage.search.is_none())
    );
    assert!(matches!(
        ValidationReceipt::verify_pinned(
            &fixture.store,
            &result,
            &mut PinnedFixtureExecutor {
                manifest: pinned_test_runtime_manifest(),
                script: fixture.root.join("walk-divergence-verify.drift"),
                calls: Vec::new(),
                rotate_after_first: false,
                diverge_first_trial: true,
                diverged: false,
                refuse_all: false,
            }
        ),
        Err(ResearchError::ReplayMismatch)
    ));
    assert_eq!(artifact_names(&fixture), before_replay);
}

#[test]
fn pinned_walk_forward_retains_runtime_and_skipped_periods_when_no_training_candidate_is_feasible()
{
    use apexes_optimize::walk_forward::ReproductionStatus;

    let source = Fixture::new();
    let destination = Fixture::new();
    let (mut validation, manifest) = pinned_validation_plan(&source);
    validation.acceptance.min_net_pnl = dec!(1_000_000);
    let runtime_id = validation
        .template
        .base
        .runtime_artifact_id()
        .unwrap()
        .to_owned();
    let mut executor = PinnedFixtureExecutor {
        manifest: manifest.clone(),
        script: source.root.join("pinned-skipped-walk.drift"),
        calls: Vec::new(),
        rotate_after_first: false,
        diverge_first_trial: false,
        diverged: false,
        refuse_all: true,
    };
    let result = validation.run_pinned(&source.store, &mut executor).unwrap();
    assert_eq!(executor.calls.len(), 12);
    let (receipt, _) = ValidationReceipt::load(&source.store, &result).unwrap();
    assert_eq!(receipt.verdict, Verdict::Rejected);
    assert_eq!(receipt.folds.len(), 2);
    assert!(
        receipt
            .folds
            .iter()
            .all(|fold| fold.selection.parameters.is_none())
    );
    assert!(
        receipt
            .folds
            .iter()
            .all(|fold| fold.forward.result.is_none())
    );
    assert_eq!(receipt.holdout.verdict, Verdict::NotEvaluated);
    assert!(
        receipt
            .stress
            .iter()
            .all(|case| case.verdict == Verdict::NotEvaluated)
    );
    assert_validation_searches_are_pinned(&source.store, &receipt, &runtime_id);

    ValidationReceipt::copy_to(&source.store, &result, &destination.store).unwrap();
    assert!(destination.store.get(&runtime_id).is_ok());
    let before = artifact_names(&destination);
    let mut replay = PinnedFixtureExecutor {
        manifest,
        script: destination.root.join("independent-skipped-walk.drift"),
        calls: Vec::new(),
        rotate_after_first: false,
        diverge_first_trial: false,
        diverged: false,
        refuse_all: true,
    };
    let check =
        ValidationReceipt::replay_check_pinned(&destination.store, &result, &mut replay).unwrap();
    assert!(check.matched());
    assert_eq!(check.stages.len(), 8);
    assert_eq!(
        check
            .stages
            .iter()
            .filter(|stage| stage.status == ReproductionStatus::NotEvaluated)
            .count(),
        5
    );
    assert_eq!(replay.calls.len(), 12);
    assert_eq!(artifact_names(&destination), before);
}

#[test]
fn walk_forward_refuses_bad_boundaries_and_cost_assumptions_before_execution() {
    let fixture = Fixture::new();
    let mut validation = validation_plan(&fixture);
    let original = validation.clone();
    validation.holdout = validation.final_training.clone();
    assert!(validation.run(&fixture.store, |_| unreachable!()).is_err());
    validation = original.clone();
    validation.max_evaluations = 16;
    assert!(validation.run(&fixture.store, |_| unreachable!()).is_err());
    validation = original;
    if let Scenario::Cost { fees, .. } = &mut validation.scenarios[0] {
        fees.rates_by_venue.get_mut("Binance").unwrap().taker_bps = dec!(1);
    }
    assert!(validation.run(&fixture.store, |_| unreachable!()).is_err());
}

#[test]
fn walk_forward_no_feasible_training_skips_unseen_evaluations_and_rejects() {
    let fixture = Fixture::new();
    let validation = validation_plan(&fixture);
    let mut calls = 0;
    let result = validation
        .run(&fixture.store, |_| {
            calls += 1;
            Err("fixture evaluator refusal".into())
        })
        .unwrap();
    let (receipt, _) = ValidationReceipt::load(&fixture.store, &result).unwrap();
    assert_eq!(calls, 12);
    assert_eq!(receipt.final_selection.parameters, None);
    assert_eq!(receipt.holdout.verdict, Verdict::NotEvaluated);
    assert!(
        receipt
            .stress
            .iter()
            .all(|c| c.verdict == Verdict::NotEvaluated)
    );
    assert_eq!(receipt.verdict, Verdict::Rejected);
}

fn artifact_names(fixture: &Fixture) -> Vec<std::ffi::OsString> {
    let mut names: Vec<_> = std::fs::read_dir(fixture.root.join("artifacts"))
        .unwrap()
        .map(|entry| entry.unwrap().file_name())
        .collect();
    names.sort();
    names
}

#[test]
fn search_replay_check_reports_each_divergence_without_publishing() {
    let fixture = Fixture::new();
    let plan = plan(&fixture, &training_events());
    let script = fixture.root.join("readonly.drift");
    let result = plan
        .run(&fixture.store, |input| replay(input, &script))
        .unwrap();
    let before = artifact_names(&fixture);
    let verified =
        SearchReceipt::replay_check(&fixture.store, &result, |input| replay(input, &script))
            .unwrap();
    assert!(verified.matched());
    assert_eq!(verified.trials.len(), 4);
    assert_eq!(verified.result_id, result);
    let changed = SearchReceipt::replay_check(&fixture.store, &result, |input| {
        if input.params["threshold"] == dec!(105) {
            return Err("different executor".into());
        }
        replay(input, &script)
    })
    .unwrap();
    assert!(!changed.matched());
    assert_eq!(
        changed
            .trials
            .iter()
            .map(|trial| trial.matched)
            .collect::<Vec<_>>(),
        vec![true, false, true, true]
    );
    assert_eq!(changed.trials[1].parameters["threshold"], dec!(105));
    assert_eq!(changed.trials[1].result_id, verified.trials[1].result_id);
    assert_eq!(artifact_names(&fixture), before);
}

#[test]
fn search_transfer_preserves_complete_transitive_closure_for_independent_replay() {
    let source = Fixture::new();
    let destination = Fixture::new();
    let plan = plan(&source, &training_events());
    let script = source.root.join("source.drift");
    let result = plan
        .run(&source.store, |input| replay(input, &script))
        .unwrap();
    let unrelated = source.retain(ArtifactKind::Dataset, b"unrelated".to_vec());
    SearchReceipt::copy_to(&source.store, &result, &destination.store).unwrap();
    let before = artifact_names(&destination);
    SearchReceipt::copy_to(&source.store, &result, &destination.store).unwrap();
    assert_eq!(artifact_names(&destination), before);
    assert!(destination.store.get(&unrelated).is_err());
    drop(source);
    let script = destination.root.join("independent.drift");
    SearchReceipt::verify(&destination.store, &result, |input| replay(input, &script)).unwrap();
    assert_eq!(artifact_names(&destination), before);
}

#[test]
fn walk_forward_replay_stops_before_forward_on_training_divergence() {
    let fixture = Fixture::new();
    let validation = validation_plan(&fixture);
    let script = fixture.root.join("readonly-walk.drift");
    let result = validation
        .run(&fixture.store, |input| replay(input, &script))
        .unwrap();
    let before = artifact_names(&fixture);
    let mut calls = Vec::new();
    let verified = ValidationReceipt::verify(&fixture.store, &result, |input| {
        calls.push(input.window);
        replay(input, &script)
    });
    verified.unwrap();
    assert_eq!(calls.len(), 17);
    calls.clear();
    let mismatch = ValidationReceipt::verify(&fixture.store, &result, |input| {
        calls.push(input.window);
        Err("different executor".into())
    });
    assert!(matches!(mismatch, Err(ResearchError::ReplayMismatch)));
    assert_eq!(calls, vec![validation.folds[0].training.window; 4]);
    assert_eq!(artifact_names(&fixture), before);
}

#[test]
fn validation_transfer_preserves_complete_closure_and_readonly_stage_evidence() {
    use apexes_optimize::walk_forward::{ReproductionStatus, ValidationStage};
    let source = Fixture::new();
    let destination = Fixture::new();
    let validation = validation_plan(&source);
    let script = source.root.join("source.drift");
    let result = validation
        .run(&source.store, |input| replay(input, &script))
        .unwrap();
    let unrelated = source.retain(ArtifactKind::Dataset, b"unrelated".to_vec());
    ValidationReceipt::copy_to(&source.store, &result, &destination.store).unwrap();
    let before = artifact_names(&destination);
    ValidationReceipt::copy_to(&source.store, &result, &destination.store).unwrap();
    assert_eq!(artifact_names(&destination), before);
    assert!(destination.store.get(&unrelated).is_err());
    drop(source);
    let script = destination.root.join("independent.drift");
    let mut calls = 0;
    let check = ValidationReceipt::replay_check(&destination.store, &result, |input| {
        calls += 1;
        replay(input, &script)
    })
    .unwrap();
    assert_eq!(calls, 17);
    assert!(check.matched());
    assert_eq!(check.retained_verdict, Verdict::Accepted);
    assert_eq!(check.stages.len(), 8);
    assert!(
        check
            .stages
            .iter()
            .all(|stage| stage.status == ReproductionStatus::Matched)
    );
    assert_eq!(check.stages[5].stage, ValidationStage::Holdout);
    calls = 0;
    let mismatch = ValidationReceipt::replay_check(&destination.store, &result, |input| {
        calls += 1;
        Err(format!("different executor at {}", input.window.start_ms))
    })
    .unwrap();
    assert_eq!(calls, 4);
    assert!(!mismatch.matched());
    assert_eq!(mismatch.retained_verdict, Verdict::Accepted);
    assert_eq!(mismatch.stages[0].status, ReproductionStatus::Diverged);
    assert!(
        mismatch.stages[1..]
            .iter()
            .all(|stage| stage.status == ReproductionStatus::Blocked && stage.search.is_none())
    );
    assert_eq!(artifact_names(&destination), before);
}

#[test]
fn validation_transfer_includes_skipped_periods_and_refuses_missing_source_before_writes() {
    use apexes_optimize::walk_forward::ReproductionStatus;
    let source = Fixture::new();
    let destination = Fixture::new();
    let validation = validation_plan(&source);
    let result = validation
        .run(&source.store, |_| Err("fixture refusal".into()))
        .unwrap();
    ValidationReceipt::copy_to(&source.store, &result, &destination.store).unwrap();
    let before = artifact_names(&destination);
    let mut calls = 0;
    let check = ValidationReceipt::replay_check(&destination.store, &result, |_| {
        calls += 1;
        Err("fixture refusal".into())
    })
    .unwrap();
    assert_eq!(calls, 12);
    assert!(check.matched());
    assert_eq!(check.retained_verdict, Verdict::Rejected);
    assert_eq!(
        check
            .stages
            .iter()
            .filter(|s| s.status == ReproductionStatus::NotEvaluated)
            .count(),
        5
    );
    assert!(destination.store.get(&validation.holdout.dataset).is_ok());
    assert_eq!(artifact_names(&destination), before);
    let empty = Fixture::new();
    std::fs::remove_file(
        source
            .root
            .join("artifacts")
            .join(format!("{}.json", validation.holdout.dataset)),
    )
    .unwrap();
    assert!(ValidationReceipt::copy_to(&source.store, &result, &empty.store).is_err());
    assert!(artifact_names(&empty).is_empty());
}

#[test]
fn pinned_search_transfer_refuses_a_missing_runtime_before_destination_writes() {
    let source = Fixture::new();
    let destination = Fixture::new();
    let events = training_events();
    let manifest = pinned_test_runtime_manifest();
    let plan = pinned_search_plan(&source, &events, &manifest);
    let runtime_id = plan.base.runtime_artifact_id().unwrap().to_owned();
    let mut executor = PinnedFixtureExecutor {
        manifest,
        script: source.root.join("missing-runtime-source.drift"),
        calls: Vec::new(),
        rotate_after_first: false,
        diverge_first_trial: false,
        diverged: false,
        refuse_all: false,
    };
    let result = plan.run_pinned(&source.store, &mut executor).unwrap();
    assert_eq!(executor.calls.len(), 4);
    assert!(source.store.get(&runtime_id).is_ok());

    std::fs::remove_file(
        source
            .root
            .join("artifacts")
            .join(format!("{runtime_id}.json")),
    )
    .unwrap();
    let before_destination = artifact_names(&destination);
    assert!(SearchReceipt::copy_to(&source.store, &result, &destination.store).is_err());
    assert_eq!(artifact_names(&destination), before_destination);
}
