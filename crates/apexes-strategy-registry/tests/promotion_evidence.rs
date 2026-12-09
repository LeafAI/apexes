// Replay fixture adapted from apexes-optimize/tests/constrained_search.rs.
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
    AssetClass, DepthUpdate, Instrument, MarketEvent, MarketType, PriceLevel, TradeEvent, Venue,
    registry::Registry,
};
use apexes_optimize::constrained::{
    Constraints, ParameterGrid, SearchPlan, TrainingWindow, TrialInput,
};
use apexes_optimize::walk_forward::{
    Acceptance, Fold, Period, Scenario, ValidationPlan, ValidationReceipt, Verdict,
};
use apexes_research::{Artifact, ArtifactKind, Experiment, ResearchStore};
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
            "apexes-promotion-evidence-{}-{}",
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
        include_bytes!("../../apexes-optimize/tests/fixtures/threshold_strategy.drift").to_vec(),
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
    assert!(input.window.start_ms >= at(0).timestamp_millis());
    // Simulate a deterministic evaluator refusal for one candidate.
    if input.params["threshold"].is_zero() {
        return Err("fixture refusal".into());
    }
    let value: serde_json::Value =
        serde_json::from_slice(input.configuration.content()).map_err(|e| e.to_string())?;
    let fixed: FixedConfig = serde_json::from_value(
        if value.get("kind").and_then(|v| v.as_str())
            == Some("account_bound_promotion_configuration")
        {
            value["configuration"].clone()
        } else {
            value
        },
    )
    .map_err(|e| e.to_string())?;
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

#[test]
fn accepted_receipt_binds_account_exclusion_to_exact_configuration_bytes() {
    use apexes_strategy_registry::{VersionRecord, promotion::VerifiedRelease};
    use serde_json::json;
    use sha2::{Digest, Sha256};
    let fixture = Fixture::new();
    let mut validation = validation_plan(&fixture);
    let base = &validation.template.base;
    let old = fixture.store.get(base.configuration()).unwrap();
    let fixed: serde_json::Value = serde_json::from_slice(old.content()).unwrap();
    let pin = "d".repeat(64);
    let configuration = json!({
        "schema_version":2,
        "kind":"account_bound_promotion_configuration",
        "configuration":fixed,
        "account_scope":{
            "schema_version":1,
            "account_id":"88dbf1b7-1a6b-481d-88cb-f37a0def9c7b",
            "network":"mainnet",
            "configuration_revision":3,
            "configuration_sha256":"c".repeat(64),
            "exchange_account_sha256":pin,
        }
    });
    let bytes = serde_json::to_vec(&configuration).unwrap();
    let config_id = fixture.retain(ArtifactKind::Configuration, bytes.clone());
    validation.template.base = Experiment::new(
        base.strategy().into(),
        base.dataset().into(),
        base.hypothesis().into(),
        config_id,
        base.runtime(),
        base.seed(),
    )
    .unwrap();
    let script = fixture.root.join("bound.drift");
    let result = validation
        .run(&fixture.store, |input| replay(input, &script))
        .unwrap();
    let (receipt, _) = ValidationReceipt::load(&fixture.store, &result).unwrap();
    assert_eq!(receipt.verdict, Verdict::Accepted);
    let source = fixture
        .store
        .get(validation.template.base.strategy())
        .unwrap();
    let version = VersionRecord {
        strategy_name: source.name().into(),
        version: 1,
        script_source: String::from_utf8(source.content().to_vec()).unwrap(),
        content_hash: format!("{:x}", Sha256::digest(source.content())),
        params: Some(
            receipt
                .final_selection
                .parameters
                .unwrap()
                .into_iter()
                .collect(),
        ),
        description: None,
        created_at: Utc::now(),
    };
    let verified =
        VerifiedRelease::load(&fixture.store, &version, &bytes, "fixture-v1", &result).unwrap();
    assert_eq!(verified.exchange_account_sha256(), Some(pin.as_str()));
    let mut changed = configuration;
    changed["account_scope"]["exchange_account_sha256"] = json!("e".repeat(64));
    assert!(
        VerifiedRelease::load(
            &fixture.store,
            &version,
            &serde_json::to_vec(&changed).unwrap(),
            "fixture-v1",
            &result
        )
        .is_err()
    );
    assert!(
        VerifiedRelease::load(
            &fixture.store,
            &version,
            old.content(),
            "fixture-v1",
            &result
        )
        .is_err()
    );
}

#[test]
fn real_walk_forward_receipt_binds_exact_release_and_refuses_changes() {
    use apexes_strategy_registry::{VersionRecord, promotion::VerifiedRelease};
    use sha2::{Digest, Sha256};

    let fixture = Fixture::new();
    let validation = validation_plan(&fixture);
    let script = fixture.root.join("promotion.drift");
    let result = validation
        .run(&fixture.store, |input| replay(input, &script))
        .unwrap();
    let (receipt, _) = ValidationReceipt::load(&fixture.store, &result).unwrap();
    assert_eq!(receipt.verdict, Verdict::Accepted);
    let source = fixture
        .store
        .get(validation.template.base.strategy())
        .unwrap();
    let config = fixture
        .store
        .get(validation.template.base.configuration())
        .unwrap();
    let mut version = VersionRecord {
        strategy_name: source.name().into(),
        version: 1,
        script_source: String::from_utf8(source.content().to_vec()).unwrap(),
        content_hash: format!("{:x}", Sha256::digest(source.content())),
        params: Some(
            receipt
                .final_selection
                .parameters
                .unwrap()
                .into_iter()
                .collect(),
        ),
        description: None,
        created_at: Utc::now(),
    };
    let bound = VerifiedRelease::load(
        &fixture.store,
        &version,
        config.content(),
        "fixture-v1",
        &result,
    )
    .unwrap();
    assert_eq!(bound.binding().holdout_dataset, validation.holdout.dataset);
    assert_eq!(bound.binding().validation_receipt, result);
    assert!(
        VerifiedRelease::load(&fixture.store, &version, b"changed", "fixture-v1", &result).is_err()
    );
    assert!(
        VerifiedRelease::load(
            &fixture.store,
            &version,
            config.content(),
            "changed-runtime",
            &result
        )
        .is_err()
    );
    version
        .params
        .as_mut()
        .unwrap()
        .insert("threshold".into(), dec!(99999));
    assert!(
        VerifiedRelease::load(
            &fixture.store,
            &version,
            config.content(),
            "fixture-v1",
            &result
        )
        .is_err()
    );
    version.params = Some(bound.binding().parameters.clone().into_iter().collect());
    version.script_source.push(' ');
    version.content_hash = format!("{:x}", Sha256::digest(version.script_source.as_bytes()));
    assert!(
        VerifiedRelease::load(
            &fixture.store,
            &version,
            config.content(),
            "fixture-v1",
            &result
        )
        .is_err()
    );
}

#[test]
fn rejected_walk_forward_receipt_is_refused_for_promotion() {
    use apexes_strategy_registry::{VersionRecord, promotion::VerifiedRelease};
    use sha2::{Digest, Sha256};

    let fixture = Fixture::new();
    let mut validation = validation_plan(&fixture);
    validation.acceptance.min_net_pnl = dec!(1_000_000);
    let script = fixture.root.join("promotion.drift");
    let result = validation
        .run(&fixture.store, |input| replay(input, &script))
        .unwrap();
    let (receipt, _) = ValidationReceipt::load(&fixture.store, &result).unwrap();
    assert_ne!(receipt.verdict, Verdict::Accepted);

    let strategy = fixture
        .store
        .get(validation.template.base.strategy())
        .unwrap();
    let config = fixture
        .store
        .get(validation.template.base.configuration())
        .unwrap();
    let script_source = String::from_utf8(strategy.content().to_vec()).unwrap();
    let version = VersionRecord {
        strategy_name: strategy.name().into(),
        version: 1,
        script_source: script_source.clone(),
        content_hash: format!("{:x}", Sha256::digest(script_source.as_bytes())),
        params: Some(
            receipt
                .final_selection
                .parameters
                .unwrap()
                .into_iter()
                .collect(),
        ),
        description: None,
        created_at: Utc::now(),
    };
    assert!(
        VerifiedRelease::load(
            &fixture.store,
            &version,
            config.content(),
            "fixture-v1",
            &result
        )
        .is_err()
    );
}

#[test]
fn selected_dataset_review_covers_actual_walk_forward_and_independent_manifest_bytes() {
    use apexes_strategy_registry::promotion::{
        DatasetReviewSelection, DatasetRole, SelectedDatasetPeriod, review_selected_datasets,
    };
    use sha2::{Digest, Sha256};

    let fixture = Fixture::new();
    let plan = validation_plan(&fixture);
    let script = fixture.root.join("dataset-review.drift");
    let receipt_id = plan
        .run(&fixture.store, |input| replay(input, &script))
        .unwrap();
    let (receipt, _) = ValidationReceipt::load(&fixture.store, &receipt_id).unwrap();
    assert_eq!(receipt.verdict, Verdict::Accepted);
    let digest = |raw: &[u8]| format!("{:x}", Sha256::digest(raw));
    // Synthetic independent source fixture. Seal the source observations
    // directly, before comparing with the research artifacts.
    let mut sources = BTreeMap::new();
    for start in [0, 61, 122, 183, 244] {
        let mut observations = training_events();
        for observation in &mut observations {
            match observation {
                MarketEvent::Depth(d) => d.timestamp += Duration::seconds(start),
                MarketEvent::Trade(t) => t.timestamp += Duration::seconds(start),
                _ => unreachable!(),
            }
        }
        let manifest = seal_observation_dataset(
            DatasetDefinition {
                dataset_id: format!("synthetic-source-{start}"),
                version: "1".into(),
                source_id: "independently-selected-synthetic-fixture".into(),
                start_day: at(start).date_naive(),
                end_day_exclusive: at(start).date_naive().succ_opt().unwrap(),
                streams: vec![
                    DatasetStream {
                        venue: Venue::Binance,
                        symbol: "BTCUSDT".into(),
                        kind: StreamKind::Depth,
                    },
                    DatasetStream {
                        venue: Venue::Binance,
                        symbol: "BTCUSDT".into(),
                        kind: StreamKind::Trade,
                    },
                ],
            },
            &observations,
        )
        .unwrap();
        sources.insert(
            start,
            (
                digest(&serde_json::to_vec(&observations).unwrap()),
                manifest,
            ),
        );
    }
    let mut selected = DatasetReviewSelection {
        schema_version: 1,
        validation_receipt: receipt_id.clone(),
        validation_plan: receipt.plan_id,
        periods: Vec::new(),
    };
    let roles = [
        (
            DatasetRole::FoldTraining { index: 0 },
            &plan.folds[0].training,
            0,
        ),
        (
            DatasetRole::FoldForward { index: 0 },
            &plan.folds[0].forward,
            61,
        ),
        (
            DatasetRole::FoldTraining { index: 1 },
            &plan.folds[1].training,
            61,
        ),
        (
            DatasetRole::FoldForward { index: 1 },
            &plan.folds[1].forward,
            122,
        ),
        (DatasetRole::FinalTraining, &plan.final_training, 122),
        (DatasetRole::Holdout, &plan.holdout, 183),
        (
            DatasetRole::Regime { index: 1 },
            match &plan.scenarios[1] {
                Scenario::Regime { period, .. } => period,
                _ => unreachable!(),
            },
            244,
        ),
    ];
    let mut manifests = BTreeMap::new();
    for (role, period, start) in roles {
        let (pin, manifest) = &sources[&start];
        let manifest_sha256 = manifest.selected_manifest_sha256().unwrap();
        manifests.insert(
            manifest_sha256.clone(),
            manifest.encode_selected_manifest().unwrap(),
        );
        selected.periods.push(SelectedDatasetPeriod {
            role,
            dataset_id: period.dataset.clone(),
            window: period.window,
            content_sha256: pin.clone(),
            manifest_sha256,
        });
    }
    let missing = || {
        apexes_strategy_registry::promotion::PromotionError::Invalid(
            "fixture manifest absent".into(),
        )
    };
    let review = |selection: &DatasetReviewSelection| {
        let raw = serde_json::to_vec(selection).unwrap();
        review_selected_datasets(&fixture.store, &raw, &digest(&raw), |sha| {
            manifests.get(sha).cloned().ok_or_else(missing)
        })
    };
    // Admission must use the exact release already verified against source,
    // runtime, parameters and configuration, rather than an unrelated
    // accepted walk-forward campaign.
    let source = fixture.store.get(plan.template.base.strategy()).unwrap();
    let config = fixture
        .store
        .get(plan.template.base.configuration())
        .unwrap();
    let version = apexes_strategy_registry::VersionRecord {
        strategy_name: source.name().into(),
        version: 1,
        script_source: String::from_utf8(source.content().to_vec()).unwrap(),
        content_hash: digest(source.content()),
        params: Some(
            receipt
                .final_selection
                .parameters
                .clone()
                .unwrap()
                .into_iter()
                .collect(),
        ),
        description: None,
        created_at: Utc::now(),
    };
    let release = apexes_strategy_registry::promotion::VerifiedRelease::load(
        &fixture.store,
        &version,
        config.content(),
        "fixture-v1",
        &receipt_id,
    )
    .unwrap();
    let raw = serde_json::to_vec(&selected).unwrap();
    let admitted = apexes_strategy_registry::promotion::review_release_datasets(
        &fixture.store,
        &release,
        &raw,
        &digest(&raw),
        |sha| manifests.get(sha).cloned().ok_or_else(missing),
    )
    .unwrap();
    for field in ["receipt", "plan"] {
        let mut other = selected.clone();
        if field == "receipt" {
            other.validation_receipt = "0".repeat(64);
        } else {
            other.validation_plan = "0".repeat(64);
        }
        let raw = serde_json::to_vec(&other).unwrap();
        assert!(
            apexes_strategy_registry::promotion::review_release_datasets(
                &fixture.store,
                &release,
                &raw,
                &digest(&raw),
                |_| panic!("wrong campaign must not load manifests"),
            )
            .is_err()
        );
    }
    let report = review(&selected).unwrap();
    assert_eq!(admitted, report);
    assert_eq!(report.periods.len(), 7);
    assert_eq!(report.distinct_datasets, 5);
    assert_eq!(report.cost_scenario_indices, vec![0]);
    assert!(report.all_selected_periods_verified);
    assert!(!report.upstream_completeness_verified);
    assert!(!report.external_source_authenticated);
    assert!(!report.holdout_blinding_verified);
    assert!(!report.historical_publication_time_authenticated);
    assert!(!report.validation_execution_replayed);
    assert!(!report.promotion_authorized);
    assert!(
        report
            .periods
            .iter()
            .all(|r| r.event_count > 0 && !r.identity_policy_verified)
    );

    for mode in [
        "missing",
        "duplicate",
        "wrong_role",
        "wrong_plan",
        "wrong_window",
        "wrong_dataset",
        "wrong_bytes",
        "wrong_manifest",
        "inconsistent_reuse",
    ] {
        let mut bad = selected.clone();
        match mode {
            "missing" => {
                bad.periods.pop();
            }
            "duplicate" => {
                bad.periods.push(bad.periods[0].clone());
            }
            "wrong_role" => {
                bad.periods[0].role = DatasetRole::Regime { index: 0 };
            }
            "wrong_plan" => {
                bad.validation_plan = "a".repeat(64);
            }
            "wrong_window" => {
                bad.periods[0].window.end_ms += 1;
            }
            "wrong_dataset" => {
                bad.periods[0].dataset_id = selected.periods[5].dataset_id.clone();
            }
            "wrong_bytes" => {
                bad.periods[0].content_sha256 = "b".repeat(64);
            }
            "wrong_manifest" => {
                bad.periods[0].manifest_sha256 = selected.periods[5].manifest_sha256.clone();
            }
            "inconsistent_reuse" => {
                bad.periods[1].manifest_sha256 = "c".repeat(64);
            }
            _ => unreachable!(),
        }
        assert!(review(&bad).is_err(), "{mode}");
    }
    let raw = serde_json::to_vec(&selected).unwrap();
    assert!(
        review_selected_datasets(&fixture.store, &raw, &"f".repeat(64), |_| panic!(
            "must not load"
        ))
        .is_err()
    );
    assert!(
        review_selected_datasets(&fixture.store, &raw, &digest(&raw), |_| Ok(b"{}".to_vec()))
            .is_err()
    );

    // Exercise the actual read-only CLI and verify exact output. The
    // selected manifest names are derived solely from validated digests.
    let directory = fixture.root.join("selected-manifests");
    std::fs::create_dir(&directory).unwrap();
    for (sha, bytes) in &manifests {
        std::fs::write(directory.join(format!("{sha}.json")), bytes).unwrap();
    }
    let selection_path = fixture.root.join("selected-periods.json");
    std::fs::write(&selection_path, &raw).unwrap();
    let invoke = |pin: &str| {
        std::process::Command::new(env!("CARGO_BIN_EXE_verify-promotion-datasets"))
            .arg(fixture.root.join("artifacts"))
            .arg(&selection_path)
            .arg(pin)
            .arg(&directory)
            .output()
            .unwrap()
    };
    let output = invoke(&digest(&raw));
    assert!(output.status.success(), "{:?}", output.stderr);
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&output.stdout).unwrap(),
        serde_json::to_value(&report).unwrap()
    );
    let refused = invoke(&"0".repeat(64));
    assert!(!refused.status.success());
    assert!(refused.stdout.is_empty());
    std::fs::remove_file(directory.join(format!("{}.json", selected.periods[0].manifest_sha256)))
        .unwrap();
    let refused = invoke(&digest(&raw));
    assert!(!refused.status.success());
    assert!(refused.stdout.is_empty());
}
