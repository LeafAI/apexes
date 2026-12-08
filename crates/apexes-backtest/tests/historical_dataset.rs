use apexes_backtest::historical_dataset::{
    DatasetDefinition, DatasetManifest, DatasetStream, StreamKind, seal_dataset,
};
use apexes_backtest::{
    BacktestConfig, CostModel, FlatFeeSchedule, InMemoryMarketDataSource, ReplaySpeed, run_backtest,
};
use apexes_core::{AssetClass, Instrument, MarketEvent, MarketType, Side, Tick, TradeEvent, Venue};
use apexes_strategy::{OrderIntent, Strategy, StrategyContext};
use chrono::{NaiveDate, TimeZone, Utc};
use rust_decimal_macros::dec;
use std::{
    collections::HashMap,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
};

fn day(n: u32) -> NaiveDate {
    NaiveDate::from_ymd_opt(2026, 1, n).unwrap()
}

fn definition() -> DatasetDefinition {
    DatasetDefinition {
        dataset_id: "historical-fixture".into(),
        version: "v1".into(),
        source_id: "synthetic export, not exchange attestation".into(),
        start_day: day(1),
        end_day_exclusive: day(4),
        streams: [StreamKind::Trade, StreamKind::Tick]
            .into_iter()
            .map(|kind| DatasetStream {
                venue: Venue::Binance,
                symbol: "BTCUSDT".into(),
                kind,
            })
            .collect(),
    }
}

fn trade(n: u32, id: Option<&str>) -> MarketEvent {
    MarketEvent::Trade(TradeEvent {
        symbol: "BTCUSDT".into(),
        venue: Venue::Binance,
        price: dec!(100),
        quantity: dec!(1),
        side: Some(Side::Buy),
        trade_id: id.map(str::to_owned),
        timestamp: Utc.with_ymd_and_hms(2026, 1, n, 0, 0, 1).unwrap(),
    })
}

fn tick(n: u32) -> MarketEvent {
    MarketEvent::Tick(Tick {
        symbol: "BTCUSDT".into(),
        venue: Venue::Binance,
        bid_price: dec!(99),
        bid_size: dec!(1),
        ask_price: dec!(101),
        ask_size: dec!(2),
        timestamp: Utc.with_ymd_and_hms(2026, 1, n, 0, 0, 1).unwrap(),
    })
}

fn events() -> Vec<MarketEvent> {
    vec![trade(1, Some("one")), tick(1), trade(3, Some("two"))]
}

#[test]
fn seals_all_stream_days_and_preserves_empty_partition_evidence() {
    let manifest = seal_dataset(definition(), &events()).unwrap();
    assert_eq!(manifest.partitions.len(), 6);
    assert_eq!(manifest.partitions[0].event_count, 1);
    assert_eq!(manifest.partitions[1].day, day(2));
    assert_eq!(manifest.partitions[1].event_count, 0);
    assert_eq!(
        manifest.partitions[1].sha256,
        "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
    );
    let verified = manifest.verify(&events()).unwrap();
    assert_eq!(verified.event_count, 3);
    assert_eq!(verified.empty_partitions, 3);
    assert!(!verified.upstream_completeness_verified);
    assert_eq!(manifest, seal_dataset(definition(), &events()).unwrap());
    let roundtrip: DatasetManifest =
        serde_json::from_str(&serde_json::to_string(&manifest).unwrap()).unwrap();
    assert_eq!(roundtrip.verify(&events()).unwrap(), verified);
}

#[test]
fn rejects_missing_duplicate_or_substituted_partitions() {
    let original = seal_dataset(definition(), &events()).unwrap();
    let mut manifest = original.clone();
    manifest.partitions.remove(1);
    assert!(manifest.verify(&events()).is_err());
    let mut manifest = original.clone();
    manifest.partitions[1] = manifest.partitions[0].clone();
    assert!(manifest.verify(&events()).is_err());
    let mut manifest = original;
    manifest.partitions[1].day = day(4);
    assert!(manifest.verify(&events()).is_err());
}

#[test]
fn detects_truncation_insertions_and_payload_tampering() {
    let manifest = seal_dataset(definition(), &events()).unwrap();
    let mut changed = events();
    changed.pop();
    assert!(manifest.verify(&changed).unwrap_err().contains("partition"));
    let mut changed = events();
    changed.insert(2, trade(2, Some("unexpected")));
    assert!(manifest.verify(&changed).unwrap_err().contains("partition"));
    let mut changed = events();
    let MarketEvent::Trade(trade) = &mut changed[0] else {
        unreachable!()
    };
    trade.price = dec!(101);
    assert!(
        manifest
            .verify(&changed)
            .unwrap_err()
            .contains("digest mismatch")
    );
}

#[test]
fn detects_cross_stream_tie_reordering_without_sorting_away_evidence() {
    let manifest = seal_dataset(definition(), &events()).unwrap();
    let mut changed = events();
    changed.swap(0, 1);
    assert_eq!(
        seal_dataset(definition(), &changed).unwrap().partitions,
        manifest.partitions
    );
    assert!(
        manifest
            .verify(&changed)
            .unwrap_err()
            .contains("ordered replay digest")
    );
}

#[test]
fn refuses_out_of_scope_events_regressions_and_bad_definitions() {
    let mut changed = events();
    changed.push(trade(4, Some("outside")));
    assert!(seal_dataset(definition(), &changed).is_err());
    let mut changed = events();
    changed.swap(0, 2);
    assert!(seal_dataset(definition(), &changed).is_err());
    let mut changed = events();
    let MarketEvent::Trade(t) = &mut changed[0] else {
        unreachable!()
    };
    t.symbol = "ETHUSDT".into();
    assert!(seal_dataset(definition(), &changed).is_err());
    let mut def = definition();
    def.streams.push(def.streams[0].clone());
    assert!(seal_dataset(def, &events()).is_err());
    let mut def = definition();
    def.end_day_exclusive = def.start_day;
    assert!(seal_dataset(def, &events()).is_err());
}

#[test]
fn duplicate_identified_trades_fail_but_anonymous_records_are_not_deduplicated() {
    let mut changed = events();
    changed.push(trade(3, Some("one")));
    assert!(
        seal_dataset(definition(), &changed)
            .unwrap_err()
            .contains("duplicate identified trade")
    );
    let anonymous = vec![trade(1, None), trade(1, None)];
    let manifest = seal_dataset(definition(), &anonymous).unwrap();
    assert_eq!(manifest.verify(&anonymous).unwrap().event_count, 2);
}

#[test]
fn rejects_incompatible_schema_and_malformed_digest() {
    let mut manifest = seal_dataset(definition(), &events()).unwrap();
    manifest.schema_version = 2;
    assert!(manifest.verify(&events()).is_err());
    manifest.schema_version = 1;
    manifest.replay_sha256 = "0".repeat(63);
    assert!(manifest.verify(&events()).is_err());
}

struct CountEvents(Arc<AtomicUsize>);
impl Strategy for CountEvents {
    fn on_market_event(&mut self, _: &MarketEvent, _: &StrategyContext) -> Vec<OrderIntent> {
        self.0.fetch_add(1, Ordering::Relaxed);
        vec![]
    }
}

fn config() -> BacktestConfig {
    BacktestConfig {
        instruments: vec![
            Instrument::new(
                "BTCUSDT",
                MarketType::Crypto,
                Venue::Binance,
                AssetClass::Spot,
                Some("BTC".into()),
                Some("USDT".into()),
                dec!(0.01),
                dec!(0.001),
                dec!(1),
            )
            .unwrap(),
        ],
        date_range: day(1)..day(4),
        initial_balances: HashMap::from([("USDT".into(), dec!(1000))]),
        cost_model: CostModel {
            fee_schedule: Box::new(FlatFeeSchedule {
                maker_bps: dec!(0),
                taker_bps: dec!(0),
            }),
            funding_rate_bps: None,
        },
        speed: ReplaySpeed::AsFastAsPossible,
        queue_position_factor: dec!(0),
        risk_free_return: dec!(0),
        margin_tiers: HashMap::new(),
        market_condition_config: None,
        control: None,
    }
}

fn registry(manifest: DatasetManifest) -> apexes_core::registry::Registry {
    let registry = apexes_core::registry::Registry::new();
    registry
        .register::<DatasetManifest, ()>((), manifest)
        .unwrap();
    registry
}

#[tokio::test]
async fn verified_replay_records_manifest_in_report_and_legacy_is_unverified() {
    let manifest = seal_dataset(definition(), &events()).unwrap();
    let count = Arc::new(AtomicUsize::new(0));
    let report = run_backtest(
        config(),
        &registry(manifest.clone()),
        InMemoryMarketDataSource::new(events()),
        CountEvents(count.clone()),
    )
    .await
    .unwrap();
    assert_eq!(count.load(Ordering::Relaxed), 3);
    assert_eq!(report.historical_dataset.unwrap().manifest, manifest);
    let report = run_backtest(
        config(),
        &apexes_core::registry::Registry::new(),
        InMemoryMarketDataSource::new(events()),
        CountEvents(count),
    )
    .await
    .unwrap();
    assert!(report.historical_dataset.is_none());
    let mut legacy = serde_json::to_value(&report).unwrap();
    legacy.as_object_mut().unwrap().remove("historical_dataset");
    let legacy: apexes_backtest::BacktestReport = serde_json::from_value(legacy).unwrap();
    assert!(legacy.historical_dataset.is_none());
}

#[tokio::test]
async fn mismatched_manifest_or_scope_refuses_replay_before_strategy_runs() {
    let manifest = seal_dataset(definition(), &events()).unwrap();
    let count = Arc::new(AtomicUsize::new(0));
    let mut altered = events();
    altered.pop();
    let result = run_backtest(
        config(),
        &registry(manifest.clone()),
        InMemoryMarketDataSource::new(altered),
        CountEvents(count.clone()),
    )
    .await;
    assert!(
        result
            .unwrap_err()
            .to_string()
            .contains("historical dataset verification failed")
    );
    let mut bad_config = config();
    bad_config.date_range.end = day(3);
    let result = run_backtest(
        bad_config,
        &registry(manifest),
        InMemoryMarketDataSource::new(events()),
        CountEvents(count.clone()),
    )
    .await;
    assert!(result.unwrap_err().to_string().contains("dataset scope"));
    assert_eq!(count.load(Ordering::Relaxed), 0);
}

#[test]
fn selected_manifest_comparison_detects_real_tie_order_and_metadata_changes() {
    use apexes_backtest::historical_dataset::compare_selected_manifests;
    let baseline = seal_dataset(definition(), &events()).unwrap();
    let mut reordered = events();
    reordered.swap(0, 1);
    let mut candidate = seal_dataset(definition(), &reordered).unwrap();
    assert_eq!(candidate.partitions, baseline.partitions);
    candidate.verify(&reordered).unwrap();
    let compare = |a: &DatasetManifest, b: &DatasetManifest| {
        compare_selected_manifests(
            &a.encode_selected_manifest().unwrap(),
            &a.selected_manifest_sha256().unwrap(),
            &b.encode_selected_manifest().unwrap(),
            &b.selected_manifest_sha256().unwrap(),
        )
        .unwrap()
    };
    let result = compare(&baseline, &candidate);
    assert_eq!(result.partitions.unchanged_empty, 3);
    assert_eq!(result.partitions.unchanged_nonempty, 3);
    assert_eq!(result.partitions.changed(), 0);
    assert!(result.equal_partition_commitments_different_replay);
    assert!(!result.replay_equivalence_verified);
    candidate.definition.streams.reverse();
    candidate.partitions.reverse();
    let result = compare(&baseline, &candidate);
    assert!(result.stream_set_equal);
    assert!(!result.stream_order_equal);
    assert_eq!(result.partitions.changed(), 0);
    use apexes_backtest::source_identity::{IdentityContract, IdentityPolicy, StreamIdentity};
    candidate.identity_policy = Some(IdentityPolicy {
        schema_version: 1,
        source_id: candidate.definition.source_id.clone(),
        streams: candidate
            .definition
            .streams
            .iter()
            .cloned()
            .map(|stream| StreamIdentity {
                stream,
                contract: IdentityContract::Unavailable,
            })
            .collect(),
    });
    let result = compare(&baseline, &candidate);
    assert!(!result.identity_policy_equal);
    assert!(result.source_identity_equal);
    assert!(!result.event_bytes_verified);
    let observation =
        apexes_backtest::historical_dataset::seal_observation_dataset(definition(), &events())
            .unwrap();
    let result = compare(&baseline, &observation);
    assert!(!result.schema_equal);
    assert!(!result.replay_equivalence_verified);
}

#[test]
fn selected_manifest_comparison_cli_binds_both_inputs_and_refuses_substitution() {
    let dir = std::env::temp_dir().join(format!(
        "apexes-manifest-comparison-{}",
        uuid::Uuid::new_v4()
    ));
    std::fs::create_dir(&dir).unwrap();
    let baseline = seal_dataset(definition(), &events()).unwrap();
    let candidate = seal_dataset(definition(), &events()[..2]).unwrap();
    let before_path = dir.join("before.json");
    let after_path = dir.join("after.json");
    let before = baseline.encode_selected_manifest().unwrap();
    let after = candidate.encode_selected_manifest().unwrap();
    std::fs::write(&before_path, &before).unwrap();
    std::fs::write(&after_path, &after).unwrap();
    let before_sha = baseline.selected_manifest_sha256().unwrap();
    let after_sha = candidate.selected_manifest_sha256().unwrap();
    let run = |a: &str, b: &str| {
        std::process::Command::new(env!("CARGO_BIN_EXE_historical-manifest"))
            .arg("compare-selected")
            .arg(&before_path)
            .arg(a)
            .arg(&after_path)
            .arg(b)
            .output()
            .unwrap()
    };
    let result = run(&before_sha, &after_sha);
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    let receipt: serde_json::Value = serde_json::from_slice(&result.stdout).unwrap();
    assert_eq!(receipt["baseline_selected_sha256"], before_sha);
    assert_eq!(receipt["candidate_selected_sha256"], after_sha);
    assert_eq!(receipt["partitions"]["nonempty_to_empty"], 1);
    assert_eq!(receipt["baseline_declared_events"], 3);
    assert_eq!(receipt["candidate_declared_events"], 2);
    assert_eq!(receipt["event_bytes_verified"], false);
    assert_eq!(run(&before_sha, &after_sha).stdout, result.stdout);
    for (a, b) in [(&before_sha, &before_sha), (&after_sha, &after_sha)] {
        let refused = run(a, b);
        assert!(!refused.status.success());
        assert!(refused.stdout.is_empty());
    }
    assert_eq!(std::fs::read(&before_path).unwrap(), before);
    assert_eq!(std::fs::read(&after_path).unwrap(), after);
    #[cfg(unix)]
    {
        std::fs::remove_file(&after_path).unwrap();
        std::os::unix::fs::symlink(&before_path, &after_path).unwrap();
        let refused = run(&before_sha, &before_sha);
        assert!(!refused.status.success());
        assert!(refused.stdout.is_empty());
    }
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn cli_seals_and_verifies_local_export_without_modifying_it() {
    let dir = std::env::temp_dir().join(format!("apexes-historical-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir(&dir).unwrap();
    let definition_path = dir.join("definition.json");
    let events_path = dir.join("events.json");
    let manifest_path = dir.join("manifest.json");
    let original = serde_json::to_vec(&events()).unwrap();
    std::fs::write(&definition_path, serde_json::to_vec(&definition()).unwrap()).unwrap();
    std::fs::write(&events_path, &original).unwrap();
    let sealed = std::process::Command::new(env!("CARGO_BIN_EXE_historical-manifest"))
        .arg("seal")
        .arg(&definition_path)
        .arg(&events_path)
        .output()
        .unwrap();
    assert!(
        sealed.status.success(),
        "{}",
        String::from_utf8_lossy(&sealed.stderr)
    );
    std::fs::write(&manifest_path, &sealed.stdout).unwrap();
    let result = std::process::Command::new(env!("CARGO_BIN_EXE_historical-manifest"))
        .arg("verify")
        .arg(&manifest_path)
        .arg(&events_path)
        .output()
        .unwrap();
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    let output: serde_json::Value = serde_json::from_slice(&result.stdout).unwrap();
    assert_eq!(output["event_count"], 3);
    assert_eq!(output["upstream_completeness_verified"], false);
    assert_eq!(std::fs::read(events_path).unwrap(), original);
    std::fs::remove_dir_all(dir).unwrap();
}

use apexes_backtest::source_coverage::{
    CollectionWindow, SequenceContract, SequenceRange, SourceCoverage, StreamCoverage,
};

fn receipt(stream: &str, n: u32, count: u64, range: Option<(u64, u64)>) -> CollectionWindow {
    CollectionWindow {
        receipt_id: format!("{stream}-{n}"),
        start: day(n).and_hms_opt(0, 0, 0).unwrap().and_utc(),
        end_exclusive: day(n + 1).and_hms_opt(0, 0, 0).unwrap().and_utc(),
        complete: true,
        expected_count: count,
        sequence_range: range.map(|(first, last)| SequenceRange { first, last }),
    }
}

fn coverage_fixture() -> (DatasetManifest, Vec<MarketEvent>, SourceCoverage) {
    let events = vec![trade(1, Some("100")), tick(1), trade(3, Some("101"))];
    let manifest = seal_dataset(definition(), &events).unwrap();
    let d = &manifest.definition;
    let coverage = SourceCoverage {
        schema_version: 1,
        dataset_id: d.dataset_id.clone(),
        dataset_version: d.version.clone(),
        source_id: d.source_id.clone(),
        replay_sha256: manifest.replay_sha256.clone(),
        streams: vec![
            StreamCoverage {
                stream: d.streams[0].clone(),
                bar_interval: None,
                sequence_contract: SequenceContract::ContiguousTradeId,
                windows: vec![
                    receipt("trade", 1, 1, Some((100, 100))),
                    receipt("trade", 2, 0, None),
                    receipt("trade", 3, 1, Some((101, 101))),
                ],
            },
            StreamCoverage {
                stream: d.streams[1].clone(),
                bar_interval: None,
                sequence_contract: SequenceContract::Unavailable,
                windows: vec![
                    receipt("tick", 1, 1, None),
                    receipt("tick", 2, 0, None),
                    receipt("tick", 3, 0, None),
                ],
            },
        ],
    };
    (manifest, events, coverage)
}

#[test]
fn explicit_empty_windows_and_contiguous_ids_across_days_are_reconciled() {
    let (manifest, events, coverage) = coverage_fixture();
    let verified = coverage.verify_dataset(&manifest, &events).unwrap();
    let report = verified.source_coverage.unwrap();
    assert_eq!(
        (
            report.windows_verified,
            report.empty_windows,
            report.sequence_checked_streams,
            report.sequence_unavailable_streams
        ),
        (6, 3, 1, 1)
    );
    assert!(!report.independently_attested);
    assert!(!verified.upstream_completeness_verified);
    assert_eq!(report.evidence, coverage);
}

#[test]
fn missing_failed_overlapping_and_duplicate_receipts_are_refused() {
    let (manifest, events, coverage) = coverage_fixture();
    let mut c = coverage.clone();
    c.streams[0].windows.remove(1);
    assert!(c.verify(&manifest, &events).is_err());
    let mut c = coverage.clone();
    c.streams[0].windows[1].complete = false;
    assert!(c.verify(&manifest, &events).is_err());
    let mut c = coverage.clone();
    c.streams[0].windows[1].start -= chrono::TimeDelta::seconds(1);
    assert!(c.verify(&manifest, &events).is_err());
    let mut c = coverage.clone();
    c.streams[1].windows[0].receipt_id = c.streams[0].windows[0].receipt_id.clone();
    assert!(c.verify(&manifest, &events).is_err());
    let mut c = coverage;
    c.streams[0].windows.pop();
    assert!(c.verify(&manifest, &events).is_err());
}

#[test]
fn collection_counts_detect_omission_even_when_resealed_manifest_matches() {
    let (_, mut events, mut coverage) = coverage_fixture();
    events.pop();
    let manifest = seal_dataset(definition(), &events).unwrap();
    coverage.replay_sha256 = manifest.replay_sha256.clone();
    assert!(
        coverage
            .verify(&manifest, &events)
            .unwrap_err()
            .contains("count mismatch")
    );
    coverage.streams[0].windows[2].expected_count = 0;
    coverage.streams[0].windows[2].sequence_range = None;
    assert!(coverage.verify(&manifest, &events).is_ok()); // claims cannot authenticate themselves
}

#[test]
fn rejects_sequence_gaps_between_windows_and_within_window() {
    let (manifest, events, coverage) = coverage_fixture();
    let mut c = coverage.clone();
    c.streams[0].windows[2].sequence_range = Some(SequenceRange {
        first: 102,
        last: 102,
    });
    assert!(
        c.verify(&manifest, &events)
            .unwrap_err()
            .contains("gap or overlap")
    );
    let (_, mut events, mut c) = coverage_fixture();
    events.insert(1, trade(1, Some("102")));
    let manifest = seal_dataset(definition(), &events).unwrap();
    c.replay_sha256 = manifest.replay_sha256.clone();
    c.streams[0].windows[0].expected_count = 2;
    c.streams[0].windows[0].sequence_range = Some(SequenceRange {
        first: 100,
        last: 101,
    });
    c.streams[0].windows[2].sequence_range = Some(SequenceRange {
        first: 102,
        last: 102,
    });
    // The source receipts expect 100,101,102; the sealed tape contains 100,102,101.
    assert!(
        c.verify(&manifest, &events)
            .unwrap_err()
            .contains("sequence mismatch")
    );
}

#[test]
fn refuses_wrong_identity_missing_stream_and_invalid_sequence_contract() {
    let (manifest, events, coverage) = coverage_fixture();
    let mut c = coverage.clone();
    c.dataset_version = "v2".into();
    assert!(c.verify(&manifest, &events).is_err());
    let mut c = coverage.clone();
    c.streams.pop();
    assert!(c.verify(&manifest, &events).is_err());
    let mut c = coverage.clone();
    c.streams[0].sequence_contract = SequenceContract::ContiguousDepthUpdate;
    assert!(c.verify(&manifest, &events).is_err());
    let mut c = coverage;
    c.streams[0].windows[0].sequence_range = Some(SequenceRange {
        first: 0,
        last: u64::MAX,
    });
    assert!(c.verify(&manifest, &events).is_err());
}

#[test]
fn depth_sequence_contract_refuses_invalidation_and_missing_sequence() {
    let mut d = definition();
    d.streams.truncate(1);
    d.streams[0].kind = StreamKind::Depth;
    let depth = |sequence| {
        MarketEvent::Depth(apexes_core::DepthUpdate {
            source: None,
            asset_class: None,
            symbol: "BTCUSDT".into(),
            venue: Venue::Binance,
            bids: vec![apexes_core::PriceLevel {
                price: dec!(99),
                quantity: dec!(1),
            }],
            asks: vec![apexes_core::PriceLevel {
                price: dec!(101),
                quantity: dec!(1),
            }],
            sequence,
            source_range: None,
            is_snapshot: true,
            timestamp: day(1).and_hms_opt(0, 0, 1).unwrap().and_utc(),
        })
    };
    let mut events = vec![depth(Some(10))];
    let m = seal_dataset(d.clone(), &events).unwrap();
    let mut c = SourceCoverage {
        schema_version: 1,
        dataset_id: d.dataset_id.clone(),
        dataset_version: d.version.clone(),
        source_id: d.source_id.clone(),
        replay_sha256: m.replay_sha256.clone(),
        streams: vec![StreamCoverage {
            stream: d.streams[0].clone(),
            bar_interval: None,
            sequence_contract: SequenceContract::ContiguousDepthUpdate,
            windows: vec![
                receipt("depth", 1, 1, Some((10, 10))),
                receipt("depth", 2, 0, None),
                receipt("depth", 3, 0, None),
            ],
        }],
    };
    assert!(c.verify(&m, &events).is_ok());
    events[0] = depth(None);
    let m = seal_dataset(d.clone(), &events).unwrap();
    c.replay_sha256 = m.replay_sha256.clone();
    assert!(
        c.verify(&m, &events)
            .unwrap_err()
            .contains("missing depth sequence")
    );
    if let MarketEvent::Depth(update) = &mut events[0] {
        update.bids.clear();
        update.asks.clear();
    }
    let m = seal_dataset(d, &events).unwrap();
    c.replay_sha256 = m.replay_sha256.clone();
    assert!(c.verify(&m, &events).unwrap_err().contains("invalidation"));
}

#[tokio::test]
async fn coverage_is_enforced_before_strategy_and_recorded_on_success() {
    let (manifest, events, coverage) = coverage_fixture();
    let count = Arc::new(AtomicUsize::new(0));
    let reg = registry(manifest.clone());
    reg.register::<SourceCoverage, ()>((), coverage.clone())
        .unwrap();
    let report = run_backtest(
        config(),
        &reg,
        InMemoryMarketDataSource::new(events.clone()),
        CountEvents(count.clone()),
    )
    .await
    .unwrap();
    assert_eq!(
        report
            .historical_dataset
            .unwrap()
            .source_coverage
            .unwrap()
            .evidence,
        coverage
    );
    assert_eq!(count.load(Ordering::Relaxed), 3);
    count.store(0, Ordering::Relaxed);
    let mut c = coverage.clone();
    c.streams[0].windows[1].complete = false;
    let reg = registry(manifest);
    reg.register::<SourceCoverage, ()>((), c).unwrap();
    assert!(
        run_backtest(
            config(),
            &reg,
            InMemoryMarketDataSource::new(events.clone()),
            CountEvents(count.clone())
        )
        .await
        .is_err()
    );
    let reg = apexes_core::registry::Registry::new();
    reg.register::<SourceCoverage, ()>((), coverage).unwrap();
    assert!(
        run_backtest(
            config(),
            &reg,
            InMemoryMarketDataSource::new(events),
            CountEvents(count.clone())
        )
        .await
        .is_err()
    );
    assert_eq!(count.load(Ordering::Relaxed), 0);
}

#[test]
fn cli_verifies_coverage_and_rejects_failed_receipts() {
    let (manifest, events, mut coverage) = coverage_fixture();
    let dir = std::env::temp_dir().join(format!("apexes-coverage-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir(&dir).unwrap();
    let manifest_path = dir.join("manifest.json");
    let events_path = dir.join("events.json");
    let coverage_path = dir.join("coverage.json");
    std::fs::write(&manifest_path, serde_json::to_vec(&manifest).unwrap()).unwrap();
    std::fs::write(&events_path, serde_json::to_vec(&events).unwrap()).unwrap();
    std::fs::write(&coverage_path, serde_json::to_vec(&coverage).unwrap()).unwrap();
    let verify = || {
        std::process::Command::new(env!("CARGO_BIN_EXE_historical-manifest"))
            .arg("verify-coverage")
            .arg(&manifest_path)
            .arg(&events_path)
            .arg(&coverage_path)
            .output()
            .unwrap()
    };
    let output = verify();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let actual: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(
        actual,
        serde_json::to_value(coverage.verify_dataset(&manifest, &events).unwrap()).unwrap()
    );
    coverage.streams[0].windows[1].complete = false;
    std::fs::write(&coverage_path, serde_json::to_vec(&coverage).unwrap()).unwrap();
    let output = verify();
    assert!(!output.status.success());
    assert!(output.stdout.is_empty());
    std::fs::remove_dir_all(dir).unwrap();
}

use apexes_backtest::source_identity::{
    IdentityContract, IdentityPolicy, StreamIdentity, normalize_dataset,
};

fn identity_policy(d: &DatasetDefinition, contracts: &[IdentityContract]) -> IdentityPolicy {
    assert_eq!(d.streams.len(), contracts.len());
    IdentityPolicy {
        schema_version: 1,
        source_id: d.source_id.clone(),
        streams: d
            .streams
            .iter()
            .cloned()
            .zip(contracts.iter().copied())
            .map(|(stream, contract)| StreamIdentity { stream, contract })
            .collect(),
    }
}

#[test]
fn identified_retransmission_removed_but_anonymous_quote_repeats_preserved() {
    let d = definition();
    let p = identity_policy(
        &d,
        &[
            IdentityContract::OpaqueTradeId,
            IdentityContract::Unavailable,
        ],
    );
    let input = vec![
        trade(1, Some("a")),
        tick(1),
        trade(1, Some("a")),
        tick(1),
        trade(3, Some("b")),
    ];
    let result = normalize_dataset(d.clone(), p.clone(), &input).unwrap();
    assert_eq!(
        result.events,
        vec![
            input[0].clone(),
            input[1].clone(),
            input[3].clone(),
            input[4].clone()
        ]
    );
    assert_eq!(
        result.deduplication.streams[0].identical_duplicates_removed,
        1
    );
    assert_eq!(result.deduplication.streams[1].unidentified_retained, 2);
    assert_ne!(
        result.deduplication.input_sha256,
        result.deduplication.output_sha256
    );
    assert_eq!(result.manifest.identity_policy, Some(p.clone()));
    assert_eq!(
        result.manifest.verify(&result.events).unwrap().event_count,
        4
    );
    let twice = normalize_dataset(d, p, &result.events).unwrap();
    assert_eq!(twice.events, result.events);
    assert_eq!(twice.manifest, result.manifest);
    assert_eq!(
        twice.deduplication.input_sha256,
        twice.deduplication.output_sha256
    );
}

#[test]
fn conflicting_trade_payload_and_missing_explicit_id_fail_closed() {
    let d = definition();
    let p = identity_policy(
        &d,
        &[
            IdentityContract::OpaqueTradeId,
            IdentityContract::Unavailable,
        ],
    );
    let mut conflicting = trade(1, Some("a"));
    if let MarketEvent::Trade(t) = &mut conflicting {
        t.quantity = dec!(2);
    }
    assert!(
        normalize_dataset(d.clone(), p.clone(), &[trade(1, Some("a")), conflicting])
            .unwrap_err()
            .contains("conflicting payload")
    );
    assert!(
        normalize_dataset(d, p, &[trade(1, None)])
            .unwrap_err()
            .contains("missing opaque")
    );
}

#[test]
fn numeric_trade_alias_is_conflict_and_opaque_ids_stay_distinct() {
    let d = definition();
    let input = vec![trade(1, Some("01")), trade(1, Some("1"))];
    let p = identity_policy(
        &d,
        &[
            IdentityContract::NumericTradeId,
            IdentityContract::Unavailable,
        ],
    );
    assert!(
        normalize_dataset(d.clone(), p.clone(), &input)
            .unwrap_err()
            .contains("conflicting payload")
    );
    assert!(normalize_dataset(d.clone(), p, &[trade(1, Some("not numeric"))]).is_err());
    let p = identity_policy(
        &d,
        &[
            IdentityContract::OpaqueTradeId,
            IdentityContract::Unavailable,
        ],
    );
    assert_eq!(normalize_dataset(d, p, &input).unwrap().events.len(), 2);
}

#[test]
fn depth_increment_duplicates_removed_without_discarding_snapshots_or_invalidations() {
    let mut d = definition();
    d.streams.truncate(1);
    d.streams[0].kind = StreamKind::Depth;
    let p = identity_policy(&d, &[IdentityContract::DepthIncrementSequence]);
    let depth = |snapshot, sequence| {
        MarketEvent::Depth(apexes_core::DepthUpdate {
            source: None,
            asset_class: None,
            symbol: "BTCUSDT".into(),
            venue: Venue::Binance,
            bids: vec![apexes_core::PriceLevel {
                price: dec!(99),
                quantity: dec!(1),
            }],
            asks: vec![apexes_core::PriceLevel {
                price: dec!(101),
                quantity: dec!(1),
            }],
            sequence,
            source_range: None,
            is_snapshot: snapshot,
            timestamp: day(1).and_hms_opt(0, 0, 1).unwrap().and_utc(),
        })
    };
    let mut invalidation = depth(true, None);
    if let MarketEvent::Depth(x) = &mut invalidation {
        x.bids.clear();
        x.asks.clear();
    }
    let increment = depth(false, Some(9));
    let snapshot = depth(true, Some(9));
    let input = vec![
        snapshot.clone(),
        increment.clone(),
        increment.clone(),
        snapshot,
        invalidation.clone(),
        invalidation,
    ];
    let result = normalize_dataset(d.clone(), p.clone(), &input).unwrap();
    assert_eq!(result.events.len(), 5);
    assert_eq!(result.deduplication.streams[0].unidentified_retained, 4);
    assert_eq!(
        result.deduplication.streams[0].identical_duplicates_removed,
        1
    );
    assert!(normalize_dataset(d, p, &[depth(false, None)]).is_err());
}

#[test]
fn final_bars_are_keyed_by_interval_and_open_time_and_conflicts_refused() {
    let mut d = definition();
    d.streams.truncate(1);
    d.streams[0].kind = StreamKind::Bar;
    let p = identity_policy(&d, &[IdentityContract::FinalBar]);
    let start = day(1).and_hms_opt(0, 0, 0).unwrap().and_utc();
    let bar = |interval, minutes| {
        MarketEvent::Bar(apexes_core::Bar {
            symbol: "BTCUSDT".into(),
            venue: Venue::Binance,
            open: dec!(100),
            high: dec!(101),
            low: dec!(99),
            close: dec!(100),
            volume: dec!(5),
            interval,
            open_time: start,
            close_time: start + chrono::TimeDelta::minutes(minutes),
        })
    };
    let one = bar(apexes_core::BarInterval::OneMinute, 1);
    let five = bar(apexes_core::BarInterval::FiveMinutes, 5);
    let result = normalize_dataset(
        d.clone(),
        p.clone(),
        &[one.clone(), five.clone(), one.clone()],
    )
    .unwrap();
    assert_eq!(result.events, vec![one.clone(), five]);
    let mut changed = one.clone();
    if let MarketEvent::Bar(b) = &mut changed {
        b.volume = dec!(6);
    }
    assert!(normalize_dataset(d, p, &[one, changed]).is_err());
}

#[test]
fn timestamp_identity_requires_explicit_contract_and_refuses_conflicts() {
    let d = definition();
    let p = identity_policy(
        &d,
        &[
            IdentityContract::OpaqueTradeId,
            IdentityContract::UniqueTimestamp,
        ],
    );
    let input = vec![tick(1), tick(1)];
    let result = normalize_dataset(d.clone(), p.clone(), &input).unwrap();
    assert_eq!(result.events.len(), 1);
    let mut changed = tick(1);
    if let MarketEvent::Tick(t) = &mut changed {
        t.bid_size = dec!(2);
    }
    assert!(normalize_dataset(d, p, &[tick(1), changed]).is_err());
}

#[test]
fn source_identity_policy_rejects_bad_scope_and_contract() {
    let d = definition();
    let p = identity_policy(
        &d,
        &[
            IdentityContract::OpaqueTradeId,
            IdentityContract::Unavailable,
        ],
    );
    let mut bad = p.clone();
    bad.source_id = "other".into();
    assert!(normalize_dataset(d.clone(), bad, &[]).is_err());
    let mut bad = p.clone();
    bad.streams[0].contract = IdentityContract::FinalBar;
    assert!(normalize_dataset(d.clone(), bad, &[]).is_err());
    let mut bad = p.clone();
    bad.streams[1] = bad.streams[0].clone();
    assert!(normalize_dataset(d.clone(), bad, &[]).is_err());
    assert!(
        normalize_dataset(
            d.clone(),
            p.clone(),
            &[trade(3, Some("b")), trade(1, Some("a"))]
        )
        .is_err()
    );
    assert!(normalize_dataset(d, p, &[trade(4, Some("a"))]).is_err());
}

#[test]
fn manifest_policy_refuses_duplicate_identities_even_if_content_hash_matches() {
    let d = definition();
    let p = identity_policy(
        &d,
        &[
            IdentityContract::OpaqueTradeId,
            IdentityContract::UniqueTimestamp,
        ],
    );
    let events = vec![tick(1), tick(1)];
    let mut manifest = seal_dataset(d, &events).unwrap();
    manifest.identity_policy = Some(p);
    assert!(
        manifest
            .verify(&events)
            .unwrap_err()
            .contains("duplicate source identities")
    );
}

#[test]
fn cli_normalizes_without_mutating_input_and_refuses_conflicts() {
    let d = definition();
    let p = identity_policy(
        &d,
        &[
            IdentityContract::OpaqueTradeId,
            IdentityContract::Unavailable,
        ],
    );
    let dir = std::env::temp_dir().join(format!("apexes-dedup-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir(&dir).unwrap();
    let def_path = dir.join("definition.json");
    let events_path = dir.join("events.json");
    let policy_path = dir.join("policy.json");
    std::fs::write(&def_path, serde_json::to_vec(&d).unwrap()).unwrap();
    std::fs::write(&policy_path, serde_json::to_vec(&p).unwrap()).unwrap();
    let input = vec![trade(1, Some("a")), trade(1, Some("a"))];
    let raw = serde_json::to_vec(&input).unwrap();
    std::fs::write(&events_path, &raw).unwrap();
    let run = || {
        std::process::Command::new(env!("CARGO_BIN_EXE_historical-manifest"))
            .arg("normalize")
            .arg(&def_path)
            .arg(&events_path)
            .arg(&policy_path)
            .output()
            .unwrap()
    };
    let output = run();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&output.stdout).unwrap(),
        serde_json::to_value(normalize_dataset(d, p, &input).unwrap()).unwrap()
    );
    assert_eq!(std::fs::read(&events_path).unwrap(), raw);
    std::fs::write(&events_path, serde_json::to_vec(&[trade(1, None)]).unwrap()).unwrap();
    let output = run();
    assert!(!output.status.success());
    assert!(output.stdout.is_empty());
    std::fs::remove_dir_all(dir).unwrap();
}

use apexes_backtest::depth_ranges::{
    DepthRange, DepthRangeEvidence, DepthStreamRanges, RangeContract,
};

fn range_fixture(
    contract: RangeContract,
) -> (DatasetManifest, Vec<MarketEvent>, DepthRangeEvidence) {
    let mut d = definition();
    d.streams[0].kind = StreamKind::Depth;
    let depth = |seq, snapshot, ms| {
        MarketEvent::Depth(apexes_core::DepthUpdate {
            source: None,
            asset_class: None,
            symbol: "BTCUSDT".into(),
            venue: Venue::Binance,
            bids: vec![apexes_core::PriceLevel {
                price: dec!(99),
                quantity: dec!(2),
            }],
            asks: vec![apexes_core::PriceLevel {
                price: dec!(101),
                quantity: dec!(2),
            }],
            sequence: Some(seq),
            source_range: None,
            is_snapshot: snapshot,
            timestamp: day(1).and_hms_opt(0, 0, 0).unwrap().and_utc()
                + chrono::TimeDelta::milliseconds(ms),
        })
    };
    let events = vec![
        depth(100, true, 0),
        depth(103, false, 500),
        tick(1),
        depth(110, false, 1500),
    ];
    let manifest = seal_dataset(d, &events).unwrap();
    let (first, second) = match contract {
        RangeContract::InclusiveNext => ((99, None), (104, None)),
        RangeContract::PreviousFinal => ((99, Some(98)), (108, Some(103))),
    };
    let ranges = DepthRangeEvidence {
        schema_version: 1,
        dataset_id: manifest.definition.dataset_id.clone(),
        dataset_version: manifest.definition.version.clone(),
        source_id: manifest.definition.source_id.clone(),
        replay_sha256: manifest.replay_sha256.clone(),
        streams: vec![DepthStreamRanges {
            stream: manifest.definition.streams[0].clone(),
            contract,
            increments: vec![
                DepthRange {
                    event_index: 1,
                    first: first.0,
                    last: 103,
                    previous_final: first.1,
                },
                DepthRange {
                    event_index: 3,
                    first: second.0,
                    last: 110,
                    previous_final: second.1,
                },
            ],
        }],
    };
    (manifest, events, ranges)
}

#[test]
fn ranges_accept_overlapping_and_batched_updates_with_explicit_contracts() {
    for contract in [RangeContract::InclusiveNext, RangeContract::PreviousFinal] {
        let (manifest, events, ranges) = range_fixture(contract);
        let verified = ranges.verify_dataset(&manifest, &events).unwrap();
        let report = verified.depth_ranges.unwrap();
        assert_eq!(
            (
                report.streams_verified,
                report.snapshots_verified,
                report.increments_verified
            ),
            (1, 1, 2)
        );
        assert!(!report.independently_attested);
        assert!(!verified.upstream_completeness_verified);
        assert_eq!(report.evidence, ranges);
    }
}

#[test]
fn ranges_refuse_initial_bridge_gap_and_later_gap() {
    let (manifest, events, mut ranges) = range_fixture(RangeContract::InclusiveNext);
    ranges.streams[0].increments[0].first = 102;
    assert!(
        ranges
            .verify_dataset(&manifest, &events)
            .unwrap_err()
            .contains("range gap")
    );
    let (manifest, events, mut ranges) = range_fixture(RangeContract::InclusiveNext);
    ranges.streams[0].increments[1].first = 105;
    assert!(
        ranges
            .verify_dataset(&manifest, &events)
            .unwrap_err()
            .contains("range gap")
    );
}

#[test]
fn previous_final_requires_initial_bridge_and_exact_previous_link() {
    let (manifest, events, mut ranges) = range_fixture(RangeContract::PreviousFinal);
    ranges.streams[0].increments[0].first = 101;
    assert!(
        ranges
            .verify_dataset(&manifest, &events)
            .unwrap_err()
            .contains("bridge snapshot")
    );
    let (manifest, events, mut ranges) = range_fixture(RangeContract::PreviousFinal);
    ranges.streams[0].increments[1].previous_final = Some(102);
    assert!(
        ranges
            .verify_dataset(&manifest, &events)
            .unwrap_err()
            .contains("link mismatch")
    );
    ranges.streams[0].increments[1].previous_final = None;
    assert!(
        ranges
            .verify_dataset(&manifest, &events)
            .unwrap_err()
            .contains("missing previous-final")
    );
}

#[test]
fn ranges_require_exact_event_binding_and_complete_metadata() {
    let (manifest, events, ranges) = range_fixture(RangeContract::InclusiveNext);
    let mut bad = ranges.clone();
    bad.streams[0].increments[1].event_index = 2;
    assert!(bad.verify_dataset(&manifest, &events).is_err());
    let mut bad = ranges.clone();
    bad.streams[0].increments[0].last = 102;
    assert!(bad.verify_dataset(&manifest, &events).is_err());
    let mut bad = ranges.clone();
    bad.streams[0].increments.pop();
    assert!(bad.verify_dataset(&manifest, &events).is_err());
    let mut bad = ranges.clone();
    let extra = bad.streams[0].increments[0].clone();
    bad.streams[0].increments.push(extra);
    assert!(bad.verify_dataset(&manifest, &events).is_err());
    let mut bad = ranges.clone();
    bad.replay_sha256 = "0".repeat(64);
    assert!(bad.verify_dataset(&manifest, &events).is_err());
    let mut bad = ranges;
    bad.streams.clear();
    assert!(bad.verify_dataset(&manifest, &events).is_err());
}

#[test]
fn ranges_refuse_snapshot_jumps_and_invalidation_even_with_resealed_input() {
    let (manifest, mut events, mut ranges) = range_fixture(RangeContract::InclusiveNext);
    if let MarketEvent::Depth(d) = &mut events[3] {
        d.is_snapshot = true;
    }
    let m = seal_dataset(manifest.definition.clone(), &events).unwrap();
    ranges.replay_sha256 = m.replay_sha256.clone();
    ranges.streams[0].increments.pop();
    assert!(
        ranges
            .verify_dataset(&m, &events)
            .unwrap_err()
            .contains("snapshot jumps")
    );
    if let MarketEvent::Depth(d) = &mut events[3] {
        d.sequence = None;
        d.bids.clear();
        d.asks.clear();
    }
    let m = seal_dataset(manifest.definition, &events).unwrap();
    ranges.replay_sha256 = m.replay_sha256.clone();
    assert!(
        ranges
            .verify_dataset(&m, &events)
            .unwrap_err()
            .contains("invalidation")
    );
}

#[test]
fn repeated_same_id_snapshot_cannot_reset_previous_final_chain() {
    let (manifest, mut events, mut ranges) = range_fixture(RangeContract::PreviousFinal);
    let mut snap = events[1].clone();
    if let MarketEvent::Depth(d) = &mut snap {
        d.is_snapshot = true;
    }
    events.insert(2, snap);
    let m = seal_dataset(manifest.definition, &events).unwrap();
    ranges.replay_sha256 = m.replay_sha256.clone();
    ranges.streams[0].increments[1].event_index = 4;
    assert!(ranges.verify_dataset(&m, &events).is_ok());
    ranges.streams[0].increments[1].first = 102;
    ranges.streams[0].increments[1].previous_final = Some(102);
    assert!(
        ranges
            .verify_dataset(&m, &events)
            .unwrap_err()
            .contains("link mismatch")
    );
}

struct BuyOnTick;
impl Strategy for BuyOnTick {
    fn on_market_event(&mut self, event: &MarketEvent, _: &StrategyContext) -> Vec<OrderIntent> {
        if !matches!(event, MarketEvent::Tick(_)) {
            return vec![];
        }
        vec![OrderIntent {
            reduce_only: false,
            symbol: "BTCUSDT".into(),
            venue: Venue::Binance,
            asset_class: AssetClass::Spot,
            side: Side::Buy,
            order_type: apexes_core::OrderType::Market,
            quantity: dec!(1),
            price: None,
            stop_price: None,
            execution_algo: None,
            routing: apexes_strategy::OrderRouting::Fixed,
            leverage: None,
            margin_mode: None,
        }]
    }
}

#[tokio::test]
async fn verified_ranges_enable_strict_replay_without_weakening_freshness() {
    use apexes_backtest::{DepthSequence, SimulatedDepthPolicy};
    let (manifest, events, ranges) = range_fixture(RangeContract::InclusiveNext);
    let reg = registry(manifest.clone());
    reg.register::<DepthRangeEvidence, ()>((), ranges.clone())
        .unwrap();
    reg.register::<SimulatedDepthPolicy, ()>(
        (),
        SimulatedDepthPolicy {
            max_age_ms: 1000,
            sequence: DepthSequence::Contiguous,
        },
    )
    .unwrap();
    let report = run_backtest(
        config(),
        &reg,
        InMemoryMarketDataSource::new(events.clone()),
        BuyOnTick,
    )
    .await
    .unwrap();
    assert_eq!(report.trades.len(), 1);
    assert_eq!(report.trades[0].price, dec!(101));
    assert_eq!(
        report.simulated_depth.unwrap().sequence,
        DepthSequence::VerifiedRanges
    );
    assert!(report.historical_dataset.unwrap().depth_ranges.is_some());
    let reg = registry(manifest.clone());
    reg.register::<SimulatedDepthPolicy, ()>(
        (),
        SimulatedDepthPolicy {
            max_age_ms: 1000,
            sequence: DepthSequence::Contiguous,
        },
    )
    .unwrap();
    let report = run_backtest(
        config(),
        &reg,
        InMemoryMarketDataSource::new(events.clone()),
        BuyOnTick,
    )
    .await
    .unwrap();
    assert!(report.trades.is_empty());
    let reg = registry(manifest);
    reg.register::<DepthRangeEvidence, ()>((), ranges).unwrap();
    reg.register::<SimulatedDepthPolicy, ()>(
        (),
        SimulatedDepthPolicy {
            max_age_ms: 100,
            sequence: DepthSequence::Contiguous,
        },
    )
    .unwrap();
    let report = run_backtest(
        config(),
        &reg,
        InMemoryMarketDataSource::new(events),
        BuyOnTick,
    )
    .await
    .unwrap();
    assert!(report.trades.is_empty());
}

#[tokio::test]
async fn range_verification_failure_or_direct_mode_selection_prevents_strategy_execution() {
    use apexes_backtest::{DepthSequence, SimulatedDepthPolicy};
    let (manifest, events, mut ranges) = range_fixture(RangeContract::InclusiveNext);
    ranges.streams[0].increments[1].first = 105;
    let count = Arc::new(AtomicUsize::new(0));
    let reg = registry(manifest.clone());
    reg.register::<DepthRangeEvidence, ()>((), ranges.clone())
        .unwrap();
    assert!(
        run_backtest(
            config(),
            &reg,
            InMemoryMarketDataSource::new(events.clone()),
            CountEvents(count.clone())
        )
        .await
        .is_err()
    );
    let reg = apexes_core::registry::Registry::new();
    reg.register::<DepthRangeEvidence, ()>((), ranges).unwrap();
    assert!(
        run_backtest(
            config(),
            &reg,
            InMemoryMarketDataSource::new(events.clone()),
            CountEvents(count.clone())
        )
        .await
        .is_err()
    );
    let reg = registry(manifest);
    reg.register::<SimulatedDepthPolicy, ()>(
        (),
        SimulatedDepthPolicy {
            max_age_ms: 1000,
            sequence: DepthSequence::VerifiedRanges,
        },
    )
    .unwrap();
    assert!(
        run_backtest(
            config(),
            &reg,
            InMemoryMarketDataSource::new(events),
            CountEvents(count.clone())
        )
        .await
        .is_err()
    );
    assert_eq!(count.load(Ordering::Relaxed), 0);
}

#[test]
fn cli_verifies_range_evidence_without_modifying_input() {
    let (manifest, events, mut ranges) = range_fixture(RangeContract::InclusiveNext);
    let dir = std::env::temp_dir().join(format!("apexes-ranges-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir(&dir).unwrap();
    let mp = dir.join("manifest.json");
    let ep = dir.join("events.json");
    let rp = dir.join("ranges.json");
    let raw = serde_json::to_vec(&events).unwrap();
    std::fs::write(&mp, serde_json::to_vec(&manifest).unwrap()).unwrap();
    std::fs::write(&ep, &raw).unwrap();
    std::fs::write(&rp, serde_json::to_vec(&ranges).unwrap()).unwrap();
    let verify = || {
        std::process::Command::new(env!("CARGO_BIN_EXE_historical-manifest"))
            .arg("verify-ranges")
            .arg(&mp)
            .arg(&ep)
            .arg(&rp)
            .output()
            .unwrap()
    };
    let output = verify();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&output.stdout).unwrap(),
        serde_json::to_value(ranges.verify_dataset(&manifest, &events).unwrap()).unwrap()
    );
    ranges.streams[0].increments[1].first = 105;
    std::fs::write(&rp, serde_json::to_vec(&ranges).unwrap()).unwrap();
    let output = verify();
    assert!(!output.status.success());
    assert!(output.stdout.is_empty());
    assert_eq!(std::fs::read(ep).unwrap(), raw);
    std::fs::remove_dir_all(dir).unwrap();
}

fn native_fixture(
    contract: RangeContract,
) -> (
    DatasetManifest,
    Vec<MarketEvent>,
    Vec<apexes_backtest::depth_ranges::NativeRangeContract>,
) {
    let (manifest, mut events, ranges) = range_fixture(contract);
    for r in &ranges.streams[0].increments {
        let MarketEvent::Depth(d) = &mut events[r.event_index] else {
            unreachable!()
        };
        d.source_range = Some(apexes_core::DepthSourceRange {
            first: r.first,
            last: r.last,
            previous_final: r.previous_final,
        });
    }
    let manifest = seal_dataset(manifest.definition, &events).unwrap();
    let contracts = vec![apexes_backtest::depth_ranges::NativeRangeContract {
        stream: manifest.definition.streams[0].clone(),
        contract,
    }];
    (manifest, events, contracts)
}

#[test]
fn builds_verified_range_evidence_from_native_endpoints() {
    use apexes_backtest::depth_ranges::build_native_evidence;
    for contract in [RangeContract::InclusiveNext, RangeContract::PreviousFinal] {
        let (m, events, contracts) = native_fixture(contract);
        let evidence = build_native_evidence(&m, &events, &contracts).unwrap();
        assert_eq!(evidence.streams[0].increments[0].event_index, 1);
        assert_eq!(evidence.streams[0].increments[1].event_index, 3);
        assert_eq!(
            evidence
                .verify_dataset(&m, &events)
                .unwrap()
                .depth_ranges
                .unwrap()
                .increments_verified,
            2
        );
        assert_eq!(
            build_native_evidence(&m, &events, &contracts).unwrap(),
            evidence
        );
    }
}

#[test]
fn native_metadata_is_hash_bound_and_sidecars_cannot_disagree() {
    use apexes_backtest::depth_ranges::build_native_evidence;
    let (m, mut events, contracts) = native_fixture(RangeContract::InclusiveNext);
    let mut evidence = build_native_evidence(&m, &events, &contracts).unwrap();
    evidence.streams[0].increments[0].first -= 1;
    assert!(
        evidence
            .verify_dataset(&m, &events)
            .unwrap_err()
            .contains("sidecar differs")
    );
    let MarketEvent::Depth(d) = &mut events[1] else {
        unreachable!()
    };
    d.source_range.as_mut().unwrap().first -= 1;
    assert!(m.verify(&events).is_err());
}

#[test]
fn native_builder_refuses_missing_endpoints_and_manifest_refuses_invalid_range() {
    use apexes_backtest::depth_ranges::build_native_evidence;
    let (m, mut events, contracts) = native_fixture(RangeContract::InclusiveNext);
    let MarketEvent::Depth(d) = &mut events[1] else {
        unreachable!()
    };
    d.source_range = None;
    let m = seal_dataset(m.definition, &events).unwrap();
    assert!(
        build_native_evidence(&m, &events, &contracts)
            .unwrap_err()
            .contains("missing original")
    );
    let MarketEvent::Depth(d) = &mut events[1] else {
        unreachable!()
    };
    d.source_range = Some(apexes_core::DepthSourceRange {
        first: 99,
        last: 999,
        previous_final: None,
    });
    assert!(
        seal_dataset(m.definition, &events)
            .unwrap_err()
            .contains("invalid original")
    );
}

#[test]
fn cli_builds_native_range_evidence() {
    use apexes_backtest::depth_ranges::build_native_evidence;
    let (m, events, contracts) = native_fixture(RangeContract::PreviousFinal);
    let dir = std::env::temp_dir().join(format!("apexes-native-ranges-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir(&dir).unwrap();
    let mp = dir.join("manifest.json");
    let ep = dir.join("events.json");
    let cp = dir.join("contracts.json");
    std::fs::write(&mp, serde_json::to_vec(&m).unwrap()).unwrap();
    std::fs::write(&ep, serde_json::to_vec(&events).unwrap()).unwrap();
    std::fs::write(&cp, serde_json::to_vec(&contracts).unwrap()).unwrap();
    let output = std::process::Command::new(env!("CARGO_BIN_EXE_historical-manifest"))
        .arg("build-ranges")
        .arg(&mp)
        .arg(&ep)
        .arg(&cp)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(
        serde_json::from_slice::<DepthRangeEvidence>(&output.stdout).unwrap(),
        build_native_evidence(&m, &events, &contracts).unwrap()
    );
    std::fs::remove_dir_all(dir).unwrap();
}

mod collector_reconciliation {
    use super::*;
    use apexes_backtest::collector_receipts::{CollectorEvidence, reconcile};
    use apexes_core::{DepthSourceRange, DepthUpdate, PriceLevel};
    use apexes_storage::raw_depth_store::RawDepthBatch;
    use serde_json::json;
    use sha2::{Digest, Sha256};

    const RUN: &str = "03a4e561-ea6c-4aaa-94ad-fbf1ee472c3f";

    fn fixture() -> (
        String,
        Vec<RawDepthBatch>,
        Vec<MarketEvent>,
        DatasetDefinition,
    ) {
        let at = Utc.with_ymd_and_hms(2026, 1, 1, 0, 0, 1).unwrap();
        let snapshot = DepthUpdate {
            source: None,
            asset_class: None,
            symbol: "BTCUSDT".into(),
            venue: Venue::Binance,
            bids: vec![PriceLevel {
                price: dec!(99),
                quantity: dec!(1),
            }],
            asks: vec![PriceLevel {
                price: dec!(101),
                quantity: dec!(1),
            }],
            sequence: Some(100),
            source_range: None,
            is_snapshot: true,
            timestamp: at,
        };
        let mut delta = snapshot.clone();
        delta.is_snapshot = false;
        delta.sequence = Some(103);
        delta.source_range = Some(DepthSourceRange {
            first: 101,
            last: 103,
            previous_final: None,
        });
        let mut invalidation = snapshot.clone();
        invalidation.sequence = None;
        invalidation.bids.clear();
        invalidation.asks.clear();
        let events = vec![
            MarketEvent::Depth(snapshot),
            MarketEvent::Depth(delta),
            MarketEvent::Depth(invalidation),
        ];
        let batches = vec![
            RawDepthBatch::new(RUN, 0, &events[..2]).unwrap(),
            RawDepthBatch::new(RUN, 1, &events[2..]).unwrap(),
        ];
        let mut lines = vec![
            json!({"kind":"header", "schema_version":1,"run_id":RUN,"symbol":"BTCUSDT","market":"spot","started_at":at}),
        ];
        for (i, batch) in batches.iter().enumerate() {
            lines.push(json!({"kind":"intent","batch_index":i,"expected_count":if i==0 {2}else{1},"payload_sha256":format!("{:x}",Sha256::digest(batch.events_json.as_bytes())), "invalidations":i}));
            lines.push(json!({"kind":"commit","batch_index":i}));
        }
        lines.push(json!({"kind":"terminal","stopped":true,"reason":null,"committed_batches":2}));
        let journal = lines.iter().map(|v| format!("{v}\n")).collect::<String>();
        let mut def = definition();
        def.source_id = format!("binance-raw:spot:{RUN}");
        def.streams = vec![DatasetStream {
            venue: Venue::Binance,
            symbol: "BTCUSDT".into(),
            kind: StreamKind::Depth,
        }];
        (journal, batches, events, def)
    }

    #[test]
    fn exact_batches_reconcile_with_explicit_invalidation_and_no_attestation() {
        let (journal, batches, events, def) = fixture();
        let result = reconcile(&journal, &batches).unwrap();
        assert_eq!(result.events, events);
        assert_eq!(result.report.source_id, def.source_id);
        assert_eq!(result.report.committed_batches, 2);
        assert_eq!(result.report.event_count, 3);
        assert_eq!(result.report.invalidations, 1);
        assert!(!result.report.independently_attested);
        assert!(!result.report.upstream_completeness_verified);
        assert_eq!(
            result.report.journal_sha256,
            format!("{:x}", Sha256::digest(journal.as_bytes()))
        );
    }

    #[test]
    fn rejects_missing_duplicate_extra_reordered_and_tampered_batches() {
        let (journal, batches, _, _) = fixture();
        assert!(reconcile(&journal, &batches[..1]).is_err());
        assert!(reconcile(&journal, &[batches[0].clone(), batches[0].clone()]).is_err());
        assert!(reconcile(&journal, &[batches[1].clone(), batches[0].clone()]).is_err());
        let mut extra = batches.clone();
        extra.push(batches[1].clone());
        assert!(reconcile(&journal, &extra).is_err());
        let mut changed = batches.clone();
        changed[0].events_json.push(' ');
        assert!(reconcile(&journal, &changed).is_err());
        let mut changed = batches.clone();
        changed[0].run_id = "other".into();
        assert!(reconcile(&journal, &changed).is_err());
    }

    #[test]
    fn rejects_incomplete_failed_malformed_and_nonconsecutive_journals() {
        let (journal, batches, _, _) = fixture();
        let lines: Vec<_> = journal.lines().collect();
        for index in 0..lines.len() {
            let missing = lines
                .iter()
                .enumerate()
                .filter(|(i, _)| *i != index)
                .map(|(_, s)| format!("{s}\n"))
                .collect::<String>();
            assert!(reconcile(&missing, &batches).is_err());
        }
        for altered in [
            journal.trim_end().to_string(),
            journal.replace("\"stopped\":true", "\"stopped\":false"),
            journal.replace("\"committed_batches\":2", "\"committed_batches\":3"),
            journal.replace("\"expected_count\":2", "\"expected_count\":65"),
            journal.replace("\"invalidations\":1", "\"invalidations\":0"),
            journal.replace("\"expected_count\":2", "\"expected_count\":1"),
            journal.replace("\"batch_index\":1", "\"batch_index\":2"),
            format!("{journal}{}\n", lines[5]),
            journal.replace("\"schema_version\":1", "\"schema_version\":2"),
        ] {
            assert!(reconcile(&altered, &batches).is_err(), "{altered}");
        }
    }

    #[test]
    fn rejects_stream_and_clock_mismatch_even_with_matching_hash() {
        let (journal, batches, events, _) = fixture();
        for foreign in [true, false] {
            let mut e = events[2].clone();
            if let MarketEvent::Depth(d) = &mut e {
                if foreign {
                    d.symbol = "ETHUSDT".into();
                } else {
                    d.timestamp -= chrono::Duration::seconds(1);
                }
            }
            let replacement = RawDepthBatch::new(RUN, 1, &[e]).unwrap();
            let new_journal = journal.replace(
                &format!("{:x}", Sha256::digest(batches[1].events_json.as_bytes())),
                &format!("{:x}", Sha256::digest(replacement.events_json.as_bytes())),
            );
            assert!(reconcile(&new_journal, &[batches[0].clone(), replacement]).is_err());
        }
    }

    #[tokio::test]
    async fn runner_refuses_missing_receipts_resealed_omission_and_wrong_market() {
        let (journal, _, events, def) = fixture();
        let manifest = seal_dataset(def.clone(), &events).unwrap();
        let evidence = CollectorEvidence { journal };
        let count = Arc::new(AtomicUsize::new(0));
        let reg = registry(manifest.clone());
        let result = run_backtest(
            config(),
            &reg,
            InMemoryMarketDataSource::new(events.clone()),
            CountEvents(count.clone()),
        )
        .await;
        assert!(
            result
                .unwrap_err()
                .to_string()
                .contains("requires original receipts")
        );
        let omitted = events[..2].to_vec();
        let reg = registry(seal_dataset(def, &omitted).unwrap());
        reg.register::<CollectorEvidence, ()>((), evidence.clone())
            .unwrap();
        assert!(
            run_backtest(
                config(),
                &reg,
                InMemoryMarketDataSource::new(omitted),
                CountEvents(count.clone())
            )
            .await
            .is_err()
        );
        let reg = registry(manifest.clone());
        reg.register::<CollectorEvidence, ()>((), evidence.clone())
            .unwrap();
        let mut wrong = config();
        wrong.instruments[0].asset_class = AssetClass::Perpetual;
        assert!(
            run_backtest(
                wrong,
                &reg,
                InMemoryMarketDataSource::new(events.clone()),
                CountEvents(count.clone())
            )
            .await
            .is_err()
        );
        assert_eq!(count.load(Ordering::Relaxed), 0);
        let report = run_backtest(
            config(),
            &reg,
            InMemoryMarketDataSource::new(events),
            CountEvents(count.clone()),
        )
        .await
        .unwrap();
        assert_eq!(
            report
                .historical_dataset
                .unwrap()
                .collector_receipts
                .unwrap()
                .event_count,
            3
        );
        assert_eq!(count.load(Ordering::Relaxed), 3);
    }

    #[test]
    fn cli_reconciles_batches_and_rejects_truncated_export() {
        let (journal, batches, _, _) = fixture();
        let dir = std::env::temp_dir().join(format!(
            "apexes-collector-reconcile-{}",
            uuid::Uuid::new_v4()
        ));
        std::fs::create_dir(&dir).unwrap();
        let j = dir.join("journal.jsonl");
        let b = dir.join("batches.json");
        std::fs::write(&j, journal).unwrap();
        std::fs::write(&b, serde_json::to_vec(&batches).unwrap()).unwrap();
        let run = || {
            std::process::Command::new(env!("CARGO_BIN_EXE_historical-manifest"))
                .arg("reconcile-collector")
                .arg(&j)
                .arg(&b)
                .output()
                .unwrap()
        };
        let result = run();
        assert!(result.status.success(), "{:?}", result);
        let value: serde_json::Value = serde_json::from_slice(&result.stdout).unwrap();
        assert_eq!(value["report"]["event_count"], 3);
        std::fs::write(&b, serde_json::to_vec(&batches[..1]).unwrap()).unwrap();
        assert!(!run().status.success());
        std::fs::remove_dir_all(dir).unwrap();
    }
    fn reconnect_fixture() -> (
        String,
        Vec<RawDepthBatch>,
        Vec<MarketEvent>,
        DatasetDefinition,
    ) {
        let (journal, _, mut events, def) = fixture();
        let mut snapshot = events[0].clone();
        if let MarketEvent::Depth(d) = &mut snapshot {
            d.sequence = Some(200);
            d.timestamp += chrono::Duration::seconds(1);
        }
        let mut increment = events[1].clone();
        if let MarketEvent::Depth(d) = &mut increment {
            d.sequence = Some(203);
            d.source_range = Some(DepthSourceRange {
                first: 201,
                last: 203,
                previous_final: None,
            });
            d.timestamp += chrono::Duration::seconds(1);
        }
        events.extend([snapshot, increment]);
        let batches = vec![
            RawDepthBatch::new(RUN, 0, &events[..2]).unwrap(),
            RawDepthBatch::new(RUN, 1, &events[2..4]).unwrap(),
            RawDepthBatch::new(RUN, 2, &events[4..]).unwrap(),
        ];
        let mut records = vec![journal.lines().next().unwrap().to_owned()];
        for (i, batch) in batches.iter().enumerate() {
            records.push(json!({"kind":"intent","batch_index":i,"expected_count":batch.events().unwrap().len(),"payload_sha256":format!("{:x}",Sha256::digest(batch.events_json.as_bytes())), "invalidations":usize::from(i==1)}).to_string());
            records.push(json!({"kind":"commit","batch_index":i}).to_string());
        }
        records.push(
            json!({"kind":"terminal","stopped":true,"reason":null,"committed_batches":3})
                .to_string(),
        );
        (records.join("\n") + "\n", batches, events, def)
    }

    #[tokio::test]
    async fn reconnect_segments_are_bound_to_receipts_across_batches_and_enable_strict_replay() {
        use apexes_backtest::{DepthSequence, SimulatedDepthPolicy};
        let (journal, batches, events, def) = reconnect_fixture();
        let report = reconcile(&journal, &batches).unwrap().report;
        let segments = report.segmentation.as_ref().unwrap();
        assert_eq!(segments.segments.len(), 2);
        assert_eq!(
            (
                segments.segments[0].start_index,
                segments.segments[0].end_index_exclusive
            ),
            (0, 2)
        );
        assert_eq!(
            (
                segments.segments[1].start_index,
                segments.segments[1].end_index_exclusive
            ),
            (3, 5)
        );
        assert_eq!(segments.gaps[0].first_invalidation_index, 2);
        assert_eq!(segments.gaps[0].end_index_exclusive, 3);
        assert!(!report.upstream_completeness_verified);
        let reg = registry(seal_dataset(def, &events).unwrap());
        reg.register::<CollectorEvidence, ()>((), CollectorEvidence { journal })
            .unwrap();
        reg.register::<SimulatedDepthPolicy, ()>(
            (),
            SimulatedDepthPolicy {
                max_age_ms: 500,
                sequence: DepthSequence::Contiguous,
            },
        )
        .unwrap();
        let result = run_backtest(
            config(),
            &reg,
            InMemoryMarketDataSource::new(events),
            CountEvents(Arc::new(AtomicUsize::new(0))),
        )
        .await
        .unwrap();
        let policy = result.simulated_depth.unwrap();
        assert_eq!(policy.sequence, DepthSequence::VerifiedRanges);
        assert_eq!(policy.max_age_ms, 500);
        assert_eq!(
            result
                .historical_dataset
                .unwrap()
                .collector_receipts
                .unwrap(),
            report
        );
    }

    #[tokio::test]
    async fn invalidation_only_capture_is_diagnostic_not_replay_qualified() {
        let (journal, _, events, def) = fixture();
        let events = vec![events[2].clone()];
        let batch = RawDepthBatch::new(RUN, 0, &events).unwrap();
        let journal = format!(
            "{}\n{}\n{}\n{}\n",
            journal.lines().next().unwrap(),
            json!({"kind":"intent","batch_index":0,"expected_count":1,"payload_sha256":format!("{:x}",Sha256::digest(batch.events_json.as_bytes())), "invalidations":1}),
            json!({"kind":"commit","batch_index":0}),
            json!({"kind":"terminal","stopped":true,"reason":null,"committed_batches":1})
        );
        assert!(
            reconcile(&journal, &[batch])
                .unwrap()
                .report
                .segmentation
                .unwrap()
                .segments
                .is_empty()
        );
        let reg = registry(seal_dataset(def, &events).unwrap());
        reg.register::<CollectorEvidence, ()>((), CollectorEvidence { journal })
            .unwrap();
        let count = Arc::new(AtomicUsize::new(0));
        assert!(
            run_backtest(
                config(),
                &reg,
                InMemoryMarketDataSource::new(events),
                CountEvents(count.clone())
            )
            .await
            .unwrap_err()
            .to_string()
            .contains("no synchronized capture segment")
        );
        assert_eq!(count.load(Ordering::Relaxed), 0);
    }
    #[tokio::test]
    async fn qualification_derives_scope_and_replays_original_receipt_bound_input() {
        use apexes_backtest::collector_receipts::{QualificationMethod, qualify_export};
        let (journal, batches, events, def) = reconnect_fixture();
        let qualified = qualify_export(&journal, &batches).unwrap();
        assert_eq!(
            qualified.qualification_method,
            QualificationMethod::CompleteExportSupplied
        );
        assert_eq!(qualified.journal, journal);
        assert_eq!(qualified.events, events);
        let manifest = &qualified.dataset.manifest;
        assert_eq!(manifest.definition.source_id, def.source_id);
        assert_eq!(manifest.definition.start_day, day(1));
        assert_eq!(manifest.definition.end_day_exclusive, day(2));
        assert!(!qualified.dataset.upstream_completeness_verified);
        assert!(qualified.dataset.source_coverage.is_none());
        assert_eq!(
            qualified
                .dataset
                .collector_receipts
                .as_ref()
                .unwrap()
                .segmentation
                .as_ref()
                .unwrap()
                .gaps
                .len(),
            1
        );
        let reg = registry(manifest.clone());
        reg.register::<CollectorEvidence, ()>((), CollectorEvidence { journal })
            .unwrap();
        let mut cfg = config();
        cfg.date_range = day(1)..day(2);
        let report = run_backtest(
            cfg,
            &reg,
            InMemoryMarketDataSource::new(qualified.events),
            CountEvents(Arc::new(AtomicUsize::new(0))),
        )
        .await
        .unwrap();
        assert_eq!(report.historical_dataset.unwrap(), qualified.dataset);
    }

    #[test]
    fn qualification_rejects_partial_export_and_unqualified_empty_run() {
        use apexes_backtest::collector_receipts::qualify_export;
        let (journal, batches, _, _) = reconnect_fixture();
        assert!(qualify_export(&journal, &batches[..2]).is_err());
        let empty = format!(
            "{}\n{}\n",
            journal.lines().next().unwrap(),
            json!({"kind":"terminal","stopped":true,"reason":null,"committed_batches":0})
        );
        assert!(
            qualify_export(&empty, &[])
                .unwrap_err()
                .contains("no synchronized")
        );
    }
    #[test]
    fn qualification_refuses_matching_receipt_for_noncanonical_replay_payload() {
        use apexes_backtest::collector_receipts::qualify_export;
        let (journal, mut batches, _, _) = reconnect_fixture();
        let old_hash = format!("{:x}", Sha256::digest(batches[0].events_json.as_bytes()));
        batches[0].events_json.push(' ');
        let hash = format!("{:x}", Sha256::digest(batches[0].events_json.as_bytes()));
        let journal = journal.replace(&old_hash, &hash);
        assert!(
            qualify_export(&journal, &batches)
                .unwrap_err()
                .contains("noncanonical")
        );
    }
    #[tokio::test]
    async fn qualified_bundle_smoke_replays_every_event_and_checks_report() {
        use apexes_backtest::collector_receipts::qualify_export;
        use apexes_backtest::collector_replay::verify_capture_replay;
        let (journal, batches, events, _) = reconnect_fixture();
        let bundle = qualify_export(&journal, &batches).unwrap();
        let expected = bundle.dataset.clone();
        let instrument = config().instruments.remove(0);
        let report = verify_capture_replay(bundle, instrument).await.unwrap();
        assert_eq!(report.dataset, expected);
        assert_eq!(report.events_observed, events.len());
        assert_eq!(report.fills, 0);
        assert_eq!(
            report.simulated_depth.sequence,
            apexes_backtest::DepthSequence::VerifiedRanges
        );
        assert!(!report.independently_attested);
    }

    #[tokio::test]
    async fn smoke_replay_refuses_tampered_bundle_and_wrong_market() {
        use apexes_backtest::collector_receipts::qualify_export;
        use apexes_backtest::collector_replay::verify_capture_replay;
        let (journal, batches, _, _) = reconnect_fixture();
        let instrument = config().instruments.remove(0);
        let mut bundle = qualify_export(&journal, &batches).unwrap();
        bundle.events.swap(0, 4);
        assert!(
            verify_capture_replay(bundle, instrument.clone())
                .await
                .is_err()
        );
        let mut bundle = qualify_export(&journal, &batches).unwrap();
        bundle.dataset.event_count += 1;
        assert!(
            verify_capture_replay(bundle, instrument.clone())
                .await
                .is_err()
        );
        let bundle = qualify_export(&journal, &batches).unwrap();
        let mut wrong = instrument;
        wrong.asset_class = AssetClass::Perpetual;
        assert!(verify_capture_replay(bundle, wrong).await.is_err());
    }

    #[tokio::test]
    async fn selected_capture_repeatability_pins_inputs_and_callback_order() {
        use apexes_backtest::collector_replay::{
            CaptureReplaySelection, qualify_capture_repeatability,
        };
        let (journal, batches, events, _) = reconnect_fixture();
        let bundle =
            apexes_backtest::collector_receipts::qualify_export(&journal, &batches).unwrap();
        let raw = serde_json::to_vec(&bundle).unwrap();
        let instrument = serde_json::to_vec(&config().instruments[0]).unwrap();
        let hash = |bytes: &[u8]| format!("{:x}", Sha256::digest(bytes));
        let selection = CaptureReplaySelection {
            schema_version: 1,
            bundle_sha256: hash(&raw),
            instrument_sha256: hash(&instrument),
            namespace: uuid::Uuid::from_u128(42),
            runs: 3,
        };
        let receipt = qualify_capture_repeatability(selection.clone(), &raw, &instrument)
            .await
            .unwrap();
        assert_eq!(receipt.runs_verified, 3);
        assert_eq!(receipt.replay.events_observed, events.len());
        assert_eq!(receipt.replay.fills, 0);
        assert_eq!(receipt.selection, selection);
        assert!(!receipt.replay.independently_attested);
        assert_eq!(receipt.canonical_report_sha256.len(), 64);
        assert_eq!(receipt.callback_trace_sha256.len(), 64);
        assert_eq!(
            receipt,
            qualify_capture_repeatability(selection.clone(), &raw, &instrument)
                .await
                .unwrap()
        );
        let mut altered = raw.clone();
        altered.push(b' ');
        assert!(
            qualify_capture_repeatability(selection.clone(), &altered, &instrument)
                .await
                .unwrap_err()
                .contains("digest mismatch")
        );
        let mut altered_instrument = instrument.clone();
        altered_instrument.push(b' ');
        assert!(
            qualify_capture_repeatability(selection.clone(), &raw, &altered_instrument)
                .await
                .unwrap_err()
                .contains("digest mismatch")
        );
        for invalid in [
            CaptureReplaySelection {
                runs: 1,
                ..selection.clone()
            },
            CaptureReplaySelection {
                runs: 6,
                ..selection.clone()
            },
            CaptureReplaySelection {
                namespace: uuid::Uuid::nil(),
                ..selection.clone()
            },
            CaptureReplaySelection {
                schema_version: 2,
                ..selection.clone()
            },
        ] {
            assert!(
                qualify_capture_repeatability(invalid, b"", b"")
                    .await
                    .unwrap_err()
                    .contains("invalid capture replay selection")
            );
        }
        let mut tampered = bundle;
        tampered.events.swap(0, 4);
        let changed = serde_json::to_vec(&tampered).unwrap();
        assert!(
            qualify_capture_repeatability(
                CaptureReplaySelection {
                    bundle_sha256: hash(&changed),
                    ..selection
                },
                &changed,
                &instrument
            )
            .await
            .is_err()
        );
    }

    #[test]
    fn selected_capture_repeatability_cli_emits_receipt_only_on_success() {
        use apexes_backtest::collector_replay::CaptureReplaySelection;
        let (journal, batches, _, _) = reconnect_fixture();
        let bundle =
            apexes_backtest::collector_receipts::qualify_export(&journal, &batches).unwrap();
        let raw = serde_json::to_vec(&bundle).unwrap();
        let instrument = serde_json::to_vec(&config().instruments[0]).unwrap();
        let selection = CaptureReplaySelection {
            schema_version: 1,
            bundle_sha256: format!("{:x}", Sha256::digest(&raw)),
            instrument_sha256: format!("{:x}", Sha256::digest(&instrument)),
            namespace: uuid::Uuid::from_u128(42),
            runs: 2,
        };
        let dir =
            std::env::temp_dir().join(format!("apexes-repeatability-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir(&dir).unwrap();
        let sp = dir.join("selection.json");
        let bp = dir.join("bundle.json");
        let ip = dir.join("instrument.json");
        std::fs::write(&sp, serde_json::to_vec(&selection).unwrap()).unwrap();
        std::fs::write(&bp, &raw).unwrap();
        std::fs::write(&ip, &instrument).unwrap();
        let run = || {
            std::process::Command::new(env!("CARGO_BIN_EXE_historical-manifest"))
                .arg("qualify-collector-repeatability")
                .arg(&sp)
                .arg(&bp)
                .arg(&ip)
                .output()
                .unwrap()
        };
        let result = run();
        assert!(
            result.status.success(),
            "{}",
            String::from_utf8_lossy(&result.stderr)
        );
        let receipt: serde_json::Value = serde_json::from_slice(&result.stdout).unwrap();
        assert_eq!(receipt["runs_verified"], 2);
        assert_eq!(receipt["replay"]["events_observed"], 5);
        assert_eq!(result.stdout, run().stdout);
        std::fs::write(&sp, vec![b' '; 4097]).unwrap();
        let refused = run();
        assert!(!refused.status.success());
        assert!(refused.stdout.is_empty());
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn smoke_replay_cli_round_trip_and_no_success_for_tampered_receipt() {
        use apexes_backtest::collector_receipts::qualify_export;
        let (journal, batches, _, _) = reconnect_fixture();
        let mut bundle = qualify_export(&journal, &batches).unwrap();
        let instrument = config().instruments.remove(0);
        let dir =
            std::env::temp_dir().join(format!("apexes-replay-smoke-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir(&dir).unwrap();
        let bp = dir.join("bundle.json");
        let ip = dir.join("instrument.json");
        std::fs::write(&bp, serde_json::to_vec(&bundle).unwrap()).unwrap();
        std::fs::write(&ip, serde_json::to_vec(&instrument).unwrap()).unwrap();
        let run = || {
            std::process::Command::new(env!("CARGO_BIN_EXE_historical-manifest"))
                .arg("verify-collector-replay")
                .arg(&bp)
                .arg(&ip)
                .output()
                .unwrap()
        };
        let result = run();
        assert!(
            result.status.success(),
            "{}",
            String::from_utf8_lossy(&result.stderr)
        );
        let report: serde_json::Value = serde_json::from_slice(&result.stdout).unwrap();
        assert_eq!(report["events_observed"], 5);
        assert_eq!(report["fills"], 0);
        bundle.journal.pop();
        std::fs::write(&bp, serde_json::to_vec(&bundle).unwrap()).unwrap();
        let result = run();
        assert!(!result.status.success());
        assert!(result.stdout.is_empty());
        std::fs::remove_dir_all(dir).unwrap();
    }
}

#[tokio::test]
async fn fingerprint_cli_matches_library_and_preserves_ordered_arrays() {
    use apexes_backtest::replay_identity::canonical_report_sha256;
    let manifest = seal_dataset(definition(), &events()).unwrap();
    let report = run_backtest(
        config(),
        &registry(manifest),
        InMemoryMarketDataSource::new(events()),
        CountEvents(Arc::new(AtomicUsize::new(0))),
    )
    .await
    .unwrap();
    let dir = std::env::temp_dir().join(format!(
        "apexes-report-fingerprint-{}",
        uuid::Uuid::new_v4()
    ));
    std::fs::create_dir(&dir).unwrap();
    let path = dir.join("report.json");
    let expected = canonical_report_sha256(&report).unwrap();
    let cli = || {
        std::process::Command::new(env!("CARGO_BIN_EXE_historical-manifest"))
            .arg("fingerprint-replay")
            .arg(&path)
            .output()
            .unwrap()
    };
    std::fs::write(&path, serde_json::to_vec_pretty(&report).unwrap()).unwrap();
    let result = cli();
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    assert_eq!(String::from_utf8(result.stdout).unwrap().trim(), expected);
    let mut changed = report;
    changed.equity_curve.push(changed.equity_curve[0]);
    assert_ne!(canonical_report_sha256(&changed).unwrap(), expected);
    std::fs::write(&path, b"{}").unwrap();
    assert!(!cli().status.success());
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn selected_manifest_commits_metadata_and_refuses_noncanonical_or_invalid_shape() {
    use sha2::{Digest, Sha256};
    let manifest = seal_dataset(definition(), &events()).unwrap();
    let bytes = manifest.encode_selected_manifest().unwrap();
    let digest = manifest.selected_manifest_sha256().unwrap();
    assert_eq!(
        DatasetManifest::decode_selected_manifest(&bytes, &digest).unwrap(),
        manifest
    );
    let mut alternate = manifest.clone();
    alternate.definition.version = "v2".into();
    assert_eq!(alternate.replay_sha256, manifest.replay_sha256);
    assert_ne!(alternate.selected_manifest_sha256().unwrap(), digest);
    assert!(
        DatasetManifest::decode_selected_manifest(
            &alternate.encode_selected_manifest().unwrap(),
            &digest
        )
        .is_err()
    );
    let mut noncanonical = bytes.clone();
    noncanonical.push(b' ');
    let mut hash = Sha256::new();
    hash.update(b"apexes-selected-dataset-manifest-v1\0");
    hash.update(&noncanonical);
    assert!(
        DatasetManifest::decode_selected_manifest(&noncanonical, &format!("{:x}", hash.finalize()))
            .is_err()
    );
    for bad in ["", "invalid", &digest.to_uppercase()] {
        assert!(DatasetManifest::decode_selected_manifest(&bytes, bad).is_err());
    }
    assert!(DatasetManifest::decode_selected_manifest(&[], &digest).is_err());
    let oversized = vec![b' '; DatasetManifest::MAX_SELECTED_MANIFEST_BYTES + 1];
    assert!(DatasetManifest::decode_selected_manifest(&oversized, &digest).is_err());
    let mut missing = manifest.clone();
    missing.partitions.pop();
    let mut duplicate = manifest.clone();
    duplicate.partitions[1] = duplicate.partitions[0].clone();
    let mut wrong_day = manifest.clone();
    wrong_day.partitions[0].day = day(4);
    let mut bad_hash = manifest.clone();
    bad_hash.partitions[0].sha256 = "A".repeat(64);
    let mut long_symbol = manifest.clone();
    long_symbol.definition.streams[0].symbol = "X".repeat(129);
    let mut long_id = manifest.clone();
    long_id.definition.source_id = "X".repeat(257);
    for bad in [
        missing,
        duplicate,
        wrong_day,
        bad_hash,
        long_symbol,
        long_id,
    ] {
        assert!(bad.encode_selected_manifest().is_err());
    }
}

#[tokio::test]
async fn selected_manifest_import_still_requires_original_events_and_configured_scope() {
    let manifest = seal_dataset(definition(), &events()).unwrap();
    let bytes = manifest.encode_selected_manifest().unwrap();
    let digest = manifest.selected_manifest_sha256().unwrap();
    let selected = DatasetManifest::decode_selected_manifest(&bytes, &digest).unwrap();
    let count = Arc::new(AtomicUsize::new(0));
    let report = run_backtest(
        config(),
        &registry(selected.clone()),
        InMemoryMarketDataSource::new(events()),
        CountEvents(count.clone()),
    )
    .await
    .unwrap();
    assert_eq!(count.load(Ordering::Relaxed), 3);
    let verified = report.historical_dataset.unwrap();
    assert_eq!(verified.manifest, selected);
    assert!(!verified.upstream_completeness_verified);
    let mut altered_events = events();
    altered_events.pop();
    let result = run_backtest(
        config(),
        &registry(selected.clone()),
        InMemoryMarketDataSource::new(altered_events),
        CountEvents(count.clone()),
    )
    .await;
    assert!(result.is_err());
    let mut altered_config = config();
    altered_config.date_range.end = day(3);
    let result = run_backtest(
        altered_config,
        &registry(selected),
        InMemoryMarketDataSource::new(events()),
        CountEvents(count.clone()),
    )
    .await;
    assert!(result.is_err());
    assert_eq!(count.load(Ordering::Relaxed), 3);
}
