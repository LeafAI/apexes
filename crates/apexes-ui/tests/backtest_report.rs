use std::collections::BTreeMap;
use std::path::PathBuf;

use apexes_research::{Artifact, ArtifactKind, Experiment, ResearchStore};
use apexes_ui::backtest_report::{ReportApp, ReportError, ReportLoadProfile, ReportModel};
use egui_kittest::{Harness, kittest::Queryable};
use rust_decimal_macros::dec;
use serde_json::{Value, json};
use uuid::Uuid;

struct Fixture {
    root: PathBuf,
    store: ResearchStore,
}

impl Fixture {
    fn new() -> Self {
        let root = std::env::temp_dir().join(format!("apexes-report-{}", Uuid::new_v4()));
        let store = ResearchStore::new(&root).unwrap();
        Self { root, store }
    }

    fn experiment(&self, strategy: &str, dataset: &str) -> Experiment {
        let retain = |kind, name: &str| {
            self.store
                .put(
                    &Artifact::new(kind, name, "1", BTreeMap::new(), name.as_bytes().to_vec())
                        .unwrap(),
                )
                .unwrap()
        };
        Experiment::new(
            retain(ArtifactKind::Strategy, strategy),
            retain(ArtifactKind::Dataset, dataset),
            retain(ArtifactKind::Hypothesis, "test"),
            retain(ArtifactKind::Configuration, "costs"),
            "synthetic-test-runtime",
            42,
        )
        .unwrap()
    }

    fn result(&self, experiment: &Experiment, output: &Value) -> String {
        self.store
            .run(experiment, |_| Ok(serde_json::to_vec(output).unwrap()))
            .unwrap()
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.root);
    }
}

fn output() -> Value {
    json!({
        "overall": {
            "total_pnl": "10", "sharpe": "0", "sortino": "0", "calmar": "0",
            "max_drawdown": "0.25", "win_rate": "0", "profit_factor": "0",
            "turnover": "0", "trade_count": 1
        },
        "equity_curve": [
            ["2026-01-01T00:00:00Z", "100"],
            ["2026-01-01T00:01:00Z", "120"],
            ["2026-01-01T00:02:00Z", "90"],
            ["2026-01-01T00:03:00Z", "110"]
        ],
        "trades": [{
            "filled_at": "2026-01-01T00:01:00Z", "symbol": "BTCUSDT",
            "venue": "Binance", "side": "Buy", "price": "100.12",
            "quantity": "0.25", "fee": "0.0025", "fee_currency": "BNB"
        }]
    })
}

#[test]
fn drawdown_episodes_use_exact_retained_indices_including_equal_times() {
    use apexes_ui::backtest_report::{DrawdownEpisodes, EpisodeFilter};
    let fixture = Fixture::new();
    let mut data = output();
    data["equity_curve"] = json!([
        ["2026-01-01T00:00:00Z", "100"],
        ["2026-01-01T00:00:00Z", "100"],
        ["2026-01-01T00:00:00Z", "80"],
        ["2026-01-01T00:01:00Z", "100"],
        ["2026-01-01T00:01:00Z", "90"],
        ["2026-01-01T00:03:00Z", "85"]
    ]);
    let id = fixture.result(&fixture.experiment("episodes", "dataset"), &data);
    let model = ReportModel::load(&fixture.store, &id).unwrap();
    let episodes = DrawdownEpisodes::build(&model);
    assert!(episodes.matches(&model));
    assert_eq!(episodes.len(), 2);
    let recovered = &episodes.page(EpisodeFilter::Recovered, 0)[0];
    assert_eq!(
        (recovered.peak, recovered.trough, recovered.recovery),
        (1, 2, Some(3))
    );
    assert_eq!(
        model.equity()[recovered.peak].0,
        model.equity()[recovered.trough].0
    );
    assert_eq!(recovered.trough_percent, model.drawdown()[2]);
    let final_episode = episodes.unrecovered().unwrap();
    assert_eq!(
        (final_episode.peak, final_episode.trough, final_episode.last),
        (3, 5, 5)
    );
    assert_eq!(episodes.containing(3), Some(final_episode));
    assert_eq!(episodes.underwater_samples(), 3);
    assert_eq!(episodes.worst(), Some(recovered));
    assert_eq!(episodes.longest_completed(), Some(recovered));
    assert_eq!(final_episode.range().first, 3);
    assert_eq!(final_episode.range().last, 5);
}

#[test]
fn aligned_comparison_episodes_are_independently_bound_to_each_receipt() {
    use apexes_ui::backtest_report::{DrawdownEpisodes, EpisodeFilter};
    let fixture = Fixture::new();
    let primary_id = fixture.result(&fixture.experiment("primary", "dataset"), &output());
    let primary = ReportModel::load(&fixture.store, &primary_id).unwrap();
    let mut data = output();
    data["equity_curve"][1][1] = json!("80");
    data["equity_curve"][2][1] = json!("110");
    data["equity_curve"][3][1] = json!("120");
    let other_id = fixture.result(&fixture.experiment("other", "dataset"), &data);
    let other = ReportModel::load(&fixture.store, &other_id).unwrap();
    assert!(primary.compare(&other).is_ok());
    let p = DrawdownEpisodes::build(&primary);
    let q = DrawdownEpisodes::build(&other);
    assert!(p.matches(&primary) && q.matches(&other));
    assert!(!p.matches(&other) && !q.matches(&primary));
    assert_eq!(p.unrecovered().unwrap().trough, 2);
    assert_eq!(q.page(EpisodeFilter::Recovered, 0)[0].recovery, Some(2));
    assert!(q.unrecovered().is_none());
    let mut harness =
        Harness::builder().build_eframe(|_cc| ReportApp::new(primary, Some(other)).unwrap());
    for _ in 0..3 {
        harness.step();
    }
}

#[test]
fn exact_receipt_series_and_comparison_guards() {
    let fixture = Fixture::new();
    let experiment = fixture.experiment("alpha", "dataset");
    let id = fixture.result(&experiment, &output());
    let model = ReportModel::load(&fixture.store, &id).unwrap();
    assert_eq!(model.id(), id);
    assert_eq!(model.experiment(), &experiment);
    assert_eq!(model.equity()[2].1, dec!(90));
    assert_eq!(model.returns(), &[dec!(0), dec!(20), dec!(-10), dec!(10)]);
    assert_eq!(model.drawdown()[2], dec!(-25));
    assert_eq!(model.reported_max_drawdown(), dec!(0.25));
    assert_eq!(model.trades()[0].fee, dec!(0.0025));
    assert_eq!(model.trades()[0].fee_currency.as_deref(), Some("BNB"));
    assert_eq!(
        model.compare(&model),
        Err(ReportError::IncompatibleComparison)
    );
    let comparison = fixture.experiment("beta", "dataset");
    let mut changed = output();
    changed["equity_curve"][2][1] = json!("96");
    let id = fixture.result(&comparison, &changed);
    let beta = ReportModel::load(&fixture.store, &id).unwrap();
    assert!(model.compare(&beta).is_ok());
    assert_eq!(beta.drawdown()[2], dec!(-20));
    changed["equity_curve"][2][0] = json!("2026-01-01T00:02:30Z");
    let id = fixture.result(&comparison, &changed);
    let mismatched = ReportModel::load(&fixture.store, &id).unwrap();
    assert_eq!(
        model.compare(&mismatched),
        Err(ReportError::IncompatibleComparison)
    );
    let other = fixture.experiment("beta", "other");
    let id = fixture.result(&other, &output());
    let mismatched = ReportModel::load(&fixture.store, &id).unwrap();
    assert_eq!(
        model.compare(&mismatched),
        Err(ReportError::IncompatibleComparison)
    );
}

#[test]
fn profiled_receipt_loader_preserves_model_and_reports_exact_stage_shapes() {
    let fixture = Fixture::new();
    let experiment = fixture.experiment("profiled-load", "dataset");
    let id = fixture.result(&experiment, &output());
    let retained = fixture.store.inspect_result(&id).unwrap();

    let (profiled, profile) = ReportModel::load_with_profile(&fixture.store, &id).unwrap();
    let ordinary = ReportModel::load(&fixture.store, &id).unwrap();

    assert_eq!(profiled.id(), ordinary.id());
    assert_eq!(profiled.experiment(), ordinary.experiment());
    assert_eq!(profiled.equity(), ordinary.equity());
    assert_eq!(profiled.drawdown(), ordinary.drawdown());
    assert_eq!(profiled.returns(), ordinary.returns());
    assert_eq!(profiled.trades().len(), ordinary.trades().len());
    assert_eq!(
        serde_json::to_value(profiled.overall()).unwrap(),
        serde_json::to_value(ordinary.overall()).unwrap()
    );
    assert_eq!(profile.output_bytes, retained.output().len());
    assert_eq!(profile.equity_samples, ordinary.equity().len());
    assert_eq!(profile.fill_rows, ordinary.trades().len());
    assert!(profile.total_nanos >= profile.receipt_verification_nanos);
    assert!(profile.total_nanos >= profile.output_decode_nanos);
    assert!(profile.total_nanos >= profile.validation_projection_nanos);
    let staged = profile
        .receipt_verification_nanos
        .saturating_add(profile.output_decode_nanos)
        .saturating_add(profile.validation_projection_nanos);
    assert!(profile.total_nanos >= staged);

    let encoded = serde_json::to_vec(&profile).unwrap();
    let restored: apexes_ui::backtest_report::ReportLoadProfile =
        serde_json::from_slice(&encoded).unwrap();
    assert_eq!(restored, profile);
}

#[test]
fn profiled_loader_keeps_receipt_and_schema_refusal_boundaries() {
    let fixture = Fixture::new();
    let experiment = fixture.experiment("profiled-refusal", "dataset");
    let missing = "0".repeat(64);
    assert_eq!(
        ReportModel::load_with_profile(&fixture.store, &missing).unwrap_err(),
        ReportError::Evidence
    );

    let mut unsupported = output();
    unsupported["producer"] = json!("unknown-producer");
    unsupported["schema_version"] = json!(1);
    let id = fixture.result(&experiment, &unsupported);
    assert_eq!(
        ReportModel::load_with_profile(&fixture.store, &id).unwrap_err(),
        ReportError::UnsupportedOutput
    );

    let mut invalid = output();
    invalid["equity_curve"][0][1] = json!("0");
    let id = fixture.result(&experiment, &invalid);
    assert_eq!(
        ReportModel::load_with_profile(&fixture.store, &id).unwrap_err(),
        ReportError::InvalidSeries
    );
}

#[test]
fn refuses_missing_evidence_and_invalid_report_shape() {
    let fixture = Fixture::new();
    let experiment = fixture.experiment("alpha", "dataset");
    let missing = "0".repeat(64);
    assert!(matches!(
        ReportModel::load(&fixture.store, &missing),
        Err(ReportError::Evidence)
    ));
    let id = fixture.result(&experiment, &json!({"objective": 1}));
    assert!(matches!(
        ReportModel::load(&fixture.store, &id),
        Err(ReportError::UnsupportedOutput)
    ));
    let mut bad = output();
    bad["equity_curve"][0][1] = json!("0");
    let id = fixture.result(&experiment, &bad);
    assert!(matches!(
        ReportModel::load(&fixture.store, &id),
        Err(ReportError::InvalidSeries)
    ));
    let mut bad = output();
    bad["equity_curve"][0][0] = json!("2026-01-02T00:00:00Z");
    let id = fixture.result(&experiment, &bad);
    assert!(matches!(
        ReportModel::load(&fixture.store, &id),
        Err(ReportError::InvalidSeries)
    ));
    let mut bad = output();
    bad["trades"][0]["quantity"] = json!("-1");
    let id = fixture.result(&experiment, &bad);
    assert!(matches!(
        ReportModel::load(&fixture.store, &id),
        Err(ReportError::InvalidSeries)
    ));
}

#[test]
fn producer_schema_versions_fail_closed_and_legacy_reports_remain_readable() {
    let fixture = Fixture::new();
    let experiment = fixture.experiment("schema", "dataset");

    let mut explicit = output();
    explicit["producer"] = json!("apexes-backtest");
    explicit["schema_version"] = json!(1);
    let id = fixture.result(&experiment, &explicit);
    assert!(ReportModel::load(&fixture.store, &id).is_ok());

    for (producer, version) in [
        ("apexes-backtest", 2),
        ("unknown-producer", 1),
        ("apexes-backtest", 0),
    ] {
        let mut unsupported = output();
        unsupported["producer"] = json!(producer);
        unsupported["schema_version"] = json!(version);
        let id = fixture.result(&experiment, &unsupported);
        assert!(matches!(
            ReportModel::load(&fixture.store, &id),
            Err(ReportError::UnsupportedOutput)
        ));
    }

    let id = fixture.result(&experiment, &output());
    assert_eq!(
        ReportModel::load(&fixture.store, &id)
            .unwrap()
            .producer_schema(),
        "legacy unversioned (compatibility)"
    );
    let id = fixture.result(&experiment, &explicit);
    assert_eq!(
        ReportModel::load(&fixture.store, &id)
            .unwrap()
            .producer_schema(),
        "apexes-backtest v1"
    );
    for metadata in [
        json!({"producer":"legacy-unversioned","schema_version":0}),
        json!({"producer":"legacy-unversioned"}),
        json!({"schema_version":0}),
        json!({"producer":"apexes-backtest"}),
        json!({"producer":null}),
        json!({"schema_version":null}),
    ] {
        let mut report = output();
        report
            .as_object_mut()
            .unwrap()
            .extend(metadata.as_object().unwrap().clone());
        let id = fixture.result(&experiment, &report);
        assert!(matches!(
            ReportModel::load(&fixture.store, &id),
            Err(ReportError::UnsupportedOutput)
        ));
    }

    let mut partial = output();
    partial["schema_version"] = json!(1);
    let id = fixture.result(&experiment, &partial);
    assert!(matches!(
        ReportModel::load(&fixture.store, &id),
        Err(ReportError::UnsupportedOutput)
    ));

    let mut null_metadata = output();
    null_metadata["producer"] = Value::Null;
    null_metadata["schema_version"] = Value::Null;
    let id = fixture.result(&experiment, &null_metadata);
    assert!(matches!(
        ReportModel::load(&fixture.store, &id),
        Err(ReportError::UnsupportedOutput)
    ));
}

#[test]
fn benchmark_evidence_is_retained_and_exposed_without_reinterpreting_unavailable_status() {
    let fixture = Fixture::new();
    let mut data = output();
    data["benchmark"] = json!({
        "status": "unavailable",
        "policy": { "symbol": "BTCUSDT", "max_end_age_ms": 1000 },
        "reason": "final reference is stale"
    });
    data["portfolio_benchmark"] = json!({
        "status": "unavailable",
        "policy": {
            "allocations": [{"symbol": "BTCUSDT", "weight": "0.5"}],
            "quote_currency": "USDT",
            "max_end_age_ms": 1000
        },
        "reason": "incomplete benchmark universe"
    });
    let id = fixture.result(&fixture.experiment("benchmark", "dataset"), &data);
    let model = ReportModel::load(&fixture.store, &id).unwrap();
    assert!(
        matches!(model.benchmark(), Some(apexes_backtest::benchmark::BenchmarkEvidence::Unavailable { reason, .. }) if reason == "final reference is stale")
    );
    assert!(
        matches!(model.portfolio_benchmark(), Some(apexes_backtest::portfolio_benchmark::PortfolioBenchmarkEvidence::Unavailable { reason, .. }) if reason == "incomplete benchmark universe")
    );
    let mut harness = Harness::builder().build_eframe(|_cc| ReportApp::new(model, None).unwrap());
    harness.step();
    assert!(
        harness
            .query_all_by_label_contains("Benchmark evidence")
            .next()
            .is_some()
    );
}

#[test]
fn retained_report_and_comparison_render_headlessly() {
    let fixture = Fixture::new();
    let alpha = fixture.result(&fixture.experiment("alpha", "dataset"), &output());
    let beta = fixture.result(&fixture.experiment("beta", "dataset"), &output());
    let primary = ReportModel::load(&fixture.store, &alpha).unwrap();
    let comparison = ReportModel::load(&fixture.store, &beta).unwrap();
    let mut harness =
        Harness::builder().build_eframe(|_cc| ReportApp::new(primary, Some(comparison)).unwrap());
    harness.step();
    assert!(
        harness
            .query_all_by_label_contains("Cumulative fills by side")
            .next()
            .is_some()
    );
}

#[test]
fn trade_activity_projection_reconciles_selected_buy_sell_counts_and_time_buckets() {
    use apexes_ui::backtest_report::{SampleRange, TradeActivityProjection};
    let fixture = Fixture::new();
    let mut data = output();
    let fills = data["trades"].as_array_mut().unwrap();
    let mut buy = fills[0].clone();
    buy["filled_at"] = json!("2026-01-01T00:01:00Z");
    buy["side"] = json!("Buy");
    let mut sell = buy.clone();
    sell["filled_at"] = json!("2026-01-01T00:02:00Z");
    sell["side"] = json!("Sell");
    let mut outside = buy.clone();
    outside["filled_at"] = json!("2026-01-01T00:03:00Z");
    fills.clear();
    fills.extend([buy.clone(), sell.clone(), outside]);
    let id = fixture.result(&fixture.experiment("activity", "dataset"), &data);
    let model = ReportModel::load(&fixture.store, &id).unwrap();
    let selected = TradeActivityProjection::new(&model, SampleRange { first: 1, last: 2 }).unwrap();
    assert_eq!(
        (
            selected.selected_fills,
            selected.selected_buys,
            selected.selected_sells
        ),
        (2, 1, 1)
    );
    assert_eq!(selected.bucket_count, 2);
    assert_eq!(selected.active_buckets, 2);
    assert_eq!(selected.peak_bucket_fills, 1);
    assert_eq!(
        selected
            .buy_volume_points
            .iter()
            .map(|point| point[1])
            .sum::<f64>(),
        1.0
    );
    assert_eq!(
        selected
            .sell_volume_points
            .iter()
            .map(|point| point[1])
            .sum::<f64>(),
        1.0
    );
    assert_eq!(selected.buy_points.first().unwrap()[1], 0.0);
    assert_eq!(selected.buy_points.last().unwrap()[1], 1.0);
    assert_eq!(selected.sell_points.last().unwrap()[1], 1.0);
    let buys_only = TradeActivityProjection::filtered(
        &model,
        SampleRange { first: 1, last: 2 },
        "BTC",
        Some(apexes_core::Side::Buy),
    )
    .unwrap();
    assert_eq!(
        (
            buys_only.selected_fills,
            buys_only.selected_buys,
            buys_only.selected_sells
        ),
        (1, 1, 0)
    );
    let no_symbol_match =
        TradeActivityProjection::filtered(&model, SampleRange { first: 1, last: 2 }, "ETH", None)
            .unwrap();
    assert_eq!(no_symbol_match.selected_fills, 0);
    assert_eq!(no_symbol_match.active_buckets, 0);

    // Equal timestamps are aggregated without inventing an order among fills.
    let same_time = fixture.result(&fixture.experiment("same-time", "dataset"), &{
        let mut same = output();
        let rows = same["trades"].as_array_mut().unwrap();
        rows[0]["filled_at"] = json!("2026-01-01T00:01:00Z");
        let mut second = rows[0].clone();
        second["side"] = json!("Sell");
        rows.push(second);
        same
    });
    let same_model = ReportModel::load(&fixture.store, &same_time).unwrap();
    let aggregate =
        TradeActivityProjection::new(&same_model, SampleRange { first: 1, last: 1 }).unwrap();
    assert_eq!((aggregate.selected_buys, aggregate.selected_sells), (1, 1));
    assert_eq!(aggregate.bucket_count, 1);
    assert_eq!(aggregate.active_buckets, 1);
    assert_eq!(aggregate.peak_bucket_fills, 2);
    assert_eq!(
        aggregate.buy_volume_points,
        vec![[aggregate.buy_points[0][0], 1.0]]
    );
    assert_eq!(
        aggregate.sell_volume_points,
        vec![[aggregate.sell_points[0][0], 1.0]]
    );
    assert_eq!(aggregate.buy_points.len(), 1);
    assert_eq!(aggregate.sell_points.len(), 1);
    assert_eq!(aggregate.buy_points[0][1], 1.0);
    assert_eq!(aggregate.sell_points[0][1], 1.0);
    assert!(TradeActivityProjection::new(&model, SampleRange { first: 2, last: 1 }).is_none());
    assert!(TradeActivityProjection::new(&model, SampleRange { first: 0, last: 4 }).is_none());
}

#[test]
fn trade_activity_projection_reports_skewed_bucket_density_without_losing_fills() {
    use apexes_ui::backtest_report::{SampleRange, TradeActivityProjection};
    let fixture = Fixture::new();
    let mut data = output();
    let rows = data["trades"].as_array_mut().unwrap();
    let template = rows[0].clone();
    rows.clear();
    for (seconds, side) in [
        (0, "Buy"),
        (10, "Sell"),
        (20, "Buy"),
        (60, "Buy"),
        (180, "Sell"),
    ] {
        let mut fill = template.clone();
        fill["filled_at"] = json!(format!(
            "2026-01-01T00:{:02}:{:02}Z",
            seconds / 60,
            seconds % 60
        ));
        fill["side"] = json!(side);
        rows.push(fill);
    }
    let id = fixture.result(&fixture.experiment("skewed-activity", "dataset"), &data);
    let model = ReportModel::load(&fixture.store, &id).unwrap();
    let activity = TradeActivityProjection::new(&model, SampleRange::all(&model)).unwrap();
    assert_eq!(
        (
            activity.selected_fills,
            activity.selected_buys,
            activity.selected_sells
        ),
        (5, 3, 2)
    );
    assert_eq!(activity.bucket_count, 5);
    assert_eq!(activity.active_buckets, 3);
    assert_eq!(activity.peak_bucket_fills, 3);
    assert_eq!(
        activity
            .buy_volume_points
            .iter()
            .map(|point| point[1])
            .sum::<f64>(),
        3.0
    );
    assert_eq!(
        activity
            .sell_volume_points
            .iter()
            .map(|point| point[1])
            .sum::<f64>(),
        2.0
    );
    assert_eq!(activity.buy_points.last().unwrap()[1], 3.0);
    assert_eq!(activity.sell_points.last().unwrap()[1], 2.0);
}

#[test]
fn trade_activity_projection_is_bounded_for_large_retained_trade_sets() {
    use apexes_ui::backtest_report::{
        SampleRange, TRADE_ACTIVITY_BUCKET_LIMIT, TradeActivityProjection,
    };
    let fixture = Fixture::new();
    let id = fixture.result(
        &fixture.experiment("large-activity", "dataset"),
        &large_output(20_000),
    );
    let model = ReportModel::load(&fixture.store, &id).unwrap();
    let activity = TradeActivityProjection::new(&model, SampleRange::all(&model)).unwrap();
    assert_eq!(activity.selected_fills, 20_000);
    assert_eq!(activity.selected_buys + activity.selected_sells, 20_000);
    assert!(activity.bucket_count <= TRADE_ACTIVITY_BUCKET_LIMIT);
    assert!(activity.buy_points.len() <= TRADE_ACTIVITY_BUCKET_LIMIT + 1);
    assert!(activity.sell_points.len() <= TRADE_ACTIVITY_BUCKET_LIMIT + 1);
    assert_eq!(
        activity.buy_points.last().unwrap()[1],
        activity.selected_buys as f64
    );
    assert_eq!(
        activity.sell_points.last().unwrap()[1],
        activity.selected_sells as f64
    );
    assert_eq!(activity.buy_volume_points.len(), activity.bucket_count);
    assert_eq!(activity.sell_volume_points.len(), activity.bucket_count);
    assert_eq!(
        activity
            .buy_volume_points
            .iter()
            .map(|point| point[1])
            .sum::<f64>(),
        activity.selected_buys as f64
    );
    assert_eq!(
        activity
            .sell_volume_points
            .iter()
            .map(|point| point[1])
            .sum::<f64>(),
        activity.selected_sells as f64
    );
    assert!(activity.peak_bucket_fills <= activity.selected_fills);
    for points in [&activity.buy_points, &activity.sell_points] {
        assert!(points.windows(2).all(|pair| pair[0][0] < pair[1][0]));
        assert!(points.windows(2).all(|pair| pair[0][1] <= pair[1][1]));
    }
    for points in [&activity.buy_volume_points, &activity.sell_volume_points] {
        assert!(points.windows(2).all(|pair| pair[0][0] < pair[1][0]));
        assert!(points.iter().all(|point| point[1] >= 0.0));
    }
}

#[test]
fn trade_activity_comparison_projections_keep_each_receipts_fill_counts_separate() {
    use apexes_ui::backtest_report::{SampleRange, TradeActivityProjection};
    let fixture = Fixture::new();
    let primary_id = fixture.result(
        &fixture.experiment("activity-primary", "dataset"),
        &output(),
    );
    let primary = ReportModel::load(&fixture.store, &primary_id).unwrap();
    let mut comparison_data = output();
    let template = comparison_data["trades"][0].clone();
    comparison_data["trades"] = json!([
        template.clone(),
        { "filled_at": "2026-01-01T00:02:00Z", "symbol": "BTCUSDT",
          "venue": "Binance", "side": "Sell", "price": "100.12",
          "quantity": "0.25", "fee": "0", "fee_currency": "BNB" },
        { "filled_at": "2026-01-01T00:03:00Z", "symbol": "BTCUSDT",
          "venue": "Binance", "side": "Buy", "price": "100.12",
          "quantity": "0.25", "fee": "0", "fee_currency": "BNB" }
    ]);
    let comparison_id = fixture.result(
        &fixture.experiment("activity-comparison", "dataset"),
        &comparison_data,
    );
    let comparison = ReportModel::load(&fixture.store, &comparison_id).unwrap();
    assert!(primary.compare(&comparison).is_ok());
    let range = SampleRange::all(&primary);
    let primary_activity = TradeActivityProjection::new(&primary, range).unwrap();
    let comparison_activity = TradeActivityProjection::new(&comparison, range).unwrap();
    assert_eq!(primary_activity.selected_fills, 1);
    assert_eq!(primary_activity.selected_buys, 1);
    assert_eq!(primary_activity.selected_sells, 0);
    assert_eq!(comparison_activity.selected_fills, 3);
    assert_eq!(comparison_activity.selected_buys, 2);
    assert_eq!(comparison_activity.selected_sells, 1);
    assert_ne!(primary_activity.buy_points, comparison_activity.buy_points);
}

#[test]
fn trade_activity_projection_keeps_empty_windows_explicit_and_bounded() {
    use apexes_ui::backtest_report::{SampleRange, TradeActivityProjection};
    let fixture = Fixture::new();
    let mut data = output();
    data["trades"] = json!([]);
    let id = fixture.result(&fixture.experiment("empty-activity", "dataset"), &data);
    let model = ReportModel::load(&fixture.store, &id).unwrap();
    let activity = TradeActivityProjection::new(&model, SampleRange::all(&model)).unwrap();
    assert_eq!(activity.selected_fills, 0);
    assert_eq!(activity.selected_buys, 0);
    assert_eq!(activity.selected_sells, 0);
    assert_eq!(activity.active_buckets, 0);
    assert_eq!(activity.peak_bucket_fills, 0);
    assert_eq!(activity.bucket_count, 1);
    assert_eq!(activity.buy_volume_points.len(), 1);
    assert_eq!(activity.sell_volume_points.len(), 1);
    assert_eq!(activity.buy_volume_points[0][1], 0.0);
    assert_eq!(activity.sell_volume_points[0][1], 0.0);
}

#[test]
fn retained_fill_window_and_native_fee_attribution_are_exact() {
    use apexes_ui::backtest_report::FillAttribution;
    let fixture = Fixture::new();
    let mut data = output();
    let fills = data["trades"].as_array_mut().unwrap();
    let first = fills[0].clone();
    let mut second = first.clone();
    second["side"] = json!("Sell");
    second["fee"] = json!("-0.0005");
    fills.push(second);
    let mut third = first.clone();
    third["filled_at"] = json!("2026-01-01T00:02:00Z");
    third["fee_currency"] = json!("USDT");
    third["fee"] = json!("2.5");
    fills.push(third);
    let mut fourth = first;
    fourth["filled_at"] = json!("2026-01-01T00:03:00Z");
    fourth["fee_currency"] = Value::Null;
    fourth["fee"] = json!("123");
    fills.push(fourth);
    let id = fixture.result(&fixture.experiment("alpha", "dataset"), &data);
    let model = ReportModel::load(&fixture.store, &id).unwrap();
    assert_eq!(model.overall().total_pnl, dec!(10));
    assert_eq!(model.overall().trade_count, 1); // source metric, not fill count
    let range = model.sample_window(1, 2).unwrap();
    let selected = model.fills_in_window(range);
    assert_eq!(selected.len(), 3);
    let summary = FillAttribution::summarize(selected.iter()).unwrap();
    assert_eq!((summary.fills, summary.buys, summary.sells), (3, 2, 1));
    assert_eq!(
        summary.native_fees,
        BTreeMap::from([("BNB".into(), dec!(0.002)), ("USDT".into(), dec!(2.5))])
    );
    assert_eq!(
        model
            .fills_in_window(model.sample_window(1, 1).unwrap())
            .len(),
        2
    );
    assert!(
        model
            .fills_in_window(model.sample_window(0, 0).unwrap())
            .is_empty()
    );
    assert!(model.sample_window(2, 1).is_none());
    assert!(model.sample_window(0, 4).is_none());
    let all = FillAttribution::summarize(model.trades().iter()).unwrap();
    assert_eq!(all.unknown_fee_currency, 1);
    assert_eq!(all.native_fees, summary.native_fees);
}

#[test]
fn native_fee_overflow_refuses_summary_without_fabricating_total() {
    use apexes_ui::backtest_report::FillAttribution;
    let fixture = Fixture::new();
    let mut data = output();
    let fills = data["trades"].as_array_mut().unwrap();
    fills[0]["fee"] = json!(rust_decimal::Decimal::MAX.to_string());
    let mut other = fills[0].clone();
    other["fee"] = json!("1");
    fills.push(other);
    let id = fixture.result(&fixture.experiment("alpha", "dataset"), &data);
    let model = ReportModel::load(&fixture.store, &id).unwrap();
    assert_eq!(model.trades().len(), 2);
    assert_eq!(
        FillAttribution::summarize(model.trades().iter()),
        Err(ReportError::InvalidSeries)
    );
}

fn large_output(count: usize) -> Value {
    let mut data = output();
    let base = chrono::DateTime::parse_from_rfc3339("2026-01-01T00:00:00Z").unwrap();
    let timestamp = |i: usize| (base + chrono::TimeDelta::seconds((i / 2) as i64)).to_rfc3339();
    data["equity_curve"] = Value::Array(
        (0..count)
            .map(|i| {
                let equity = match i {
                    1234 => "500",
                    4321 => "-50",
                    _ => "100",
                };
                json!([timestamp(i), equity])
            })
            .collect(),
    );
    data["trades"] = Value::Array((0..count).map(|i| json!({
        "filled_at": timestamp(i),
        "symbol": if i % 2 == 0 { "BTCUSDT" } else { "ETHUSDT" },
        "venue": "Binance",
        "side": if i % 4 < 2 { "Buy" } else { "Sell" },
        "price": "100",
        "quantity": "1",
        "fee": if i % 4 == 0 { "-0.5" } else { "1" },
        "fee_currency": if i % 3 == 0 { Some("BNB") } else if i % 3 == 1 { Some("USDT") } else { None },
    })).collect());
    data
}

#[test]
fn plot_projection_preserves_extrema_and_exact_decimals_and_window() {
    use apexes_ui::backtest_report::{PLOT_POINT_LIMIT, PlotProjection, PlotSeries, SampleRange};
    let fixture = Fixture::new();
    let id = fixture.result(
        &fixture.experiment("large", "dataset"),
        &large_output(10_000),
    );
    let model = ReportModel::load(&fixture.store, &id).unwrap();
    let range = SampleRange::all(&model);
    for series in [PlotSeries::Equity, PlotSeries::Return, PlotSeries::Drawdown] {
        let projection = PlotProjection::new(&model, series, range).unwrap();
        assert!(projection.reduced());
        assert_eq!(projection.selected_samples, 10_000);
        assert!(projection.points.len() <= PLOT_POINT_LIMIT);
        assert_eq!(projection.points.len(), projection.indices.len());
        assert_eq!(projection.indices[0], 0);
        assert_eq!(projection.indices.last(), Some(&9999));
        assert!(projection.indices.contains(&4321));
        assert!(
            projection
                .points
                .windows(2)
                .all(|pair| pair[0][0] <= pair[1][0])
        );
        for (&index, point) in projection.indices.iter().zip(&projection.points) {
            assert_eq!(point[0], (index / 2) as f64);
            let expected = match series {
                PlotSeries::Equity => model.equity()[index].1,
                PlotSeries::Return => model.returns()[index],
                PlotSeries::Drawdown => model.drawdown()[index],
            };
            use rust_decimal::prelude::ToPrimitive;
            assert_eq!(point[1], expected.to_f64().unwrap());
        }
    }
    let equity = PlotProjection::new(&model, PlotSeries::Equity, range).unwrap();
    assert!(equity.indices.contains(&1234));
    assert_eq!(model.equity()[4321].1, dec!(-50));
    assert_eq!(model.drawdown()[4321], dec!(-110));
    let detail = PlotProjection::new(
        &model,
        PlotSeries::Equity,
        SampleRange {
            first: 4320,
            last: 4322,
        },
    )
    .unwrap();
    assert!(!detail.reduced());
    assert_eq!(detail.indices, [4320, 4321, 4322]);
    assert_eq!(detail.points[0][0], detail.points[1][0]);
    assert_eq!(detail.points[1][1], -50.0);
    assert!(
        PlotProjection::new(
            &model,
            PlotSeries::Return,
            SampleRange { first: 9, last: 8 }
        )
        .is_none()
    );
    assert!(
        PlotProjection::new(
            &model,
            PlotSeries::Return,
            SampleRange {
                first: 0,
                last: 10_000
            }
        )
        .is_none()
    );
}

#[test]
fn cached_fill_selection_preserves_chronology_exact_pages_and_native_fees() {
    use apexes_core::Side;
    use apexes_ui::backtest_report::{FILL_PAGE_SIZE, FillAttribution, FillFilter, FillSelection};
    let fixture = Fixture::new();
    let id = fixture.result(
        &fixture.experiment("large", "dataset"),
        &large_output(10_000),
    );
    let model = ReportModel::load(&fixture.store, &id).unwrap();
    let filter = FillFilter {
        symbol: "BTC".into(),
        side: Some(Side::Buy),
        window: model.sample_window(101, 3000),
    };
    let selection = FillSelection::new(&model, &filter);
    let expected: Vec<_> = model
        .trades()
        .iter()
        .filter(|trade| {
            trade.symbol.contains("BTC")
                && trade.side == Side::Buy
                && filter.window.unwrap().contains(trade.filled_at)
        })
        .collect();
    assert_eq!(selection.len(), expected.len());
    assert_eq!(
        selection.summary(),
        &FillAttribution::summarize(expected.iter().copied())
    );
    for page in 0..=selection.last_page() {
        let rows: Vec<_> = selection.page(&model, page).unwrap().collect();
        let first = page * FILL_PAGE_SIZE;
        let end = (first + FILL_PAGE_SIZE).min(expected.len());
        assert_eq!(rows.len(), end - first);
        for (actual, expected) in rows.iter().zip(&expected[first..end]) {
            assert!(std::ptr::eq(*actual, *expected));
        }
    }
    let last: Vec<_> = selection.page(&model, usize::MAX).unwrap().collect();
    assert_eq!(
        last.len(),
        expected.len() - selection.last_page() * FILL_PAGE_SIZE
    );
    let other_id = fixture.result(&fixture.experiment("other", "dataset"), &output());
    let other = ReportModel::load(&fixture.store, &other_id).unwrap();
    assert!(selection.page(&other, 0).is_none());
    let empty = FillSelection::new(
        &model,
        &FillFilter {
            symbol: "missing".into(),
            side: None,
            window: None,
        },
    );
    assert!(empty.is_empty());
    assert_eq!(empty.last_page(), 0);
    assert_eq!(empty.page(&model, usize::MAX).unwrap().count(), 0);
}

#[test]
fn large_comparison_renders_with_bounded_overview_and_repeated_frames() {
    use apexes_ui::backtest_report::{PLOT_POINT_LIMIT, PlotProjection, PlotSeries, SampleRange};
    let fixture = Fixture::new();
    let data = large_output(12_000);
    let alpha = fixture.result(&fixture.experiment("alpha-large", "dataset"), &data);
    let mut changed = data;
    changed["equity_curve"][1234][1] = json!("900");
    let beta = fixture.result(&fixture.experiment("beta-large", "dataset"), &changed);
    let primary = ReportModel::load(&fixture.store, &alpha).unwrap();
    let comparison = ReportModel::load(&fixture.store, &beta).unwrap();
    primary.compare(&comparison).unwrap();
    let range = SampleRange::all(&primary);
    let first = PlotProjection::new(&primary, PlotSeries::Return, range).unwrap();
    let second = PlotProjection::new(&comparison, PlotSeries::Return, range).unwrap();
    assert!(first.points.len() <= PLOT_POINT_LIMIT && second.points.len() <= PLOT_POINT_LIMIT);
    assert_ne!(first.points, second.points);
    let started = std::time::Instant::now();
    let mut harness =
        Harness::builder().build_eframe(|_cc| ReportApp::new(primary, Some(comparison)).unwrap());
    for _ in 0..5 {
        harness.step();
    }
    eprintln!(
        "synthetic large-report render: samples=12000 fills=12000 per report, five frames, elapsed_ms={}",
        started.elapsed().as_millis()
    );
}

#[test]
fn filtered_overflow_keeps_exact_rows_and_no_fabricated_summary() {
    use apexes_ui::backtest_report::{FillFilter, FillSelection};
    let fixture = Fixture::new();
    let mut data = output();
    let fills = data["trades"].as_array_mut().unwrap();
    fills[0]["fee"] = json!(rust_decimal::Decimal::MAX.to_string());
    let mut other = fills[0].clone();
    other["fee"] = json!("1");
    fills.push(other);
    let id = fixture.result(&fixture.experiment("overflow", "dataset"), &data);
    let model = ReportModel::load(&fixture.store, &id).unwrap();
    let selection = FillSelection::new(
        &model,
        &FillFilter {
            symbol: String::new(),
            side: None,
            window: None,
        },
    );
    assert_eq!(selection.summary(), &Err(ReportError::InvalidSeries));
    assert_eq!(selection.len(), 2);
    assert_eq!(selection.page(&model, 0).unwrap().count(), 2);
    assert!(selection.native_fee_page(0).is_none());
    assert_eq!(selection.breakdown().overflow_groups(), 1);
    assert_eq!(
        selection.breakdown().page(0)[0].fee,
        apexes_ui::backtest_report::GroupFee::Overflow
    );
    assert_eq!(selection.breakdown().page(0)[0].fills, 2);
}

#[test]
fn retained_breakdown_reconciles_exact_filtered_rows_and_preserves_unknown_fees() {
    use apexes_core::{Side, Venue};
    use apexes_ui::backtest_report::{FillFilter, FillSelection, GroupFee};
    let fixture = Fixture::new();
    let id = fixture.result(
        &fixture.experiment("groups", "dataset"),
        &large_output(10_000),
    );
    let model = ReportModel::load(&fixture.store, &id).unwrap();
    let filter = FillFilter {
        symbol: "BTC".into(),
        side: Some(Side::Buy),
        window: model.sample_window(101, 3000),
    };
    let selected = FillSelection::new(&model, &filter);
    let groups = selected.breakdown();
    assert_eq!(groups.fills(), selected.len());
    assert_eq!(groups.len(), 3);
    assert_eq!(groups.overflow_groups(), 0);
    let rows: Vec<_> = model
        .trades()
        .iter()
        .filter(|row| {
            row.symbol.contains("BTC")
                && row.side == Side::Buy
                && filter.window.unwrap().contains(row.filled_at)
        })
        .collect();
    for group in groups.page(0) {
        assert_eq!(group.venue, Venue::Binance);
        assert_eq!(group.symbol, "BTCUSDT");
        assert_eq!(group.side, Side::Buy);
        let matching: Vec<_> = rows
            .iter()
            .filter(|row| row.fee_currency == group.fee_currency)
            .collect();
        assert_eq!(group.fills, matching.len());
        assert_eq!(group.first_utc, matching.first().unwrap().filled_at);
        assert_eq!(group.last_utc, matching.last().unwrap().filled_at);
        let expected = if group.fee_currency.is_none() {
            GroupFee::Unrecorded
        } else {
            GroupFee::Total(matching.iter().map(|row| row.fee).sum())
        };
        assert_eq!(group.fee, expected);
    }
    assert_eq!(
        groups.unknown_fee_currency(),
        rows.iter().filter(|row| row.fee_currency.is_none()).count()
    );
    assert_eq!(
        groups.unknown_fee_currency(),
        selected.summary().as_ref().unwrap().unknown_fee_currency
    );
    let missing = FillSelection::new(
        &model,
        &FillFilter {
            symbol: "missing".into(),
            side: None,
            window: None,
        },
    );
    assert!(missing.breakdown().is_empty());
    assert!(missing.native_fee_page(usize::MAX).unwrap().is_empty());
}

#[test]
fn many_retained_groups_and_currencies_have_bounded_exact_pages() {
    use apexes_ui::backtest_report::{BREAKDOWN_PAGE_SIZE, FillFilter, FillSelection, GroupFee};
    let fixture = Fixture::new();
    let mut data = large_output(2_000);
    for (index, fill) in data["trades"]
        .as_array_mut()
        .unwrap()
        .iter_mut()
        .enumerate()
    {
        fill["symbol"] = json!(format!("SYM{index:06}"));
        fill["side"] = json!("Buy");
        fill["fee"] = json!("-0.25");
        fill["fee_currency"] = json!(format!("ASSET{index:06}"));
    }
    let id = fixture.result(&fixture.experiment("many-groups", "dataset"), &data);
    let model = ReportModel::load(&fixture.store, &id).unwrap();
    let selection = FillSelection::new(
        &model,
        &FillFilter {
            symbol: String::new(),
            side: None,
            window: None,
        },
    );
    let groups = selection.breakdown();
    assert_eq!(groups.len(), 2_000);
    assert_eq!(groups.last_page(), 79);
    assert_eq!(selection.native_fee_last_page(), 79);
    let mut index = 0;
    for page in 0..=groups.last_page() {
        let group_page = groups.page(page);
        let fee_page = selection.native_fee_page(page).unwrap();
        assert_eq!(group_page.len(), BREAKDOWN_PAGE_SIZE);
        assert_eq!(fee_page.len(), BREAKDOWN_PAGE_SIZE);
        for (group, (asset, total)) in group_page.iter().zip(fee_page) {
            assert_eq!(group.symbol, format!("SYM{index:06}"));
            assert_eq!(asset, &format!("ASSET{index:06}"));
            assert_eq!(group.fee_currency.as_ref(), Some(asset));
            assert_eq!(*total, dec!(-0.25));
            assert_eq!(group.fee, GroupFee::Total(*total));
            assert_eq!(group.fills, 1);
            index += 1;
        }
    }
    assert_eq!(index, 2_000);
    assert_eq!(groups.page(usize::MAX), groups.page(79));
    assert_eq!(
        selection.native_fee_page(usize::MAX),
        selection.native_fee_page(79)
    );
    let mut harness = Harness::builder().build_eframe(|_cc| ReportApp::new(model, None).unwrap());
    for _ in 0..3 {
        harness.step();
    }
}

#[test]
fn global_fee_overflow_does_not_erase_individually_valid_groups() {
    use apexes_ui::backtest_report::{FillFilter, FillSelection, GroupFee};
    let fixture = Fixture::new();
    let mut data = output();
    let fills = data["trades"].as_array_mut().unwrap();
    fills[0]["fee"] = json!(rust_decimal::Decimal::MAX.to_string());
    let mut other = fills[0].clone();
    other["fee"] = json!("1");
    other["symbol"] = json!("ETHUSDT");
    fills.push(other);
    let id = fixture.result(&fixture.experiment("independent-groups", "dataset"), &data);
    let model = ReportModel::load(&fixture.store, &id).unwrap();
    let selected = FillSelection::new(
        &model,
        &FillFilter {
            symbol: String::new(),
            side: None,
            window: None,
        },
    );
    assert!(selected.summary().is_err());
    assert!(selected.native_fee_page(0).is_none());
    assert_eq!(selected.breakdown().overflow_groups(), 0);
    let groups = selected.breakdown().page(0);
    assert_eq!(groups[0].fee, GroupFee::Total(rust_decimal::Decimal::MAX));
    assert_eq!(groups[1].fee, GroupFee::Total(dec!(1)));
}

/// Opt-in boundary qualification: independent safety ceilings must both be
/// tested, rather than forcing an impossible combined payload over 16 MiB.
fn limit_output(samples: usize, fills: usize) -> Value {
    let mut data = output();
    let base = chrono::DateTime::parse_from_rfc3339("2026-01-01T00:00:00Z").unwrap();
    let timestamp = |i: usize| (base + chrono::TimeDelta::seconds(i as i64)).to_rfc3339();
    data["equity_curve"] = Value::Array(
        (0..samples)
            .map(|i| json!([timestamp(i), if i % 2 == 0 { "100" } else { "99" }]))
            .collect(),
    );
    data["trades"] = Value::Array(
        (0..fills)
            .map(|i| {
                json!({
                    "filled_at": timestamp(i * samples / fills.max(1)),
                    "symbol": if i % 2 == 0 {"BTC"} else {"ETH"},
                    "venue":"Binance",
                    "side":if i % 4 < 2 {"Buy"} else {"Sell"},
                    "price":"1","quantity":"1","fee":"0"
                })
            })
            .collect(),
    );
    data["overall"]["trade_count"] = json!(fills);
    data
}

fn profile_retained_receipt(store: &ResearchStore, result_id: &str, label: &str) {
    // Keep one unmeasured warm-up separate from the three reported load-stage samples.
    let _ = ReportModel::load(store, result_id).unwrap();
    let samples: Vec<ReportLoadProfile> = (0..3)
        .map(|_| ReportModel::load_with_profile(store, result_id).unwrap().1)
        .collect();
    let first = samples[0];
    assert!(samples.iter().all(|sample| {
        sample.output_bytes == first.output_bytes
            && sample.equity_samples == first.equity_samples
            && sample.fill_rows == first.fill_rows
            && sample.total_nanos
                >= sample
                    .receipt_verification_nanos
                    .saturating_add(sample.output_decode_nanos)
                    .saturating_add(sample.validation_projection_nanos)
    }));
    eprintln!(
        "report receipt-stage profile {label}: result_id={result_id}, output_bytes={}, equity_samples={}, fill_rows={}, raw_samples={}",
        first.output_bytes,
        first.equity_samples,
        first.fill_rows,
        serde_json::to_string(&samples).unwrap()
    );
}

fn profile_retained_pair(primary: ReportModel, comparison: ReportModel, label: &str) {
    use apexes_core::Side;
    use apexes_ui::backtest_report::{
        FillFilter, FillSelection, SampleRange, TradeActivityProjection,
    };
    let samples = primary.equity().len();
    let fills = primary.trades().len();
    let comparison_fills = comparison.trades().len();
    assert_eq!(comparison.equity().len(), samples);
    let range = SampleRange::all(&primary);
    for model in [&primary, &comparison] {
        let selected = TradeActivityProjection::new(model, range).unwrap();
        assert_eq!(selected.selected_fills, model.trades().len());
        assert_eq!(
            selected.selected_buys + selected.selected_sells,
            model.trades().len()
        );
        let subset =
            TradeActivityProjection::filtered(model, range, "BTC", Some(Side::Buy)).unwrap();
        let exact = FillSelection::new(
            model,
            &FillFilter {
                symbol: "BTC".into(),
                side: Some(Side::Buy),
                window: model.sample_window(range.first, range.last),
            },
        );
        assert_eq!(subset.selected_fills, exact.len());
    }
    let started = std::time::Instant::now();
    let mut harness =
        Harness::builder().build_eframe(|_cc| ReportApp::new(primary, Some(comparison)).unwrap());
    harness.step();
    let first_ms = started.elapsed().as_millis();
    let started = std::time::Instant::now();
    for _ in 0..20 {
        harness.step();
    }
    let warm_ms = started.elapsed().as_millis();
    // Exercise retained comparison selection and the inclusive time-window
    // control against the full-size receipt after the warm-frame run.
    let started = std::time::Instant::now();
    harness.get_by_label("Show comparison fills").click();
    harness.run();
    let comparison_fill_toggle_us = started.elapsed().as_micros();
    assert!(
        harness
            .query_all_by_label_contains(&format!(
                "Filtered fills: {} ({} buys, {} sells)",
                fills,
                fills / 2,
                fills / 2
            ))
            .next()
            .is_some()
    );

    let started = std::time::Instant::now();
    harness
        .get_by_label("Filter fills by equity sample window (inclusive UTC)")
        .click();
    harness.run();
    let fill_window_toggle_us = started.elapsed().as_micros();
    assert!(
        harness
            .query_all_by_label_contains(&format!(
                "Filtered fills: {} ({} buys, {} sells)",
                fills,
                fills / 2,
                fills / 2
            ))
            .next()
            .is_some()
    );

    eprintln!(
        "report profile {label}: samples={samples}, primary_fills={fills}, comparison_fills={comparison_fills}, init_and_first_frame_ms={first_ms}, warm_20_frames_ms={warm_ms}, comparison_fill_toggle_us={comparison_fill_toggle_us}, fill_window_toggle_us={fill_window_toggle_us}"
    );
}

#[test]
#[ignore = "large retained receipts; run explicitly for capacity profiling"]
fn retained_report_independent_capacity_limits() {
    let fixture = Fixture::new();
    // Exercise the 100k sample bound with high-cardinality drawdown episodes.
    // The research store encodes nested byte arrays with a separate 64 MiB
    // artifact ceiling; use a large retainable fill-heavy payload independently.
    for (samples, fills, label) in [(100_000, 20_000, "sample-limit"), (4, 40_000, "fill-heavy")] {
        let start = std::time::Instant::now();
        let data = limit_output(samples, fills);
        let bytes = serde_json::to_vec(&data).unwrap().len();
        assert!(
            bytes <= 16 * 1024 * 1024,
            "fixture exceeds viewer byte limit: {bytes}"
        );
        let id = fixture.result(&fixture.experiment(label, "limit-dataset"), &data);
        let mut changed = data;
        changed["equity_curve"][1][1] = json!("98");
        let other = fixture.result(
            &fixture.experiment(&format!("{label}-comparison"), "limit-dataset"),
            &changed,
        );
        drop(changed);
        let retain_ms = start.elapsed().as_millis();
        profile_retained_receipt(&fixture.store, &id, &format!("{label}-primary"));
        profile_retained_receipt(&fixture.store, &other, &format!("{label}-comparison"));
        let start = std::time::Instant::now();
        let primary = ReportModel::load(&fixture.store, &id).unwrap();
        let comparison = ReportModel::load(&fixture.store, &other).unwrap();
        assert_eq!(primary.equity().len(), samples);
        assert_eq!(primary.trades().len(), fills);
        eprintln!(
            "report profile {label}: retained_bytes={bytes}, retain_pair_ms={retain_ms}, load_pair_ms={}",
            start.elapsed().as_millis()
        );
        profile_retained_pair(primary, comparison, label);
    }
}

#[test]
fn shared_side_filter_updates_activity_and_exact_fill_views() {
    let fixture = Fixture::new();
    let mut primary = output();
    let mut sell = primary["trades"][0].clone();
    sell["side"] = json!("Sell");
    primary["trades"].as_array_mut().unwrap().push(sell.clone());
    let mut comparison = primary.clone();
    comparison["trades"].as_array_mut().unwrap().push(sell);
    let a = fixture.result(&fixture.experiment("filter-primary", "dataset"), &primary);
    let b = fixture.result(
        &fixture.experiment("filter-comparison", "dataset"),
        &comparison,
    );
    let a = ReportModel::load(&fixture.store, &a).unwrap();
    let b = ReportModel::load(&fixture.store, &b).unwrap();
    let mut harness = Harness::builder()
        .with_size([1400.0, 1800.0])
        .build_eframe(|_cc| ReportApp::new(a, Some(b)).unwrap());
    harness.run();
    assert!(
        harness
            .query_all_by_label_contains(
                "Primary: 2 (1 buys, 1 sells); comparison: 3 (1 buys, 2 sells)"
            )
            .next()
            .is_some()
    );
    assert!(
        harness
            .query_all_by_label_contains("Filtered fills: 2 (1 buys, 1 sells)")
            .next()
            .is_some()
    );
    // The selectable side control is the first exact Sell label; the
    // subsequent table contains a retained row with the same side.
    harness.query_all_by_label("Sell").next().unwrap().click();
    harness.run();
    assert!(
        harness
            .query_all_by_label_contains(
                "Primary: 1 (0 buys, 1 sells); comparison: 2 (0 buys, 2 sells)"
            )
            .next()
            .is_some()
    );
    assert!(
        harness
            .query_all_by_label_contains("Filtered fills: 1 (0 buys, 1 sells)")
            .next()
            .is_some()
    );
    harness.get_by_label("Show comparison fills").click();
    harness.run();
    assert!(
        harness
            .query_all_by_label_contains("Filtered fills: 2 (0 buys, 2 sells)")
            .next()
            .is_some()
    );
    harness.get_by_label("Show comparison fills").click();
    harness.run();
    assert!(
        harness
            .query_all_by_label_contains("Filtered fills: 1 (0 buys, 1 sells)")
            .next()
            .is_some()
    );
    harness.get_by_label("All sides").click();
    harness.run();
    assert!(
        harness
            .query_all_by_label_contains(
                "Primary: 2 (1 buys, 1 sells); comparison: 3 (1 buys, 2 sells)"
            )
            .next()
            .is_some()
    );
}

#[test]
fn selected_period_exact_indices_and_inclusive_fill_boundaries() {
    use apexes_ui::backtest_report::{PeriodSummary, SampleRange};
    let fixture = Fixture::new();
    let mut data = output();
    data["equity_curve"] = json!([
        ["2026-01-01T00:00:00Z", "100"],
        ["2026-01-01T00:01:00Z", "120"],
        ["2026-01-01T00:01:00Z", "90"],
        ["2026-01-01T00:02:00Z", "99"],
        ["2026-01-01T00:03:00Z", "110"]
    ]);
    let fill = data["trades"][0].clone();
    let mut before = fill.clone();
    before["filled_at"] = json!("2026-01-01T00:00:00Z");
    let mut boundary = fill.clone();
    boundary["side"] = json!("Sell");
    let mut end = fill.clone();
    end["filled_at"] = json!("2026-01-01T00:02:00Z");
    let mut after = fill.clone();
    after["filled_at"] = json!("2026-01-01T00:03:00Z");
    data["trades"] = json!([before, fill, boundary, end, after]);
    let id = fixture.result(&fixture.experiment("period", "dataset"), &data);
    let model = ReportModel::load(&fixture.store, &id).unwrap();
    let summary = PeriodSummary::new(&model, SampleRange { first: 2, last: 3 }).unwrap();
    assert_eq!(summary.samples, 2);
    assert_eq!(summary.first.value, dec!(90));
    assert_eq!(summary.last.value, dec!(99));
    assert_eq!(summary.return_percent, Some(dec!(10)));
    assert_eq!(summary.drawdown.unwrap().percent, dec!(0));
    assert_eq!(
        (summary.fill_count, summary.buy_count, summary.sell_count),
        (3, 2, 1)
    );
    let same_time = PeriodSummary::new(&model, SampleRange { first: 2, last: 2 }).unwrap();
    assert_eq!((same_time.samples, same_time.fill_count), (1, 2));
    assert_eq!(same_time.first.index, 2);
    assert_eq!(same_time.return_percent, Some(dec!(0)));
    assert!(PeriodSummary::new(&model, SampleRange { first: 4, last: 5 }).is_none());
    assert_eq!(model.drawdown()[2], dec!(-25));
}

#[test]
fn selected_period_comparison_uses_each_receipts_own_base() {
    use apexes_ui::backtest_report::{PeriodSummary, SampleRange};
    let fixture = Fixture::new();
    let first = fixture.result(&fixture.experiment("primary", "dataset"), &output());
    let mut other = output();
    other["equity_curve"][1][1] = json!("180");
    other["equity_curve"][2][1] = json!("90");
    other["equity_curve"][3][1] = json!("180");
    let second = fixture.result(&fixture.experiment("comparison", "dataset"), &other);
    let primary = ReportModel::load(&fixture.store, &first).unwrap();
    let comparison = ReportModel::load(&fixture.store, &second).unwrap();
    primary.compare(&comparison).unwrap();
    let range = SampleRange { first: 1, last: 2 };
    let a = PeriodSummary::new(&primary, range).unwrap();
    let b = PeriodSummary::new(&comparison, range).unwrap();
    assert_eq!(a.return_percent, Some(dec!(-25)));
    assert_eq!(b.return_percent, Some(dec!(-50)));
    assert_eq!(a.drawdown.unwrap().percent, dec!(-25));
    assert_eq!(b.drawdown.unwrap().percent, dec!(-50));
    assert_eq!((a.first.at, a.last.at), (b.first.at, b.last.at));
}

#[test]
fn selected_period_panel_expands_and_exposes_exact_inspection() {
    let fixture = Fixture::new();
    let id = fixture.result(&fixture.experiment("period-panel", "dataset"), &output());
    let model = ReportModel::load(&fixture.store, &id).unwrap();
    let mut harness = Harness::builder().build_eframe(|_cc| ReportApp::new(model, None).unwrap());
    harness.step();
    harness
        .get_by_label("Selected-period exact summary")
        .click();
    for _ in 0..4 {
        harness.step();
    }
    assert!(
        harness
            .query_all_by_label_contains("Worst selected-window drawdown")
            .next()
            .is_some()
    );
    assert!(
        harness
            .query_all_by_label_contains("Inclusive UTC fill rows")
            .next()
            .is_some()
    );
    assert!(harness.query_all_by_label_contains("-25").next().is_some());
    harness.get_by_label("Inspect drawdown trough").click();
    harness.step();
    assert!(
        harness
            .query_all_by_label_contains("sample 2")
            .next()
            .is_some()
    );
}
