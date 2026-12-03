use std::collections::BTreeMap;
use std::path::PathBuf;

use apexes_research::{Artifact, ArtifactKind, Experiment, ResearchStore};
use apexes_ui::backtest_report::{ReportApp, ReportError, ReportModel};
use egui_kittest::Harness;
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
fn retained_report_and_comparison_render_headlessly() {
    let fixture = Fixture::new();
    let alpha = fixture.result(&fixture.experiment("alpha", "dataset"), &output());
    let beta = fixture.result(&fixture.experiment("beta", "dataset"), &output());
    let primary = ReportModel::load(&fixture.store, &alpha).unwrap();
    let comparison = ReportModel::load(&fixture.store, &beta).unwrap();
    let mut harness =
        Harness::builder().build_eframe(|_cc| ReportApp::new(primary, Some(comparison)).unwrap());
    harness.step();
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
