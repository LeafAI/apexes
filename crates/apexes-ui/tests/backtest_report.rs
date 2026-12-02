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
