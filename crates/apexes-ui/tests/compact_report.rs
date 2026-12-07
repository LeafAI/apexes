//! Exercise the real retained report admission boundary using compact receipts.
use apexes_core::Side;
use apexes_research::{Artifact, ArtifactKind, Experiment, ResearchStore};
use apexes_ui::backtest_report::{
    FillFilter, FillSelection, ReportApp, ReportModel, SampleRange, TradeActivityProjection,
};
use egui_kittest::{Harness, kittest::Queryable};
use serde_json::json;
use std::collections::BTreeMap;
use std::path::PathBuf;

struct Cleanup(PathBuf);
impl Drop for Cleanup {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[test]
#[ignore = "large retained receipt; run explicitly with sufficient temporary storage"]
fn complete_100000_fill_report_retains_and_renders_without_raising_limits() {
    let root = Cleanup(
        std::env::temp_dir().join(format!("apexes-compact-report-{}", uuid::Uuid::new_v4())),
    );
    let store = ResearchStore::new(&root.0).unwrap();
    let input = |kind, name: &str| {
        store
            .put(
                &Artifact::new(kind, name, "1", BTreeMap::new(), name.as_bytes().to_vec()).unwrap(),
            )
            .unwrap()
    };
    let experiment = Experiment::new(
        input(ArtifactKind::Strategy, "strategy"),
        input(ArtifactKind::Dataset, "dataset"),
        input(ArtifactKind::Hypothesis, "hypothesis"),
        input(ArtifactKind::Configuration, "config"),
        "synthetic-compact-report",
        42,
    )
    .unwrap();
    let count = 100_000;
    let timestamps = [
        "2026-01-01T00:00:00Z",
        "2026-01-01T00:00:01Z",
        "2026-01-01T00:00:02Z",
        "2026-01-01T00:00:03Z",
    ];
    let payload = json!({
        "overall": {"total_pnl":"0","sharpe":"0","sortino":"0","calmar":"0","max_drawdown":"0",
            "win_rate":"0","profit_factor":"0","turnover":"0","trade_count":count},
        "equity_curve":timestamps.iter().map(|t|json!([t,"100"])).collect::<Vec<_>>(),
        "trades": (0..count).map(|i|json!({
            "filled_at":timestamps[i*4/count], "symbol":if i%2==0 {"BTC"} else {"ETH"},
            "venue":"Binance", "side":if i%4<2 {"Buy"} else {"Sell"},
            "price":"1","quantity":"1","fee":"0"
        })).collect::<Vec<_>>()
    });
    let output = serde_json::to_vec(&payload).unwrap();
    drop(payload);
    assert!(output.len() < 16 * 1024 * 1024);
    let started = std::time::Instant::now();
    let id = store.run(&experiment, |_| Ok(output.clone())).unwrap();
    let retain_ms = started.elapsed().as_millis();
    let artifact = store.get(&id).unwrap();
    assert_eq!(artifact.revision(), "2");
    let encoded_bytes = std::fs::metadata(root.0.join(format!("{id}.json")))
        .unwrap()
        .len();
    assert!(encoded_bytes <= 64 * 1024 * 1024);
    assert_eq!(store.inspect_result(&id).unwrap().output(), output);
    drop(artifact);
    let started = std::time::Instant::now();
    let model = ReportModel::load(&store, &id).unwrap();
    let load_ms = started.elapsed().as_millis();
    assert_eq!(model.trades().len(), count);
    assert_eq!(model.equity().len(), 4);
    let range = SampleRange::all(&model);
    let activity = TradeActivityProjection::new(&model, range).unwrap();
    assert_eq!(activity.selected_fills, count);
    assert_eq!(activity.selected_buys, 50_000);
    assert_eq!(activity.selected_sells, 50_000);
    let filtered = FillSelection::new(
        &model,
        &FillFilter {
            symbol: "BTC".into(),
            side: Some(Side::Buy),
            window: model.sample_window(range.first, range.last),
        },
    );
    assert_eq!(filtered.len(), 25_000);
    assert_eq!(filtered.summary().as_ref().unwrap().fills, 25_000);
    let started = std::time::Instant::now();
    let mut harness = Harness::builder()
        .with_size([1400.0, 1800.0])
        .build_eframe(|_cc| ReportApp::new(model, None).unwrap());
    harness.step();
    assert!(
        harness
            .query_all_by_label_contains("Primary: 100000 (50000 buys, 50000 sells)")
            .next()
            .is_some()
    );
    let first_ms = started.elapsed().as_millis();
    eprintln!(
        "compact retained report: output_bytes={}, artifact_bytes={encoded_bytes}, retention_ms={retain_ms}, admission_ms={load_ms}, first_frame_ms={first_ms}",
        output.len()
    );
}
