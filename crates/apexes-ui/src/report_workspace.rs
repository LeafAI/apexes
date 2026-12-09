//! Operator-shell entry point for immutable retained backtest reports.
//!
//! Report loading runs on the shell worker so opening a large local receipt
//! never blocks session controls or the UI event loop.

use crate::report_worker::{
    LoadedReport, ReportCompletion, ReportKind, ReportRequest, ReportSelection, ReportWorker,
};

#[derive(Default)]
pub struct ReportWorkspace {
    kind: ReportKind,
    store_path: String,
    primary_id: String,
    comparison_id: String,
    pending: Option<ReportRequest>,
    notice: Option<String>,
    report: Option<LoadedReport>,
}

impl ReportWorkspace {
    pub fn set_kind(&mut self, kind: ReportKind) {
        if self.kind != kind {
            self.kind = kind;
            if kind == ReportKind::WalkForward {
                self.comparison_id.clear();
            }
            self.invalidate("Report kind changed; load the exact retained result.");
        }
    }

    pub fn set_selection(
        &mut self,
        store_path: impl Into<String>,
        primary_id: impl Into<String>,
        comparison_id: impl Into<String>,
    ) {
        let previous = self.selection();
        self.store_path = store_path.into();
        self.primary_id = primary_id.into();
        self.comparison_id = comparison_id.into();
        if self.selection() != previous {
            self.invalidate("Selection changed; load the exact retained result.");
        }
    }

    fn selection(&self) -> Result<ReportSelection, &'static str> {
        let comparison = match self.kind {
            ReportKind::Backtest => self.comparison_id.as_str(),
            ReportKind::WalkForward => "",
        };
        ReportSelection::new_with_kind(self.kind, &self.store_path, &self.primary_id, comparison)
    }

    fn invalidate(&mut self, notice: &str) {
        self.pending = None;
        self.report = None;
        self.notice = Some(notice.into());
    }

    pub fn is_loading(&self) -> bool {
        self.pending.is_some()
    }

    pub fn has_report(&self) -> bool {
        self.report.is_some()
    }

    pub fn notice(&self) -> Option<&str> {
        self.notice.as_deref()
    }

    pub fn complete(&mut self, completion: ReportCompletion) {
        if self.pending.as_ref() != Some(&completion.request)
            || self.selection().as_ref() != Ok(&completion.request.selection)
        {
            return;
        }
        self.pending = None;
        match completion.result {
            Ok(report)
                if report.kind() == completion.request.selection.kind()
                    && report.result_ids()
                        == (
                            completion.request.selection.primary(),
                            completion.request.selection.comparison(),
                        ) =>
            {
                self.report = Some(report);
                self.notice = Some("Loaded exact retained result evidence (read-only).".into());
            }
            Ok(_) => self.invalidate("Verified report identities differ from the selection."),
            Err(message) => self.invalidate(&message),
        }
    }

    pub fn show(&mut self, ui: &mut egui::Ui, worker: &ReportWorker) {
        ui.heading("Interactive backtest reports");
        ui.label("Read-only research evidence. Loading a report never runs a strategy or connects to an exchange.");
        ui.group(|ui| {
            ui.strong("Select immutable result evidence");
            let mut selected_kind = self.kind;
            ui.horizontal(|ui| {
                ui.label("Report kind:");
                ui.selectable_value(&mut selected_kind, ReportKind::Backtest, "Backtest report");
                ui.selectable_value(
                    &mut selected_kind,
                    ReportKind::WalkForward,
                    "Walk-forward validation",
                );
            });
            self.set_kind(selected_kind);
            let previous = self.selection();
            ui.label("Existing research store directory");
            ui.add(
                egui::TextEdit::singleline(&mut self.store_path)
                    .desired_width(f32::INFINITY)
                    .hint_text("/path/to/research-artifacts"),
            );
            ui.label(match self.kind {
                ReportKind::Backtest => "Primary result ID (exact immutable receipt)",
                ReportKind::WalkForward => "Validation result ID (exact immutable receipt)",
            });
            ui.add(
                egui::TextEdit::singleline(&mut self.primary_id)
                    .desired_width(f32::INFINITY)
                    .hint_text("64-character result artifact ID"),
            );
            if self.kind == ReportKind::Backtest {
                ui.label("Optional comparison result ID");
                ui.add(
                    egui::TextEdit::singleline(&mut self.comparison_id)
                        .desired_width(f32::INFINITY)
                        .hint_text("leave blank for a single report"),
                );
            } else {
                ui.weak("Walk-forward validation inspects a single immutable validation receipt.");
            }
            if self.selection() != previous {
                self.invalidate("Selection changed; load the exact retained result.");
            }
            let load_label = match self.kind {
                ReportKind::Backtest => "Load retained report",
                ReportKind::WalkForward => "Load walk-forward validation",
            };
            let load = ui.add_enabled(!worker.busy(), egui::Button::new(load_label));
            if load.clicked() {
                self.submit_load(worker);
            }
        });
        if worker.busy() {
            ui.horizontal(|ui| {
                ui.spinner();
                if self.is_loading() {
                    ui.label("Verifying selected receipt and loading report…");
                    if ui.button("Discard pending report").clicked() {
                        self.invalidate(
                            "Pending report discarded; verification may still be finishing.",
                        );
                    }
                } else {
                    ui.label("Previous verification finishing; its result will be discarded.");
                }
            });
        }
        if let Some(notice) = &self.notice {
            ui.weak(notice);
        }
        if self.report.is_some() {
            if ui.button("Clear loaded report").clicked() {
                self.invalidate("Report cleared.");
            }
            ui.separator();
            if let Some(report) = &mut self.report {
                report.show(ui);
            }
        }
    }

    fn submit_load(&mut self, worker: &ReportWorker) {
        if worker.busy() {
            return;
        }
        self.invalidate("Verifying immutable result evidence…");
        let selection = match self.selection() {
            Ok(selection) => selection,
            Err(message) => {
                self.notice = Some(message.into());
                return;
            }
        };
        let request = ReportRequest::new(selection);
        match worker.submit(request.clone()) {
            Ok(()) => self.pending = Some(request),
            Err(message) => self.notice = Some(message.into()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::backtest_report::{ReportApp, ReportModel};
    use apexes_backtest::{
        BacktestConfig, CostModel, FlatFeeSchedule, InMemoryMarketDataSource, OrderIntent,
        ReplaySpeed, Strategy, StrategyContext, run_backtest,
    };
    use apexes_core::{
        AssetClass, DepthUpdate, Instrument, MarketEvent, MarketType, OrderType, PriceLevel, Side,
        TradeEvent, Venue,
    };
    use apexes_research::{Artifact, ArtifactKind, Experiment, ResearchStore};
    use apexes_strategy::OrderRouting as StrategyOrderRouting;
    use chrono::{NaiveDate, TimeZone, Utc};
    use egui_kittest::{Harness, kittest::Queryable};
    use rust_decimal_macros::dec;
    use serde_json::json;
    use std::collections::BTreeMap;
    use std::collections::HashMap;
    use std::time::{Duration, Instant};
    use uuid::Uuid;

    struct Fixture {
        root: std::path::PathBuf,
        store: ResearchStore,
    }

    impl Fixture {
        fn new() -> Self {
            let root =
                std::env::temp_dir().join(format!("apexes-report-workspace-{}", Uuid::new_v4()));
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
                retain(ArtifactKind::Hypothesis, "report"),
                retain(ArtifactKind::Configuration, "fees"),
                "operator-report-test-runtime",
                7,
            )
            .unwrap()
        }

        fn result(&self, strategy: &str, dataset: &str) -> String {
            let experiment = self.experiment(strategy, dataset);
            self.store
                .run(&experiment, |_| {
                    Ok(serde_json::to_vec(&json!({
                        "overall": {
                            "total_pnl":"1", "sharpe":"0", "sortino":"0", "calmar":"0",
                            "max_drawdown":"0", "win_rate":"1", "profit_factor":"1",
                            "turnover":"1", "trade_count":1
                        },
                        "equity_curve":[
                            ["2026-01-01T00:00:00Z","100"],
                            ["2026-01-01T00:01:00Z","101"]
                        ],
                        "trades":[{
                            "filled_at":"2026-01-01T00:01:00Z", "symbol":"BTCUSDT",
                            "venue":"Binance", "side":"Buy", "price":"100",
                            "quantity":"0.01", "fee":"0.001", "fee_currency":"BNB"
                        }]
                    }))
                    .unwrap())
                })
                .unwrap()
        }
    }

    impl Drop for Fixture {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.root);
        }
    }

    #[test]
    fn selection_requires_existing_store_and_distinct_exact_ids() {
        let mut workspace = ReportWorkspace::default();
        workspace.set_selection("  ", "primary", "");
        let worker = ReportWorker::spawn();
        workspace.submit_load(&worker);
        assert!(!workspace.is_loading());
        assert!(
            workspace
                .notice()
                .unwrap()
                .contains("existing research store")
        );
        workspace.set_selection("/tmp/store", "same", "same");
        workspace.submit_load(&worker);
        assert!(!workspace.is_loading());
        assert!(workspace.notice().unwrap().contains("distinct"));
    }

    #[test]
    fn worker_loads_exact_retained_results_and_refuses_incompatible_comparison() {
        let fixture = Fixture::new();
        let primary = fixture.result("primary", "dataset");
        let comparison = fixture.result("comparison", "dataset");
        let worker = ReportWorker::spawn();
        let mut workspace = ReportWorkspace::default();
        workspace.set_selection(fixture.root.display().to_string(), &primary, comparison);
        workspace.submit_load(&worker);
        workspace.complete(wait(&worker));
        assert!(workspace.has_report());

        let incompatible = fixture.result("other", "different-dataset");
        workspace.set_selection(fixture.root.display().to_string(), &primary, incompatible);
        assert!(!workspace.has_report());
        workspace.submit_load(&worker);
        workspace.complete(wait(&worker));
        assert!(!workspace.has_report());
        assert!(
            workspace
                .notice()
                .unwrap()
                .contains("cannot be displayed together")
        );

        let missing_store = fixture.root.join("missing-store");
        workspace.set_selection(missing_store.display().to_string(), primary, "");
        workspace.submit_load(&worker);
        workspace.complete(wait(&worker));
        assert!(!workspace.has_report());
        assert!(
            !missing_store.exists(),
            "opening a report must not create a store"
        );
    }

    fn wait(worker: &ReportWorker) -> ReportCompletion {
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            if let Some(result) = worker.poll() {
                return result;
            }
            assert!(Instant::now() < deadline, "report worker timed out");
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    fn loaded_workspace(fixture: &Fixture, id: &str, report: LoadedReport) -> ReportWorkspace {
        let mut workspace = ReportWorkspace::default();
        workspace.set_selection(fixture.root.display().to_string(), id, "");
        let request = ReportRequest::new(workspace.selection().unwrap());
        workspace.pending = Some(request.clone());
        workspace.complete(ReportCompletion {
            request,
            result: Ok(report),
        });
        assert!(workspace.has_report());
        workspace
    }
    struct ReportHarnessApp {
        workspace: ReportWorkspace,
        worker: ReportWorker,
    }

    impl eframe::App for ReportHarnessApp {
        fn ui(&mut self, ui: &mut egui::Ui, _frame: &mut eframe::Frame) {
            self.workspace.show(ui, &self.worker);
        }
    }

    #[test]
    fn loaded_report_renders_inside_the_operator_workspace() {
        let fixture = Fixture::new();
        let id = fixture.result("embedded", "dataset");
        let model = ReportModel::load(&fixture.store, &id).unwrap();
        let workspace = loaded_workspace(
            &fixture,
            &id,
            LoadedReport::Backtest(Box::new(ReportApp::new(model, None).unwrap())),
        );
        let worker = ReportWorker::spawn();
        let mut harness =
            Harness::builder().build_eframe(move |_cc| ReportHarnessApp { workspace, worker });
        harness.step();
        assert!(
            harness
                .query_all_by_label_contains("Retained backtest report")
                .next()
                .is_some()
        );
        assert!(
            harness
                .query_all_by_label_contains("Receipt integrity inspected")
                .next()
                .is_some()
        );
        assert!(
            harness
                .query_all_by_label_contains("Cumulative fills by side")
                .next()
                .is_some()
        );
    }
    struct BuyOnceStrategy {
        bought: bool,
    }

    impl Strategy for BuyOnceStrategy {
        fn on_market_event(
            &mut self,
            event: &MarketEvent,
            _context: &StrategyContext,
        ) -> Vec<OrderIntent> {
            if self.bought {
                return Vec::new();
            }
            if let MarketEvent::Trade(trade) = event {
                self.bought = true;
                return vec![OrderIntent {
                    reduce_only: false,
                    symbol: trade.symbol.clone(),
                    venue: trade.venue,
                    asset_class: AssetClass::Spot,
                    side: Side::Buy,
                    order_type: OrderType::Market,
                    quantity: dec!(0.1),
                    price: None,
                    stop_price: None,
                    execution_algo: None,
                    routing: StrategyOrderRouting::Fixed,
                    leverage: None,
                    margin_mode: None,
                }];
            }
            Vec::new()
        }
    }

    #[tokio::test]
    async fn actual_backtest_execution_receipt_renders_in_operator_report_workspace() {
        let fixture = Fixture::new();
        let t0 = Utc.with_ymd_and_hms(2026, 1, 1, 0, 0, 0).unwrap();
        let events = vec![
            MarketEvent::Depth(DepthUpdate {
                source: None,
                asset_class: None,
                symbol: "BTCUSDT".into(),
                venue: Venue::Binance,
                bids: Vec::new(),
                asks: vec![PriceLevel {
                    price: dec!(65000),
                    quantity: dec!(10),
                }],
                sequence: Some(1),
                source_range: None,
                is_snapshot: true,
                timestamp: t0,
            }),
            MarketEvent::Trade(TradeEvent {
                symbol: "BTCUSDT".into(),
                venue: Venue::Binance,
                price: dec!(65000),
                quantity: dec!(1),
                side: Some(Side::Buy),
                trade_id: Some("report-fill-1".into()),
                timestamp: t0 + chrono::Duration::seconds(1),
            }),
        ];
        let instrument = Instrument::new(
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
        .unwrap();
        let config = BacktestConfig {
            instruments: vec![instrument],
            date_range: NaiveDate::from_ymd_opt(2026, 1, 1).unwrap()
                ..NaiveDate::from_ymd_opt(2026, 1, 2).unwrap(),
            initial_balances: HashMap::from([("USDT".into(), dec!(10000))]),
            cost_model: CostModel {
                fee_schedule: Box::new(FlatFeeSchedule {
                    maker_bps: dec!(0),
                    taker_bps: dec!(10),
                }),
                funding_rate_bps: None,
            },
            speed: ReplaySpeed::AsFastAsPossible,
            queue_position_factor: dec!(0),
            risk_free_return: dec!(0),
            margin_tiers: HashMap::new(),
            market_condition_config: None,
            control: None,
        };
        let report = run_backtest(
            config,
            &apexes_core::registry::Registry::new(),
            InMemoryMarketDataSource::new(events),
            BuyOnceStrategy { bought: false },
        )
        .await
        .unwrap();
        assert_eq!(report.trades.len(), 1);
        assert!(!report.equity_curve.is_empty());

        let experiment = fixture.experiment("actual-run", "synthetic-dataset");
        let result_id = fixture
            .store
            .run(&experiment, |_| Ok(serde_json::to_vec(&report).unwrap()))
            .unwrap();
        let model = ReportModel::load(&fixture.store, &result_id).unwrap();
        assert_eq!(model.trades().len(), 1);
        assert!(!model.equity().is_empty());

        let workspace = loaded_workspace(
            &fixture,
            &result_id,
            LoadedReport::Backtest(Box::new(ReportApp::new(model, None).unwrap())),
        );
        let worker = ReportWorker::spawn();
        let mut harness =
            Harness::builder().build_eframe(move |_cc| ReportHarnessApp { workspace, worker });
        harness.step();
        assert!(
            harness
                .query_all_by_label_contains("Retained backtest report")
                .next()
                .is_some()
        );
        assert!(
            harness
                .query_all_by_label_contains("Receipt integrity inspected")
                .next()
                .is_some()
        );
    }
    mod request_tests {
        include!("report_workspace/request_tests.rs");
    }
}
