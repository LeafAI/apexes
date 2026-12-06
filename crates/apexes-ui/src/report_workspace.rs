//! Operator-shell entry point for immutable retained backtest reports.
//!
//! Report loading runs on the shell worker so opening a large local receipt
//! never blocks session controls or the UI event loop.

use crate::backtest_report::ReportApp;
use crate::shell::{Worker, WorkerJob};

#[derive(Default)]
pub struct ReportWorkspace {
    store_path: String,
    primary_id: String,
    comparison_id: String,
    loading: bool,
    notice: Option<String>,
    report: Option<ReportApp>,
}

impl ReportWorkspace {
    pub fn set_selection(
        &mut self,
        store_path: impl Into<String>,
        primary_id: impl Into<String>,
        comparison_id: impl Into<String>,
    ) {
        self.store_path = store_path.into();
        self.primary_id = primary_id.into();
        self.comparison_id = comparison_id.into();
    }

    pub fn is_loading(&self) -> bool {
        self.loading
    }

    pub fn has_report(&self) -> bool {
        self.report.is_some()
    }

    pub fn notice(&self) -> Option<&str> {
        self.notice.as_deref()
    }

    pub fn loaded(&mut self, report: ReportApp) {
        self.loading = false;
        self.report = Some(report);
        self.notice = Some("Loaded exact retained result evidence (read-only).".into());
    }

    pub fn failed(&mut self, message: String) {
        self.loading = false;
        self.notice = Some(message);
    }

    pub fn show(&mut self, ui: &mut egui::Ui, worker: &Worker) {
        ui.heading("Interactive backtest reports");
        ui.label("Read-only research evidence. Loading a report never runs a strategy or connects to an exchange.");
        ui.group(|ui| {
            ui.strong("Select immutable result evidence");
            ui.label("Existing research store directory");
            ui.add_enabled(
                !self.loading,
                egui::TextEdit::singleline(&mut self.store_path)
                    .desired_width(f32::INFINITY)
                    .hint_text("/path/to/research-artifacts"),
            );
            ui.label("Primary result ID (exact immutable receipt)");
            ui.add_enabled(
                !self.loading,
                egui::TextEdit::singleline(&mut self.primary_id)
                    .desired_width(f32::INFINITY)
                    .hint_text("64-character result artifact ID"),
            );
            ui.label("Optional comparison result ID");
            ui.add_enabled(
                !self.loading,
                egui::TextEdit::singleline(&mut self.comparison_id)
                    .desired_width(f32::INFINITY)
                    .hint_text("leave blank for a single report"),
            );
            let load = ui.add_enabled(!self.loading, egui::Button::new("Load retained report"));
            if load.clicked() {
                self.submit_load(worker);
            }
        });
        if self.loading {
            ui.horizontal(|ui| {
                ui.spinner();
                ui.label("Verifying selected receipt and loading report…");
            });
        }
        if let Some(notice) = &self.notice {
            ui.weak(notice);
        }
        if self.report.is_some() {
            if ui.button("Clear loaded report").clicked() {
                self.report = None;
                self.notice = Some("Report cleared.".into());
            }
            ui.separator();
            if let Some(report) = &mut self.report {
                report.show(ui);
            }
        }
    }

    fn submit_load(&mut self, worker: &Worker) {
        let store_path = self.store_path.trim();
        let primary_id = self.primary_id.trim();
        let comparison_id = self.comparison_id.trim();
        if store_path.is_empty() || primary_id.is_empty() {
            self.notice =
                Some("Choose an existing research store and an exact primary result ID.".into());
            return;
        }
        if !comparison_id.is_empty() && comparison_id == primary_id {
            self.notice = Some("Primary and comparison result IDs must be distinct.".into());
            return;
        }
        let job = WorkerJob::LoadBacktestReport {
            store_path: store_path.to_owned(),
            result_id: primary_id.to_owned(),
            comparison_id: (!comparison_id.is_empty()).then(|| comparison_id.to_owned()),
        };
        if worker.submit(job) {
            self.loading = true;
            self.notice = Some("Verifying immutable result evidence…".into());
        } else {
            self.loading = false;
            self.notice = Some("The report worker has stopped; restart the application.".into());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::backtest_report::ReportModel;
    use crate::shell::{Worker, WorkerResult};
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
        let worker = Worker::spawn(apexes_supervisor::Supervisor::new(
            std::env::temp_dir().join(format!("apexes-report-worker-{}", Uuid::new_v4())),
        ));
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
        let supervisor = apexes_supervisor::Supervisor::new(
            std::env::temp_dir().join(format!("apexes-report-worker-{}", Uuid::new_v4())),
        );
        let worker = Worker::spawn(supervisor);
        assert!(worker.submit(WorkerJob::LoadBacktestReport {
            store_path: fixture.root.display().to_string(),
            result_id: primary.clone(),
            comparison_id: Some(comparison),
        }));
        let deadline = Instant::now() + Duration::from_secs(3);
        let result = loop {
            if let Some(result) = worker.try_results().into_iter().next() {
                break result;
            }
            assert!(Instant::now() < deadline, "report worker timed out");
            std::thread::sleep(Duration::from_millis(5));
        };
        assert!(matches!(result, WorkerResult::BacktestReportLoaded { .. }));

        let incompatible = fixture.result("other", "different-dataset");
        assert!(worker.submit(WorkerJob::LoadBacktestReport {
            store_path: fixture.root.display().to_string(),
            result_id: primary.clone(),
            comparison_id: Some(incompatible),
        }));
        let deadline = Instant::now() + Duration::from_secs(3);
        let result = loop {
            if let Some(result) = worker.try_results().into_iter().next() {
                break result;
            }
            assert!(Instant::now() < deadline, "report worker timed out");
            std::thread::sleep(Duration::from_millis(5));
        };
        assert!(
            matches!(result, WorkerResult::BacktestReportFailed(message) if message.contains("cannot be displayed together"))
        );

        let missing_store = fixture.root.join("missing-store");
        assert!(worker.submit(WorkerJob::LoadBacktestReport {
            store_path: missing_store.display().to_string(),
            result_id: primary,
            comparison_id: None,
        }));
        let deadline = Instant::now() + Duration::from_secs(3);
        let result = loop {
            if let Some(result) = worker.try_results().into_iter().next() {
                break result;
            }
            assert!(Instant::now() < deadline, "report worker timed out");
            std::thread::sleep(Duration::from_millis(5));
        };
        assert!(matches!(result, WorkerResult::BacktestReportFailed(_)));
        assert!(
            !missing_store.exists(),
            "opening a report must not create a store"
        );
    }
    struct ReportHarnessApp {
        workspace: ReportWorkspace,
        worker: Worker,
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
        let mut workspace = ReportWorkspace::default();
        workspace.loaded(ReportApp::new(model, None).unwrap());
        let worker = Worker::spawn(apexes_supervisor::Supervisor::new(
            std::env::temp_dir().join(format!("apexes-report-worker-{}", Uuid::new_v4())),
        ));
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

        let mut workspace = ReportWorkspace::default();
        workspace.loaded(ReportApp::new(model, None).unwrap());
        let worker = Worker::spawn(apexes_supervisor::Supervisor::new(
            std::env::temp_dir().join(format!("apexes-report-worker-{}", Uuid::new_v4())),
        ));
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
}
