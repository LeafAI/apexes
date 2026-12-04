use super::projection::{FillCache, PlotCache};
use super::{FillFilter, PLOT_POINT_LIMIT, ReportError, ReportModel, SampleRange};
use apexes_core::Side;
use egui_plot::{Legend, Line, Plot, PlotPoints};

pub struct ReportApp {
    primary: ReportModel,
    comparison: Option<ReportModel>,
    relative: bool,
    symbol: String,
    page: usize,
    secondary_trades: bool,
    sample: usize,
    filter_window: bool,
    first_sample: usize,
    last_sample: usize,
    side: Option<Side>,
    plot_range: SampleRange,
    plot_cache: PlotCache,
    fill_cache: FillCache,
}

impl ReportApp {
    pub fn new(primary: ReportModel, comparison: Option<ReportModel>) -> Result<Self, ReportError> {
        if let Some(other) = &comparison {
            primary.compare(other)?;
        }
        let last_sample = primary.equity().len() - 1;
        let plot_range = SampleRange::all(&primary);
        let plot_cache = PlotCache::new(
            &primary,
            comparison.as_ref(),
            plot_range,
            comparison.is_some(),
        );
        Ok(Self {
            primary,
            relative: comparison.is_some(),
            comparison,
            symbol: String::new(),
            page: 0,
            secondary_trades: false,
            sample: 0,
            filter_window: false,
            first_sample: 0,
            last_sample,
            side: None,
            plot_range,
            plot_cache,
            fill_cache: FillCache::default(),
        })
    }

    pub fn show(&mut self, ui: &mut egui::Ui) {
        ui.heading("Retained backtest report");
        ui.label("Receipt integrity inspected; execution not replayed. Research only.");
        ui.label(format!("Dataset: {}", self.primary.experiment().dataset()));
        for (label, model) in std::iter::once(("Primary", &self.primary))
            .chain(self.comparison.as_ref().map(|r| ("Comparison", r)))
        {
            ui.collapsing(format!("{label}: {}", model.id()), |ui| {
                ui.label(format!("Strategy: {}", model.experiment().strategy()));
                ui.label(format!(
                    "Configuration: {}",
                    model.experiment().configuration()
                ));
                ui.label(format!("Hypothesis: {}", model.experiment().hypothesis()));
                ui.label(format!("Runtime: {}", model.experiment().runtime()));
                ui.label(format!("Seed: {}", model.experiment().seed()));
                ui.label(format!(
                    "Reported maximum drawdown (source value): {}",
                    model.reported_max_drawdown()
                ));
                ui.label(format!("Fill rows: {}", model.trades().len()));
            });
        }
        if self.comparison.is_some() {
            ui.label("Same dataset, runtime, seed and sample timestamps; configuration and strategy may differ. Relative curves are descriptive, not rankings.");
        } else {
            ui.checkbox(&mut self.relative, "Normalize to first equity sample (%)");
        }
        ui.collapsing("Retained performance metrics", |ui| {
            ui.label("Source values; no cross-currency conversion or performance ranking.");
            egui::Grid::new("report-performance")
                .striped(true)
                .show(ui, |ui| {
                    ui.strong("Metric");
                    ui.strong("Primary");
                    if self.comparison.is_some() {
                        ui.strong("Comparison");
                    }
                    ui.end_row();
                    let metrics = |model: &ReportModel| {
                        let m = model.overall();
                        [
                            m.total_pnl.to_string(),
                            m.sharpe.to_string(),
                            m.sortino.to_string(),
                            m.calmar.to_string(),
                            m.max_drawdown.to_string(),
                            m.win_rate.to_string(),
                            m.profit_factor.to_string(),
                            m.turnover.to_string(),
                            m.trade_count.to_string(),
                            model.returns().last().unwrap().to_string(),
                        ]
                    };
                    let primary = metrics(&self.primary);
                    let comparison = self.comparison.as_ref().map(metrics);
                    for (index, label) in [
                        "Total P&L (reported unit)",
                        "Sharpe",
                        "Sortino",
                        "Calmar",
                        "Reported maximum drawdown",
                        "Win rate (source)",
                        "Profit factor",
                        "Turnover (source)",
                        "Reported trade count",
                        "Change from first sample (%)",
                    ]
                    .into_iter()
                    .enumerate()
                    {
                        ui.label(label);
                        ui.label(&primary[index]);
                        if let Some(other) = &comparison {
                            ui.label(&other[index]);
                        }
                        ui.end_row();
                    }
                });
        });
        let start = self.primary.equity()[0].0;
        ui.label(format!("Time origin (UTC): {start}"));
        ui.horizontal(|ui| {
            ui.add(
                egui::Slider::new(&mut self.plot_range.first, 0..=self.plot_range.last)
                    .text("Plot first sample"),
            );
            ui.add(
                egui::Slider::new(
                    &mut self.plot_range.last,
                    self.plot_range.first..=self.primary.equity().len() - 1,
                )
                .text("Plot last sample"),
            );
            if ui.button("Full plot range").clicked() {
                self.plot_range = SampleRange::all(&self.primary);
            }
        });
        self.plot_cache.update(
            &self.primary,
            self.comparison.as_ref(),
            self.plot_range,
            self.relative,
        );
        let count = self.plot_range.len().expect("valid plot range");
        if count > PLOT_POINT_LIMIT {
            ui.label(format!("Overview of {count} samples: at most {PLOT_POINT_LIMIT} points per curve, retaining bucket extrema. Narrow the plot range for all samples; exact inspector is unchanged."));
        } else {
            ui.label(format!("All {count} selected samples plotted."));
        }
        let relative = self.relative;
        let equity_label = if relative {
            "Change from first sample (%)"
        } else {
            "Equity (reported unit)"
        };
        Plot::new(("report-equity", self.primary.id(), relative))
            .height(200.0)
            .legend(Legend::default())
            .x_axis_label("Seconds from origin")
            .y_axis_label(equity_label)
            .show(ui, |plot| {
                for (name, projection) in ["Primary", "Comparison"]
                    .into_iter()
                    .zip(&self.plot_cache.equity)
                {
                    plot.line(Line::new(name, PlotPoints::from(projection.points.clone())));
                }
            });
        Plot::new(("report-drawdown", self.primary.id()))
            .height(160.0)
            .legend(Legend::default())
            .x_axis_label("Seconds from origin")
            .y_axis_label("From running peak (%)")
            .show(ui, |plot| {
                for (name, projection) in ["Primary", "Comparison"]
                    .into_iter()
                    .zip(&self.plot_cache.drawdown)
                {
                    plot.line(Line::new(name, PlotPoints::from(projection.points.clone())));
                }
            });
        ui.add(
            egui::Slider::new(&mut self.sample, 0..=self.primary.equity().len() - 1)
                .text("Exact sample index"),
        );
        ui.label(format!(
            "Sample UTC: {}",
            self.primary.equity()[self.sample].0
        ));
        for (name, report) in std::iter::once(("Primary", &self.primary))
            .chain(self.comparison.as_ref().map(|r| ("Comparison", r)))
        {
            ui.label(format!(
                "{name}: equity {} (reported unit), change {}%, drawdown {}%",
                report.equity()[self.sample].1,
                report.returns()[self.sample],
                report.drawdown()[self.sample]
            ));
        }
        ui.separator();
        ui.heading("Executed fills");
        if self.comparison.is_some()
            && ui
                .checkbox(&mut self.secondary_trades, "Show comparison fills")
                .changed()
        {
            self.page = 0;
        }
        ui.horizontal(|ui| {
            ui.label("Symbol contains");
            if ui.text_edit_singleline(&mut self.symbol).changed() {
                self.page = 0;
            }
        });
        ui.horizontal(|ui| {
            ui.label("Side");
            let previous = self.side;
            ui.selectable_value(&mut self.side, None, "All sides");
            ui.selectable_value(&mut self.side, Some(Side::Buy), "Buy");
            ui.selectable_value(&mut self.side, Some(Side::Sell), "Sell");
            if self.side != previous {
                self.page = 0;
            }
        });
        if ui
            .checkbox(
                &mut self.filter_window,
                "Filter fills by equity sample window (inclusive UTC)",
            )
            .changed()
        {
            self.page = 0;
        }
        if self.filter_window {
            let last = self.primary.equity().len() - 1;
            if ui
                .add(
                    egui::Slider::new(&mut self.first_sample, 0..=self.last_sample)
                        .text("First sample"),
                )
                .changed()
            {
                self.page = 0;
            }
            if ui
                .add(
                    egui::Slider::new(&mut self.last_sample, self.first_sample..=last)
                        .text("Last sample"),
                )
                .changed()
            {
                self.page = 0;
            }
            if let Some(window) = self
                .primary
                .sample_window(self.first_sample, self.last_sample)
            {
                ui.label(format!("{} through {}", window.start, window.end));
            }
        }
        let report = if self.secondary_trades {
            self.comparison.as_ref().unwrap_or(&self.primary)
        } else {
            &self.primary
        };
        let filter = FillFilter {
            symbol: self.symbol.clone(),
            side: self.side,
            window: self.filter_window.then(|| {
                report
                    .sample_window(self.first_sample, self.last_sample)
                    .expect("bounded sample indices")
            }),
        };
        let selection = self.fill_cache.get(report, filter);
        let count = selection.len();
        match selection.summary() {
            Ok(summary) => {
                ui.label(format!(
                    "Filtered fills: {} ({} buys, {} sells)",
                    summary.fills, summary.buys, summary.sells
                ));
                ui.collapsing("Filtered native fee totals", |ui| {
                    ui.label("No currency conversion; rebates retain their sign.");
                    for (asset, amount) in &summary.native_fees {
                        ui.label(format!("{asset}: {amount}"));
                    }
                    ui.label(format!(
                        "Fee currency unrecorded: {} fills (excluded from totals)",
                        summary.unknown_fee_currency
                    ));
                });
            }
            Err(_) => {
                ui.label("Native fee totals unavailable: decimal arithmetic overflow");
            }
        }
        let last = selection.last_page();
        self.page = self.page.min(last);
        ui.horizontal(|ui| {
            if ui
                .add_enabled(self.page > 0, egui::Button::new("Previous"))
                .clicked()
            {
                self.page -= 1;
            }
            ui.label(format!(
                "Page {} / {} — {} fills",
                self.page + 1,
                last + 1,
                count
            ));
            if ui
                .add_enabled(self.page < last, egui::Button::new("Next"))
                .clicked()
            {
                self.page += 1;
            }
        });
        egui::ScrollArea::horizontal().show(ui, |ui| {
            egui::Grid::new("report-fills")
                .striped(true)
                .show(ui, |ui| {
                    for heading in [
                        "UTC",
                        "Symbol",
                        "Venue",
                        "Side",
                        "Price",
                        "Quantity",
                        "Fee",
                        "Fee asset",
                    ] {
                        ui.strong(heading);
                    }
                    ui.end_row();
                    for trade in selection.page(report, self.page).expect("selected report") {
                        ui.label(trade.filled_at.to_string());
                        ui.label(&trade.symbol);
                        ui.label(format!("{:?}", trade.venue));
                        ui.label(format!("{:?}", trade.side));
                        ui.label(trade.price.to_string());
                        ui.label(trade.quantity.to_string());
                        ui.label(trade.fee.to_string());
                        ui.label(trade.fee_currency.as_deref().unwrap_or("Unrecorded"));
                        ui.end_row();
                    }
                });
        });
    }
}

impl eframe::App for ReportApp {
    fn ui(&mut self, ui: &mut egui::Ui, _frame: &mut eframe::Frame) {
        egui::ScrollArea::vertical().show(ui, |ui| self.show(ui));
    }
}
