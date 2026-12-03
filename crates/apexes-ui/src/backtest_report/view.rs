use super::{FillAttribution, ReportError, ReportModel};
use apexes_core::Side;
use egui_plot::{Legend, Line, Plot, PlotPoints};

const PAGE_SIZE: usize = 25;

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
}

impl ReportApp {
    pub fn new(primary: ReportModel, comparison: Option<ReportModel>) -> Result<Self, ReportError> {
        if let Some(other) = &comparison {
            primary.compare(other)?;
        }
        let last_sample = primary.equity().len() - 1;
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
                for (name, report) in std::iter::once(("Primary", &self.primary))
                    .chain(self.comparison.as_ref().map(|r| ("Comparison", r)))
                {
                    let points = if relative {
                        report.points(report.returns().iter().copied())
                    } else {
                        report.points(report.equity().iter().map(|x| x.1))
                    };
                    plot.line(Line::new(name, PlotPoints::from(points)));
                }
            });
        Plot::new(("report-drawdown", self.primary.id()))
            .height(160.0)
            .legend(Legend::default())
            .x_axis_label("Seconds from origin")
            .y_axis_label("From running peak (%)")
            .show(ui, |plot| {
                for (name, report) in std::iter::once(("Primary", &self.primary))
                    .chain(self.comparison.as_ref().map(|r| ("Comparison", r)))
                {
                    plot.line(Line::new(
                        name,
                        PlotPoints::from(report.points(report.drawdown().iter().copied())),
                    ));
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
        let selected = if self.filter_window {
            report.fills_in_window(
                report
                    .sample_window(self.first_sample, self.last_sample)
                    .expect("bounded sample indices"),
            )
        } else {
            report.trades()
        };
        let matches = |trade: &&super::TradeRow| {
            trade.symbol.contains(&self.symbol) && self.side.is_none_or(|side| side == trade.side)
        };
        let count = selected.iter().filter(matches).count();
        match FillAttribution::summarize(selected.iter().filter(matches)) {
            Ok(summary) => {
                ui.label(format!(
                    "Filtered fills: {} ({} buys, {} sells)",
                    summary.fills, summary.buys, summary.sells
                ));
                ui.collapsing("Filtered native fee totals", |ui| {
                    ui.label("No currency conversion; rebates retain their sign.");
                    for (asset, amount) in summary.native_fees {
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
        let last = count.saturating_sub(1) / PAGE_SIZE;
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
                    for trade in selected
                        .iter()
                        .filter(matches)
                        .skip(self.page * PAGE_SIZE)
                        .take(PAGE_SIZE)
                    {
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
