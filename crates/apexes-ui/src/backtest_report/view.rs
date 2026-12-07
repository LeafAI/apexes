use super::projection::{FillCache, PlotCache, TradeActivityProjection};
use super::{
    DrawdownEpisodes, EpisodeFilter, FillFilter, GroupFee, PLOT_POINT_LIMIT, ReportError,
    ReportModel, SampleRange,
};
use apexes_core::Side;
use egui_plot::{Legend, Line, Plot, PlotPoints};

fn show_single_benchmark(
    ui: &mut egui::Ui,
    evidence: &apexes_backtest::benchmark::BenchmarkEvidence,
) {
    use apexes_backtest::benchmark::BenchmarkEvidence as Evidence;
    match evidence {
        Evidence::Available { policy, comparison } => {
            ui.label(format!(
                "Available · {} · {}",
                policy.symbol, comparison.quote_currency
            ));
            ui.label(format!("Strategy return: {}", comparison.strategy_return));
            ui.label(format!("Cash return: {}", comparison.cash_return));
            ui.label(format!(
                "Buy-and-hold return: {}",
                comparison.buy_hold_return
            ));
            ui.label(format!(
                "Excess vs buy-and-hold: {}",
                comparison.excess_vs_buy_hold
            ));
            ui.label(format!(
                "Observed horizon: {} — {}",
                comparison.start_at, comparison.end_at
            ));
        }
        Evidence::Unavailable { policy, reason } => {
            ui.label(format!("Unavailable · {}", policy.symbol));
            ui.label(format!("Reason: {reason}"));
        }
        Evidence::LeveragedAvailable { policy, comparison } => {
            ui.label(format!(
                "Available · {} · {}× · {}",
                policy.symbol, policy.leverage, comparison.quote_currency
            ));
            ui.label(format!("Strategy return: {}", comparison.strategy_return));
            ui.label(format!(
                "Leveraged reference return: {}",
                comparison.benchmark_return
            ));
            ui.label(format!(
                "Synthetic entry/exit/holding costs: {} / {} / {}",
                comparison.entry_cost, comparison.exit_cost, comparison.holding_cost
            ));
            ui.label(format!(
                "Excess vs reference: {}",
                comparison.excess_vs_benchmark
            ));
        }
        Evidence::LeveragedUnavailable { policy, reason } => {
            ui.label(format!(
                "Unavailable · {} · {}×",
                policy.symbol, policy.leverage
            ));
            ui.label(format!("Reason: {reason}"));
        }
    }
}

fn show_portfolio_benchmark(
    ui: &mut egui::Ui,
    evidence: &apexes_backtest::portfolio_benchmark::PortfolioBenchmarkEvidence,
) {
    use apexes_backtest::portfolio_benchmark::PortfolioBenchmarkEvidence as Evidence;
    match evidence {
        Evidence::Available { comparison, .. } => {
            ui.label(format!(
                "Available · {:?} · {}",
                comparison.method, comparison.quote_currency
            ));
            ui.label(format!("Strategy return: {}", comparison.strategy_return));
            ui.label(format!(
                "Reference portfolio return: {}",
                comparison.portfolio_return
            ));
            ui.label(format!("Cash return: {}", comparison.cash_return));
            ui.label(format!(
                "Excess vs reference portfolio: {}",
                comparison.excess_vs_portfolio
            ));
            for instrument in &comparison.instruments {
                ui.label(format!(
                    "{} · weight {} · contribution {} · return {}",
                    instrument.symbol,
                    instrument.weight,
                    instrument.contribution,
                    instrument.instrument_return
                ));
            }
        }
        Evidence::Unavailable { policy, reason } => {
            ui.label(format!(
                "Unavailable · {} · {} allocations",
                policy.quote_currency,
                policy.allocations.len()
            ));
            ui.label(format!("Reason: {reason}"));
        }
    }
}

pub struct ReportApp {
    primary: ReportModel,
    comparison: Option<ReportModel>,
    relative: bool,
    symbol: String,
    page: usize,
    group_page: usize,
    native_fee_page: usize,
    secondary_trades: bool,
    sample: usize,
    filter_window: bool,
    first_sample: usize,
    last_sample: usize,
    side: Option<Side>,
    plot_range: SampleRange,
    plot_cache: PlotCache,
    primary_episodes: DrawdownEpisodes,
    comparison_episodes: Option<DrawdownEpisodes>,
    secondary_episodes: bool,
    episode_filter: EpisodeFilter,
    episode_page: usize,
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
        let primary_episodes = DrawdownEpisodes::build(&primary);
        let comparison_episodes = comparison.as_ref().map(DrawdownEpisodes::build);
        Ok(Self {
            primary,
            relative: comparison.is_some(),
            comparison,
            symbol: String::new(),
            page: 0,
            group_page: 0,
            native_fee_page: 0,
            secondary_trades: false,
            sample: 0,
            filter_window: false,
            first_sample: 0,
            last_sample,
            side: None,
            plot_range,
            plot_cache,
            primary_episodes,
            comparison_episodes,
            secondary_episodes: false,
            episode_filter: EpisodeFilter::All,
            episode_page: 0,
            fill_cache: FillCache::default(),
        })
    }

    fn reset_fill_pages(&mut self) {
        self.page = 0;
        self.group_page = 0;
        self.native_fee_page = 0;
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
        ui.collapsing("Benchmark evidence", |ui| {
            for (label, model) in std::iter::once(("Primary", &self.primary))
                .chain(self.comparison.as_ref().map(|model| ("Comparison", model)))
            {
                ui.label(format!("{label} — single-instrument benchmark"));
                if let Some(evidence) = model.benchmark() {
                    show_single_benchmark(ui, evidence);
                } else {
                    ui.label("No single-instrument benchmark was retained.");
                }
                ui.label(format!("{label} — portfolio benchmark"));
                if let Some(evidence) = model.portfolio_benchmark() {
                    show_portfolio_benchmark(ui, evidence);
                } else {
                    ui.label("No portfolio benchmark was retained.");
                }
            }
            ui.label("Benchmark evidence is shown exactly as retained. Unavailable status is not zero return; reference methodologies and quote currencies are not interchangeable.");
        });
        // Apply navigation before updating the plot projection this frame.
        ui.collapsing("Sampled drawdown episodes", |ui| {
            if self.comparison_episodes.is_some()
                && ui
                    .checkbox(&mut self.secondary_episodes, "Inspect comparison episodes")
                    .changed()
            {
                self.episode_page = 0;
            }
            let (model, episodes) = if self.secondary_episodes {
                (
                    self.comparison.as_ref().expect("comparison model"),
                    self.comparison_episodes
                        .as_ref()
                        .expect("comparison episodes"),
                )
            } else {
                (&self.primary, &self.primary_episodes)
            };
            let action = super::episodes::show_episodes(
                ui,
                model,
                episodes,
                &mut self.episode_filter,
                &mut self.episode_page,
                self.sample,
            );
            if let Some((range, sample)) = action {
                self.plot_range = range;
                self.sample = sample;
            }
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
        let primary_activity = TradeActivityProjection::filtered(
            &self.primary,
            self.plot_range,
            &self.symbol,
            self.side,
        )
        .expect("validated primary sample range");
        let comparison_activity = self.comparison.as_ref().map(|model| {
            TradeActivityProjection::filtered(model, self.plot_range, &self.symbol, self.side)
                .expect("aligned comparison sample range")
        });
        ui.label(format!(
            "Cumulative fills by side — symbol contains {:?}, side {:?}. Primary: {} ({} buys, {} sells); comparison: {} ({} buys, {} sells). Counts only; no notional or fee currency conversion.",
            self.symbol,
            self.side,
            primary_activity.selected_fills,
            primary_activity.selected_buys,
            primary_activity.selected_sells,
            comparison_activity.as_ref().map_or(0, |activity| activity.selected_fills),
            comparison_activity.as_ref().map_or(0, |activity| activity.selected_buys),
            comparison_activity.as_ref().map_or(0, |activity| activity.selected_sells),
        ));
        Plot::new((
            "report-trade-activity",
            self.primary.id(),
            self.plot_range.first,
            self.plot_range.last,
        ))
        .height(150.0)
        .legend(Legend::default())
        .x_axis_label("Seconds from origin")
        .y_axis_label("Cumulative fills")
        .show(ui, |plot| {
            plot.line(Line::new(
                "Primary buys",
                PlotPoints::from(primary_activity.buy_points.clone()),
            ));
            plot.line(Line::new(
                "Primary sells",
                PlotPoints::from(primary_activity.sell_points.clone()),
            ));
            if let Some(activity) = &comparison_activity {
                plot.line(Line::new(
                    "Comparison buys",
                    PlotPoints::from(activity.buy_points.clone()),
                ));
                plot.line(Line::new(
                    "Comparison sells",
                    PlotPoints::from(activity.sell_points.clone()),
                ));
            }
        });
        ui.label(format!(
            "Fill activity density — primary: {} active buckets, peak {} fills/bucket; comparison: {} active buckets, peak {} fills/bucket.",
            primary_activity.active_buckets,
            primary_activity.peak_bucket_fills,
            comparison_activity.as_ref().map_or(0, |activity| activity.active_buckets),
            comparison_activity.as_ref().map_or(0, |activity| activity.peak_bucket_fills),
        ));
        Plot::new((
            "report-trade-activity-density",
            self.primary.id(),
            self.plot_range.first,
            self.plot_range.last,
        ))
        .height(125.0)
        .legend(Legend::default())
        .x_axis_label("Seconds from origin")
        .y_axis_label("Fills per time bucket")
        .show(ui, |plot| {
            plot.line(Line::new(
                "Primary buy volume",
                PlotPoints::from(primary_activity.buy_volume_points.clone()),
            ));
            plot.line(Line::new(
                "Primary sell volume",
                PlotPoints::from(primary_activity.sell_volume_points.clone()),
            ));
            if let Some(activity) = &comparison_activity {
                plot.line(Line::new(
                    "Comparison buy volume",
                    PlotPoints::from(activity.buy_volume_points.clone()),
                ));
                plot.line(Line::new(
                    "Comparison sell volume",
                    PlotPoints::from(activity.sell_volume_points.clone()),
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
            self.reset_fill_pages();
        }
        ui.horizontal(|ui| {
            ui.label("Symbol contains");
            if ui.text_edit_singleline(&mut self.symbol).changed() {
                self.reset_fill_pages();
            }
        });
        ui.horizontal(|ui| {
            ui.label("Side");
            let previous = self.side;
            ui.selectable_value(&mut self.side, None, "All sides");
            ui.selectable_value(&mut self.side, Some(Side::Buy), "Buy");
            ui.selectable_value(&mut self.side, Some(Side::Sell), "Sell");
            if self.side != previous {
                self.reset_fill_pages();
            }
        });
        if ui
            .checkbox(
                &mut self.filter_window,
                "Filter fills by equity sample window (inclusive UTC)",
            )
            .changed()
        {
            self.reset_fill_pages();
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
                self.reset_fill_pages();
            }
            if ui
                .add(
                    egui::Slider::new(&mut self.last_sample, self.first_sample..=last)
                        .text("Last sample"),
                )
                .changed()
            {
                self.reset_fill_pages();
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
                    page_controls(
                        ui,
                        &mut self.native_fee_page,
                        selection.native_fee_last_page(),
                        summary.native_fees.len(),
                        "currencies",
                    );
                    for (asset, amount) in selection
                        .native_fee_page(self.native_fee_page)
                        .expect("available native fee totals")
                    {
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
        let groups = selection.breakdown();
        ui.collapsing("Filtered fill breakdown", |ui| {
            ui.label("Groups use recorded venue, symbol, side and fee currency only; asset class and full instrument identity are unavailable. No quantity, notional or currency conversion is inferred.");
            ui.label(format!("{} fills across {} groups; {} fills without recorded fee currency; {} groups with unavailable fee totals", groups.fills(), groups.len(), groups.unknown_fee_currency(), groups.overflow_groups()));
            page_controls(ui, &mut self.group_page, groups.last_page(), groups.len(), "groups");
            egui::ScrollArea::horizontal().id_salt("report-fill-breakdown-scroll").show(ui, |ui| {
                egui::Grid::new("report-fill-breakdown").striped(true).show(ui, |ui| {
                    for title in ["Venue", "Symbol", "Side", "Fee asset", "Fills", "First UTC", "Last UTC", "Signed fees"] {
                        ui.strong(title);
                    }
                    ui.end_row();
                    for group in groups.page(self.group_page) {
                        ui.label(format!("{:?}", group.venue));
                        ui.label(&group.symbol);
                        ui.label(format!("{:?}", group.side));
                        ui.label(group.fee_currency.as_deref().unwrap_or("Unrecorded"));
                        ui.label(group.fills.to_string());
                        ui.label(group.first_utc.to_string());
                        ui.label(group.last_utc.to_string());
                        ui.label(match group.fee {
                            GroupFee::Unrecorded => "Unrecorded".to_owned(),
                            GroupFee::Total(value) => value.to_string(),
                            GroupFee::Overflow => "Overflow — unavailable".to_owned(),
                        });
                        ui.end_row();
                    }
                });
            });
        });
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

fn page_controls(ui: &mut egui::Ui, page: &mut usize, last: usize, count: usize, noun: &str) {
    *page = (*page).min(last);
    ui.horizontal(|ui| {
        if ui
            .add_enabled(*page > 0, egui::Button::new("Previous"))
            .clicked()
        {
            *page -= 1;
        }
        ui.label(format!(
            "Page {} / {} — {} {noun}",
            *page + 1,
            last + 1,
            count
        ));
        if ui
            .add_enabled(*page < last, egui::Button::new("Next"))
            .clicked()
        {
            *page += 1;
        }
    });
}

impl eframe::App for ReportApp {
    fn ui(&mut self, ui: &mut egui::Ui, _frame: &mut eframe::Frame) {
        egui::ScrollArea::vertical().show(ui, |ui| self.show(ui));
    }
}
