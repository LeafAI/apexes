//! Receipt-bound benchmark inspection. Values are retained producer assertions;
//! this panel never replays or imputes market observations.
use apexes_backtest::{
    benchmark::{BenchmarkComparison, BenchmarkEvidence},
    leveraged_benchmark::{LeveragedBenchmarkMethod, LeveragedComparison},
    portfolio_benchmark::{
        PortfolioBenchmarkEvidence, PortfolioBenchmarkMethod, PortfolioBenchmarkPolicy,
        PortfolioComparison,
    },
};
use rust_decimal::Decimal;

const PAGE_SIZE: usize = 16;

#[derive(Debug, Clone, PartialEq, Eq)]
struct Detail {
    label: &'static str,
    value: String,
}
fn row(label: &'static str, value: impl ToString) -> Detail {
    Detail {
        label,
        value: value.to_string(),
    }
}
fn rate(label: &'static str, value: Decimal) -> Detail {
    // Preserve exact fractional units, including precision which would be
    // rounded or overflow if converted to percent.
    row(label, value)
}
fn spot_rows(c: &BenchmarkComparison) -> Vec<Detail> {
    vec![
        row("Quote currency", &c.quote_currency),
        row("Horizon start (UTC)", c.start_at.to_rfc3339()),
        row("Horizon end (UTC)", c.end_at.to_rfc3339()),
        row("Last reference (UTC)", c.last_reference_at.to_rfc3339()),
        row(
            "Final reference age (ms)",
            (c.end_at - c.last_reference_at).num_milliseconds(),
        ),
        row("Start reference price", c.start_price),
        row("End reference price", c.end_price),
        row("Initial strategy equity", c.initial_equity),
        row("Final strategy equity", c.final_equity),
        rate("Strategy return (fraction)", c.strategy_return),
        rate("Cash return (fraction)", c.cash_return),
        rate("Buy-and-hold return (fraction)", c.buy_hold_return),
        rate("Excess vs cash (fraction)", c.excess_vs_cash),
        rate("Excess vs buy-and-hold (fraction)", c.excess_vs_buy_hold),
    ]
}
fn leveraged_rows(c: &LeveragedComparison) -> Vec<Detail> {
    vec![
        row(
            "Method",
            match c.method {
                LeveragedBenchmarkMethod::FixedUnitLinearBuyAndHold => {
                    "Fixed-unit linear buy-and-hold"
                }
            },
        ),
        row("Quote currency", &c.quote_currency),
        row("Horizon start (UTC)", c.start_at.to_rfc3339()),
        row("Horizon end (UTC)", c.end_at.to_rfc3339()),
        row("Last reference (UTC)", c.last_reference_at.to_rfc3339()),
        row(
            "Final reference age (ms)",
            (c.end_at - c.last_reference_at).num_milliseconds(),
        ),
        row("Start reference price", c.start_price),
        row("End reference price", c.end_price),
        row("Initial strategy equity", c.initial_equity),
        row("Final strategy equity", c.final_strategy_equity),
        row("Final reference equity", c.final_benchmark_equity),
        row("Fixed reference units", c.units),
        row("Opening notional", c.opening_notional),
        row("Closing notional", c.closing_notional),
        row("Gross reference P&L", c.gross_pnl),
        row("Synthetic entry cost", c.entry_cost),
        row("Synthetic exit cost", c.exit_cost),
        row("Synthetic holding cost", c.holding_cost),
        rate("Strategy return (fraction)", c.strategy_return),
        rate("Leveraged reference return (fraction)", c.benchmark_return),
        rate(
            "Unleveraged price return (fraction)",
            c.unleveraged_price_return,
        ),
        rate("Cash return (fraction)", c.cash_return),
        rate("Excess vs cash (fraction)", c.excess_vs_cash),
        rate("Excess vs reference (fraction)", c.excess_vs_benchmark),
    ]
}
fn portfolio_rows(c: &PortfolioComparison) -> Vec<Detail> {
    vec![
        row(
            "Method",
            match c.method {
                PortfolioBenchmarkMethod::FrictionlessBuyAndHold => {
                    "Frictionless static-weight buy-and-hold"
                }
            },
        ),
        row("Quote currency", &c.quote_currency),
        row("Horizon start (UTC)", c.start_at.to_rfc3339()),
        row("Horizon end (UTC)", c.end_at.to_rfc3339()),
        row("Initial strategy equity", c.initial_strategy_equity),
        row("Final strategy equity", c.final_strategy_equity),
        row("Initial reference equity", c.initial_benchmark_equity),
        row("Final reference equity", c.final_benchmark_equity),
        rate("Cash weight (fraction)", c.cash_weight),
        row("Cash capital", c.cash_capital),
        rate("Strategy return (fraction)", c.strategy_return),
        rate("Reference portfolio return (fraction)", c.portfolio_return),
        rate("Cash return (fraction)", c.cash_return),
        rate("Excess vs cash (fraction)", c.excess_vs_cash),
        rate("Excess vs portfolio (fraction)", c.excess_vs_portfolio),
    ]
}

fn details(ui: &mut egui::Ui, id: &'static str, rows: Vec<Detail>) {
    egui::Grid::new(id)
        .striped(true)
        .num_columns(2)
        .show(ui, |ui| {
            for row in rows {
                ui.label(row.label);
                ui.monospace(row.value);
                ui.end_row();
            }
        });
}

pub(super) fn show_single(ui: &mut egui::Ui, evidence: &BenchmarkEvidence) {
    match evidence {
        BenchmarkEvidence::Available { policy, comparison } => {
            ui.strong("Available — cash-funded single Spot reference");
            ui.label("Frictionless price reference, not an executable fill or funded leveraged position.");
            details(
                ui,
                "spot_policy",
                vec![
                    row("Configured symbol", &policy.symbol),
                    row("Maximum final reference age (ms)", policy.max_end_age_ms),
                ],
            );
            details(ui, "spot_comparison", spot_rows(comparison));
        }
        BenchmarkEvidence::Unavailable { policy, reason } => {
            ui.strong("Unavailable — cash-funded single Spot reference");
            details(
                ui,
                "spot_unavailable",
                vec![
                    row("Configured symbol", &policy.symbol),
                    row("Maximum final reference age (ms)", policy.max_end_age_ms),
                    row("Retained reason", reason),
                ],
            );
        }
        BenchmarkEvidence::LeveragedAvailable { policy, comparison } => {
            ui.strong("Available — synthetic leveraged reference");
            ui.label("Fixed units, long-only linear holding. Costs are synthetic assumptions, not observed funding; no liquidation or rebalancing is simulated.");
            leveraged_policy(ui, policy);
            details(ui, "leveraged_comparison", leveraged_rows(comparison));
        }
        BenchmarkEvidence::LeveragedUnavailable { policy, reason } => {
            ui.strong("Unavailable — synthetic leveraged reference");
            leveraged_policy(ui, policy);
            ui.label(format!("Retained reason: {reason}"));
        }
    }
}
fn leveraged_policy(
    ui: &mut egui::Ui,
    policy: &apexes_backtest::leveraged_benchmark::LeveragedBenchmarkPolicy,
) {
    details(
        ui,
        "leveraged_policy",
        vec![
            row("Configured symbol", &policy.symbol),
            row("Configured leverage (×)", policy.leverage),
            row("Maximum final reference age (ms)", policy.max_end_age_ms),
            row("Synthetic entry cost (bps)", policy.entry_cost_bps),
            row("Synthetic exit cost (bps)", policy.exit_cost_bps),
            row(
                "Synthetic holding cost (bps/day)",
                policy.holding_cost_bps_per_day,
            ),
        ],
    );
}

/// Per-run independent bounded pages. No cloning or formatting of
/// off-page instrument records on a render frame.
#[derive(Debug, Default)]
pub(super) struct PortfolioPages {
    allocations: usize,
    observations: usize,
}
fn page_slice<'a, T>(items: &'a [T], page: &mut usize) -> &'a [T] {
    let pages = items.len().div_ceil(PAGE_SIZE).max(1);
    *page = (*page).min(pages - 1);
    let start = *page * PAGE_SIZE;
    &items[start..(start + PAGE_SIZE).min(items.len())]
}
fn page_controls(ui: &mut egui::Ui, page: &mut usize, count: usize) {
    let pages = count.div_ceil(PAGE_SIZE).max(1);
    *page = (*page).min(pages - 1);
    ui.horizontal(|ui| {
        if ui
            .add_enabled(*page > 0, egui::Button::new("Previous"))
            .clicked()
        {
            *page -= 1;
        }
        ui.label(format!(
            "Page {} / {} · {} retained rows",
            *page + 1,
            pages,
            count
        ));
        if ui
            .add_enabled(*page + 1 < pages, egui::Button::new("Next"))
            .clicked()
        {
            *page += 1;
        }
    });
}
fn portfolio_policy(ui: &mut egui::Ui, policy: &PortfolioBenchmarkPolicy, page: &mut usize) {
    details(
        ui,
        "portfolio_policy",
        vec![
            row("Configured quote currency", &policy.quote_currency),
            row("Maximum final reference age (ms)", policy.max_end_age_ms),
            row("Configured allocations", policy.allocations.len()),
        ],
    );
    ui.collapsing("Retained allocation policy", |ui| {
        page_controls(ui, page, policy.allocations.len());
        egui::Grid::new("allocation_rows")
            .num_columns(2)
            .striped(true)
            .show(ui, |ui| {
                ui.strong("Symbol");
                ui.strong("Weight (fraction)");
                ui.end_row();
                for allocation in page_slice(&policy.allocations, page) {
                    ui.label(&allocation.symbol);
                    ui.monospace(allocation.weight.to_string());
                    ui.end_row();
                }
            });
    });
}
fn instrument_rows(
    c: &apexes_backtest::portfolio_benchmark::PortfolioInstrumentComparison,
) -> Vec<Detail> {
    vec![
        row("Venue", format!("{:?}", c.venue)),
        rate("Configured weight (fraction)", c.weight),
        row("Initial capital", c.initial_capital),
        row("Start reference price", c.start_price),
        row("Start reference (UTC)", c.start_reference_at.to_rfc3339()),
        row("End reference price", c.end_price),
        row("End reference (UTC)", c.end_reference_at.to_rfc3339()),
        rate("Instrument return (fraction)", c.instrument_return),
        rate("Portfolio contribution (fraction)", c.contribution),
        row("Final holding value", c.final_holding_value),
    ]
}
pub(super) fn show_portfolio(
    ui: &mut egui::Ui,
    evidence: &PortfolioBenchmarkEvidence,
    pages: &mut PortfolioPages,
) {
    match evidence {
        PortfolioBenchmarkEvidence::Available { policy, comparison } => {
            ui.strong("Available — static-weight Spot portfolio reference");
            ui.label("Frictionless, cash-funded, no rebalancing. Contributions and cash weight are retained, not recalculated.");
            portfolio_policy(ui, policy, &mut pages.allocations);
            details(ui, "portfolio_comparison", portfolio_rows(comparison));
            ui.collapsing("Retained per-instrument reference evidence", |ui| {
                page_controls(ui, &mut pages.observations, comparison.instruments.len());
                let offset = pages.observations * PAGE_SIZE;
                for (index, instrument) in
                    page_slice(&comparison.instruments, &mut pages.observations)
                        .iter()
                        .enumerate()
                {
                    ui.push_id(offset + index, |ui| {
                        ui.collapsing(
                            format!("{} · {:?}", instrument.symbol, instrument.venue),
                            |ui| {
                                details(ui, "instrument", instrument_rows(instrument));
                            },
                        );
                    });
                }
            });
        }
        PortfolioBenchmarkEvidence::Unavailable { policy, reason } => {
            ui.strong("Unavailable — static-weight Spot portfolio reference");
            portfolio_policy(ui, policy, &mut pages.allocations);
            ui.label(format!("Retained reason: {reason}"));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use apexes_backtest::portfolio_benchmark::PortfolioInstrumentComparison;
    use apexes_core::Venue;
    use chrono::{DateTime, Utc};
    use rust_decimal_macros::dec;

    fn time(second: i64) -> DateTime<Utc> {
        DateTime::from_timestamp(1_800_000_000 + second, 0).unwrap()
    }
    fn find(rows: &[Detail], label: &str) -> String {
        rows.iter()
            .find(|r| r.label == label)
            .unwrap()
            .value
            .clone()
    }

    #[test]
    fn exact_spot_horizon_return_units_and_quote() {
        let rows = spot_rows(&BenchmarkComparison {
            quote_currency: "USDC".into(),
            start_at: time(0),
            end_at: time(60),
            last_reference_at: time(59),
            start_price: dec!(100),
            end_price: dec!(120),
            initial_equity: dec!(1000),
            final_equity: dec!(1100),
            strategy_return: dec!(0.1),
            cash_return: dec!(0),
            buy_hold_return: dec!(0.2),
            excess_vs_cash: dec!(0.1),
            excess_vs_buy_hold: dec!(-0.1),
        });
        assert_eq!(find(&rows, "Quote currency"), "USDC");
        assert_eq!(find(&rows, "Final reference age (ms)"), "1000");
        assert_eq!(find(&rows, "Excess vs buy-and-hold (fraction)"), "-0.1");
        assert_eq!(find(&rows, "Initial strategy equity"), "1000");
        assert_eq!(find(&rows, "Horizon start (UTC)"), time(0).to_rfc3339());
    }
    #[test]
    fn leveraged_components_not_conflated_with_funding_or_price_return() {
        let rows = leveraged_rows(&LeveragedComparison {
            method: LeveragedBenchmarkMethod::FixedUnitLinearBuyAndHold,
            quote_currency: "USDT".into(),
            start_at: time(0),
            end_at: time(60),
            last_reference_at: time(60),
            start_price: dec!(100),
            end_price: dec!(110),
            initial_equity: dec!(1000),
            final_strategy_equity: dec!(1100),
            final_benchmark_equity: dec!(1195),
            units: dec!(20),
            opening_notional: dec!(2000),
            closing_notional: dec!(2200),
            gross_pnl: dec!(200),
            entry_cost: dec!(1),
            exit_cost: dec!(2),
            holding_cost: dec!(2),
            strategy_return: dec!(0.1),
            benchmark_return: dec!(0.195),
            unleveraged_price_return: dec!(0.1),
            cash_return: Decimal::ZERO,
            excess_vs_cash: dec!(0.1),
            excess_vs_benchmark: dec!(-0.095),
        });
        assert_eq!(find(&rows, "Synthetic holding cost"), "2");
        assert_eq!(find(&rows, "Fixed reference units"), "20");
        assert_eq!(
            find(&rows, "Leveraged reference return (fraction)"),
            "0.195"
        );
        assert_eq!(find(&rows, "Unleveraged price return (fraction)"), "0.1");
        assert_eq!(find(&rows, "Final reference equity"), "1195");
    }
    #[test]
    fn portfolio_keeps_cash_and_each_native_observation() {
        let instrument = PortfolioInstrumentComparison {
            symbol: "BTCUSDT".into(),
            venue: Venue::Binance,
            weight: dec!(0.5),
            initial_capital: dec!(500),
            start_price: dec!(100),
            start_reference_at: time(0),
            end_price: dec!(120),
            end_reference_at: time(59),
            instrument_return: dec!(0.2),
            contribution: dec!(0.1),
            final_holding_value: dec!(600),
        };
        let rows = instrument_rows(&instrument);
        assert_eq!(find(&rows, "Portfolio contribution (fraction)"), "0.1");
        assert_eq!(find(&rows, "End reference (UTC)"), time(59).to_rfc3339());
        assert_eq!(find(&rows, "Final holding value"), "600");
        let rows = portfolio_rows(&PortfolioComparison {
            method: PortfolioBenchmarkMethod::FrictionlessBuyAndHold,
            start_at: time(0),
            end_at: time(60),
            quote_currency: "USDT".into(),
            initial_strategy_equity: dec!(1000),
            final_strategy_equity: dec!(1050),
            initial_benchmark_equity: dec!(1000),
            final_benchmark_equity: dec!(1100),
            cash_weight: dec!(0.5),
            cash_capital: dec!(500),
            strategy_return: dec!(0.05),
            portfolio_return: dec!(0.1),
            cash_return: dec!(0),
            excess_vs_cash: dec!(0.05),
            excess_vs_portfolio: dec!(-0.05),
            instruments: vec![instrument],
        });
        assert_eq!(find(&rows, "Cash weight (fraction)"), "0.5");
        assert_eq!(find(&rows, "Cash capital"), "500");
        assert_eq!(find(&rows, "Excess vs portfolio (fraction)"), "-0.05");
    }
    #[test]
    fn bounded_pages_preserve_order_and_clamp_extreme_indices() {
        let items: Vec<_> = (0..100_000).collect();
        let mut page = 0;
        assert_eq!(page_slice(&items, &mut page), &items[..PAGE_SIZE]);
        page = 1;
        assert_eq!(
            page_slice(&items, &mut page),
            &items[PAGE_SIZE..PAGE_SIZE * 2]
        );
        page = usize::MAX;
        assert_eq!(page_slice(&items, &mut page), &items[99_984..]);
        assert_eq!(page, 6249);
        assert!(page_slice::<usize>(&[], &mut page).is_empty());
        assert_eq!(page, 0);
    }
    #[test]
    fn exact_fraction_preserves_extreme_decimal_without_percent_overflow() {
        assert_eq!(
            rate("Fraction", Decimal::MAX).value,
            Decimal::MAX.to_string()
        );
        assert_eq!(
            rate("Fraction", dec!(0.0000000000000000000000000001)).value,
            "0.0000000000000000000000000001"
        );
    }
}
