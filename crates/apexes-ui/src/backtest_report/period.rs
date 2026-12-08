//! Exact selected-period projection over immutable receipt samples.
//! Local peak and base are independent of the report's full-run curves.
use super::{ReportModel, SampleRange};
use apexes_core::Side;
use chrono::{DateTime, Utc};
use rust_decimal::Decimal;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EquityPoint {
    pub index: usize,
    pub at: DateTime<Utc>,
    pub value: Decimal,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LocalDrawdown {
    pub peak: EquityPoint,
    pub trough: EquityPoint,
    /// Signed percentage change from selected-window running peak.
    pub percent: Decimal,
}

/// Descriptive sample-window metrics, not a replay, benchmark or estimate
/// of intraperiod prices. Exact Decimal calculations may be unavailable
/// when their inputs or representable range make a ratio invalid.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PeriodSummary {
    pub samples: usize,
    pub first: EquityPoint,
    pub last: EquityPoint,
    pub minimum: EquityPoint,
    pub maximum: EquityPoint,
    pub equity_change: Option<Decimal>,
    pub return_percent: Option<Decimal>,
    pub drawdown: Option<LocalDrawdown>,
    pub fill_count: usize,
    pub buy_count: usize,
    pub sell_count: usize,
}

fn percent(value: Decimal, base: Decimal) -> Option<Decimal> {
    if base <= Decimal::ZERO {
        return None;
    }
    value
        .checked_sub(base)?
        .checked_div(base)?
        .checked_mul(Decimal::ONE_HUNDRED)
}

impl PeriodSummary {
    pub fn new(model: &ReportModel, range: SampleRange) -> Option<Self> {
        let mut summary = Self::from_samples(model.equity(), range)?;
        // The equity range is by sample index; the independent fill array
        // has only UTC timestamps. Include every fill at either boundary.
        let window = model.sample_window(range.first, range.last)?;
        for row in model.fills_in_window(window) {
            summary.fill_count += 1;
            match row.side {
                Side::Buy => summary.buy_count += 1,
                Side::Sell => summary.sell_count += 1,
            }
        }
        Some(summary)
    }

    fn from_samples(samples: &[(DateTime<Utc>, Decimal)], range: SampleRange) -> Option<Self> {
        let window = samples.get(range.first..=range.last)?;
        let point = |offset: usize, sample: &(DateTime<Utc>, Decimal)| EquityPoint {
            index: range.first + offset,
            at: sample.0,
            value: sample.1,
        };
        let first = point(0, window.first()?);
        let last = point(window.len() - 1, window.last()?);
        let mut minimum = first;
        let mut maximum = first;
        let mut peak = first;
        let mut drawdown = (first.value > Decimal::ZERO).then_some(LocalDrawdown {
            peak: first,
            trough: first,
            percent: Decimal::ZERO,
        });
        for (offset, sample) in window.iter().enumerate().skip(1) {
            let current = point(offset, sample);
            // Strict comparison retains the earliest exact extrema.
            if current.value < minimum.value {
                minimum = current;
            }
            if current.value > maximum.value {
                maximum = current;
            }
            if current.value > peak.value {
                peak = current;
            }
            // Once a ratio cannot be represented, no later subset may
            // masquerade as the maximum of the full selected window.
            if let Some(previous) = drawdown {
                drawdown = percent(current.value, peak.value).map(|change| {
                    if change < previous.percent {
                        LocalDrawdown {
                            peak,
                            trough: current,
                            percent: change,
                        }
                    } else {
                        previous
                    }
                });
            }
        }
        Some(Self {
            samples: window.len(),
            first,
            last,
            minimum,
            maximum,
            equity_change: last.value.checked_sub(first.value),
            return_percent: percent(last.value, first.value),
            drawdown,
            fill_count: 0,
            buy_count: 0,
            sell_count: 0,
        })
    }
}

/// One cached projection per receipt. No accumulated range history.
#[derive(Default)]
pub(super) struct PeriodCache {
    entry: Option<(String, SampleRange, Option<PeriodSummary>)>,
}

impl PeriodCache {
    pub(super) fn get(
        &mut self,
        model: &ReportModel,
        range: SampleRange,
    ) -> Option<&PeriodSummary> {
        if !self
            .entry
            .as_ref()
            .is_some_and(|(id, previous, _)| id == model.id() && *previous == range)
        {
            self.entry = Some((model.id().into(), range, PeriodSummary::new(model, range)));
        }
        self.entry.as_ref()?.2.as_ref()
    }
}

fn exact(value: Option<Decimal>) -> String {
    value.map_or_else(|| "Unavailable".to_owned(), |v| v.to_string())
}

fn sample_value(point: EquityPoint) -> String {
    format!("{} · sample {} · {}", point.value, point.index, point.at)
}

fn drawdown_label(drawdown: Option<LocalDrawdown>) -> String {
    drawdown.map_or_else(
        || "Unavailable".into(),
        |d| {
            format!(
                "{}% · peak sample {} → trough sample {}",
                d.percent, d.peak.index, d.trough.index
            )
        },
    )
}

fn detail_rows(summary: &PeriodSummary) -> [(&'static str, String); 12] {
    [
        ("Exact equity samples", summary.samples.to_string()),
        ("First equity", sample_value(summary.first)),
        ("Last equity", sample_value(summary.last)),
        ("Minimum equity", sample_value(summary.minimum)),
        ("Maximum equity", sample_value(summary.maximum)),
        (
            "Equity change (reported unit)",
            exact(summary.equity_change),
        ),
        (
            "Change from selected first sample (%)",
            exact(summary.return_percent),
        ),
        (
            "Worst selected-window drawdown",
            drawdown_label(summary.drawdown),
        ),
        ("Inclusive UTC fill rows", summary.fill_count.to_string()),
        ("Buy fills", summary.buy_count.to_string()),
        ("Sell fills", summary.sell_count.to_string()),
        (
            "Selected UTC horizon",
            format!("{} → {}", summary.first.at, summary.last.at),
        ),
    ]
}

pub(super) fn show(
    ui: &mut egui::Ui,
    primary: &ReportModel,
    comparison: Option<&ReportModel>,
    range: SampleRange,
    caches: &mut [PeriodCache; 2],
) -> Option<usize> {
    let mut inspect = None;
    ui.collapsing("Selected-period exact summary", |ui| {
        ui.label("All retained equity samples in the selected plot range, not reduced chart points. Local return and drawdown reset at the first selected sample; fill counts include both UTC boundaries and ignore the separate activity filters.");
        ui.weak("Descriptive sampled observations only. No cross-currency subtraction, annualization, external benchmark or strategy ranking.");
        let [a, b] = caches;
        let Some(first) = a.get(primary, range) else {
            ui.label("Selected period unavailable.");
            return;
        };
        let second = comparison.and_then(|model| b.get(model, range));
        egui::Grid::new("selected-period-exact-summary")
            .striped(true)
            .show(ui, |ui| {
                ui.strong("Metric");
                ui.strong("Primary");
                if comparison.is_some() {
                    ui.strong("Comparison");
                }
                ui.end_row();
                let second_rows = second.map(detail_rows);
                for (i, (label, value)) in detail_rows(first).into_iter().enumerate() {
                    ui.label(label);
                    ui.label(value);
                    if comparison.is_some() {
                        ui.label(second_rows.as_ref().map_or("Unavailable", |r| r[i].1.as_str()));
                    }
                    ui.end_row();
                }
            });
        for (label, summary) in std::iter::once(("Primary", first))
            .chain(second.map(|s| ("Comparison", s))) {
            ui.horizontal_wrapped(|ui| {
                ui.weak(label);
                for (name, point) in [
                    ("Inspect first", summary.first),
                    ("Inspect last", summary.last),
                    ("Inspect minimum", summary.minimum),
                    ("Inspect maximum", summary.maximum),
                ] {
                    if ui.button(name).clicked() { inspect = Some(point.index); }
                }
                if let Some(dd) = summary.drawdown {
                    if ui.button("Inspect drawdown peak").clicked() {
                        inspect = Some(dd.peak.index);
                    }
                    if ui.button("Inspect drawdown trough").clicked() {
                        inspect = Some(dd.trough.index);
                    }
                }
            });
        }
    });
    inspect
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    fn samples(values: &[Decimal]) -> Vec<(DateTime<Utc>, Decimal)> {
        values
            .iter()
            .enumerate()
            .map(|(i, value)| (DateTime::from_timestamp(i as i64, 0).unwrap(), *value))
            .collect()
    }

    fn project(values: &[Decimal], first: usize, last: usize) -> PeriodSummary {
        PeriodSummary::from_samples(&samples(values), SampleRange { first, last }).unwrap()
    }

    #[test]
    fn range_resets_base_and_running_peak_and_preserves_exact_indices() {
        let value = project(&[dec!(200), dec!(100), dec!(110), dec!(88), dec!(99)], 1, 4);
        assert_eq!(value.samples, 4);
        assert_eq!(value.first.index, 1);
        assert_eq!(value.last.index, 4);
        assert_eq!(value.equity_change, Some(dec!(-1)));
        assert_eq!(value.return_percent, Some(dec!(-1)));
        assert_eq!(value.minimum.index, 3);
        assert_eq!(value.maximum.index, 2);
        let dd = value.drawdown.unwrap();
        assert_eq!(dd.percent, dec!(-20));
        assert_eq!((dd.peak.index, dd.trough.index), (2, 3));
    }

    #[test]
    fn extrema_and_worst_drawdown_ties_keep_earliest_exact_indices() {
        let v = project(&[dec!(10), dec!(10), dec!(8), dec!(10), dec!(8)], 0, 4);
        assert_eq!(v.minimum.index, 2);
        assert_eq!(v.maximum.index, 0);
        let dd = v.drawdown.unwrap();
        assert_eq!((dd.peak.index, dd.trough.index), (0, 2));
        assert_eq!(dd.percent, dec!(-20));
    }

    #[test]
    fn single_sample_and_increasing_window_have_zero_local_drawdown() {
        let v = project(&[dec!(10), dec!(20), dec!(30)], 1, 1);
        assert_eq!(v.equity_change, Some(Decimal::ZERO));
        assert_eq!(v.return_percent, Some(Decimal::ZERO));
        assert_eq!(v.drawdown.unwrap().percent, Decimal::ZERO);
        let v = project(&[dec!(10), dec!(20), dec!(30)], 0, 2);
        assert_eq!(v.drawdown.unwrap().percent, Decimal::ZERO);
        assert_eq!(v.return_percent, Some(dec!(200)));
    }

    #[test]
    fn negative_or_zero_start_does_not_manufacture_return_or_drawdown() {
        for start in [dec!(-10), Decimal::ZERO] {
            let v = project(&[start, dec!(10), dec!(5)], 0, 2);
            assert_eq!(v.return_percent, None);
            assert_eq!(v.drawdown, None);
            assert_eq!(v.equity_change, dec!(5).checked_sub(start));
            assert_eq!(v.minimum.value, start);
            assert_eq!(v.maximum.value, dec!(10));
        }
    }

    #[test]
    fn negative_equity_after_positive_peak_is_not_clamped_to_minus_100_percent() {
        let v = project(&[dec!(10), dec!(-5), dec!(1)], 0, 2);
        assert_eq!(v.drawdown.unwrap().percent, dec!(-150));
        assert_eq!(v.return_percent, Some(dec!(-90)));
    }

    #[test]
    fn arithmetic_overflow_is_unavailable_not_truncated_or_recovered_from_suffix() {
        let v = project(&[Decimal::MAX, Decimal::MIN, Decimal::MAX], 0, 2);
        assert_eq!(v.equity_change, Some(Decimal::ZERO));
        assert_eq!(v.return_percent, Some(Decimal::ZERO));
        assert_eq!(v.drawdown, None);
        let v = project(&[dec!(0.0000000000000000000000000001), Decimal::MAX], 0, 1);
        assert_eq!(v.return_percent, None);
        assert_eq!(v.drawdown.unwrap().percent, Decimal::ZERO);
        let v = project(&[Decimal::MIN, Decimal::MAX], 0, 1);
        assert_eq!(v.equity_change, None);
    }

    #[test]
    fn invalid_or_extreme_ranges_never_index_out_of_bounds() {
        let data = samples(&[dec!(1), dec!(2)]);
        for range in [
            SampleRange { first: 2, last: 1 },
            SampleRange {
                first: 0,
                last: usize::MAX,
            },
            SampleRange { first: 3, last: 3 },
            SampleRange {
                first: usize::MAX,
                last: usize::MAX,
            },
        ] {
            assert!(PeriodSummary::from_samples(&data, range).is_none());
        }
        assert!(PeriodSummary::from_samples(&[], SampleRange { first: 0, last: 0 }).is_none());
    }

    #[test]
    fn exact_100k_sample_projection_uses_non_chart_extrema() {
        let mut values = vec![dec!(100); 100_000];
        values[17_432] = dec!(250);
        values[99_998] = dec!(25);
        values[99_999] = dec!(150);
        let v = project(&values, 0, 99_999);
        assert_eq!(v.samples, 100_000);
        assert_eq!((v.maximum.index, v.minimum.index), (17_432, 99_998));
        assert_eq!(v.return_percent, Some(dec!(50)));
        assert_eq!(v.drawdown.unwrap().percent, dec!(-90));
    }
}
