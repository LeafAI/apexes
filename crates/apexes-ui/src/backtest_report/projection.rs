//! Bounded presentation projections, without changing the retained report.
use super::{
    FillAttribution, FillBreakdown, FillWindow, ReportError, ReportModel, TradeRow, breakdown,
};
use apexes_core::Side;
use rust_decimal::{Decimal, prelude::ToPrimitive};

pub const PLOT_POINT_LIMIT: usize = 2048;
pub const TRADE_ACTIVITY_BUCKET_LIMIT: usize = 256;
pub const FILL_PAGE_SIZE: usize = 25;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PlotSeries {
    Equity,
    Return,
    Drawdown,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SampleRange {
    pub first: usize,
    pub last: usize,
}

impl SampleRange {
    pub fn all(model: &ReportModel) -> Self {
        Self {
            first: 0,
            last: model.equity().len() - 1,
        }
    }

    pub fn len(self) -> Option<usize> {
        self.last.checked_sub(self.first)?.checked_add(1)
    }

    pub fn is_empty(self) -> bool {
        self.len().is_none()
    }
}

/// Select the earliest minimum and maximum in each contiguous index
/// bucket, with both endpoints retained. Compare exact decimals, not
/// rounded plot coordinates, and emit indices in original order.
fn extrema_indices(range: SampleRange, value: impl Fn(usize) -> Decimal) -> Vec<usize> {
    let count = range.len().expect("validated sample range");
    if count <= PLOT_POINT_LIMIT {
        return (range.first..=range.last).collect();
    }
    let interior = count - 2;
    let buckets = (PLOT_POINT_LIMIT - 2) / 2;
    let mut result = Vec::with_capacity(PLOT_POINT_LIMIT);
    result.push(range.first);
    for bucket in 0..buckets {
        let start = range.first + 1 + interior * bucket / buckets;
        let end = range.first + 1 + interior * (bucket + 1) / buckets;
        let (mut low, mut high) = (start, start);
        let (mut low_value, mut high_value) = (value(start), value(start));
        for index in start + 1..end {
            let candidate = value(index);
            if candidate < low_value {
                low = index;
                low_value = candidate;
            }
            if candidate > high_value {
                high = index;
                high_value = candidate;
            }
        }
        result.push(low.min(high));
        if low != high {
            result.push(low.max(high));
        }
    }
    result.push(range.last);
    result
}

#[derive(Debug, Clone)]
pub struct PlotProjection {
    pub indices: Vec<usize>,
    pub points: Vec<[f64; 2]>,
    pub selected_samples: usize,
}

impl PlotProjection {
    pub fn new(model: &ReportModel, series: PlotSeries, range: SampleRange) -> Option<Self> {
        if range.last >= model.equity().len() {
            return None;
        }
        let selected_samples = range.len()?;
        let value = |index: usize| -> Decimal {
            match series {
                PlotSeries::Equity => model.equity()[index].1,
                PlotSeries::Return => model.returns()[index],
                PlotSeries::Drawdown => model.drawdown()[index],
            }
        };
        let indices = extrema_indices(range, value);
        let origin = model.equity()[0].0;
        let points = indices
            .iter()
            .map(|&index| {
                let at = model.equity()[index].0;
                [
                    (at.timestamp() - origin.timestamp()) as f64
                        + (f64::from(at.timestamp_subsec_nanos())
                            - f64::from(origin.timestamp_subsec_nanos()))
                            / 1e9,
                    value(index).to_f64().expect("decimal fits finite f64"),
                ]
            })
            .collect();
        Some(Self {
            indices,
            points,
            selected_samples,
        })
    }

    pub fn reduced(&self) -> bool {
        self.indices.len() < self.selected_samples
    }
}

/// Bounded, direction-aware cumulative fill counts for the selected UTC
/// sample window. Equal-time fills remain one aggregate observation rather
/// than being assigned an invented order within the timestamp.
#[derive(Debug, Clone, PartialEq)]
pub struct TradeActivityProjection {
    pub buy_points: Vec<[f64; 2]>,
    pub sell_points: Vec<[f64; 2]>,
    pub buy_volume_points: Vec<[f64; 2]>,
    pub sell_volume_points: Vec<[f64; 2]>,
    pub selected_fills: usize,
    pub selected_buys: usize,
    pub selected_sells: usize,
    pub bucket_count: usize,
    pub active_buckets: usize,
    pub peak_bucket_fills: usize,
}

impl TradeActivityProjection {
    pub fn new(model: &ReportModel, range: SampleRange) -> Option<Self> {
        Self::filtered(model, range, "", None)
    }

    /// Apply the same symbol-substring and side semantics as the exact fill
    /// table before aggregating the bounded activity projection.
    pub fn filtered(
        model: &ReportModel,
        range: SampleRange,
        symbol_contains: &str,
        side: Option<Side>,
    ) -> Option<Self> {
        if range.first > range.last || range.last >= model.equity().len() {
            return None;
        }
        let window = model.sample_window(range.first, range.last)?;
        let fills: Vec<_> = model
            .fills_in_window(window)
            .iter()
            .filter(|trade| {
                trade.symbol.contains(symbol_contains)
                    && side.is_none_or(|selected| trade.side == selected)
            })
            .collect();
        let origin = model.equity()[0].0;
        let elapsed_ns = |at: chrono::DateTime<chrono::Utc>,
                          from: chrono::DateTime<chrono::Utc>| {
            (at.timestamp() as i128 - from.timestamp() as i128) * 1_000_000_000
                + at.timestamp_subsec_nanos() as i128
                - from.timestamp_subsec_nanos() as i128
        };
        let span_ns = elapsed_ns(window.end, window.start);
        if span_ns < 0 {
            return None;
        }
        let bucket_count = if span_ns == 0 {
            1
        } else {
            fills.len().clamp(1, TRADE_ACTIVITY_BUCKET_LIMIT)
        };
        let mut buys = vec![0usize; bucket_count];
        let mut sells = vec![0usize; bucket_count];
        for trade in fills {
            let bucket = if span_ns == 0 {
                0
            } else {
                let elapsed = elapsed_ns(trade.filled_at, window.start).clamp(0, span_ns);
                ((elapsed * bucket_count as i128) / span_ns).clamp(0, bucket_count as i128 - 1)
                    as usize
            };
            let count = match trade.side {
                Side::Buy => &mut buys[bucket],
                Side::Sell => &mut sells[bucket],
            };
            *count = count.checked_add(1)?;
        }
        let selected_buys: usize = buys.iter().sum();
        let selected_sells: usize = sells.iter().sum();
        let selected_fills = selected_buys.checked_add(selected_sells)?;
        let active_buckets = buys
            .iter()
            .zip(&sells)
            .filter(|(buy, sell)| **buy > 0 || **sell > 0)
            .count();
        let peak_bucket_fills = buys
            .iter()
            .zip(&sells)
            .map(|(buy, sell)| buy.checked_add(*sell))
            .collect::<Option<Vec<_>>>()?
            .into_iter()
            .max()
            .unwrap_or(0);
        let start_seconds = elapsed_ns(window.start, origin) as f64 / 1_000_000_000.0;
        let mut buy_points = vec![[start_seconds, 0.0]];
        let mut sell_points = vec![[start_seconds, 0.0]];
        let mut buy_volume_points = Vec::with_capacity(bucket_count);
        let mut sell_volume_points = Vec::with_capacity(bucket_count);
        if span_ns == 0 {
            // There is no timestamp information with which to order fills.
            buy_points[0][1] = selected_buys as f64;
            sell_points[0][1] = selected_sells as f64;
            buy_volume_points.push([start_seconds, selected_buys as f64]);
            sell_volume_points.push([start_seconds, selected_sells as f64]);
        } else {
            let span_seconds = span_ns as f64 / 1_000_000_000.0;
            let (mut cumulative_buys, mut cumulative_sells) = (0usize, 0usize);
            for bucket in 0..bucket_count {
                cumulative_buys = cumulative_buys.checked_add(buys[bucket])?;
                cumulative_sells = cumulative_sells.checked_add(sells[bucket])?;
                let bucket_start =
                    start_seconds + span_seconds * bucket as f64 / bucket_count as f64;
                let bucket_end =
                    start_seconds + span_seconds * (bucket + 1) as f64 / bucket_count as f64;
                let bucket_midpoint = bucket_start + (bucket_end - bucket_start) / 2.0;
                buy_volume_points.push([bucket_midpoint, buys[bucket] as f64]);
                sell_volume_points.push([bucket_midpoint, sells[bucket] as f64]);
                buy_points.push([bucket_end, cumulative_buys as f64]);
                sell_points.push([bucket_end, cumulative_sells as f64]);
            }
        }
        Some(Self {
            buy_points,
            sell_points,
            buy_volume_points,
            sell_volume_points,
            selected_fills,
            selected_buys,
            selected_sells,
            bucket_count,
            active_buckets,
            peak_bucket_fills,
        })
    }
}

/// Cache key includes every control that affects the fill selection.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FillFilter {
    pub symbol: String,
    pub side: Option<Side>,
    pub window: Option<FillWindow>,
}

#[derive(Debug, Clone)]
pub struct FillSelection {
    report_id: String,
    indices: Vec<usize>,
    summary: Result<FillAttribution, ReportError>,
    breakdown: FillBreakdown,
    native_fees: Vec<(String, Decimal)>,
}

impl FillSelection {
    pub fn new(model: &ReportModel, filter: &FillFilter) -> Self {
        let fills = model.trades();
        let range = match filter.window {
            Some(window) if window.start > window.end => 0..0,
            Some(window) => {
                let first = fills.partition_point(|trade| trade.filled_at < window.start);
                let last = fills.partition_point(|trade| trade.filled_at <= window.end);
                first..last
            }
            None => 0..fills.len(),
        };
        let indices: Vec<_> = range
            .filter(|&index| {
                let trade = &fills[index];
                trade.symbol.contains(&filter.symbol)
                    && filter.side.is_none_or(|side| side == trade.side)
            })
            .collect();
        let summary = FillAttribution::summarize(indices.iter().map(|&index| &fills[index]));
        let native_fees = summary
            .as_ref()
            .map(|s| {
                s.native_fees
                    .iter()
                    .map(|(asset, &amount)| (asset.clone(), amount))
                    .collect()
            })
            .unwrap_or_default();
        let breakdown = FillBreakdown::new(indices.iter().map(|&index| &fills[index]));
        Self {
            report_id: model.id().to_owned(),
            indices,
            summary,
            breakdown,
            native_fees,
        }
    }

    pub fn len(&self) -> usize {
        self.indices.len()
    }

    pub fn is_empty(&self) -> bool {
        self.indices.is_empty()
    }

    pub fn summary(&self) -> &Result<FillAttribution, ReportError> {
        &self.summary
    }

    pub fn breakdown(&self) -> &FillBreakdown {
        &self.breakdown
    }

    /// No partial native totals are exposed if the legacy summary overflowed.
    pub fn native_fee_page(&self, page: usize) -> Option<&[(String, Decimal)]> {
        self.summary.as_ref().ok()?;
        Some(breakdown::page_slice(&self.native_fees, page))
    }

    pub fn native_fee_last_page(&self) -> usize {
        breakdown::last_page(self.native_fees.len())
    }

    pub fn last_page(&self) -> usize {
        self.len().saturating_sub(1) / FILL_PAGE_SIZE
    }

    /// Clamp an out-of-range page, including usize::MAX, before multiplying.
    pub fn page<'a>(
        &'a self,
        model: &'a ReportModel,
        page: usize,
    ) -> Option<impl Iterator<Item = &'a TradeRow>> {
        if self.report_id != model.id() {
            return None;
        }
        let offset = page.min(self.last_page()) * FILL_PAGE_SIZE;
        let end = (offset + FILL_PAGE_SIZE).min(self.indices.len());
        Some(
            self.indices[offset..end]
                .iter()
                .map(|&index| &model.trades()[index]),
        )
    }
}

#[derive(Default)]
pub(super) struct FillCache {
    entry: Option<(String, FillFilter, FillSelection)>,
}

impl FillCache {
    pub fn get(&mut self, model: &ReportModel, filter: FillFilter) -> &FillSelection {
        let matches = self
            .entry
            .as_ref()
            .is_some_and(|(id, previous, _)| id == model.id() && previous == &filter);
        if !matches {
            let selection = FillSelection::new(model, &filter);
            self.entry = Some((model.id().to_owned(), filter, selection));
        }
        &self.entry.as_ref().expect("selection initialized").2
    }
}

/// A single selected window, shared across both comparison curves.
/// Cached projections are regenerated only when range or normalization
/// changes, and cloned into the plotting library at bounded cardinality.
pub(super) struct PlotCache {
    range: SampleRange,
    relative: bool,
    pub equity: Vec<PlotProjection>,
    pub drawdown: Vec<PlotProjection>,
}

impl PlotCache {
    pub fn new(
        primary: &ReportModel,
        comparison: Option<&ReportModel>,
        range: SampleRange,
        relative: bool,
    ) -> Self {
        let models = std::iter::once(primary).chain(comparison);
        let series = if relative {
            PlotSeries::Return
        } else {
            PlotSeries::Equity
        };
        let equity = models
            .clone()
            .map(|model| PlotProjection::new(model, series, range).expect("bounded range"))
            .collect();
        let drawdown = models
            .map(|model| {
                PlotProjection::new(model, PlotSeries::Drawdown, range).expect("bounded range")
            })
            .collect();
        Self {
            range,
            relative,
            equity,
            drawdown,
        }
    }

    pub fn update(
        &mut self,
        primary: &ReportModel,
        comparison: Option<&ReportModel>,
        range: SampleRange,
        relative: bool,
    ) {
        if self.range != range || self.relative != relative {
            *self = Self::new(primary, comparison, range, relative);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exact_small_ranges_and_single_point() {
        for length in [1, 2, 3, PLOT_POINT_LIMIT] {
            let range = SampleRange {
                first: 10,
                last: 10 + length - 1,
            };
            assert_eq!(
                extrema_indices(range, |_| Decimal::ZERO),
                (10..10 + length).collect::<Vec<_>>()
            );
        }
    }

    #[test]
    fn bounded_extrema_preserve_order_endpoints_and_narrow_spikes() {
        let range = SampleRange {
            first: 3,
            last: 99_999,
        };
        let values = |index| match index {
            47_123 => Decimal::MAX,
            49_321 => Decimal::MIN,
            _ => Decimal::ZERO,
        };
        let indices = extrema_indices(range, values);
        assert_eq!(indices.first(), Some(&range.first));
        assert_eq!(indices.last(), Some(&range.last));
        assert!(indices.len() <= PLOT_POINT_LIMIT);
        assert!(indices.windows(2).all(|pair| pair[0] < pair[1]));
        assert!(indices.contains(&47_123) && indices.contains(&49_321));
        assert_eq!(indices, extrema_indices(range, values));
    }

    #[test]
    fn ties_choose_earliest_and_extrema_emit_chronological_not_value_order() {
        let range = SampleRange {
            first: 0,
            last: 5000,
        };
        let values = |index| match index {
            1 | 2 => Decimal::ONE,
            3 | 4 => Decimal::NEGATIVE_ONE,
            _ => Decimal::ZERO,
        };
        let indices = extrema_indices(range, values);
        assert_eq!(&indices[..3], &[0, 1, 3]);
        assert!(!indices.contains(&2));
        assert!(!indices.contains(&4));
    }

    #[test]
    fn range_arithmetic_refuses_underflow_and_overflow() {
        assert!(SampleRange { first: 2, last: 1 }.is_empty());
        assert_eq!(
            SampleRange {
                first: 0,
                last: usize::MAX
            }
            .len(),
            None
        );
    }
}
