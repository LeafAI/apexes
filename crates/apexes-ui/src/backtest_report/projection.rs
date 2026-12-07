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
        let fills = model.fills_in_window(window).iter().filter(|trade| {
            trade.symbol.contains(symbol_contains)
                && side.is_none_or(|selected| trade.side == selected)
        });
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
            fills
                .clone()
                .take(TRADE_ACTIVITY_BUCKET_LIMIT)
                .count()
                .max(1)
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
            .try_fold(0usize, |peak, (buy, sell)| {
                Some(peak.max(buy.checked_add(*sell)?))
            })?;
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
    #[cfg(test)]
    builds: usize,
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
            #[cfg(test)]
            {
                self.builds += 1;
            }
        }
        &self.entry.as_ref().expect("selection initialized").2
    }
}

/// Single-entry per immutable receipt. No historical filter results are
/// retained. Changes to either receipt, the inclusive range, symbol or side
/// invalidate the corresponding projection.
#[derive(Default)]
pub(super) struct ActivityCache {
    entry: Option<ActivityEntry>,
    #[cfg(test)]
    builds: usize,
}

struct ActivityEntry {
    id: String,
    range: SampleRange,
    symbol: String,
    side: Option<Side>,
    projection: TradeActivityProjection,
}

impl ActivityCache {
    pub fn get(
        &mut self,
        model: &ReportModel,
        range: SampleRange,
        symbol: &str,
        side: Option<Side>,
    ) -> Option<&TradeActivityProjection> {
        let matches = self.entry.as_ref().is_some_and(|entry| {
            entry.id == model.id()
                && entry.range == range
                && entry.symbol == symbol
                && entry.side == side
        });
        if !matches {
            self.entry = None;
            let projection = TradeActivityProjection::filtered(model, range, symbol, side)?;
            self.entry = Some(ActivityEntry {
                id: model.id().to_owned(),
                range,
                symbol: symbol.to_owned(),
                side,
                projection,
            });
            #[cfg(test)]
            {
                self.builds += 1;
            }
        }
        self.entry.as_ref().map(|entry| &entry.projection)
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

    // Use real immutable research receipts, not mocked model identities.
    fn activity_models() -> (ReportModel, ReportModel) {
        use apexes_research::{Artifact, ArtifactKind, Experiment, ResearchStore};
        use std::collections::BTreeMap;
        struct Cleanup(std::path::PathBuf);
        impl Drop for Cleanup {
            fn drop(&mut self) {
                let _ = std::fs::remove_dir_all(&self.0);
            }
        }
        let temp = Cleanup(
            std::env::temp_dir().join(format!("apexes-activity-cache-{}", uuid::Uuid::new_v4())),
        );
        let store = ResearchStore::new(&temp.0).unwrap();
        let retain = |kind, name: &str| {
            store
                .put(
                    &Artifact::new(kind, name, "1", BTreeMap::new(), name.as_bytes().to_vec())
                        .unwrap(),
                )
                .unwrap()
        };
        let dataset = retain(ArtifactKind::Dataset, "dataset");
        let config = retain(ArtifactKind::Configuration, "config");
        let hypothesis = retain(ArtifactKind::Hypothesis, "hypothesis");
        let build = |strategy: &str, count: usize| {
            let experiment = Experiment::new(
                retain(ArtifactKind::Strategy, strategy),
                dataset.clone(),
                hypothesis.clone(),
                config.clone(),
                "test-runtime",
                42,
            )
            .unwrap();
            let output = serde_json::json!({
                "overall": {"total_pnl":"0","sharpe":"0","sortino":"0","calmar":"0","max_drawdown":"0","win_rate":"0","profit_factor":"0","turnover":"0","trade_count":count},
                "equity_curve":[["2026-01-01T00:00:00Z","100"],["2026-01-01T00:00:01Z","99"],["2026-01-01T00:00:02Z","101"]],
                "trades":(0..count).map(|index| serde_json::json!({
                    "filled_at": if index < count / 3 {"2026-01-01T00:00:00Z"} else {"2026-01-01T00:00:01Z"},
                    "symbol":if index%2==0 {"BTCUSDT"} else {"ETHUSDT"},
                    "venue":"Binance", "side":if index%4<2 {"Buy"} else {"Sell"},
                    "price":"100", "quantity":"1", "fee":"0", "fee_currency":"USDT"
                })).collect::<Vec<_>>()
            });
            let id = store
                .run(&experiment, |_| Ok(serde_json::to_vec(&output).unwrap()))
                .unwrap();
            ReportModel::load(&store, &id).unwrap()
        };
        (build("primary", 600), build("comparison", 17))
    }

    #[test]
    fn separate_fill_caches_reuse_exact_attribution_when_switching_receipts() {
        let (primary, comparison) = activity_models();
        let mut caches = [FillCache::default(), FillCache::default()];
        let filter = FillFilter {
            symbol: String::new(),
            side: None,
            window: None,
        };
        for _ in 0..20 {
            let a = caches[0].get(&primary, filter.clone());
            assert_eq!(a.len(), 600);
            assert_eq!(a.breakdown().fills(), 600);
            assert_eq!(
                a.page(&primary, a.last_page()).unwrap().count(),
                FILL_PAGE_SIZE
            );
            let b = caches[1].get(&comparison, filter.clone());
            assert_eq!(b.len(), 17);
            assert_eq!(b.breakdown().fills(), 17);
        }
        assert_eq!(caches[0].builds, 1);
        assert_eq!(caches[1].builds, 1);
        let selected = FillFilter {
            symbol: "BTC".into(),
            side: Some(Side::Buy),
            window: primary.sample_window(0, 0),
        };
        let direct = FillSelection::new(&primary, &selected);
        let cached = caches[0].get(&primary, selected);
        assert_eq!(cached.len(), direct.len());
        assert_eq!(cached.summary(), direct.summary());
        assert_eq!(cached.breakdown().fills(), direct.breakdown().fills());
        assert_eq!(caches[0].builds, 2);
        assert_eq!(caches[1].get(&comparison, filter).len(), 17);
        assert_eq!(caches[1].builds, 1);
    }

    #[test]
    fn activity_cache_rebuilds_only_on_exact_key_changes() {
        let (primary, comparison) = activity_models();
        let all = SampleRange::all(&primary);
        let short = SampleRange { first: 1, last: 1 };
        let mut cache = ActivityCache::default();
        let expected = TradeActivityProjection::new(&primary, all).unwrap();
        assert_eq!(cache.get(&primary, all, "", None), Some(&expected));
        for _ in 0..100 {
            assert_eq!(cache.get(&primary, all, "", None), Some(&expected));
        }
        assert_eq!(cache.builds, 1);
        for (model, range, symbol, side) in [
            (&primary, all, "BTC", None),
            (&primary, all, "BTC", Some(Side::Buy)),
            (&primary, short, "BTC", Some(Side::Buy)),
            (&comparison, short, "BTC", Some(Side::Buy)),
            (&comparison, all, "BTC", Some(Side::Buy)),
            (&comparison, all, "missing", Some(Side::Buy)),
        ] {
            let expected = TradeActivityProjection::filtered(model, range, symbol, side).unwrap();
            assert_eq!(cache.get(model, range, symbol, side), Some(&expected));
        }
        assert_eq!(cache.builds, 7);
        let invalid = SampleRange { first: 2, last: 1 };
        assert!(cache.get(&comparison, invalid, "", None).is_none());
        assert!(cache.entry.is_none());
        assert_eq!(cache.builds, 7);
        assert_eq!(
            cache
                .get(&comparison, all, "", None)
                .unwrap()
                .selected_fills,
            17
        );
        assert_eq!(cache.builds, 8);
    }

    #[test]
    fn independent_activity_caches_preserve_comparison_and_empty_filter() {
        let (primary, comparison) = activity_models();
        let range = SampleRange::all(&primary);
        let mut caches = [ActivityCache::default(), ActivityCache::default()];
        for _ in 0..50 {
            assert_eq!(
                caches[0]
                    .get(&primary, range, "", None)
                    .unwrap()
                    .selected_fills,
                600
            );
            assert_eq!(
                caches[1]
                    .get(&comparison, range, "", None)
                    .unwrap()
                    .selected_fills,
                17
            );
        }
        assert_eq!(caches[0].builds, 1);
        assert_eq!(caches[1].builds, 1);
        assert_eq!(
            caches[0]
                .get(&primary, range, "missing", None)
                .unwrap()
                .selected_fills,
            0
        );
        assert_eq!(
            caches[1]
                .get(&comparison, range, "", None)
                .unwrap()
                .selected_fills,
            17
        );
        assert_eq!(caches[0].builds, 2);
        assert_eq!(caches[1].builds, 1);
    }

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
