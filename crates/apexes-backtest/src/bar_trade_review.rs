//! Compare selected normalized trade and bar observations on a fixed UTC grid.
//! No inference of exchange completeness, trade eligibility or market sessions.

use crate::{
    historical_dataset::{DatasetManifest, OBSERVATION_SCHEMA, StreamKind},
    source_coverage::SourceCoverage,
};
use apexes_core::{Bar, BarInterval, MarketEvent, Venue};
use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;

pub const MAX_EVENTS: usize = 500_000;
pub const MAX_EVENT_BYTES: usize = 128 * 1024 * 1024;
pub const MAX_COVERAGE_BYTES: usize = 32 * 1024 * 1024;
pub const MAX_BUCKETS: usize = 100_000;
pub const MAX_EXAMPLES: usize = 128;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BarTradeScope {
    pub venue: Venue,
    pub symbol: String,
    pub interval: BarInterval,
}

fn seconds(interval: BarInterval) -> i64 {
    match interval {
        BarInterval::OneSecond => 1,
        BarInterval::OneMinute => 60,
        BarInterval::FiveMinutes => 300,
        BarInterval::FifteenMinutes => 900,
        BarInterval::OneHour => 3600,
        BarInterval::OneDay => 86400,
    }
}

/// Exact positive sum. Conservative refusal on intermediate overflow or
/// an unrepresentable coefficient/scale, never a rounded match.
fn exact_sum(a: Decimal, b: Decimal) -> Result<Decimal, String> {
    let a = a.normalize();
    let b = b.normalize();
    let mut scale = a.scale().max(b.scale());
    let align = |value: Decimal| {
        value
            .mantissa()
            .checked_mul(10_i128.pow(scale - value.scale()))
    };
    let mut sum = align(a)
        .and_then(|x| align(b).and_then(|y| x.checked_add(y)))
        .ok_or("trade volume exceeds exact arithmetic capacity")?;
    while scale > 0 && sum % 10 == 0 {
        sum /= 10;
        scale -= 1;
    }
    Decimal::try_from_i128_with_scale(sum, scale)
        .map_err(|_| "trade volume exceeds exact decimal capacity".into())
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Ohlcv {
    pub open: Decimal,
    pub high: Decimal,
    pub low: Decimal,
    pub close: Decimal,
    pub volume: Decimal,
}

impl From<&Bar> for Ohlcv {
    fn from(b: &Bar) -> Self {
        Self {
            open: b.open,
            high: b.high,
            low: b.low,
            close: b.close,
            volume: b.volume,
        }
    }
}

impl Ohlcv {
    fn valid(&self) -> bool {
        self.low > Decimal::ZERO
            && self.low <= self.open
            && self.open <= self.high
            && self.low <= self.close
            && self.close <= self.high
            && self.volume >= Decimal::ZERO
    }

    fn update(&mut self, price: Decimal, quantity: Decimal) -> Result<(), String> {
        self.volume = exact_sum(self.volume, quantity)?;
        self.high = self.high.max(price);
        self.low = self.low.min(price);
        self.close = price;
        Ok(())
    }
}

#[derive(Default)]
struct Bucket {
    bar: Option<Ohlcv>,
    from_trades: Option<Ohlcv>,
    trades: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Difference {
    Mismatch,
    TradesWithoutBar,
    BarWithoutTrades,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Example {
    pub open_time: DateTime<Utc>,
    pub kind: Difference,
    pub trade_count: usize,
    pub recorded: Option<Ohlcv>,
    pub reconstructed: Option<Ohlcv>,
    pub differing_fields: Vec<&'static str>,
}

#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize)]
pub struct Counts {
    pub trades: usize,
    pub bars: usize,
    pub trade_buckets: usize,
    pub matched: usize,
    pub mismatched: usize,
    pub trades_without_bar: usize,
    pub bars_without_trades: usize,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct BarTradeReview {
    pub schema_version: u32,
    pub kind: &'static str,
    pub selected_manifest_sha256: String,
    pub selected_coverage_sha256: String,
    pub replay_sha256: String,
    pub scope: BarTradeScope,
    pub counts: Counts,
    pub examples: Vec<Example>,
    pub omitted_examples: usize,
    pub selected_manifest_verified: bool,
    pub selected_coverage_verified: bool,
    pub normalized_events_verified: bool,
    pub collection_receipts_reconciled: bool,
    pub nonempty_observed_buckets_agree: bool,
    pub raw_source_verified: bool,
    pub trade_eligibility_verified: bool,
    pub upstream_completeness_verified: bool,
    pub independent_provenance_verified: bool,
    pub deployment_authorized: bool,
}

fn fields(a: &Ohlcv, b: &Ohlcv) -> Vec<&'static str> {
    [
        ("open", a.open, b.open),
        ("high", a.high, b.high),
        ("low", a.low, b.low),
        ("close", a.close, b.close),
        ("volume", a.volume, b.volume),
    ]
    .into_iter()
    .filter_map(|(name, x, y)| (x != y).then_some(name))
    .collect()
}

fn aggregate(
    events: &[MarketEvent],
    scope: &BarTradeScope,
) -> Result<BTreeMap<i64, Bucket>, String> {
    let step = seconds(scope.interval);
    let mut buckets: BTreeMap<i64, Bucket> = BTreeMap::new();
    for event in events {
        if event.venue() != scope.venue || event.symbol() != scope.symbol {
            continue;
        }
        let key = match event {
            MarketEvent::Trade(t) => {
                if t.price <= Decimal::ZERO
                    || t.quantity <= Decimal::ZERO
                    || t.timestamp.timestamp_subsec_nanos() >= 1_000_000_000
                {
                    return Err("invalid selected trade".into());
                }
                t.timestamp.timestamp().div_euclid(step) * step
            }
            MarketEvent::Bar(b) if b.interval == scope.interval => {
                if b.open_time.timestamp_subsec_nanos() != 0
                    || b.open_time.timestamp().rem_euclid(step) != 0
                    || b.close_time.timestamp_subsec_nanos() != 0
                    || b.open_time.timestamp().checked_add(step) != Some(b.close_time.timestamp())
                {
                    return Err("selected bar is not UTC-grid aligned".into());
                }
                b.open_time.timestamp()
            }
            _ => continue,
        };
        if buckets.len() >= MAX_BUCKETS && !buckets.contains_key(&key) {
            return Err("selected bar/trade bucket budget exceeded".into());
        }
        let bucket = buckets.entry(key).or_default();
        match event {
            MarketEvent::Trade(t) => {
                if let Some(values) = &mut bucket.from_trades {
                    values.update(t.price, t.quantity)?;
                } else {
                    bucket.from_trades = Some(Ohlcv {
                        open: t.price,
                        high: t.price,
                        low: t.price,
                        close: t.price,
                        volume: t.quantity,
                    });
                }
                bucket.trades += 1;
            }
            MarketEvent::Bar(b) => {
                let values = Ohlcv::from(b);
                if !values.valid() || bucket.bar.replace(values).is_some() {
                    return Err("invalid or duplicate selected bar".into());
                }
            }
            _ => return Err("unexpected selected event".into()),
        }
    }
    Ok(buckets)
}

/// Verify independently selected manifest and coverage bytes, reconcile
/// the original normalized events and receipts, then compare one market
/// and one explicitly selected interval. Differences are diagnostic, not
/// proof of missing upstream data or a failed source contract.
pub fn review_selected_bars(
    manifest_bytes: &[u8],
    manifest_sha: &str,
    events: &[MarketEvent],
    coverage_bytes: &[u8],
    coverage_sha: &str,
    scope: BarTradeScope,
) -> Result<BarTradeReview, String> {
    if events.len() > MAX_EVENTS
        || coverage_bytes.is_empty()
        || coverage_bytes.len() > MAX_COVERAGE_BYTES
        || scope.symbol.is_empty()
        || scope.symbol.len() > 128
        || scope.symbol.trim() != scope.symbol
    {
        return Err("bar review exceeds admission bounds".into());
    }
    let manifest = DatasetManifest::decode_selected_manifest(manifest_bytes, manifest_sha)?;
    if manifest.schema_version != OBSERVATION_SCHEMA {
        return Err("bar review requires observation-ordered manifest".into());
    }
    if format!("{:x}", Sha256::digest(coverage_bytes)) != coverage_sha {
        return Err("selected coverage digest mismatch".into());
    }
    let coverage: SourceCoverage =
        serde_json::from_slice(coverage_bytes).map_err(|_| "invalid selected coverage JSON")?;
    if coverage.schema_version != 2 {
        return Err("interval-specific source coverage required".into());
    }
    let selected = |kind, interval| {
        coverage.streams.iter().any(|stream| {
            stream.stream.venue == scope.venue
                && stream.stream.symbol == scope.symbol
                && stream.stream.kind == kind
                && stream.bar_interval == interval
        })
    };
    if !selected(StreamKind::Trade, None) || !selected(StreamKind::Bar, Some(scope.interval)) {
        return Err("selected trade and bar receipt scopes required".into());
    }
    coverage.verify(&manifest, events)?;
    let buckets = aggregate(events, &scope)?;
    let mut counts = Counts::default();
    let mut examples = Vec::new();
    let mut omitted_examples = 0;
    for (time, bucket) in buckets {
        counts.trades += bucket.trades;
        counts.bars += usize::from(bucket.bar.is_some());
        counts.trade_buckets += usize::from(bucket.from_trades.is_some());
        let (kind, differing_fields) = match (&bucket.bar, &bucket.from_trades) {
            (Some(a), Some(b)) => {
                let differences = fields(a, b);
                if differences.is_empty() {
                    counts.matched += 1;
                    continue;
                }
                counts.mismatched += 1;
                (Difference::Mismatch, differences)
            }
            (Some(_), None) => {
                counts.bars_without_trades += 1;
                (Difference::BarWithoutTrades, Vec::new())
            }
            (None, Some(_)) => {
                counts.trades_without_bar += 1;
                (Difference::TradesWithoutBar, Vec::new())
            }
            (None, None) => return Err("empty comparison bucket".into()),
        };
        if examples.len() == MAX_EXAMPLES {
            omitted_examples += 1;
            continue;
        }
        examples.push(Example {
            open_time: DateTime::from_timestamp(time, 0).ok_or("invalid bucket timestamp")?,
            kind,
            trade_count: bucket.trades,
            recorded: bucket.bar,
            reconstructed: bucket.from_trades,
            differing_fields,
        });
    }
    let agree = counts.matched > 0
        && counts.mismatched == 0
        && counts.trades_without_bar == 0
        && counts.bars_without_trades == 0;
    Ok(BarTradeReview {
        schema_version: 1,
        kind: "selected_normalized_bar_trade_review",
        selected_manifest_sha256: manifest_sha.into(),
        selected_coverage_sha256: coverage_sha.into(),
        replay_sha256: manifest.replay_sha256,
        scope,
        counts,
        examples,
        omitted_examples,
        selected_manifest_verified: true,
        selected_coverage_verified: true,
        normalized_events_verified: true,
        collection_receipts_reconciled: true,
        nonempty_observed_buckets_agree: agree,
        raw_source_verified: false,
        trade_eligibility_verified: false,
        upstream_completeness_verified: false,
        independent_provenance_verified: false,
        deployment_authorized: false,
    })
}

pub mod cross_interval;
