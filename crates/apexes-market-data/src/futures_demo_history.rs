//! Public-only, product-scoped V7 mark history. This is observed REST
//! history, not a live market feed, strategy decision or order receipt.
//! A capture selects its closed interval BEFORE requesting its pages;
//! advancing history never repairs earlier missing observations.
use apexes_core::UsdmEnvironment;
use chrono::Utc;
use reqwest::{Client, Response};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet},
    time::Duration,
};
use tokio::time::{Instant, timeout};

const BASE: &str = "https://demo-fapi.binance.com/fapi/v1";
const DEFAULT_SYMBOL: &str = "BTCUSDT";
pub const BAR_MS: i64 = 900_000;
const DAY_MS: i64 = 86_400_000;
const FUND_MS: i64 = 28_800_000;
pub const WARMUP_BARS: usize = 28 * 96 + 1;
const BOOTSTRAP_BARS: usize = 29 * 96;
const MAX_RETAINED_BARS: usize = 90 * 96;
const MAX_ADVANCE_BARS: usize = 96;
const PAGE_LIMIT: usize = 1000;
const MAX_RESPONSE: usize = 2 * 1024 * 1024;
const PUBLICATION_GRACE_MS: i64 = 2_000;
const CLOCK_TOLERANCE_MS: i64 = 2_000;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HistoryError {
    Transport,
    Clock,
    Stale,
    Range,
    Mark,
    Funding,
    Continuity,
}
impl std::fmt::Display for HistoryError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "USD-M demo history refused: {self:?}")
    }
}
impl std::error::Error for HistoryError {}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct MarkBar {
    pub open_ms: i64,
    pub close_ms: i64,
    pub open: Decimal,
    pub high: Decimal,
    pub low: Decimal,
    pub close: Decimal,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct SettledFunding {
    pub time_ms: i64,
    pub rate: Decimal,
    pub mark_price: Decimal,
}

/// The public REST response is known no earlier than this observed time.
/// Settlement time alone is not evidence of when it became available.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct FundingObservation {
    pub settlement: SettledFunding,
    pub observed_at_ms: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
struct PageReceipt {
    path: &'static str,
    start_ms: i64,
    end_exclusive_ms: i64,
    count: usize,
    body_sha256: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct Gap {
    pub start_ms: i64,
    pub end_exclusive_ms: i64,
}

#[derive(Debug, Serialize)]
struct Batch {
    start_ms: i64,
    end_exclusive_ms: i64,
    selected_server_ms: i64,
    completed_server_ms: i64,
    observed_at_ms: i64,
    bars: Vec<MarkBar>,
    funding: Vec<FundingObservation>,
    pages: Vec<PageReceipt>,
}

/// Only the fixed public reader can construct this history outside tests.
/// Append-only within the bounded session; never silently overwrite a
/// completed interval or substitute trade-price candles for missing marks.
#[derive(Debug, Serialize)]
pub struct DemoMarkHistory {
    product: &'static str,
    symbol: String,
    source: &'static str,
    start_ms: i64,
    end_exclusive_ms: i64,
    contiguous_tail_bars: usize,
    missing_bars: usize,
    gaps: Vec<Gap>,
    observed_at_ms: i64,
    first_funding: BTreeMap<i64, FundingObservation>,
    batches: Vec<Batch>,
    live_execution_authorized: bool,
}

impl DemoMarkHistory {
    fn new(symbol: &str, batch: Batch) -> Result<Self, HistoryError> {
        let start = batch.start_ms;
        if batch.end_exclusive_ms - start != BOOTSTRAP_BARS as i64 * BAR_MS {
            return Err(HistoryError::Range);
        }
        let mut history = Self {
            product: "binance-usdm-demo",
            symbol: symbol.to_owned(),
            source: BASE,
            start_ms: start,
            end_exclusive_ms: start,
            contiguous_tail_bars: 0,
            missing_bars: 0,
            gaps: Vec::new(),
            observed_at_ms: 0,
            first_funding: BTreeMap::new(),
            batches: Vec::new(),
            live_execution_authorized: false,
        };
        history.append(batch)?;
        Ok(history)
    }

    fn append(&mut self, batch: Batch) -> Result<(), HistoryError> {
        if batch.start_ms != self.end_exclusive_ms
            || batch.end_exclusive_ms <= batch.start_ms
            || batch.end_exclusive_ms - self.start_ms > MAX_RETAINED_BARS as i64 * BAR_MS
            || batch.observed_at_ms < self.observed_at_ms
            || self
                .batches
                .last()
                .is_some_and(|b| batch.selected_server_ms < b.completed_server_ms)
        {
            return Err(HistoryError::Continuity);
        }
        // Keep the first observation of each settlement immutable.
        let mut first_funding = self.first_funding.clone();
        for f in &batch.funding {
            let boundary = funding_boundary(f.settlement.time_ms);
            if let Some(prior) = first_funding.get(&boundary) {
                if prior.settlement != f.settlement {
                    return Err(HistoryError::Funding);
                }
            } else {
                first_funding.insert(boundary, *f);
            }
        }
        let mut cursor = batch.start_ms;
        let mut tail = self.contiguous_tail_bars;
        let mut missing = self.missing_bars;
        let mut gaps = Vec::new();
        for bar in &batch.bars {
            if bar.open_ms < cursor || bar.open_ms >= batch.end_exclusive_ms {
                return Err(HistoryError::Mark);
            }
            if bar.open_ms > cursor {
                gaps.push(Gap {
                    start_ms: cursor,
                    end_exclusive_ms: bar.open_ms,
                });
                missing += ((bar.open_ms - cursor) / BAR_MS) as usize;
                tail = 0;
            }
            tail += 1;
            cursor = bar.open_ms + BAR_MS;
        }
        if cursor < batch.end_exclusive_ms {
            gaps.push(Gap {
                start_ms: cursor,
                end_exclusive_ms: batch.end_exclusive_ms,
            });
            missing += ((batch.end_exclusive_ms - cursor) / BAR_MS) as usize;
            tail = 0;
        }
        for gap in gaps {
            if let Some(previous) = self.gaps.last_mut()
                && previous.end_exclusive_ms == gap.start_ms
            {
                previous.end_exclusive_ms = gap.end_exclusive_ms;
            } else {
                self.gaps.push(gap);
            }
        }
        self.contiguous_tail_bars = tail;
        self.missing_bars = missing;
        self.end_exclusive_ms = batch.end_exclusive_ms;
        self.observed_at_ms = batch.observed_at_ms;
        self.first_funding = first_funding;
        self.batches.push(batch);
        Ok(())
    }

    pub fn symbol(&self) -> &str {
        &self.symbol
    }

    pub fn start_ms(&self) -> i64 {
        self.start_ms
    }
    pub fn end_exclusive_ms(&self) -> i64 {
        self.end_exclusive_ms
    }
    pub fn observed_at_ms(&self) -> i64 {
        self.observed_at_ms
    }
    pub fn contiguous_tail_bars(&self) -> usize {
        self.contiguous_tail_bars
    }
    pub fn missing_bars(&self) -> usize {
        self.missing_bars
    }
    pub fn gaps(&self) -> &[Gap] {
        &self.gaps
    }

    /// This is a coverage predicate, not a permission to trade. The
    /// caller must separately prove a fresh history/price/risk context.
    pub fn has_momentum_warmup(&self) -> bool {
        self.contiguous_tail_bars >= WARMUP_BARS
    }

    pub fn bars(&self) -> impl Iterator<Item = &MarkBar> {
        self.batches.iter().flat_map(|b| b.bars.iter())
    }

    /// Find the latest settlement known strictly BEFORE a decision time.
    /// A funding record fetched later is not backdated to settlement time.
    pub fn settled_before(&self, decision_ms: i64) -> Option<FundingObservation> {
        self.settled_before_boundary(decision_ms, decision_ms)
    }

    /// At a delayed decision after a bar boundary, retain the preceding
    /// settlement convention of the research. Do not use a new settlement
    /// at the boundary even if it is already visible at the decision.
    pub fn settled_before_boundary(
        &self,
        boundary_ms: i64,
        decision_ms: i64,
    ) -> Option<FundingObservation> {
        if boundary_ms > decision_ms {
            return None;
        }
        self.first_funding
            .values()
            .copied()
            .filter(|f| {
                f.observed_at_ms < decision_ms
                    && f.settlement.time_ms < boundary_ms
                    && decision_ms.saturating_sub(f.settlement.time_ms) <= FUND_MS + 60_000
            })
            .max_by_key(|f| f.settlement.time_ms)
    }
}

#[derive(Deserialize)]
struct TimeWire {
    #[serde(rename = "serverTime")]
    server_ms: i64,
}

/// The bracket is local wall and monotonic time around a fixed public
/// time request. Never silently adjust the host clock or assume a
/// zero-latency offset. This is a bounded consistency check, not NTP.
#[derive(Debug, Clone, Copy)]
struct Clock {
    server_ms: i64,
    wall_ms: i64,
    mono: Instant,
}
impl Clock {
    fn checked(
        server_ms: i64,
        before_ms: i64,
        after_ms: i64,
        elapsed_ms: i64,
        mono: Instant,
    ) -> Result<Self, HistoryError> {
        if server_ms <= FUND_MS
            || server_ms > i64::MAX - DAY_MS * 100
            || before_ms <= FUND_MS
            || after_ms < before_ms
            || !(0..=CLOCK_TOLERANCE_MS).contains(&elapsed_ms)
            || (after_ms - before_ms).abs_diff(elapsed_ms) > 250
            || server_ms < before_ms.saturating_sub(CLOCK_TOLERANCE_MS)
            || server_ms > after_ms.saturating_add(CLOCK_TOLERANCE_MS)
        {
            return Err(HistoryError::Clock);
        }
        Ok(Self {
            server_ms,
            wall_ms: after_ms,
            mono,
        })
    }

    fn closed_end(self) -> i64 {
        (self.server_ms - PUBLICATION_GRACE_MS) / BAR_MS * BAR_MS
    }

    fn check_continuation(self, later: Self) -> Result<(), HistoryError> {
        if later.mono < self.mono
            || later.server_ms < self.server_ms
            || later.wall_ms < self.wall_ms
        {
            return Err(HistoryError::Clock);
        }
        let elapsed = i64::try_from(later.mono.duration_since(self.mono).as_millis())
            .map_err(|_| HistoryError::Clock)?;
        if (later.server_ms - self.server_ms).abs_diff(elapsed) > CLOCK_TOLERANCE_MS as u64
            || (later.wall_ms - self.wall_ms).abs_diff(elapsed) > 250
        {
            return Err(HistoryError::Clock);
        }
        Ok(())
    }
}

fn price(text: &str) -> Result<Decimal, HistoryError> {
    Decimal::from_str_exact(text)
        .ok()
        .filter(|p| *p > Decimal::ZERO)
        .ok_or(HistoryError::Mark)
}

// Binance mark-price kline arrays use string OHLC values and integer
// open/close timestamps. Unknown fields are not used for trade volume.
type MarkWire = (
    i64,
    String,
    String,
    String,
    String,
    serde_json::Value,
    i64,
    serde_json::Value,
    serde_json::Value,
    serde_json::Value,
    serde_json::Value,
    serde_json::Value,
);

fn decode_marks(bytes: &[u8], start: i64, end: i64) -> Result<Vec<MarkBar>, HistoryError> {
    let rows: Vec<MarkWire> = serde_json::from_slice(bytes).map_err(|_| HistoryError::Mark)?;
    if rows.len() > PAGE_LIMIT || rows.len() as i64 > (end - start) / BAR_MS {
        return Err(HistoryError::Mark);
    }
    let mut out: Vec<MarkBar> = Vec::with_capacity(rows.len());
    for (open_ms, o, h, l, c, _, close_ms, _, _, _, _, _) in rows {
        if open_ms < start
            || open_ms >= end
            || open_ms % BAR_MS != 0
            || close_ms != open_ms + BAR_MS - 1
            || out.last().is_some_and(|b| b.open_ms >= open_ms)
        {
            return Err(HistoryError::Mark);
        }
        let (open, high, low, close) = (price(&o)?, price(&h)?, price(&l)?, price(&c)?);
        if low > open.min(close) || high < open.max(close) {
            return Err(HistoryError::Mark);
        }
        out.push(MarkBar {
            open_ms,
            close_ms,
            open,
            high,
            low,
            close,
        });
    }
    Ok(out)
}

#[derive(Deserialize)]
struct FundingWire {
    symbol: String,
    #[serde(rename = "fundingTime")]
    time_ms: i64,
    #[serde(rename = "fundingRate")]
    rate: String,
    #[serde(rename = "markPrice")]
    mark_price: String,
}
fn funding_boundary(time_ms: i64) -> i64 {
    ((time_ms + FUND_MS / 2) / FUND_MS) * FUND_MS
}

fn decode_funding(
    symbol: &str,
    bytes: &[u8],
    start: i64,
    end: i64,
) -> Result<Vec<SettledFunding>, HistoryError> {
    let rows: Vec<FundingWire> =
        serde_json::from_slice(bytes).map_err(|_| HistoryError::Funding)?;
    let mut out: Vec<SettledFunding> = Vec::new();
    let mut seen = BTreeSet::new();
    if rows.len() > 5 {
        return Err(HistoryError::Funding);
    }
    for r in rows {
        if r.symbol != symbol
            || r.time_ms < start
            || r.time_ms >= end
            || out.last().is_some_and(|p| p.time_ms >= r.time_ms)
        {
            return Err(HistoryError::Funding);
        }
        let boundary = funding_boundary(r.time_ms);
        let rate = Decimal::from_str_exact(&r.rate).map_err(|_| HistoryError::Funding)?;
        let mark_price = price(&r.mark_price).map_err(|_| HistoryError::Funding)?;
        if boundary.abs_diff(r.time_ms) > 2000
            || !seen.insert(boundary)
            || rate.abs() > Decimal::ONE
        {
            return Err(HistoryError::Funding);
        }
        out.push(SettledFunding {
            time_ms: r.time_ms,
            rate,
            mark_price,
        });
    }
    Ok(out)
}

async fn bounded_body(mut response: Response) -> Result<Vec<u8>, HistoryError> {
    if response.status() != reqwest::StatusCode::OK
        || response
            .content_length()
            .is_some_and(|n| n > MAX_RESPONSE as u64)
    {
        return Err(HistoryError::Transport);
    }
    let mut bytes = Vec::new();
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(|_| HistoryError::Transport)?
    {
        if chunk.len() > MAX_RESPONSE - bytes.len() {
            return Err(HistoryError::Transport);
        }
        bytes.extend_from_slice(&chunk);
    }
    Ok(bytes)
}

pub struct DemoMarkHistoryReader {
    environment: UsdmEnvironment,
    symbol: String,
    client: Client,
}

impl DemoMarkHistoryReader {
    pub fn new() -> Result<Self, HistoryError> {
        Self::new_for_environment_and_symbol(UsdmEnvironment::Demo, DEFAULT_SYMBOL)
    }

    pub fn new_for_environment(environment: UsdmEnvironment) -> Result<Self, HistoryError> {
        Self::new_for_environment_and_symbol(environment, DEFAULT_SYMBOL)
    }

    pub fn new_for_environment_and_symbol(
        environment: UsdmEnvironment,
        symbol: &str,
    ) -> Result<Self, HistoryError> {
        if symbol.is_empty()
            || !symbol
                .bytes()
                .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit())
        {
            return Err(HistoryError::Range);
        }
        let client = Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(Duration::from_secs(10))
            .build()
            .map_err(|_| HistoryError::Transport)?;
        Ok(Self {
            environment,
            symbol: symbol.to_owned(),
            client,
        })
    }

    pub fn environment(&self) -> UsdmEnvironment {
        self.environment
    }

    pub fn symbol(&self) -> &str {
        &self.symbol
    }

    async fn get(
        &self,
        path: &'static str,
        query: &[(&str, String)],
    ) -> Result<Vec<u8>, HistoryError> {
        let response = self
            .client
            .get(format!(
                "{}/{path}",
                self.environment.endpoints().history_base
            ))
            .query(query)
            .send()
            .await
            .map_err(|_| HistoryError::Transport)?;
        bounded_body(response).await
    }

    async fn clock(&self) -> Result<Clock, HistoryError> {
        let wall = Utc::now().timestamp_millis();
        let mono = Instant::now();
        let bytes = self.get("time", &[]).await?;
        let now = Instant::now();
        let after = Utc::now().timestamp_millis();
        let v: TimeWire = serde_json::from_slice(&bytes).map_err(|_| HistoryError::Clock)?;
        let elapsed =
            i64::try_from(now.duration_since(mono).as_millis()).map_err(|_| HistoryError::Clock)?;
        Clock::checked(v.server_ms, wall, after, elapsed, now)
    }

    async fn batch(&self, selected: Clock, start: i64, end: i64) -> Result<Batch, HistoryError> {
        if start <= FUND_MS
            || start % BAR_MS != 0
            || end % BAR_MS != 0
            || start >= end
            || end != selected.closed_end()
            || end - start > BOOTSTRAP_BARS as i64 * BAR_MS
        {
            return Err(HistoryError::Range);
        }
        let mut bars = Vec::new();
        let mut pages = Vec::new();
        let mut cursor = start;
        while cursor < end {
            let page_end = end.min(cursor + PAGE_LIMIT as i64 * BAR_MS);
            let count = (page_end - cursor) / BAR_MS;
            let bytes = self
                .get(
                    "markPriceKlines",
                    &[
                        ("symbol", self.symbol.clone()),
                        ("interval", "15m".into()),
                        ("startTime", cursor.to_string()),
                        ("endTime", (page_end - 1).to_string()),
                        ("limit", count.to_string()),
                    ],
                )
                .await?;
            let mut rows = decode_marks(&bytes, cursor, page_end)?;
            pages.push(PageReceipt {
                path: "markPriceKlines",
                start_ms: cursor,
                end_exclusive_ms: page_end,
                count: rows.len(),
                body_sha256: format!("{:x}", Sha256::digest(&bytes)),
            });
            bars.append(&mut rows);
            // Advance by the requested range, never the last returned row.
            // A sparse response remains sparse and is never patched later.
            cursor = page_end;
        }
        let funding_start = selected.server_ms - 2 * FUND_MS - 60_000;
        let funding_end = selected.server_ms;
        let bytes = self
            .get(
                "fundingRate",
                &[
                    ("symbol", self.symbol.clone()),
                    ("startTime", funding_start.to_string()),
                    ("endTime", (funding_end - 1).to_string()),
                    ("limit", "5".into()),
                ],
            )
            .await?;
        let settlements = decode_funding(&self.symbol, &bytes, funding_start, funding_end)?;
        pages.push(PageReceipt {
            path: "fundingRate",
            start_ms: funding_start,
            end_exclusive_ms: funding_end,
            count: settlements.len(),
            body_sha256: format!("{:x}", Sha256::digest(&bytes)),
        });
        let completed = self.clock().await?;
        selected.check_continuation(completed)?;
        // If another candle became eligible during this capture, refuse
        // the stale batch rather than presenting it as current.
        if completed.closed_end() != end {
            return Err(HistoryError::Stale);
        }
        // Conservatively use the later of the observed wall/server times
        // so funding can never be consumed before the completed capture.
        let observed_at_ms = completed.wall_ms.max(completed.server_ms);
        let funding = settlements
            .into_iter()
            .map(|settlement| FundingObservation {
                settlement,
                observed_at_ms,
            })
            .collect();
        Ok(Batch {
            start_ms: start,
            end_exclusive_ms: end,
            selected_server_ms: selected.server_ms,
            completed_server_ms: completed.server_ms,
            observed_at_ms,
            bars,
            funding,
            pages,
        })
    }

    pub async fn bootstrap(&self) -> Result<DemoMarkHistory, HistoryError> {
        timeout(Duration::from_secs(45), async {
            let selected = self.clock().await?;
            let end = selected.closed_end();
            let batch = self
                .batch(selected, end - BOOTSTRAP_BARS as i64 * BAR_MS, end)
                .await?;
            DemoMarkHistory::new(&self.symbol, batch)
        })
        .await
        .map_err(|_| HistoryError::Transport)?
    }

    /// Fetch only the next new closed intervals; no reconnect/backfill
    /// of earlier omitted intervals. A gap greater than one day requires
    /// a separately qualified new session, not a silent history reset.
    pub async fn advance(&self, history: &mut DemoMarkHistory) -> Result<bool, HistoryError> {
        timeout(Duration::from_secs(30), async {
            let selected = self.clock().await?;
            let end = selected.closed_end();
            let start = history.end_exclusive_ms;
            if end == start {
                return Ok(false);
            }
            if end < start
                || end - start > MAX_ADVANCE_BARS as i64 * BAR_MS
                || end - history.start_ms > MAX_RETAINED_BARS as i64 * BAR_MS
            {
                return Err(HistoryError::Continuity);
            }
            let batch = self.batch(selected, start, end).await?;
            history.append(batch)?;
            Ok(true)
        })
        .await
        .map_err(|_| HistoryError::Transport)?
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;
    use serde_json::json;

    const START: i64 = 1_800_000_000_000 / DAY_MS * DAY_MS;
    fn bar(t: i64) -> MarkBar {
        MarkBar {
            open_ms: t,
            close_ms: t + BAR_MS - 1,
            open: dec!(50000),
            high: dec!(50020),
            low: dec!(49980),
            close: dec!(50001),
        }
    }
    fn batch(start: i64, count: usize, omit: &[usize]) -> Batch {
        let end = start + count as i64 * BAR_MS;
        Batch {
            start_ms: start,
            end_exclusive_ms: end,
            selected_server_ms: end + 2000,
            completed_server_ms: end + 2500,
            observed_at_ms: end + 2500,
            bars: (0..count)
                .filter(|i| !omit.contains(i))
                .map(|i| bar(start + i as i64 * BAR_MS))
                .collect(),
            funding: Vec::new(),
            pages: Vec::new(),
        }
    }
    fn wire(t: i64) -> serde_json::Value {
        json!([
            t,
            "50000",
            "50020",
            "49980",
            "50001",
            "0",
            t + BAR_MS - 1,
            "0",
            0,
            "0",
            "0",
            "0"
        ])
    }
    fn marks(v: serde_json::Value, count: i64) -> Result<Vec<MarkBar>, HistoryError> {
        decode_marks(
            &serde_json::to_vec(&v).unwrap(),
            START,
            START + count * BAR_MS,
        )
    }

    #[test]
    fn complete_bootstrap_covers_exact_28_day_reference_plus_latest() {
        let h = DemoMarkHistory::new(DEFAULT_SYMBOL, batch(START, BOOTSTRAP_BARS, &[])).unwrap();
        assert_eq!(h.contiguous_tail_bars(), BOOTSTRAP_BARS);
        assert_eq!(h.missing_bars(), 0);
        assert!(h.has_momentum_warmup());
        assert_eq!(h.bars().count(), BOOTSTRAP_BARS);
        assert_eq!(h.bars().last().unwrap().close_ms, h.end_exclusive_ms() - 1);
        assert!(!h.live_execution_authorized);
    }

    #[test]
    fn explicit_gap_blocks_warmup_and_cannot_be_repaired_by_overlap() {
        let mut h =
            DemoMarkHistory::new(DEFAULT_SYMBOL, batch(START, BOOTSTRAP_BARS, &[100])).unwrap();
        assert_eq!(h.missing_bars(), 1);
        assert_eq!(h.contiguous_tail_bars(), BOOTSTRAP_BARS - 101);
        assert!(!h.has_momentum_warmup());
        let end = h.end_exclusive_ms();
        let before = serde_json::to_vec(&h).unwrap();
        assert_eq!(
            h.append(batch(end - BAR_MS, 2, &[])),
            Err(HistoryError::Continuity)
        );
        assert_eq!(serde_json::to_vec(&h).unwrap(), before);
        h.append(batch(end, 5, &[])).unwrap();
        assert_eq!(h.missing_bars(), 1);
        assert_eq!(h.contiguous_tail_bars(), BOOTSTRAP_BARS - 96);
    }

    #[test]
    fn adjacent_missing_ranges_merge_and_trailing_coverage_resets() {
        let mut h = DemoMarkHistory::new(
            DEFAULT_SYMBOL,
            batch(START, BOOTSTRAP_BARS, &[BOOTSTRAP_BARS - 1]),
        )
        .unwrap();
        let end = h.end_exclusive_ms();
        assert_eq!(h.contiguous_tail_bars(), 0);
        h.append(batch(end, 4, &[0, 1])).unwrap();
        assert_eq!(h.contiguous_tail_bars(), 2);
        assert_eq!(h.missing_bars(), 3);
        assert_eq!(
            h.gaps(),
            &[Gap {
                start_ms: end - BAR_MS,
                end_exclusive_ms: end + 2 * BAR_MS
            }]
        );
        assert!(!h.has_momentum_warmup());
    }

    #[test]
    fn gap_between_batches_and_regressing_clock_leave_history_unchanged() {
        let mut h =
            DemoMarkHistory::new(DEFAULT_SYMBOL, batch(START, BOOTSTRAP_BARS, &[])).unwrap();
        let end = h.end_exclusive_ms();
        let before = serde_json::to_vec(&h).unwrap();
        assert_eq!(
            h.append(batch(end + BAR_MS, 1, &[])),
            Err(HistoryError::Continuity)
        );
        let mut next = batch(end, 1, &[]);
        next.selected_server_ms = h.batches[0].selected_server_ms;
        assert_eq!(h.append(next), Err(HistoryError::Continuity));
        assert_eq!(serde_json::to_vec(&h).unwrap(), before);
    }

    #[test]
    fn funding_is_only_known_after_first_observation_and_not_rewritten() {
        let mut initial = batch(START, BOOTSTRAP_BARS, &[]);
        let t = initial.end_exclusive_ms - FUND_MS;
        let settlement = SettledFunding {
            time_ms: t,
            rate: dec!(0.0001),
            mark_price: dec!(50000),
        };
        let first = FundingObservation {
            settlement,
            observed_at_ms: initial.observed_at_ms,
        };
        initial.funding.push(first);
        let mut h = DemoMarkHistory::new(DEFAULT_SYMBOL, initial).unwrap();
        assert_eq!(h.settled_before(t + 1), None);
        assert_eq!(h.settled_before(first.observed_at_ms), None);
        assert_eq!(h.settled_before(first.observed_at_ms + 1), Some(first));
        assert_eq!(h.settled_before(t + FUND_MS + 60_001), None);
        let end = h.end_exclusive_ms();
        let mut next = batch(end, 1, &[]);
        next.funding.push(FundingObservation {
            settlement,
            observed_at_ms: next.observed_at_ms,
        });
        h.append(next).unwrap();
        assert_eq!(h.settled_before(first.observed_at_ms + 1), Some(first));
        assert_eq!(h.first_funding.len(), 1);
        let mut changed = batch(h.end_exclusive_ms(), 1, &[]);
        changed.funding.push(FundingObservation {
            settlement: SettledFunding {
                rate: dec!(0.0002),
                ..settlement
            },
            observed_at_ms: changed.observed_at_ms,
        });
        let before = serde_json::to_vec(&h).unwrap();
        assert_eq!(h.append(changed), Err(HistoryError::Funding));
        assert_eq!(serde_json::to_vec(&h).unwrap(), before);
    }

    #[test]
    fn delayed_decision_uses_prior_boundary_settlement_not_newly_visible_current_one() {
        let mut b = batch(START, BOOTSTRAP_BARS, &[]);
        let boundary = b.end_exclusive_ms;
        let observed = b.observed_at_ms;
        let prior = FundingObservation {
            settlement: SettledFunding {
                time_ms: boundary - FUND_MS,
                rate: dec!(0.0001),
                mark_price: dec!(50000),
            },
            observed_at_ms: observed,
        };
        let current = FundingObservation {
            settlement: SettledFunding {
                time_ms: boundary,
                rate: dec!(0.0003),
                mark_price: dec!(50001),
            },
            observed_at_ms: observed,
        };
        b.funding = vec![prior, current];
        let h = DemoMarkHistory::new(DEFAULT_SYMBOL, b).unwrap();
        assert_eq!(h.settled_before(observed + 1), Some(current));
        assert_eq!(
            h.settled_before_boundary(boundary, observed + 1),
            Some(prior)
        );
        assert_eq!(h.settled_before_boundary(boundary, observed), None);
        assert_eq!(
            h.settled_before_boundary(boundary + BAR_MS, observed + 1),
            None
        );
    }

    #[test]
    fn wire_mark_rows_accept_sparse_and_reject_invalid_order_scope_and_prices() {
        let rows = marks(json!([wire(START), wire(START + 2 * BAR_MS)]), 3).unwrap();
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].open, dec!(50000));
        for v in [
            json!([wire(START), wire(START)]),
            json!([wire(START + BAR_MS), wire(START)]),
            json!([wire(START - BAR_MS)]),
            json!([wire(START + 3 * BAR_MS)]),
            json!([wire(START + 1)]),
        ] {
            assert_eq!(marks(v, 3), Err(HistoryError::Mark));
        }
        for (index, value) in [
            (1, json!("-1")),
            (2, json!("49999")),
            (3, json!("50002")),
            (4, json!(50000)),
            (6, json!(START + BAR_MS)),
            (1, json!("NaN")),
        ] {
            let mut row = wire(START);
            row[index] = value;
            assert_eq!(marks(json!([row]), 3), Err(HistoryError::Mark));
        }
        assert!(marks(json!([]), 3).unwrap().is_empty());
    }

    #[test]
    fn funding_scope_boundaries_and_duplicates_are_checked() {
        let f = |sym: &str, ts: i64| json!({"symbol":sym,"fundingTime":ts,"fundingRate":"-0.0001","markPrice":"50000"});
        let decode = |v| {
            decode_funding(
                DEFAULT_SYMBOL,
                &serde_json::to_vec(&v).unwrap(),
                START,
                START + FUND_MS * 2,
            )
        };
        let rows = decode(json!([
            f(DEFAULT_SYMBOL, START + 1),
            f(DEFAULT_SYMBOL, START + FUND_MS)
        ]))
        .unwrap();
        assert_eq!(rows[0].rate, dec!(-0.0001));
        for v in [
            json!([f("ETHUSDT", START)]),
            json!([f(DEFAULT_SYMBOL, START + 2001)]),
            json!([f(DEFAULT_SYMBOL, START), f(DEFAULT_SYMBOL, START + 1)]),
            json!([f(DEFAULT_SYMBOL, START + FUND_MS * 2)]),
            json!([f(DEFAULT_SYMBOL, START + FUND_MS), f(DEFAULT_SYMBOL, START)]),
        ] {
            assert_eq!(decode(v), Err(HistoryError::Funding));
        }
    }

    #[test]
    fn clock_brackets_bound_publication_and_detect_regression() {
        let m = Instant::now();
        let sample = |server, before, after, elapsed, mono| {
            Clock::checked(server, before, after, elapsed, mono)
        };
        let a = sample(START + 1999, START + 1950, START + 2050, 100, m).unwrap();
        assert_eq!(a.closed_end(), START - BAR_MS);
        let b = sample(
            START + 2999,
            START + 2950,
            START + 3050,
            100,
            m + Duration::from_secs(1),
        )
        .unwrap();
        assert_eq!(b.closed_end(), START);
        assert!(a.check_continuation(b).is_ok());
        assert_eq!(b.check_continuation(a), Err(HistoryError::Clock));
        assert!(matches!(
            sample(START, START + 5000, START + 5100, 100, m),
            Err(HistoryError::Clock)
        ));
        assert!(matches!(
            sample(START, START, START + 100, 500, m),
            Err(HistoryError::Clock)
        ));
        assert!(matches!(
            sample(START, START, START + 3000, 3000, m),
            Err(HistoryError::Clock)
        ));
    }
}
