//! Product-scoped V7 research policy, with deterministic completed-bar replay.
//! This module has no market connectivity, order executor, private account
//! access, or live strategy registration. The floating-point calculations
//! intentionally match the frozen research model; no quantity here is an
//! executable order or a substitute for native Decimal admission.
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

pub const BAR_MS: i64 = 900_000;
const DAY_MS: i64 = 86_400_000;
const FUND_MS: i64 = 28_800_000;
const BARS_PER_DAY: usize = 96;
const MAX_BARS: usize = 100_000;
const MAX_WINDOWS: usize = 16;
const PRODUCT: &str = "binance-usdm-demo";
const SYMBOL: &str = "BTCUSDT";
const TARGET: f64 = 65.0;
const CAP: f64 = 120.0;

#[derive(Debug, Clone, Copy, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Bar {
    pub open_ms: i64,
    pub open: f64,
    pub high: f64,
    pub low: f64,
    pub close: f64,
}

#[derive(Debug, Clone, Copy, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Funding {
    pub time_ms: i64,
    pub rate: f64,
    pub mark_price: f64,
}

#[derive(Debug, Clone, Copy, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Rules {
    pub step: f64,
    pub min_qty: f64,
    pub max_qty: f64,
    pub min_notional: f64,
    pub market_take_multiplier: f64,
}

#[derive(Debug, Clone, Copy, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Window {
    pub start_index: usize,
    pub end_index: usize,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReplayInput {
    pub product: String,
    pub symbol: String,
    pub start_ms: i64,
    pub end_ms: i64,
    pub trade: Vec<Bar>,
    pub mark: Vec<Bar>,
    pub funding: Vec<Funding>,
    pub rules: Rules,
    pub windows: Vec<Window>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum ReplayError {
    #[error("invalid or unsupported demo replay scope")]
    Scope,
    #[error("invalid replay duration or window")]
    Window,
    #[error("invalid, duplicate or nonmonotonic candle")]
    Bar,
    #[error("invalid, duplicate or nonmonotonic funding observation")]
    Funding,
    #[error("invalid selected market rules")]
    Rules,
    #[error("nonfinite replay arithmetic")]
    Arithmetic,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum EntrySkip {
    NotReady,
    NoSignal,
    PriceDeviation,
    Funding,
    Size,
    RiskLock,
    Cooldown,
}

impl EntrySkip {
    fn key(self) -> &'static str {
        match self {
            Self::NotReady => "not_ready",
            Self::NoSignal => "no_signal",
            Self::PriceDeviation => "price_deviation",
            Self::Funding => "funding",
            Self::Size => "size",
            Self::RiskLock => "risk_lock",
            Self::Cooldown => "cooldown",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum Entry {
    Skip(EntrySkip),
    Enter { side: i8, qty: f64 },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
enum ExitReason {
    Pending,
    RiskLock,
    Stale,
    Trailing,
    Channel,
}

#[derive(Debug, Clone, Copy, Serialize)]
pub struct EntryRecord {
    time: i64,
    side: i8,
    qty: f64,
    price: f64,
}

#[derive(Debug, Clone, Copy, Serialize)]
pub struct ExitRecord {
    time: i64,
    side: i8,
    qty: f64,
    price: f64,
    reason: ExitReason,
    net: f64,
}

#[derive(Debug, Clone, Serialize)]
pub struct ReplayMetrics {
    pub net: f64,
    pub gross: f64,
    pub cost: f64,
    pub funding: f64,
    pub trade_dd: f64,
    pub mark_dd: f64,
    pub trades: usize,
    pub wins: usize,
    pub admission_refusals: usize,
    pub missing_trade_exposure: usize,
    pub missing_mark_exposure: usize,
    pub exposed_bars: usize,
    pub cooldown_skips: usize,
    pub risk_locked: bool,
    pub risk_locked_at: Option<i64>,
    pub skips: BTreeMap<&'static str, usize>,
    pub entries: Vec<EntryRecord>,
    pub exits: Vec<ExitRecord>,
    // The final historical valuation is not an execution or close receipt.
    pub modeled_terminal_exit: bool,
    pub modeled_terminal_exit_refused: bool,
}

#[derive(Debug, Serialize)]
pub struct WindowReport {
    pub window: Window,
    pub base: ReplayMetrics,
    pub stress: ReplayMetrics,
}

#[derive(Debug, Serialize)]
pub struct ReplayReport {
    pub product: &'static str,
    pub symbol: &'static str,
    pub historical_only: bool,
    pub simulated_only: bool,
    pub live_execution_authorized: bool,
    pub windows: Vec<WindowReport>,
}

fn positive(x: f64) -> bool {
    x.is_finite() && x > 0.0
}

impl Rules {
    fn validate(self) -> Result<(), ReplayError> {
        if ![
            self.step,
            self.min_qty,
            self.max_qty,
            self.min_notional,
            self.market_take_multiplier,
        ]
        .into_iter()
        .all(positive)
            || self.min_qty > self.max_qty
            || self.step > self.max_qty
            || !(1.0..=2.0).contains(&self.market_take_multiplier)
        {
            return Err(ReplayError::Rules);
        }
        Ok(())
    }
}

#[derive(Clone, Copy)]
struct FundingEvent {
    offset: i64,
    rate: f64,
    mark: Option<f64>,
}

struct Prepared {
    start: i64,
    trade: Vec<Option<Bar>>,
    mark: Vec<Option<Bar>>,
    indicators: MarkIndicators,
    settled: Vec<Option<Funding>>,
    funding: Vec<Vec<FundingEvent>>,
}

fn align(rows: &[Bar], start: i64, end: i64, n: usize) -> Result<Vec<Option<Bar>>, ReplayError> {
    if rows.len() > n {
        return Err(ReplayError::Bar);
    }
    let mut aligned = vec![None; n];
    let mut prev = None;
    for &row in rows {
        if row.open_ms < start
            || row.open_ms >= end
            || (row.open_ms - start) % BAR_MS != 0
            || prev.is_some_and(|time| row.open_ms <= time)
            || ![row.open, row.high, row.low, row.close]
                .into_iter()
                .all(positive)
            || row.low > row.open.min(row.close)
            || row.high < row.open.max(row.close)
        {
            return Err(ReplayError::Bar);
        }
        aligned[((row.open_ms - start) / BAR_MS) as usize] = Some(row);
        prev = Some(row.open_ms);
    }
    Ok(aligned)
}

struct MarkIndicators {
    warm: Vec<usize>,
    atr: Vec<f64>,
    ema: Vec<f64>,
}

fn mark_indicators(mark: &[Option<Bar>]) -> Result<MarkIndicators, ReplayError> {
    let n = mark.len();
    let mut warm = vec![0; n];
    let mut atr = vec![0.0; n];
    let mut ema = vec![0.0; n];
    for (i, row) in mark.iter().enumerate() {
        let Some(row) = row else { continue };
        if let Some(previous) = i.checked_sub(1).and_then(|j| mark[j]) {
            let tr = (row.high - row.low)
                .max((row.high - previous.close).abs())
                .max((row.low - previous.close).abs());
            warm[i] = warm[i - 1] + 1;
            atr[i] = atr[i - 1] + (tr - atr[i - 1]) / 14.0;
            ema[i] = ema[i - 1] + (2.0 / 193.0) * (row.close - ema[i - 1]);
        } else {
            warm[i] = 1;
            atr[i] = row.high - row.low;
            ema[i] = row.close;
        }
        if !atr[i].is_finite() || !positive(ema[i]) {
            return Err(ReplayError::Arithmetic);
        }
    }
    Ok(MarkIndicators { warm, atr, ema })
}

/// Completed mark-only inputs to the shared momentum decision. These
/// diagnostics contain no position, fill, account, or execution authority.
#[derive(Debug, Clone, Copy, PartialEq, Serialize)]
pub struct MarkMomentum {
    pub boundary_ms: i64,
    pub contiguous_bars: usize,
    pub reference_close: f64,
    pub atr14: f64,
    pub ema192: f64,
    pub return_3d: Option<f64>,
    pub return_7d: Option<f64>,
    pub return_28d: Option<f64>,
}

impl MarkMomentum {
    /// Same directional gate as the frozen V7 replay; timing, funding,
    /// price and ownership are separate, mandatory runtime prerequisites.
    pub fn direction(self) -> Option<i8> {
        let r7 = self.return_7d?;
        let r28 = self.return_28d?;
        let side = if r7 >= 0.01 && r28 >= 0.02 {
            1
        } else if r7 <= -0.01 && r28 <= -0.02 {
            -1
        } else {
            return None;
        };
        (f64::from(side) * (self.reference_close - self.ema192) > 0.0).then_some(side)
    }
}

fn mark_momentum_at(
    mark: &[Option<Bar>],
    indicators: &MarkIndicators,
    j: usize,
) -> Result<Option<MarkMomentum>, ReplayError> {
    let Some(previous) = mark[j] else {
        return Ok(None);
    };
    let warm = indicators.warm[j];
    let px = previous.close;
    let ret = |days: usize| -> Result<Option<f64>, ReplayError> {
        let lookback = days * BARS_PER_DAY;
        if warm <= lookback {
            return Ok(None);
        }
        let value = px / mark[j - lookback].ok_or(ReplayError::Bar)?.close - 1.0;
        if !value.is_finite() {
            return Err(ReplayError::Arithmetic);
        }
        Ok(Some(value))
    };
    Ok(Some(MarkMomentum {
        boundary_ms: previous
            .open_ms
            .checked_add(BAR_MS)
            .ok_or(ReplayError::Window)?,
        contiguous_bars: warm,
        reference_close: px,
        atr14: indicators.atr[j],
        ema192: indicators.ema[j],
        return_3d: ret(3)?,
        return_7d: ret(7)?,
        return_28d: ret(28)?,
    }))
}

/// Analyze only a selected half-open interval of completed marks.
/// An absent last bar yields no snapshot; absent earlier bars reset warmup.
/// No synthetic trade candle or future price is required.
pub fn completed_mark_momentum(
    start_ms: i64,
    end_ms: i64,
    bars: &[Bar],
) -> Result<Option<MarkMomentum>, ReplayError> {
    let duration = end_ms.checked_sub(start_ms).ok_or(ReplayError::Window)?;
    if start_ms <= 0
        || start_ms % BAR_MS != 0
        || duration <= 0
        || duration % BAR_MS != 0
        || duration / BAR_MS > MAX_BARS as i64
        || end_ms > i64::MAX - BAR_MS
    {
        return Err(ReplayError::Window);
    }
    let n = (duration / BAR_MS) as usize;
    let mark = align(bars, start_ms, end_ms, n)?;
    let indicators = mark_indicators(&mark)?;
    mark_momentum_at(&mark, &indicators, n - 1)
}

impl Prepared {
    fn new(input: &ReplayInput) -> Result<Self, ReplayError> {
        if input.product != PRODUCT || input.symbol != SYMBOL {
            return Err(ReplayError::Scope);
        }
        input.rules.validate()?;
        let start = input.start_ms;
        let end = input.end_ms;
        let duration = end.checked_sub(start).ok_or(ReplayError::Window)?;
        if start <= FUND_MS
            || start % BAR_MS != 0
            || duration <= 0
            || duration % BAR_MS != 0
            || duration / BAR_MS > MAX_BARS as i64
            || end > i64::MAX - FUND_MS - BAR_MS
        {
            return Err(ReplayError::Window);
        }
        let n = (duration / BAR_MS) as usize;
        if input.windows.is_empty()
            || input.windows.len() > MAX_WINDOWS
            || input
                .windows
                .iter()
                .any(|w| w.start_index >= w.end_index || w.end_index > n)
            || input
                .windows
                .windows(2)
                .any(|w| w[0].end_index > w[1].start_index)
        {
            return Err(ReplayError::Window);
        }
        let trade = align(&input.trade, start, end, n)?;
        let mark = align(&input.mark, start, end, n)?;
        let indicators = mark_indicators(&mark)?;
        let mut funding = vec![Vec::new(); n];
        let mut seen = std::collections::BTreeSet::new();
        let mut last_time = None;
        if input.funding.len() > n / 32 + 4 {
            return Err(ReplayError::Funding);
        }
        for &f in &input.funding {
            if f.time_ms < start - FUND_MS
                || f.time_ms >= end
                || last_time.is_some_and(|t| f.time_ms <= t)
                || !f.rate.is_finite()
                || f.rate.abs() > 1.0
                || !positive(f.mark_price)
            {
                return Err(ReplayError::Funding);
            }
            // Exchange settled timestamps may differ by a few milliseconds.
            let boundary = ((f.time_ms + FUND_MS / 2) / FUND_MS) * FUND_MS;
            if boundary.abs_diff(f.time_ms) > 2000 || !seen.insert(boundary) {
                return Err(ReplayError::Funding);
            }
            last_time = Some(f.time_ms);
            if f.time_ms >= start {
                let i = ((f.time_ms - start) / BAR_MS) as usize;
                funding[i].push(FundingEvent {
                    offset: f.time_ms - start - i as i64 * BAR_MS,
                    rate: f.rate,
                    mark: Some(f.mark_price),
                });
            }
        }
        let first_boundary = ((start + FUND_MS - 1) / FUND_MS) * FUND_MS;
        for ts in (first_boundary..end).step_by(FUND_MS as usize) {
            if !seen.contains(&ts) {
                let i = ((ts - start) / BAR_MS) as usize;
                funding[i].push(FundingEvent {
                    offset: ts - start - i as i64 * BAR_MS,
                    rate: 0.0,
                    mark: None,
                });
            }
        }
        let mut settled = vec![None; n];
        let mut k = 0;
        let mut known: Option<Funding> = None;
        for (i, slot) in settled.iter_mut().enumerate() {
            let ts = start + i as i64 * BAR_MS;
            while k < input.funding.len() && input.funding[k].time_ms < ts {
                known = Some(input.funding[k]);
                k += 1;
            }
            if known.is_some_and(|f| ts - f.time_ms <= FUND_MS + 60_000) {
                *slot = known;
            }
        }
        Ok(Self {
            start,
            trade,
            mark,
            indicators,
            settled,
            funding,
        })
    }

    fn time(&self, i: usize) -> i64 {
        self.start + i as i64 * BAR_MS
    }

    fn cap(&self, i: usize, qty: f64, rules: Rules) -> f64 {
        let open = self.trade[i].expect("observed trade open").open;
        qty * open.max(self.mark[i].map_or(open, |m| m.open)) * rules.market_take_multiplier
    }

    /// Only previous completed marks, previous settled funding and the
    /// current trade/mark opening proxy participate in an entry decision.
    fn entry(&self, i: usize, rules: Rules) -> Entry {
        let skip = Entry::Skip;
        if i == 0 || self.time(i) % DAY_MS != 0 {
            return skip(EntrySkip::NotReady);
        }
        let j = i - 1;
        let (Some(t), Some(m)) = (self.trade[i], self.mark[i]) else {
            return skip(EntrySkip::NotReady);
        };
        let Ok(Some(momentum)) = mark_momentum_at(&self.mark, &self.indicators, j) else {
            return skip(EntrySkip::NotReady);
        };
        if momentum.contiguous_bars <= 28 * BARS_PER_DAY {
            return skip(EntrySkip::NotReady);
        }
        let Some(side) = momentum.direction() else {
            return skip(EntrySkip::NoSignal);
        };
        let px = momentum.reference_close;
        let signed = f64::from(side);
        if (t.open / m.open - 1.0).abs() > 0.01 {
            return skip(EntrySkip::PriceDeviation);
        }
        if self.settled[i].is_none_or(|f| signed * f.rate > 0.0002) {
            return skip(EntrySkip::Funding);
        }
        let qty = (TARGET / px / rules.step + 1e-9).floor() * rules.step;
        if !positive(qty)
            || qty < rules.min_qty
            || qty > rules.max_qty
            || qty * t.open < rules.min_notional - 1e-8
            || self.cap(i, qty, rules) > CAP + 1e-8
        {
            return skip(EntrySkip::Size);
        }
        Entry::Enter { side, qty }
    }
}

#[derive(Clone, Copy)]
struct Position {
    side: i8,
    qty: f64,
    trail: f64,
    entry_ref: f64,
    atr: f64,
    trade_base: f64,
    pending: bool,
}

impl Position {
    fn signed(self) -> f64 {
        f64::from(self.side) * self.qty
    }

    fn exit(&mut self, d: &Prepared, i: usize, locked: bool) -> Option<ExitReason> {
        let j = i - 1;
        let prev = d.mark[j];
        let side = f64::from(self.side);
        if let Some(p) = prev {
            self.trail = if self.side > 0 {
                self.trail.max(p.close)
            } else {
                self.trail.min(p.close)
            };
        }
        if self.pending {
            Some(ExitReason::Pending)
        } else if locked {
            Some(ExitReason::RiskLock)
        } else if prev.is_none() || d.mark[i].is_none() || d.indicators.warm[j] <= 192 {
            Some(ExitReason::Stale)
        } else if prev.is_some_and(|p| {
            side * (p.close - self.trail) <= -(0.025 * self.entry_ref).max(12.0 * self.atr)
        }) {
            Some(ExitReason::Trailing)
        } else if d.time(i) % DAY_MS == 0
            && d.indicators.warm[j] > 3 * BARS_PER_DAY
            && prev.is_some_and(|p| {
                side * (p.close / d.mark[j - 3 * BARS_PER_DAY].unwrap().close - 1.0) <= 0.0
            })
        {
            Some(ExitReason::Channel)
        } else {
            None
        }
    }
}

#[derive(Default)]
struct Risk {
    peak: f64,
    mark_peak: f64,
    locked_at: Option<i64>,
    cooldown_until: usize,
}

impl Risk {
    fn gate(&self, i: usize, entry: Entry) -> Entry {
        if matches!(entry, Entry::Enter { .. }) {
            if self.locked_at.is_some() {
                return Entry::Skip(EntrySkip::RiskLock);
            }
            if i < self.cooldown_until {
                return Entry::Skip(EntrySkip::Cooldown);
            }
        }
        entry
    }

    fn close_equity(&mut self, cash: f64, next_ms: i64) {
        self.peak = self.peak.max(cash);
        if self.locked_at.is_none() && self.peak - cash >= 10.0 {
            self.locked_at = Some(next_ms);
        }
    }
}

fn replay_window(
    d: &Prepared,
    rules: Rules,
    window: Window,
    stress: bool,
) -> Result<ReplayMetrics, ReplayError> {
    let cost_rate = if stress { 0.001 } else { 0.0006 };
    let mut pos: Option<Position> = None;
    let mut last = None;
    let mut risk = Risk::default();
    let mut r = ReplayMetrics {
        net: 0.0,
        gross: 0.0,
        cost: 0.0,
        funding: 0.0,
        trade_dd: 0.0,
        mark_dd: 0.0,
        trades: 0,
        wins: 0,
        admission_refusals: 0,
        missing_trade_exposure: 0,
        missing_mark_exposure: 0,
        exposed_bars: 0,
        cooldown_skips: 0,
        risk_locked: false,
        risk_locked_at: None,
        skips: BTreeMap::new(),
        entries: Vec::new(),
        exits: Vec::new(),
        modeled_terminal_exit: false,
        modeled_terminal_exit_refused: false,
    };
    let (a, b) = (window.start_index, window.end_index);
    for i in a..b {
        let old = pos;
        let (bar, mark) = (d.trade[i], d.mark[i]);
        if let Some(bar) = bar {
            if let (Some(p), Some(last)) = (pos, last) {
                let gain = p.signed() * (bar.open - last);
                r.net += gain;
                r.gross += gain;
                r.trade_dd = r.trade_dd.max(risk.peak - r.net);
            }
            last = Some(bar.open);
            if i > a {
                if let Some(mut p) = pos {
                    if let Some(reason) = p.exit(d, i, risk.locked_at.is_some()) {
                        if d.cap(i, p.qty, rules) <= CAP + 1e-8 {
                            let fee = p.qty * bar.open * cost_rate;
                            r.net -= fee;
                            r.cost += fee;
                            r.trades += 1;
                            r.wins += usize::from(r.net > p.trade_base);
                            if r.net < p.trade_base {
                                risk.cooldown_until = i + 48;
                            }
                            r.exits.push(ExitRecord {
                                time: d.time(i),
                                side: p.side,
                                qty: p.qty,
                                price: bar.open,
                                reason,
                                net: r.net - p.trade_base,
                            });
                            pos = None;
                        } else {
                            r.admission_refusals += 1;
                            p.pending = true;
                            pos = Some(p);
                        }
                    } else {
                        pos = Some(p);
                    }
                } else {
                    match risk.gate(i, d.entry(i, rules)) {
                        Entry::Enter { side, qty } => {
                            let prev = d.mark[i - 1].unwrap();
                            pos = Some(Position {
                                side,
                                qty,
                                trail: prev.close,
                                entry_ref: prev.close,
                                atr: d.indicators.atr[i - 1],
                                trade_base: r.net,
                                pending: false,
                            });
                            let fee = qty * bar.open * cost_rate;
                            r.net -= fee;
                            r.cost += fee;
                            r.entries.push(EntryRecord {
                                time: d.time(i),
                                side,
                                qty,
                                price: bar.open,
                            });
                        }
                        Entry::Skip(reason) => {
                            if !matches!(reason, EntrySkip::NotReady | EntrySkip::NoSignal) {
                                *r.skips.entry(reason.key()).or_default() += 1;
                            }
                            if reason == EntrySkip::Cooldown {
                                r.cooldown_skips += 1;
                            }
                        }
                    }
                }
            }
        } else if let Some(p) = &mut pos {
            r.missing_trade_exposure += 1;
            p.pending = true;
        }
        for f in &d.funding[i] {
            let old_qty = old.map_or(0.0, |p| p.qty);
            let qty = pos.map_or(0.0, |p| p.qty);
            let (signed, exposure) = if f.offset <= 1000 {
                (old.map_or(0.0, Position::signed), old_qty.max(qty))
            } else {
                (pos.map_or(0.0, Position::signed), qty)
            };
            if exposure == 0.0 {
                continue;
            }
            let debit = if let Some(mark) = f.mark {
                if stress {
                    exposure * f.rate.abs() * mark
                } else {
                    signed * f.rate * mark
                }
            } else if let Some(px) = mark.map(|m| m.open).or(bar.map(|t| t.open)).or(last) {
                exposure * 0.003 * px
            } else {
                r.missing_trade_exposure += 1;
                continue;
            };
            r.net -= debit;
            r.funding += debit;
        }
        if let Some(p) = pos {
            r.exposed_bars += 1;
            if let Some(bar) = bar {
                let adverse = if p.side > 0 { bar.low } else { bar.high };
                r.trade_dd = r
                    .trade_dd
                    .max(risk.peak - (r.net + p.signed() * (adverse - bar.open)));
                if let Some(mark) = mark {
                    let adverse = if p.side > 0 { mark.low } else { mark.high };
                    r.mark_dd = r
                        .mark_dd
                        .max(risk.mark_peak - (r.net + p.signed() * (adverse - bar.open)));
                } else {
                    r.missing_mark_exposure += 1;
                }
                let gain = p.signed() * (bar.close - bar.open);
                r.net += gain;
                r.gross += gain;
            } else if mark.is_none() {
                r.missing_mark_exposure += 1;
            }
        } else if bar.is_some() {
            r.trade_dd = r.trade_dd.max(risk.peak - r.net);
        }
        if let Some(bar) = bar {
            last = Some(bar.close);
        }
        if i == b - 1
            && let Some(p) = pos.take()
        {
            let last_price = last.ok_or(ReplayError::Arithmetic)?;
            r.modeled_terminal_exit = true;
            if bar.is_none()
                || p.qty
                    * last_price.max(mark.map_or(last_price, |m| m.close))
                    * rules.market_take_multiplier
                    > CAP + 1e-8
            {
                r.admission_refusals += 1;
                r.modeled_terminal_exit_refused = true;
            }
            let fee = p.qty * last_price * cost_rate;
            r.net -= fee;
            r.cost += fee;
            r.trades += 1;
            r.wins += usize::from(r.net > p.trade_base);
        }
        risk.close_equity(r.net, d.time(i) + BAR_MS);
        r.trade_dd = r.trade_dd.max(risk.peak - r.net);
        let markeq = match (mark, last, pos) {
            (Some(m), Some(last), Some(p)) => r.net + p.signed() * (m.close - last),
            _ => r.net,
        };
        risk.mark_peak = risk.mark_peak.max(markeq);
        r.mark_dd = r.mark_dd.max(risk.mark_peak - markeq);
        if ![
            r.net, r.gross, r.cost, r.funding, r.trade_dd, r.mark_dd, markeq,
        ]
        .into_iter()
        .all(f64::is_finite)
        {
            return Err(ReplayError::Arithmetic);
        }
    }
    r.risk_locked_at = risk.locked_at;
    r.risk_locked = risk.locked_at.is_some();
    Ok(r)
}

/// Independent base and stressed runs, no selection or automatic promotion.
pub fn replay(input: &ReplayInput) -> Result<ReplayReport, ReplayError> {
    let d = Prepared::new(input)?;
    let mut windows = Vec::with_capacity(input.windows.len());
    for &window in &input.windows {
        windows.push(WindowReport {
            window,
            base: replay_window(&d, input.rules, window, false)?,
            stress: replay_window(&d, input.rules, window, true)?,
        });
    }
    Ok(ReplayReport {
        product: PRODUCT,
        symbol: SYMBOL,
        historical_only: true,
        simulated_only: true,
        live_execution_authorized: false,
        windows,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fixture() -> ReplayInput {
        let start = 1_800_000_000_000 / DAY_MS * DAY_MS;
        let n = 34 * BARS_PER_DAY;
        let bars: Vec<_> = (0..n)
            .map(|i| {
                let p = 50_000.0 * (1.0 + 0.002 * i as f64 / BARS_PER_DAY as f64);
                Bar {
                    open_ms: start + i as i64 * BAR_MS,
                    open: p,
                    high: p + 20.0,
                    low: p - 20.0,
                    close: p,
                }
            })
            .collect();
        let end = start + n as i64 * BAR_MS;
        let funding = (start..end)
            .step_by(FUND_MS as usize)
            .map(|time_ms| Funding {
                time_ms,
                rate: 0.0001,
                mark_price: 50_000.0,
            })
            .collect();
        ReplayInput {
            product: PRODUCT.into(),
            symbol: SYMBOL.into(),
            start_ms: start,
            end_ms: end,
            trade: bars.clone(),
            mark: bars,
            funding,
            rules: Rules {
                step: 0.0001,
                min_qty: 0.0001,
                max_qty: 120.0,
                min_notional: 50.0,
                market_take_multiplier: 1.3,
            },
            windows: vec![Window {
                start_index: 29 * BARS_PER_DAY,
                end_index: n,
            }],
        }
    }

    #[test]
    fn v7_daily_completed_signal_is_causal() {
        let mut input = fixture();
        let i = 30 * BARS_PER_DAY;
        let before = Prepared::new(&input).unwrap().entry(i, input.rules);
        assert!(matches!(before, Entry::Enter { side: 1, .. }));
        assert_eq!(
            Prepared::new(&input).unwrap().entry(i + 1, input.rules),
            Entry::Skip(EntrySkip::NotReady)
        );
        for row in [&mut input.trade[i], &mut input.mark[i]] {
            row.high = 100_000.0;
            row.low = 1.0;
            row.close = 80_000.0;
        }
        input.mark[i + 1].high = 100_000.0;
        input.mark[i + 1].close = 80_000.0;
        assert_eq!(Prepared::new(&input).unwrap().entry(i, input.rules), before);
    }

    #[test]
    fn mark_only_snapshot_matches_replay_and_rejects_future_candle() {
        let input = fixture();
        let i = 30 * BARS_PER_DAY;
        let end = input.start_ms + i as i64 * BAR_MS;
        let snapshot = completed_mark_momentum(input.start_ms, end, &input.mark[..i])
            .unwrap()
            .unwrap();
        let prepared = Prepared::new(&input).unwrap();
        let replay_snapshot = mark_momentum_at(&prepared.mark, &prepared.indicators, i - 1)
            .unwrap()
            .unwrap();
        assert_eq!(snapshot, replay_snapshot);
        assert_eq!(snapshot.direction(), Some(1));
        assert_eq!(
            completed_mark_momentum(input.start_ms, end, &input.mark[..=i]),
            Err(ReplayError::Bar)
        );
        assert!(
            completed_mark_momentum(input.start_ms, end, &input.mark[..i - 1])
                .unwrap()
                .is_none()
        );
        let sparse: Vec<_> = input.mark[..i]
            .iter()
            .copied()
            .filter(|b| b.open_ms != input.start_ms + 10 * BARS_PER_DAY as i64 * BAR_MS)
            .collect();
        let reset = completed_mark_momentum(input.start_ms, end, &sparse)
            .unwrap()
            .unwrap();
        assert!(reset.return_28d.is_none());
        assert_eq!(reset.direction(), None);
    }

    #[test]
    fn gap_resets_28_day_warmup() {
        let mut input = fixture();
        input.mark.remove(10 * BARS_PER_DAY);
        assert_eq!(
            Prepared::new(&input)
                .unwrap()
                .entry(30 * BARS_PER_DAY, input.rules),
            Entry::Skip(EntrySkip::NotReady)
        );
    }

    #[test]
    fn funding_guard_uses_only_preceding_settlement() {
        let mut input = fixture();
        let i = 30 * BARS_PER_DAY;
        let t = input.start_ms + i as i64 * BAR_MS;
        input
            .funding
            .iter_mut()
            .find(|f| f.time_ms == t)
            .unwrap()
            .rate = 0.003;
        assert!(matches!(
            Prepared::new(&input).unwrap().entry(i, input.rules),
            Entry::Enter { side: 1, .. }
        ));
        input
            .funding
            .iter_mut()
            .find(|f| f.time_ms == t - FUND_MS)
            .unwrap()
            .rate = 0.0003;
        assert_eq!(
            Prepared::new(&input).unwrap().entry(i, input.rules),
            Entry::Skip(EntrySkip::Funding)
        );
        input.funding.retain(|f| f.time_ms != t - FUND_MS);
        assert_eq!(
            Prepared::new(&input).unwrap().entry(i, input.rules),
            Entry::Skip(EntrySkip::Funding)
        );
    }

    #[test]
    fn price_dislocation_and_minimum_notional_refuse_entry() {
        let mut input = fixture();
        let i = 30 * BARS_PER_DAY;
        let old = input.trade[i];
        input.trade[i] = Bar {
            open: old.open * 1.02,
            high: old.high * 1.02,
            low: old.low * 1.02,
            close: old.close * 1.02,
            ..old
        };
        assert_eq!(
            Prepared::new(&input).unwrap().entry(i, input.rules),
            Entry::Skip(EntrySkip::PriceDeviation)
        );
        input.trade[i] = old;
        input.rules.min_notional = 70.0;
        assert_eq!(
            Prepared::new(&input).unwrap().entry(i, input.rules),
            Entry::Skip(EntrySkip::Size)
        );
    }

    #[test]
    fn risk_lock_is_sticky_and_loss_cooldown_is_bounded() {
        let mut risk = Risk::default();
        let candidate = Entry::Enter {
            side: 1,
            qty: 0.001,
        };
        risk.cooldown_until = 48;
        assert_eq!(risk.gate(47, candidate), Entry::Skip(EntrySkip::Cooldown));
        assert_eq!(risk.gate(48, candidate), candidate);
        risk.close_equity(4.0, BAR_MS);
        risk.close_equity(-6.0, 2 * BAR_MS);
        risk.close_equity(5.0, 3 * BAR_MS);
        assert_eq!(risk.locked_at, Some(2 * BAR_MS));
        assert_eq!(risk.gate(100, candidate), Entry::Skip(EntrySkip::RiskLock));
        assert_eq!(
            risk.gate(100, Entry::Skip(EntrySkip::Funding)),
            Entry::Skip(EntrySkip::Funding)
        );
    }

    #[test]
    fn trailing_and_missing_data_reduction_are_not_entry_gated() {
        let mut input = fixture();
        let i = 30 * BARS_PER_DAY + 1;
        let mut p = Position {
            side: 1,
            qty: 0.001,
            trail: 60_000.0,
            entry_ref: 50_000.0,
            atr: 20.0,
            trade_base: 0.0,
            pending: false,
        };
        assert_eq!(
            p.exit(&Prepared::new(&input).unwrap(), i, false),
            Some(ExitReason::Trailing)
        );
        input.mark.remove(i);
        assert_eq!(
            p.exit(&Prepared::new(&input).unwrap(), i, false),
            Some(ExitReason::Stale)
        );
        assert_eq!(
            p.exit(&Prepared::new(&input).unwrap(), i, true),
            Some(ExitReason::RiskLock)
        );
        p.pending = true;
        assert_eq!(
            p.exit(&Prepared::new(&input).unwrap(), i, true),
            Some(ExitReason::Pending)
        );
    }

    #[test]
    fn complete_replay_retains_costs_and_terminal_assumption() {
        let input = fixture();
        let result = replay(&input).unwrap();
        assert!(
            result.simulated_only && result.historical_only && !result.live_execution_authorized
        );
        let w = &result.windows[0];
        assert_eq!(w.base.entries.len(), 1);
        assert_eq!(w.base.trades, 1);
        assert!(w.base.modeled_terminal_exit);
        assert!(!w.base.modeled_terminal_exit_refused);
        assert!(w.stress.cost > w.base.cost);
        assert!(w.stress.net < w.base.net);
        assert!((w.base.net - (w.base.gross - w.base.cost - w.base.funding)).abs() < 1e-9);
    }

    #[test]
    fn malformed_scope_rules_windows_and_records_refuse() {
        let mut input = fixture();
        input.symbol = "ETHUSDT".into();
        assert_eq!(replay(&input).unwrap_err(), ReplayError::Scope);
        input.symbol = SYMBOL.into();
        input.rules.step = 0.0;
        assert_eq!(replay(&input).unwrap_err(), ReplayError::Rules);
        input.rules.step = 0.0001;
        input.windows.push(input.windows[0]);
        assert_eq!(replay(&input).unwrap_err(), ReplayError::Window);
        input.windows.pop();
        input.mark.insert(1, input.mark[0]);
        assert_eq!(replay(&input).unwrap_err(), ReplayError::Bar);
        input.mark.remove(1);
        input.funding.insert(1, input.funding[0]);
        assert_eq!(replay(&input).unwrap_err(), ReplayError::Funding);
    }
}
