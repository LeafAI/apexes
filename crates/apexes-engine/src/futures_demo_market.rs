//! Bounded causal market admission for the isolated USD-M demo product.
//! Only the fixed demo provider or its exact loopback relay can create
//! an observation. No arbitrary external event source, reconnect, order
//! submission, or strategy execution command is exposed here.
use std::{collections::BTreeMap, time::Duration};

use apexes_core::{Instrument, MarketDataProvider, MarketEvent};
use apexes_gateway_binance::futures_demo_account::dispatch::{
    DemoDispatchSession, DemoSessionBinding,
};
use apexes_market_data::{
    futures_demo::{BinanceFuturesDemoProvider, BinanceFuturesProvider},
    futures_demo_relay::{BinanceFuturesDemoRelayProvider, DemoRelayCoverage, DemoRelayScope},
};
use chrono::{DateTime, Utc};
use futures::{FutureExt, StreamExt, stream::BoxStream};
use tokio::time::{Instant, sleep_until};
use uuid::Uuid;

const REORDER_MS: i64 = 250;
// The provider is polled by the owner, not an independently scheduled
// ingestion task. A dispatch can leave multiple socket reads ready.
// Hold a newly received event for a bounded monotonic interval as well
// as the exchange-time horizon; do not treat elapsed dispatch time as
// an opportunity to ingest/reorder events we have not actually read.
const RECEIVE_HOLD: Duration = Duration::from_millis(250);
const MAX_AGE_MS: i64 = 30_000;
const MAX_CLOCK_DRIFT_MS: i64 = 2_000;
const MAX_BUFFER: usize = 4096;
const OBSERVATION_LIFETIME: Duration = Duration::from_secs(2);

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum DemoMarketError {
    #[error("Futures demo market requires a fresh owned startup and exact contract")]
    Scope,
    #[error("Futures demo market connection or continuity failed")]
    Transport,
    #[error("Futures demo market observation is stale, foreign or invalid")]
    Observation,
    #[error("Futures demo market wall clock is discontinuous")]
    Clock,
    #[error("Futures demo market event behind delivered watermark by {lag_ms} ms")]
    LateEvent { lag_ms: u64 },
    #[error("Futures demo market reorder buffer capacity exceeded")]
    BufferFull,
    #[error("Futures demo market ready ingress burst exceeded")]
    IngressBurst,
    #[error("Futures demo market ordering counter or invariant failed")]
    Ordering,
    #[error("Futures demo market admission ended; no reconnect or replay")]
    Ended,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DemoMarketSource {
    Direct,
    LoopbackRelay,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FeedKind {
    Trade = 0,
    Tick = 1,
    Mark = 2,
}

fn feed_kind(event: &MarketEvent) -> Option<FeedKind> {
    match event {
        MarketEvent::Trade(_) => Some(FeedKind::Trade),
        MarketEvent::Tick(_) => Some(FeedKind::Tick),
        MarketEvent::MarkPrice(_) => Some(FeedKind::Mark),
        _ => None,
    }
}

fn event_time(event: &MarketEvent) -> Option<DateTime<Utc>> {
    match event {
        MarketEvent::Trade(t) => Some(t.timestamp),
        MarketEvent::Tick(t) => Some(t.timestamp),
        MarketEvent::MarkPrice(t) => Some(t.timestamp),
        _ => None,
    }
}

/// Ingestion gate shared by the fixed direct and relay sources. The
/// cross-feed reorder window is bounded, not a promise of global exchange
/// ordering. Both exchange-time and receive-time horizons must mature.
/// Each independent WebSocket feed enforces its own monotonic delivered
/// watermark so cross-socket jitter does not abort the session while
/// same-feed regressions still fail closed.
struct Gate {
    coverage: DemoRelayCoverage,
    buffer: BTreeMap<(i64, u64), Buffered>,
    last_delivered_ms: [Option<i64>; 3],
    ingress: u64,
    sequence: u64,
    warmup_count: u64,
    last_clock: Option<(Instant, i64)>,
}

struct Buffered {
    event: MarketEvent,
    received_at: Instant,
}

struct Released {
    sequence: u64,
    event: MarketEvent,
    warmup_count: u64,
    observed_ms: i64,
    expires: Instant,
}

impl Gate {
    fn new(instrument: &Instrument, now: Instant) -> Result<Self, DemoMarketError> {
        let scope = DemoRelayScope::from_instruments(std::slice::from_ref(instrument))
            .map_err(|_| DemoMarketError::Scope)?;
        Ok(Self {
            coverage: DemoRelayCoverage::new(&scope, now),
            buffer: BTreeMap::new(),
            last_delivered_ms: [None; 3],
            ingress: 0,
            sequence: 0,
            warmup_count: 0,
            last_clock: None,
        })
    }

    fn clock(&mut self, now: Instant, wall_ms: i64) -> Result<(), DemoMarketError> {
        if wall_ms <= 0 {
            return Err(DemoMarketError::Clock);
        }
        if let Some((previous, wall)) = self.last_clock {
            if now < previous || wall_ms < wall {
                return Err(DemoMarketError::Clock);
            }
            let elapsed = i64::try_from(now.duration_since(previous).as_millis())
                .map_err(|_| DemoMarketError::Clock)?;
            let delta = wall_ms.checked_sub(wall).ok_or(DemoMarketError::Clock)?;
            if delta.abs_diff(elapsed) > MAX_CLOCK_DRIFT_MS as u64 {
                return Err(DemoMarketError::Clock);
            }
        }
        self.last_clock = Some((now, wall_ms));
        Ok(())
    }

    fn accept(
        &mut self,
        event: MarketEvent,
        now: Instant,
        wall_ms: i64,
    ) -> Result<(), DemoMarketError> {
        self.clock(now, wall_ms)?;
        let time = event_time(&event)
            .ok_or(DemoMarketError::Observation)?
            .timestamp_millis();
        self.coverage
            .accept(&event, now, wall_ms)
            .map_err(|_| DemoMarketError::Observation)?;
        // Explicit warmup: do not call a strategy until all three feeds
        // have been observed. Earlier observations are not replayed.
        if !self.coverage.ready(now) {
            self.warmup_count = self
                .warmup_count
                .checked_add(1)
                .ok_or(DemoMarketError::Ordering)?;
            return Ok(());
        }
        let kind = feed_kind(&event).ok_or(DemoMarketError::Observation)?;
        self.check_watermark(kind, time)?;
        if self.buffer.len() >= MAX_BUFFER {
            return Err(DemoMarketError::BufferFull);
        }
        self.ingress = self
            .ingress
            .checked_add(1)
            .ok_or(DemoMarketError::Ordering)?;
        self.buffer.insert(
            (time, self.ingress),
            Buffered {
                event,
                received_at: now,
            },
        );
        Ok(())
    }

    fn check_watermark(&self, kind: FeedKind, time: i64) -> Result<(), DemoMarketError> {
        if let Some(last) = self.last_delivered_ms[kind as usize]
            && time < last
        {
            return Err(DemoMarketError::LateEvent {
                lag_ms: last.abs_diff(time),
            });
        }
        Ok(())
    }

    fn release(&mut self, now: Instant, wall_ms: i64) -> Result<Option<Released>, DemoMarketError> {
        self.release_with_hold(now, wall_ms, true)
    }

    fn release_with_hold(
        &mut self,
        now: Instant,
        wall_ms: i64,
        enforce_receive_hold: bool,
    ) -> Result<Option<Released>, DemoMarketError> {
        self.clock(now, wall_ms)?;
        if now >= self.coverage.deadline() {
            return Err(DemoMarketError::Transport);
        }
        if !self.coverage.ready(now) {
            return Ok(None);
        }
        let Some((&(time, _), buffered)) = self.buffer.first_key_value() else {
            return Ok(None);
        };
        if time < wall_ms.saturating_sub(MAX_AGE_MS) {
            return Err(DemoMarketError::Observation);
        }
        if wall_ms < time.saturating_add(REORDER_MS)
            || (enforce_receive_hold && now < buffered.received_at + RECEIVE_HOLD)
        {
            return Ok(None);
        }
        let kind = feed_kind(&buffered.event).ok_or(DemoMarketError::Observation)?;
        self.check_watermark(kind, time)?;
        let (_, buffered) = self.buffer.pop_first().ok_or(DemoMarketError::Ordering)?;
        self.last_delivered_ms[kind as usize] = Some(time);
        self.sequence = self
            .sequence
            .checked_add(1)
            .ok_or(DemoMarketError::Ordering)?;
        Ok(Some(Released {
            sequence: self.sequence,
            event: buffered.event,
            warmup_count: self.warmup_count,
            observed_ms: wall_ms,
            expires: (now + OBSERVATION_LIFETIME).min(self.coverage.deadline()),
        }))
    }

    fn buffer_full(&self) -> bool {
        self.buffer.len() >= MAX_BUFFER
    }

    fn wakeup(&self, now: Instant, wall_ms: i64) -> Instant {
        let deadline = self.coverage.deadline();
        if !self.coverage.ready(now) {
            return deadline;
        }
        self.buffer
            .first_key_value()
            .map_or(deadline, |(&(time, _), buffered)| {
                let ms = time
                    .saturating_add(REORDER_MS)
                    .saturating_sub(wall_ms)
                    .max(0) as u64;
                // Valid admitted events are at most 2 seconds ahead. Cap
                // this timer independently of an unexpected wall clock jump.
                (now + Duration::from_millis(ms.min(3_000)))
                    .max(buffered.received_at + RECEIVE_HOLD)
                    .min(deadline)
            })
    }
}

/// Poll only input that is already ready; no detached ingestion task and
/// no waiting here. A caller returning from order dispatch must ingest
/// queued observations before a timer can publish a newer buffered event.
/// An endlessly ready stream is an explicit bounded continuity failure,
/// including during warmup when the reorder buffer is not yet populated.
#[cfg(test)]
fn drain_ready(
    stream: &mut BoxStream<'static, MarketEvent>,
    mut accept: impl FnMut(MarketEvent) -> Result<(), DemoMarketError>,
) -> Result<(), DemoMarketError> {
    for count in 0..=MAX_BUFFER {
        match stream.next().now_or_never() {
            None => return Ok(()),
            Some(None) => return Err(DemoMarketError::Transport),
            Some(Some(event)) => {
                if count == MAX_BUFFER {
                    return Err(DemoMarketError::IngressBurst);
                }
                accept(event)?;
            }
        }
    }
    unreachable!("bounded ready drain returns on its final poll");
}

/// A move-only observation from one concrete product-scoped feed. Not a
/// book, margin, liquidity, or order admission receipt. A new feed gets a
/// new identity even if it connects to the same owner and symbol.
pub struct DemoMarketObservation {
    binding: DemoSessionBinding,
    feed_id: Uuid,
    source: DemoMarketSource,
    instrument: Instrument,
    released: Released,
}

impl DemoMarketObservation {
    pub fn binding(&self) -> &DemoSessionBinding {
        &self.binding
    }
    pub fn feed_id(&self) -> Uuid {
        self.feed_id
    }
    pub fn source(&self) -> DemoMarketSource {
        self.source
    }
    pub fn sequence(&self) -> u64 {
        self.released.sequence
    }
    pub fn event(&self) -> &MarketEvent {
        &self.released.event
    }
    pub fn instrument(&self) -> &Instrument {
        &self.instrument
    }
    pub fn warmup_observations(&self) -> u64 {
        self.released.warmup_count
    }
    pub(crate) fn observed_ms(&self) -> i64 {
        self.released.observed_ms
    }

    pub fn is_fresh(&self) -> bool {
        fresh(
            &self.released,
            Instant::now(),
            Utc::now().timestamp_millis(),
        )
    }
}

fn fresh(released: &Released, now: Instant, wall_ms: i64) -> bool {
    now < released.expires
        && wall_ms >= released.observed_ms
        && wall_ms
            <= released
                .observed_ms
                .saturating_add(OBSERVATION_LIFETIME.as_millis() as i64)
        && event_time(&released.event).is_some_and(|time| {
            let ms = time.timestamp_millis();
            ms <= wall_ms && ms >= wall_ms.saturating_sub(MAX_AGE_MS)
        })
}

/// The stream is owned by the caller and closes on the first invalid
/// observation or continuity fault. Canceling a pending `next_observation` call does
/// not discard the retained stream or buffered admitted observations.
pub struct DemoMarketFeed {
    binding: DemoSessionBinding,
    feed_id: Uuid,
    source: DemoMarketSource,
    instrument: Instrument,
    gate: Gate,
    stream: Option<BoxStream<'static, MarketEvent>>,
}

impl DemoMarketFeed {
    pub async fn connect_direct(session: &DemoDispatchSession) -> Result<Self, DemoMarketError> {
        Self::connect(
            session,
            &BinanceFuturesProvider::new(session.environment()),
            DemoMarketSource::Direct,
            false,
        )
        .await
    }

    pub async fn connect_relay(
        session: &DemoDispatchSession,
        port: u16,
        token: String,
    ) -> Result<Self, DemoMarketError> {
        let provider = BinanceFuturesDemoRelayProvider::new(port, token)
            .map_err(|_| DemoMarketError::Scope)?;
        Self::connect(session, &provider, DemoMarketSource::LoopbackRelay, false).await
    }

    pub(crate) async fn connect_v7_resumed_direct(
        session: &DemoDispatchSession,
    ) -> Result<Self, DemoMarketError> {
        Self::connect(
            session,
            &BinanceFuturesDemoProvider,
            DemoMarketSource::Direct,
            true,
        )
        .await
    }

    async fn connect(
        session: &DemoDispatchSession,
        provider: &impl MarketDataProvider,
        source: DemoMarketSource,
        resumed: bool,
    ) -> Result<Self, DemoMarketError> {
        let ready = || {
            if resumed {
                session.v7_enabled() && session.strategy_quiescent_projection().is_ok()
            } else {
                session.strategy_startup_wallet().is_some()
            }
        };
        if !ready() {
            return Err(DemoMarketError::Scope);
        }
        let binding = session.strategy_binding();
        let instrument = session
            .strategy_instrument()
            .map_err(|_| DemoMarketError::Scope)?;
        let stream = provider
            .subscribe(std::slice::from_ref(&instrument))
            .await
            .map_err(|_| DemoMarketError::Transport)?;
        if !ready() {
            return Err(DemoMarketError::Scope);
        }
        let gate = Gate::new(&instrument, Instant::now())?;
        Ok(Self {
            binding,
            feed_id: Uuid::new_v4(),
            source,
            instrument,
            gate,
            stream: Some(stream),
        })
    }

    pub(crate) fn matches_session(&self, session: &DemoDispatchSession) -> bool {
        self.stream.is_some() && self.binding == session.strategy_binding()
    }

    pub fn stop(&mut self) {
        self.stream = None;
    }

    pub async fn next_observation(&mut self) -> Result<DemoMarketObservation, DemoMarketError> {
        let result = self.next_inner().await;
        if result.is_err() {
            self.stop();
        }
        result
    }

    async fn next_inner(&mut self) -> Result<DemoMarketObservation, DemoMarketError> {
        let stream = self.stream.as_mut().ok_or(DemoMarketError::Ended)?;
        let released = next_released(stream, &mut self.gate).await?;
        Ok(DemoMarketObservation {
            binding: self.binding.clone(),
            feed_id: self.feed_id,
            source: self.source,
            instrument: self.instrument.clone(),
            released,
        })
    }
}

/// The exact admission pump used by the owner. Kept independent of the
/// session binding so a public-only qualification can exercise it without
/// creating an owner, accessing private endpoints, or dispatching orders.
async fn next_released(
    stream: &mut BoxStream<'static, MarketEvent>,
    gate: &mut Gate,
) -> Result<Released, DemoMarketError> {
    loop {
        // A due timer is not evidence that socket input is empty.
        // In particular, the owner may have awaited an order dispatch
        // since the last poll. Drain bounded ready input first, but
        // release an already-mature front event before polling past
        // MAX_BUFFER so sustained bursts drain without dropping input.
        for count in 0..=MAX_BUFFER {
            if gate.buffer_full()
                && let Some(released) =
                    gate.release_with_hold(Instant::now(), Utc::now().timestamp_millis(), false)?
            {
                return Ok(released);
            }
            match stream.next().now_or_never() {
                None => break,
                Some(None) => return Err(DemoMarketError::Transport),
                Some(Some(event)) => {
                    if count == MAX_BUFFER {
                        return Err(DemoMarketError::IngressBurst);
                    }
                    gate.accept(event, Instant::now(), Utc::now().timestamp_millis())?;
                }
            }
        }
        let now = Instant::now();
        let wall_ms = Utc::now().timestamp_millis();
        if let Some(released) = gate.release(now, wall_ms)? {
            return Ok(released);
        }
        let wakeup = gate.wakeup(now, wall_ms);
        tokio::select! {
            // Return to the bounded ready drain even when the timer
            // wins against a ready socket. Never publish on timer alone.
            biased;
            _ = sleep_until(wakeup) => {},
            event = stream.next() => {
                let event = event.ok_or(DemoMarketError::Transport)?;
                gate.accept(event, Instant::now(), Utc::now().timestamp_millis())?;
            }
        }
    }
}

/// Collect a coherent public-only quote/trade/mark frame through the
/// exact native admission pump. No dispatch session is created.
pub async fn public_momentum_prices(
    history_observed_ms: i64,
) -> Result<crate::futures_demo_momentum::PublicPriceFrame, DemoMarketError> {
    use crate::futures_demo_momentum::{PricePoint, PublicPriceFrame};
    use apexes_core::{AssetClass, MarketType, Venue};
    use rust_decimal::Decimal;
    let instrument = Instrument::new(
        "BTCUSDT",
        MarketType::Crypto,
        Venue::Binance,
        AssetClass::Perpetual,
        Some("BTC".into()),
        Some("USDT".into()),
        Decimal::new(1, 1),
        Decimal::new(1, 4),
        Decimal::ONE,
    )
    .map_err(|_| DemoMarketError::Scope)?;
    let mut stream = tokio::time::timeout(
        Duration::from_secs(20),
        BinanceFuturesDemoProvider.subscribe(std::slice::from_ref(&instrument)),
    )
    .await
    .map_err(|_| DemoMarketError::Transport)?
    .map_err(|_| DemoMarketError::Transport)?;
    let mut gate = Gate::new(&instrument, Instant::now())?;
    let deadline = Instant::now() + Duration::from_secs(20);
    let mut trade: Option<Released> = None;
    let mut mark: Option<Released> = None;
    let mut quote: Option<Released> = None;
    // A bounded single subscription; no reconnect, background polling or
    // consumption of private state. Use only still-fresh admitted events.
    loop {
        let r = tokio::time::timeout_at(deadline, next_released(&mut stream, &mut gate))
            .await
            .map_err(|_| DemoMarketError::Transport)??;
        match &r.event {
            MarketEvent::Trade(_) => trade = Some(r),
            MarketEvent::MarkPrice(_) => mark = Some(r),
            MarketEvent::Tick(_) => quote = Some(r),
            _ => return Err(DemoMarketError::Observation),
        }
        let (Some(t), Some(m), Some(q)) = (&trade, &mark, &quote) else {
            continue;
        };
        let now = Instant::now();
        let wall = Utc::now().timestamp_millis();
        let valid = |r: &Released| {
            fresh(r, now, wall)
                && r.observed_ms >= history_observed_ms
                && event_time(&r.event)
                    .is_some_and(|time| wall.saturating_sub(time.timestamp_millis()) <= 2000)
        };
        if ![t, m, q].into_iter().all(valid) {
            continue;
        }
        let point = |r: &Released, price| PricePoint {
            price,
            event_ms: event_time(&r.event)
                .expect("admitted event")
                .timestamp_millis(),
            observed_ms: r.observed_ms,
        };
        let (
            MarketEvent::Trade(tick_trade),
            MarketEvent::MarkPrice(mark_price),
            MarketEvent::Tick(tick),
        ) = (&t.event, &m.event, &q.event)
        else {
            return Err(DemoMarketError::Observation);
        };
        return Ok(PublicPriceFrame {
            trade: point(t, tick_trade.price),
            mark: point(m, mark_price.mark_price),
            bid: point(q, tick.bid_price),
            ask: point(q, tick.ask_price),
            decision_ms: wall,
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use apexes_core::{AssetClass, MarkPriceUpdate, MarketType, Side, Tick, TradeEvent, Venue};
    use rust_decimal::Decimal;
    use rust_decimal_macros::dec;

    const WALL: i64 = 1_800_000_000_000;
    fn instrument() -> Instrument {
        Instrument::new(
            "BTCUSDT",
            MarketType::Crypto,
            Venue::Binance,
            AssetClass::Perpetual,
            Some("BTC".into()),
            Some("USDT".into()),
            dec!(0.1),
            dec!(0.001),
            Decimal::ONE,
        )
        .unwrap()
    }
    fn at(offset: i64) -> DateTime<Utc> {
        DateTime::from_timestamp_millis(WALL + offset).unwrap()
    }
    fn mono(base: Instant, offset: u64) -> Instant {
        base + Duration::from_millis(offset)
    }
    fn trade(id: u64, offset: i64) -> MarketEvent {
        MarketEvent::Trade(TradeEvent {
            symbol: "BTCUSDT".into(),
            venue: Venue::Binance,
            timestamp: at(offset),
            price: dec!(100),
            quantity: dec!(1),
            side: Some(Side::Buy),
            trade_id: Some(format!("agg:{id}")),
        })
    }
    fn tick(offset: i64) -> MarketEvent {
        MarketEvent::Tick(Tick {
            symbol: "BTCUSDT".into(),
            venue: Venue::Binance,
            timestamp: at(offset),
            bid_price: dec!(99),
            bid_size: dec!(2),
            ask_price: dec!(101),
            ask_size: dec!(3),
        })
    }
    fn mark(offset: i64) -> MarketEvent {
        MarketEvent::MarkPrice(MarkPriceUpdate {
            symbol: "BTCUSDT".into(),
            venue: Venue::Binance,
            timestamp: at(offset),
            mark_price: dec!(100),
            funding: None,
        })
    }
    fn warm(base: Instant, mark_offset: i64) -> Gate {
        let mut gate = Gate::new(&instrument(), base).unwrap();
        gate.accept(trade(1, 0), base, WALL).unwrap();
        gate.accept(tick(0), base, WALL).unwrap();
        gate.accept(mark(mark_offset), base, WALL).unwrap();
        gate
    }
    #[test]
    fn waits_for_three_feeds_and_does_not_replay_warmup() {
        let base = Instant::now();
        let mut gate = Gate::new(&instrument(), base).unwrap();
        gate.accept(trade(1, 0), base, WALL).unwrap();
        gate.accept(tick(1), mono(base, 1), WALL + 1).unwrap();
        assert!(gate.release(mono(base, 500), WALL + 500).unwrap().is_none());
        gate.accept(mark(501), mono(base, 501), WALL + 501).unwrap();
        assert!(gate.release(mono(base, 750), WALL + 750).unwrap().is_none());
        let first = gate.release(mono(base, 751), WALL + 751).unwrap().unwrap();
        assert_eq!(first.sequence, 1);
        assert_eq!(first.warmup_count, 2);
        assert_eq!(first.event, mark(501));
        assert!(gate.release(mono(base, 751), WALL + 751).unwrap().is_none());
    }
    #[test]
    fn bounded_cross_feed_order_and_stable_ties() {
        let base = Instant::now();
        let mut gate = warm(base, 100);
        gate.accept(tick(80), mono(base, 101), WALL + 101).unwrap();
        gate.accept(trade(2, 90), mono(base, 102), WALL + 102)
            .unwrap();
        gate.accept(tick(100), mono(base, 103), WALL + 103).unwrap();
        assert!(gate.release(mono(base, 329), WALL + 329).unwrap().is_none());
        for (n, event) in [tick(80), trade(2, 90), mark(100), tick(100)]
            .into_iter()
            .enumerate()
        {
            let released = gate.release(mono(base, 353), WALL + 353).unwrap().unwrap();
            assert_eq!(released.event, event);
            assert_eq!(released.sequence, n as u64 + 1);
        }
    }
    #[test]
    fn tolerable_future_observation_is_not_available_early() {
        let base = Instant::now();
        let mut gate = warm(base, 2000);
        assert!(
            gate.release(mono(base, 1999), WALL + 1999)
                .unwrap()
                .is_none()
        );
        assert!(
            gate.release(mono(base, 2249), WALL + 2249)
                .unwrap()
                .is_none()
        );
        let first = gate
            .release(mono(base, 2250), WALL + 2250)
            .unwrap()
            .unwrap();
        assert_eq!(first.event, mark(2000));
    }
    #[test]
    fn late_same_feed_event_fails_instead_of_reordering_past_decision() {
        let base = Instant::now();
        let mut gate = warm(base, 100);
        assert!(gate.release(mono(base, 350), WALL + 350).unwrap().is_some());
        // DemoRelayCoverage already rejects same-feed timestamp regressions
        // before the reorder gate runs.
        assert_eq!(
            gate.accept(mark(50), mono(base, 351), WALL + 351),
            Err(DemoMarketError::Observation)
        );
    }
    #[test]
    fn cross_feed_jitter_past_other_feed_watermark_is_accepted() {
        let base = Instant::now();
        let mut gate = warm(base, 100);
        let first = gate.release(mono(base, 350), WALL + 350).unwrap().unwrap();
        assert_eq!(first.event, mark(100));
        // A separate WebSocket feed (aggTrade) arriving 3 ms behind markPrice's
        // delivered watermark is normal on Binance USD-M and must be accepted.
        gate.accept(trade(2, 97), mono(base, 351), WALL + 351)
            .unwrap();
        let second = gate.release(mono(base, 601), WALL + 601).unwrap().unwrap();
        assert_eq!(second.event, trade(2, 97));
    }
    #[test]
    fn received_backlog_does_not_mature_using_dispatch_elapsed_time() {
        let base = Instant::now();
        let mut gate = warm(base, 100);
        // A dispatch prevented polling for two seconds. Both messages
        // already satisfy the exchange horizon, but were just ingested.
        gate.accept(tick(400), mono(base, 2000), WALL + 2000)
            .unwrap();
        let first = gate
            .release(mono(base, 2000), WALL + 2000)
            .unwrap()
            .unwrap();
        assert_eq!(first.event, mark(100));
        assert!(
            gate.release(mono(base, 2000), WALL + 2000)
                .unwrap()
                .is_none()
        );
        gate.accept(trade(2, 300), mono(base, 2001), WALL + 2001)
            .unwrap();
        assert_eq!(gate.wakeup(mono(base, 2001), WALL + 2001), mono(base, 2251));
        assert!(
            gate.release(mono(base, 2250), WALL + 2250)
                .unwrap()
                .is_none()
        );
        for event in [trade(2, 300), tick(400)] {
            let released = gate
                .release(mono(base, 2251), WALL + 2251)
                .unwrap()
                .unwrap();
            assert_eq!(released.event, event);
        }
    }

    #[test]
    fn ready_backlog_is_drained_before_releasing_due_buffer() {
        let base = Instant::now();
        let mut gate = warm(base, 100);
        // Timer is overdue but an earlier trade is already readable.
        let mut stream = futures::stream::iter([trade(2, 50)])
            .chain(futures::stream::pending())
            .boxed();
        drain_ready(&mut stream, |event| {
            gate.accept(event, mono(base, 900), WALL + 900)
        })
        .unwrap();
        assert!(gate.release(mono(base, 900), WALL + 900).unwrap().is_none());
        let first = gate
            .release(mono(base, 1150), WALL + 1150)
            .unwrap()
            .unwrap();
        assert_eq!(first.event, trade(2, 50));
        assert_eq!(first.sequence, 1);
        let second = gate
            .release(mono(base, 1150), WALL + 1150)
            .unwrap()
            .unwrap();
        assert_eq!(second.event, mark(100));
    }

    #[test]
    fn bounded_ready_drain_refuses_endless_stream_and_transport_end() {
        let mut stream = futures::stream::repeat(tick(0)).boxed();
        let mut accepted = 0;
        assert_eq!(
            drain_ready(&mut stream, |_| {
                accepted += 1;
                Ok(())
            }),
            Err(DemoMarketError::IngressBurst)
        );
        assert_eq!(accepted, MAX_BUFFER);
        let mut ended = futures::stream::empty().boxed();
        assert_eq!(
            drain_ready(&mut ended, |_| Ok(())),
            Err(DemoMarketError::Transport)
        );
    }

    #[test]
    fn duplicate_and_foreign_or_invalid_feeds_fail_closed() {
        let base = Instant::now();
        let mut wrong_symbol = trade(2, 1);
        if let MarketEvent::Trade(t) = &mut wrong_symbol {
            t.symbol = "ETHUSDT".into();
        }
        let mut bad_quote = tick(1);
        if let MarketEvent::Tick(t) = &mut bad_quote {
            t.ask_price = t.bid_price;
        }
        let mut bad_id = trade(2, 1);
        if let MarketEvent::Trade(t) = &mut bad_id {
            t.trade_id = Some("foreign:2".into());
        }
        for event in [
            trade(1, 1),
            wrong_symbol,
            bad_quote,
            bad_id,
            mark(2002),
            trade(2, -30_001),
        ] {
            let mut gate = warm(base, 0);
            assert_eq!(
                gate.accept(event, mono(base, 1), WALL + 1),
                Err(DemoMarketError::Observation)
            );
        }
    }
    #[test]
    fn queue_capacity_is_a_hard_boundary_not_silent_loss() {
        let base = Instant::now();
        let mut gate = warm(base, 0);
        for _ in 1..MAX_BUFFER {
            gate.accept(tick(0), base, WALL).unwrap();
        }
        assert_eq!(gate.buffer.len(), MAX_BUFFER);
        assert_eq!(
            gate.accept(tick(0), base, WALL),
            Err(DemoMarketError::BufferFull)
        );
    }

    #[tokio::test]
    async fn full_buffer_releases_mature_event_before_polling_overflow() {
        let now_mono = Instant::now();
        let now_wall = Utc::now().timestamp_millis();
        let mature_mono = now_mono - Duration::from_secs(1);
        let mature_wall = now_wall - 1_000;
        let event_at = |ms: i64| {
            MarketEvent::Tick(Tick {
                symbol: "BTCUSDT".into(),
                venue: Venue::Binance,
                timestamp: DateTime::from_timestamp_millis(ms).unwrap(),
                bid_price: dec!(99),
                bid_size: dec!(2),
                ask_price: dec!(101),
                ask_size: dec!(3),
            })
        };
        let mut gate = Gate::new(&instrument(), mature_mono).unwrap();
        gate.accept(
            MarketEvent::Trade(TradeEvent {
                symbol: "BTCUSDT".into(),
                venue: Venue::Binance,
                timestamp: DateTime::from_timestamp_millis(mature_wall).unwrap(),
                price: dec!(100),
                quantity: dec!(1),
                side: Some(Side::Buy),
                trade_id: Some("agg:1".into()),
            }),
            mature_mono,
            mature_wall,
        )
        .unwrap();
        gate.accept(event_at(mature_wall), mature_mono, mature_wall)
            .unwrap();
        gate.accept(
            MarketEvent::MarkPrice(MarkPriceUpdate {
                symbol: "BTCUSDT".into(),
                venue: Venue::Binance,
                timestamp: DateTime::from_timestamp_millis(mature_wall).unwrap(),
                mark_price: dec!(100),
                funding: None,
            }),
            mature_mono,
            mature_wall,
        )
        .unwrap();
        for _ in 1..MAX_BUFFER {
            gate.accept(event_at(mature_wall), mature_mono, mature_wall)
                .unwrap();
        }
        assert!(gate.buffer_full());
        let mut stream = futures::stream::repeat(event_at(now_wall)).boxed();
        let released = next_released(&mut stream, &mut gate).await.unwrap();
        assert_eq!(released.sequence, 1);
        assert_eq!(gate.buffer.len(), MAX_BUFFER - 1);
    }

    #[tokio::test]
    async fn full_buffer_bypasses_receive_hold_for_exchange_mature_event() {
        let now_mono = Instant::now();
        let now_wall = Utc::now().timestamp_millis();
        // Exchange timestamps are 2s old (well past REORDER_MS), while received_at
        // is stamped right now as happens when draining a queued TCP backlog after
        // a brief pause.
        let old_wall = now_wall - 2_000;
        let event_at = |ms: i64| {
            MarketEvent::Tick(Tick {
                symbol: "BTCUSDT".into(),
                venue: Venue::Binance,
                timestamp: DateTime::from_timestamp_millis(ms).unwrap(),
                bid_price: dec!(99),
                bid_size: dec!(2),
                ask_price: dec!(101),
                ask_size: dec!(3),
            })
        };
        let mut gate = Gate::new(&instrument(), now_mono).unwrap();
        gate.accept(
            MarketEvent::Trade(TradeEvent {
                symbol: "BTCUSDT".into(),
                venue: Venue::Binance,
                timestamp: DateTime::from_timestamp_millis(old_wall).unwrap(),
                price: dec!(100),
                quantity: dec!(1),
                side: Some(Side::Buy),
                trade_id: Some("agg:1".into()),
            }),
            now_mono,
            now_wall,
        )
        .unwrap();
        gate.accept(event_at(old_wall), now_mono, now_wall).unwrap();
        gate.accept(
            MarketEvent::MarkPrice(MarkPriceUpdate {
                symbol: "BTCUSDT".into(),
                venue: Venue::Binance,
                timestamp: DateTime::from_timestamp_millis(old_wall).unwrap(),
                mark_price: dec!(100),
                funding: None,
            }),
            now_mono,
            now_wall,
        )
        .unwrap();
        for _ in 1..MAX_BUFFER {
            gate.accept(event_at(old_wall), now_mono, now_wall).unwrap();
        }
        assert!(gate.buffer_full());
        // With RECEIVE_HOLD enforced it cannot release yet.
        assert!(gate.release(now_mono, now_wall).unwrap().is_none());
        // Under full-buffer backpressure next_released emits the oldest exchange-mature event.
        let mut stream = futures::stream::repeat(event_at(now_wall)).boxed();
        let released = next_released(&mut stream, &mut gate).await.unwrap();
        assert_eq!(released.sequence, 1);
        assert_eq!(gate.buffer.len(), MAX_BUFFER - 1);
    }
    #[test]
    fn silence_and_aged_buffer_are_refused() {
        let base = Instant::now();
        let mut gate = warm(base, 0);
        assert!(matches!(
            gate.release(mono(base, 30_000), WALL + 30_000),
            Err(DemoMarketError::Transport)
        ));
        let mut gate = warm(base, 0);
        gate.accept(tick(29_999), mono(base, 29_999), WALL + 29_999)
            .unwrap();
        gate.accept(mark(29_999), mono(base, 29_999), WALL + 29_999)
            .unwrap();
        assert!(matches!(
            gate.release(mono(base, 30_001), WALL + 30_001),
            Err(DemoMarketError::Observation)
        ));
    }
    #[test]
    fn discontinuous_wall_clock_stops_admission() {
        let base = Instant::now();
        let mut gate = warm(base, 0);
        assert!(matches!(
            gate.release(mono(base, 1), WALL - 1),
            Err(DemoMarketError::Clock)
        ));
        let mut gate = warm(base, 0);
        assert!(matches!(
            gate.release(mono(base, 1), WALL + 2002),
            Err(DemoMarketError::Clock)
        ));
    }
    #[test]
    fn released_observation_is_short_lived_and_clock_bound() {
        let base = Instant::now();
        let mut gate = warm(base, 0);
        let first = gate.release(mono(base, 250), WALL + 250).unwrap().unwrap();
        assert!(fresh(&first, mono(base, 250), WALL + 250));
        assert!(fresh(&first, mono(base, 2249), WALL + 2249));
        assert!(!fresh(&first, mono(base, 2250), WALL + 2250));
        assert!(!fresh(&first, mono(base, 251), WALL + 249));
        assert!(!fresh(&first, mono(base, 251), WALL + 2251));
    }
    /// Explicit public-network qualification, never part of normal CI.
    /// Exercise the real provider and admission pump with controlled owner
    /// pauses. The bounded duration and fixed endpoint are intentional.
    #[tokio::test]
    #[ignore = "requires public Binance USD-M Demo WebSocket access"]
    async fn public_demo_admission_soak_with_owner_pauses() {
        let instrument = instrument();
        let mut stream = tokio::time::timeout(
            Duration::from_secs(20),
            BinanceFuturesDemoProvider.subscribe(std::slice::from_ref(&instrument)),
        )
        .await
        .expect("bounded public connect")
        .expect("public demo subscription");
        let start = Instant::now();
        let end = start + Duration::from_secs(45);
        let mut gate = Gate::new(&instrument, start).unwrap();
        let mut counts = [0_u64; 3];
        let mut last_time = [None::<i64>; 3];
        let mut seq = 0;
        let mut max_age_ms = 0_u64;
        let mut max_buffered = 0_usize;
        let mut pauses = 0;
        loop {
            let released = match tokio::time::timeout_at(end, next_released(&mut stream, &mut gate))
                .await
            {
                Ok(Ok(value)) => value,
                Ok(Err(error)) => panic!(
                    "public admission refused: {error}; sequence={seq}; counts={counts:?}; pauses={pauses}"
                ),
                Err(_) => break,
            };
            let kind = feed_kind(&released.event).unwrap();
            let time = event_time(&released.event).unwrap().timestamp_millis();
            assert!(last_time[kind as usize].is_none_or(|last| time >= last));
            seq += 1;
            assert_eq!(released.sequence, seq);
            assert!(fresh(
                &released,
                Instant::now(),
                Utc::now().timestamp_millis()
            ));
            max_age_ms = max_age_ms.max(released.observed_ms.abs_diff(time));
            max_buffered = max_buffered.max(gate.buffer.len());
            match released.event {
                MarketEvent::Trade(_) => counts[0] += 1,
                MarketEvent::Tick(_) => counts[1] += 1,
                MarketEvent::MarkPrice(_) => counts[2] += 1,
                _ => panic!("unexpected public market event"),
            }
            last_time[kind as usize] = Some(time);
            if seq % 20 == 0 {
                let pause = [250, 500, 1000][pauses % 3];
                pauses += 1;
                tokio::time::sleep(Duration::from_millis(pause)).await;
                if Instant::now() >= end {
                    break;
                }
            }
        }
        println!(
            "public demo admission: events={seq} trade={} quote={} mark={} pauses={pauses} max_event_age_ms={max_age_ms} max_retained_after_release={max_buffered}",
            counts[0], counts[1], counts[2]
        );
        assert!(counts.into_iter().all(|n| n > 0));
        assert!(
            pauses >= 2,
            "insufficient public observations to exercise pauses"
        );
    }

    #[test]
    fn rejects_non_perpetual_instrument_even_with_same_symbol() {
        let mut instrument = instrument();
        instrument.asset_class = AssetClass::Spot;
        assert!(matches!(
            Gate::new(&instrument, Instant::now()),
            Err(DemoMarketError::Scope)
        ));
    }
}
