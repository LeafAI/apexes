//! Per-symbol market-stream freshness, measured from local receipt time.
//!
//! A live WebSocket connection is not proof that market data is arriving.
//! This projection keeps transport state separate from trade, ticker and
//! depth activity so a stalled-but-open socket cannot make an old heatmap
//! look current. Receipt age uses `Instant` (monotonic); exchange timestamps
//! are retained for diagnostics but never drive the freshness decision.

use apexes_core::{MarketEvent, Venue};
use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use std::collections::{BTreeMap, BTreeSet};
use std::time::{Duration, Instant};

pub const TRADE_STALE_AFTER: Duration = Duration::from_secs(15);
pub const TICK_STALE_AFTER: Duration = Duration::from_secs(5);
pub const DEPTH_STALE_AFTER: Duration = Duration::from_secs(5);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StreamKind {
    Trade,
    Tick,
    Depth,
}

impl StreamKind {
    pub const fn stale_after(self) -> Duration {
        match self {
            Self::Trade => TRADE_STALE_AFTER,
            Self::Tick => TICK_STALE_AFTER,
            Self::Depth => DEPTH_STALE_AFTER,
        }
    }

    pub const fn label(self) -> &'static str {
        match self {
            Self::Trade => "trade",
            Self::Tick => "ticker",
            Self::Depth => "depth",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Freshness {
    /// No event has arrived in the current connection epoch.
    Waiting,
    /// At least one event arrived within this stream's freshness window.
    Fresh,
    /// The last locally received event exceeded the freshness window.
    Stale,
    /// The transport is not currently connected.
    Disconnected,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
struct Observation {
    received_at: Option<Instant>,
    exchange_timestamp: Option<DateTime<Utc>>,
    valid_for_epoch: bool,
}

impl Observation {
    fn record(&mut self, received_at: Instant, exchange_timestamp: DateTime<Utc>) {
        self.received_at = Some(received_at);
        self.exchange_timestamp = Some(exchange_timestamp);
        self.valid_for_epoch = true;
    }

    fn invalidate(&mut self) {
        self.valid_for_epoch = false;
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
struct SymbolHealth {
    trade: Observation,
    tick: Observation,
    depth: Observation,
    depth_sequence: Option<u64>,
    depth_synchronized: bool,
}

/// Immutable status snapshot for one stream. `age` is based on local receipt
/// time; `exchange_timestamp` is informational and may be skewed or delayed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StreamHealth {
    pub freshness: Freshness,
    pub age: Option<Duration>,
    pub exchange_timestamp: Option<DateTime<Utc>>,
}

impl StreamHealth {
    pub const fn is_fresh(&self) -> bool {
        matches!(self.freshness, Freshness::Fresh)
    }

    pub fn label(&self) -> String {
        match self.freshness {
            Freshness::Waiting => match self.age {
                Some(age) => format!("waiting for fresh data (last receipt {})", format_age(age)),
                None => "waiting for data".to_owned(),
            },
            Freshness::Fresh => format!(
                "fresh ({})",
                self.age.map_or_else(|| "now".into(), format_age)
            ),
            Freshness::Stale => format!(
                "stale ({})",
                self.age.map_or_else(|| "unknown age".into(), format_age)
            ),
            Freshness::Disconnected => format!(
                "disconnected ({})",
                self.age
                    .map_or_else(|| "no prior receipt".into(), format_age)
            ),
        }
    }
}

fn format_age(age: Duration) -> String {
    if age < Duration::from_secs(1) {
        format!("{}ms", age.as_millis())
    } else if age < Duration::from_secs(60) {
        format!("{}s", age.as_secs())
    } else if age < Duration::from_secs(3600) {
        format!("{}m {}s", age.as_secs() / 60, age.as_secs() % 60)
    } else {
        format!("{}h {}m", age.as_secs() / 3600, (age.as_secs() % 3600) / 60)
    }
}

/// Reject malformed or obviously incoherent depth before it can refresh the
/// operator-facing stream-health indicator. This is intentionally a bounded
/// event-level check, not a local order-book reconstruction.
fn valid_depth_update(
    update: &apexes_core::DepthUpdate,
    has_snapshot: bool,
    previous_sequence: Option<u64>,
) -> bool {
    const MAX_LEVELS: usize = 20_000;
    let count = update.bids.len().saturating_add(update.asks.len());
    let valid_side = |levels: &[apexes_core::PriceLevel], snapshot: bool| {
        let mut prices = BTreeSet::new();
        levels.iter().all(|level| {
            level.price > Decimal::ZERO
                && level.quantity >= Decimal::ZERO
                && (!snapshot || level.quantity > Decimal::ZERO)
                && prices.insert(level.price)
        })
    };
    let source_link_valid = if update.is_snapshot {
        update.sequence.is_some() && update.source_range.is_none()
    } else {
        match (
            has_snapshot,
            previous_sequence,
            update.sequence,
            update.source_range,
        ) {
            (true, Some(previous), Some(next), Some(range))
                if next > previous && update.validate_source_range().is_ok() =>
            {
                if let Some(previous_final) = range.previous_final {
                    previous_final == previous
                } else {
                    previous
                        .checked_add(1)
                        .is_some_and(|required| range.first <= required && required <= range.last)
                }
            }
            _ => false,
        }
    };
    count <= MAX_LEVELS
        && update.validate_source_range().is_ok()
        && valid_side(&update.bids, update.is_snapshot)
        && valid_side(&update.asks, update.is_snapshot)
        && (!update.is_snapshot || (!update.bids.is_empty() && !update.asks.is_empty()))
        && (!update.is_snapshot
            || !update
                .bids
                .iter()
                .any(|bid| update.asks.iter().any(|ask| bid.price >= ask.price)))
        && source_link_valid
}

/// Tracks independent trade, ticker and depth activity for configured symbols.
#[derive(Debug, Clone, Default)]
pub struct FeedHealth {
    symbols: BTreeMap<String, SymbolHealth>,
}

impl FeedHealth {
    pub fn new(symbols: &[String]) -> Self {
        Self {
            symbols: symbols
                .iter()
                .cloned()
                .map(|symbol| (symbol, SymbolHealth::default()))
                .collect(),
        }
    }

    /// Record a market event at the instant the UI drains it from the client
    /// queue. Unknown symbols and non-Binance events are intentionally ignored.
    pub fn observe(&mut self, event: &MarketEvent, received_at: Instant) {
        self.observe_with_depth_validity(event, received_at, None);
    }

    /// Record an event while allowing the UI's stateful depth projection to
    /// veto an update that becomes crossed only after applying its delta.
    pub fn observe_with_depth_validity(
        &mut self,
        event: &MarketEvent,
        received_at: Instant,
        projection_valid: Option<bool>,
    ) {
        match event {
            MarketEvent::Trade(trade) if trade.venue == Venue::Binance => {
                if let Some(symbol) = self.symbols.get_mut(&trade.symbol) {
                    symbol.trade.record(received_at, trade.timestamp);
                }
            }
            MarketEvent::Tick(tick) if tick.venue == Venue::Binance => {
                if let Some(symbol) = self.symbols.get_mut(&tick.symbol) {
                    symbol.tick.record(received_at, tick.timestamp);
                }
            }
            MarketEvent::Depth(update) if update.venue == Venue::Binance => {
                if let Some(symbol) = self.symbols.get_mut(&update.symbol) {
                    if update.is_invalidation() {
                        symbol.depth.received_at = Some(received_at);
                        symbol.depth.exchange_timestamp = Some(update.timestamp);
                        symbol.depth.invalidate();
                        symbol.depth_sequence = None;
                        symbol.depth_synchronized = false;
                    } else if projection_valid.unwrap_or_else(|| {
                        valid_depth_update(update, symbol.depth_synchronized, symbol.depth_sequence)
                    }) {
                        symbol.depth.record(received_at, update.timestamp);
                        if update.is_snapshot {
                            symbol.depth_synchronized = true;
                        }
                        symbol.depth_sequence = update.sequence;
                    } else {
                        // Invalid market data is still useful diagnostic context,
                        // but must never refresh the operator's depth indicator.
                        symbol.depth.received_at = Some(received_at);
                        symbol.depth.exchange_timestamp = Some(update.timestamp);
                        symbol.depth.invalidate();
                        symbol.depth_sequence = None;
                        symbol.depth_synchronized = false;
                    }
                }
            }
            MarketEvent::Trade(_)
            | MarketEvent::Tick(_)
            | MarketEvent::Depth(_)
            | MarketEvent::Bar(_)
            | MarketEvent::MarkPrice(_) => {}
        }
    }

    /// A reconnect starts a new observation epoch. Retain the last receipt
    /// age/timestamp for operator context, but require new events before any
    /// stream can be labelled fresh again.
    pub fn invalidate_connection_epoch(&mut self) {
        for symbol in self.symbols.values_mut() {
            symbol.trade.invalidate();
            symbol.tick.invalidate();
            symbol.depth.invalidate();
            symbol.depth_sequence = None;
            symbol.depth_synchronized = false;
        }
    }

    pub fn stream(
        &self,
        symbol: &str,
        stream: StreamKind,
        connected: bool,
        now: Instant,
    ) -> StreamHealth {
        let observation = self.symbols.get(symbol).map(|health| match stream {
            StreamKind::Trade => &health.trade,
            StreamKind::Tick => &health.tick,
            StreamKind::Depth => &health.depth,
        });
        let Some(observation) = observation else {
            return StreamHealth {
                freshness: Freshness::Waiting,
                age: None,
                exchange_timestamp: None,
            };
        };
        let age = observation
            .received_at
            .map(|received_at| now.saturating_duration_since(received_at));
        let freshness = if !connected {
            Freshness::Disconnected
        } else if !observation.valid_for_epoch || age.is_none() {
            Freshness::Waiting
        } else if age.is_some_and(|age| age > stream.stale_after()) {
            Freshness::Stale
        } else {
            Freshness::Fresh
        };
        StreamHealth {
            freshness,
            age,
            exchange_timestamp: observation.exchange_timestamp,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use apexes_core::{DepthUpdate, PriceLevel, Tick, TradeEvent};
    use chrono::{Duration as ChronoDuration, TimeZone};
    use rust_decimal_macros::dec;

    fn symbols() -> Vec<String> {
        vec!["BTCUSDT".into(), "ETHUSDT".into()]
    }

    fn trade(symbol: &str, timestamp: DateTime<Utc>) -> MarketEvent {
        MarketEvent::Trade(TradeEvent {
            symbol: symbol.into(),
            venue: Venue::Binance,
            price: dec!(65000),
            quantity: dec!(1),
            side: None,
            trade_id: None,
            timestamp,
        })
    }

    fn tick(symbol: &str, timestamp: DateTime<Utc>) -> MarketEvent {
        MarketEvent::Tick(Tick {
            symbol: symbol.into(),
            venue: Venue::Binance,
            bid_price: dec!(64999),
            bid_size: dec!(1),
            ask_price: dec!(65001),
            ask_size: dec!(1),
            timestamp,
        })
    }

    fn depth(symbol: &str, timestamp: DateTime<Utc>, invalidation: bool) -> MarketEvent {
        let mut update = DepthUpdate {
            source: None,
            asset_class: None,
            symbol: symbol.into(),
            venue: Venue::Binance,
            bids: vec![PriceLevel {
                price: dec!(99),
                quantity: dec!(1),
            }],
            asks: vec![PriceLevel {
                price: dec!(101),
                quantity: dec!(1),
            }],
            sequence: Some(1),
            source_range: None,
            is_snapshot: true,
            timestamp,
        };
        if invalidation {
            update.bids.clear();
            update.asks.clear();
            update.sequence = None;
            update.is_snapshot = true;
        }
        MarketEvent::Depth(update)
    }

    #[test]
    fn streams_start_waiting_and_are_isolated_by_symbol_and_kind() {
        let health = FeedHealth::new(&symbols());
        let now = Instant::now();
        for kind in [StreamKind::Trade, StreamKind::Tick, StreamKind::Depth] {
            assert_eq!(
                health.stream("BTCUSDT", kind, true, now).freshness,
                Freshness::Waiting
            );
            assert_eq!(
                health.stream("ETHUSDT", kind, true, now).freshness,
                Freshness::Waiting
            );
        }
    }

    #[test]
    fn trade_receipt_is_fresh_then_stale_at_its_local_age_boundary() {
        let mut health = FeedHealth::new(&symbols());
        let received = Instant::now();
        let exchange = Utc.timestamp_opt(1_700_000_000, 0).unwrap();
        health.observe(&trade("BTCUSDT", exchange), received);
        assert_eq!(
            health
                .stream(
                    "BTCUSDT",
                    StreamKind::Trade,
                    true,
                    received + TRADE_STALE_AFTER
                )
                .freshness,
            Freshness::Fresh
        );
        assert_eq!(
            health
                .stream(
                    "BTCUSDT",
                    StreamKind::Trade,
                    true,
                    received + TRADE_STALE_AFTER + Duration::from_millis(1)
                )
                .freshness,
            Freshness::Stale
        );
        assert_eq!(
            health
                .stream("ETHUSDT", StreamKind::Trade, true, received)
                .freshness,
            Freshness::Waiting
        );
    }

    #[test]
    fn exchange_clock_skew_does_not_make_a_recent_local_receipt_stale() {
        let mut health = FeedHealth::new(&symbols());
        let received = Instant::now();
        let exchange = Utc::now() - ChronoDuration::hours(3);
        health.observe(&trade("BTCUSDT", exchange), received);
        let status = health.stream(
            "BTCUSDT",
            StreamKind::Trade,
            true,
            received + Duration::from_secs(1),
        );
        assert_eq!(status.freshness, Freshness::Fresh);
        assert_eq!(status.exchange_timestamp, Some(exchange));
    }

    #[test]
    fn ticker_and_depth_use_their_own_freshness_windows() {
        let mut health = FeedHealth::new(&symbols());
        let received = Instant::now();
        let exchange = Utc::now();
        health.observe(&tick("BTCUSDT", exchange), received);
        health.observe(&depth("BTCUSDT", exchange, false), received);
        let at_boundary = received + TICK_STALE_AFTER;
        assert_eq!(
            health
                .stream("BTCUSDT", StreamKind::Tick, true, at_boundary)
                .freshness,
            Freshness::Fresh
        );
        assert_eq!(
            health
                .stream("BTCUSDT", StreamKind::Depth, true, at_boundary)
                .freshness,
            Freshness::Fresh
        );
        let after = at_boundary + Duration::from_nanos(1);
        assert_eq!(
            health
                .stream("BTCUSDT", StreamKind::Tick, true, after)
                .freshness,
            Freshness::Stale
        );
        assert_eq!(
            health
                .stream("BTCUSDT", StreamKind::Depth, true, after)
                .freshness,
            Freshness::Stale
        );
    }

    #[test]
    fn depth_invalidation_requires_a_new_depth_observation_only() {
        let mut health = FeedHealth::new(&symbols());
        let received = Instant::now();
        let exchange = Utc::now();
        health.observe(&trade("BTCUSDT", exchange), received);
        health.observe(&tick("BTCUSDT", exchange), received);
        health.observe(&depth("BTCUSDT", exchange, false), received);
        health.observe(
            &depth("BTCUSDT", exchange + ChronoDuration::seconds(1), true),
            received + Duration::from_secs(1),
        );
        let now = received + Duration::from_secs(2);
        assert_eq!(
            health
                .stream("BTCUSDT", StreamKind::Depth, true, now)
                .freshness,
            Freshness::Waiting
        );
        assert_eq!(
            health
                .stream("BTCUSDT", StreamKind::Trade, true, now)
                .freshness,
            Freshness::Fresh
        );
        assert_eq!(
            health
                .stream("BTCUSDT", StreamKind::Tick, true, now)
                .freshness,
            Freshness::Fresh
        );
    }

    #[test]
    fn a_new_connection_epoch_keeps_context_but_requires_new_events() {
        let mut health = FeedHealth::new(&symbols());
        let received = Instant::now();
        let exchange = Utc::now();
        health.observe(&trade("BTCUSDT", exchange), received);
        health.observe(&tick("BTCUSDT", exchange), received);
        health.observe(&depth("BTCUSDT", exchange, false), received);
        health.invalidate_connection_epoch();
        let now = received + Duration::from_secs(1);
        for kind in [StreamKind::Trade, StreamKind::Tick, StreamKind::Depth] {
            let status = health.stream("BTCUSDT", kind, true, now);
            assert_eq!(status.freshness, Freshness::Waiting);
            assert_eq!(status.exchange_timestamp, Some(exchange));
            assert_eq!(status.age, Some(Duration::from_secs(1)));
        }
    }

    #[test]
    fn disconnected_state_retains_last_receipt_age_for_diagnostics() {
        let mut health = FeedHealth::new(&symbols());
        let received = Instant::now();
        health.observe(&trade("BTCUSDT", Utc::now()), received);
        let status = health.stream(
            "BTCUSDT",
            StreamKind::Trade,
            false,
            received + Duration::from_secs(7),
        );
        assert_eq!(status.freshness, Freshness::Disconnected);
        assert_eq!(status.age, Some(Duration::from_secs(7)));
        assert!(status.label().contains("disconnected"));
    }

    #[test]
    fn unknown_symbols_and_other_venues_do_not_pollute_health() {
        let mut health = FeedHealth::new(&symbols());
        let received = Instant::now();
        health.observe(&trade("DOGEUSDT", Utc::now()), received);
        let mut other = match trade("BTCUSDT", Utc::now()) {
            MarketEvent::Trade(trade) => trade,
            _ => unreachable!(),
        };
        other.venue = Venue::Okx;
        health.observe(&MarketEvent::Trade(other), received);
        assert_eq!(
            health
                .stream("BTCUSDT", StreamKind::Trade, true, received)
                .freshness,
            Freshness::Waiting
        );
        assert_eq!(
            health
                .stream("DOGEUSDT", StreamKind::Trade, true, received)
                .freshness,
            Freshness::Waiting
        );
    }

    #[test]
    fn malformed_depth_does_not_refresh_the_depth_health_indicator() {
        let mut health = FeedHealth::new(&symbols());
        let received = Instant::now();
        let timestamp = Utc::now();
        health.observe(&depth("BTCUSDT", timestamp, false), received);
        let mut malformed = match depth("BTCUSDT", timestamp + ChronoDuration::seconds(1), false) {
            MarketEvent::Depth(update) => update,
            _ => unreachable!(),
        };
        malformed.bids[0].price = malformed.asks[0].price;
        health.observe(
            &MarketEvent::Depth(malformed),
            received + Duration::from_secs(1),
        );
        let status = health.stream(
            "BTCUSDT",
            StreamKind::Depth,
            true,
            received + Duration::from_secs(2),
        );
        assert_eq!(status.freshness, Freshness::Waiting);
        assert_eq!(status.age, Some(Duration::from_secs(1)));
    }

    #[test]
    fn a_valid_snapshot_recovers_depth_freshness_after_a_rejected_event() {
        let mut health = FeedHealth::new(&symbols());
        let received = Instant::now();
        let timestamp = Utc::now();
        let mut malformed = match depth("BTCUSDT", timestamp, false) {
            MarketEvent::Depth(update) => update,
            _ => unreachable!(),
        };
        malformed.bids[0].quantity = Decimal::from(-1);
        health.observe(&MarketEvent::Depth(malformed), received);
        assert_eq!(
            health
                .stream("BTCUSDT", StreamKind::Depth, true, received)
                .freshness,
            Freshness::Waiting
        );
        health.observe(
            &depth("BTCUSDT", timestamp + ChronoDuration::seconds(1), false),
            received + Duration::from_secs(1),
        );
        assert_eq!(
            health
                .stream(
                    "BTCUSDT",
                    StreamKind::Depth,
                    true,
                    received + Duration::from_secs(1)
                )
                .freshness,
            Freshness::Fresh
        );
    }

    #[test]
    fn invalid_source_range_does_not_refresh_depth_health() {
        let mut health = FeedHealth::new(&symbols());
        let received = Instant::now();
        let timestamp = Utc::now();
        let mut update = match depth("BTCUSDT", timestamp, false) {
            MarketEvent::Depth(update) => update,
            _ => unreachable!(),
        };
        update.is_snapshot = false;
        update.source_range = Some(apexes_core::DepthSourceRange {
            first: 4,
            last: 3,
            previous_final: Some(2),
        });
        health.observe(&MarketEvent::Depth(update), received);
        assert_eq!(
            health
                .stream("BTCUSDT", StreamKind::Depth, true, received)
                .freshness,
            Freshness::Waiting
        );
    }

    #[test]
    fn incremental_depth_sequence_must_advance_and_snapshot_starts_a_new_sequence() {
        let mut health = FeedHealth::new(&symbols());
        let received = Instant::now();
        let timestamp = Utc::now();
        health.observe(&depth("BTCUSDT", timestamp, false), received);
        let mut stale = match depth("BTCUSDT", timestamp + ChronoDuration::seconds(1), false) {
            MarketEvent::Depth(update) => update,
            _ => unreachable!(),
        };
        stale.is_snapshot = false;
        stale.sequence = Some(1);
        health.observe(
            &MarketEvent::Depth(stale),
            received + Duration::from_secs(1),
        );
        assert_eq!(
            health
                .stream(
                    "BTCUSDT",
                    StreamKind::Depth,
                    true,
                    received + Duration::from_secs(1)
                )
                .freshness,
            Freshness::Waiting
        );

        let mut replacement = match depth("BTCUSDT", timestamp + ChronoDuration::seconds(2), false)
        {
            MarketEvent::Depth(update) => update,
            _ => unreachable!(),
        };
        replacement.sequence = Some(7);
        health.observe(
            &MarketEvent::Depth(replacement),
            received + Duration::from_secs(2),
        );
        assert_eq!(
            health
                .stream(
                    "BTCUSDT",
                    StreamKind::Depth,
                    true,
                    received + Duration::from_secs(2)
                )
                .freshness,
            Freshness::Fresh
        );
    }

    #[test]
    fn depth_health_validator_rejects_each_malformed_level_shape() {
        let timestamp = Utc::now();
        let mut cases = Vec::new();

        let mut zero_price = match depth("BTCUSDT", timestamp, false) {
            MarketEvent::Depth(update) => update,
            _ => unreachable!(),
        };
        zero_price.bids[0].price = Decimal::ZERO;
        cases.push(("zero price", zero_price));

        let mut negative_price = match depth("BTCUSDT", timestamp, false) {
            MarketEvent::Depth(update) => update,
            _ => unreachable!(),
        };
        negative_price.asks[0].price = Decimal::from(-1);
        cases.push(("negative price", negative_price));

        let mut negative_quantity = match depth("BTCUSDT", timestamp, false) {
            MarketEvent::Depth(update) => update,
            _ => unreachable!(),
        };
        negative_quantity.bids[0].quantity = Decimal::from(-1);
        cases.push(("negative quantity", negative_quantity));

        let mut duplicate_price = match depth("BTCUSDT", timestamp, false) {
            MarketEvent::Depth(update) => update,
            _ => unreachable!(),
        };
        duplicate_price.bids.push(duplicate_price.bids[0]);
        cases.push(("duplicate side price", duplicate_price));

        let mut crossed = match depth("BTCUSDT", timestamp, false) {
            MarketEvent::Depth(update) => update,
            _ => unreachable!(),
        };
        crossed.is_snapshot = true;
        crossed.bids[0].price = crossed.asks[0].price;
        cases.push(("crossed snapshot", crossed));

        let mut oversized = match depth("BTCUSDT", timestamp, false) {
            MarketEvent::Depth(update) => update,
            _ => unreachable!(),
        };
        oversized.bids.resize(20_001, oversized.bids[0]);
        cases.push(("oversized event", oversized));

        for (name, update) in cases {
            assert!(
                !valid_depth_update(&update, true, Some(1)),
                "{name} must not qualify as fresh depth"
            );
        }
    }

    #[test]
    fn source_range_gap_does_not_refresh_depth_health() {
        let mut health = FeedHealth::new(&symbols());
        let received = Instant::now();
        let timestamp = Utc::now();
        health.observe(&depth("BTCUSDT", timestamp, false), received);
        let mut gap = match depth("BTCUSDT", timestamp + ChronoDuration::seconds(1), false) {
            MarketEvent::Depth(update) => update,
            _ => unreachable!(),
        };
        gap.is_snapshot = false;
        gap.sequence = Some(3);
        gap.source_range = Some(apexes_core::DepthSourceRange {
            first: 3,
            last: 3,
            previous_final: None,
        });
        health.observe(&MarketEvent::Depth(gap), received + Duration::from_secs(1));
        assert_eq!(
            health
                .stream(
                    "BTCUSDT",
                    StreamKind::Depth,
                    true,
                    received + Duration::from_secs(1)
                )
                .freshness,
            Freshness::Waiting
        );
    }

    #[test]
    fn incremental_depth_cannot_be_fresh_before_a_synchronized_snapshot() {
        let mut health = FeedHealth::new(&symbols());
        let received = Instant::now();
        let timestamp = Utc::now();
        let mut delta = match depth("BTCUSDT", timestamp, false) {
            MarketEvent::Depth(update) => update,
            _ => unreachable!(),
        };
        delta.is_snapshot = false;
        delta.source_range = Some(apexes_core::DepthSourceRange {
            first: 1,
            last: 1,
            previous_final: None,
        });
        health.observe(&MarketEvent::Depth(delta), received);
        assert_eq!(
            health
                .stream("BTCUSDT", StreamKind::Depth, true, received)
                .freshness,
            Freshness::Waiting
        );
    }

    #[test]
    fn reconnect_epoch_resets_depth_sequence_before_accepting_new_incrementals() {
        let mut health = FeedHealth::new(&symbols());
        let received = Instant::now();
        let timestamp = Utc::now();
        health.observe(&depth("BTCUSDT", timestamp, false), received);
        health.invalidate_connection_epoch();
        let mut replacement = match depth("BTCUSDT", timestamp + ChronoDuration::seconds(1), false)
        {
            MarketEvent::Depth(update) => update,
            _ => unreachable!(),
        };
        // A new connection epoch must establish a new snapshot before any
        // incremental sequence can qualify as fresh.
        replacement.sequence = Some(1);
        health.observe(
            &MarketEvent::Depth(replacement),
            received + Duration::from_secs(1),
        );
        assert_eq!(
            health
                .stream(
                    "BTCUSDT",
                    StreamKind::Depth,
                    true,
                    received + Duration::from_secs(1)
                )
                .freshness,
            Freshness::Fresh
        );
    }

    #[test]
    fn age_formatting_is_compact_across_units() {
        assert_eq!(format_age(Duration::from_millis(250)), "250ms");
        assert_eq!(format_age(Duration::from_secs(12)), "12s");
        assert_eq!(format_age(Duration::from_secs(125)), "2m 5s");
        assert_eq!(format_age(Duration::from_secs(3_725)), "1h 2m");
    }
}
