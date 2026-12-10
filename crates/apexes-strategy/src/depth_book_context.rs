//! F04.03 — validated live synchronized depth for read-only strategy context.
//!
//! The live gateway supplies an aligned snapshot followed by native Binance
//! update ranges. This accumulator independently checks the sequence chain,
//! keeps a bounded local book, and drops the book on every ambiguity. It does
//! not authorize orders or claim that the exchange will execute at these levels.

use crate::depth_walk::{Walk, walk};
use apexes_core::{AssetClass, DepthSource, DepthUpdate, MarketEvent, PriceLevel, Side, Venue};
use chrono::{DateTime, TimeDelta, Utc};
use rust_decimal::Decimal;
use std::collections::BTreeMap;

pub const LIVE_DEPTH_MAX_AGE_MS: u32 = 1_000;
// The observation remains bounded to the nearest 1,000 known levels.
// Retain the entire advancing chain (the raw synchronizer uses the same
// 20,000-level hard limit), so a full 1,000-level snapshot can grow without
// losing continuity or silently forgetting deeper prices.
pub const LIVE_DEPTH_MAX_LEVELS: usize = 1_000;
pub(crate) const LIVE_DEPTH_MAX_RETAINED_LEVELS: usize = 20_000;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DepthBookIntegrity {
    /// An exchange snapshot with a base sequence, before any update is applied.
    SnapshotOnly,
    /// Barter's synchronized stream accepted strictly advancing updates.
    Contiguous,
    /// The snapshot plus every retained native update range was verified.
    VerifiedRanges,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DepthBookSource {
    /// The production Barter provider has already aligned and gap-checked the
    /// snapshot/update stream, but does not expose original U/u/pu ranges.
    BinanceBarterSynchronizedL2,
    /// An explicit raw capture retains original Binance update endpoints.
    BinanceNativeRangeL2,
}

/// Detached, bounded view of a synchronized live L2 book at one callback time.
#[derive(Debug, Clone, PartialEq)]
pub struct DepthBookObservation {
    pub asset_class: Option<AssetClass>,
    pub symbol: String,
    pub venue: Venue,
    pub observed_at: DateTime<Utc>,
    pub decision_at: DateTime<Utc>,
    pub max_age_ms: u32,
    pub sequence: u64,
    pub integrity: DepthBookIntegrity,
    pub source: DepthBookSource,
    /// Best-to-worst, highest price first.
    pub bids: Vec<PriceLevel>,
    /// Best-to-worst, lowest price first.
    pub asks: Vec<PriceLevel>,
}

fn source_matches_product(source: DepthBookSource, asset: Option<AssetClass>) -> bool {
    match source {
        DepthBookSource::BinanceBarterSynchronizedL2 => {
            matches!(asset, None | Some(AssetClass::Spot | AssetClass::Perpetual))
        }
        // Legacy unscoped range captures remain displayable, not eligible
        // for authenticated live cost estimates.
        DepthBookSource::BinanceNativeRangeL2 => matches!(asset, None | Some(AssetClass::Spot)),
    }
}

impl DepthBookObservation {
    pub fn matches_at(&self, event: &MarketEvent, now: DateTime<Utc>) -> bool {
        self.symbol == event.symbol()
            && self.venue == event.venue()
            && self.decision_at == now
            && !matches!(event, MarketEvent::Depth(update) if update.asset_class != self.asset_class
                || update.source.is_some_and(|source| !matches!((source, self.source),
                    (DepthSource::BinanceBarterFullBook, DepthBookSource::BinanceBarterSynchronizedL2)
                    | (DepthSource::BinanceNativeSpotRange, DepthBookSource::BinanceNativeRangeL2))))
            && self.is_fresh_and_valid()
    }

    /// Unscoped legacy books remain displayable for Spot only. Live cost
    /// estimates additionally require an explicit matching product.
    pub fn matches_instrument(&self, instrument: &apexes_core::Instrument) -> bool {
        self.symbol == instrument.symbol
            && self.venue == instrument.venue
            && match self.asset_class {
                Some(product) => product == instrument.asset_class,
                None => instrument.asset_class == AssetClass::Spot,
            }
    }

    pub fn age_ms(&self) -> i64 {
        (self.decision_at - self.observed_at).num_milliseconds()
    }

    pub fn is_fresh_and_valid(&self) -> bool {
        let integrity_matches_source = matches!(
            (self.source, self.integrity),
            (
                DepthBookSource::BinanceBarterSynchronizedL2,
                DepthBookIntegrity::SnapshotOnly | DepthBookIntegrity::Contiguous,
            ) | (
                DepthBookSource::BinanceNativeRangeL2,
                DepthBookIntegrity::SnapshotOnly | DepthBookIntegrity::VerifiedRanges,
            )
        );
        integrity_matches_source
            && self.max_age_ms == LIVE_DEPTH_MAX_AGE_MS
            && valid_symbol(&self.symbol)
            && self.venue == Venue::Binance
            && source_matches_product(self.source, self.asset_class)
            && self.sequence > 0
            && self.observed_at <= self.decision_at
            && self.decision_at - self.observed_at
                <= TimeDelta::milliseconds(i64::from(self.max_age_ms))
            && self.bids.len() <= LIVE_DEPTH_MAX_LEVELS
            && self.asks.len() <= LIVE_DEPTH_MAX_LEVELS
            && valid_levels(&self.bids, true, false)
            && valid_levels(&self.asks, false, false)
            && self
                .bids
                .first()
                .zip(self.asks.first())
                .is_some_and(|(bid, ask)| bid.price < ask.price)
    }

    pub fn best_bid(&self) -> Option<PriceLevel> {
        self.is_fresh_and_valid().then(|| self.bids[0])
    }

    pub fn best_ask(&self) -> Option<PriceLevel> {
        self.is_fresh_and_valid().then(|| self.asks[0])
    }

    /// Hypothetical VWAP slippage through the retained levels relative to the
    /// current midpoint. Returns None if the requested quantity exceeds the
    /// captured book; it never extrapolates beyond observed liquidity.
    pub fn estimate_walk_slippage_bps(&self, side: Side, quantity: Decimal) -> Option<Decimal> {
        Some(self.walk_inputs(side, quantity)?.slippage_bps)
    }

    /// Quote notional consumed by a hypothetical walk of the retained levels.
    pub fn estimate_walk_quote_notional(&self, side: Side, quantity: Decimal) -> Option<Decimal> {
        Some(self.walk_inputs(side, quantity)?.quote_notional)
    }

    pub(crate) fn walk_inputs(&self, side: Side, quantity: Decimal) -> Option<Walk> {
        if !self.is_fresh_and_valid() {
            return None;
        }
        walk(&self.bids, &self.asks, side, quantity)
    }
}

/// Stateful per-symbol accumulator. Any missing range, gap, malformed level,
/// stale event, reconnect invalidation or crossed result clears the book.
#[derive(Debug, Default)]
pub struct LiveDepthBook {
    symbol: Option<String>,
    asset_class: Option<AssetClass>,
    venue: Option<Venue>,
    sequence: Option<u64>,
    observed_at: Option<DateTime<Utc>>,
    integrity: Option<DepthBookIntegrity>,
    source: Option<DepthBookSource>,
    selected_source: Option<DepthSource>,
    bids: BTreeMap<Decimal, Decimal>,
    asks: BTreeMap<Decimal, Decimal>,
}

impl LiveDepthBook {
    /// Consume the production Barter stream. Barter aligns snapshots and
    /// gap-checks updates before publishing; this layer still requires strictly
    /// advancing sequence IDs and keeps that weaker provenance explicit.
    pub fn observe_barter(
        &mut self,
        event: &MarketEvent,
        now: DateTime<Utc>,
    ) -> Option<DepthBookObservation> {
        self.observe_from(event, now, DepthBookSource::BinanceBarterSynchronizedL2)
    }

    /// Consume a capture path that preserves original Binance U/u/pu ranges.
    pub fn observe_native_range(
        &mut self,
        event: &MarketEvent,
        now: DateTime<Utc>,
    ) -> Option<DepthBookObservation> {
        self.observe_from(event, now, DepthBookSource::BinanceNativeRangeL2)
    }

    /// Dispatch only the selected representation. Legacy events can be
    /// displayed as Barter-compatible, but not upgraded to a scoped live
    /// cost source merely by their product label.
    pub fn observe_selected(
        &mut self,
        event: &MarketEvent,
        now: DateTime<Utc>,
    ) -> Option<DepthBookObservation> {
        let source = match event {
            MarketEvent::Depth(update) => match update.source {
                Some(DepthSource::BinanceNativeSpotRange) => DepthBookSource::BinanceNativeRangeL2,
                Some(DepthSource::BinanceBarterFullBook) => {
                    DepthBookSource::BinanceBarterSynchronizedL2
                }
                None if update.asset_class.is_none() => {
                    DepthBookSource::BinanceBarterSynchronizedL2
                }
                None => {
                    self.clear();
                    return None;
                }
            },
            _ => self.source?,
        };
        self.observe_from(event, now, source)
    }

    fn observe_from(
        &mut self,
        event: &MarketEvent,
        now: DateTime<Utc>,
        source: DepthBookSource,
    ) -> Option<DepthBookObservation> {
        if let MarketEvent::Depth(update) = event
            && !self.apply_update(update, now, source)
        {
            return None;
        }
        self.observation(event.symbol(), event.venue(), now)
    }

    pub fn is_stale_at(&self, now: DateTime<Utc>) -> bool {
        self.observed_at.is_none_or(|observed| {
            observed > now
                || now - observed > TimeDelta::milliseconds(i64::from(LIVE_DEPTH_MAX_AGE_MS))
        })
    }

    pub fn clear(&mut self) {
        self.symbol = None;
        self.asset_class = None;
        self.venue = None;
        self.sequence = None;
        self.observed_at = None;
        self.integrity = None;
        self.source = None;
        self.selected_source = None;
        self.bids.clear();
        self.asks.clear();
    }

    fn apply_update(
        &mut self,
        update: &DepthUpdate,
        now: DateTime<Utc>,
        source: DepthBookSource,
    ) -> bool {
        if update.is_invalidation() {
            self.clear();
            return false;
        }
        if !valid_symbol(&update.symbol)
            || update.venue != Venue::Binance
            || !source_matches_product(source, update.asset_class)
            || update.timestamp > now
            || now - update.timestamp > TimeDelta::milliseconds(i64::from(LIVE_DEPTH_MAX_AGE_MS))
            || update.validate_live_source().is_err()
            || update.source.is_some_and(|selected| {
                !matches!(
                    (selected, source),
                    (
                        DepthSource::BinanceBarterFullBook,
                        DepthBookSource::BinanceBarterSynchronizedL2
                    ) | (
                        DepthSource::BinanceNativeSpotRange,
                        DepthBookSource::BinanceNativeRangeL2
                    )
                )
            })
        {
            self.clear();
            return false;
        }

        if update.is_snapshot {
            if update.sequence.is_none_or(|sequence| sequence == 0)
                || update.source_range.is_some()
                || !valid_levels(&update.bids, true, false)
                || !valid_levels(&update.asks, false, false)
            {
                self.clear();
                return false;
            }
            self.symbol = Some(update.symbol.clone());
            self.asset_class = update.asset_class;
            self.venue = Some(update.venue);
            self.sequence = update.sequence;
            self.observed_at = Some(update.timestamp);
            self.integrity = Some(DepthBookIntegrity::SnapshotOnly);
            self.source = Some(source);
            self.selected_source = update.source;
            self.bids = update
                .bids
                .iter()
                .map(|level| (level.price, level.quantity))
                .collect();
            self.asks = update
                .asks
                .iter()
                .map(|level| (level.price, level.quantity))
                .collect();
        } else if !self.apply_delta(update, source) {
            self.clear();
            return false;
        }

        if !self.valid_book() {
            self.clear();
            return false;
        }
        true
    }

    fn apply_delta(&mut self, update: &DepthUpdate, source: DepthBookSource) -> bool {
        let (Some(current), Some(next)) = (self.sequence, update.sequence) else {
            return false;
        };
        if self.symbol.as_deref() != Some(update.symbol.as_str())
            || self.venue != Some(update.venue)
            || self.asset_class != update.asset_class
            || self.source != Some(source)
            || self.selected_source != update.source
            || update.timestamp < self.observed_at.unwrap_or(update.timestamp)
            || next <= current
            || (update.bids.is_empty() && update.asks.is_empty())
            || !valid_levels_bounded(&update.bids, true, true, LIVE_DEPTH_MAX_RETAINED_LEVELS)
            || !valid_levels_bounded(&update.asks, false, true, LIVE_DEPTH_MAX_RETAINED_LEVELS)
        {
            return false;
        }

        let integrity = match source {
            DepthBookSource::BinanceBarterSynchronizedL2 => {
                // Barter publishes the fully materialized current book after
                // applying and gap-checking its internal deltas. Replace both
                // sides so removed levels cannot survive in this cache.
                if update.source_range.is_some()
                    || !valid_levels_bounded(
                        &update.bids,
                        true,
                        false,
                        LIVE_DEPTH_MAX_RETAINED_LEVELS,
                    )
                    || !valid_levels_bounded(
                        &update.asks,
                        false,
                        false,
                        LIVE_DEPTH_MAX_RETAINED_LEVELS,
                    )
                {
                    return false;
                }
                self.bids = update
                    .bids
                    .iter()
                    .map(|level| (level.price, level.quantity))
                    .collect();
                self.asks = update
                    .asks
                    .iter()
                    .map(|level| (level.price, level.quantity))
                    .collect();
                DepthBookIntegrity::Contiguous
            }
            DepthBookSource::BinanceNativeRangeL2 => {
                let (Some(range), Some(next_expected)) =
                    (update.source_range, current.checked_add(1))
                else {
                    return false;
                };
                if range.last != next
                    || range.first > next_expected
                    || range.last < next_expected
                    || range
                        .previous_final
                        .is_some_and(|previous| previous != current)
                {
                    return false;
                }
                if !valid_levels_bounded(&update.bids, true, true, LIVE_DEPTH_MAX_RETAINED_LEVELS)
                    || !valid_levels_bounded(
                        &update.asks,
                        false,
                        true,
                        LIVE_DEPTH_MAX_RETAINED_LEVELS,
                    )
                    || (update.bids.is_empty() && update.asks.is_empty())
                {
                    return false;
                }
                apply_levels(&mut self.bids, &update.bids);
                apply_levels(&mut self.asks, &update.asks);
                DepthBookIntegrity::VerifiedRanges
            }
        };
        // Native deltas can grow beyond the retained snapshot size. Dropping
        // distant levels would lose continuity once nearer levels disappear.
        if self.bids.len() > LIVE_DEPTH_MAX_RETAINED_LEVELS
            || self.asks.len() > LIVE_DEPTH_MAX_RETAINED_LEVELS
        {
            return false;
        }
        self.sequence = Some(next);
        self.observed_at = Some(update.timestamp);
        self.integrity = Some(integrity);
        true
    }

    fn observation(
        &self,
        symbol: &str,
        venue: Venue,
        now: DateTime<Utc>,
    ) -> Option<DepthBookObservation> {
        if self.symbol.as_deref() != Some(symbol) || self.venue != Some(venue) {
            return None;
        }
        let observation = DepthBookObservation {
            asset_class: self.asset_class,
            symbol: symbol.to_owned(),
            venue,
            observed_at: self.observed_at?,
            decision_at: now,
            max_age_ms: LIVE_DEPTH_MAX_AGE_MS,
            sequence: self.sequence?,
            integrity: self.integrity?,
            source: self.source?,
            bids: self
                .bids
                .iter()
                .rev()
                .take(LIVE_DEPTH_MAX_LEVELS)
                .map(|(price, quantity)| PriceLevel {
                    price: *price,
                    quantity: *quantity,
                })
                .collect(),
            asks: self
                .asks
                .iter()
                .take(LIVE_DEPTH_MAX_LEVELS)
                .map(|(price, quantity)| PriceLevel {
                    price: *price,
                    quantity: *quantity,
                })
                .collect(),
        };
        observation.is_fresh_and_valid().then_some(observation)
    }

    fn valid_book(&self) -> bool {
        let bids = self.bids.iter().next_back();
        let asks = self.asks.iter().next();
        bids.zip(asks)
            .is_some_and(|((bid, bid_qty), (ask, ask_qty))| {
                *bid > Decimal::ZERO
                    && *ask > *bid
                    && *bid_qty > Decimal::ZERO
                    && *ask_qty > Decimal::ZERO
            })
    }

    pub(crate) fn snapshot_advances(&self, update: &DepthUpdate) -> bool {
        self.selected_source != update.source
            || self
                .sequence
                .zip(update.sequence)
                .is_some_and(|(old, next)| next > old)
    }
}

fn apply_levels(book: &mut BTreeMap<Decimal, Decimal>, levels: &[PriceLevel]) {
    for level in levels {
        if level.quantity.is_zero() {
            book.remove(&level.price);
        } else {
            book.insert(level.price, level.quantity);
        }
    }
}

pub(crate) fn valid_symbol(symbol: &str) -> bool {
    !symbol.is_empty()
        && symbol.len() <= 128
        && symbol
            .bytes()
            .all(|byte| byte.is_ascii_uppercase() || byte.is_ascii_digit())
}

fn valid_levels(levels: &[PriceLevel], bids: bool, allow_zero: bool) -> bool {
    valid_levels_bounded(levels, bids, allow_zero, LIVE_DEPTH_MAX_LEVELS)
}

fn valid_levels_bounded(
    levels: &[PriceLevel],
    bids: bool,
    allow_zero: bool,
    max_levels: usize,
) -> bool {
    (allow_zero || !levels.is_empty())
        && levels.len() <= max_levels
        && levels.iter().all(|level| {
            level.price > Decimal::ZERO
                && if allow_zero {
                    level.quantity >= Decimal::ZERO
                } else {
                    level.quantity > Decimal::ZERO
                }
        })
        && levels.windows(2).all(|pair| {
            if bids {
                pair[0].price > pair[1].price
            } else {
                pair[0].price < pair[1].price
            }
        })
}

#[cfg(test)]
mod tests {
    use super::*;
    use apexes_core::{DepthSourceRange, Tick};
    use chrono::TimeDelta;
    use rust_decimal_macros::dec;

    fn at() -> DateTime<Utc> {
        DateTime::from_timestamp(1_800_000_000, 0).unwrap()
    }

    fn snapshot() -> DepthUpdate {
        DepthUpdate {
            source: None,
            asset_class: None,
            symbol: "BTCUSDT".into(),
            venue: Venue::Binance,
            bids: vec![
                PriceLevel {
                    price: dec!(100),
                    quantity: dec!(2),
                },
                PriceLevel {
                    price: dec!(99),
                    quantity: dec!(3),
                },
            ],
            asks: vec![
                PriceLevel {
                    price: dec!(101),
                    quantity: dec!(2),
                },
                PriceLevel {
                    price: dec!(102),
                    quantity: dec!(3),
                },
            ],
            sequence: Some(10),
            source_range: None,
            is_snapshot: true,
            timestamp: at(),
        }
    }

    #[test]
    fn selected_native_range_stays_native_through_non_depth_callbacks() {
        let mut book = LiveDepthBook::default();
        let mut first = snapshot();
        first.asset_class = Some(AssetClass::Spot);
        first.source = Some(DepthSource::BinanceNativeSpotRange);
        let now = at() + TimeDelta::milliseconds(11);
        let admitted = book
            .observe_selected(&MarketEvent::Depth(first), now)
            .unwrap();
        assert_eq!(admitted.source, DepthBookSource::BinanceNativeRangeL2);
        assert_eq!(admitted.integrity, DepthBookIntegrity::SnapshotOnly);
        let mut update = delta(11, 12, Some(10));
        update.asset_class = Some(AssetClass::Spot);
        update.source = Some(DepthSource::BinanceNativeSpotRange);
        let observed = book
            .observe_selected(&MarketEvent::Depth(update), now)
            .unwrap();
        assert_eq!(observed.integrity, DepthBookIntegrity::VerifiedRanges);
        assert_eq!(observed.bids[0].price, dec!(99));
        assert_eq!(observed.asks[0].quantity, dec!(4));
        let later = now + TimeDelta::milliseconds(20);
        let retained = book.observe_selected(&tick("BTCUSDT"), later).unwrap();
        assert_eq!(retained.observed_at, observed.observed_at);
        assert_eq!(retained.source, observed.source);
        assert_eq!(retained.sequence, 12);
        assert!(
            book.observe_selected(&tick("BTCUSDT"), now + TimeDelta::seconds(2))
                .is_none()
        );
    }

    #[test]
    fn explicit_source_cannot_be_guessed_or_switched_by_delta() {
        let mut book = LiveDepthBook::default();
        let mut first = snapshot();
        first.asset_class = Some(AssetClass::Spot);
        let now = at() + TimeDelta::milliseconds(11);
        assert!(
            book.observe_selected(&MarketEvent::Depth(first.clone()), now)
                .is_none()
        );
        first.source = Some(DepthSource::BinanceBarterFullBook);
        assert!(
            book.observe_selected(&MarketEvent::Depth(first.clone()), now)
                .is_some()
        );
        let mut update = delta(11, 12, Some(10));
        update.asset_class = Some(AssetClass::Spot);
        update.source = Some(DepthSource::BinanceNativeSpotRange);
        assert!(
            book.observe_selected(&MarketEvent::Depth(update.clone()), now)
                .is_none()
        );
        assert!(book.observe_selected(&tick("BTCUSDT"), now).is_none());
        assert!(
            book.observe_selected(&MarketEvent::Depth(update.clone()), now)
                .is_none()
        );
        first.source = Some(DepthSource::BinanceNativeSpotRange);
        assert!(
            book.observe_selected(&MarketEvent::Depth(first), now)
                .is_some()
        );
        update.source = None;
        assert!(
            book.observe_selected(&MarketEvent::Depth(update), now)
                .is_none()
        );
        assert!(book.observe_selected(&tick("BTCUSDT"), now).is_none());
    }

    #[test]
    fn source_tagged_native_perpetual_and_barter_range_refuse() {
        let mut book = LiveDepthBook::default();
        let mut first = snapshot();
        first.asset_class = Some(AssetClass::Perpetual);
        first.source = Some(DepthSource::BinanceNativeSpotRange);
        assert!(
            book.observe_selected(&MarketEvent::Depth(first.clone()), at())
                .is_none()
        );
        first.source = Some(DepthSource::BinanceBarterFullBook);
        assert!(
            book.observe_selected(&MarketEvent::Depth(first), at())
                .is_some()
        );
        let mut update = delta(11, 12, Some(10));
        update.asset_class = Some(AssetClass::Perpetual);
        update.source = Some(DepthSource::BinanceBarterFullBook);
        assert!(
            book.observe_selected(
                &MarketEvent::Depth(update),
                at() + TimeDelta::milliseconds(11)
            )
            .is_none()
        );
        assert!(book.observe_selected(&tick("BTCUSDT"), at()).is_none());
    }

    #[test]
    fn different_products_cannot_share_a_sequence_chain() {
        let mut book = LiveDepthBook::default();
        let now = at() + TimeDelta::milliseconds(11);
        let mut first = snapshot();
        first.asset_class = Some(AssetClass::Spot);
        assert!(
            book.observe_native_range(&MarketEvent::Depth(first.clone()), now)
                .is_some()
        );
        let mut wrong = delta(11, 12, Some(10));
        wrong.asset_class = Some(AssetClass::Perpetual);
        assert!(
            book.observe_native_range(&MarketEvent::Depth(wrong.clone()), now)
                .is_none()
        );
        assert!(
            book.observe_native_range(&MarketEvent::Depth(wrong.clone()), now)
                .is_none()
        );
        first.asset_class = Some(AssetClass::Perpetual);
        assert!(
            book.observe_native_range(&MarketEvent::Depth(first.clone()), now)
                .is_none()
        );
        let initial = book
            .observe_barter(&MarketEvent::Depth(first), now)
            .unwrap();
        assert_eq!(initial.asset_class, Some(AssetClass::Perpetual));
        assert_eq!(initial.source, DepthBookSource::BinanceBarterSynchronizedL2);
        wrong.asset_class = None;
        wrong.sequence = Some(13);
        wrong.source_range = Some(DepthSourceRange {
            first: 13,
            last: 13,
            previous_final: Some(12),
        });
        assert!(
            book.observe_barter(&MarketEvent::Depth(wrong), now)
                .is_none()
        );
    }

    fn delta(first: u64, last: u64, previous_final: Option<u64>) -> DepthUpdate {
        DepthUpdate {
            source: None,
            asset_class: None,
            symbol: "BTCUSDT".into(),
            venue: Venue::Binance,
            bids: vec![PriceLevel {
                price: dec!(100),
                quantity: dec!(0),
            }],
            asks: vec![PriceLevel {
                price: dec!(101),
                quantity: dec!(4),
            }],
            sequence: Some(last),
            source_range: Some(DepthSourceRange {
                first,
                last,
                previous_final,
            }),
            is_snapshot: false,
            timestamp: at() + TimeDelta::milliseconds(10),
        }
    }

    fn tick(symbol: &str) -> MarketEvent {
        MarketEvent::Tick(Tick {
            symbol: symbol.into(),
            venue: Venue::Binance,
            bid_price: dec!(100),
            bid_size: dec!(1),
            ask_price: dec!(101),
            ask_size: dec!(1),
            timestamp: at() + TimeDelta::milliseconds(20),
        })
    }

    #[test]
    fn snapshot_is_exposed_as_snapshot_only_and_keeps_all_levels() {
        let mut book = LiveDepthBook::default();
        let observation = book
            .observe_barter(
                &MarketEvent::Depth(snapshot()),
                at() + TimeDelta::milliseconds(1),
            )
            .unwrap();
        assert_eq!(observation.sequence, 10);
        assert_eq!(observation.integrity, DepthBookIntegrity::SnapshotOnly);
        assert_eq!(observation.bids.len(), 2);
        assert_eq!(observation.asks.len(), 2);
        assert!(observation.is_fresh_and_valid());
    }

    #[test]
    fn contiguous_native_range_updates_book_and_promotes_integrity() {
        let mut book = LiveDepthBook::default();
        book.observe_native_range(
            &MarketEvent::Depth(snapshot()),
            at() + TimeDelta::milliseconds(1),
        )
        .unwrap();
        let mut update = delta(11, 12, None);
        update.timestamp = at() + TimeDelta::milliseconds(10);
        let observation = book
            .observe_native_range(
                &MarketEvent::Depth(update),
                at() + TimeDelta::milliseconds(11),
            )
            .unwrap();
        assert_eq!(observation.sequence, 12);
        assert_eq!(observation.integrity, DepthBookIntegrity::VerifiedRanges);
        assert_eq!(observation.bids.len(), 1);
        assert_eq!(observation.asks[0].quantity, dec!(4));
    }

    #[test]
    fn barter_updates_are_labeled_contiguous_without_claiming_native_ranges() {
        let mut book = LiveDepthBook::default();
        book.observe_barter(
            &MarketEvent::Depth(snapshot()),
            at() + TimeDelta::milliseconds(1),
        )
        .unwrap();
        let update = DepthUpdate {
            source: None,
            asset_class: None,
            symbol: "BTCUSDT".into(),
            venue: Venue::Binance,
            bids: vec![PriceLevel {
                price: dec!(99),
                quantity: dec!(3),
            }],
            asks: vec![
                PriceLevel {
                    price: dec!(101),
                    quantity: dec!(2),
                },
                PriceLevel {
                    price: dec!(102),
                    quantity: dec!(3),
                },
            ],
            sequence: Some(12),
            source_range: None,
            is_snapshot: false,
            timestamp: at() + TimeDelta::milliseconds(10),
        };
        let observation = book
            .observe_barter(
                &MarketEvent::Depth(update),
                at() + TimeDelta::milliseconds(11),
            )
            .unwrap();
        assert_eq!(
            observation.source,
            DepthBookSource::BinanceBarterSynchronizedL2
        );
        assert_eq!(observation.integrity, DepthBookIntegrity::Contiguous);
        assert!(observation.is_fresh_and_valid());
    }

    #[test]
    fn native_range_accepts_one_sided_updates_and_zero_quantity_deletes() {
        let mut book = LiveDepthBook::default();
        book.observe_native_range(
            &MarketEvent::Depth(snapshot()),
            at() + TimeDelta::milliseconds(1),
        )
        .unwrap();
        let update = DepthUpdate {
            source: None,
            asset_class: None,
            symbol: "BTCUSDT".into(),
            venue: Venue::Binance,
            bids: vec![],
            asks: vec![PriceLevel {
                price: dec!(102),
                quantity: Decimal::ZERO,
            }],
            sequence: Some(11),
            source_range: Some(DepthSourceRange {
                first: 11,
                last: 11,
                previous_final: None,
            }),
            is_snapshot: false,
            timestamp: at() + TimeDelta::milliseconds(10),
        };
        let observation = book
            .observe_native_range(
                &MarketEvent::Depth(update),
                at() + TimeDelta::milliseconds(11),
            )
            .unwrap();
        assert_eq!(observation.sequence, 11);
        assert_eq!(observation.asks.len(), 1);
        assert_eq!(observation.asks[0].price, dec!(101));
    }

    #[test]
    fn depth_source_switch_requires_a_fresh_snapshot() {
        let mut book = LiveDepthBook::default();
        book.observe_barter(
            &MarketEvent::Depth(snapshot()),
            at() + TimeDelta::milliseconds(1),
        )
        .unwrap();
        let update = delta(11, 12, None);
        assert!(
            book.observe_native_range(
                &MarketEvent::Depth(update),
                at() + TimeDelta::milliseconds(11)
            )
            .is_none()
        );
        assert!(
            book.observe_barter(&tick("BTCUSDT"), at() + TimeDelta::milliseconds(20))
                .is_none()
        );
    }

    #[test]
    fn full_barter_updates_can_grow_and_publish_a_bounded_nearest_prefix() {
        let mut book = LiveDepthBook::default();
        let mut first = snapshot();
        first.asset_class = Some(AssetClass::Perpetual);
        first.source = Some(DepthSource::BinanceBarterFullBook);
        first.bids = (0..LIVE_DEPTH_MAX_LEVELS)
            .map(|i| PriceLevel {
                price: Decimal::from(30_000 - i),
                quantity: Decimal::ONE,
            })
            .collect();
        first.asks = vec![PriceLevel {
            price: dec!(40_000),
            quantity: Decimal::ONE,
        }];
        book.observe_selected(&MarketEvent::Depth(first.clone()), at())
            .unwrap();
        let mut next = first;
        next.is_snapshot = false;
        next.sequence = Some(11);
        next.timestamp = at() + TimeDelta::milliseconds(1);
        next.bids.insert(
            0,
            PriceLevel {
                price: dec!(35_000),
                quantity: Decimal::ONE,
            },
        );
        let observed = book
            .observe_selected(&MarketEvent::Depth(next.clone()), next.timestamp)
            .unwrap();
        assert_eq!(observed.integrity, DepthBookIntegrity::Contiguous);
        assert_eq!(observed.bids.len(), LIVE_DEPTH_MAX_LEVELS);
        assert_eq!(observed.bids[0].price, dec!(35_000));
        assert_eq!(book.bids.len(), LIVE_DEPTH_MAX_LEVELS + 1);
        next.bids = (0..=LIVE_DEPTH_MAX_RETAINED_LEVELS)
            .map(|i| PriceLevel {
                price: Decimal::from(30_000 - i),
                quantity: Decimal::ONE,
            })
            .collect();
        next.sequence = Some(12);
        next.timestamp += TimeDelta::milliseconds(1);
        assert!(
            book.observe_selected(&MarketEvent::Depth(next.clone()), next.timestamp)
                .is_none()
        );
        assert!(book.bids.is_empty());
    }

    #[test]
    fn snapshots_over_the_level_bound_are_refused() {
        let mut oversized = snapshot();
        oversized.bids = (0..=LIVE_DEPTH_MAX_LEVELS)
            .map(|index| PriceLevel {
                price: Decimal::from(2_000 - index as i64),
                quantity: Decimal::ONE,
            })
            .collect();
        oversized.asks = vec![PriceLevel {
            price: dec!(3_000),
            quantity: Decimal::ONE,
        }];
        let mut book = LiveDepthBook::default();
        assert!(
            book.observe_barter(
                &MarketEvent::Depth(oversized),
                at() + TimeDelta::milliseconds(1)
            )
            .is_none()
        );
    }

    #[test]
    fn futures_previous_final_must_match_the_prior_sequence() {
        let mut book = LiveDepthBook::default();
        book.observe_native_range(
            &MarketEvent::Depth(snapshot()),
            at() + TimeDelta::milliseconds(1),
        )
        .unwrap();
        let mut update = delta(11, 12, Some(10));
        update.timestamp = at() + TimeDelta::milliseconds(10);
        assert!(
            book.observe_native_range(
                &MarketEvent::Depth(update),
                at() + TimeDelta::milliseconds(11)
            )
            .is_some()
        );

        let mut wrong = delta(13, 14, Some(12));
        wrong.timestamp = at() + TimeDelta::milliseconds(12);
        wrong.source_range.as_mut().unwrap().previous_final = Some(11);
        assert!(
            book.observe_native_range(
                &MarketEvent::Depth(wrong),
                at() + TimeDelta::milliseconds(13)
            )
            .is_none()
        );
        assert!(
            book.observe_barter(&tick("BTCUSDT"), at() + TimeDelta::milliseconds(20))
                .is_none()
        );
    }

    #[test]
    fn range_gap_missing_range_and_wrong_symbol_all_clear_the_book() {
        for mut update in [
            delta(12, 13, None),
            delta(11, 12, None),
            delta(11, 12, Some(9)),
        ] {
            let mut book = LiveDepthBook::default();
            book.observe_native_range(
                &MarketEvent::Depth(snapshot()),
                at() + TimeDelta::milliseconds(1),
            )
            .unwrap();
            if update.source_range.is_some() && update.source_range.unwrap().first == 11 {
                update.source_range = None;
            }
            update.timestamp = at() + TimeDelta::milliseconds(10);
            assert!(
                book.observe_native_range(
                    &MarketEvent::Depth(update),
                    at() + TimeDelta::milliseconds(11)
                )
                .is_none()
            );
            assert!(
                book.observe_barter(&tick("BTCUSDT"), at() + TimeDelta::milliseconds(20))
                    .is_none()
            );
        }

        let mut book = LiveDepthBook::default();
        book.observe_native_range(
            &MarketEvent::Depth(snapshot()),
            at() + TimeDelta::milliseconds(1),
        )
        .unwrap();
        let mut wrong_symbol = delta(11, 12, None);
        wrong_symbol.symbol = "ETHUSDT".into();
        wrong_symbol.timestamp = at() + TimeDelta::milliseconds(10);
        assert!(
            book.observe_native_range(
                &MarketEvent::Depth(wrong_symbol),
                at() + TimeDelta::milliseconds(11)
            )
            .is_none()
        );
    }

    #[test]
    fn malformed_or_crossed_snapshot_and_reconnect_invalidation_clear_state() {
        let mut crossed = snapshot();
        crossed.asks[0].price = dec!(99);
        let mut book = LiveDepthBook::default();
        assert!(
            book.observe_barter(
                &MarketEvent::Depth(crossed),
                at() + TimeDelta::milliseconds(1)
            )
            .is_none()
        );

        let mut book = LiveDepthBook::default();
        book.observe_barter(
            &MarketEvent::Depth(snapshot()),
            at() + TimeDelta::milliseconds(1),
        )
        .unwrap();
        let invalidation = DepthUpdate {
            source: None,
            asset_class: None,
            symbol: "BTCUSDT".into(),
            venue: Venue::Binance,
            bids: vec![],
            asks: vec![],
            sequence: None,
            source_range: None,
            is_snapshot: true,
            timestamp: at() + TimeDelta::milliseconds(2),
        };
        assert!(
            book.observe_barter(
                &MarketEvent::Depth(invalidation),
                at() + TimeDelta::milliseconds(3)
            )
            .is_none()
        );
        assert!(
            book.observe_barter(&tick("BTCUSDT"), at() + TimeDelta::milliseconds(20))
                .is_none()
        );
    }

    #[test]
    fn stale_future_and_non_monotonic_updates_are_not_exposed() {
        let mut book = LiveDepthBook::default();
        let mut future = snapshot();
        future.timestamp = at() + TimeDelta::milliseconds(5);
        assert!(
            book.observe_barter(
                &MarketEvent::Depth(future),
                at() + TimeDelta::milliseconds(1)
            )
            .is_none()
        );

        let mut book = LiveDepthBook::default();
        book.observe_barter(
            &MarketEvent::Depth(snapshot()),
            at() + TimeDelta::milliseconds(1),
        )
        .unwrap();
        let older = DepthUpdate {
            source: None,
            asset_class: None,
            symbol: "BTCUSDT".into(),
            venue: Venue::Binance,
            bids: vec![PriceLevel {
                price: dec!(99),
                quantity: dec!(3),
            }],
            asks: vec![PriceLevel {
                price: dec!(101),
                quantity: dec!(2),
            }],
            sequence: Some(11),
            source_range: None,
            is_snapshot: false,
            timestamp: at() - TimeDelta::milliseconds(1),
        };
        assert!(
            book.observe_barter(
                &MarketEvent::Depth(older),
                at() + TimeDelta::milliseconds(2)
            )
            .is_none()
        );

        let mut book = LiveDepthBook::default();
        book.observe_barter(
            &MarketEvent::Depth(snapshot()),
            at() + TimeDelta::milliseconds(1),
        )
        .unwrap();
        assert!(
            book.observe_barter(&tick("BTCUSDT"), at() + TimeDelta::milliseconds(1_002))
                .is_none()
        );
    }

    #[test]
    fn depth_walk_estimates_multi_level_vwap_and_refuses_insufficient_liquidity() {
        let mut book = LiveDepthBook::default();
        book.observe_barter(
            &MarketEvent::Depth(snapshot()),
            at() + TimeDelta::milliseconds(1),
        )
        .unwrap();
        let observation = book
            .observe_barter(&tick("BTCUSDT"), at() + TimeDelta::milliseconds(20))
            .unwrap();
        assert_eq!(
            observation.estimate_walk_quote_notional(Side::Buy, dec!(3)),
            Some(dec!(304))
        );
        assert_eq!(
            observation.estimate_walk_quote_notional(Side::Sell, dec!(3)),
            Some(dec!(299))
        );
        assert!(
            observation
                .estimate_walk_slippage_bps(Side::Buy, dec!(3))
                .is_some_and(|bps| bps > Decimal::ZERO)
        );
        assert!(
            observation
                .estimate_walk_slippage_bps(Side::Sell, dec!(3))
                .is_some_and(|bps| bps > Decimal::ZERO)
        );
        assert!(
            observation
                .estimate_walk_quote_notional(Side::Buy, dec!(6))
                .is_none()
        );
    }

    #[test]
    fn observation_is_scoped_to_the_exact_callback_and_source_time() {
        let mut book = LiveDepthBook::default();
        book.observe_barter(
            &MarketEvent::Depth(snapshot()),
            at() + TimeDelta::milliseconds(1),
        )
        .unwrap();
        let event = tick("BTCUSDT");
        let observation = book
            .observe_barter(&event, at() + TimeDelta::milliseconds(20))
            .unwrap();
        assert!(observation.matches_at(&event, at() + TimeDelta::milliseconds(20)));
        assert!(!observation.matches_at(&event, at() + TimeDelta::milliseconds(21)));
        assert!(
            book.observe_barter(&tick("ETHUSDT"), at() + TimeDelta::milliseconds(20))
                .is_none()
        );
    }
}

#[cfg(test)]
mod exact_walk_tests;
