use crate::{DepthSequence, SimulatedDepthPolicy};
use apexes_core::{DepthUpdate, PriceLevel, Side};
use barter_data::books::{Level, OrderBook};
use barter_data::subscription::book::OrderBookEvent;
use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use std::collections::{HashMap, HashSet};

/// A locally-reconstructed order book for backtest replay, built by
/// feeding it a chronological sequence of `apexes_core::DepthUpdate`s.
///
/// Wraps `barter_data::books::OrderBook` (the same type used live by
/// `apexes-market-data`) to reuse its proven snapshot/diff merge
/// semantics rather than reimplementing them. `DepthUpdate` events with
/// `is_snapshot: false` carry delta-only levels (a level with `quantity:
/// Decimal::ZERO` means "remove this price level"), matching
/// `OrderBookSide::upsert`'s exact semantics.
#[derive(Debug, Default)]
pub struct ReplayOrderBook {
    inner: OrderBook,
    observed_at: Option<DateTime<Utc>>,
    sequence: Option<u64>,
    consumed_bids: HashMap<Decimal, Decimal>,
    consumed_asks: HashMap<Decimal, Decimal>,
    strict_watermark: Option<DateTime<Utc>>,
    strict_ready: bool,
    // Context-only guard: explicit non-Spot depth must not be projected as
    // a Spot estimate on a later tick. Legacy unscoped simulation remains
    // a model, not independent evidence of historical product identity.
    modeled_spot_compatible: bool,
    bid_queue_revision: u64,
    ask_queue_revision: u64,
}

impl ReplayOrderBook {
    pub fn new() -> Self {
        Self::default()
    }

    /// Applies a `DepthUpdate` to the local book: a full replace if
    /// `update.is_snapshot`, or an upsert-merge of delta levels otherwise.
    pub fn apply(&mut self, update: &DepthUpdate) {
        if self.observed_at.is_some_and(|at| {
            update.timestamp < at
                || (update.timestamp == at
                    && self.sequence.is_some()
                    && self.sequence == update.sequence)
        }) || (!update.is_snapshot
            && self
                .sequence
                .zip(update.sequence)
                .is_some_and(|(old, new)| new <= old))
        {
            return;
        }
        if update.is_snapshot || !update.bids.is_empty() {
            self.bid_queue_revision = self
                .bid_queue_revision
                .checked_add(1)
                .expect("queue revision exhausted");
        }
        if update.is_snapshot || !update.asks.is_empty() {
            self.ask_queue_revision = self
                .ask_queue_revision
                .checked_add(1)
                .expect("queue revision exhausted");
        }
        if update.is_snapshot {
            self.consumed_bids.clear();
            self.consumed_asks.clear();
        } else {
            for level in &update.bids {
                self.consumed_bids.remove(&level.price);
            }
            for level in &update.asks {
                self.consumed_asks.remove(&level.price);
            }
        }
        self.observed_at = Some(update.timestamp);
        self.sequence = update.sequence;
        let sequence = update.sequence.unwrap_or(0);
        let event = if update.is_snapshot {
            OrderBookEvent::Snapshot(OrderBook::new(
                sequence,
                Some(update.timestamp),
                update.bids.iter().map(price_level_to_barter_level),
                update.asks.iter().map(price_level_to_barter_level),
            ))
        } else {
            OrderBookEvent::Update(OrderBook::new(
                sequence,
                Some(update.timestamp),
                update.bids.iter().map(price_level_to_barter_level),
                update.asks.iter().map(price_level_to_barter_level),
            ))
        };
        self.inner.update(&event);
    }

    /// Strict replay source validation. Returns true when prior queue
    /// state must be discarded; only snapshots establish a new chain.
    pub(crate) fn apply_strict(
        &mut self,
        update: &DepthUpdate,
        policy: SimulatedDepthPolicy,
    ) -> bool {
        if self
            .strict_watermark
            .is_some_and(|at| update.timestamp < at)
        {
            return false;
        }
        let stale = self.strict_ready && !self.fresh_at(update.timestamp, policy);
        if stale {
            self.invalidate(update.timestamp);
        }
        let explicit_invalidation = update.is_invalidation();
        if explicit_invalidation {
            self.invalidate(update.timestamp);
            return true;
        }
        if self.strict_ready
            && ((self.sequence.is_some() && self.sequence == update.sequence)
                || (update.is_snapshot
                    && self.sequence.is_none()
                    && update.sequence.is_none()
                    && self.observed_at == Some(update.timestamp)))
        {
            return stale;
        }
        if !update.is_snapshot {
            if !self.strict_ready || policy.sequence == DepthSequence::SnapshotOnly {
                self.invalidate(update.timestamp);
                return true;
            }
            match (self.sequence, update.sequence) {
                (Some(old), Some(new)) if new < old => return false,
                (Some(old), Some(new))
                    if old.checked_add(1) == Some(new)
                        || (policy.sequence == DepthSequence::VerifiedRanges && new > old) => {}
                _ => {
                    self.invalidate(update.timestamp);
                    return true;
                }
            }
        }
        if !valid_levels(&update.bids)
            || !valid_levels(&update.asks)
            || (policy.sequence != DepthSequence::SnapshotOnly && update.sequence.is_none())
        {
            self.invalidate(update.timestamp);
            return true;
        }
        self.apply(update);
        let compatible = update
            .asset_class
            .is_none_or(|product| product == apexes_core::AssetClass::Spot);
        if update.is_snapshot {
            self.modeled_spot_compatible = compatible;
        } else {
            self.modeled_spot_compatible &= compatible;
        }
        self.strict_watermark = Some(update.timestamp);
        self.strict_ready = true;
        // Inspect raw depth, not the consumption overlay.
        let bid = self
            .inner
            .bids()
            .levels()
            .iter()
            .filter(|l| l.amount > Decimal::ZERO)
            .map(|l| l.price)
            .max();
        let ask = self
            .inner
            .asks()
            .levels()
            .iter()
            .filter(|l| l.amount > Decimal::ZERO)
            .map(|l| l.price)
            .min();
        if bid.zip(ask).is_some_and(|(b, a)| b >= a) {
            self.invalidate(update.timestamp);
            return true;
        }
        stale
    }

    /// Once the simulation clock passes the freshness deadline, late
    /// deltas cannot revive the old chain. A new snapshot is required.
    pub(crate) fn expire_at(&mut self, now: DateTime<Utc>, policy: SimulatedDepthPolicy) {
        if self.strict_ready
            && self
                .observed_at
                .is_some_and(|at| now - at > policy.max_age())
        {
            self.invalidate(now);
        }
    }

    fn invalidate(&mut self, at: DateTime<Utc>) {
        self.bid_queue_revision = self
            .bid_queue_revision
            .checked_add(1)
            .expect("queue revision exhausted");
        self.ask_queue_revision = self
            .ask_queue_revision
            .checked_add(1)
            .expect("queue revision exhausted");
        self.inner = OrderBook::default();
        self.observed_at = None;
        self.sequence = None;
        self.consumed_bids.clear();
        self.consumed_asks.clear();
        self.strict_ready = false;
        self.modeled_spot_compatible = false;
        self.strict_watermark = Some(at);
    }

    pub(crate) fn fresh_at(&self, now: DateTime<Utc>, policy: SimulatedDepthPolicy) -> bool {
        self.strict_ready
            && self
                .observed_at
                .is_some_and(|at| at <= now && now - at <= policy.max_age())
    }

    /// Read the exact same strict book and remaining liquidity used by
    /// execution, without consuming or modifying a price level.
    pub(crate) fn observation(
        &self,
        event: &apexes_core::MarketEvent,
        now: DateTime<Utc>,
        policy: SimulatedDepthPolicy,
    ) -> Option<apexes_strategy::BookObservation> {
        use apexes_strategy::{BookIntegrity, BookObservation, BookSource};
        if !self.fresh_at(now, policy) {
            return None;
        }
        let integrity = match policy.sequence {
            DepthSequence::SnapshotOnly => BookIntegrity::SnapshotOnly,
            DepthSequence::Contiguous => BookIntegrity::Contiguous,
            DepthSequence::VerifiedRanges => BookIntegrity::VerifiedRanges,
        };
        Some(BookObservation {
            symbol: event.symbol().to_owned(),
            venue: event.venue(),
            observed_at: self.observed_at?,
            decision_at: now,
            max_age_ms: policy.max_age_ms,
            integrity,
            source: BookSource::SimulatedRemainingDepth,
            sequence: self.sequence,
            best_bid: self
                .inner
                .bids()
                .levels()
                .iter()
                .filter_map(|l| available(l, &self.consumed_bids))
                .max_by_key(|l| l.price),
            best_ask: self
                .inner
                .asks()
                .levels()
                .iter()
                .filter_map(|l| available(l, &self.consumed_asks))
                .min_by_key(|l| l.price),
        })
    }

    /// Bound materialization without allocating the entire replay book.
    /// Refuse rather than truncate if either remaining side exceeds capacity.
    pub(crate) fn bounded_remaining_levels(&self) -> Option<(Vec<PriceLevel>, Vec<PriceLevel>)> {
        if !self.strict_ready || !self.modeled_spot_compatible {
            return None;
        }
        let limit = apexes_strategy::modeled_depth_cost::MAX_MODELED_DEPTH_LEVELS;
        let collect = |levels: &[Level], consumed: &HashMap<Decimal, Decimal>| {
            let selected: Vec<_> = levels
                .iter()
                .filter_map(|level| available(level, consumed))
                .take(limit + 1)
                .collect();
            (selected.len() <= limit).then_some(selected)
        };
        Some((
            collect(self.inner.bids().levels(), &self.consumed_bids)?,
            collect(self.inner.asks().levels(), &self.consumed_asks)?,
        ))
    }

    /// Current bids, sorted best (highest price) first.
    pub fn bids(&self) -> Vec<PriceLevel> {
        self.inner
            .bids()
            .levels()
            .iter()
            .filter_map(|l| available(l, &self.consumed_bids))
            .collect()
    }

    /// Current asks, sorted best (lowest price) first.
    pub fn asks(&self) -> Vec<PriceLevel> {
        self.inner
            .asks()
            .levels()
            .iter()
            .filter_map(|l| available(l, &self.consumed_asks))
            .collect()
    }

    pub fn is_causal_at(&self, now: DateTime<Utc>) -> bool {
        self.observed_at.is_some_and(|at| at <= now)
    }

    /// Local same-side book revision, not an exchange sequence. Only
    /// orders admitted against the same revision share estimated queue credit.
    pub(crate) fn queue_revision(&self, side: Side) -> u64 {
        match side {
            Side::Buy => self.bid_queue_revision,
            Side::Sell => self.ask_queue_revision,
        }
    }

    /// Consume from the opposite side without altering historical depth.
    pub fn consume(&mut self, side: Side, price: Decimal, quantity: Decimal) {
        let (consumed, revision) = match side {
            Side::Buy => (&mut self.consumed_asks, &mut self.ask_queue_revision),
            Side::Sell => (&mut self.consumed_bids, &mut self.bid_queue_revision),
        };
        if !quantity.is_zero() {
            *revision = revision.checked_add(1).expect("queue revision exhausted");
        }
        *consumed.entry(price).or_default() += quantity;
    }
}

fn valid_levels(levels: &[PriceLevel]) -> bool {
    let mut prices = HashSet::new();
    levels
        .iter()
        .all(|l| l.price > Decimal::ZERO && l.quantity >= Decimal::ZERO && prices.insert(l.price))
}

fn price_level_to_barter_level(level: &PriceLevel) -> Level {
    Level::new(level.price, level.quantity)
}

fn available(level: &Level, consumed: &HashMap<Decimal, Decimal>) -> Option<PriceLevel> {
    let quantity = level.amount - consumed.get(&level.price).copied().unwrap_or_default();
    (quantity > Decimal::ZERO && level.price > Decimal::ZERO).then_some(PriceLevel {
        price: level.price,
        quantity,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use apexes_core::Venue;
    use chrono::Utc;
    use rust_decimal_macros::dec;

    fn snapshot(bids: Vec<PriceLevel>, asks: Vec<PriceLevel>) -> DepthUpdate {
        DepthUpdate {
            source: None,
            asset_class: None,
            symbol: "BTCUSDT".to_string(),
            venue: Venue::Binance,
            bids,
            asks,
            sequence: Some(1),
            source_range: None,
            is_snapshot: true,
            timestamp: Utc::now(),
        }
    }

    fn diff(sequence: u64, bids: Vec<PriceLevel>, asks: Vec<PriceLevel>) -> DepthUpdate {
        DepthUpdate {
            source: None,
            asset_class: None,
            symbol: "BTCUSDT".to_string(),
            venue: Venue::Binance,
            bids,
            asks,
            sequence: Some(sequence),
            source_range: None,
            is_snapshot: false,
            timestamp: Utc::now(),
        }
    }

    fn strict_policy() -> SimulatedDepthPolicy {
        SimulatedDepthPolicy {
            max_age_ms: 1000,
            sequence: DepthSequence::Contiguous,
        }
    }

    #[test]
    fn observation_is_causal_read_only_and_reports_empty_sides_without_fabricating_prices() {
        use apexes_core::MarketEvent;
        use apexes_strategy::{BookIntegrity, BookSource};
        let policy = strict_policy();
        let mut book = ReplayOrderBook::new();
        let snap = snapshot(
            vec![PriceLevel {
                price: dec!(99),
                quantity: dec!(2),
            }],
            vec![
                PriceLevel {
                    price: dec!(101),
                    quantity: dec!(1),
                },
                PriceLevel {
                    price: dec!(102),
                    quantity: dec!(3),
                },
            ],
        );
        let at = snap.timestamp;
        let event = MarketEvent::Depth(snap.clone());
        assert!(book.observation(&event, at, policy).is_none());
        book.apply_strict(&snap, policy);
        assert!(
            book.observation(&event, at - chrono::TimeDelta::nanoseconds(1), policy)
                .is_none()
        );
        let first = book.observation(&event, at, policy).unwrap();
        assert_eq!(first.integrity, BookIntegrity::Contiguous);
        assert_eq!(first.source, BookSource::SimulatedRemainingDepth);
        assert_eq!(first.spread(), Some(dec!(2)));
        assert_eq!(first.best_ask.unwrap().quantity, dec!(1));
        assert_eq!(book.observation(&event, at, policy).unwrap(), first);
        book.consume(Side::Buy, dec!(101), dec!(1));
        let next = book
            .observation(&event, at + policy.max_age(), policy)
            .unwrap();
        assert_eq!(next.best_ask.unwrap().price, dec!(102));
        assert_eq!(next.spread(), Some(dec!(3)));
        assert_eq!(next.age_ms(), 1000);
        assert!(!first.matches_at(&event, next.decision_at));
        assert!(
            book.observation(
                &event,
                next.decision_at + chrono::TimeDelta::nanoseconds(1),
                policy
            )
            .is_none()
        );
        book.consume(Side::Buy, dec!(102), dec!(3));
        let empty = book.observation(&event, next.decision_at, policy).unwrap();
        assert!(empty.best_ask.is_none());
        assert!(empty.spread().is_none());
        assert_eq!(empty.best_bid.unwrap().quantity, dec!(2));
        assert_eq!(first.best_ask.unwrap().price, dec!(101));
    }

    #[test]
    fn strict_gap_requires_snapshot_and_delayed_updates_cannot_restore_depth() {
        let mut book = ReplayOrderBook::new();
        let policy = strict_policy();
        let mut snap = snapshot(
            vec![],
            vec![PriceLevel {
                price: dec!(101),
                quantity: dec!(3),
            }],
        );
        let at = snap.timestamp;
        let mut delta = diff(2, vec![], snap.asks.clone());
        delta.timestamp = at;
        assert!(book.apply_strict(&delta, policy));
        assert!(!book.fresh_at(at, policy));
        assert!(!book.apply_strict(&snap, policy));
        assert!(book.fresh_at(at, policy));
        book.consume(Side::Buy, dec!(101), dec!(2));
        delta.timestamp = at + chrono::Duration::milliseconds(100);
        delta.sequence = Some(1);
        assert!(!book.apply_strict(&delta, policy));
        assert_eq!(book.asks()[0].quantity, dec!(1));
        delta.sequence = Some(3);
        assert!(book.apply_strict(&delta, policy));
        assert!(!book.fresh_at(delta.timestamp, policy));
        assert!(book.asks().is_empty());
        delta.sequence = Some(2);
        assert!(book.apply_strict(&delta, policy));
        assert!(!book.fresh_at(delta.timestamp, policy));
        assert!(!book.apply_strict(&snap, policy));
        assert!(!book.fresh_at(delta.timestamp, policy));
        snap.timestamp = delta.timestamp + chrono::Duration::milliseconds(1);
        snap.sequence = Some(20);
        assert!(!book.apply_strict(&snap, policy));
        assert!(book.fresh_at(snap.timestamp, policy));
        assert_eq!(book.asks()[0].quantity, dec!(3));
        delta.sequence = Some(21);
        delta.timestamp = snap.timestamp + chrono::Duration::milliseconds(1001);
        assert!(book.apply_strict(&delta, policy));
        assert!(!book.fresh_at(delta.timestamp, policy));
    }

    #[test]
    fn strict_snapshot_only_rejects_deltas_and_explicit_invalidation() {
        let mut book = ReplayOrderBook::new();
        let policy = SimulatedDepthPolicy {
            sequence: DepthSequence::SnapshotOnly,
            ..strict_policy()
        };
        let mut snap = snapshot(
            vec![],
            vec![PriceLevel {
                price: dec!(101),
                quantity: dec!(3),
            }],
        );
        snap.sequence = None;
        let at = snap.timestamp;
        book.apply_strict(&snap, policy);
        book.consume(Side::Buy, dec!(101), dec!(1));
        book.apply_strict(&snap, policy);
        assert_eq!(book.asks()[0].quantity, dec!(2));
        let mut delta = diff(2, vec![], snap.asks.clone());
        delta.timestamp = at + chrono::Duration::milliseconds(1);
        assert!(book.apply_strict(&delta, policy));
        assert!(!book.fresh_at(delta.timestamp, policy));
        snap.timestamp = delta.timestamp;
        book.apply_strict(&snap, policy);
        assert!(book.fresh_at(snap.timestamp, policy));
        snap.asks.clear();
        assert!(book.apply_strict(&snap, policy));
        assert!(!book.fresh_at(snap.timestamp, policy));
    }

    #[test]
    fn strict_book_rejects_crossed_and_malformed_depth() {
        let mut book = ReplayOrderBook::new();
        let policy = strict_policy();
        let mut snap = snapshot(
            vec![PriceLevel {
                price: dec!(100),
                quantity: dec!(1),
            }],
            vec![PriceLevel {
                price: dec!(101),
                quantity: dec!(2),
            }],
        );
        book.apply_strict(&snap, policy);
        let mut delta = diff(
            2,
            vec![PriceLevel {
                price: dec!(102),
                quantity: dec!(1),
            }],
            vec![],
        );
        delta.timestamp = snap.timestamp + chrono::Duration::milliseconds(1);
        assert!(book.apply_strict(&delta, policy));
        assert!(!book.fresh_at(delta.timestamp, policy));
        snap.timestamp = delta.timestamp;
        snap.bids[0].quantity = dec!(-1);
        assert!(book.apply_strict(&snap, policy));
        assert!(!book.fresh_at(snap.timestamp, policy));
        snap.bids[0].quantity = dec!(1);
        snap.bids.push(snap.bids[0]);
        assert!(book.apply_strict(&snap, policy));
        snap.bids.pop();
        book.apply_strict(&snap, policy);
        assert!(book.fresh_at(snap.timestamp, policy));
        book.expire_at(
            snap.timestamp + chrono::Duration::milliseconds(1001),
            policy,
        );
        assert!(!book.fresh_at(
            snap.timestamp + chrono::Duration::milliseconds(1001),
            policy
        ));
        assert!(!book.apply_strict(&snap, policy));
        assert!(book.asks().is_empty());
    }

    #[test]
    fn snapshot_replaces_book_state() {
        let mut book = ReplayOrderBook::new();
        book.apply(&snapshot(
            vec![PriceLevel {
                price: dec!(100),
                quantity: dec!(1),
            }],
            vec![PriceLevel {
                price: dec!(101),
                quantity: dec!(2),
            }],
        ));

        assert_eq!(book.bids().len(), 1);
        assert_eq!(book.bids()[0].price, dec!(100));
        assert_eq!(book.asks()[0].price, dec!(101));
    }

    #[test]
    fn diff_upserts_a_new_level() {
        let mut book = ReplayOrderBook::new();
        book.apply(&snapshot(
            vec![PriceLevel {
                price: dec!(100),
                quantity: dec!(1),
            }],
            vec![PriceLevel {
                price: dec!(101),
                quantity: dec!(2),
            }],
        ));
        book.apply(&diff(
            2,
            vec![PriceLevel {
                price: dec!(99),
                quantity: dec!(3),
            }],
            vec![],
        ));

        let bids = book.bids();
        assert_eq!(bids.len(), 2);
        // Best bid (highest price) first.
        assert_eq!(bids[0].price, dec!(100));
        assert_eq!(bids[1].price, dec!(99));
    }

    #[test]
    fn diff_with_zero_quantity_removes_the_level() {
        let mut book = ReplayOrderBook::new();
        book.apply(&snapshot(
            vec![PriceLevel {
                price: dec!(100),
                quantity: dec!(1),
            }],
            vec![PriceLevel {
                price: dec!(101),
                quantity: dec!(2),
            }],
        ));
        book.apply(&diff(
            2,
            vec![PriceLevel {
                price: dec!(100),
                quantity: dec!(0),
            }],
            vec![],
        ));

        assert!(book.bids().is_empty());
    }

    #[test]
    fn diff_replaces_existing_level_quantity() {
        let mut book = ReplayOrderBook::new();
        book.apply(&snapshot(
            vec![PriceLevel {
                price: dec!(100),
                quantity: dec!(1),
            }],
            vec![],
        ));
        book.apply(&diff(
            2,
            vec![PriceLevel {
                price: dec!(100),
                quantity: dec!(5),
            }],
            vec![],
        ));

        let bids = book.bids();
        assert_eq!(bids.len(), 1);
        assert_eq!(bids[0].quantity, dec!(5));
    }

    #[test]
    fn bids_and_asks_are_sorted_best_first() {
        let mut book = ReplayOrderBook::new();
        book.apply(&snapshot(
            vec![
                PriceLevel {
                    price: dec!(99),
                    quantity: dec!(1),
                },
                PriceLevel {
                    price: dec!(100),
                    quantity: dec!(1),
                },
            ],
            vec![
                PriceLevel {
                    price: dec!(102),
                    quantity: dec!(1),
                },
                PriceLevel {
                    price: dec!(101),
                    quantity: dec!(1),
                },
            ],
        ));

        let bids = book.bids();
        let asks = book.asks();
        assert_eq!(bids[0].price, dec!(100)); // highest bid first
        assert_eq!(bids[1].price, dec!(99));
        assert_eq!(asks[0].price, dec!(101)); // lowest ask first
        assert_eq!(asks[1].price, dec!(102));
    }

    fn revisions(book: &ReplayOrderBook) -> (u64, u64) {
        (
            book.queue_revision(Side::Buy),
            book.queue_revision(Side::Sell),
        )
    }

    #[test]
    fn queue_revisions_track_accepted_side_updates_not_exchange_ids() {
        let mut book = ReplayOrderBook::new();
        let mut snap = snapshot(
            vec![PriceLevel {
                price: dec!(99),
                quantity: dec!(3),
            }],
            vec![PriceLevel {
                price: dec!(101),
                quantity: dec!(4),
            }],
        );
        snap.sequence = Some(100);
        let at = snap.timestamp;
        assert_eq!(revisions(&book), (0, 0));
        book.apply(&snap);
        assert_eq!(revisions(&book), (1, 1));
        book.apply(&snap);
        assert_eq!(revisions(&book), (1, 1));
        let mut update = diff(101, vec![], vec![]);
        update.timestamp = at + chrono::TimeDelta::milliseconds(1);
        book.apply(&update);
        assert_eq!(revisions(&book), (1, 1));
        update.sequence = Some(102);
        update.timestamp += chrono::TimeDelta::milliseconds(1);
        update.bids.push(PriceLevel {
            price: dec!(99),
            quantity: dec!(0),
        });
        book.apply(&update);
        assert_eq!(revisions(&book), (2, 1));
        assert!(book.bids().is_empty());
        update.sequence = Some(101);
        update.asks.push(PriceLevel {
            price: dec!(101),
            quantity: dec!(5),
        });
        book.apply(&update);
        assert_eq!(revisions(&book), (2, 1));
        snap.timestamp = at + chrono::TimeDelta::milliseconds(3);
        snap.sequence = Some(103);
        book.apply(&snap);
        assert_eq!(revisions(&book), (3, 2));
        assert_eq!(book.bids()[0].quantity, dec!(3));
    }

    #[test]
    fn only_consumed_side_changes_queue_revision() {
        let mut book = ReplayOrderBook::new();
        book.apply(&snapshot(
            vec![PriceLevel {
                price: dec!(99),
                quantity: dec!(3),
            }],
            vec![PriceLevel {
                price: dec!(101),
                quantity: dec!(4),
            }],
        ));
        book.consume(Side::Buy, dec!(101), dec!(2));
        assert_eq!(revisions(&book), (1, 2));
        assert_eq!(book.asks()[0].quantity, dec!(2));
        book.consume(Side::Sell, dec!(99), dec!(1));
        assert_eq!(revisions(&book), (2, 2));
        assert_eq!(book.bids()[0].quantity, dec!(2));
        book.consume(Side::Buy, dec!(101), Decimal::ZERO);
        assert_eq!(revisions(&book), (2, 2));
        let _ = book.bids();
        let _ = book.asks();
        assert_eq!(revisions(&book), (2, 2));
    }

    #[test]
    fn strict_invalidated_book_cannot_reuse_previous_revision() {
        let mut book = ReplayOrderBook::new();
        let policy = strict_policy();
        let mut snap = snapshot(
            vec![PriceLevel {
                price: dec!(99),
                quantity: dec!(3),
            }],
            vec![PriceLevel {
                price: dec!(101),
                quantity: dec!(4),
            }],
        );
        let at = snap.timestamp;
        assert!(!book.apply_strict(&snap, policy));
        assert_eq!(revisions(&book), (1, 1));
        let mut gap = diff(3, vec![], vec![]);
        gap.timestamp = at + chrono::TimeDelta::milliseconds(1);
        assert!(book.apply_strict(&gap, policy));
        assert_eq!(revisions(&book), (2, 2));
        assert!(!book.fresh_at(gap.timestamp, policy));
        snap.timestamp = at + chrono::TimeDelta::milliseconds(2);
        snap.sequence = Some(4);
        assert!(!book.apply_strict(&snap, policy));
        assert_eq!(revisions(&book), (3, 3));
        assert!(book.fresh_at(snap.timestamp, policy));
        book.expire_at(
            snap.timestamp + policy.max_age() + chrono::TimeDelta::nanoseconds(1),
            policy,
        );
        assert_eq!(revisions(&book), (4, 4));
    }
}
