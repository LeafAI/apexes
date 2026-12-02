//! F01.03: reconstruct the latest validated book for new relay clients.
//! Upstream adapters validate exchange sequence ranges; a final update ID
//! alone is not enough to infer a missing Binance delta.
use apexes_core::{DepthUpdate, MarketEvent, PriceLevel, Venue};
use rust_decimal::Decimal;
use std::collections::{BTreeMap, HashMap};

// Counts bound retained allocation, not exact allocator bytes. Never silently
// truncate depth or evict an unrelated valid book to admit another.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CacheLimits {
    books: usize,
    levels_per_book: usize,
    total_levels: usize,
}

impl Default for CacheLimits {
    fn default() -> Self {
        Self {
            books: 128,
            levels_per_book: 20_000,
            total_levels: 200_000,
        }
    }
}

impl CacheLimits {
    /// Select smaller deployment budgets within the established safety ceilings.
    /// All values must be positive; one book must fit the aggregate budget.
    pub fn try_new(
        books: usize,
        levels_per_book: usize,
        total_levels: usize,
    ) -> Result<Self, &'static str> {
        let maximum = Self::default();
        if !(1..=maximum.books).contains(&books) {
            return Err("cache books must be in 1..=128");
        }
        if !(1..=maximum.levels_per_book).contains(&levels_per_book) {
            return Err("cache levels per book must be in 1..=20000");
        }
        if !(levels_per_book..=maximum.total_levels).contains(&total_levels) {
            return Err("cache total levels must fit one book and be at most 200000");
        }
        Ok(Self {
            books,
            levels_per_book,
            total_levels,
        })
    }

    pub fn books(self) -> usize {
        self.books
    }

    pub fn levels_per_book(self) -> usize {
        self.levels_per_book
    }

    pub fn total_levels(self) -> usize {
        self.total_levels
    }
}

const MAX_SYMBOL_BYTES: usize = 128;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CacheOutcome {
    Forward,
    Reject,
    Invalidate,
}

pub(crate) struct BookCache {
    books: HashMap<(Venue, String), Book>,
    limits: CacheLimits,
    levels: usize,
}

impl Default for BookCache {
    fn default() -> Self {
        Self::new(CacheLimits::default())
    }
}

struct Book {
    latest: DepthUpdate,
    bids: BTreeMap<Decimal, Decimal>,
    asks: BTreeMap<Decimal, Decimal>,
}

fn apply_levels(side: &mut BTreeMap<Decimal, Decimal>, levels: &[PriceLevel]) {
    for level in levels {
        if level.quantity.is_zero() {
            side.remove(&level.price);
        } else {
            side.insert(level.price, level.quantity);
        }
    }
}

// Keep only metadata alongside the maps: no second copy of the last event.
fn metadata(update: &DepthUpdate) -> DepthUpdate {
    DepthUpdate {
        symbol: update.symbol.clone(),
        venue: update.venue,
        bids: Vec::new(),
        asks: Vec::new(),
        sequence: update.sequence,
        source_range: update.source_range,
        is_snapshot: update.is_snapshot,
        timestamp: update.timestamp,
    }
}

pub(crate) fn invalidation(update: &DepthUpdate) -> DepthUpdate {
    DepthUpdate {
        sequence: None,
        source_range: None,
        is_snapshot: true,
        ..metadata(update)
    }
}

impl BookCache {
    pub(crate) fn new(limits: CacheLimits) -> Self {
        Self {
            books: HashMap::new(),
            limits,
            levels: 0,
        }
    }

    pub(crate) fn occupancy(&self) -> (usize, usize) {
        (self.books.len(), self.levels)
    }

    fn remove(&mut self, key: &(Venue, String)) {
        if let Some(book) = self.books.remove(key) {
            self.levels -= book.bids.len() + book.asks.len();
        }
    }

    /// Forward only when the cache and existing subscribers can share a
    /// consistent book. Capacity/invalid data on an established book must
    /// invalidate existing consumers rather than quietly drop a delta.
    pub(crate) fn apply(&mut self, update: &DepthUpdate) -> CacheOutcome {
        if update.symbol.is_empty() || update.symbol.len() > MAX_SYMBOL_BYTES {
            return CacheOutcome::Reject;
        }
        let key = (update.venue, update.symbol.clone());
        if update.is_invalidation() {
            self.remove(&key);
            return CacheOutcome::Forward;
        }
        let existing = self.books.get(&key);
        if !update.is_snapshot {
            let Some(book) = existing else {
                return CacheOutcome::Reject;
            };
            if let (Some(previous), Some(next)) = (book.latest.sequence, update.sequence)
                && next <= previous
            {
                return CacheOutcome::Reject;
            }
        }
        let had_book = existing.is_some();
        if !had_book && self.books.len() >= self.limits.books {
            return CacheOutcome::Reject;
        }
        let input_levels = update.bids.len().saturating_add(update.asks.len());
        let malformed = input_levels > self.limits.levels_per_book
            || update.validate_source_range().is_err()
            || update
                .bids
                .iter()
                .chain(&update.asks)
                .any(|level| level.price <= Decimal::ZERO || level.quantity < Decimal::ZERO);
        if malformed {
            self.remove(&key);
            return if had_book {
                CacheOutcome::Invalidate
            } else {
                CacheOutcome::Reject
            };
        }

        // Move the old book out and account for it before applying. On
        // overflow drop the entire candidate and emit an invalidation.
        let mut book = self.books.remove(&key).unwrap_or_else(|| Book {
            latest: metadata(update),
            bids: BTreeMap::new(),
            asks: BTreeMap::new(),
        });
        self.levels -= book.bids.len() + book.asks.len();
        if update.is_snapshot {
            book.bids.clear();
            book.asks.clear();
        }
        apply_levels(&mut book.bids, &update.bids);
        apply_levels(&mut book.asks, &update.asks);
        let count = book.bids.len() + book.asks.len();
        if count > self.limits.levels_per_book
            || count > self.limits.total_levels.saturating_sub(self.levels)
        {
            return if had_book {
                CacheOutcome::Invalidate
            } else {
                CacheOutcome::Reject
            };
        }
        book.latest = metadata(update);
        self.levels += count;
        self.books.insert(key, book);
        CacheOutcome::Forward
    }

    pub(crate) fn snapshots(&self) -> Vec<MarketEvent> {
        self.books
            .values()
            .map(|book| {
                let mut snapshot = book.latest.clone();
                snapshot.is_snapshot = true;
                // A synthesized snapshot is not the original delta.
                snapshot.source_range = None;
                snapshot.bids = book
                    .bids
                    .iter()
                    .rev()
                    .map(|(&price, &quantity)| PriceLevel { price, quantity })
                    .collect();
                snapshot.asks = book
                    .asks
                    .iter()
                    .map(|(&price, &quantity)| PriceLevel { price, quantity })
                    .collect();
                MarketEvent::Depth(snapshot)
            })
            .collect()
    }

    pub(crate) fn invalidate_all(&mut self) -> Vec<MarketEvent> {
        self.levels = 0;
        self.books
            .drain()
            .map(|(_, book)| MarketEvent::Depth(invalidation(&book.latest)))
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;
    fn depth(seq: u64, snapshot: bool, bids: Vec<PriceLevel>) -> DepthUpdate {
        DepthUpdate {
            symbol: "BTCUSDT".into(),
            venue: Venue::Binance,
            sequence: Some(seq),
            source_range: None,
            timestamp: chrono::Utc::now(),
            is_snapshot: snapshot,
            bids,
            asks: vec![PriceLevel {
                price: dec!(102),
                quantity: dec!(1),
            }],
        }
    }
    fn level(price: Decimal, quantity: Decimal) -> PriceLevel {
        PriceLevel { price, quantity }
    }

    fn accepted(cache: &mut BookCache, update: &DepthUpdate) -> bool {
        cache.apply(update) == CacheOutcome::Forward
    }

    #[test]
    fn snapshot_plus_delta_recovers_complete_book_and_discards_old_updates() {
        let mut cache = BookCache::default();
        assert!(!accepted(
            &mut cache,
            &depth(5, false, vec![level(dec!(100), dec!(1))])
        ));
        assert!(accepted(
            &mut cache,
            &depth(
                10,
                true,
                vec![level(dec!(100), dec!(1)), level(dec!(99), dec!(3))]
            )
        ));
        let mut update = depth(
            15,
            false,
            vec![level(dec!(100), dec!(0)), level(dec!(101), dec!(2))],
        );
        update.source_range = Some(apexes_core::DepthSourceRange {
            first: 11,
            last: 15,
            previous_final: None,
        });
        assert!(accepted(&mut cache, &update));
        assert!(!accepted(
            &mut cache,
            &depth(12, false, vec![level(dec!(100), dec!(9))])
        ));
        let snapshots = cache.snapshots();
        let MarketEvent::Depth(snapshot) = &snapshots[0] else {
            panic!("depth expected")
        };
        assert!(snapshot.is_snapshot);
        assert_eq!(snapshot.sequence, Some(15));
        assert_eq!(snapshot.source_range, None);
        assert_eq!(snapshot.timestamp, update.timestamp);
        assert_eq!(
            snapshot.bids,
            vec![level(dec!(101), dec!(2)), level(dec!(99), dec!(3))]
        );
        let mut invalidation = depth(16, true, vec![]);
        invalidation.asks.clear();
        invalidation.sequence = None;
        assert!(accepted(&mut cache, &invalidation));
        assert!(cache.snapshots().is_empty());
        assert!(!accepted(&mut cache, &update));
        assert!(accepted(
            &mut cache,
            &depth(20, true, vec![level(dec!(98), dec!(4))])
        ));
        assert_eq!(cache.snapshots().len(), 1);
    }

    #[test]
    fn deployment_budgets_preserve_defaults_and_refuse_invalid_values() {
        assert_eq!(
            CacheLimits::try_new(128, 20_000, 200_000),
            Ok(CacheLimits::default())
        );
        let limits = CacheLimits::try_new(2, 3, 5).unwrap();
        assert_eq!(
            (
                limits.books(),
                limits.levels_per_book(),
                limits.total_levels()
            ),
            (2, 3, 5)
        );
        for (books, per_book, total) in [
            (0, 1, 1),
            (129, 1, 1),
            (1, 0, 1),
            (1, 20_001, 20_001),
            (1, 2, 1),
            (1, 1, 0),
            (1, 1, 200_001),
            (usize::MAX, 1, 1),
        ] {
            assert!(CacheLimits::try_new(books, per_book, total).is_err());
        }
    }

    #[test]
    fn capacity_refusal_invalidates_only_affected_book_and_allows_snapshot_recovery() {
        let mut cache = BookCache::new(CacheLimits {
            books: 2,
            levels_per_book: 4,
            total_levels: 5,
        });
        let btc = depth(1, true, vec![level(dec!(100), dec!(1))]);
        let mut eth = btc.clone();
        eth.symbol = "ETHUSDT".into();
        let mut sol = btc.clone();
        sol.symbol = "SOLUSDT".into();
        assert_eq!(cache.apply(&btc), CacheOutcome::Forward);
        assert_eq!(cache.apply(&eth), CacheOutcome::Forward);
        assert_eq!(cache.occupancy(), (2, 4));
        assert_eq!(cache.apply(&sol), CacheOutcome::Reject);
        let delta = depth(
            2,
            false,
            vec![level(dec!(99), dec!(1)), level(dec!(98), dec!(1))],
        );
        assert_eq!(cache.apply(&delta), CacheOutcome::Invalidate);
        assert_eq!(cache.occupancy(), (1, 2));
        assert_eq!(cache.apply(&delta), CacheOutcome::Reject);
        assert_eq!(cache.apply(&sol), CacheOutcome::Forward);
        assert_eq!(cache.apply(&btc), CacheOutcome::Reject);
        assert_eq!(cache.apply(&invalidation(&sol)), CacheOutcome::Forward);
        assert_eq!(cache.apply(&btc), CacheOutcome::Forward);
        assert_eq!(cache.occupancy(), (2, 4));
        let oversized = depth(
            3,
            true,
            (1..=5).map(|p| level(Decimal::from(p), dec!(1))).collect(),
        );
        assert_eq!(cache.apply(&oversized), CacheOutcome::Invalidate);
        assert_eq!(cache.occupancy(), (1, 2));
        let remaining = cache.invalidate_all();
        assert_eq!(remaining.len(), 1);
        assert!(
            matches!(&remaining[0], MarketEvent::Depth(d) if d.symbol == "ETHUSDT" && d.is_invalidation())
        );
        assert_eq!(cache.occupancy(), (0, 0));
        assert!(cache.snapshots().is_empty());
        assert_eq!(cache.apply(&delta), CacheOutcome::Reject);
        assert_eq!(cache.apply(&btc), CacheOutcome::Forward);
    }

    #[test]
    fn invalid_depth_and_unbounded_symbol_are_refused() {
        let mut cache = BookCache::default();
        let base = depth(1, true, vec![level(dec!(100), dec!(1))]);
        assert_eq!(cache.apply(&base), CacheOutcome::Forward);
        let mut bad = depth(2, false, vec![level(dec!(99), dec!(-1))]);
        assert_eq!(cache.apply(&bad), CacheOutcome::Invalidate);
        assert!(cache.snapshots().is_empty());
        assert_eq!(cache.apply(&base), CacheOutcome::Forward);
        bad.symbol = "X".repeat(129);
        assert_eq!(cache.apply(&bad), CacheOutcome::Reject);
        assert_eq!(cache.occupancy(), (1, 2));
        let mut bad_range = depth(3, false, vec![level(dec!(99), dec!(1))]);
        bad_range.source_range = Some(apexes_core::DepthSourceRange {
            first: 2,
            last: 4,
            previous_final: None,
        });
        assert_eq!(cache.apply(&bad_range), CacheOutcome::Invalidate);
        assert_eq!(cache.occupancy(), (0, 0));
    }

    #[test]
    fn bounded_delta_churn_preserves_exact_occupancy() {
        let mut cache = BookCache::new(CacheLimits {
            books: 1,
            levels_per_book: 4096,
            total_levels: 4096,
        });
        let base = depth(
            1,
            true,
            (1..=4000)
                .map(|p| level(Decimal::from(p), dec!(1)))
                .collect(),
        );
        assert_eq!(cache.apply(&base), CacheOutcome::Forward);
        let start = std::time::Instant::now();
        for sequence in 2..=20_001 {
            let delta = depth(
                sequence,
                false,
                vec![level(Decimal::from(sequence % 4000 + 1), dec!(2))],
            );
            assert_eq!(cache.apply(&delta), CacheOutcome::Forward);
            assert_eq!(cache.occupancy(), (1, 4001));
        }
        let MarketEvent::Depth(snapshot) = &cache.snapshots()[0] else {
            panic!("expected depth");
        };
        assert_eq!(snapshot.sequence, Some(20_001));
        assert_eq!(snapshot.bids.len(), 4000);
        assert!(snapshot.bids.iter().all(|level| level.quantity == dec!(2)));
        eprintln!(
            "20,000 bounded updates and one snapshot: {:?}",
            start.elapsed()
        );
    }

    #[test]
    fn multi_book_churn_preserves_aggregate_budget_and_exact_snapshots() {
        let mut cache = BookCache::new(CacheLimits::try_new(8, 128, 1024).unwrap());
        let start = std::time::Instant::now();
        for book in 0..8 {
            let mut update = depth(
                1,
                true,
                (1..=127)
                    .map(|p| level(Decimal::from(p), dec!(1)))
                    .collect(),
            );
            update.symbol = format!("FIXTURE{book}");
            assert_eq!(cache.apply(&update), CacheOutcome::Forward);
            assert_eq!(cache.occupancy(), (book + 1, (book + 1) * 128));
        }
        for sequence in 2..=257u64 {
            for book in 0..8 {
                let mut update = depth(
                    sequence,
                    false,
                    vec![level(
                        Decimal::from((sequence - 2) % 127 + 1),
                        Decimal::from(sequence),
                    )],
                );
                update.symbol = format!("FIXTURE{book}");
                assert_eq!(cache.apply(&update), CacheOutcome::Forward);
                assert_eq!(cache.occupancy(), (8, 1024));
            }
        }
        let snapshots = cache.snapshots();
        assert_eq!(snapshots.len(), 8);
        for event in snapshots {
            let MarketEvent::Depth(snapshot) = event else {
                panic!("expected depth")
            };
            assert_eq!(snapshot.sequence, Some(257));
            assert_eq!(snapshot.bids.len(), 127);
            assert_eq!(snapshot.asks.len(), 1);
            for entry in snapshot.bids {
                let expected = (2..=257u64)
                    .rev()
                    .find(|seq| Decimal::from((seq - 2) % 127 + 1) == entry.price)
                    .unwrap();
                assert_eq!(entry.quantity, Decimal::from(expected));
            }
        }
        eprintln!(
            "2048 multi-book updates and eight snapshots: {:?}",
            start.elapsed()
        );
    }

    #[test]
    fn aggregate_pressure_preserves_unrelated_books_and_reclaims_capacity() {
        let mut cache = BookCache::new(CacheLimits::try_new(3, 4, 6).unwrap());
        for book in 0..3 {
            let mut update = depth(1, true, vec![level(dec!(100), dec!(1))]);
            update.symbol = format!("FIXTURE{book}");
            assert_eq!(cache.apply(&update), CacheOutcome::Forward);
        }
        let mut overflow = depth(2, false, vec![level(dec!(99), dec!(1))]);
        overflow.symbol = "FIXTURE0".into();
        assert_eq!(cache.apply(&overflow), CacheOutcome::Invalidate);
        assert_eq!(cache.occupancy(), (2, 4));
        assert_eq!(cache.apply(&overflow), CacheOutcome::Reject);
        for event in cache.snapshots() {
            assert!(
                matches!(event, MarketEvent::Depth(d) if d.symbol != "FIXTURE0" && d.sequence == Some(1))
            );
        }
        overflow.is_snapshot = true;
        assert_eq!(cache.apply(&overflow), CacheOutcome::Forward);
        assert_eq!(cache.occupancy(), (3, 6));
    }
}
