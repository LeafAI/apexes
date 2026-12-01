//! F01.03: reconstruct the latest validated book for new relay clients.
//! Upstream adapters validate exchange sequence ranges; a final update ID
//! alone is not enough to infer a missing Binance delta.
use apexes_core::{DepthUpdate, MarketEvent, PriceLevel, Venue};
use rust_decimal::Decimal;
use std::collections::{BTreeMap, HashMap};

// Counts bound retained allocation, not exact allocator bytes. Never silently
// truncate depth or evict an unrelated valid book to admit another.
#[derive(Debug, Clone, Copy)]
pub(crate) struct CacheLimits {
    pub(crate) books: usize,
    pub(crate) levels_per_book: usize,
    pub(crate) total_levels: usize,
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
            || update.bids.iter().chain(&update.asks).any(|level| {
                level.price <= Decimal::ZERO || level.quantity < Decimal::ZERO
            });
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
        assert!(!accepted(&mut cache, &depth(5, false, vec![level(dec!(100), dec!(1))])));
        assert!(accepted(&mut cache, &depth(
            10,
            true,
            vec![level(dec!(100), dec!(1)), level(dec!(99), dec!(3))]
        )));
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
        assert!(!accepted(&mut cache, &depth(12, false, vec![level(dec!(100), dec!(9))])));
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
        assert!(accepted(&mut cache, &depth(20, true, vec![level(dec!(98), dec!(4))])));
        assert_eq!(cache.snapshots().len(), 1);
    }
}
