//! Bounded live depth context cache with independent decision and wall clocks.
//! A tombstone prevents a delayed snapshot from reviving an invalidated chain.
use crate::depth_book_context::{LIVE_DEPTH_MAX_AGE_MS, valid_symbol};
use crate::{DepthBookObservation, LiveDepthBook};
use apexes_core::{AssetClass, MarketEvent, Venue};
use chrono::{DateTime, TimeDelta, Utc};
use std::collections::HashMap;

const MAX_SCOPES: usize = 32;
type Key = (Venue, String, Option<AssetClass>);

#[derive(Debug)]
struct Slot {
    book: LiveDepthBook,
    last_update: DateTime<Utc>,
    last_decision: DateTime<Utc>,
    active: bool,
}

impl Slot {
    fn revoke(&mut self, boundary: DateTime<Utc>) {
        self.book.clear();
        self.active = false;
        self.last_update = self.last_update.max(boundary);
    }
}

#[derive(Debug, Default)]
pub struct LiveDepthCache {
    slots: HashMap<Key, Slot>,
    wall_watermark: Option<DateTime<Utc>>,
    // If an untracked update cannot be remembered at capacity, fence new
    // scopes through that wall time. Existing slots need no eviction.
    new_scope_after: Option<DateTime<Utc>>,
}

fn fresh_at(observed: DateTime<Utc>, now: DateTime<Utc>) -> bool {
    observed <= now && now - observed <= TimeDelta::milliseconds(i64::from(LIVE_DEPTH_MAX_AGE_MS))
}

impl LiveDepthCache {
    pub fn observe(
        &mut self,
        event: &MarketEvent,
        decision: DateTime<Utc>,
        wall: DateTime<Utc>,
    ) -> Option<DepthBookObservation> {
        if let Some(previous) = self.wall_watermark
            && wall < previous
        {
            for slot in self.slots.values_mut() {
                slot.revoke(previous);
            }
            self.new_scope_after = Some(previous);
            return None;
        }
        self.wall_watermark = Some(wall);
        self.slots
            .retain(|_, slot| fresh_at(slot.last_update, wall));
        if decision > wall {
            // A future callback cannot consume or retain selected evidence.
            for ((venue, symbol, _), slot) in &mut self.slots {
                if *venue == event.venue() && symbol == event.symbol() {
                    slot.revoke(wall);
                }
            }
            self.new_scope_after = Some(wall);
            return None;
        }

        if let MarketEvent::Depth(update) = event {
            if update.venue != Venue::Binance
                || !valid_symbol(&update.symbol)
                || !matches!(
                    update.asset_class,
                    None | Some(AssetClass::Spot | AssetClass::Perpetual)
                )
            {
                return None;
            }
            let key = (update.venue, update.symbol.clone(), update.asset_class);
            let boundary = update.timestamp.min(wall);
            // An unscoped invalidation cannot be attributed to one product.
            // A scoped invalidation also revokes an ambiguous legacy book.
            if update.is_invalidation() {
                for ((venue, symbol, product), slot) in &mut self.slots {
                    if *venue == update.venue
                        && symbol == &update.symbol
                        && (update.asset_class.is_none()
                            || product.is_none()
                            || *product == update.asset_class)
                    {
                        slot.revoke(boundary);
                        slot.last_decision = slot.last_decision.max(decision);
                    }
                }
            }

            // A recent unscoped tombstone must fence newly admitted scoped
            // snapshots as well, even if that scope has never had a book.
            let legacy_fence = self
                .slots
                .get(&(update.venue, update.symbol.clone(), None))
                .filter(|slot| !slot.active)
                .map(|slot| slot.last_update);
            let legacy_conflict = update.asset_class.is_none()
                && self.slots.keys().any(|(venue, symbol, product)| {
                    *venue == update.venue && symbol == &update.symbol && product.is_some()
                });
            let is_new = !self.slots.contains_key(&key);
            if is_new {
                if self.slots.len() >= MAX_SCOPES {
                    self.new_scope_after = Some(wall);
                    return None;
                }
                if self
                    .new_scope_after
                    .is_some_and(|at| update.timestamp <= at)
                {
                    return None;
                }
            }
            let slot = self.slots.entry(key).or_insert_with(|| Slot {
                book: LiveDepthBook::default(),
                last_update: boundary,
                last_decision: decision,
                active: false,
            });
            if update.is_invalidation()
                || !fresh_at(update.timestamp, decision)
                || !fresh_at(update.timestamp, wall)
                || decision < slot.last_decision
                || legacy_conflict
                || (slot.active && update.is_snapshot && !slot.book.snapshot_advances(update))
                || (update.asset_class.is_some()
                    && legacy_fence.is_some_and(|at| update.timestamp <= at))
                || (!is_new
                    && (update.timestamp < slot.last_update
                        || ((!slot.active || update.is_snapshot)
                            && update.timestamp == slot.last_update)))
            {
                slot.revoke(boundary);
                slot.last_decision = slot.last_decision.max(decision);
                return None;
            }
            // A new delta or a delta following expiry/refusal cannot seed
            // a chain. Same timestamp advancing deltas remain admissible.
            if !slot.active && !update.is_snapshot {
                slot.revoke(boundary);
                slot.last_decision = slot.last_decision.max(decision);
                return None;
            }
            slot.last_update = update.timestamp;
            slot.last_decision = decision;
            let result = slot.book.observe_selected(event, decision);
            slot.active = result.is_some();
            if !slot.active {
                slot.book.clear();
            }
            return result;
        }

        // Product-less callbacks may not guess between recent scopes,
        // including tombstones. Tombstones expire on the wall clock, not
        // the callback clock, and their presence prevents stale fallback.
        let mut candidates = self
            .slots
            .iter_mut()
            .filter(|((venue, symbol, _), _)| *venue == event.venue() && symbol == event.symbol());
        let (_, slot) = candidates.next()?;
        if candidates.next().is_some() || !slot.active {
            return None;
        }
        if decision < slot.last_decision || !fresh_at(slot.last_update, decision) {
            slot.revoke(slot.last_update);
            return None;
        }
        slot.last_decision = decision;
        let result = slot.book.observe_selected(event, decision);
        if result.is_none() {
            slot.revoke(slot.last_update);
        }
        result
    }
}

#[cfg(test)]
mod tests;
