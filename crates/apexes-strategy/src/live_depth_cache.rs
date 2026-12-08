//! Bounded live depth context cache with independent decision and wall clocks.
//! A tombstone prevents a delayed snapshot from reviving an invalidated chain.
use crate::depth_book_context::{LIVE_DEPTH_MAX_AGE_MS, valid_symbol};
use crate::{DepthBookObservation, LiveDepthBook};
use apexes_core::{AssetClass, MarketEvent, Venue};
use chrono::{DateTime, TimeDelta, Utc};
use std::collections::HashMap;
use std::time::Instant;

const MAX_SCOPES: usize = 32;
type Key = (Venue, String, Option<AssetClass>);

#[derive(Debug)]
struct Slot {
    book: LiveDepthBook,
    last_update: DateTime<Utc>,
    last_decision: DateTime<Utc>,
    // Receipt time is distinct from the source timestamp. Retain product
    // identity even when the rejected or delayed source data is already old.
    last_seen: DateTime<Utc>,
    // A distinct scope could not be retained. Preserve only the ambiguity,
    // not its book or an unbounded set of untracked symbol identities.
    untracked_at: Option<DateTime<Utc>>,
    // Retirement on explicit product discovery is not a source invalidation.
    retired_legacy: bool,
    active: bool,
}

impl Slot {
    fn clear_book(&mut self) {
        self.book.clear();
        self.active = false;
    }

    fn revoke(&mut self, boundary: DateTime<Utc>, wall: DateTime<Utc>) {
        self.clear_book();
        self.last_update = self.last_update.max(boundary);
        self.last_seen = self.last_seen.max(wall);
        self.retired_legacy = false;
    }

    fn ambiguous_at(&self, wall: DateTime<Utc>) -> bool {
        self.untracked_at.is_some_and(|at| fresh_at(at, wall))
    }

    fn retain_at(&mut self, wall: DateTime<Utc>, effective: DateTime<Utc>) -> bool {
        if !fresh_at(self.last_update, effective) {
            self.clear_book();
        }
        fresh_at(self.last_seen, wall) || self.ambiguous_at(wall)
    }
}

#[derive(Debug, Default)]
pub struct LiveDepthCache {
    slots: HashMap<Key, Slot>,
    wall_watermark: Option<DateTime<Utc>>,
    mono_watermark: Option<Instant>,
    effective_wall: Option<DateTime<Utc>>,
    recovery_after: Option<DateTime<Utc>>,
    // If an untracked update cannot be remembered at capacity, fence new
    // scopes through that wall time. Existing slots need no eviction.
    new_scope_after: Option<DateTime<Utc>>,
    new_scope_fence_seen: Option<DateTime<Utc>>,
}

fn fresh_at(observed: DateTime<Utc>, now: DateTime<Utc>) -> bool {
    observed <= now && now - observed <= TimeDelta::milliseconds(i64::from(LIVE_DEPTH_MAX_AGE_MS))
}

impl LiveDepthCache {
    fn fence_untracked(&mut self, key: &Key, wall: DateTime<Utc>) {
        for ((venue, symbol, product), slot) in &mut self.slots {
            if *venue == key.0 && symbol == &key.1 && *product != key.2 {
                slot.untracked_at = Some(wall);
            }
        }
    }

    pub fn observe(
        &mut self,
        event: &MarketEvent,
        decision: DateTime<Utc>,
        wall: DateTime<Utc>,
    ) -> Option<DepthBookObservation> {
        let mono = self.mono_watermark.unwrap_or_else(Instant::now);
        self.observe_with_clocks(event, decision, wall, mono)
    }

    /// Live callers sample both clocks under the cache lock. Controlled
    /// replay callers may use the wall-only entry point above.
    pub fn observe_with_clocks(
        &mut self,
        event: &MarketEvent,
        decision: DateTime<Utc>,
        wall: DateTime<Utc>,
        mono: Instant,
    ) -> Option<DepthBookObservation> {
        if self.wall_watermark.is_some_and(|previous| wall < previous)
            || self.mono_watermark.is_some_and(|previous| mono < previous)
        {
            let boundary = self.effective_wall.or(self.wall_watermark)?;
            let receipt = self.wall_watermark?;
            for slot in self.slots.values_mut() {
                slot.revoke(boundary, receipt);
            }
            self.recovery_after = Some(boundary);
            self.new_scope_fence_seen = Some(receipt);
            self.new_scope_after = Some(
                self.new_scope_after
                    .map_or(boundary, |prior| prior.max(boundary)),
            );
            return None;
        }
        // Project elapsed time from the previous conservative watermark,
        // not from the latest frame: a stalled wall clock cannot reset
        // source age when a new delta or snapshot arrives.
        let effective = match (self.effective_wall, self.mono_watermark) {
            (Some(previous), Some(start)) => {
                let projected = mono
                    .checked_duration_since(start)
                    .and_then(|elapsed| TimeDelta::from_std(elapsed).ok())
                    .and_then(|elapsed| previous.checked_add_signed(elapsed));
                let Some(projected) = projected else {
                    for slot in self.slots.values_mut() {
                        slot.revoke(previous, wall);
                    }
                    self.recovery_after = Some(previous);
                    return None;
                };
                wall.max(projected)
            }
            _ => wall,
        };
        self.wall_watermark = Some(wall);
        self.mono_watermark = Some(mono);
        self.effective_wall = Some(effective);
        // Elapsed expiry drops levels, but the wall-based receipt horizon
        // preserves product ambiguity and timestamp tombstones.
        self.slots.retain(|_, slot| slot.retain_at(wall, effective));
        if decision > wall {
            // A future callback cannot consume or retain selected evidence.
            for ((venue, symbol, _), slot) in &mut self.slots {
                if *venue == event.venue() && symbol == event.symbol() {
                    slot.revoke(wall, wall);
                }
            }
            self.new_scope_fence_seen = Some(wall);
            self.new_scope_after = Some(
                self.new_scope_after
                    .map_or(effective, |prior| prior.max(effective)),
            );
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
                        slot.revoke(boundary, wall);
                        slot.last_decision = slot.last_decision.max(decision);
                    }
                }
            }

            // A recent unscoped tombstone must fence newly admitted scoped
            // snapshots as well, even if that scope has never had a book.
            let legacy_fence = self
                .slots
                .get(&(update.venue, update.symbol.clone(), None))
                .filter(|slot| !slot.active && !slot.retired_legacy)
                .map(|slot| slot.last_update);
            // Once explicit product evidence appears, the legacy chain
            // cannot be selected again just because the scoped book expires.
            // Compute the *prior* tombstone above: the transition itself
            // must not reject the first valid explicit snapshot.
            if update.asset_class.is_some()
                && let Some(legacy) =
                    self.slots
                        .get_mut(&(update.venue, update.symbol.clone(), None))
                && legacy.active
            {
                legacy.revoke(boundary, wall);
                legacy.retired_legacy = true;
                legacy.last_decision = legacy.last_decision.max(decision);
            }
            let is_new = !self.slots.contains_key(&key);
            // An overflow for an entirely unknown symbol could not leave a
            // symbol-local marker. Newly created slots inherit the recent
            // global fence, but existing unrelated chains stay available.
            let inherited_fence = self
                .new_scope_fence_seen
                .filter(|at| is_new && fresh_at(*at, wall));
            let legacy_conflict = update.asset_class.is_none()
                && (inherited_fence.is_some()
                    || self.slots.iter().any(|((venue, symbol, product), slot)| {
                        *venue == update.venue
                            && symbol == &update.symbol
                            && (product.is_some() || slot.ambiguous_at(wall))
                    }));
            if is_new {
                if self.slots.len() >= MAX_SCOPES {
                    self.new_scope_fence_seen = Some(wall);
                    self.new_scope_after = Some(
                        self.new_scope_after
                            .map_or(effective, |prior| prior.max(effective)),
                    );
                    self.fence_untracked(&key, wall);
                    return None;
                }
                if self
                    .new_scope_after
                    .is_some_and(|at| update.timestamp <= at)
                {
                    // Capacity may have freed a slot, but an update at or
                    // behind the saturation boundary still cannot seed it.
                    self.fence_untracked(&key, wall);
                    return None;
                }
            }
            let slot = self.slots.entry(key).or_insert_with(|| Slot {
                book: LiveDepthBook::default(),
                last_update: boundary,
                last_decision: decision,
                last_seen: wall,
                untracked_at: inherited_fence,
                retired_legacy: false,
                active: false,
            });
            slot.last_seen = wall;
            slot.retired_legacy = false;
            if update.is_invalidation()
                || !fresh_at(update.timestamp, decision)
                || !fresh_at(update.timestamp, effective)
                || self.recovery_after.is_some_and(|at| update.timestamp <= at)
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
                slot.revoke(boundary, wall);
                slot.last_decision = slot.last_decision.max(decision);
                return None;
            }
            // A new delta or a delta following expiry/refusal cannot seed
            // a chain. Same timestamp advancing deltas remain admissible.
            if !slot.active && !update.is_snapshot {
                slot.revoke(boundary, wall);
                slot.last_decision = slot.last_decision.max(decision);
                return None;
            }
            slot.last_update = update.timestamp;
            slot.last_decision = decision;
            let result = slot.book.observe_selected(event, decision);
            slot.active = result.is_some();
            if !slot.active {
                slot.clear_book();
            }
            return result;
        }

        // Product-less callbacks advance all matching decision watermarks,
        // even when ambiguity prevents a book from being returned. Otherwise
        // a delayed callback could become eligible when a tombstone expires.
        let matches_symbol = |key: &Key| key.0 == event.venue() && key.1 == event.symbol();
        let regressed = self
            .slots
            .iter()
            .any(|(key, slot)| matches_symbol(key) && decision < slot.last_decision);
        let mut candidates = self.slots.iter_mut().filter(|(key, _)| matches_symbol(key));
        let (_, slot) = candidates.next()?;
        let mut ambiguous = slot.ambiguous_at(wall);
        for (_, other) in candidates {
            ambiguous = true;
            if regressed {
                other.revoke(other.last_update, wall);
            }
            other.last_decision = other.last_decision.max(decision);
        }
        if regressed {
            slot.revoke(slot.last_update, wall);
        }
        slot.last_decision = slot.last_decision.max(decision);
        if ambiguous || regressed || !slot.active {
            return None;
        }
        if !fresh_at(slot.last_update, decision) {
            slot.revoke(slot.last_update, wall);
            return None;
        }
        let result = slot.book.observe_selected(event, decision);
        if result.is_none() {
            slot.revoke(slot.last_update, wall);
        }
        result
    }
}

#[cfg(test)]
mod tests;
