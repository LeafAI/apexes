//! Bounded freshness fencing for live top-of-book tick evidence. This is
//! not a retained book, a sequence verifier, or product authentication.
use crate::BookObservation;
use apexes_core::{MarketEvent, Venue};
use chrono::{DateTime, TimeDelta, Utc};
use std::collections::HashMap;
use std::time::{Duration, Instant};

const MAX_SCOPES: usize = 32;
const MAX_AGE: Duration = Duration::from_millis(BookObservation::LIVE_TICK_MAX_AGE_MS as u64);
const MAX_WALL_AGE: TimeDelta =
    TimeDelta::milliseconds(BookObservation::LIVE_TICK_MAX_AGE_MS as i64);

#[derive(Debug, Clone, Copy)]
struct Clock {
    wall: DateTime<Utc>,
    mono: Instant,
}

impl Clock {
    fn regressed_from(self, previous: Self) -> bool {
        self.wall < previous.wall || self.mono < previous.mono
    }
}

#[derive(Debug)]
struct Slot {
    timestamp: DateTime<Utc>,
    decision: DateTime<Utc>,
    first_seen: Clock,
    revoked: bool,
}

impl Slot {
    fn fresh_at(&self, clock: Clock) -> bool {
        if clock.wall < self.timestamp || clock.wall - self.timestamp > MAX_WALL_AGE {
            return false;
        }
        let Ok(initial_age) = (self.first_seen.wall - self.timestamp).to_std() else {
            return false;
        };
        clock
            .mono
            .checked_duration_since(self.first_seen.mono)
            .and_then(|elapsed| initial_age.checked_add(elapsed))
            .is_some_and(|age| age <= MAX_AGE)
    }

    fn revoke(&mut self, timestamp: DateTime<Utc>, decision: DateTime<Utc>, clock: Clock) {
        self.timestamp = self.timestamp.max(timestamp.min(clock.wall));
        self.decision = self.decision.max(decision.min(clock.wall));
        self.revoked = true;
    }
}

/// Retains only per-scope timestamps and a clock watermark, never quote
/// quantities or price levels. The next callback must carry its own tick.
#[derive(Debug, Default)]
pub struct LiveTickerFence {
    slots: HashMap<(Venue, String), Slot>,
    clock: Option<Clock>,
    new_scope_after: Option<DateTime<Utc>>,
}

impl LiveTickerFence {
    pub fn observe(
        &mut self,
        event: &MarketEvent,
        decision: DateTime<Utc>,
        wall: DateTime<Utc>,
        mono: Instant,
    ) -> Option<BookObservation> {
        let clock = Clock { wall, mono };
        if let Some(previous) = self.clock
            && clock.regressed_from(previous)
        {
            // All previous scopes become unavailable, and even a scope
            // discarded at capacity must not seed pre-regression evidence.
            self.slots.clear();
            self.new_scope_after = Some(previous.wall);
            return None;
        }
        self.clock = Some(clock);
        // The wall watermark makes removal safe: a source timestamp older
        // than this horizon can never be admitted again after a rollback.
        // Monotonic expiry alone must retain the slot as a tombstone.
        self.slots
            .retain(|_, slot| wall - slot.timestamp <= MAX_WALL_AGE);
        for slot in self.slots.values_mut() {
            if !slot.fresh_at(clock) {
                slot.revoked = true;
            }
        }

        let MarketEvent::Tick(tick) = event else {
            return None;
        };
        if tick.symbol.is_empty()
            || tick.symbol.len() > 128
            || tick.symbol.bytes().any(|byte| byte.is_ascii_control())
        {
            return None;
        }
        let key = (tick.venue, tick.symbol.clone());
        let observation = BookObservation::from_live_tick_with_wall_clock(event, decision, wall);
        if let Some(slot) = self.slots.get_mut(&key) {
            if observation.is_none() || decision < slot.decision || tick.timestamp < slot.timestamp
            {
                slot.revoke(tick.timestamp, decision, clock);
                return None;
            }
            if tick.timestamp == slot.timestamp {
                // Equal-millisecond updates are possible without a sequence
                // number. Do not infer order, extend age, or revive a refusal.
                if slot.revoked || !slot.fresh_at(clock) {
                    return None;
                }
                slot.decision = decision;
                return observation;
            }
        } else {
            if self.new_scope_after.is_some_and(|at| tick.timestamp <= at) {
                return None;
            }
            if self.slots.len() >= MAX_SCOPES {
                self.new_scope_after = Some(wall);
                return None;
            }
        }
        let slot = Slot {
            timestamp: tick.timestamp.min(wall),
            decision: decision.min(wall),
            first_seen: clock,
            revoked: observation.is_none(),
        };
        self.slots.insert(key, slot);
        observation
    }
}

#[cfg(test)]
mod tests;
