//! Fixed-product lifecycle evidence. No readiness or reconciliation authority.
use crate::open_order_query_health::{Product, Stamp};
use apexes_strategy::{
    USER_STREAM_MAX_AGE_MS, UserStreamHealth, UserStreamObservation, UserStreamState,
};
use chrono::{DateTime, Utc};
use std::time::Duration;

const MAX_AGE: Duration = Duration::from_millis(USER_STREAM_MAX_AGE_MS as u64);

#[derive(Debug, Clone, Copy)]
pub(crate) enum Event {
    Connecting,
    Connected,
    Frame,
    Disconnected,
}

#[derive(Debug, Clone, Copy)]
struct Time {
    raw: Stamp,
    elapsed: Duration,
}

#[derive(Debug, Clone, Copy)]
struct Evidence {
    state: UserStreamState,
    at: Time,
    connected_at: Option<DateTime<Utc>>,
    last_frame_at: Option<DateTime<Utc>>,
}

impl Evidence {
    fn observation(self, now: Time) -> Option<UserStreamObservation> {
        let age = now.elapsed.checked_sub(self.at.elapsed)?;
        if age > MAX_AGE {
            return None;
        }
        Some(UserStreamObservation {
            state: self.state,
            observed_at: self.at.raw.wall,
            sampled_at: now.raw.wall,
            connected_at: self.connected_at,
            last_frame_at: self.last_frame_at,
            age_ms: u32::try_from(age.as_millis()).ok()?,
        })
    }
}

#[derive(Debug, Clone, Copy, Default)]
struct Slot {
    generation: u64,
    evidence: Option<Evidence>,
}

#[derive(Debug, Clone, Default)]
pub(crate) struct Tracker {
    slots: [Slot; 2],
    generation: u64,
    watermark: Option<Time>,
    recovery_after: Option<DateTime<Utc>>,
}

impl Tracker {
    fn advance(&mut self, now: Stamp) -> Option<Time> {
        let elapsed = match self.watermark {
            Some(previous) => {
                let Some(elapsed) = now
                    .elapsed_since(previous.raw)
                    .and_then(|delta| previous.elapsed.checked_add(delta))
                else {
                    for slot in &mut self.slots {
                        slot.evidence = None;
                    }
                    self.recovery_after = Some(previous.raw.wall);
                    return None;
                };
                elapsed
            }
            None => Duration::ZERO,
        };
        let time = Time { raw: now, elapsed };
        self.watermark = Some(time);
        Some(time)
    }

    pub(crate) fn begin(&mut self, product: Product, now: Stamp) -> Option<u64> {
        // Even a begin during a clock fault supersedes the previous owner.
        self.generation = self.generation.checked_add(1)?;
        let generation = self.generation;
        self.slots[product.index()] = Slot {
            generation,
            evidence: None,
        };
        self.record(product, generation, Event::Connecting, now);
        Some(generation)
    }

    pub(crate) fn record(&mut self, product: Product, generation: u64, event: Event, now: Stamp) {
        if self.slots[product.index()].generation != generation || generation == 0 {
            return;
        }
        let Some(time) = self.advance(now) else {
            return;
        };
        if self.recovery_after.is_some_and(|at| now.wall <= at) {
            return;
        }
        let slot = &mut self.slots[product.index()];
        let previous = slot.evidence;
        let (state, connected_at, last_frame_at) = match event {
            Event::Connecting => (UserStreamState::Connecting, None, None),
            Event::Connected => (UserStreamState::Connected, Some(now.wall), None),
            Event::Disconnected => (UserStreamState::Disconnected, None, None),
            Event::Frame => {
                let Some(previous) = previous.filter(|p| p.state == UserStreamState::Connected)
                else {
                    return;
                };
                // A silent or clock-invalidated connection cannot be revived
                // by a late frame; only an actual new handshake can do so.
                if previous.observation(time).is_none() {
                    slot.evidence = None;
                    return;
                }
                (
                    UserStreamState::Connected,
                    previous.connected_at,
                    Some(now.wall),
                )
            }
        };
        slot.evidence = Some(Evidence {
            state,
            at: time,
            connected_at,
            last_frame_at,
        });
    }

    pub(crate) fn snapshot(&mut self, now: Stamp) -> UserStreamHealth {
        let Some(time) = self.advance(now) else {
            return UserStreamHealth::default();
        };
        let view = |product: Product| self.slots[product.index()].evidence?.observation(time);
        UserStreamHealth {
            spot: view(Product::Spot),
            perpetual: view(Product::Perpetual),
        }
    }
}

#[cfg(test)]
mod tests;
