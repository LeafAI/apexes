//! Fixed-product transport observation for managed OMS open-order queries.
//! No new polling, gate transitions or reconciliation authority.
use apexes_core::AssetClass;
use apexes_strategy::{
    OPEN_ORDER_QUERY_MAX_AGE_MS, OpenOrderQueryHealth, OpenOrderQueryObservation,
    OpenOrderQueryOutcome,
};
use chrono::{DateTime, Utc};
use std::time::{Duration, Instant};

const MAX_AGE: Duration = Duration::from_millis(OPEN_ORDER_QUERY_MAX_AGE_MS as u64);

#[derive(Debug, Clone, Copy)]
pub(crate) struct Stamp {
    wall: DateTime<Utc>,
    monotonic: Instant,
}

impl Stamp {
    pub(crate) fn now() -> Self {
        Self {
            wall: Utc::now(),
            monotonic: Instant::now(),
        }
    }

    fn elapsed_since(self, earlier: Self) -> Option<Duration> {
        let wall = (self.wall - earlier.wall).to_std().ok()?;
        let mono = self.monotonic.checked_duration_since(earlier.monotonic)?;
        Some(wall.max(mono))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Product {
    Spot,
    Perpetual,
}

impl Product {
    pub(crate) fn from_asset_class(asset: AssetClass) -> Option<Self> {
        match asset {
            AssetClass::Spot => Some(Self::Spot),
            AssetClass::Perpetual => Some(Self::Perpetual),
            _ => None,
        }
    }

    fn index(self) -> usize {
        match self {
            Self::Spot => 0,
            Self::Perpetual => 1,
        }
    }
}

#[derive(Debug, Clone, Copy)]
struct Attempt {
    generation: u64,
    started: Stamp,
    completed: Option<Stamp>,
    outcome: OpenOrderQueryOutcome,
}

impl Attempt {
    fn observation(self, now: Stamp) -> Option<OpenOrderQueryObservation> {
        let age = now.elapsed_since(self.completed.unwrap_or(self.started))?;
        if age > MAX_AGE {
            return None;
        }
        let elapsed = self.completed.unwrap_or(now).elapsed_since(self.started)?;
        Some(OpenOrderQueryObservation {
            outcome: self.outcome,
            started_at: self.started.wall,
            completed_at: self.completed.map(|stamp| stamp.wall),
            sampled_at: now.wall,
            age_ms: u32::try_from(age.as_millis()).ok()?,
            elapsed_ms: u64::try_from(elapsed.as_millis()).ok()?,
        })
    }
}

#[derive(Debug, Clone, Default)]
pub(crate) struct Tracker {
    slots: [Option<Attempt>; 2],
    generation: u64,
    watermark: Option<Stamp>,
}

impl Tracker {
    fn advance(&mut self, now: Stamp) -> bool {
        if self
            .watermark
            .is_some_and(|previous| now.elapsed_since(previous).is_none())
        {
            // Never resurrect previous evidence when either clock catches up.
            self.slots = [None; 2];
            return false;
        }
        self.watermark = Some(now);
        true
    }

    pub(crate) fn begin(&mut self, product: Product, now: Stamp) -> Option<u64> {
        if !self.advance(now) {
            return None;
        }
        let Some(next) = self.generation.checked_add(1) else {
            self.slots = [None; 2];
            return None;
        };
        self.generation = next;
        self.slots[product.index()] = Some(Attempt {
            generation: next,
            started: now,
            completed: None,
            outcome: OpenOrderQueryOutcome::Pending,
        });
        Some(next)
    }

    pub(crate) fn finish(
        &mut self,
        product: Product,
        generation: u64,
        outcome: OpenOrderQueryOutcome,
        now: Stamp,
    ) {
        // Stale guards must not change the clock or revoke a new attempt.
        if !self.slots[product.index()]
            .is_some_and(|attempt| attempt.generation == generation && attempt.completed.is_none())
            || outcome == OpenOrderQueryOutcome::Pending
        {
            return;
        }
        if !self.advance(now) {
            return;
        }
        if let Some(attempt) = &mut self.slots[product.index()] {
            attempt.completed = Some(now);
            attempt.outcome = outcome;
        }
    }

    pub(crate) fn snapshot(&mut self, now: Stamp) -> OpenOrderQueryHealth {
        if !self.advance(now) {
            return OpenOrderQueryHealth::default();
        }
        OpenOrderQueryHealth {
            spot: self.slots[0].and_then(|attempt| attempt.observation(now)),
            perpetual: self.slots[1].and_then(|attempt| attempt.observation(now)),
        }
    }
}

#[cfg(test)]
mod tests;
