//! Fixed-product transport observations for managed OMS order queries.
//! No new polling, gate transitions or reconciliation authority.
use apexes_core::AssetClass;
use apexes_strategy::{
    OPEN_ORDER_QUERY_MAX_AGE_MS, OpenOrderQueryHealth, OpenOrderQueryObservation,
    OpenOrderQueryOutcome,
};
use chrono::{DateTime, Utc};
use std::time::{Duration, Instant};

const SLOT_COUNT: usize = 18;
const MAX_AGE: Duration = Duration::from_millis(OPEN_ORDER_QUERY_MAX_AGE_MS as u64);

#[derive(Debug, Clone, Copy)]
pub(crate) struct Stamp {
    pub(crate) wall: DateTime<Utc>,
    pub(crate) monotonic: Instant,
}

impl Stamp {
    pub(crate) fn now() -> Self {
        Self {
            wall: Utc::now(),
            monotonic: Instant::now(),
        }
    }

    pub(crate) fn elapsed_since(self, earlier: Self) -> Option<Duration> {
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

    pub(crate) fn index(self) -> usize {
        match self {
            Self::Spot => 0,
            Self::Perpetual => 1,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum QueryKind {
    OpenOrders,
    ExchangeId,
    ClientId,
    ProtectiveIdentity,
    ExecutionSnapshot,
    FillHistory,
    ForeignOpenOrders,
    AccountWallet,
    AccountCommission,
}

impl QueryKind {
    fn index(self, product: Product) -> usize {
        let offset = match self {
            Self::OpenOrders => 0,
            Self::ExchangeId => 2,
            Self::ClientId => 4,
            Self::ProtectiveIdentity => 6,
            Self::ExecutionSnapshot => 8,
            Self::FillHistory => 10,
            Self::ForeignOpenOrders => 12,
            Self::AccountWallet => 14,
            Self::AccountCommission => 16,
        };
        offset + product.index()
    }
}

#[derive(Debug, Clone, Copy)]
struct EvidenceTime {
    raw: Stamp,
    elapsed: Duration,
}

#[derive(Debug, Clone, Copy)]
struct Attempt {
    generation: u64,
    started: EvidenceTime,
    completed: Option<EvidenceTime>,
    outcome: OpenOrderQueryOutcome,
}

impl Attempt {
    fn observation(self, now: EvidenceTime) -> Option<OpenOrderQueryObservation> {
        let age = now
            .elapsed
            .checked_sub(self.completed.unwrap_or(self.started).elapsed)?;
        if age > MAX_AGE {
            return None;
        }
        let elapsed = self
            .completed
            .unwrap_or(now)
            .elapsed
            .checked_sub(self.started.elapsed)?;
        Some(OpenOrderQueryObservation {
            outcome: self.outcome,
            started_at: self.started.raw.wall,
            completed_at: self.completed.map(|stamp| stamp.raw.wall),
            sampled_at: now.raw.wall,
            age_ms: u32::try_from(age.as_millis()).ok()?,
            elapsed_ms: u64::try_from(elapsed.as_millis()).ok()?,
        })
    }
}

#[derive(Debug, Clone, Default)]
pub(crate) struct Tracker {
    slots: [Option<Attempt>; SLOT_COUNT],
    generation: u64,
    watermark: Option<EvidenceTime>,
    recovery_after: Option<DateTime<Utc>>,
}

impl Tracker {
    fn advance(&mut self, now: Stamp) -> Option<EvidenceTime> {
        let elapsed = match self.watermark {
            Some(previous) => {
                // Sum the conservative elapsed intervals, not just the
                // two endpoint deltas: a wall jump followed by a stall
                // must not extend the lifetime of retained evidence.
                let next = now
                    .elapsed_since(previous.raw)
                    .and_then(|delta| previous.elapsed.checked_add(delta));
                let Some(next) = next else {
                    self.slots = [None; SLOT_COUNT];
                    self.recovery_after = Some(previous.raw.wall);
                    return None;
                };
                next
            }
            None => Duration::ZERO,
        };
        let time = EvidenceTime { raw: now, elapsed };
        self.watermark = Some(time);
        Some(time)
    }

    pub(crate) fn begin_kind(
        &mut self,
        kind: QueryKind,
        product: Product,
        now: Stamp,
    ) -> Option<u64> {
        let time = self.advance(now)?;
        if self.recovery_after.is_some_and(|at| now.wall <= at) {
            return None;
        }
        let Some(next) = self.generation.checked_add(1) else {
            self.slots = [None; SLOT_COUNT];
            return None;
        };
        self.generation = next;
        self.slots[kind.index(product)] = Some(Attempt {
            generation: next,
            started: time,
            completed: None,
            outcome: OpenOrderQueryOutcome::Pending,
        });
        Some(next)
    }

    /// Remove previous evidence when a query is now unsupported. Removing
    /// the slot also invalidates any older in-flight guard for this scope.
    pub(crate) fn clear_kind(&mut self, kind: QueryKind, product: Product, now: Stamp) {
        self.slots[kind.index(product)] = None;
        self.advance(now);
    }

    pub(crate) fn finish_kind(
        &mut self,
        kind: QueryKind,
        product: Product,
        generation: u64,
        outcome: OpenOrderQueryOutcome,
        now: Stamp,
    ) {
        // Stale guards must not change the clock or revoke a new attempt.
        if !self.slots[kind.index(product)]
            .is_some_and(|attempt| attempt.generation == generation && attempt.completed.is_none())
            || outcome == OpenOrderQueryOutcome::Pending
        {
            return;
        }
        let Some(time) = self.advance(now) else {
            return;
        };
        if let Some(attempt) = &mut self.slots[kind.index(product)] {
            attempt.completed = Some(time);
            attempt.outcome = outcome;
        }
    }

    pub(crate) fn snapshot_kind(&mut self, kind: QueryKind, now: Stamp) -> OpenOrderQueryHealth {
        let Some(time) = self.advance(now) else {
            return OpenOrderQueryHealth::default();
        };
        OpenOrderQueryHealth {
            spot: self.slots[kind.index(Product::Spot)]
                .and_then(|attempt| attempt.observation(time)),
            perpetual: self.slots[kind.index(Product::Perpetual)]
                .and_then(|attempt| attempt.observation(time)),
        }
    }

    #[cfg(test)]
    fn begin(&mut self, product: Product, now: Stamp) -> Option<u64> {
        self.begin_kind(QueryKind::OpenOrders, product, now)
    }
    #[cfg(test)]
    fn finish(
        &mut self,
        product: Product,
        generation: u64,
        outcome: OpenOrderQueryOutcome,
        now: Stamp,
    ) {
        self.finish_kind(QueryKind::OpenOrders, product, generation, outcome, now);
    }
    #[cfg(test)]
    fn snapshot(&mut self, now: Stamp) -> OpenOrderQueryHealth {
        self.snapshot_kind(QueryKind::OpenOrders, now)
    }
}

#[cfg(test)]
mod tests;
