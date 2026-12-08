//! Local observation fence for strategy tuning. A snapshot can establish
//! an observed value, but the legacy wire protocol has no command ID and
//! cannot prove which caller caused that value.
use apexes_backtest::SessionSnapshot;
use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use std::time::{Duration, Instant};

const MAX_OBSERVATION_AGE: Duration = Duration::from_secs(10);
const CONFIRMATION_WINDOW: Duration = Duration::from_secs(10);

#[derive(Debug, Default)]
pub(super) struct ParameterObservation {
    stamp: Option<DateTime<Utc>>,
    receipt: Option<Instant>,
    usable: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Admission {
    New,
    Duplicate,
    Refused,
}

impl ParameterObservation {
    pub(super) fn invalidate(&mut self) {
        self.usable = false;
    }

    pub(super) fn admit(
        &mut self,
        previous: Option<&SessionSnapshot>,
        current: &SessionSnapshot,
        now: Instant,
        wall: DateTime<Utc>,
    ) -> Admission {
        // A future or stale source stamp never advances the watermark.
        if !source_fresh(current.timestamp, wall) {
            self.usable = false;
            return Admission::Refused;
        }
        match self.stamp {
            Some(stamp) if current.timestamp < stamp => {
                self.usable = false;
                Admission::Refused
            }
            Some(stamp) if current.timestamp == stamp => {
                if self.usable
                    && previous.is_some_and(|p| {
                        p.timestamp == stamp
                            && p.identity == current.identity
                            && p.params == current.params
                    })
                {
                    // Repeated publications do not renew the observation.
                    Admission::Duplicate
                } else {
                    self.usable = false;
                    Admission::Refused
                }
            }
            _ => {
                self.stamp = Some(current.timestamp);
                self.receipt = Some(now);
                self.usable = true;
                Admission::New
            }
        }
    }

    pub(super) fn fresh(
        &self,
        snapshot: Option<&SessionSnapshot>,
        now: Instant,
        wall: DateTime<Utc>,
    ) -> bool {
        self.usable
            && snapshot
                .is_some_and(|s| Some(s.timestamp) == self.stamp && source_fresh(s.timestamp, wall))
            && self
                .receipt
                .and_then(|at| now.checked_duration_since(at))
                .is_some_and(|age| age <= MAX_OBSERVATION_AGE)
    }
}

fn source_fresh(stamp: DateTime<Utc>, wall: DateTime<Utc>) -> bool {
    wall.signed_duration_since(stamp)
        .to_std()
        .is_ok_and(|age| age <= MAX_OBSERVATION_AGE)
}

#[derive(Debug, Clone)]
pub struct PendingParameter {
    pub value: Decimal,
    baseline: DateTime<Utc>,
    queued: Instant,
    uncertain: bool,
}

impl PendingParameter {
    pub(super) fn new(value: Decimal, baseline: DateTime<Utc>, queued: Instant) -> Self {
        Self {
            value,
            baseline,
            queued,
            uncertain: false,
        }
    }

    pub fn awaiting(&self, now: Instant) -> bool {
        !self.uncertain
            && now
                .checked_duration_since(self.queued)
                .is_some_and(|age| age <= CONFIRMATION_WINDOW)
    }

    pub(super) fn mark_uncertain(&mut self) {
        self.uncertain = true;
    }

    pub(super) fn observes(&self, snapshot: &SessionSnapshot, name: &str) -> bool {
        snapshot.timestamp > self.baseline && snapshot.params.get(name) == Some(&self.value)
    }

    pub(super) fn can_review(&self, snapshot: &SessionSnapshot, now: Instant) -> bool {
        !self.awaiting(now) && snapshot.timestamp > self.baseline
    }
}
