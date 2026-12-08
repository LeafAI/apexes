//! Explicit session-local one-shot timer scheduling. The caller supplies
//! logical time; no wall clock, market event or execution is invented here.
//! Pending state is inspection evidence, not managed recovery authority.

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeSet, HashMap, HashSet};

/// Unique within one schedule instance. Never an exchange or durable session ID.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct TimerId(u64);

impl TimerId {
    pub fn get(self) -> u64 {
        self.0
    }
}

/// Maximum capacity of the versioned pending-state evidence format.
/// Existing unconstrained in-memory schedules need not use this format.
pub const MAX_EVIDENCE_TIMERS: usize = 1024;

/// Exact pending entry, in stable (deadline, registration ID) order.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PendingTimer {
    pub deadline: DateTime<Utc>,
    pub id: TimerId,
}

/// Complete schedule state at one logical observation boundary, including
/// the allocated-ID high watermark even if all timers fired or were cancelled.
/// No session identity or strategy state is authenticated by this structure.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TimerScheduleState {
    pub version: u32,
    pub watermark: DateTime<Utc>,
    pub capacity: usize,
    pub last_id: u64,
    pub pending: Vec<PendingTimer>,
}

impl TimerScheduleState {
    pub fn validate(&self) -> Result<(), TimerError> {
        if self.version != 1
            || self.capacity == 0
            || self.capacity > MAX_EVIDENCE_TIMERS
            || self.pending.len() > self.capacity
        {
            return Err(TimerError::Snapshot);
        }
        let mut seen = HashSet::new();
        let mut previous = None;
        for timer in &self.pending {
            let key = (timer.deadline, timer.id);
            if timer.deadline <= self.watermark
                || timer.id.0 == 0
                || timer.id.0 > self.last_id
                || previous.is_some_and(|prior| prior >= key)
                || !seen.insert(timer.id)
            {
                return Err(TimerError::Snapshot);
            }
            previous = Some(key);
        }
        Ok(())
    }
}

/// The requested deadline and the causal time at which it was observed.
/// Late wakes retain both rather than backdating the callback.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TimerObservation {
    pub id: TimerId,
    pub scheduled_at: DateTime<Utc>,
    pub observed_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum TimerError {
    #[error("timer capacity must be nonzero")]
    ZeroCapacity,
    #[error("timer capacity exhausted")]
    Capacity,
    #[error("timer deadline must be strictly after the schedule watermark")]
    Deadline,
    #[error("timer watermark regressed")]
    Regression,
    #[error("timer identity exhausted")]
    Identity,
    #[error("timer callback or named operation refused")]
    Callback,
    #[error("invalid or unsupported pending timer snapshot")]
    Snapshot,
}

/// Bounded pending set with deterministic (deadline, registration ID) order.
/// One-shot timers cannot be recreated at an already observed instant.
#[derive(Clone)]
pub struct TimerSchedule {
    watermark: DateTime<Utc>,
    capacity: usize,
    last_id: u64,
    ordered: BTreeSet<(DateTime<Utc>, TimerId)>,
    by_id: HashMap<TimerId, DateTime<Utc>>,
}

/// Restricted callback capability: only the runner can advance logical time
/// or consume due observations. A strategy may register and cancel timers.
pub struct TimerRegistration<'a> {
    schedule: &'a mut TimerSchedule,
}

impl TimerRegistration<'_> {
    pub fn watermark(&self) -> DateTime<Utc> {
        self.schedule.watermark()
    }

    pub(crate) fn snapshot(&self) -> Result<TimerScheduleState, TimerError> {
        self.schedule.snapshot()
    }

    /// A bounded callback operation batch must not partially allocate IDs
    /// or cancel earlier timers if a later operation is refused.
    pub(crate) fn transaction(
        &mut self,
        apply: impl FnOnce(&mut TimerRegistration<'_>) -> Result<(), TimerError>,
    ) -> Result<(), TimerError> {
        let mut candidate = self.schedule.clone();
        apply(&mut candidate.registration())?;
        *self.schedule = candidate;
        Ok(())
    }

    pub fn schedule(&mut self, deadline: DateTime<Utc>) -> Result<TimerId, TimerError> {
        self.schedule.schedule(deadline)
    }

    pub fn cancel(&mut self, id: TimerId) -> bool {
        self.schedule.cancel(id)
    }
}

impl TimerSchedule {
    pub fn registration(&mut self) -> TimerRegistration<'_> {
        TimerRegistration { schedule: self }
    }

    pub fn new(watermark: DateTime<Utc>, capacity: usize) -> Result<Self, TimerError> {
        if capacity == 0 {
            return Err(TimerError::ZeroCapacity);
        }
        Ok(Self {
            watermark,
            capacity,
            last_id: 0,
            ordered: BTreeSet::new(),
            by_id: HashMap::new(),
        })
    }

    pub fn watermark(&self) -> DateTime<Utc> {
        self.watermark
    }

    /// Snapshot the exact schedule after completed callback dispatch.
    pub fn snapshot(&self) -> Result<TimerScheduleState, TimerError> {
        if self.capacity > MAX_EVIDENCE_TIMERS {
            return Err(TimerError::Snapshot);
        }
        let state = TimerScheduleState {
            version: 1,
            watermark: self.watermark,
            capacity: self.capacity,
            last_id: self.last_id,
            pending: self
                .ordered
                .iter()
                .map(|&(deadline, id)| PendingTimer { deadline, id })
                .collect(),
        };
        state.validate()?;
        Ok(state)
    }

    /// Reconstitute an isolated logical schedule from structurally valid
    /// state. The caller must independently verify its provenance and
    /// matching strategy/session state before any managed recovery.
    pub fn from_snapshot(state: &TimerScheduleState) -> Result<Self, TimerError> {
        state.validate()?;
        let mut schedule = Self::new(state.watermark, state.capacity)?;
        schedule.last_id = state.last_id;
        for timer in &state.pending {
            schedule.ordered.insert((timer.deadline, timer.id));
            schedule.by_id.insert(timer.id, timer.deadline);
        }
        Ok(schedule)
    }

    pub fn next_deadline(&self) -> Option<DateTime<Utc>> {
        self.ordered.first().map(|(deadline, _)| *deadline)
    }

    pub fn schedule(&mut self, deadline: DateTime<Utc>) -> Result<TimerId, TimerError> {
        if deadline <= self.watermark {
            return Err(TimerError::Deadline);
        }
        if self.by_id.len() == self.capacity {
            return Err(TimerError::Capacity);
        }
        let next = self.last_id.checked_add(1).ok_or(TimerError::Identity)?;
        let id = TimerId(next);
        self.last_id = next;
        self.ordered.insert((deadline, id));
        self.by_id.insert(id, deadline);
        Ok(id)
    }

    /// Unknown, cancelled and completed IDs cannot cancel another timer.
    pub fn cancel(&mut self, id: TimerId) -> bool {
        self.by_id
            .remove(&id)
            .is_some_and(|deadline| self.ordered.remove(&(deadline, id)))
    }

    /// Advance once and return all due timers in stable order. On regression
    /// nothing is changed. An equal watermark is legal and cannot refire a timer.
    pub fn advance(
        &mut self,
        observed_at: DateTime<Utc>,
    ) -> Result<Vec<TimerObservation>, TimerError> {
        if observed_at < self.watermark {
            return Err(TimerError::Regression);
        }
        self.watermark = observed_at;
        let mut due = Vec::new();
        while let Some(&(deadline, id)) = self.ordered.first() {
            if deadline > observed_at {
                break;
            }
            self.ordered.remove(&(deadline, id));
            self.by_id.remove(&id);
            due.push(TimerObservation {
                id,
                scheduled_at: deadline,
                observed_at,
            });
        }
        Ok(due)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn at(second: i64) -> DateTime<Utc> {
        DateTime::from_timestamp(second, 0).unwrap()
    }

    #[test]
    fn stable_deadline_and_registration_order_with_late_wake() {
        let mut schedule = TimerSchedule::new(at(0), 4).unwrap();
        let later = schedule.schedule(at(5)).unwrap();
        let first = schedule.schedule(at(2)).unwrap();
        let second = schedule.schedule(at(2)).unwrap();
        assert_eq!(schedule.next_deadline(), Some(at(2)));
        assert!(schedule.advance(at(1)).unwrap().is_empty());
        let observed = schedule.advance(at(6)).unwrap();
        assert_eq!(
            observed,
            vec![
                TimerObservation {
                    id: first,
                    scheduled_at: at(2),
                    observed_at: at(6)
                },
                TimerObservation {
                    id: second,
                    scheduled_at: at(2),
                    observed_at: at(6)
                },
                TimerObservation {
                    id: later,
                    scheduled_at: at(5),
                    observed_at: at(6)
                },
            ]
        );
        assert!(schedule.advance(at(6)).unwrap().is_empty());
        assert_eq!(schedule.next_deadline(), None);
        let encoded = serde_json::to_vec(&observed).unwrap();
        assert_eq!(
            serde_json::from_slice::<Vec<TimerObservation>>(&encoded).unwrap(),
            observed
        );
    }

    #[test]
    fn capacity_cancellation_and_id_nonreuse() {
        assert!(matches!(
            TimerSchedule::new(at(0), 0),
            Err(TimerError::ZeroCapacity)
        ));
        let mut schedule = TimerSchedule::new(at(0), 1).unwrap();
        let first = schedule.schedule(at(1)).unwrap();
        assert_eq!(schedule.schedule(at(2)), Err(TimerError::Capacity));
        assert!(schedule.cancel(first));
        assert!(!schedule.cancel(first));
        let second = schedule.schedule(at(2)).unwrap();
        assert_ne!(first, second);
        assert!(!schedule.cancel(first));
        assert_eq!(schedule.advance(at(2)).unwrap()[0].id, second);
        assert!(!schedule.cancel(second));
    }

    #[test]
    fn pending_snapshot_preserves_due_order_and_nonreused_ids() {
        let mut schedule = TimerSchedule::new(at(0), 4).unwrap();
        let cancelled = schedule.schedule(at(7)).unwrap();
        let completed = schedule.schedule(at(2)).unwrap();
        let a = schedule.schedule(at(5)).unwrap();
        let b = schedule.schedule(at(5)).unwrap();
        assert!(schedule.cancel(cancelled));
        assert_eq!(schedule.advance(at(3)).unwrap()[0].id, completed);
        let state = schedule.snapshot().unwrap();
        let bytes = serde_json::to_vec(&state).unwrap();
        let state: TimerScheduleState = serde_json::from_slice(&bytes).unwrap();
        let mut recovered = TimerSchedule::from_snapshot(&state).unwrap();
        assert_eq!(recovered.snapshot().unwrap(), state);
        assert!(!recovered.cancel(cancelled));
        assert!(!recovered.cancel(completed));
        assert_eq!(
            recovered
                .advance(at(6))
                .unwrap()
                .iter()
                .map(|t| t.id)
                .collect::<Vec<_>>(),
            vec![a, b]
        );
        assert_eq!(recovered.schedule(at(9)).unwrap().get(), 5);
        assert_eq!(schedule.advance(at(6)).unwrap().len(), 2);
        assert_eq!(schedule.schedule(at(9)).unwrap().get(), 5);
        assert_eq!(recovered.snapshot().unwrap(), schedule.snapshot().unwrap());
    }

    #[test]
    fn snapshot_refuses_malformed_pending_state_and_preserves_empty_high_watermark() {
        let mut schedule = TimerSchedule::new(at(0), 2).unwrap();
        let a = schedule.schedule(at(1)).unwrap();
        schedule.schedule(at(2)).unwrap();
        let state = schedule.snapshot().unwrap();
        for change in 0..8 {
            let mut invalid = state.clone();
            match change {
                0 => invalid.version = 2,
                1 => invalid.capacity = 1,
                2 => invalid.capacity = MAX_EVIDENCE_TIMERS + 1,
                3 => invalid.pending.swap(0, 1),
                4 => invalid.pending[1].id = a,
                5 => invalid.pending[0].id = TimerId(0),
                6 => invalid.pending[0].deadline = at(0),
                7 => invalid.last_id = 0,
                _ => unreachable!(),
            }
            assert!(matches!(
                TimerSchedule::from_snapshot(&invalid),
                Err(TimerError::Snapshot)
            ));
        }
        schedule.advance(at(2)).unwrap();
        let mut state = schedule.snapshot().unwrap();
        assert!(state.pending.is_empty());
        assert_eq!(state.last_id, 2);
        state.last_id = u64::MAX;
        let mut isolated = TimerSchedule::from_snapshot(&state).unwrap();
        assert_eq!(isolated.schedule(at(3)), Err(TimerError::Identity));
        assert_eq!(isolated.snapshot().unwrap(), state);
    }

    #[test]
    fn invalid_times_and_identity_exhaustion_do_not_mutate_pending_timers() {
        let mut schedule = TimerSchedule::new(at(1), 2).unwrap();
        assert_eq!(schedule.schedule(at(1)), Err(TimerError::Deadline));
        let id = schedule.schedule(at(3)).unwrap();
        assert_eq!(schedule.advance(at(0)), Err(TimerError::Regression));
        assert_eq!(schedule.watermark(), at(1));
        schedule.last_id = u64::MAX;
        assert_eq!(schedule.schedule(at(2)), Err(TimerError::Identity));
        assert_eq!(schedule.next_deadline(), Some(at(3)));
        assert_eq!(schedule.advance(at(3)).unwrap()[0].id, id);
    }
}
