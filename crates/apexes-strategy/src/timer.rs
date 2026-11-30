//! Explicit session-local one-shot timer scheduling. The caller supplies
//! logical time; no wall clock, market event or execution is invented here.
//! This is the scheduling contract, not yet a strategy dispatch integration.

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeSet, HashMap};

/// Unique within one schedule instance. Never an exchange or durable session ID.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct TimerId(u64);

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
}

/// Bounded pending set with deterministic (deadline, registration ID) order.
/// One-shot timers cannot be recreated at an already observed instant.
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
