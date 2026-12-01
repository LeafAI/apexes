//! F04.02: independently selected continuation of an exact previously
//! qualified timer schedule. Offline replay only; no exchange, durable
//! checkpoint admission, or permission to start a managed session.
use crate::{
    supplemental_timer_evidence::{
        CapturedSupplementalTimers, SupplementalCallback, SupplementalTimerReceipt,
        replay_with_schedule,
    },
    timer_observations::TimerReplayError,
};
use apexes_core::{ApexesError, MarketEvent, Venue};
use apexes_strategy::{Strategy, timer::TimerSchedule};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::HashSet;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TimerContinuationReceipt {
    pub version: u32,
    pub predecessor: SupplementalTimerReceipt,
    pub next: SupplementalTimerReceipt,
    pub sha256: String,
}

impl TimerContinuationReceipt {
    /// Commit the two exact independently selected receipts. The previous
    /// receipt already commits the precise pending schedule and ID watermark.
    /// A receipt does not prove the opening strategy state was recovered.
    pub fn build(
        previous: &CapturedSupplementalTimers,
        next: &CapturedSupplementalTimers,
        scope: &[(Venue, String)],
    ) -> Result<Self, TimerReplayError> {
        use TimerReplayError as E;
        previous.verify(&previous.receipt, scope)?;
        next.verify(&next.receipt, scope)?;
        let opening = &previous.pending.pending;
        let timing = &next.pending.capture;
        let closing = &next.pending.pending;
        // Retain the original logical watermark even across a downtime gap:
        // all overdue timers are part of the first resumed due batch.
        if timing.receipt.started_at != opening.watermark
            || timing.receipt.capacity != opening.capacity
            || closing.last_id < opening.last_id
        {
            return Err(E::Schedule);
        }
        let last_callback = previous
            .rows
            .last()
            .map_or(opening.watermark, |r| r.at.max(opening.watermark));
        if timing
            .turns
            .first()
            .is_none_or(|t| t.observed_at < last_callback)
            || next.rows.first().is_some_and(|r| r.at < last_callback)
        {
            return Err(E::Order);
        }
        // Old identifiers can survive unchanged or be consumed/cancelled,
        // never be reallocated or have their deadline changed.
        let old: std::collections::HashMap<_, _> =
            opening.pending.iter().map(|t| (t.id, t.deadline)).collect();
        for t in timing.turns.iter().flat_map(|t| &t.due) {
            if t.id.get() <= opening.last_id && old.get(&t.id) != Some(&t.scheduled_at) {
                return Err(E::Schedule);
            }
        }
        for t in &closing.pending {
            if t.id.get() <= opening.last_id && old.get(&t.id) != Some(&t.deadline) {
                return Err(E::Schedule);
            }
        }
        // Never re-deliver a previously returned fill or terminal callback,
        // nor deliver a later fill for an already terminal order.
        let mut fills = HashSet::new();
        let mut terminals = HashSet::new();
        for row in previous.rows.iter().chain(&next.rows) {
            match &row.callback {
                SupplementalCallback::Fill { fill, .. } => {
                    if !fills.insert(fill.id) || terminals.contains(&fill.order_id) {
                        return Err(E::Order);
                    }
                }
                SupplementalCallback::Terminal { order, .. } => {
                    if !terminals.insert(order.id) {
                        return Err(E::Order);
                    }
                }
            }
        }
        let bytes =
            serde_json::to_vec(&(&previous.receipt, &next.receipt)).map_err(|_| E::Encoding)?;
        let mut hash = Sha256::new();
        hash.update(b"apexes-timer-continuation-v1\0");
        hash.update((bytes.len() as u64).to_be_bytes());
        hash.update(bytes);
        Ok(Self {
            version: 1,
            predecessor: previous.receipt.clone(),
            next: next.receipt.clone(),
            sha256: format!("{:x}", hash.finalize()),
        })
    }

    pub fn verify(
        &self,
        previous: &CapturedSupplementalTimers,
        next: &CapturedSupplementalTimers,
        scope: &[(Venue, String)],
    ) -> Result<(), TimerReplayError> {
        if &Self::build(previous, next, scope)? != self {
            return Err(TimerReplayError::Receipt);
        }
        Ok(())
    }
}

/// The caller must first qualify the candidate's prior strategy state,
/// including the previous transcript's exact closing pending schedule.
/// Never calls initialize_timers. The next transcript must reproduce the
/// due batches and final pending set, even across an observation gap.
/// Discard the isolated candidate on failure. No host clock is consulted.
pub fn qualify_continued_timer_replay<S: Strategy>(
    expected: &TimerContinuationReceipt,
    previous: &CapturedSupplementalTimers,
    next: &CapturedSupplementalTimers,
    scope: &[(Venue, String)],
    candidate: &mut S,
    market: impl FnMut(&mut S, &MarketEvent, DateTime<Utc>) -> Result<(), ApexesError>,
) -> Result<(), TimerReplayError> {
    expected.verify(previous, next, scope)?;
    let opening = &previous.pending.pending;
    if candidate.timer_capacity() != Some(opening.capacity) {
        return Err(TimerReplayError::Schedule);
    }
    let schedule = TimerSchedule::from_snapshot(opening).map_err(|_| TimerReplayError::Schedule)?;
    replay_with_schedule(&next.pending, &next.rows, candidate, schedule, market)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::timer_observations::{
        CapturedPendingTimers, CapturedTimerTurns, PendingTimerReceipt, TimerReceipt, TimerTurn,
    };
    use apexes_strategy::{
        OrderIntent, StrategyContext,
        timer::{TimerError, TimerObservation, TimerRegistration},
    };

    fn at(s: i64) -> DateTime<Utc> {
        DateTime::from_timestamp(s, 0).unwrap()
    }
    fn scope() -> [(Venue, String); 1] {
        [(Venue::Binance, "BTCUSDT".into())]
    }

    fn evidence(
        start: DateTime<Utc>,
        schedule: &TimerSchedule,
        turns: Vec<TimerTurn>,
    ) -> CapturedSupplementalTimers {
        let pending = schedule.snapshot().unwrap();
        let receipt = TimerReceipt::build(start, pending.capacity, &scope(), &turns).unwrap();
        let pending_receipt =
            PendingTimerReceipt::build(&receipt, &scope(), &turns, &pending).unwrap();
        let pending = CapturedPendingTimers {
            version: 1,
            capture: CapturedTimerTurns { receipt, turns },
            pending,
            receipt: pending_receipt,
        };
        let receipt = SupplementalTimerReceipt::build(&pending, &scope(), &[]).unwrap();
        CapturedSupplementalTimers {
            version: receipt.version,
            pending,
            rows: vec![],
            receipt,
        }
    }

    #[derive(Default)]
    struct Probe {
        initialized: usize,
        fired: Vec<u64>,
    }
    impl Strategy for Probe {
        fn timer_capacity(&self) -> Option<usize> {
            Some(3)
        }
        fn initialize_timers(&mut self, r: &mut TimerRegistration<'_>) -> Result<(), TimerError> {
            self.initialized += 1;
            let cancelled = r.schedule(at(7))?;
            r.cancel(cancelled);
            r.schedule(at(2))?;
            r.schedule(at(9))?;
            Ok(())
        }
        fn on_timer(
            &mut self,
            t: TimerObservation,
            r: &mut TimerRegistration<'_>,
        ) -> Result<(), TimerError> {
            self.fired.push(t.id.get());
            r.schedule(t.observed_at + chrono::TimeDelta::seconds(30))?;
            Ok(())
        }
        fn on_market_event(&mut self, _: &MarketEvent, _: &StrategyContext) -> Vec<OrderIntent> {
            vec![]
        }
    }

    fn fixture() -> (CapturedSupplementalTimers, CapturedSupplementalTimers) {
        let mut actual = Probe::default();
        let mut schedule = crate::timer_dispatch::initialize(&mut actual, 3, at(0)).unwrap();
        let due = crate::timer_dispatch::dispatch_due(&mut actual, &mut schedule, at(2)).unwrap();
        let previous = evidence(
            at(0),
            &schedule,
            vec![TimerTurn {
                ordinal: 1,
                observed_at: at(2),
                due,
                market: None,
            }],
        );
        let due = crate::timer_dispatch::dispatch_due(&mut actual, &mut schedule, at(15)).unwrap();
        let next = evidence(
            at(2),
            &schedule,
            vec![TimerTurn {
                ordinal: 1,
                observed_at: at(15),
                due,
                market: None,
            }],
        );
        (previous, next)
    }

    #[test]
    fn continuation_fires_overdue_ids_once_without_reinitialization() {
        let (previous, next) = fixture();
        let receipt = TimerContinuationReceipt::build(&previous, &next, &scope()).unwrap();
        let mut candidate = Probe::default();
        crate::supplemental_timer_evidence::qualify_supplemental_timer_replay(
            &previous.receipt,
            &previous.pending,
            &scope(),
            &previous.rows,
            &mut candidate,
            |_, _, _| unreachable!(),
        )
        .unwrap();
        qualify_continued_timer_replay(
            &receipt,
            &previous,
            &next,
            &scope(),
            &mut candidate,
            |_, _, _| unreachable!(),
        )
        .unwrap();
        assert_eq!(candidate.initialized, 1);
        assert_eq!(candidate.fired, vec![2, 3]);
        assert_eq!(next.pending.pending.last_id, 5);
        assert_eq!(
            next.pending
                .pending
                .pending
                .iter()
                .map(|t| t.id.get())
                .collect::<Vec<_>>(),
            vec![4, 5]
        );
        let mut wrong = receipt.clone();
        wrong.sha256 = "0".repeat(64);
        assert!(
            qualify_continued_timer_replay(
                &wrong,
                &previous,
                &next,
                &scope(),
                &mut candidate,
                |_, _, _| unreachable!()
            )
            .is_err()
        );
        assert_eq!(candidate.fired, vec![2, 3]);
    }

    #[test]
    fn continuation_refuses_reissued_cancelled_id_and_regressed_watermark() {
        let (previous, next) = fixture();
        let mut bad_schedule = TimerSchedule::new(at(2), 3).unwrap();
        // ID 1 was cancelled in the predecessor; it cannot become due again.
        bad_schedule.schedule(at(9)).unwrap();
        let due = bad_schedule.advance(at(15)).unwrap();
        for second in [30, 31, 32, 33] {
            let id = bad_schedule.schedule(at(second));
            if let Ok(id) = id {
                bad_schedule.cancel(id);
            }
        }
        let bad = evidence(
            at(2),
            &bad_schedule,
            vec![TimerTurn {
                ordinal: 1,
                observed_at: at(15),
                due,
                market: None,
            }],
        );
        assert!(TimerContinuationReceipt::build(&previous, &bad, &scope()).is_err());
        assert!(TimerContinuationReceipt::build(&next, &previous, &scope()).is_err());
    }
}
