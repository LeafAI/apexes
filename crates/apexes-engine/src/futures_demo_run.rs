//! Bounded single-owner USD-M demo strategy orchestration. The runner
//! consumes an already qualified dispatch session and exact demo feed.
//! It does not provision a database, select credentials, resume an armed
//! session, flatten a position, or enable a production/Spot route.
use std::{future::Future, time::Duration};

use apexes_gateway_binance::futures_demo_account::dispatch::{
    DemoCancelOutcome, DemoDispatchError, DemoDispatchOutcome, DemoDispatchSession,
    DemoOperatorSnapshot, DemoSessionUpdate,
};
use apexes_strategy::Strategy;
use tokio::{
    sync::watch,
    time::{Instant, sleep_until, timeout_at},
};

use crate::{
    futures_demo_lifecycle::{DemoLifecycleError, DemoMarketStep, DemoStrategyLifecycle},
    futures_demo_market::{DemoMarketError, DemoMarketFeed, DemoMarketObservation},
};

const MAX_DURATION: Duration = Duration::from_secs(3600);
const MAX_DRAIN: Duration = Duration::from_secs(120);
const DECISION_DEADLINE: Duration = Duration::from_secs(15);
const CALLBACK_DEADLINE: Duration = Duration::from_secs(5);
const MAX_PRIVATE_UPDATES: u64 = 100_000;
const MAX_DRAIN_UPDATES: u64 = 1024;

/// Canceling is an explicit policy choice, not a default. Neither choice
/// permits submitting a compensating order or clearing an armed marker.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DemoDrainPolicy {
    ObserveOnly,
    CancelOwnedOrder,
}

#[derive(Debug, Clone, Copy)]
pub struct DemoRunLimits {
    duration: Duration,
    drain_duration: Duration,
    orders: u64,
    market_events: u64,
    drain_policy: DemoDrainPolicy,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum DemoRunStartError {
    #[error("Futures demo run bounds invalid")]
    Limits,
    #[error("Futures demo run requires matching fresh session and feed")]
    Scope,
    #[error("Futures demo strategy lifecycle initialization refused: {0}")]
    Lifecycle(DemoLifecycleError),
}

impl DemoRunLimits {
    pub fn new(
        duration: Duration,
        drain_duration: Duration,
        orders: u64,
        market_events: u64,
        drain_policy: DemoDrainPolicy,
    ) -> Result<Self, DemoRunStartError> {
        if duration.is_zero()
            || duration > MAX_DURATION
            || drain_duration.is_zero()
            || drain_duration > MAX_DRAIN
            || !(1..=100).contains(&orders)
            || !(1..=100_000).contains(&market_events)
        {
            return Err(DemoRunStartError::Limits);
        }
        Ok(Self {
            duration,
            drain_duration,
            orders,
            market_events,
            drain_policy,
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DemoStopReason {
    Requested,
    Duration,
    OrderLimit,
    MarketLimit,
    PrivateLimit,
    Market(DemoMarketError),
    Dispatch(DemoDispatchError),
    Lifecycle(DemoLifecycleError),
    CallbackDeadline,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DemoDrainResult {
    /// Only a never-armed, quiet observation may release ownership.
    ReadOnlyReleased,
    /// No local working order remains; the armed marker is NOT released.
    ArmedRetained,
    /// Time or observation budget exhausted. No absence inference.
    Unresolved,
    Failed(DemoDispatchError),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DemoCancelResult {
    NotAttempted,
    AlreadySettled,
    Acknowledged,
    Uncertain,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DemoRunCounts {
    pub market_observations: u64,
    pub market_callbacks: u64,
    pub suppressed_market_observations: u64,
    pub dispatch_attempts: u64,
    pub abandoned_decisions: u64,
    pub uncertain_acknowledgments: u64,
    pub private_updates: u64,
    pub terminal_receipts: u64,
    pub terminal_notifications: u64,
}

/// Local reporting only. In particular, an armed flat projection is not
/// evidence that the owner can safely start another session.
#[derive(Debug)]
pub struct DemoRunReport {
    pub reason: DemoStopReason,
    pub drain: DemoDrainResult,
    pub cancellation: DemoCancelResult,
    pub counts: DemoRunCounts,
    pub last_snapshot: DemoOperatorSnapshot,
    pub callback_error: Option<DemoStopReason>,
}

struct Budget {
    limits: DemoRunLimits,
    end: Instant,
    counts: DemoRunCounts,
}

impl Budget {
    fn new(limits: DemoRunLimits, now: Instant) -> Self {
        Self {
            limits,
            end: now + limits.duration,
            counts: DemoRunCounts::default(),
        }
    }
    fn stop(&self, now: Instant, requested: bool, pending: bool) -> Option<DemoStopReason> {
        if requested {
            Some(DemoStopReason::Requested)
        } else if now >= self.end {
            Some(DemoStopReason::Duration)
        } else if self.counts.dispatch_attempts >= self.limits.orders && !pending {
            Some(DemoStopReason::OrderLimit)
        } else if self.counts.market_observations >= self.limits.market_events {
            Some(DemoStopReason::MarketLimit)
        } else if self.counts.private_updates >= MAX_PRIVATE_UPDATES {
            Some(DemoStopReason::PrivateLimit)
        } else {
            None
        }
    }
    fn dispatch_deadline(&self, now: Instant) -> Instant {
        (now + DECISION_DEADLINE).min(self.end)
    }
}

fn requested(stop: &watch::Receiver<bool>) -> bool {
    *stop.borrow() || stop.has_changed().is_err()
}

async fn wait_stop(stop: &mut watch::Receiver<bool>) {
    while !requested(stop) {
        if stop.changed().await.is_err() {
            break;
        }
    }
}

enum Wake {
    Stop(DemoStopReason),
    Private(Result<(), DemoDispatchError>),
    Market(Result<Box<DemoMarketObservation>, DemoMarketError>),
}

/// Only cancellation-safe readiness futures enter this select. No
/// network mutation, callback, or owned database transaction is raced.
async fn wake(
    session: &mut DemoDispatchSession,
    feed: &mut DemoMarketFeed,
    stop: &mut watch::Receiver<bool>,
    end: Instant,
) -> Wake {
    select_readiness(
        session.stage_next_update(),
        feed.next_observation(),
        stop,
        end,
    )
    .await
}

async fn select_readiness(
    private: impl Future<Output = Result<(), DemoDispatchError>>,
    public: impl Future<Output = Result<DemoMarketObservation, DemoMarketError>>,
    stop: &mut watch::Receiver<bool>,
    end: Instant,
) -> Wake {
    if requested(stop) {
        return Wake::Stop(DemoStopReason::Requested);
    }
    if Instant::now() >= end {
        return Wake::Stop(DemoStopReason::Duration);
    }
    tokio::select! {
        biased;
        _ = wait_stop(stop) => Wake::Stop(DemoStopReason::Requested),
        _ = sleep_until(end) => Wake::Stop(DemoStopReason::Duration),
        private = private => Wake::Private(private),
        public = public => Wake::Market(public.map(Box::new)),
    }
}

fn lifecycle_error(error: DemoLifecycleError) -> DemoStopReason {
    DemoStopReason::Lifecycle(error)
}
fn dispatch_error(error: DemoDispatchError) -> DemoStopReason {
    DemoStopReason::Dispatch(error)
}

async fn handle_update<S: Strategy + 'static>(
    update: DemoSessionUpdate,
    lifecycle: &mut DemoStrategyLifecycle<S>,
    counts: &mut DemoRunCounts,
) -> Result<(), DemoStopReason> {
    counts.private_updates += 1;
    if let DemoSessionUpdate::Settled { terminal, .. } = update {
        counts.terminal_receipts += 1;
        // The durable/account receipt remains valid even when its in-memory
        // strategy was abandoned. Never reconstruct or replay callbacks.
        if !lifecycle.stopped() {
            timeout_at(
                Instant::now() + CALLBACK_DEADLINE,
                lifecycle.settle(&terminal),
            )
            .await
            .map_err(|_| DemoStopReason::CallbackDeadline)?
            .map_err(lifecycle_error)?;
            counts.terminal_notifications += 1;
        }
    }
    Ok(())
}

async fn active<S: Strategy + 'static>(
    session: &mut DemoDispatchSession,
    feed: &mut DemoMarketFeed,
    lifecycle: &mut DemoStrategyLifecycle<S>,
    stop: &mut watch::Receiver<bool>,
    budget: &mut Budget,
) -> DemoStopReason {
    loop {
        if let Some(reason) = budget.stop(
            Instant::now(),
            requested(stop),
            lifecycle.has_pending_attempt(),
        ) {
            return reason;
        }
        match wake(session, feed, stop, budget.end).await {
            Wake::Stop(reason) => return reason,
            Wake::Private(Err(error)) => return dispatch_error(error),
            Wake::Private(Ok(())) => {
                let update = match session.process_staged_update().await {
                    Ok(update) => update,
                    Err(error) => return dispatch_error(error),
                };
                if let Err(reason) = handle_update(update, lifecycle, &mut budget.counts).await {
                    return reason;
                }
            }
            Wake::Market(Err(error)) => return DemoStopReason::Market(error),
            Wake::Market(Ok(observation)) => {
                budget.counts.market_observations += 1;
                let now = Instant::now();
                let decision_deadline = budget.dispatch_deadline(now);
                let callback_end = (now + CALLBACK_DEADLINE).min(budget.end);
                let step = match timeout_at(
                    callback_end,
                    lifecycle.observe_market(*observation, session),
                )
                .await
                {
                    Ok(Ok(step)) => step,
                    Ok(Err(error)) => return lifecycle_error(error),
                    Err(_) => return DemoStopReason::CallbackDeadline,
                };
                match step {
                    DemoMarketStep::SuppressedWhileWorking { .. } => {
                        budget.counts.suppressed_market_observations += 1
                    }
                    DemoMarketStep::NoIntent => budget.counts.market_callbacks += 1,
                    DemoMarketStep::Decision(decision) => {
                        budget.counts.market_callbacks += 1;
                        // The intent is already latched in the lifecycle. A
                        // stop here abandons it; it must not be sent later.
                        if requested(stop) {
                            budget.counts.abandoned_decisions += 1;
                            return DemoStopReason::Requested;
                        }
                        if Instant::now() >= budget.end {
                            budget.counts.abandoned_decisions += 1;
                            return DemoStopReason::Duration;
                        }
                        if Instant::now() >= decision_deadline {
                            budget.counts.abandoned_decisions += 1;
                            return dispatch_error(DemoDispatchError::DecisionDeadline);
                        }
                        budget.counts.dispatch_attempts += 1;
                        let outcome = match session
                            .dispatch_before(decision.intent(), decision_deadline.into_std(), stop)
                            .await
                        {
                            Ok(outcome) => outcome,
                            Err(error) => return dispatch_error(error),
                        };
                        if matches!(outcome, DemoDispatchOutcome::Uncertain { .. }) {
                            budget.counts.uncertain_acknowledgments += 1;
                        }
                        if let Err(error) = lifecycle.record_submission(outcome) {
                            return lifecycle_error(error);
                        }
                    }
                }
            }
        }
    }
}

fn remember_callback<S: Strategy + 'static>(
    result: Result<(), DemoStopReason>,
    lifecycle: &mut DemoStrategyLifecycle<S>,
    callback_error: &mut Option<DemoStopReason>,
) {
    if let Err(reason) = result {
        lifecycle.stop();
        if callback_error.is_none() {
            *callback_error = Some(reason);
        }
    }
}

/// Drain at a safe boundary. Never select against an owned reconciliation
/// or cancellation; the drain deadline bounds further waits/admissions,
/// not the already-started gateway transaction. Preserve ambiguity.
async fn drain<S: Strategy + 'static>(
    session: &mut DemoDispatchSession,
    lifecycle: &mut DemoStrategyLifecycle<S>,
    budget: &mut Budget,
    cancellation: &mut DemoCancelResult,
    callback_error: &mut Option<DemoStopReason>,
) -> DemoDrainResult {
    let end = Instant::now() + budget.limits.drain_duration;
    if session.pending_order().is_some() {
        if Instant::now() >= end {
            return DemoDrainResult::Unresolved;
        }
        if budget.limits.drain_policy == DemoDrainPolicy::CancelOwnedOrder {
            match session.cancel_pending().await {
                Ok(DemoCancelOutcome::AlreadySettled(update)) => {
                    *cancellation = DemoCancelResult::AlreadySettled;
                    let result = handle_update(*update, lifecycle, &mut budget.counts).await;
                    remember_callback(result, lifecycle, callback_error);
                }
                Ok(DemoCancelOutcome::Acknowledged { .. }) => {
                    *cancellation = DemoCancelResult::Acknowledged
                }
                Ok(DemoCancelOutcome::Uncertain { .. }) => {
                    *cancellation = DemoCancelResult::Uncertain
                }
                Err(error) => return DemoDrainResult::Failed(error),
            }
        }
        // One authenticated lookup, never a second submission/cancel. If
        // still working, only positive private observations may settle it.
        if session.pending_order().is_some() && Instant::now() < end {
            match session.reconcile_pending().await {
                Ok(update) => {
                    let result = handle_update(update, lifecycle, &mut budget.counts).await;
                    remember_callback(result, lifecycle, callback_error);
                }
                Err(error) => return DemoDrainResult::Failed(error),
            }
        }
    }
    for _ in 0..MAX_DRAIN_UPDATES {
        match session.drain_quiet() {
            Ok(true) => {
                return if session.operator_snapshot().durable_unresolved {
                    DemoDrainResult::ArmedRetained
                } else {
                    DemoDrainResult::ReadOnlyReleased
                };
            }
            Ok(false) => {}
            Err(error) => return DemoDrainResult::Failed(error),
        }
        if Instant::now() >= end {
            return DemoDrainResult::Unresolved;
        }
        match timeout_at(end, session.stage_next_update()).await {
            Ok(Ok(())) => {}
            Ok(Err(DemoDispatchError::OrderDeadline)) | Err(_) => {
                return DemoDrainResult::Unresolved;
            }
            Ok(Err(error)) => return DemoDrainResult::Failed(error),
        }
        match session.process_staged_update().await {
            Ok(update) => {
                let result = handle_update(update, lifecycle, &mut budget.counts).await;
                remember_callback(result, lifecycle, callback_error);
            }
            Err(error) => return DemoDrainResult::Failed(error),
        }
    }
    DemoDrainResult::Unresolved
}

/// Consume a qualified session, its specific feed, and the retained
/// strategy. There is no automatic restart, session adoption, or release
/// of armed ownership. A caller cancellation drops the owned resources;
/// it is not an orderly stop. Use the stop channel for graceful drain.
pub async fn run_demo_strategy<S: Strategy + 'static>(
    mut session: DemoDispatchSession,
    mut feed: DemoMarketFeed,
    strategy: S,
    limits: DemoRunLimits,
    mut stop: watch::Receiver<bool>,
) -> Result<DemoRunReport, DemoRunStartError> {
    if !feed.matches_session(&session) || session.strategy_startup_wallet().is_none() {
        return Err(DemoRunStartError::Scope);
    }
    let mut lifecycle =
        DemoStrategyLifecycle::new(strategy, &session).map_err(DemoRunStartError::Lifecycle)?;
    let mut budget = Budget::new(limits, Instant::now());
    let reason = active(
        &mut session,
        &mut feed,
        &mut lifecycle,
        &mut stop,
        &mut budget,
    )
    .await;
    feed.stop();
    session.begin_drain();
    let mut callback_error = None;
    if matches!(
        reason,
        DemoStopReason::Lifecycle(_) | DemoStopReason::CallbackDeadline
    ) {
        lifecycle.stop();
        callback_error = Some(reason);
    }
    let mut cancellation = DemoCancelResult::NotAttempted;
    let mut result = drain(
        &mut session,
        &mut lifecycle,
        &mut budget,
        &mut cancellation,
        &mut callback_error,
    )
    .await;
    let last_snapshot = session.operator_snapshot();
    lifecycle.stop();
    // Never advertise a release before it actually succeeds.
    if result == DemoDrainResult::ReadOnlyReleased {
        if let Err(error) = session.finish_read_only().await {
            result = DemoDrainResult::Failed(error);
        }
    }
    Ok(DemoRunReport {
        reason,
        drain: result,
        cancellation,
        counts: budget.counts,
        last_snapshot,
        callback_error,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::future::{pending, ready};

    fn limits() -> DemoRunLimits {
        DemoRunLimits::new(
            Duration::from_secs(60),
            Duration::from_secs(20),
            2,
            10,
            DemoDrainPolicy::ObserveOnly,
        )
        .unwrap()
    }

    #[test]
    fn rejects_unbounded_runtime_drain_order_and_event_limits() {
        for (duration, drain, orders, events) in [
            (Duration::ZERO, Duration::from_secs(1), 1, 1),
            (
                MAX_DURATION + Duration::from_secs(1),
                Duration::from_secs(1),
                1,
                1,
            ),
            (Duration::from_secs(1), Duration::ZERO, 1, 1),
            (
                Duration::from_secs(1),
                MAX_DRAIN + Duration::from_secs(1),
                1,
                1,
            ),
            (Duration::from_secs(1), Duration::from_secs(1), 0, 1),
            (Duration::from_secs(1), Duration::from_secs(1), 101, 1),
            (Duration::from_secs(1), Duration::from_secs(1), 1, 0),
            (Duration::from_secs(1), Duration::from_secs(1), 1, 100_001),
        ] {
            assert!(matches!(
                DemoRunLimits::new(
                    duration,
                    drain,
                    orders,
                    events,
                    DemoDrainPolicy::ObserveOnly
                ),
                Err(DemoRunStartError::Limits)
            ));
        }
        assert!(
            DemoRunLimits::new(
                MAX_DURATION,
                MAX_DRAIN,
                100,
                100_000,
                DemoDrainPolicy::CancelOwnedOrder
            )
            .is_ok()
        );
    }

    #[test]
    fn order_budget_waits_for_positive_settlement_but_not_past_other_bounds() {
        let now = Instant::now();
        let mut budget = Budget::new(limits(), now);
        assert_eq!(budget.stop(now, false, false), None);
        budget.counts.dispatch_attempts = 2;
        assert_eq!(budget.stop(now, false, true), None);
        assert_eq!(
            budget.stop(now, false, false),
            Some(DemoStopReason::OrderLimit)
        );
        assert_eq!(
            budget.stop(budget.end, false, true),
            Some(DemoStopReason::Duration)
        );
        assert_eq!(
            budget.stop(now, true, true),
            Some(DemoStopReason::Requested)
        );
        budget.counts.market_observations = 10;
        assert_eq!(
            budget.stop(now, false, true),
            Some(DemoStopReason::MarketLimit)
        );
    }

    #[test]
    fn private_budget_and_suppressed_market_observations_are_bounded() {
        let now = Instant::now();
        let mut budget = Budget::new(limits(), now);
        budget.counts.private_updates = MAX_PRIVATE_UPDATES;
        assert_eq!(
            budget.stop(now, false, false),
            Some(DemoStopReason::PrivateLimit)
        );
        budget.counts.market_observations = 10;
        budget.counts.suppressed_market_observations = 10;
        assert_eq!(
            budget.stop(now, false, true),
            Some(DemoStopReason::MarketLimit)
        );
        assert_eq!(budget.counts.market_callbacks, 0);
    }

    #[test]
    fn decision_deadline_never_extends_run_window() {
        let now = Instant::now();
        let budget = Budget::new(limits(), now);
        assert_eq!(budget.dispatch_deadline(now), now + DECISION_DEADLINE);
        assert_eq!(
            budget.dispatch_deadline(budget.end - Duration::from_secs(1)),
            budget.end
        );
    }

    #[tokio::test]
    async fn private_readiness_takes_precedence_over_public_observation() {
        let (_tx, mut stop) = watch::channel(false);
        let result = select_readiness(
            ready(Ok(())),
            ready(Err(DemoMarketError::Transport)),
            &mut stop,
            Instant::now() + Duration::from_secs(10),
        )
        .await;
        assert!(matches!(result, Wake::Private(Ok(()))));
    }

    #[tokio::test]
    async fn requested_stop_precedes_both_ready_feeds() {
        let (_tx, mut stop) = watch::channel(true);
        let result = select_readiness(
            ready(Ok(())),
            ready(Err(DemoMarketError::Transport)),
            &mut stop,
            Instant::now() + Duration::from_secs(10),
        )
        .await;
        assert!(matches!(result, Wake::Stop(DemoStopReason::Requested)));
    }

    #[tokio::test]
    async fn closed_stop_channel_is_a_stop_not_permission_to_run() {
        let (tx, mut stop) = watch::channel(false);
        assert!(!requested(&stop));
        drop(tx);
        assert!(requested(&stop));
        let result = select_readiness(
            pending(),
            pending(),
            &mut stop,
            Instant::now() + Duration::from_secs(10),
        )
        .await;
        assert!(matches!(result, Wake::Stop(DemoStopReason::Requested)));
    }

    #[tokio::test(start_paused = true)]
    async fn deadline_precedes_ready_mutating_boundary_and_wakes_idle_feeds() {
        let (_tx, mut stop) = watch::channel(false);
        let result = select_readiness(
            ready(Ok(())),
            ready(Err(DemoMarketError::Transport)),
            &mut stop,
            Instant::now(),
        )
        .await;
        assert!(matches!(result, Wake::Stop(DemoStopReason::Duration)));
        let result = select_readiness(
            pending(),
            pending(),
            &mut stop,
            Instant::now() + Duration::from_secs(1),
        )
        .await;
        assert!(matches!(result, Wake::Stop(DemoStopReason::Duration)));
    }

    #[tokio::test]
    async fn public_transport_failure_is_distinct_from_private_failure() {
        let (_tx, mut stop) = watch::channel(false);
        let result = select_readiness(
            pending(),
            ready(Err(DemoMarketError::Transport)),
            &mut stop,
            Instant::now() + Duration::from_secs(1),
        )
        .await;
        assert!(matches!(
            result,
            Wake::Market(Err(DemoMarketError::Transport))
        ));
        let result = select_readiness(
            ready(Err(DemoDispatchError::OrderDeadline)),
            pending(),
            &mut stop,
            Instant::now() + Duration::from_secs(1),
        )
        .await;
        assert!(matches!(
            result,
            Wake::Private(Err(DemoDispatchError::OrderDeadline))
        ));
    }
}
