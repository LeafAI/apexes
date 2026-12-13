//! Bounded single-owner USD-M demo strategy orchestration. The runner
//! consumes an already qualified dispatch session and exact demo feed.
//! It does not provision a database, select credentials, resume an armed
//! session, flatten a position, or enable a production/Spot route.
use chrono::Utc;
use rust_decimal::Decimal;
use std::{future::Future, time::Duration};

use apexes_gateway_binance::futures_demo_account::dispatch::{
    DemoCancelOutcome, DemoDispatchError, DemoDispatchOutcome, DemoDispatchSession,
    DemoOperatorSnapshot, DemoSessionUpdate,
};
use apexes_strategy::{OrderIntent, Strategy};
use tokio::{
    sync::watch,
    time::{Instant, sleep_until, timeout_at},
};

use crate::{
    futures_demo_lifecycle::{DemoLifecycleError, DemoMarketStep, DemoStrategyLifecycle},
    futures_demo_market::{DemoMarketError, DemoMarketFeed, DemoMarketObservation},
    futures_demo_v7_runtime::{NativeV7, V7Runtime},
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

const UTC_DAY_MS: i64 = 86_400_000;

/// Exact decimal UTC-day wallet-delta loss circuit breaker.
/// Uses reconciled exchange wallet balances (capturing realized PnL, fees,
/// and funding in a single authoritative figure) and fails closed once
/// `latest_wallet - baseline_wallet <= -limit_usdt` for the current UTC day.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DailyLossGuard {
    limit_usdt: Decimal,
    utc_day: Option<i64>,
    baseline_wallet: Option<Decimal>,
    latest_wallet: Option<Decimal>,
}

impl DailyLossGuard {
    pub fn new(limit_usdt: Decimal) -> Result<Self, DemoRunStartError> {
        if limit_usdt <= Decimal::ZERO {
            return Err(DemoRunStartError::Limits);
        }
        Ok(Self {
            limit_usdt: limit_usdt.normalize(),
            utc_day: None,
            baseline_wallet: None,
            latest_wallet: None,
        })
    }

    pub fn update_wallet(&mut self, ts_ms: i64, wallet_usdt: Decimal) {
        let day = ts_ms.div_euclid(UTC_DAY_MS);
        match self.utc_day {
            Some(current) if day < current => (),
            Some(current) if day == current => {
                self.latest_wallet = Some(wallet_usdt);
            }
            _ => {
                self.utc_day = Some(day);
                self.baseline_wallet = Some(wallet_usdt);
                self.latest_wallet = Some(wallet_usdt);
            }
        }
    }

    pub fn breached(&self, ts_ms: i64) -> bool {
        let day = ts_ms.div_euclid(UTC_DAY_MS);
        match (self.utc_day, self.baseline_wallet, self.latest_wallet) {
            (Some(current), Some(baseline), Some(latest)) if current == day => {
                latest - baseline <= -self.limit_usdt
            }
            _ => false,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DemoRunLimits {
    duration: Duration,
    drain_duration: Duration,
    orders: u64,
    market_events: u64,
    drain_policy: DemoDrainPolicy,
    native_v7: bool,
    max_daily_loss_usdt: Option<Decimal>,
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
            native_v7: false,
            max_daily_loss_usdt: None,
        })
    }
    pub fn new_v7(
        duration: Duration,
        drain_duration: Duration,
        orders: u64,
        market_events: u64,
        drain_policy: DemoDrainPolicy,
    ) -> Result<Self, DemoRunStartError> {
        // Income window is bounded to seven days. Retain a full day of
        // safety margin for observation/drain timing.
        if duration.is_zero()
            || duration > Duration::from_secs(6 * 86400)
            || drain_duration.is_zero()
            || drain_duration > MAX_DRAIN
            || !(1..=20).contains(&orders)
            || !(1..=50_000_000).contains(&market_events)
        {
            return Err(DemoRunStartError::Limits);
        }
        Ok(Self {
            duration,
            drain_duration,
            orders,
            market_events,
            drain_policy,
            native_v7: true,
            max_daily_loss_usdt: None,
        })
    }

    pub fn with_max_daily_loss_usdt(mut self, limit: Decimal) -> Result<Self, DemoRunStartError> {
        if limit <= Decimal::ZERO {
            return Err(DemoRunStartError::Limits);
        }
        self.max_daily_loss_usdt = Some(limit.normalize());
        Ok(self)
    }

    pub fn max_daily_loss_usdt(&self) -> Option<Decimal> {
        self.max_daily_loss_usdt
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DemoStopReason {
    Requested,
    Duration,
    OrderLimit,
    MarketLimit,
    PrivateLimit,
    DailyLossLimit,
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

enum Wake<T> {
    Stop(DemoStopReason),
    Private(Result<(), DemoDispatchError>),
    Market(Result<Box<T>, DemoMarketError>),
}

/// Only cancellation-safe readiness futures enter this select. No
/// network mutation, callback, or owned database transaction is raced.
async fn select_readiness<T>(
    private: impl Future<Output = Result<(), DemoDispatchError>>,
    public: impl Future<Output = Result<T, DemoMarketError>>,
    stop: &mut watch::Receiver<bool>,
    end: Instant,
) -> Wake<T> {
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

// Private, statically dispatched adapter. The only non-test implementation
// owns the concrete sealed gateway, market feed and strategy lifecycle.
// There is no public injection point or alternative transport in production.
enum RunStep {
    NoIntent,
    Suppressed,
    Decision(Box<OrderIntent>),
}
enum RunCancel<U> {
    AlreadySettled(Box<U>),
    Acknowledged,
    Uncertain,
}
trait RunDriver: Sized {
    type Observation;
    type Update;

    async fn wake(
        &mut self,
        stop: &mut watch::Receiver<bool>,
        end: Instant,
    ) -> Wake<Self::Observation>;
    async fn stage(&mut self) -> Result<(), DemoDispatchError>;
    async fn process(&mut self) -> Result<Self::Update, DemoDispatchError>;
    async fn observe(
        &mut self,
        observation: Self::Observation,
    ) -> Result<RunStep, DemoLifecycleError>;
    async fn dispatch(
        &mut self,
        intent: &OrderIntent,
        deadline: Instant,
        stop: &watch::Receiver<bool>,
    ) -> Result<DemoDispatchOutcome, DemoDispatchError>;
    fn record_submission(&mut self, outcome: DemoDispatchOutcome)
    -> Result<(), DemoLifecycleError>;
    fn pending_attempt(&self) -> bool;
    fn pending_order(&self) -> bool;
    fn stopped(&self) -> bool;
    fn daily_loss_breached(&self, _intent: &OrderIntent) -> bool {
        false
    }
    fn abandon(&mut self);
    fn begin_drain(&mut self);
    fn quiet(&self) -> Result<bool, DemoDispatchError>;
    fn snapshot(&self) -> DemoOperatorSnapshot;
    async fn cancel(&mut self) -> Result<RunCancel<Self::Update>, DemoDispatchError>;
    async fn reconcile(&mut self) -> Result<Self::Update, DemoDispatchError>;
    fn terminal(update: &Self::Update) -> bool;
    async fn settle(&mut self, update: Self::Update) -> Result<(), DemoLifecycleError>;
    async fn finish_read_only(self) -> Result<(), DemoDispatchError>;
}

struct OwnedRun<S> {
    session: DemoDispatchSession,
    feed: DemoMarketFeed,
    lifecycle: DemoStrategyLifecycle<S>,
    v7: Option<V7Runtime>,
    daily_loss: Option<DailyLossGuard>,
}
impl<S: Strategy + 'static> RunDriver for OwnedRun<S> {
    type Observation = DemoMarketObservation;
    type Update = DemoSessionUpdate;

    async fn wake(
        &mut self,
        stop: &mut watch::Receiver<bool>,
        end: Instant,
    ) -> Wake<Self::Observation> {
        select_readiness(
            self.session.stage_next_update(),
            self.feed.next_observation(),
            stop,
            end,
        )
        .await
    }
    async fn stage(&mut self) -> Result<(), DemoDispatchError> {
        self.session.stage_next_update().await
    }
    async fn process(&mut self) -> Result<Self::Update, DemoDispatchError> {
        let update = self.session.process_staged_update().await?;
        if let DemoSessionUpdate::FundingSettled(receipt) = &update {
            self.lifecycle
                .settle_v7_funding(receipt)
                .map_err(|_| DemoDispatchError::Durable)?;
            if let Some(v7) = &mut self.v7 {
                v7.invalidate_account();
            }
        }
        Ok(update)
    }
    async fn observe(
        &mut self,
        observation: Self::Observation,
    ) -> Result<RunStep, DemoLifecycleError> {
        if let Some(v7) = &mut self.v7 {
            v7.accept(&observation);
        }
        match self
            .lifecycle
            .observe_market(observation, &self.session)
            .await?
        {
            DemoMarketStep::NoIntent => {
                if let Some(v7) = &mut self.v7
                    && let Some(intent) = v7.step(&mut self.session, &mut self.lifecycle).await?
                {
                    return Ok(RunStep::Decision(Box::new(intent)));
                }
                Ok(RunStep::NoIntent)
            }
            DemoMarketStep::SuppressedWhileWorking { .. } => Ok(RunStep::Suppressed),
            DemoMarketStep::Decision(decision) => {
                if self.v7.is_some() {
                    return Err(DemoLifecycleError::Decision);
                }
                Ok(RunStep::Decision(Box::new(decision.intent().clone())))
            }
        }
    }
    async fn dispatch(
        &mut self,
        intent: &OrderIntent,
        deadline: Instant,
        stop: &watch::Receiver<bool>,
    ) -> Result<DemoDispatchOutcome, DemoDispatchError> {
        self.session
            .dispatch_before(intent, deadline.into_std(), stop)
            .await
    }
    fn record_submission(
        &mut self,
        outcome: DemoDispatchOutcome,
    ) -> Result<(), DemoLifecycleError> {
        self.lifecycle.record_submission(outcome)
    }
    fn pending_attempt(&self) -> bool {
        self.lifecycle.has_pending_attempt()
    }
    fn pending_order(&self) -> bool {
        self.session.pending_order().is_some()
    }
    fn stopped(&self) -> bool {
        self.lifecycle.stopped()
    }
    fn daily_loss_breached(&self, intent: &OrderIntent) -> bool {
        !intent.reduce_only
            && self
                .daily_loss
                .as_ref()
                .is_some_and(|guard| guard.breached(Utc::now().timestamp_millis()))
    }
    fn abandon(&mut self) {
        self.lifecycle.stop();
    }
    fn begin_drain(&mut self) {
        self.feed.stop();
        self.session.begin_drain();
    }
    fn quiet(&self) -> Result<bool, DemoDispatchError> {
        self.session.drain_quiet()
    }
    fn snapshot(&self) -> DemoOperatorSnapshot {
        self.session.operator_snapshot()
    }
    async fn cancel(&mut self) -> Result<RunCancel<Self::Update>, DemoDispatchError> {
        Ok(match self.session.cancel_pending().await? {
            DemoCancelOutcome::AlreadySettled(update) => RunCancel::AlreadySettled(update),
            DemoCancelOutcome::Acknowledged { .. } => RunCancel::Acknowledged,
            DemoCancelOutcome::Uncertain { .. } => RunCancel::Uncertain,
        })
    }
    async fn reconcile(&mut self) -> Result<Self::Update, DemoDispatchError> {
        self.session.reconcile_pending().await
    }
    fn terminal(update: &Self::Update) -> bool {
        matches!(update, DemoSessionUpdate::Settled { .. })
    }
    async fn settle(&mut self, update: Self::Update) -> Result<(), DemoLifecycleError> {
        if let DemoSessionUpdate::Settled { terminal, .. } = update {
            if let Some(guard) = self.daily_loss.as_mut() {
                guard.update_wallet(
                    Utc::now().timestamp_millis(),
                    terminal.account().wallet_usdt,
                );
            }
            self.lifecycle.settle(&terminal).await
        } else {
            Err(DemoLifecycleError::Evidence)
        }
    }
    async fn finish_read_only(self) -> Result<(), DemoDispatchError> {
        self.session.finish_read_only().await
    }
}

async fn handle_update<D: RunDriver>(
    update: D::Update,
    driver: &mut D,
    counts: &mut DemoRunCounts,
) -> Result<(), DemoStopReason> {
    counts.private_updates += 1;
    if D::terminal(&update) {
        counts.terminal_receipts += 1;
        // Never reconstruct callbacks from a partial update or abandoned script.
        if !driver.stopped() {
            timeout_at(Instant::now() + CALLBACK_DEADLINE, driver.settle(update))
                .await
                .map_err(|_| DemoStopReason::CallbackDeadline)?
                .map_err(lifecycle_error)?;
            counts.terminal_notifications += 1;
        }
    }
    Ok(())
}

async fn active<D: RunDriver>(
    driver: &mut D,
    stop: &mut watch::Receiver<bool>,
    budget: &mut Budget,
) -> DemoStopReason {
    loop {
        if let Some(reason) = budget.stop(Instant::now(), requested(stop), driver.pending_attempt())
        {
            return reason;
        }
        match driver.wake(stop, budget.end).await {
            Wake::Stop(reason) => return reason,
            Wake::Private(Err(error)) => return dispatch_error(error),
            Wake::Private(Ok(())) => {
                let update = match driver.process().await {
                    Ok(update) => update,
                    Err(error) => return dispatch_error(error),
                };
                if let Err(reason) = handle_update(update, driver, &mut budget.counts).await {
                    return reason;
                }
            }
            Wake::Market(Err(error)) => return DemoStopReason::Market(error),
            Wake::Market(Ok(observation)) => {
                budget.counts.market_observations += 1;
                let now = Instant::now();
                let decision_deadline = budget.dispatch_deadline(now);
                let callback_end = (now
                    + if budget.limits.native_v7 {
                        Duration::from_secs(30)
                    } else {
                        CALLBACK_DEADLINE
                    })
                .min(budget.end);
                let step = match timeout_at(callback_end, driver.observe(*observation)).await {
                    Ok(Ok(step)) => step,
                    Ok(Err(error)) => return lifecycle_error(error),
                    Err(_) => return DemoStopReason::CallbackDeadline,
                };
                match step {
                    RunStep::Suppressed => budget.counts.suppressed_market_observations += 1,
                    RunStep::NoIntent => budget.counts.market_callbacks += 1,
                    RunStep::Decision(intent) => {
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
                        if driver.daily_loss_breached(&intent) {
                            budget.counts.abandoned_decisions += 1;
                            return DemoStopReason::DailyLossLimit;
                        }
                        budget.counts.dispatch_attempts += 1;
                        let outcome = match driver.dispatch(&intent, decision_deadline, stop).await
                        {
                            Ok(outcome) => outcome,
                            Err(error) => return dispatch_error(error),
                        };
                        if matches!(outcome, DemoDispatchOutcome::Uncertain { .. }) {
                            budget.counts.uncertain_acknowledgments += 1;
                        }
                        if let Err(error) = driver.record_submission(outcome) {
                            return lifecycle_error(error);
                        }
                    }
                }
            }
        }
    }
}

fn remember_callback<D: RunDriver>(
    result: Result<(), DemoStopReason>,
    driver: &mut D,
    callback_error: &mut Option<DemoStopReason>,
) {
    if let Err(reason) = result {
        driver.abandon();
        if callback_error.is_none() {
            *callback_error = Some(reason);
        }
    }
}

/// Drain at a safe boundary. Never select against an owned reconciliation
/// or cancellation; the drain deadline bounds further waits/admissions,
/// not the already-started gateway transaction. Preserve ambiguity.
async fn drain<D: RunDriver>(
    driver: &mut D,
    budget: &mut Budget,
    cancellation: &mut DemoCancelResult,
    callback_error: &mut Option<DemoStopReason>,
) -> DemoDrainResult {
    let end = Instant::now() + budget.limits.drain_duration;
    if driver.pending_order() {
        if Instant::now() >= end {
            return DemoDrainResult::Unresolved;
        }
        if budget.limits.drain_policy == DemoDrainPolicy::CancelOwnedOrder {
            match driver.cancel().await {
                Ok(RunCancel::AlreadySettled(update)) => {
                    *cancellation = DemoCancelResult::AlreadySettled;
                    let result = handle_update(*update, driver, &mut budget.counts).await;
                    remember_callback(result, driver, callback_error);
                }
                Ok(RunCancel::Acknowledged) => *cancellation = DemoCancelResult::Acknowledged,
                Ok(RunCancel::Uncertain) => *cancellation = DemoCancelResult::Uncertain,
                Err(error) => return DemoDrainResult::Failed(error),
            }
        }
        // One authenticated lookup, never a second submission/cancel. If
        // still working, only positive private observations may settle it.
        if driver.pending_order() && Instant::now() < end {
            match driver.reconcile().await {
                Ok(update) => {
                    let result = handle_update(update, driver, &mut budget.counts).await;
                    remember_callback(result, driver, callback_error);
                }
                Err(error) => return DemoDrainResult::Failed(error),
            }
        }
    }
    for _ in 0..MAX_DRAIN_UPDATES {
        match driver.quiet() {
            Ok(true) => {
                return if driver.snapshot().durable_unresolved {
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
        match timeout_at(end, driver.stage()).await {
            Ok(Ok(())) => {}
            Ok(Err(DemoDispatchError::OrderDeadline)) | Err(_) => {
                return DemoDrainResult::Unresolved;
            }
            Ok(Err(error)) => return DemoDrainResult::Failed(error),
        }
        match driver.process().await {
            Ok(update) => {
                let result = handle_update(update, driver, &mut budget.counts).await;
                remember_callback(result, driver, callback_error);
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
fn init_daily_loss(
    session: &DemoDispatchSession,
    limits: DemoRunLimits,
) -> Result<Option<DailyLossGuard>, DemoRunStartError> {
    limits
        .max_daily_loss_usdt
        .map(|limit| {
            let mut guard = DailyLossGuard::new(limit)?;
            let now = Utc::now();
            if let Ok(Some(acct)) = session.strategy_quiescent_account(now) {
                guard.update_wallet(now.timestamp_millis(), acct.amounts().wallet_usdt);
            }
            Ok(guard)
        })
        .transpose()
}

pub async fn run_demo_strategy<S: Strategy + 'static>(
    session: DemoDispatchSession,
    feed: DemoMarketFeed,
    strategy: S,
    limits: DemoRunLimits,
    stop: watch::Receiver<bool>,
) -> Result<DemoRunReport, DemoRunStartError> {
    if limits.native_v7
        || !feed.matches_session(&session)
        || session.strategy_startup_wallet().is_none()
    {
        return Err(DemoRunStartError::Scope);
    }
    let lifecycle =
        DemoStrategyLifecycle::new(strategy, &session).map_err(DemoRunStartError::Lifecycle)?;
    let daily_loss = init_daily_loss(&session, limits)?;
    Ok(run_owned(
        OwnedRun {
            session,
            feed,
            lifecycle,
            v7: None,
            daily_loss,
        },
        limits,
        stop,
    )
    .await)
}

/// Explicit native V7 run, using the original dispatch and terminal
/// callback loop. No automatic restart or alternate transport.
pub async fn run_v7_strategy(
    mut session: DemoDispatchSession,
    directory: std::path::PathBuf,
    limits: DemoRunLimits,
    stop: watch::Receiver<bool>,
) -> Result<DemoRunReport, DemoRunStartError> {
    if !limits.native_v7 || session.strategy_startup_wallet().is_none() {
        return Err(DemoRunStartError::Scope);
    }
    let v7 = V7Runtime::new(
        session.environment(),
        session.strategy_binding().symbol(),
        directory,
    )
    .await
    .map_err(DemoRunStartError::Lifecycle)?;
    session
        .enable_v7_funding()
        .await
        .map_err(|_| DemoRunStartError::Scope)?;
    let feed = DemoMarketFeed::connect_direct(&session)
        .await
        .map_err(|_| DemoRunStartError::Scope)?;
    let mut lifecycle =
        DemoStrategyLifecycle::new(NativeV7, &session).map_err(DemoRunStartError::Lifecycle)?;
    lifecycle
        .enable_v7_funding(&session)
        .map_err(DemoRunStartError::Lifecycle)?;
    let daily_loss = init_daily_loss(&session, limits)?;
    Ok(run_owned(
        OwnedRun {
            session,
            feed,
            lifecycle,
            v7: Some(v7),
            daily_loss,
        },
        limits,
        stop,
    )
    .await)
}

/// Explicit continuation only after the native authenticated restart gate.
pub async fn resume_v7_strategy(
    mut session: DemoDispatchSession,
    directory: std::path::PathBuf,
    previous: crate::futures_demo_v7_checkpoint::SelectedCheckpoint,
    mut limits: DemoRunLimits,
    stop: watch::Receiver<bool>,
) -> Result<DemoRunReport, DemoRunStartError> {
    if !limits.native_v7 || !session.v7_enabled() {
        return Err(DemoRunStartError::Scope);
    }
    let evidence = session
        .v7_runtime_evidence()
        .await
        .map_err(|_| DemoRunStartError::Scope)?;
    let prior_orders = evidence.orders.len() as u64;
    if limits.orders <= prior_orders {
        return Err(DemoRunStartError::Limits);
    }
    limits.orders -= prior_orders;
    let baseline = evidence
        .startup_baseline
        .as_ref()
        .ok_or(DemoRunStartError::Scope)?;
    let age = chrono::Utc::now()
        .timestamp_millis()
        .saturating_sub(baseline.observed_at_ms);
    if age < 0 || age.saturating_add(limits.duration.as_millis() as i64) >= 48 * 3600 * 1000 {
        return Err(DemoRunStartError::Limits);
    }
    let lifecycle = DemoStrategyLifecycle::restore_v7_reconciled(
        NativeV7,
        &session,
        &evidence,
        previous.record(),
    )
    .map_err(DemoRunStartError::Lifecycle)?;
    let v7 = V7Runtime::resume(
        session.environment(),
        session.strategy_binding().symbol(),
        directory,
        previous,
        &evidence,
    )
    .await
    .map_err(DemoRunStartError::Lifecycle)?;
    let feed = DemoMarketFeed::connect_v7_resumed_direct(&session)
        .await
        .map_err(|_| DemoRunStartError::Scope)?;
    let daily_loss = init_daily_loss(&session, limits)?;
    Ok(run_owned(
        OwnedRun {
            session,
            feed,
            lifecycle,
            v7: Some(v7),
            daily_loss,
        },
        limits,
        stop,
    )
    .await)
}

async fn run_owned<D: RunDriver>(
    mut driver: D,
    limits: DemoRunLimits,
    mut stop: watch::Receiver<bool>,
) -> DemoRunReport {
    let mut budget = Budget::new(limits, Instant::now());
    let reason = active(&mut driver, &mut stop, &mut budget).await;
    driver.begin_drain();
    let mut callback_error = None;
    if matches!(
        reason,
        DemoStopReason::Lifecycle(_) | DemoStopReason::CallbackDeadline
    ) {
        driver.abandon();
        callback_error = Some(reason);
    }
    let mut cancellation = DemoCancelResult::NotAttempted;
    let mut result = drain(
        &mut driver,
        &mut budget,
        &mut cancellation,
        &mut callback_error,
    )
    .await;
    let last_snapshot = driver.snapshot();
    driver.abandon();
    // Never advertise a release before it actually succeeds.
    if result == DemoDrainResult::ReadOnlyReleased
        && let Err(error) = driver.finish_read_only().await
    {
        result = DemoDrainResult::Failed(error);
    }
    DemoRunReport {
        reason,
        drain: result,
        cancellation,
        counts: budget.counts,
        last_snapshot,
        callback_error,
    }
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
        let result = select_readiness::<DemoMarketObservation>(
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
        let result = select_readiness::<DemoMarketObservation>(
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
        let result = select_readiness::<DemoMarketObservation>(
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
        let result = select_readiness::<DemoMarketObservation>(
            ready(Ok(())),
            ready(Err(DemoMarketError::Transport)),
            &mut stop,
            Instant::now(),
        )
        .await;
        assert!(matches!(result, Wake::Stop(DemoStopReason::Duration)));
        let result = select_readiness::<DemoMarketObservation>(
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
        let result = select_readiness::<DemoMarketObservation>(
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
        let result = select_readiness::<DemoMarketObservation>(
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

#[cfg(test)]
mod offline;
