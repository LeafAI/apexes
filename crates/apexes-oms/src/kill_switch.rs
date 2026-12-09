//! [`KillSwitch`]: a process-wide trading halt shared between the order
//! manager (which rejects new orders while engaged), the live loop's
//! cancel-all task, a staleness watchdog, and the engine's control
//! endpoint. Deliberately independent of the market-event loop: a
//! halt must work precisely when no market events are arriving.

use crate::open_order_query_health::{Product, QueryKind, Stamp, Tracker};
use apexes_strategy::OpenOrderQueryOutcome;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Instant;

use tokio::sync::Notify;

/// F01.05: session readiness is independent of the emergency cancellation
/// signal. A fault is latched until a new session completes recovery.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SessionPhase {
    Initializing,
    Reconciling,
    Running,
    Degraded,
    Halted,
}

impl SessionPhase {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Initializing => "Initializing",
            Self::Reconciling => "Reconciling",
            Self::Running => "Running",
            Self::Degraded => "Degraded",
            Self::Halted => "Halted",
        }
    }
}

#[derive(Debug, Clone)]
struct Health {
    phase: SessionPhase,
    reason: String,
    open_order_queries: Tracker,
    user_streams: crate::user_stream_health::Tracker,
    promotion_handoff: PromotionHandoff,
}

#[derive(Debug, Clone, Copy, Default)]
enum PromotionHandoff {
    #[default]
    NotRequired,
    Pending,
    Verified(Instant),
    Consumed,
    Refused,
}

#[derive(Debug, Default)]
enum PromotionAuthority {
    #[default]
    Unrestricted,
    Fresh(Instant),
    Lost,
}

#[derive(Debug, Default)]
pub struct KillSwitch {
    engaged: AtomicBool,
    promotion_authority: Mutex<PromotionAuthority>,
    flatten_requested: AtomicBool,
    shutdown_cancel_requested: AtomicBool,
    shutdown_cancel_ready: AtomicBool,
    spot_unwind_request: Mutex<Option<Option<String>>>,
    spot_unwind_notify: Notify,
    reason: Mutex<Option<String>>,
    notify: Notify,
    health: Mutex<Option<Health>>,
}

impl KillSwitch {
    pub fn new() -> Self {
        Self::default()
    }

    /// Live engines opt in; library callers retain legacy behavior.
    pub fn managed() -> Self {
        Self {
            health: Mutex::new(Some(Health {
                phase: SessionPhase::Initializing,
                reason: "initializing live dependencies".into(),
                open_order_queries: Tracker::default(),
                user_streams: Default::default(),
                promotion_handoff: PromotionHandoff::NotRequired,
            })),
            ..Self::default()
        }
    }

    fn health_lock(&self) -> std::sync::MutexGuard<'_, Option<Health>> {
        self.health.lock().unwrap_or_else(|p| p.into_inner())
    }

    pub fn phase(&self) -> Option<SessionPhase> {
        self.health_lock().as_ref().map(|h| h.phase)
    }

    pub fn health_reason(&self) -> Option<String> {
        if self.shutdown_cancel_requested() {
            return Some(if self.shutdown_cancel_ready() {
                "cancel-and-stop: scoped readback complete".into()
            } else {
                "cancel-and-stop: awaiting scoped cancellation readback".into()
            });
        }
        if !self.promotion_authority_valid() {
            return Some("runtime promotion lease lost; reconcile before restart".into());
        }
        self.health_lock().as_ref().map(|h| h.reason.clone())
    }

    /// A mainnet engine opts in before any startup recovery. A monotonic
    /// deadline also fences new submissions if the monitor stalls. A lost
    /// deadline can never be refreshed in this process.
    pub fn require_promotion_authority(&self, deadline: Instant) -> bool {
        let mut state = self
            .promotion_authority
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        if !matches!(*state, PromotionAuthority::Unrestricted) || deadline <= Instant::now() {
            *state = PromotionAuthority::Lost;
            return false;
        }
        *state = PromotionAuthority::Fresh(deadline);
        true
    }

    pub fn refresh_promotion_authority(&self, deadline: Instant) -> bool {
        let mut state = self
            .promotion_authority
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        let now = Instant::now();
        if matches!(*state, PromotionAuthority::Fresh(prior) if prior > now) && deadline > now {
            *state = PromotionAuthority::Fresh(deadline);
            true
        } else {
            *state = PromotionAuthority::Lost;
            false
        }
    }

    pub fn promotion_authority_valid(&self) -> bool {
        let mut state = self
            .promotion_authority
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        match *state {
            PromotionAuthority::Unrestricted => true,
            PromotionAuthority::Fresh(deadline) if deadline > Instant::now() => true,
            _ => {
                *state = PromotionAuthority::Lost;
                false
            }
        }
    }

    /// Promoted startup requires an explicitly installed fresh authority;
    /// an unrestricted legacy gate is not a promotion lease.
    pub fn promotion_authority_required_and_valid(&self) -> bool {
        let mut state = self
            .promotion_authority
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        match *state {
            PromotionAuthority::Fresh(deadline) if deadline > Instant::now() => true,
            PromotionAuthority::Unrestricted => false,
            _ => {
                *state = PromotionAuthority::Lost;
                false
            }
        }
    }

    /// Normal session teardown revokes authority without reporting a fault.
    pub fn retire_promotion_authority(&self) {
        *self
            .promotion_authority
            .lock()
            .unwrap_or_else(|p| p.into_inner()) = PromotionAuthority::Lost;
    }

    pub fn lose_promotion_authority(&self) {
        self.retire_promotion_authority();
        self.fault("runtime promotion lease lost; reconcile before restart");
    }

    pub fn blocks_submissions(&self) -> bool {
        !self.promotion_authority_valid()
            || self.shutdown_cancel_requested()
            || self.is_engaged()
            || self.phase().is_some_and(|p| p != SessionPhase::Running)
    }

    /// Coherent read of the submission gate. All gate transitions hold
    /// the health lock; no free-form fault message is returned to scripts.
    pub fn health_observation(&self) -> apexes_strategy::HealthObservation {
        use apexes_strategy::{HealthObservation, HealthPhase};
        let promotion_valid = self.promotion_authority_valid();
        let mut health = self.health_lock();
        let phase = health.as_ref().map(|h| match h.phase {
            SessionPhase::Initializing => HealthPhase::Initializing,
            SessionPhase::Reconciling => HealthPhase::Reconciling,
            SessionPhase::Running => HealthPhase::Running,
            SessionPhase::Degraded => HealthPhase::Degraded,
            SessionPhase::Halted => HealthPhase::Halted,
        });
        let kill_switch_engaged = self.is_engaged();
        let now = Stamp::now();
        HealthObservation {
            phase,
            kill_switch_engaged,
            blocks_submissions: !promotion_valid
                || self.shutdown_cancel_requested()
                || kill_switch_engaged
                || phase.is_some_and(|p| p != HealthPhase::Running),
            open_order_queries: health.as_mut().map(|h| {
                h.open_order_queries
                    .snapshot_kind(QueryKind::OpenOrders, now)
            }),
            order_status_queries: health.as_mut().map(|h| {
                h.open_order_queries
                    .snapshot_kind(QueryKind::ExchangeId, now)
            }),
            client_id_queries: health
                .as_mut()
                .map(|h| h.open_order_queries.snapshot_kind(QueryKind::ClientId, now)),
            protective_identity_queries: health.as_mut().map(|h| {
                h.open_order_queries
                    .snapshot_kind(QueryKind::ProtectiveIdentity, now)
            }),
            execution_snapshot_queries: health.as_mut().map(|h| {
                h.open_order_queries
                    .snapshot_kind(QueryKind::ExecutionSnapshot, now)
            }),
            fill_history_queries: health.as_mut().map(|h| {
                h.open_order_queries
                    .snapshot_kind(QueryKind::FillHistory, now)
            }),
            foreign_open_order_queries: health.as_mut().map(|h| {
                h.open_order_queries
                    .snapshot_kind(QueryKind::ForeignOpenOrders, now)
            }),
            account_wallet_queries: health.as_mut().map(|h| {
                h.open_order_queries
                    .snapshot_kind(QueryKind::AccountWallet, now)
            }),
            account_commission_queries: health.as_mut().map(|h| {
                h.open_order_queries
                    .snapshot_kind(QueryKind::AccountCommission, now)
            }),
            user_streams: health.as_mut().map(|h| h.user_streams.snapshot(now)),
        }
    }

    /// A gateway task owns one generation. Dropping it revokes connected
    /// evidence without changing the submission gate.
    pub fn begin_user_stream(
        self: &Arc<Self>,
        asset: apexes_core::AssetClass,
    ) -> Option<UserStreamGuard> {
        let product = Product::from_asset_class(asset)?;
        let generation = self
            .health_lock()
            .as_mut()?
            .user_streams
            .begin(product, Stamp::now())?;
        Some(UserStreamGuard {
            gate: Arc::clone(self),
            product,
            generation,
        })
    }

    /// Track only an actual gateway call for an explicit supported product.
    /// Drop of the in-flight future reports cancellation, not a success.
    pub(crate) fn begin_open_order_query(
        self: &Arc<Self>,
        asset: apexes_core::AssetClass,
    ) -> Option<OpenOrderQueryGuard> {
        self.begin_order_query(QueryKind::OpenOrders, asset)
    }

    pub(crate) fn begin_order_query(
        self: &Arc<Self>,
        kind: QueryKind,
        asset: apexes_core::AssetClass,
    ) -> Option<OpenOrderQueryGuard> {
        let product = Product::from_asset_class(asset)?;
        let generation = self.health_lock().as_mut()?.open_order_queries.begin_kind(
            kind,
            product,
            Stamp::now(),
        )?;
        Some(OpenOrderQueryGuard {
            gate: Arc::clone(self),
            kind,
            product,
            generation,
            finished: false,
        })
    }

    pub(crate) fn clear_order_query(&self, kind: QueryKind, asset: apexes_core::AssetClass) {
        if let Some(product) = Product::from_asset_class(asset)
            && let Some(health) = self.health_lock().as_mut()
        {
            health
                .open_order_queries
                .clear_kind(kind, product, Stamp::now());
        }
    }

    pub fn begin_reconciliation(&self) {
        let mut health = self.health_lock();
        if let Some(h) = health.as_mut()
            && h.phase == SessionPhase::Initializing
            && !self.is_engaged()
        {
            h.phase = SessionPhase::Reconciling;
            h.reason = "recovering orders, balances and market data".into();
        }
        self.notify.notify_waiters();
    }

    /// Install a one-shot startup proof requirement before doing the
    /// promoted wallet/order reconciliation. It cannot be renewed or
    /// removed in this process, including after a failure.
    pub fn begin_promotion_handoff(&self) -> bool {
        if !self.promotion_authority_required_and_valid() {
            return false;
        }
        let mut health = self.health_lock();
        let Some(h) = health.as_mut() else {
            return false;
        };
        if h.phase != SessionPhase::Reconciling
            || self.is_engaged()
            || !matches!(h.promotion_handoff, PromotionHandoff::NotRequired)
        {
            return false;
        }
        h.promotion_handoff = PromotionHandoff::Pending;
        true
    }

    /// The deadline is anchored at the first independent wallet request,
    /// not when the final order readback completes.
    pub fn qualify_promotion_handoff(&self, deadline: Instant) -> bool {
        if !self.promotion_authority_required_and_valid() {
            return false;
        }
        let mut health = self.health_lock();
        let Some(h) = health.as_mut() else {
            return false;
        };
        if h.phase != SessionPhase::Reconciling
            || self.is_engaged()
            || !matches!(h.promotion_handoff, PromotionHandoff::Pending)
            || deadline <= Instant::now()
        {
            return false;
        }
        h.promotion_handoff = PromotionHandoff::Verified(deadline);
        true
    }

    /// Flatten/amend paths may bypass ordinary managed phase checks for
    /// emergency risk reduction, but never bypass a required unconsumed
    /// startup handoff or a lost promotion lease.
    pub fn promotion_dispatch_authority_valid(&self) -> bool {
        self.promotion_authority_valid()
            && self.health_lock().as_ref().is_none_or(|h| {
                matches!(
                    h.promotion_handoff,
                    PromotionHandoff::NotRequired | PromotionHandoff::Consumed
                )
            })
    }

    /// Only the startup path may advance to Running. Never clear a fault.
    pub fn startup_ready(&self) {
        if !self.promotion_authority_valid() {
            self.lose_promotion_authority();
            return;
        }
        let mut health = self.health_lock();
        if let Some(h) = health.as_mut()
            && h.phase == SessionPhase::Reconciling
            && !self.is_engaged()
        {
            match h.promotion_handoff {
                PromotionHandoff::NotRequired => {}
                PromotionHandoff::Verified(deadline) if deadline > Instant::now() => {
                    h.promotion_handoff = PromotionHandoff::Consumed;
                }
                _ => {
                    h.promotion_handoff = PromotionHandoff::Refused;
                    drop(health);
                    self.fault("promoted startup inventory proof missing or expired; reconcile before restart");
                    return;
                }
            }
            h.phase = SessionPhase::Running;
            h.reason.clear();
            tracing::info!("live session health: Running");
        }
        self.notify.notify_waiters();
    }

    pub fn cancel_sweep_complete(&self) {
        let mut health = self.health_lock();
        if let Some(h) = health.as_mut()
            && h.phase == SessionPhase::Degraded
        {
            h.phase = SessionPhase::Halted;
        }
    }

    /// Faults are opt-in for managed live engines. Preserve compatibility
    /// for standalone OMS and simulator callers.
    pub fn fault(&self, reason: &'static str) {
        if self.phase().is_some() {
            self.engage(reason);
        }
    }

    /// Recovered scheduling tasks wait here until the runner has subscribed
    /// and observed usable market data. A halt never becomes readiness.
    pub async fn wait_startup_ready(&self) -> bool {
        loop {
            let notified = self.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.is_engaged() {
                return false;
            }
            if !self.blocks_submissions() {
                return true;
            }
            notified.await;
        }
    }

    /// Engages the switch (idempotent; the first reason is kept).
    pub fn engage(&self, reason: impl Into<String>) {
        let reason = reason.into();
        let mut health = self.health_lock();
        if !self.engaged.swap(true, Ordering::SeqCst) {
            tracing::error!(%reason, "KILL SWITCH ENGAGED: new orders blocked");
            *self.reason.lock().unwrap_or_else(|p| p.into_inner()) = Some(reason.clone());
            if let Some(h) = health.as_mut() {
                h.phase = SessionPhase::Degraded;
                h.reason = reason;
            }
            apexes_telemetry::metrics().kill_switch_engaged.set(1);
        }
        self.notify.notify_waiters();
    }

    /// Asks the live runner to also close open positions once the
    /// cancel-all sweep has finished. Call BEFORE [`Self::engage`] so the
    /// runner sees the request when it wakes. Cleared on release.
    pub fn request_flatten(&self) -> bool {
        if !self.promotion_dispatch_authority_valid() {
            return false;
        }
        let _health = self.health_lock();
        if self.shutdown_cancel_requested() {
            return false;
        }
        self.flatten_requested.store(true, Ordering::SeqCst);
        true
    }

    /// Irreversible managed-session request: block submissions immediately,
    /// then let the live runner prove cancellation before stopping. Flatten
    /// and cancel-only shutdown are mutually exclusive for this process.
    pub fn request_shutdown_cancel(&self) -> Result<(), &'static str> {
        {
            let health = self.health_lock();
            let Some(h) = health.as_ref() else {
                return Err("cancel-and-stop requires a managed live session");
            };
            if self.flatten_requested() {
                return Err("flatten was requested; inspect its outcome before stopping");
            }
            if matches!(
                h.phase,
                SessionPhase::Initializing | SessionPhase::Reconciling
            ) {
                return Err("cancel-and-stop unavailable during startup recovery");
            }
            self.shutdown_cancel_requested.store(true, Ordering::SeqCst);
        }
        self.engage("operator requested cancel-and-stop");
        self.notify.notify_waiters();
        Ok(())
    }

    pub fn shutdown_cancel_requested(&self) -> bool {
        self.shutdown_cancel_requested.load(Ordering::SeqCst)
    }

    pub fn shutdown_cancel_ready(&self) -> bool {
        self.shutdown_cancel_ready.load(Ordering::SeqCst)
    }

    /// Called only by the live runner after fresh scoped venue queries and
    /// the local durable/in-memory checks have all succeeded.
    pub fn shutdown_cancel_complete(&self) {
        let _health = self.health_lock();
        if self.shutdown_cancel_requested() && self.is_engaged() && !self.flatten_requested() {
            self.shutdown_cancel_ready.store(true, Ordering::SeqCst);
            self.notify.notify_waiters();
        }
    }

    pub async fn wait_shutdown_cancel_requested(&self) {
        loop {
            let notified = self.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.shutdown_cancel_requested() {
                return;
            }
            notified.await;
        }
    }

    pub async fn wait_shutdown_cancel_ready(&self) {
        loop {
            let notified = self.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.shutdown_cancel_ready() {
                return;
            }
            notified.await;
        }
    }

    pub fn flatten_requested(&self) -> bool {
        self.flatten_requested.load(Ordering::SeqCst)
    }

    /// Ask the live runner to unwind Spot balances (`None` = all configured
    /// Spot instruments, `Some(symbol)` = one Spot symbol).
    pub fn request_spot_unwind(&self, symbol: Option<String>) {
        let mut guard = self
            .spot_unwind_request
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        *guard = Some(symbol);
        self.spot_unwind_notify.notify_waiters();
    }

    pub fn take_spot_unwind_request(&self) -> Option<Option<String>> {
        self.spot_unwind_request
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .take()
    }

    pub async fn wait_spot_unwind(&self) {
        loop {
            let notified = self.spot_unwind_notify.notified();
            if self
                .spot_unwind_request
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .is_some()
            {
                return;
            }
            notified.await;
        }
    }

    /// Releases the switch; trading may resume.
    pub fn release(&self) {
        let _ = self.try_release();
    }

    /// Explicit policy: managed sessions cannot resume after a fault or
    /// halt in-process; a new startup must reconcile durable state.
    pub fn try_release(&self) -> Result<(), &'static str> {
        let health = self.health_lock();
        if health.is_some() {
            return Err("live session requires reconciliation and restart before resuming");
        }
        self.flatten_requested.store(false, Ordering::SeqCst);
        if self.engaged.swap(false, Ordering::SeqCst) {
            tracing::warn!("kill switch released: new orders allowed again");
            *self.reason.lock().unwrap_or_else(|p| p.into_inner()) = None;
            apexes_telemetry::metrics().kill_switch_engaged.set(0);
        }
        Ok(())
    }

    pub fn is_engaged(&self) -> bool {
        self.engaged.load(Ordering::SeqCst)
    }

    pub fn reason(&self) -> Option<String> {
        self.reason
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
    }

    /// Resolves once the switch is engaged (immediately if it already is).
    pub async fn wait_engaged(&self) {
        loop {
            let notified = self.notify.notified();
            tokio::pin!(notified);
            // Register interest before checking state so an `engage`
            // between the check and the await is not missed.
            notified.as_mut().enable();
            if self.is_engaged() {
                return;
            }
            notified.await;
        }
    }
}

/// Scoped transport evidence writer for the lifetime of one gateway task.
pub struct UserStreamGuard {
    gate: Arc<KillSwitch>,
    product: Product,
    generation: u64,
}

impl UserStreamGuard {
    fn record(&self, event: crate::user_stream_health::Event) {
        if let Some(health) = self.gate.health_lock().as_mut() {
            health
                .user_streams
                .record(self.product, self.generation, event, Stamp::now());
        }
    }

    pub fn connecting(&self) {
        self.record(crate::user_stream_health::Event::Connecting);
    }

    pub fn connected(&self) {
        self.record(crate::user_stream_health::Event::Connected);
    }

    pub fn frame_received(&self) {
        self.record(crate::user_stream_health::Event::Frame);
    }

    pub fn disconnected(&self) {
        self.record(crate::user_stream_health::Event::Disconnected);
    }
}

impl Drop for UserStreamGuard {
    fn drop(&mut self) {
        self.disconnected();
    }
}

pub(crate) struct OpenOrderQueryGuard {
    gate: Arc<KillSwitch>,
    kind: QueryKind,
    product: Product,
    generation: u64,
    finished: bool,
}

impl OpenOrderQueryGuard {
    fn record(&self, outcome: OpenOrderQueryOutcome) {
        if let Some(health) = self.gate.health_lock().as_mut() {
            health.open_order_queries.finish_kind(
                self.kind,
                self.product,
                self.generation,
                outcome,
                Stamp::now(),
            );
        }
    }

    pub(crate) fn complete_lookup<T>(mut self, result: &Result<Option<T>, String>) {
        self.record(match result {
            Ok(Some(_)) => OpenOrderQueryOutcome::Succeeded,
            Ok(None) => OpenOrderQueryOutcome::NotFound,
            Err(_) => OpenOrderQueryOutcome::Failed,
        });
        self.finished = true;
    }

    pub(crate) fn complete(mut self, succeeded: bool) {
        self.record(if succeeded {
            OpenOrderQueryOutcome::Succeeded
        } else {
            OpenOrderQueryOutcome::Failed
        });
        self.finished = true;
    }
}

impl Drop for OpenOrderQueryGuard {
    fn drop(&mut self) {
        if !self.finished {
            self.record(OpenOrderQueryOutcome::Cancelled);
        }
    }
}

#[cfg(test)]
mod shutdown_tests {
    use super::*;

    fn running() -> KillSwitch {
        let gate = KillSwitch::managed();
        gate.begin_reconciliation();
        gate.startup_ready();
        gate
    }

    #[test]
    fn only_managed_ready_or_halted_sessions_may_request_cancel_and_stop() {
        for gate in [KillSwitch::new(), KillSwitch::managed()] {
            assert!(gate.request_shutdown_cancel().is_err());
            assert!(!gate.shutdown_cancel_requested());
            assert!(!gate.shutdown_cancel_ready());
        }
        let gate = KillSwitch::managed();
        gate.begin_reconciliation();
        assert!(gate.request_shutdown_cancel().is_err());
        gate.startup_ready();
        assert!(gate.request_shutdown_cancel().is_ok());
        assert!(gate.is_engaged() && gate.blocks_submissions());
        assert!(gate.try_release().is_err());
    }

    #[test]
    fn flatten_and_cancel_and_stop_never_coexist() {
        let gate = running();
        assert!(gate.request_flatten());
        assert!(gate.request_shutdown_cancel().is_err());
        assert!(!gate.shutdown_cancel_requested());

        let gate = running();
        gate.request_shutdown_cancel().unwrap();
        assert!(!gate.request_flatten());
        assert!(!gate.flatten_requested());
        assert!(gate.request_shutdown_cancel().is_ok());
        assert!(!gate.shutdown_cancel_ready());
    }

    #[tokio::test]
    async fn only_explicit_completion_releases_shutdown_waiter_even_without_ticks() {
        let gate = Arc::new(running());
        gate.shutdown_cancel_complete();
        assert!(!gate.shutdown_cancel_ready());
        let request = gate.clone();
        let requested = tokio::spawn(async move { request.wait_shutdown_cancel_requested().await });
        gate.request_shutdown_cancel().unwrap();
        requested.await.unwrap();

        let ready = gate.clone();
        let waiting = tokio::spawn(async move { ready.wait_shutdown_cancel_ready().await });
        gate.cancel_sweep_complete();
        tokio::task::yield_now().await;
        assert!(
            !waiting.is_finished(),
            "local sweep is not scoped venue readback"
        );
        gate.shutdown_cancel_complete();
        waiting.await.unwrap();
        gate.wait_shutdown_cancel_ready().await;
        assert!(gate.shutdown_cancel_ready());
    }

    #[test]
    fn concurrent_flatten_and_cancel_request_have_exactly_one_winner() {
        for _ in 0..32 {
            let gate = Arc::new(running());
            let barrier = Arc::new(std::sync::Barrier::new(3));
            let left = {
                let gate = gate.clone();
                let barrier = barrier.clone();
                std::thread::spawn(move || {
                    barrier.wait();
                    gate.request_flatten()
                })
            };
            let right = {
                let gate = gate.clone();
                let barrier = barrier.clone();
                std::thread::spawn(move || {
                    barrier.wait();
                    gate.request_shutdown_cancel().is_ok()
                })
            };
            barrier.wait();
            assert_ne!(left.join().unwrap(), right.join().unwrap());
            assert_ne!(gate.flatten_requested(), gate.shutdown_cancel_requested());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use std::time::Duration;

    #[test]
    fn user_stream_guard_revokes_connected_evidence_without_mutating_gate() {
        use apexes_core::AssetClass;
        use apexes_strategy::UserStreamState;
        let gate = Arc::new(KillSwitch::managed());
        gate.begin_reconciliation();
        gate.startup_ready();
        let old = gate.begin_user_stream(AssetClass::Spot).unwrap();
        old.connected();
        let current = gate.begin_user_stream(AssetClass::Spot).unwrap();
        current.connected();
        current.frame_received();
        drop(old);
        let snapshot = gate.health_observation();
        assert_eq!(snapshot.managed_gate_ready(), Some(true));
        let streams = snapshot.user_streams.unwrap();
        assert_eq!(streams.spot.unwrap().state, UserStreamState::Connected);
        assert!(streams.spot.unwrap().last_frame_at.is_some());
        assert!(streams.perpetual.is_none());
        drop(current);
        assert_eq!(
            gate.health_observation()
                .user_streams
                .unwrap()
                .spot
                .unwrap()
                .state,
            UserStreamState::Disconnected
        );
        assert_eq!(gate.health_observation().managed_gate_ready(), Some(true));
        let unmanaged = Arc::new(KillSwitch::new());
        assert!(unmanaged.begin_user_stream(AssetClass::Spot).is_none());
        assert!(unmanaged.health_observation().user_streams.is_none());
        assert!(gate.begin_user_stream(AssetClass::Future).is_none());
    }

    #[test]
    fn engage_keeps_first_reason_and_release_clears() {
        let ks = KillSwitch::new();
        assert!(!ks.is_engaged());
        ks.engage("first");
        ks.engage("second");
        assert!(ks.is_engaged());
        assert_eq!(ks.reason().as_deref(), Some("first"));
        ks.release();
        assert!(!ks.is_engaged());
        assert_eq!(ks.reason(), None);
    }

    #[test]
    fn flatten_request_is_cleared_by_release() {
        let ks = KillSwitch::new();
        assert!(!ks.flatten_requested());
        ks.request_flatten();
        ks.engage("x");
        assert!(ks.flatten_requested());
        ks.release();
        assert!(!ks.flatten_requested());
    }

    #[tokio::test]
    async fn wait_engaged_resolves_on_later_engage_and_when_already_engaged() {
        let ks = Arc::new(KillSwitch::new());
        let waiter = {
            let ks = Arc::clone(&ks);
            tokio::spawn(async move { ks.wait_engaged().await })
        };
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert!(!waiter.is_finished());
        ks.engage("x");
        tokio::time::timeout(Duration::from_secs(1), waiter)
            .await
            .unwrap()
            .unwrap();
        tokio::time::timeout(Duration::from_secs(1), ks.wait_engaged())
            .await
            .unwrap();
    }
    #[test]
    fn query_guards_track_drop_and_ignore_unmanaged_or_unsupported_products() {
        use apexes_core::AssetClass;
        use apexes_strategy::OpenOrderQueryOutcome::*;
        let legacy = Arc::new(KillSwitch::new());
        assert!(legacy.begin_open_order_query(AssetClass::Spot).is_none());
        assert!(legacy.health_observation().open_order_queries.is_none());
        let gate = Arc::new(KillSwitch::managed());
        assert!(gate.begin_open_order_query(AssetClass::Future).is_none());
        let first = gate.begin_open_order_query(AssetClass::Spot).unwrap();
        let replacement = gate.begin_open_order_query(AssetClass::Spot).unwrap();
        drop(first);
        assert_eq!(
            gate.health_observation()
                .open_order_queries
                .unwrap()
                .spot
                .unwrap()
                .outcome,
            Pending
        );
        replacement.complete(true);
        let observed = gate.health_observation().open_order_queries.unwrap();
        assert_eq!(observed.spot.unwrap().outcome, Succeeded);
        assert!(observed.perpetual.is_none());
        let pending = gate.begin_open_order_query(AssetClass::Perpetual).unwrap();
        drop(pending);
        assert_eq!(
            gate.health_observation()
                .open_order_queries
                .unwrap()
                .perpetual
                .unwrap()
                .outcome,
            Cancelled
        );
        gate.engage("fixture fault");
        let halted = gate.health_observation();
        assert!(halted.blocks_submissions);
        assert_eq!(
            halted.open_order_queries.unwrap().spot.unwrap().outcome,
            Succeeded
        );
    }

    #[test]
    fn individual_lookup_guards_distinguish_negative_failure_and_cancellation() {
        use apexes_core::AssetClass;
        use apexes_strategy::OpenOrderQueryOutcome::*;
        let gate = Arc::new(KillSwitch::managed());
        gate.begin_reconciliation();
        gate.startup_ready();
        let bulk = gate.begin_open_order_query(AssetClass::Spot).unwrap();
        bulk.complete(true);
        let missing = gate
            .begin_order_query(QueryKind::ClientId, AssetClass::Spot)
            .unwrap();
        missing.complete_lookup(&Ok::<Option<()>, String>(None));
        let failed = gate
            .begin_order_query(QueryKind::ExchangeId, AssetClass::Perpetual)
            .unwrap();
        failed.complete_lookup(&Err::<Option<()>, String>("secret fixture error".into()));
        let observed = gate.health_observation();
        assert_eq!(
            observed.open_order_queries.unwrap().spot.unwrap().outcome,
            Succeeded
        );
        assert_eq!(
            observed.client_id_queries.unwrap().spot.unwrap().outcome,
            NotFound
        );
        assert_eq!(
            observed
                .order_status_queries
                .unwrap()
                .perpetual
                .unwrap()
                .outcome,
            Failed
        );
        assert_eq!(observed.managed_gate_ready(), Some(true));
        let pending = gate
            .begin_order_query(QueryKind::ExchangeId, AssetClass::Spot)
            .unwrap();
        let now = gate.health_observation();
        assert_eq!(
            now.order_status_queries.unwrap().spot.unwrap().outcome,
            Pending
        );
        drop(pending);
        assert_eq!(
            gate.health_observation()
                .order_status_queries
                .unwrap()
                .spot
                .unwrap()
                .outcome,
            Cancelled
        );
        assert_eq!(
            observed.client_id_queries.unwrap().spot.unwrap().outcome,
            NotFound
        );
        assert!(
            Arc::new(KillSwitch::new())
                .begin_order_query(QueryKind::ClientId, AssetClass::Spot)
                .is_none()
        );
        assert!(
            gate.begin_order_query(QueryKind::ExchangeId, AssetClass::Future)
                .is_none()
        );
    }

    #[test]
    fn health_observation_matches_gate_through_managed_and_legacy_transitions() {
        use apexes_strategy::{HealthObservation, HealthPhase};
        let gate = KillSwitch::managed();
        let assert_state = |phase, engaged, blocked| {
            assert_eq!(
                gate.health_observation(),
                HealthObservation {
                    phase: Some(phase),
                    kill_switch_engaged: engaged,
                    blocks_submissions: blocked,
                    open_order_queries: Some(apexes_strategy::OpenOrderQueryHealth::default()),
                    order_status_queries: Some(apexes_strategy::OpenOrderQueryHealth::default()),
                    client_id_queries: Some(apexes_strategy::OpenOrderQueryHealth::default()),
                    protective_identity_queries: Some(
                        apexes_strategy::OpenOrderQueryHealth::default()
                    ),
                    execution_snapshot_queries: Some(
                        apexes_strategy::OpenOrderQueryHealth::default()
                    ),
                    fill_history_queries: Some(apexes_strategy::OpenOrderQueryHealth::default()),
                    foreign_open_order_queries: Some(
                        apexes_strategy::OpenOrderQueryHealth::default()
                    ),
                    account_wallet_queries: Some(apexes_strategy::OpenOrderQueryHealth::default()),
                    account_commission_queries: Some(
                        apexes_strategy::OpenOrderQueryHealth::default()
                    ),
                    user_streams: Some(apexes_strategy::UserStreamHealth::default()),
                }
            );
            assert_eq!(gate.blocks_submissions(), blocked);
            assert_eq!(
                gate.health_observation().managed_gate_ready(),
                Some(!blocked)
            );
        };
        assert_state(HealthPhase::Initializing, false, true);
        gate.begin_reconciliation();
        assert_state(HealthPhase::Reconciling, false, true);
        gate.startup_ready();
        assert_state(HealthPhase::Running, false, false);
        let saved = gate.health_observation();
        gate.fault("test internal detail");
        assert_state(HealthPhase::Degraded, true, true);
        gate.cancel_sweep_complete();
        assert_state(HealthPhase::Halted, true, true);
        assert!(gate.try_release().is_err());
        assert_state(HealthPhase::Halted, true, true);
        assert!(!saved.blocks_submissions);
        assert_eq!(saved.managed_gate_ready(), Some(true));
        assert_eq!(gate.health_observation().managed_gate_ready(), Some(false));
        let legacy = KillSwitch::new();
        assert_eq!(
            legacy.health_observation(),
            HealthObservation {
                phase: None,
                kill_switch_engaged: false,
                blocks_submissions: false,
                open_order_queries: None,
                order_status_queries: None,
                client_id_queries: None,
                protective_identity_queries: None,
                execution_snapshot_queries: None,
                fill_history_queries: None,
                foreign_open_order_queries: None,
                account_wallet_queries: None,
                account_commission_queries: None,
                user_streams: None,
            }
        );
        assert_eq!(legacy.health_observation().managed_gate_ready(), None);
        legacy.engage("legacy halt");
        assert_eq!(legacy.health_observation().managed_gate_ready(), None);
        assert_eq!(
            legacy.health_observation(),
            HealthObservation {
                phase: None,
                kill_switch_engaged: true,
                blocks_submissions: true,
                open_order_queries: None,
                order_status_queries: None,
                client_id_queries: None,
                protective_identity_queries: None,
                execution_snapshot_queries: None,
                fill_history_queries: None,
                foreign_open_order_queries: None,
                account_wallet_queries: None,
                account_commission_queries: None,
                user_streams: None,
            }
        );
        legacy.release();
        assert!(!legacy.health_observation().blocks_submissions);
    }

    #[test]
    fn managed_health_is_fail_closed_and_cannot_be_released_by_operator() {
        let ks = KillSwitch::managed();
        assert_eq!(ks.phase(), Some(SessionPhase::Initializing));
        assert!(ks.blocks_submissions());
        assert!(!ks.is_engaged());
        assert!(ks.try_release().is_err());
        ks.begin_reconciliation();
        assert_eq!(ks.phase(), Some(SessionPhase::Reconciling));
        assert!(ks.blocks_submissions());
        ks.startup_ready();
        assert_eq!(ks.phase(), Some(SessionPhase::Running));
        assert!(!ks.blocks_submissions());
        ks.fault("exchange disconnected");
        assert_eq!(ks.phase(), Some(SessionPhase::Degraded));
        assert!(ks.blocks_submissions());
        ks.cancel_sweep_complete();
        assert_eq!(ks.phase(), Some(SessionPhase::Halted));
        ks.release();
        ks.begin_reconciliation();
        ks.startup_ready();
        assert!(ks.is_engaged());
        assert_eq!(ks.health_reason().as_deref(), Some("exchange disconnected"));
        assert_eq!(ks.phase(), Some(SessionPhase::Halted));
    }

    #[tokio::test]
    async fn recovered_tasks_wait_for_readiness_and_fault_unblocks_waiter() {
        let ks = Arc::new(KillSwitch::managed());
        let task = tokio::spawn({
            let ks = ks.clone();
            async move { ks.wait_startup_ready().await }
        });
        tokio::task::yield_now().await;
        assert!(!task.is_finished());
        ks.fault("startup failure");
        assert!(!task.await.unwrap());
    }
    #[test]
    fn cancel_on_stop_and_spot_unwind_requests_roundtrip() {
        let ks = KillSwitch::new();
        assert_eq!(ks.take_spot_unwind_request(), None);
        ks.request_spot_unwind(Some("BTCUSDT".into()));
        assert_eq!(ks.take_spot_unwind_request(), Some(Some("BTCUSDT".into())));
        assert_eq!(ks.take_spot_unwind_request(), None);
    }
}

#[cfg(test)]
mod promotion_authority_tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn unmanaged_and_managed_nonpromoted_sessions_retain_original_gate_behavior() {
        let unmanaged = KillSwitch::new();
        assert!(unmanaged.promotion_authority_valid());
        assert!(!unmanaged.blocks_submissions());
        let managed = KillSwitch::managed();
        managed.begin_reconciliation();
        managed.startup_ready();
        assert!(managed.promotion_authority_valid());
        assert!(!managed.blocks_submissions());
    }

    #[test]
    fn fresh_authority_can_renew_but_lost_authority_never_recovers() {
        let gate = KillSwitch::managed();
        assert!(gate.require_promotion_authority(Instant::now() + Duration::from_secs(3)));
        gate.begin_reconciliation();
        gate.startup_ready();
        assert!(!gate.blocks_submissions());
        assert!(gate.refresh_promotion_authority(Instant::now() + Duration::from_secs(3)));
        gate.lose_promotion_authority();
        assert!(gate.blocks_submissions());
        assert!(gate.is_engaged());
        assert!(!gate.promotion_authority_valid());
        assert!(!gate.refresh_promotion_authority(Instant::now() + Duration::from_secs(3)));
        assert!(!gate.require_promotion_authority(Instant::now() + Duration::from_secs(3)));
        assert!(!gate.request_flatten());
        assert!(gate.try_release().is_err());
    }

    #[test]
    fn expired_authority_fences_dispatch_even_without_monitor() {
        let gate = KillSwitch::managed();
        assert!(gate.require_promotion_authority(Instant::now() + Duration::from_millis(10)));
        gate.begin_reconciliation();
        gate.startup_ready();
        std::thread::sleep(Duration::from_millis(20));
        assert!(gate.blocks_submissions());
        assert!(gate.health_observation().blocks_submissions);
        assert!(!gate.refresh_promotion_authority(Instant::now() + Duration::from_secs(3)));
        assert!(!gate.request_flatten());
    }

    #[test]
    fn expiry_during_startup_cannot_become_running() {
        let gate = KillSwitch::managed();
        assert!(gate.require_promotion_authority(Instant::now() + Duration::from_millis(10)));
        gate.begin_reconciliation();
        std::thread::sleep(Duration::from_millis(20));
        gate.startup_ready();
        assert!(gate.is_engaged());
        assert!(gate.blocks_submissions());
        assert_ne!(gate.phase(), Some(SessionPhase::Running));
    }
}

#[cfg(test)]
mod promotion_handoff_tests {
    use super::*;
    use std::time::Duration;

    fn startup() -> KillSwitch {
        let gate = KillSwitch::managed();
        assert!(gate.require_promotion_authority(Instant::now() + Duration::from_secs(60)));
        gate.begin_reconciliation();
        gate
    }

    #[test]
    fn pending_proof_blocks_flatten_and_readiness_and_cannot_be_rearmed() {
        let gate = startup();
        assert!(gate.begin_promotion_handoff());
        assert!(!gate.begin_promotion_handoff());
        assert!(gate.promotion_authority_valid());
        assert!(!gate.promotion_dispatch_authority_valid());
        assert!(!gate.request_flatten());
        gate.startup_ready();
        assert!(gate.is_engaged());
        assert!(gate.blocks_submissions());
        assert!(!gate.qualify_promotion_handoff(Instant::now() + Duration::from_secs(30)));
        assert!(!gate.begin_promotion_handoff());
        assert!(gate.try_release().is_err());
    }

    #[test]
    fn verified_proof_is_consumed_once_at_readiness_and_lease_remains_required() {
        let gate = startup();
        assert!(gate.begin_promotion_handoff());
        let deadline = Instant::now() + Duration::from_secs(30);
        assert!(gate.qualify_promotion_handoff(deadline));
        assert!(!gate.qualify_promotion_handoff(deadline));
        assert!(!gate.promotion_dispatch_authority_valid());
        gate.startup_ready();
        assert_eq!(gate.phase(), Some(SessionPhase::Running));
        assert!(gate.promotion_dispatch_authority_valid());
        assert!(!gate.blocks_submissions());
        assert!(!gate.begin_promotion_handoff());
        gate.lose_promotion_authority();
        assert!(!gate.promotion_dispatch_authority_valid());
        assert!(gate.blocks_submissions());
    }

    #[test]
    fn elapsed_verified_deadline_latches_refusal_even_with_fresh_promotion_lease() {
        let gate = startup();
        assert!(gate.begin_promotion_handoff());
        // Deterministically model the deadline elapsed after qualification.
        gate.health_lock().as_mut().unwrap().promotion_handoff =
            PromotionHandoff::Verified(Instant::now() - Duration::from_secs(1));
        assert!(gate.promotion_authority_valid());
        assert!(!gate.promotion_dispatch_authority_valid());
        gate.startup_ready();
        assert!(gate.is_engaged());
        assert!(gate.blocks_submissions());
        assert!(!gate.request_flatten());
        assert!(!gate.qualify_promotion_handoff(Instant::now() + Duration::from_secs(30)));
    }

    #[test]
    fn unmanaged_unrestricted_and_faulted_sessions_cannot_register_proof() {
        let gate = KillSwitch::new();
        assert!(!gate.begin_promotion_handoff());
        let legacy = KillSwitch::managed();
        legacy.begin_reconciliation();
        assert!(!legacy.begin_promotion_handoff());
        legacy.startup_ready();
        assert!(legacy.promotion_dispatch_authority_valid());
        let gate = startup();
        gate.fault("test fault");
        assert!(!gate.begin_promotion_handoff());
        assert!(!gate.qualify_promotion_handoff(Instant::now() + Duration::from_secs(30)));
    }
}
