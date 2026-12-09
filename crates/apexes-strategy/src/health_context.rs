//! F04.03 — Read-only OMS submission-gate observation, not an admission
//! decision or a comprehensive exchange-health assessment.

use chrono::{DateTime, Utc};

/// The last observed outcome of an actual OMS gateway order query.
/// A successful response is not proof of account reconciliation or readiness.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OpenOrderQueryOutcome {
    Pending,
    Succeeded,
    /// A completed individual lookup returned no order; not a failed transport
    /// or proof that an uncertain submission never executed.
    NotFound,
    Failed,
    Cancelled,
}

pub const OPEN_ORDER_QUERY_MAX_AGE_MS: u32 = 30_000;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OpenOrderQueryObservation {
    pub outcome: OpenOrderQueryOutcome,
    pub started_at: DateTime<Utc>,
    pub completed_at: Option<DateTime<Utc>>,
    /// Wall-clock time at which the observation was sampled, not callback time.
    pub sampled_at: DateTime<Utc>,
    /// Sum of conservative elapsed intervals since the latest evidence.
    pub age_ms: u32,
    pub elapsed_ms: u64,
}

/// Explicit products only. No query or expired evidence remains unavailable.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct OpenOrderQueryHealth {
    pub spot: Option<OpenOrderQueryObservation>,
    pub perpetual: Option<OpenOrderQueryObservation>,
}

/// Recent transport evidence, not account reconciliation or order readiness.
pub const USER_STREAM_MAX_AGE_MS: u32 = 600_000;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UserStreamState {
    Connecting,
    Connected,
    Disconnected,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct UserStreamObservation {
    pub state: UserStreamState,
    pub observed_at: DateTime<Utc>,
    pub sampled_at: DateTime<Utc>,
    pub connected_at: Option<DateTime<Utc>>,
    pub last_frame_at: Option<DateTime<Utc>>,
    pub age_ms: u32,
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct UserStreamHealth {
    pub spot: Option<UserStreamObservation>,
    pub perpetual: Option<UserStreamObservation>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HealthPhase {
    Initializing,
    Reconciling,
    Running,
    Degraded,
    Halted,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HealthObservation {
    /// None means the kill switch exists but managed readiness is absent.
    pub phase: Option<HealthPhase>,
    pub kill_switch_engaged: bool,
    pub blocks_submissions: bool,
    /// None for unmanaged gates. Managed readiness is independent of this
    /// bounded transport observation; no exchange health inference is made.
    pub open_order_queries: Option<OpenOrderQueryHealth>,
    /// Latest individual exchange-ID status query by product, not order identity.
    pub order_status_queries: Option<OpenOrderQueryHealth>,
    /// Latest client-ID recovery lookup by product. A negative lookup is not
    /// authority to release an unresolved submission.
    pub client_id_queries: Option<OpenOrderQueryHealth>,
    /// Protective reduce-only identity verification, separate from recovery.
    pub protective_identity_queries: Option<OpenOrderQueryHealth>,
    /// Actual authoritative cumulative execution snapshot method outcome.
    pub execution_snapshot_queries: Option<OpenOrderQueryHealth>,
    /// Actual trade-history method outcome, not proof of committed fills.
    pub fill_history_queries: Option<OpenOrderQueryHealth>,
    /// Capability-qualified foreign-order classification query outcomes.
    /// A successful query is not a count or proof of ownership/reconciliation.
    pub foreign_open_order_queries: Option<OpenOrderQueryHealth>,
    /// Latest actual capability-qualified read-only account wallet request.
    /// A success is not spendable balance, cache publication or readiness.
    pub account_wallet_queries: Option<OpenOrderQueryHealth>,
    /// Latest actual commission request per product, not per symbol.
    /// A success is not proof of current fees or a usable cost observation.
    pub account_commission_queries: Option<OpenOrderQueryHealth>,
    /// Recent actual gateway user-data transport lifecycle, not reconciliation.
    pub user_streams: Option<UserStreamHealth>,
}

impl HealthObservation {
    /// Readiness of the managed OMS submission gate only. Unmanaged gates
    /// have no managed readiness, even if their kill switch is disengaged.
    /// A ready snapshot is not permission to submit an order.
    pub fn managed_gate_ready(&self) -> Option<bool> {
        self.phase.map(|phase| {
            phase == HealthPhase::Running && !self.kill_switch_engaged && !self.blocks_submissions
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn managed_readiness_preserves_unmanaged_and_requires_consistent_gate() {
        for phase in [
            None,
            Some(HealthPhase::Initializing),
            Some(HealthPhase::Reconciling),
            Some(HealthPhase::Running),
            Some(HealthPhase::Degraded),
            Some(HealthPhase::Halted),
        ] {
            for kill_switch_engaged in [false, true] {
                for blocks_submissions in [false, true] {
                    let observed = HealthObservation {
                        phase,
                        kill_switch_engaged,
                        blocks_submissions,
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
                    };
                    let expected = phase.map(|p| {
                        p == HealthPhase::Running && !kill_switch_engaged && !blocks_submissions
                    });
                    assert_eq!(observed.managed_gate_ready(), expected);
                }
            }
        }
    }
}
