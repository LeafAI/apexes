//! F04.03 — Read-only OMS submission-gate observation, not an admission
//! decision or a comprehensive exchange-health assessment.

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
