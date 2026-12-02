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
