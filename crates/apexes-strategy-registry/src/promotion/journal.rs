use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use super::{ReleaseBinding, label};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PromotionAction {
    Promote,
    Rollback,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Approval {
    pub id: String,
    pub approver: String,
    pub reason: String,
    pub action: PromotionAction,
    pub expected_generation: u64,
    pub expires_at_ms: i64,
    pub release: ReleaseBinding,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Decision {
    Applied,
    Refused,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub(super) enum Command {
    Approve {
        approval: Approval,
    },
    Activate {
        approval_id: String,
        actor: String,
        action: PromotionAction,
        expected_generation: u64,
        release: ReleaseBinding,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Entry {
    pub(super) at_ms: i64,
    pub(super) command: Command,
    pub(super) decision: Decision,
}

#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PromotionSnapshot {
    pub generation: u64,
    pub active: Option<ReleaseBinding>,
    pub previous: Option<ReleaseBinding>,
    approvals: BTreeMap<String, Approval>,
}

impl PromotionSnapshot {
    pub(super) fn apply(&mut self, command: &Command, now: i64) -> Decision {
        match command {
            Command::Approve { approval } => {
                if !label(&approval.id)
                    || !label(&approval.approver)
                    || !label(&approval.reason)
                    || approval.expected_generation != self.generation
                    || approval.expires_at_ms <= now
                    || self.approvals.contains_key(&approval.id)
                {
                    return Decision::Refused;
                }
                self.approvals.insert(approval.id.clone(), approval.clone());
            }
            Command::Activate {
                approval_id,
                actor,
                action,
                expected_generation,
                release,
            } => {
                let Some(approval) = self.approvals.get(approval_id) else {
                    return Decision::Refused;
                };
                if !label(actor)
                    || actor == &approval.approver
                    || approval.action != *action
                    || approval.expected_generation != self.generation
                    || *expected_generation != self.generation
                    || approval.expires_at_ms <= now
                    || &approval.release != release
                    || self.active.as_ref() == Some(release)
                    || (*action == PromotionAction::Rollback
                        && self.previous.as_ref() != Some(release))
                    || (*action == PromotionAction::Promote
                        && self
                            .active
                            .as_ref()
                            .is_some_and(|a| a.version >= release.version))
                {
                    return Decision::Refused;
                }
                let Some(generation) = self.generation.checked_add(1) else {
                    return Decision::Refused;
                };
                self.previous = self.active.replace(release.clone());
                self.generation = generation;
                // Invalidate all approvals for the prior generation, including
                // the one just consumed. The retained journal is the audit.
                self.approvals.clear();
            }
        }
        Decision::Applied
    }
}
