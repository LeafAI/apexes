//! F04.05 read-only multi-boundary acknowledgement proposal.
//! No production publication or recovery authority.
use crate::periodic_candidate_receipt::{
    PeriodicCandidateReceiptSelection, compare_periodic_receipt_extension,
    qualify_periodic_receipt_extension,
};
use apexes_backtest::periodic_commitment::PeriodicCommitmentError;
use apexes_oms::OrderManager;
use apexes_strategy::checkpoint::{CheckpointReceipt, verify_checkpoint};
use serde::Serialize;
use sha2::{Digest, Sha256};

const MAX_PERIODIC: usize = 16;
const MAX_BYTES: usize = 32 * 1024 * 1024;
const DOMAIN: &[u8] = b"apexes-periodic-batch-proposal-v1:";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PeriodicBatchError {
    Capacity,
    Evidence(PeriodicCommitmentError),
}
impl From<PeriodicCommitmentError> for PeriodicBatchError {
    fn from(value: PeriodicCommitmentError) -> Self {
        Self::Evidence(value)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct PeriodicBatchMember {
    pub checkpoint: CheckpointReceipt,
    pub candidate_sha256: String,
    pub attachment_sha256: String,
    pub capture_sha256: String,
    pub journal_sha256: String,
    pub last_intent: u64,
    pub fill_sequence: i64,
    pub terminal_sequence: i64,
    pub order_count: i64,
    pub fill_count: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ems: Option<apexes_strategy::PeriodicEmsPrefix>,
}

/// Immutable proposal, not an acknowledged batch. The final member is
/// the proposed head; earlier members cannot authorize startup.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct PeriodicBatchProposal {
    version: u32,
    predecessor: CheckpointReceipt,
    owner_sha256: String,
    run_scope: uuid::Uuid,
    members: Vec<PeriodicBatchMember>,
    sha256: String,
}
impl PeriodicBatchProposal {
    pub fn predecessor(&self) -> &CheckpointReceipt {
        &self.predecessor
    }
    pub fn owner_sha256(&self) -> &str {
        &self.owner_sha256
    }
    pub fn run_scope(&self) -> uuid::Uuid {
        self.run_scope
    }
    pub fn members(&self) -> &[PeriodicBatchMember] {
        &self.members
    }
    pub fn sha256(&self) -> &str {
        &self.sha256
    }
    pub fn proposed_head(&self) -> &CheckpointReceipt {
        // Construction requires a periodic member and the terminal member.
        &self.members[self.members.len() - 1].checkpoint
    }
}

/// Compare every separately selected member, including the separately
/// selected final candidate. This is structural, not a claim of quiescence.
pub fn inspect_periodic_batch(
    periodic: &[PeriodicCandidateReceiptSelection<'_>],
    terminal: PeriodicCandidateReceiptSelection<'_>,
) -> Result<PeriodicBatchProposal, PeriodicBatchError> {
    if periodic.is_empty() || periodic.len() > MAX_PERIODIC {
        return Err(PeriodicBatchError::Capacity);
    }
    let mut total = 0usize;
    let mut members = Vec::with_capacity(periodic.len() + 1);
    let mut previous = None;
    for selected in periodic.iter().copied().chain(std::iter::once(terminal)) {
        if selected.sha256 != selected.receipt.sha256() {
            return Err(PeriodicCommitmentError::Digest.into());
        }
        let encoded = selected
            .receipt
            .encode()
            .map_err(|_| PeriodicCommitmentError::Invalid)?;
        total = total
            .checked_add(encoded.len())
            .filter(|n| *n <= MAX_BYTES)
            .ok_or(PeriodicBatchError::Capacity)?;
        if let Some(earlier) = previous {
            compare_periodic_receipt_extension(earlier, selected)?;
        }
        let c = selected.receipt.candidate();
        let checkpoint = verify_checkpoint(&c.envelope, &c.predecessor.identity, c.cursor)
            .map_err(|_| PeriodicCommitmentError::Invalid)?;
        members.push(PeriodicBatchMember {
            checkpoint,
            candidate_sha256: selected.sha256.to_owned(),
            attachment_sha256: format!("{:x}", Sha256::digest(&encoded)),
            capture_sha256: format!("{:x}", Sha256::digest(&c.observation_bytes)),
            journal_sha256: c.execution.journal_sha256.clone(),
            last_intent: c.execution.last_intent,
            fill_sequence: c.execution.fill_sequence,
            terminal_sequence: c.execution.terminal_sequence,
            order_count: c.execution.order_count,
            fill_count: c.execution.fill_count,
            ems: c.execution.ems.clone(),
        });
        previous = Some(selected);
    }
    let first = periodic[0].receipt.candidate();
    let mut hash = Sha256::new();
    hash.update(DOMAIN);
    hash.update(
        serde_json::to_vec(&(
            1u32,
            &first.predecessor,
            &first.execution.owner_sha256,
            first.execution.run_scope,
            &members,
        ))
        .map_err(|_| PeriodicCommitmentError::Invalid)?,
    );
    Ok(PeriodicBatchProposal {
        version: 1,
        predecessor: first.predecessor.clone(),
        owner_sha256: first.execution.owner_sha256.clone(),
        run_scope: first.execution.run_scope,
        members,
        sha256: format!("{:x}", hash.finalize()),
    })
}

/// Fresh locked final-execution inspection after full structural comparison.
/// No locks are retained on return; this result cannot authorize a write.
pub async fn qualify_periodic_batch(
    manager: &mut OrderManager,
    periodic: &[PeriodicCandidateReceiptSelection<'_>],
    terminal: PeriodicCandidateReceiptSelection<'_>,
) -> Result<PeriodicBatchProposal, PeriodicBatchError> {
    let proposal = inspect_periodic_batch(periodic, terminal)?;
    let last = periodic.last().ok_or(PeriodicBatchError::Capacity)?;
    qualify_periodic_receipt_extension(manager, *last, terminal).await?;
    Ok(proposal)
}

/// Diagnostic staging only. Validate the full observation/callback chain,
/// then requalify its final execution inside the actual rollback transaction.
/// Neither a returned proposal nor successful staging authorizes a write.
pub async fn stage_periodic_batch_rollback(
    manager: &mut OrderManager,
    periodic: &[PeriodicCandidateReceiptSelection<'_>],
    terminal: PeriodicCandidateReceiptSelection<'_>,
) -> Result<PeriodicBatchProposal, PeriodicBatchError> {
    let proposal = inspect_periodic_batch(periodic, terminal)?;
    let selected = periodic
        .iter()
        .copied()
        .chain(std::iter::once(terminal))
        .collect::<Vec<_>>();
    let attachments = selected
        .iter()
        .map(|s| {
            s.receipt
                .encode()
                .map_err(|_| PeriodicCommitmentError::Invalid)
        })
        .collect::<Result<Vec<_>, _>>()?;
    let members = selected
        .iter()
        .zip(&attachments)
        .zip(proposal.members())
        .map(|((s, attachment), m)| {
            let c = s.receipt.candidate();
            apexes_oms::RollbackBatchMember {
                checkpoint: &m.checkpoint,
                execution: &c.execution,
                envelope: &c.envelope,
                capture: &c.observation_bytes,
                attachment,
                candidate_sha256: s.sha256,
                attachment_sha256: &m.attachment_sha256,
            }
        })
        .collect::<Vec<_>>();
    manager
        .stage_periodic_batch_rollback(proposal.predecessor(), &members, proposal.sha256())
        .await
        .map_err(|_| PeriodicCommitmentError::FreshInspection)?;
    Ok(proposal)
}

/// Reopen and compare the exact independently selected acknowledged batch.
/// This is inspection only; the caller must retain the expected manifest
/// and terminal receipt independently. No startup or fallback authority.
pub async fn inspect_acknowledged_periodic_batch(
    store: &mut apexes_oms::OrderStore,
    periodic: &[PeriodicCandidateReceiptSelection<'_>],
    terminal: PeriodicCandidateReceiptSelection<'_>,
    selected_batch_sha256: &str,
    expected: &apexes_oms::CoherentCheckpointReceipt,
) -> Result<PeriodicBatchProposal, PeriodicBatchError> {
    let proposal = inspect_periodic_batch(periodic, terminal)?;
    if proposal.sha256() != selected_batch_sha256 {
        return Err(PeriodicCommitmentError::Digest.into());
    }
    let selected = periodic
        .iter()
        .copied()
        .chain(std::iter::once(terminal))
        .collect::<Vec<_>>();
    let attachments = selected
        .iter()
        .map(|s| {
            s.receipt
                .encode()
                .map_err(|_| PeriodicCommitmentError::Invalid)
        })
        .collect::<Result<Vec<_>, _>>()?;
    let members = selected
        .iter()
        .zip(&attachments)
        .zip(proposal.members())
        .map(|((s, attachment), m)| {
            let c = s.receipt.candidate();
            apexes_oms::RollbackBatchMember {
                checkpoint: &m.checkpoint,
                execution: &c.execution,
                envelope: &c.envelope,
                capture: &c.observation_bytes,
                attachment,
                candidate_sha256: s.sha256,
                attachment_sha256: &m.attachment_sha256,
            }
        })
        .collect::<Vec<_>>();
    store
        .inspect_acknowledged_periodic_batch(
            proposal.predecessor(),
            &members,
            selected_batch_sha256,
            expected,
        )
        .await
        .map_err(|_| PeriodicCommitmentError::FreshInspection)?;
    Ok(proposal)
}

/// Construct the independently selected expected terminal receipt from
/// exact final candidate bytes, not from a database result.
pub fn expected_batch_terminal(
    proposal: &PeriodicBatchProposal,
) -> apexes_oms::CoherentCheckpointReceipt {
    let m = &proposal.members()[proposal.members().len() - 1];
    apexes_oms::CoherentCheckpointReceipt {
        version: 1,
        checkpoint: m.checkpoint.clone(),
        run_scope: proposal.run_scope(),
        last_intent: m.last_intent,
        fill_sequence: m.fill_sequence,
        terminal_sequence: m.terminal_sequence,
        order_count: m.order_count,
        fill_count: m.fill_count,
        journal_sha256: m.journal_sha256.clone(),
        capture_sha256: Some(m.capture_sha256.clone()),
        ems: m.ems.as_ref().map(apexes_oms::EmsCheckpointReceipt::from),
    }
}

pub(crate) async fn publish_periodic_batch(
    manager: &mut OrderManager,
    periodic: &[PeriodicCandidateReceiptSelection<'_>],
    terminal: PeriodicCandidateReceiptSelection<'_>,
    selected_batch_sha256: &str,
) -> Result<apexes_oms::CoherentCheckpointReceipt, apexes_oms::BatchPublicationError> {
    use apexes_oms::BatchPublicationError as E;
    let proposal = inspect_periodic_batch(periodic, terminal).map_err(|_| E::NotAttempted)?;
    if proposal.sha256() != selected_batch_sha256 {
        return Err(E::NotAttempted);
    }
    let selected = periodic
        .iter()
        .copied()
        .chain(std::iter::once(terminal))
        .collect::<Vec<_>>();
    let attachments = selected
        .iter()
        .map(|s| s.receipt.encode().map_err(|_| E::NotAttempted))
        .collect::<Result<Vec<_>, _>>()?;
    let members = selected
        .iter()
        .zip(&attachments)
        .zip(proposal.members())
        .map(|((s, attachment), m)| {
            let c = s.receipt.candidate();
            apexes_oms::RollbackBatchMember {
                checkpoint: &m.checkpoint,
                execution: &c.execution,
                envelope: &c.envelope,
                capture: &c.observation_bytes,
                attachment,
                candidate_sha256: s.sha256,
                attachment_sha256: &m.attachment_sha256,
            }
        })
        .collect::<Vec<_>>();
    manager
        .publish_periodic_batch(proposal.predecessor(), &members, selected_batch_sha256)
        .await
}

/// Resolve a previously selected attempt without writing or retrying.
/// Only exact acknowledged state or exact original unchanged state
/// qualifies; any other observation remains unresolved.
pub async fn resolve_periodic_batch_commit(
    store: &mut apexes_oms::OrderStore,
    periodic: &[PeriodicCandidateReceiptSelection<'_>],
    terminal: PeriodicCandidateReceiptSelection<'_>,
    selected_batch_sha256: &str,
    expected: &apexes_oms::CoherentCheckpointReceipt,
) -> Result<apexes_oms::BatchCommitState, PeriodicBatchError> {
    let proposal = inspect_periodic_batch(periodic, terminal)?;
    if proposal.sha256() != selected_batch_sha256 {
        return Err(PeriodicCommitmentError::Digest.into());
    }
    let selected = periodic
        .iter()
        .copied()
        .chain(std::iter::once(terminal))
        .collect::<Vec<_>>();
    let attachments = selected
        .iter()
        .map(|s| {
            s.receipt
                .encode()
                .map_err(|_| PeriodicCommitmentError::Invalid)
        })
        .collect::<Result<Vec<_>, _>>()?;
    let members = selected
        .iter()
        .zip(&attachments)
        .zip(proposal.members())
        .map(|((s, attachment), m)| {
            let c = s.receipt.candidate();
            apexes_oms::RollbackBatchMember {
                checkpoint: &m.checkpoint,
                execution: &c.execution,
                envelope: &c.envelope,
                capture: &c.observation_bytes,
                attachment,
                candidate_sha256: s.sha256,
                attachment_sha256: &m.attachment_sha256,
            }
        })
        .collect::<Vec<_>>();
    store
        .resolve_periodic_batch_commit(
            proposal.predecessor(),
            &members,
            selected_batch_sha256,
            expected,
        )
        .await
        .map_err(|_| PeriodicCommitmentError::FreshInspection.into())
}

#[cfg(test)]
mod tests {
    use super::*;
    use apexes_strategy::{PeriodicEmsParentCallback, PeriodicEmsPrefix};
    use chrono::TimeZone;

    #[test]
    fn expected_terminal_preserves_exact_ems_callback_receipt() {
        let at = chrono::Utc.timestamp_opt(1_800_000_000, 0).unwrap();
        let checkpoint = CheckpointReceipt {
            identity: apexes_strategy::checkpoint::StateIdentity {
                strategy: "fixture".into(),
                revision: "fixture".into(),
                config_sha256: "a".repeat(64),
                scope: "fixture".into(),
                payload_version: 1,
            },
            cursor: apexes_strategy::checkpoint::StateCursor {
                ordinal: 2,
                observed_at: at,
            },
            envelope_sha256: "b".repeat(64),
        };
        let ems = PeriodicEmsPrefix {
            parent_count: 1,
            child_count: 0,
            allocation_count: 1,
            journal_sha256: "c".repeat(64),
            parent_callbacks: vec![PeriodicEmsParentCallback {
                parent_id: uuid::Uuid::from_u128(7),
                intent_ordinal: 1,
                phase: "failed".into(),
            }],
        };
        let proposal = PeriodicBatchProposal {
            version: 1,
            predecessor: checkpoint.clone(),
            owner_sha256: "d".repeat(64),
            run_scope: uuid::Uuid::from_u128(9),
            members: vec![PeriodicBatchMember {
                checkpoint: checkpoint.clone(),
                candidate_sha256: "e".repeat(64),
                attachment_sha256: "f".repeat(64),
                capture_sha256: "1".repeat(64),
                journal_sha256: "2".repeat(64),
                last_intent: 1,
                fill_sequence: 0,
                terminal_sequence: 0,
                order_count: 0,
                fill_count: 0,
                ems: Some(ems.clone()),
            }],
            sha256: "3".repeat(64),
        };
        let mut direct_only = proposal.members[0].clone();
        direct_only.ems = None;
        assert!(
            serde_json::to_value(&direct_only)
                .unwrap()
                .get("ems")
                .is_none()
        );

        let terminal = expected_batch_terminal(&proposal);
        let actual = terminal.ems.unwrap();
        assert_eq!(actual.parent_count, ems.parent_count);
        assert_eq!(actual.child_count, ems.child_count);
        assert_eq!(actual.allocation_count, ems.allocation_count);
        assert_eq!(actual.journal_sha256, ems.journal_sha256);
        assert_eq!(actual.parent_callbacks.len(), 1);
        assert_eq!(
            actual.parent_callbacks[0].parent_id,
            uuid::Uuid::from_u128(7)
        );
        assert_eq!(actual.parent_callbacks[0].intent_ordinal, 1);
        assert_eq!(actual.parent_callbacks[0].phase, "failed");
    }
}
