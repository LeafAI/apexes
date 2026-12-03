//! F04.02: selected execution-free recovery turnover, rollback only.
//! No live admission, durable claim replacement or committed acknowledgement.
use super::*;

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RecoveryTurnoverReceipt {
    pub version: u32,
    pub owner_sha256: String,
    pub original_claim: CheckpointReceipt,
    pub previous: CoherentCheckpointReceipt,
    pub next: CoherentCheckpointReceipt,
    pub sha256: String,
}

impl RecoveryTurnoverReceipt {
    pub fn build(
        owner_sha256: &str,
        original_claim: &CheckpointReceipt,
        previous: &CoherentCheckpointReceipt,
        closing: &CheckpointReceipt,
        next_scope: uuid::Uuid,
        attachment_sha256: &str,
    ) -> Result<Self> {
        use CheckpointStoreError as E;
        validate_transition(Some(original_claim), &previous.checkpoint)?;
        validate_transition(Some(&previous.checkpoint), closing)?;
        if previous.version != 1
            || previous.run_scope.is_nil()
            || next_scope.is_nil()
            || next_scope == previous.run_scope
            || previous.last_intent != 0
            || previous.fill_sequence != 0
            || previous.terminal_sequence != 0
            || previous.order_count != 0
            || previous.fill_count != 0
            || !valid_digest(owner_sha256)
            || !valid_digest(&previous.journal_sha256)
            || previous
                .capture_sha256
                .as_deref()
                .is_none_or(|s| !valid_digest(s))
            || !valid_digest(attachment_sha256)
        {
            return Err(E::Boundary);
        }
        let next = CoherentCheckpointReceipt {
            version: 1,
            checkpoint: closing.clone(),
            run_scope: next_scope,
            last_intent: 0,
            fill_sequence: 0,
            terminal_sequence: 0,
            order_count: 0,
            fill_count: 0,
            journal_sha256: previous.journal_sha256.clone(),
            capture_sha256: Some(attachment_sha256.to_owned()),
            ems: None,
        };
        let bytes = serde_json::to_vec(&(owner_sha256, original_claim, previous, &next))
            .map_err(|_| E::Corrupt)?;
        let mut hash = Sha256::new();
        hash.update(b"apexes-empty-recovery-turnover-v1\0");
        hash.update((bytes.len() as u64).to_be_bytes());
        hash.update(bytes);
        Ok(Self {
            version: 1,
            owner_sha256: owner_sha256.to_owned(),
            original_claim: original_claim.clone(),
            previous: previous.clone(),
            next,
            sha256: format!("{:x}", hash.finalize()),
        })
    }

    pub fn verify(&self) -> Result<()> {
        let digest = self
            .next
            .capture_sha256
            .as_deref()
            .ok_or(CheckpointStoreError::Boundary)?;
        if &Self::build(
            &self.owner_sha256,
            &self.original_claim,
            &self.previous,
            &self.next.checkpoint,
            self.next.run_scope,
            digest,
        )? != self
        {
            return Err(CheckpointStoreError::Corrupt);
        }
        Ok(())
    }
}

fn valid_digest(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}
