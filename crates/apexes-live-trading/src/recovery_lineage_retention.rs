//! F04.02: independently retained execution-free recovery lineage proposal.
//! Detached evidence only; not a committed database boundary.
use crate::{
    timer_attachment_retention::RetainedTimerAttachment,
    timer_checkpoint_attachment::{attachment_sha256, decode_attachment},
};
use apexes_backtest::continued_timer_capture::{ContinuedTimerCapture, ContinuedTimerOpening};
use apexes_core::ApexesError;
use apexes_oms::RecoveryTurnoverReceipt;
use std::path::Path;

const MAGIC: &[u8; 8] = b"APXRL001";
const FRAME: usize = 12;
const MAX_HEADER: usize = 32 * 1024;
const MAX_FILE: usize = FRAME + MAX_HEADER + ContinuedTimerCapture::MAX_DURABLE_BYTES;

fn refused(error: impl std::fmt::Display) -> ApexesError {
    ApexesError::InvalidBacktestConfig {
        reason: format!("recovery lineage proposal: {error}"),
    }
}

/// Canonical metadata and continuation bytes selected against the
/// independently retained original proposal.
pub struct RetainedRecoveryLineage {
    receipt: RecoveryTurnoverReceipt,
    continuation: ContinuedTimerCapture,
}

impl RetainedRecoveryLineage {
    pub fn receipt(&self) -> &RecoveryTurnoverReceipt {
        &self.receipt
    }

    pub fn continuation(&self) -> &ContinuedTimerCapture {
        &self.continuation
    }

    pub fn read_verified(
        path: &Path,
        expected_sha256: &str,
        original: &RetainedTimerAttachment,
    ) -> Result<Self, ApexesError> {
        let bytes =
            crate::strategy_recovery::read_bounded_receipt_file(path, MAX_FILE).map_err(refused)?;
        Self::decode_verified(&bytes, expected_sha256, original)
    }

    pub fn decode_verified(
        bytes: &[u8],
        expected_sha256: &str,
        original: &RetainedTimerAttachment,
    ) -> Result<Self, ApexesError> {
        if bytes.len() < FRAME
            || bytes.len() > MAX_FILE
            || &bytes[..8] != MAGIC
            || attachment_sha256(bytes) != expected_sha256
        {
            return Err(refused("invalid selected file digest or framing"));
        }
        let len = u32::from_be_bytes(bytes[8..FRAME].try_into().map_err(refused)?) as usize;
        if len == 0 || len > MAX_HEADER {
            return Err(refused("header capacity"));
        }
        let end = FRAME + len;
        let header = bytes
            .get(FRAME..end)
            .ok_or_else(|| refused("truncated header"))?;
        let attachment = bytes
            .get(end..)
            .ok_or_else(|| refused("missing continuation"))?;
        let receipt: RecoveryTurnoverReceipt = serde_json::from_slice(header).map_err(refused)?;
        if serde_json::to_vec(&receipt).map_err(refused)? != header {
            return Err(refused("noncanonical header"));
        }
        verify_selection(&receipt, original)?;
        let selected = original.selection();
        let digest = original
            .proposed()
            .capture_sha256
            .as_deref()
            .ok_or_else(|| refused("missing original attachment digest"))?;
        let (_, previous) =
            decode_attachment(original.attachment(), digest, &selected).map_err(refused)?;
        let opening = ContinuedTimerOpening {
            checkpoint: selected.closing,
            expected: selected.timer,
            previous: &previous,
            scope: selected.scope,
        };
        let expected = receipt
            .next
            .capture_sha256
            .as_deref()
            .ok_or_else(|| refused("missing continuation digest"))?;
        let continuation = ContinuedTimerCapture::decode_verified(attachment, expected, &opening)?;
        if continuation.closing != receipt.next.checkpoint {
            return Err(refused("selected closing checkpoint mismatch"));
        }
        Ok(Self {
            receipt,
            continuation,
        })
    }
}

fn verify_selection(
    receipt: &RecoveryTurnoverReceipt,
    original: &RetainedTimerAttachment,
) -> Result<(), ApexesError> {
    receipt.verify().map_err(refused)?;
    let selected = original.selection();
    if receipt.owner_sha256 != selected.execution.owner_sha256
        || &receipt.original_claim != selected.predecessor
        || &receipt.previous != original.proposed()
    {
        return Err(refused("original proposal selection mismatch"));
    }
    Ok(())
}

/// Bind the proposed next generation to the original independently
/// retained proposal and exact continuation bytes before writing.
pub fn encode_recovery_lineage(
    receipt: &RecoveryTurnoverReceipt,
    original: &RetainedTimerAttachment,
    continuation: &ContinuedTimerCapture,
) -> Result<Vec<u8>, ApexesError> {
    verify_selection(receipt, original)?;
    let selected = original.selection();
    let digest = original
        .proposed()
        .capture_sha256
        .as_deref()
        .ok_or_else(|| refused("missing original digest"))?;
    let (_, previous) =
        decode_attachment(original.attachment(), digest, &selected).map_err(refused)?;
    let opening = ContinuedTimerOpening {
        checkpoint: selected.closing,
        expected: selected.timer,
        previous: &previous,
        scope: selected.scope,
    };
    let attachment = continuation.encode_durable(&opening)?;
    if continuation.closing != receipt.next.checkpoint
        || receipt.next.capture_sha256.as_deref() != Some(attachment_sha256(&attachment).as_str())
    {
        return Err(refused("continuation selection mismatch"));
    }
    let header = serde_json::to_vec(receipt).map_err(refused)?;
    if header.len() > MAX_HEADER {
        return Err(refused("header capacity"));
    }
    let mut bytes = Vec::with_capacity(FRAME + header.len() + attachment.len());
    bytes.extend_from_slice(MAGIC);
    bytes.extend_from_slice(&(header.len() as u32).to_be_bytes());
    bytes.extend_from_slice(&header);
    bytes.extend_from_slice(&attachment);
    Ok(bytes)
}

/// Exclusive private synced creation. Returned digest must be retained
/// independently; this file does not acknowledge database publication.
pub fn retain_recovery_lineage(
    path: &Path,
    receipt: &RecoveryTurnoverReceipt,
    original: &RetainedTimerAttachment,
    continuation: &ContinuedTimerCapture,
) -> Result<String, ApexesError> {
    let bytes = encode_recovery_lineage(receipt, original, continuation)?;
    let digest = attachment_sha256(&bytes);
    crate::strategy_recovery::write_receipt_file(path, &bytes).map_err(refused)?;
    Ok(digest)
}
