//! Independent, bounded selection of a timer history receipt. The original
//! committed boundary and all segment evidence are still required at readback.
//! No new durable boundary, execution permit or exchange attestation.
use crate::{
    strategy_recovery::{digest_valid, read_bounded_receipt_file, write_receipt_file},
    timer_attachment_retention::RetainedTimerAttachment,
    timer_checkpoint_attachment::{attachment_sha256, decode_attachment},
};
use apexes_backtest::{
    supplemental_timer_evidence::{CapturedSupplementalTimers, SupplementalTimerReceipt},
    timer_history::{MAX_BYTES, MAX_SEGMENTS, TimerHistoryReceipt, TimerHistorySegment},
};
use apexes_core::{ApexesError, Venue};
use std::path::Path;

const MAX_RECEIPT: usize = 32 * 1024;

#[derive(serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct HistoryFile {
    version: u32,
    original_proposal_sha256: String,
    history: TimerHistoryReceipt,
}

fn refused(error: impl std::fmt::Display) -> ApexesError {
    ApexesError::InvalidBacktestConfig {
        reason: format!("timer history receipt: {error}"),
    }
}

fn verify(
    history: &TimerHistoryReceipt,
    original: &RetainedTimerAttachment,
    segments: &[TimerHistorySegment<'_>],
) -> Result<(), ApexesError> {
    let selection = original.selection();
    let digest = original
        .proposed()
        .capture_sha256
        .as_deref()
        .ok_or_else(|| refused("missing original digest"))?;
    let (_, previous) =
        decode_attachment(original.attachment(), digest, &selection).map_err(refused)?;
    history
        .verify(selection.closing, &previous, selection.scope, segments)
        .map_err(refused)
}

/// Exclusive synced retention. The returned digest must be independently
/// preserved; this metadata does not contain the segment payloads.
pub fn retain_timer_history(
    path: &Path,
    history: &TimerHistoryReceipt,
    original: &RetainedTimerAttachment,
    segments: &[TimerHistorySegment<'_>],
) -> Result<String, ApexesError> {
    verify(history, original, segments)?;
    let bytes = serde_json::to_vec(&HistoryFile {
        version: 1,
        original_proposal_sha256: original.file_sha256().to_owned(),
        history: history.clone(),
    })
    .map_err(refused)?;
    if bytes.len() > MAX_RECEIPT {
        return Err(refused("capacity"));
    }
    let digest = attachment_sha256(&bytes);
    write_receipt_file(path, &bytes).map_err(refused)?;
    Ok(digest)
}

/// No receipt discovery or fallback. The caller selects the digest,
/// original proposal and complete ordered segment evidence independently.
pub fn read_timer_history(
    path: &Path,
    sha256: &str,
    original: &RetainedTimerAttachment,
    segments: &[TimerHistorySegment<'_>],
) -> Result<TimerHistoryReceipt, ApexesError> {
    if !digest_valid(sha256) {
        return Err(refused("invalid selected digest"));
    }
    let bytes = read_bounded_receipt_file(path, MAX_RECEIPT).map_err(refused)?;
    if attachment_sha256(&bytes) != sha256 {
        return Err(refused("selected digest mismatch"));
    }
    let file: HistoryFile = serde_json::from_slice(&bytes).map_err(refused)?;
    if serde_json::to_vec(&file).map_err(refused)? != bytes {
        return Err(refused("noncanonical encoding"));
    }
    if file.version != 1 || file.original_proposal_sha256 != original.file_sha256() {
        return Err(refused("original proposal selection mismatch"));
    }
    verify(&file.history, original, segments)?;
    Ok(file.history)
}

/// Read an independently selected segment payload. The expected file hash,
/// receipt and scope come from the caller, not from the retained file.
/// This does not qualify the segment's continuation or closing checkpoint.
pub fn read_timer_segment_payload(
    path: &Path,
    sha256: &str,
    expected: &SupplementalTimerReceipt,
    scope: &[(Venue, String)],
) -> Result<CapturedSupplementalTimers, ApexesError> {
    read_bounded_segment(path, sha256, expected, scope, MAX_BYTES).map(|(payload, _)| payload)
}

fn read_bounded_segment(
    path: &Path,
    sha256: &str,
    expected: &SupplementalTimerReceipt,
    scope: &[(Venue, String)],
    remaining: usize,
) -> Result<(CapturedSupplementalTimers, usize), ApexesError> {
    if !digest_valid(sha256) {
        return Err(refused("invalid selected segment digest"));
    }
    expected.validate_metadata().map_err(refused)?;
    let bytes = read_bounded_receipt_file(
        path,
        remaining.min(CapturedSupplementalTimers::MAX_DURABLE_BYTES),
    )
    .map_err(refused)?;
    if attachment_sha256(&bytes) != sha256 {
        return Err(refused("selected segment digest mismatch"));
    }
    let payload =
        CapturedSupplementalTimers::decode_verified(&bytes, expected, scope).map_err(refused)?;
    Ok((payload, bytes.len()))
}

/// Explicit selection of one durable segment, independent of its file contents.
pub struct TimerSegmentPayloadSelection<'a> {
    pub path: &'a Path,
    pub sha256: &'a str,
    pub receipt: &'a SupplementalTimerReceipt,
}

/// Read the ordered selected payloads within the shared history byte and
/// count limits. The original evidence is included in the byte budget;
/// the caller must still verify links, closing checkpoints and history.
pub fn read_timer_segment_payloads(
    selected: &[TimerSegmentPayloadSelection<'_>],
    opening: &CapturedSupplementalTimers,
    scope: &[(Venue, String)],
) -> Result<Vec<CapturedSupplementalTimers>, ApexesError> {
    read_timer_segment_payloads_with_budget(selected, opening, scope, MAX_BYTES)
}

/// As above, with a caller-selected smaller total encoded evidence budget.
/// A caller cannot expand the shared history ceiling.
pub fn read_timer_segment_payloads_with_budget(
    selected: &[TimerSegmentPayloadSelection<'_>],
    opening: &CapturedSupplementalTimers,
    scope: &[(Venue, String)],
    byte_budget: usize,
) -> Result<Vec<CapturedSupplementalTimers>, ApexesError> {
    if selected.is_empty() || selected.len() > MAX_SEGMENTS {
        return Err(refused("segment count capacity"));
    }
    // Validate every independently selected receipt and file digest before
    // encoding opening evidence or opening any segment file.
    for entry in selected {
        if !digest_valid(entry.sha256) {
            return Err(refused("invalid selected segment digest"));
        }
        entry.receipt.validate_metadata().map_err(refused)?;
    }
    let opening_len = opening.encode_durable(scope).map_err(refused)?.len();
    let mut remaining = byte_budget
        .min(MAX_BYTES)
        .checked_sub(opening_len)
        .ok_or_else(|| refused("segment byte capacity"))?;
    let mut payloads = Vec::with_capacity(selected.len());
    for entry in selected {
        let (payload, len) =
            read_bounded_segment(entry.path, entry.sha256, entry.receipt, scope, remaining)?;
        remaining = remaining
            .checked_sub(len)
            .ok_or_else(|| refused("segment byte capacity"))?;
        payloads.push(payload);
    }
    Ok(payloads)
}
