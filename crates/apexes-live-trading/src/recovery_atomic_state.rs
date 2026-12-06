//! Joint isolated strategy-checkpoint and Spot-ledger recovery qualification.
//! No restored candidate escapes this inspection API.
use crate::{LedgerContinuityError, StrategyRecoveryError, strategy_recovery::RecoverySelection};
use apexes_backtest::observation_receipt::CapturedObservations;
use apexes_core::{Fill, Instrument};
use apexes_strategy::{Strategy, checkpoint};
use thiserror::Error;

#[derive(Debug, Error)]
pub enum AtomicStrategyLedgerError {
    #[error("selected strategy checkpoint receipt or adjacent observation boundary differs")]
    Receipt,
    #[error("independent recovery selection refused: {0}")]
    Selection(#[from] StrategyRecoveryError),
    #[error("strategy checkpoint verification or restore failed: {0}")]
    Strategy(#[from] checkpoint::CheckpointError),
    #[error("strategy source identity is not independently pinned to both candidates")]
    SourceMismatch,
    #[error("restored strategy did not reproduce the exact selected checkpoint bytes")]
    StrategyRoundTrip,
    #[error("isolated Spot-ledger restoration or replay failed: {0}")]
    Ledger(#[from] LedgerContinuityError),
}

/// All independently selected evidence needed for one joint restore check.
pub struct AtomicStrategyLedgerInput<'a> {
    checkpoint_bytes: &'a [u8],
    receipt: &'a checkpoint::CheckpointReceipt,
    source_sha256: Option<&'a str>,
    predecessor: &'a CapturedObservations,
    successor: &'a CapturedObservations,
    instruments: &'a [Instrument],
    fills: &'a [Fill],
}

impl<'a> AtomicStrategyLedgerInput<'a> {
    /// Build an input from explicitly selected checkpoint metadata. The
    /// inspector still validates the receipt against the exact envelope.
    pub fn new(
        checkpoint_bytes: &'a [u8],
        receipt: &'a checkpoint::CheckpointReceipt,
        source_sha256: Option<&'a str>,
        predecessor: &'a CapturedObservations,
        successor: &'a CapturedObservations,
        instruments: &'a [Instrument],
        fills: &'a [Fill],
    ) -> Self {
        Self {
            checkpoint_bytes,
            receipt,
            source_sha256,
            predecessor,
            successor,
            instruments,
            fills,
        }
    }

    /// Preferred constructor when the independently selected recovery receipt
    /// is available. It validates the selection and carries its source pin.
    pub fn from_selection(
        checkpoint_bytes: &'a [u8],
        selection: &'a RecoverySelection,
        predecessor: &'a CapturedObservations,
        successor: &'a CapturedObservations,
        instruments: &'a [Instrument],
        fills: &'a [Fill],
    ) -> Result<Self, AtomicStrategyLedgerError> {
        selection.validate()?;
        Ok(Self::new(
            checkpoint_bytes,
            selection.receipt(),
            selection.source_sha256(),
            predecessor,
            successor,
            instruments,
            fills,
        ))
    }
}

/// Verify and restore a strategy checkpoint into a fresh isolated candidate,
/// verify that the candidate re-encodes the exact selected bytes, then restore
/// and replay the adjacent Spot-ledger handoff. Both operations must succeed
/// before this function returns success. All candidates are consumed and
/// dropped; no strategy, ledger, callback state, startup claim, or order
/// authority is returned or mutated.
///
/// The supplied strategy instances must be isolated candidates with no shared
/// mutable state or external side effects, as required by the checkpoint API.
pub fn inspect_atomic_strategy_ledger_handoff<S: Strategy>(
    mut active: S,
    candidate: S,
    input: AtomicStrategyLedgerInput<'_>,
) -> Result<(), AtomicStrategyLedgerError> {
    let AtomicStrategyLedgerInput {
        checkpoint_bytes,
        receipt,
        source_sha256,
        predecessor,
        successor,
        instruments,
        fills,
    } = input;
    receipt.validate_metadata()?;
    match (
        source_sha256,
        active.checkpoint_source_sha256(),
        candidate.checkpoint_source_sha256(),
    ) {
        (None, None, None) => {}
        (Some(expected), Some(active), Some(candidate))
            if active == expected && candidate == expected => {}
        _ => return Err(AtomicStrategyLedgerError::SourceMismatch),
    }
    if predecessor.receipt.through != receipt.cursor
        || successor.receipt.predecessor != receipt.cursor
    {
        return Err(AtomicStrategyLedgerError::Receipt);
    }
    let verified =
        checkpoint::verify_checkpoint(checkpoint_bytes, &receipt.identity, receipt.cursor)?;
    if &verified != receipt {
        return Err(AtomicStrategyLedgerError::Receipt);
    }
    checkpoint::restore(
        &mut active,
        candidate,
        checkpoint_bytes,
        &receipt.identity,
        receipt.cursor,
    )?;
    let restored = checkpoint::capture(&active, receipt.identity.clone(), receipt.cursor)?;
    if restored != checkpoint_bytes {
        return Err(AtomicStrategyLedgerError::StrategyRoundTrip);
    }
    crate::recovery_ledger::compare_restored_ledger_handoff(
        predecessor,
        successor,
        instruments,
        fills,
    )?;
    Ok(())
}
