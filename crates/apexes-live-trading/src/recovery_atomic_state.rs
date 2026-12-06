//! Joint isolated strategy-checkpoint and Spot-ledger recovery preparation.
//! The prepared candidate is not a durable claim or runtime startup token.
use crate::{LedgerContinuityError, StrategyRecoveryError, strategy_recovery::RecoverySelection};
use apexes_backtest::{ledger::PortfolioLedger, observation_receipt::CapturedObservations};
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
    #[error("recovery segments are empty, oversized, or not exactly adjacent")]
    SegmentChain,
    #[error("repeated checkpoints do not bind one exact ordered ledger restart chain")]
    RestartChain,
    #[error("isolated Spot-ledger restoration or replay failed: {0}")]
    Ledger(#[from] LedgerContinuityError),
}

/// One exact retained observation-ledger handoff segment. A multi-run chain
/// requires each segment's predecessor to equal the prior segment's successor.
pub struct AtomicStrategyLedgerSegment<'a> {
    predecessor: &'a CapturedObservations,
    successor: &'a CapturedObservations,
    instruments: &'a [Instrument],
    fills: &'a [Fill],
}

impl<'a> AtomicStrategyLedgerSegment<'a> {
    pub fn new(
        predecessor: &'a CapturedObservations,
        successor: &'a CapturedObservations,
        instruments: &'a [Instrument],
        fills: &'a [Fill],
    ) -> Self {
        Self {
            predecessor,
            successor,
            instruments,
            fills,
        }
    }
}

/// All independently selected evidence needed for one joint restore chain.
/// Segment order is causal order; the first predecessor must bind to the
/// selected strategy checkpoint cursor.
pub struct AtomicStrategyLedgerInput<'a> {
    checkpoint_bytes: &'a [u8],
    receipt: &'a checkpoint::CheckpointReceipt,
    source_sha256: Option<&'a str>,
    segments: Vec<AtomicStrategyLedgerSegment<'a>>,
}

impl<'a> AtomicStrategyLedgerInput<'a> {
    /// Build a one-segment input for compatibility with adjacent-run callers.
    pub fn new(
        checkpoint_bytes: &'a [u8],
        receipt: &'a checkpoint::CheckpointReceipt,
        source_sha256: Option<&'a str>,
        predecessor: &'a CapturedObservations,
        successor: &'a CapturedObservations,
        instruments: &'a [Instrument],
        fills: &'a [Fill],
    ) -> Self {
        Self::from_segments(
            checkpoint_bytes,
            receipt,
            source_sha256,
            vec![AtomicStrategyLedgerSegment::new(
                predecessor,
                successor,
                instruments,
                fills,
            )],
        )
    }

    /// Build a bounded multi-run handoff chain in causal order. Shape and
    /// adjacency are checked again during preparation, not trusted here.
    pub fn from_segments(
        checkpoint_bytes: &'a [u8],
        receipt: &'a checkpoint::CheckpointReceipt,
        source_sha256: Option<&'a str>,
        segments: Vec<AtomicStrategyLedgerSegment<'a>>,
    ) -> Self {
        Self {
            checkpoint_bytes,
            receipt,
            source_sha256,
            segments,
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

    /// Source-pinned selection constructor for a complete retained run chain.
    pub fn from_selection_segments(
        checkpoint_bytes: &'a [u8],
        selection: &'a RecoverySelection,
        segments: Vec<AtomicStrategyLedgerSegment<'a>>,
    ) -> Result<Self, AtomicStrategyLedgerError> {
        selection.validate()?;
        Ok(Self::from_segments(
            checkpoint_bytes,
            selection.receipt(),
            selection.source_sha256(),
            segments,
        ))
    }
}

/// One independently constructed strategy candidate pair and its exact
/// selected checkpoint bytes at a retained observation boundary. Both strategy
/// instances must be fresh and isolated from every other checkpoint pair.
pub struct AtomicStrategyCheckpoint<'a, S> {
    active: S,
    candidate: S,
    checkpoint_bytes: &'a [u8],
    receipt: &'a checkpoint::CheckpointReceipt,
    source_sha256: Option<&'a str>,
}

impl<'a, S> AtomicStrategyCheckpoint<'a, S> {
    pub fn new(
        active: S,
        candidate: S,
        checkpoint_bytes: &'a [u8],
        receipt: &'a checkpoint::CheckpointReceipt,
        source_sha256: Option<&'a str>,
    ) -> Self {
        Self {
            active,
            candidate,
            checkpoint_bytes,
            receipt,
            source_sha256,
        }
    }
}

/// A bounded sequence of independently restored strategy checkpoints joined
/// by exact retained ledger handoff segments. There must be one more checkpoint
/// than segment: every segment's successor cursor is the next checkpoint's
/// cursor. This proves repeated offline restoration, not strategy progression
/// or live startup authority.
pub struct RepeatableAtomicStrategyLedgerInput<'a, S> {
    checkpoints: Vec<AtomicStrategyCheckpoint<'a, S>>,
    segments: Vec<AtomicStrategyLedgerSegment<'a>>,
}

impl<'a, S> RepeatableAtomicStrategyLedgerInput<'a, S> {
    pub fn new(
        checkpoints: Vec<AtomicStrategyCheckpoint<'a, S>>,
        segments: Vec<AtomicStrategyLedgerSegment<'a>>,
    ) -> Self {
        Self {
            checkpoints,
            segments,
        }
    }
}

/// Final in-memory state after every selected strategy checkpoint has been
/// restored and every adjacent Spot ledger segment has replayed exactly.
pub struct PreparedRepeatableAtomicStrategyLedgerRecovery<S> {
    strategy: S,
    ledger: PortfolioLedger,
    receipts: Vec<checkpoint::CheckpointReceipt>,
}

impl<S> PreparedRepeatableAtomicStrategyLedgerRecovery<S> {
    pub fn strategy(&self) -> &S {
        &self.strategy
    }

    pub fn ledger(&self) -> &PortfolioLedger {
        &self.ledger
    }

    pub fn receipts(&self) -> &[checkpoint::CheckpointReceipt] {
        &self.receipts
    }

    pub fn into_parts(self) -> (S, PortfolioLedger, Vec<checkpoint::CheckpointReceipt>) {
        (self.strategy, self.ledger, self.receipts)
    }
}

/// Reconstruct each selected strategy checkpoint using its own fresh candidate
/// pair, then replay the matching retained Spot ledger segment. Checkpoint
/// identity/source pins must remain stable and every cursor must line up exactly
/// with its predecessor/successor capture. Only the final strategy and ledger
/// are returned, together, after all restarts pass. This remains an offline
/// qualification API: it neither proves strategy event progression nor
/// consumes a durable startup claim.
pub fn prepare_repeatable_atomic_strategy_ledger_recovery<S: Strategy>(
    input: RepeatableAtomicStrategyLedgerInput<'_, S>,
) -> Result<PreparedRepeatableAtomicStrategyLedgerRecovery<S>, AtomicStrategyLedgerError> {
    let RepeatableAtomicStrategyLedgerInput {
        checkpoints,
        segments,
    } = input;
    if checkpoints.len() < 2
        || checkpoints.len() > 65
        || segments.len() + 1 != checkpoints.len()
        || segments.is_empty()
    {
        return Err(AtomicStrategyLedgerError::RestartChain);
    }
    let total_records = segments.iter().try_fold(0usize, |total, segment| {
        total.checked_add(segment.successor.records.len())
    });
    let total_fills = segments.iter().try_fold(0usize, |total, segment| {
        total.checked_add(segment.fills.len())
    });
    if total_records.is_none_or(|total| total > 32_768)
        || total_fills.is_none_or(|total| total > 32_768)
    {
        return Err(AtomicStrategyLedgerError::SegmentChain);
    }
    if segments
        .windows(2)
        .any(|pair| pair[0].successor != pair[1].predecessor)
    {
        return Err(AtomicStrategyLedgerError::SegmentChain);
    }

    let first_identity = checkpoints[0].receipt.identity.clone();
    let first_source = checkpoints[0].source_sha256.map(str::to_owned);
    if checkpoints
        .iter()
        .any(|checkpoint| checkpoint.receipt.identity != first_identity)
        || checkpoints.windows(2).any(|pair| {
            pair[1].receipt.cursor.ordinal <= pair[0].receipt.cursor.ordinal
                || pair[1].receipt.cursor.observed_at < pair[0].receipt.cursor.observed_at
        })
        || segments.iter().enumerate().any(|(index, segment)| {
            segment.predecessor.receipt.through != checkpoints[index].receipt.cursor
                || segment.successor.receipt.through != checkpoints[index + 1].receipt.cursor
        })
    {
        return Err(AtomicStrategyLedgerError::RestartChain);
    }
    if checkpoints
        .iter()
        .any(|checkpoint| checkpoint.source_sha256.map(str::to_owned) != first_source)
    {
        return Err(AtomicStrategyLedgerError::SourceMismatch);
    }
    let mut receipts = Vec::with_capacity(checkpoints.len());
    let mut final_strategy = None;
    let mut final_ledger = None;
    for (index, checkpoint_input) in checkpoints.into_iter().enumerate() {
        let AtomicStrategyCheckpoint {
            mut active,
            candidate,
            checkpoint_bytes,
            receipt,
            source_sha256,
        } = checkpoint_input;
        receipt.validate_metadata()?;
        if receipt.identity != first_identity {
            return Err(AtomicStrategyLedgerError::RestartChain);
        }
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

        if index < segments.len() {
            let segment = &segments[index];
            final_ledger = Some(crate::recovery_ledger::restore_ledger_handoff_candidate(
                segment.predecessor,
                segment.successor,
                segment.instruments,
                segment.fills,
            )?);
        }
        receipts.push(receipt.clone());
        final_strategy = Some(active);
    }
    let strategy = final_strategy.ok_or(AtomicStrategyLedgerError::RestartChain)?;
    let ledger = final_ledger.ok_or(AtomicStrategyLedgerError::RestartChain)?;
    Ok(PreparedRepeatableAtomicStrategyLedgerRecovery {
        strategy,
        ledger,
        receipts,
    })
}

/// A single owned, fully verified strategy/ledger recovery candidate. The
/// candidate exposes immutable views only; callers must consume the whole
/// value with `into_parts` rather than obtaining one mutable subsystem early.
/// This is a prepared in-memory candidate, not a durable startup claim.
pub struct PreparedAtomicStrategyLedgerRecovery<S> {
    strategy: S,
    ledger: PortfolioLedger,
    receipt: checkpoint::CheckpointReceipt,
}

impl<S> PreparedAtomicStrategyLedgerRecovery<S> {
    pub fn strategy(&self) -> &S {
        &self.strategy
    }

    pub fn ledger(&self) -> &PortfolioLedger {
        &self.ledger
    }

    pub fn receipt(&self) -> &checkpoint::CheckpointReceipt {
        &self.receipt
    }

    /// Consume the jointly prepared candidate as one value. This operation is
    /// infallible because every validation and replay completed in prepare.
    pub fn into_parts(self) -> (S, PortfolioLedger, checkpoint::CheckpointReceipt) {
        (self.strategy, self.ledger, self.receipt)
    }
}

/// Verify and restore a strategy checkpoint into a fresh isolated candidate,
/// require byte-for-byte checkpoint re-encoding, and reconstruct the successor
/// Spot ledger from its retained nonflat opening state. Return both prepared
/// candidates together only after ordered replay reproduces exact closing
/// ledger evidence. No durable claim, callback replay, startup gate or order
/// authority is changed.
///
/// The supplied strategy instances must be isolated candidates with no shared
/// mutable state or external side effects, as required by the checkpoint API.
pub fn prepare_atomic_strategy_ledger_handoff<S: Strategy>(
    mut active: S,
    candidate: S,
    input: AtomicStrategyLedgerInput<'_>,
) -> Result<PreparedAtomicStrategyLedgerRecovery<S>, AtomicStrategyLedgerError> {
    let AtomicStrategyLedgerInput {
        checkpoint_bytes,
        receipt,
        source_sha256,
        segments,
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
    if segments.is_empty() || segments.len() > 64 {
        return Err(AtomicStrategyLedgerError::SegmentChain);
    }
    let total_records = segments.iter().try_fold(0usize, |total, segment| {
        total.checked_add(segment.successor.records.len())
    });
    let total_fills = segments.iter().try_fold(0usize, |total, segment| {
        total.checked_add(segment.fills.len())
    });
    if total_records.is_none_or(|total| total > 32_768)
        || total_fills.is_none_or(|total| total > 32_768)
    {
        return Err(AtomicStrategyLedgerError::SegmentChain);
    }
    if segments[0].predecessor.receipt.through != receipt.cursor {
        return Err(AtomicStrategyLedgerError::Receipt);
    }
    if segments
        .windows(2)
        .any(|pair| pair[0].successor != pair[1].predecessor)
    {
        return Err(AtomicStrategyLedgerError::SegmentChain);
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
    let mut ledger = None;
    for segment in &segments {
        ledger = Some(crate::recovery_ledger::restore_ledger_handoff_candidate(
            segment.predecessor,
            segment.successor,
            segment.instruments,
            segment.fills,
        )?);
    }
    let ledger = ledger.ok_or(AtomicStrategyLedgerError::SegmentChain)?;
    Ok(PreparedAtomicStrategyLedgerRecovery {
        strategy: active,
        ledger,
        receipt: receipt.clone(),
    })
}

/// Inspection-only compatibility wrapper. It performs the same joint restore
/// as preparation but deliberately discards both candidates.
pub fn inspect_atomic_strategy_ledger_handoff<S: Strategy>(
    active: S,
    candidate: S,
    input: AtomicStrategyLedgerInput<'_>,
) -> Result<(), AtomicStrategyLedgerError> {
    prepare_atomic_strategy_ledger_handoff(active, candidate, input).map(drop)
}
