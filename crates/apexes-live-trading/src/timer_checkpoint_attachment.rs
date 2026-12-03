//! F04.02: bounded, separately selected combined timer/market attachment
//! for controlled stop-only coherent checkpoint publication and inspection.
//! No managed timer startup or restore authority.
use crate::timer_checkpoint_inspection::{
    TimerCheckpointInspectionError, TimerReplaySelection, qualify_candidate_state,
    verify_market_projection,
};
use apexes_backtest::{
    observation_receipt::CapturedObservations,
    supplemental_timer_evidence::{
        CapturedSupplementalTimers, SupplementalCallback, SupplementalTimerReceipt,
    },
};
use apexes_core::{ApexesError, MarketEvent, Venue};
use apexes_oms::{CoherentCheckpointReceipt, OrderManager, OrderStore};
use apexes_strategy::{
    PeriodicExecutionPrefix, Strategy,
    checkpoint::{CheckpointReceipt, verify_checkpoint},
};
use chrono::{DateTime, Utc};
use serde::Serialize;
use sha2::{Digest, Sha256};
use std::collections::HashMap;

const MAGIC: &[u8; 8] = b"APXTC001";
const FRAME: usize = 20;
const MAX_HEADER: usize = 32 * 1024;
/// Existing PostgreSQL coherent boundary attachment limit.
pub const MAX_ATTACHMENT_BYTES: usize = 68 * 1024 * 1024;

#[derive(Debug, thiserror::Error)]
pub enum TimerAttachmentError {
    #[error("combined timer attachment encoding, capacity or selection refused")]
    Encoding,
    #[error("combined timer attachment execution identities refused")]
    Execution,
    #[error("timer/market evidence refused: {0}")]
    Evidence(#[from] TimerCheckpointInspectionError),
    #[error("coherent attachment database operation refused: {0}")]
    Store(#[from] apexes_oms::CheckpointStoreError),
}
type Result<T> = std::result::Result<T, TimerAttachmentError>;

/// Independent inputs, not discovered from the attachment. The caller
/// retains the resulting exact byte digest separately.
pub struct TimerAttachmentSelection<'a> {
    pub predecessor: &'a CheckpointReceipt,
    pub closing: &'a CheckpointReceipt,
    pub execution: &'a PeriodicExecutionPrefix,
    pub timer: &'a SupplementalTimerReceipt,
    pub scope: &'a [(Venue, String)],
}

fn hash(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

impl TimerAttachmentSelection<'_> {
    fn header(&self) -> Result<Vec<u8>> {
        use TimerAttachmentError::Encoding;
        if !self.execution.valid_rows()
            || self.predecessor.identity != self.closing.identity
            || self.predecessor.cursor.ordinal >= self.closing.cursor.ordinal
            || self.predecessor.cursor.observed_at > self.closing.cursor.observed_at
        {
            return Err(Encoding);
        }
        #[derive(Serialize)]
        struct Header<'a> {
            version: u32,
            predecessor: &'a CheckpointReceipt,
            closing: &'a CheckpointReceipt,
            execution_sha256: String,
            timer: &'a SupplementalTimerReceipt,
        }
        let execution = serde_json::to_vec(self.execution).map_err(|_| Encoding)?;
        let bytes = serde_json::to_vec(&Header {
            version: 1,
            predecessor: self.predecessor,
            closing: self.closing,
            execution_sha256: hash(&execution),
            timer: self.timer,
        })
        .map_err(|_| Encoding)?;
        if bytes.len() > MAX_HEADER {
            return Err(Encoding);
        }
        Ok(bytes)
    }
}

/// Compare direct execution identities and per-stream order. Row hashes
/// bind the selected SQL journal, not serialized callback payloads. Full
/// payload and candidate state comparison remains the detached replay step.
fn verify_execution(
    selected: &TimerAttachmentSelection<'_>,
    market: &CapturedObservations,
    timers: &CapturedSupplementalTimers,
) -> Result<()> {
    use TimerAttachmentError::Execution as E;
    // The v2 empty prefix is intentionally narrower than a journal of
    // rejected/terminal orders. No execution history or intent attempts
    // may be inferred from absence of returned supplemental callbacks.
    if timers.rows.is_empty()
        && (selected.execution.last_intent != 0
            || selected.execution.order_count != 0
            || selected.execution.fill_count != 0
            || selected.execution.fill_sequence != 0
            || selected.execution.terminal_sequence != 0)
    {
        return Err(E);
    }
    let orders: HashMap<_, _> = selected
        .execution
        .rows
        .orders
        .iter()
        .map(|r| (r.id, r))
        .collect();
    let mut fills: Vec<_> = selected.execution.rows.fills.iter().collect();
    fills.sort_by_key(|r| r.delivery_sequence);
    let mut terminals: Vec<_> = orders
        .values()
        .filter(|r| r.terminal_sequence.is_some())
        .copied()
        .collect();
    terminals.sort_by_key(|r| r.terminal_sequence);
    let prefixes = market.fill_observation_prefixes.as_ref().ok_or(E)?;
    if prefixes.len() != fills.len() {
        return Err(E);
    }
    let mut counts = vec![0usize];
    for turn in &timers.pending.capture.turns {
        counts.push(counts.last().copied().ok_or(E)? + usize::from(turn.market.is_some()));
    }
    let (mut fi, mut ti) = (0, 0);
    for row in &timers.rows {
        match &row.callback {
            SupplementalCallback::Fill {
                fill,
                intent_id,
                parent_id,
                parent_executed_quantity,
            } => {
                let expected = fills.get(fi).ok_or(E)?;
                let prefix = prefixes.get(fi).ok_or(E)?;
                if expected.id != fill.id.0
                    || expected.order_id != fill.order_id.0
                    || orders.get(&expected.order_id).map(|o| o.intent) != *intent_id
                    || parent_id.is_some()
                    || parent_executed_quantity.is_some()
                    || prefix.fill_id != fill.id
                    || counts.get(row.after_turn) != Some(&prefix.observations)
                {
                    return Err(E);
                }
                fi += 1;
            }
            SupplementalCallback::Terminal {
                order,
                intent_id,
                parent_id,
                dispatch_id,
            } => {
                let expected = terminals.get(ti).ok_or(E)?;
                if expected.id != order.id.0
                    || *intent_id != Some(expected.intent)
                    || parent_id.is_some()
                    || dispatch_id.is_some()
                {
                    return Err(E);
                }
                ti += 1;
            }
        }
    }
    if fi != fills.len() || ti != terminals.len() {
        return Err(E);
    }
    Ok(())
}

fn validate_evidence(
    selected: &TimerAttachmentSelection<'_>,
    market: &CapturedObservations,
    timers: &CapturedSupplementalTimers,
) -> Result<()> {
    use TimerAttachmentError::Encoding;
    if market.receipt.predecessor != selected.predecessor.cursor
        || market.receipt.through != selected.closing.cursor
    {
        return Err(Encoding);
    }
    timers
        .verify(selected.timer, selected.scope)
        .map_err(TimerCheckpointInspectionError::from)?;
    verify_market_projection(
        selected.predecessor,
        &TimerReplaySelection {
            expected: selected.timer,
            evidence: timers,
            scope: selected.scope,
        },
        market,
    )?;
    verify_execution(selected, market, timers)
}

/// Encode canonical bounded bytes. No database or filesystem side effects.
pub fn encode_attachment(
    selected: &TimerAttachmentSelection<'_>,
    market: &CapturedObservations,
    timers: &CapturedSupplementalTimers,
) -> Result<Vec<u8>> {
    use TimerAttachmentError::Encoding;
    let header = selected.header()?;
    validate_evidence(selected, market, timers)?;
    let market = market
        .encode_durable()
        .map_err(TimerCheckpointInspectionError::from)?;
    let timers = timers
        .encode_durable(selected.scope)
        .map_err(TimerCheckpointInspectionError::from)?;
    let sections = [header.as_slice(), market.as_slice(), timers.as_slice()];
    let total = sections
        .iter()
        .try_fold(FRAME, |n, s| n.checked_add(s.len()))
        .ok_or(Encoding)?;
    if total > MAX_ATTACHMENT_BYTES {
        return Err(Encoding);
    }
    let mut bytes = Vec::with_capacity(total);
    bytes.extend_from_slice(MAGIC);
    for section in sections {
        bytes.extend_from_slice(
            &u32::try_from(section.len())
                .map_err(|_| Encoding)?
                .to_be_bytes(),
        );
    }
    for section in sections {
        bytes.extend_from_slice(section);
    }
    Ok(bytes)
}

pub fn attachment_sha256(bytes: &[u8]) -> String {
    hash(bytes)
}

/// Bound before parsing; reject independent digest, framing, header and
/// canonical inner evidence mismatches. No self-selected receipt fallback.
pub fn decode_attachment(
    bytes: &[u8],
    expected_sha256: &str,
    selected: &TimerAttachmentSelection<'_>,
) -> Result<(CapturedObservations, CapturedSupplementalTimers)> {
    use TimerAttachmentError::Encoding;
    if bytes.len() < FRAME
        || bytes.len() > MAX_ATTACHMENT_BYTES
        || &bytes[..8] != MAGIC
        || hash(bytes) != expected_sha256
    {
        return Err(Encoding);
    }
    let mut offset = FRAME;
    let mut sections = Vec::with_capacity(3);
    for field in bytes[8..FRAME].as_chunks::<4>().0 {
        let len = u32::from_be_bytes(*field) as usize;
        let end = offset.checked_add(len).ok_or(Encoding)?;
        if len == 0 {
            return Err(Encoding);
        }
        sections.push(bytes.get(offset..end).ok_or(Encoding)?);
        offset = end;
    }
    if offset != bytes.len()
        || sections[0].len() > MAX_HEADER
        || sections[0] != selected.header()?
    {
        return Err(Encoding);
    }
    let market = CapturedObservations::decode_durable(
        sections[1],
        selected.predecessor.cursor,
        selected.closing.cursor,
    )
    .map_err(TimerCheckpointInspectionError::from)?;
    let timers =
        CapturedSupplementalTimers::decode_verified(sections[2], selected.timer, selected.scope)
            .map_err(TimerCheckpointInspectionError::from)?;
    validate_evidence(selected, &market, &timers)?;
    Ok((market, timers))
}

/// Controlled rollback only: verify exact checkpoint and independently
/// selected bytes before touching PostgreSQL. OMS requalifies the selected
/// execution prefix under the same locks used by the real boundary write.
pub async fn stage_attachment_rollback(
    manager: &mut apexes_oms::OrderManager,
    selected: &TimerAttachmentSelection<'_>,
    envelope: &[u8],
    bytes: &[u8],
    expected_sha256: &str,
) -> Result<()> {
    let checkpoint = verify_checkpoint(
        envelope,
        &selected.closing.identity,
        selected.closing.cursor,
    )
    .map_err(TimerCheckpointInspectionError::from)?;
    if &checkpoint != selected.closing {
        return Err(TimerAttachmentError::Encoding);
    }
    decode_attachment(bytes, expected_sha256, selected)?;
    manager
        .stage_coherent_attachment_rollback(
            selected.predecessor,
            selected.closing.cursor,
            envelope,
            bytes,
            selected.execution,
        )
        .await?;
    Ok(())
}

/// Derive the exact proposed receipt from independently retained selections.
/// This is not a publication acknowledgement or permission to recover.
pub fn proposed_boundary(
    selected: &TimerAttachmentSelection<'_>,
    expected_sha256: &str,
) -> Result<CoherentCheckpointReceipt> {
    selected.header()?;
    if !crate::strategy_recovery::digest_valid(expected_sha256) {
        return Err(TimerAttachmentError::Encoding);
    }
    let e = selected.execution;
    Ok(CoherentCheckpointReceipt {
        version: 1,
        checkpoint: selected.closing.clone(),
        run_scope: e.run_scope,
        last_intent: e.last_intent,
        fill_sequence: e.fill_sequence,
        terminal_sequence: e.terminal_sequence,
        order_count: e.order_count,
        fill_count: e.fill_count,
        journal_sha256: e.journal_sha256.clone(),
        capture_sha256: Some(expected_sha256.to_owned()),
        ems: None,
    })
}

/// Controlled quiescent stop only. Verify the independent attachment and
/// actual durable callback payloads, replay into an isolated candidate,
/// then commit with the *same* selected journal rechecked under write locks.
/// The caller must reproduce the full market path without side effects and
/// establish the explicit stop boundary; this is not a live runtime driver.
/// A failed/uncertain write cannot be retried on the claimed manager.
pub async fn publish_verified_attachment<S: Strategy>(
    manager: &mut OrderManager,
    selected: &TimerAttachmentSelection<'_>,
    envelope: &[u8],
    bytes: &[u8],
    expected_sha256: &str,
    candidate: S,
    market_path: impl FnMut(&mut S, &MarketEvent, DateTime<Utc>) -> std::result::Result<(), ApexesError>,
) -> Result<CoherentCheckpointReceipt> {
    let (market, timers) = decode_attachment(bytes, expected_sha256, selected)?;
    let expected = proposed_boundary(selected, expected_sha256)?;
    let snapshot = manager
        .inspect_selected_coherent_candidate(
            selected.predecessor,
            selected.closing.cursor,
            envelope,
            selected.execution,
        )
        .await?;
    qualify_candidate_state(
        selected.predecessor,
        selected.closing,
        &TimerReplaySelection {
            expected: selected.timer,
            evidence: &timers,
            scope: selected.scope,
        },
        &snapshot,
        &market,
        candidate,
        market_path,
    )?;
    drop(snapshot);
    let acknowledged = manager
        .publish_selected_coherent_attachment(
            selected.predecessor,
            selected.closing.cursor,
            envelope,
            bytes,
            selected.execution,
        )
        .await?;
    if acknowledged != expected {
        return Err(TimerAttachmentError::Encoding);
    }
    Ok(acknowledged)
}

/// Fresh owner/database-bound readback against a separately retained
/// proposed/acknowledged boundary and independent attachment selection.
/// Replays the exact committed bytes and rechecks the boundary after
/// replay. Does not claim startup, mutate journals, or authorize trading.
pub async fn inspect_verified_attachment<S: Strategy>(
    store: &mut OrderStore,
    ems_postgres_url: &str,
    selected: &TimerAttachmentSelection<'_>,
    expected: &CoherentCheckpointReceipt,
    candidate: S,
    market_path: impl FnMut(&mut S, &MarketEvent, DateTime<Utc>) -> std::result::Result<(), ApexesError>,
) -> Result<()> {
    replay_verified_attachment(
        store,
        ems_postgres_url,
        selected,
        expected,
        candidate,
        market_path,
    )
    .await
    .map(|_| ())
}

pub(crate) async fn replay_verified_attachment<S: Strategy>(
    store: &mut OrderStore,
    ems_postgres_url: &str,
    selected: &TimerAttachmentSelection<'_>,
    expected: &CoherentCheckpointReceipt,
    candidate: S,
    market_path: impl FnMut(&mut S, &MarketEvent, DateTime<Utc>) -> std::result::Result<(), ApexesError>,
) -> Result<(S, CapturedSupplementalTimers)> {
    let digest = expected
        .capture_sha256
        .as_deref()
        .ok_or(TimerAttachmentError::Encoding)?;
    if &proposed_boundary(selected, digest)? != expected {
        return Err(TimerAttachmentError::Encoding);
    }
    let snapshot = store
        .inspect_coherent_recovery(
            selected.predecessor,
            expected,
            &selected.execution.owner_sha256,
            ems_postgres_url,
        )
        .await?;
    let bytes = snapshot
        .capture
        .as_deref()
        .ok_or(TimerAttachmentError::Encoding)?;
    let (market, timers) = decode_attachment(bytes, digest, selected)?;
    let candidate = qualify_candidate_state(
        selected.predecessor,
        selected.closing,
        &TimerReplaySelection {
            expected: selected.timer,
            evidence: &timers,
            scope: selected.scope,
        },
        &snapshot,
        &market,
        candidate,
        market_path,
    )?;
    drop(snapshot);
    store
        .inspect_coherent_recovery(
            selected.predecessor,
            expected,
            &selected.execution.owner_sha256,
            ems_postgres_url,
        )
        .await?;
    Ok((candidate, timers))
}

/// Independently retained next historical segment and its expected closing
/// strategy checkpoint. The segment is not a committed database boundary.
pub struct TimerHistoricalContinuation<'a> {
    pub link: &'a apexes_backtest::timer_continuation::TimerContinuationReceipt,
    pub evidence: &'a CapturedSupplementalTimers,
    pub closing: &'a CheckpointReceipt,
}

/// Replay the original committed managed checkpoint into an isolated
/// candidate, then continue from its verified pending schedule without
/// initializing timers again. The next segment's selected observations,
/// due batches, callbacks, pending set and closing state must match.
/// No mutation, startup claim, or execution authority is returned.
pub async fn inspect_committed_timer_continuation<S: Strategy>(
    store: &mut OrderStore,
    ems_postgres_url: &str,
    retained: &crate::timer_attachment_retention::RetainedTimerAttachment,
    next: TimerHistoricalContinuation<'_>,
    candidate: S,
    mut market_path: impl FnMut(
        &mut S,
        &MarketEvent,
        DateTime<Utc>,
    ) -> std::result::Result<(), ApexesError>,
) -> Result<()> {
    let selected = retained.selection();
    let expected = retained.proposed();
    let digest = expected
        .capture_sha256
        .as_deref()
        .ok_or(TimerAttachmentError::Encoding)?;
    let (_, previous) = decode_attachment(retained.attachment(), digest, &selected)?;
    next.link
        .verify(&previous, next.evidence, selected.scope)
        .map_err(TimerCheckpointInspectionError::from)?;
    // Market cursor advances only for completed market observations. Timer
    // wakes and supplemental callbacks never fabricate cursor increments.
    let mut cursor = selected.closing.cursor;
    for turn in &next.evidence.pending.capture.turns {
        if turn.market.is_some() {
            cursor.ordinal = cursor
                .ordinal
                .checked_add(1)
                .ok_or(TimerAttachmentError::Encoding)?;
            cursor.observed_at = turn.observed_at;
        }
    }
    if next.closing.identity != selected.closing.identity
        || cursor != next.closing.cursor
        || cursor.ordinal <= selected.closing.cursor.ordinal
    {
        return Err(TimerAttachmentError::Encoding);
    }
    let (mut candidate, actual) = replay_verified_attachment(
        store,
        ems_postgres_url,
        &selected,
        expected,
        candidate,
        &mut market_path,
    )
    .await?;
    apexes_backtest::timer_continuation::qualify_continued_timer_replay(
        next.link,
        &actual,
        next.evidence,
        selected.scope,
        &mut candidate,
        market_path,
    )
    .map_err(TimerCheckpointInspectionError::from)?;
    let envelope =
        apexes_strategy::checkpoint::capture(&candidate, next.closing.identity.clone(), cursor)
            .map_err(TimerCheckpointInspectionError::from)?;
    let actual = verify_checkpoint(&envelope, &next.closing.identity, cursor)
        .map_err(TimerCheckpointInspectionError::from)?;
    if &actual != next.closing {
        return Err(TimerCheckpointInspectionError::State.into());
    }
    store
        .inspect_coherent_recovery(
            selected.predecessor,
            expected,
            &selected.execution.owner_sha256,
            ems_postgres_url,
        )
        .await?;
    Ok(())
}
