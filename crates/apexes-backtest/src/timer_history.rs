//! F04.02: bounded independently selected multi-segment timer replay.
//! Every segment closes at its own verified strategy checkpoint and
//! advances the exact pending schedule without reinitialization.
use crate::{
    supplemental_timer_evidence::{
        CapturedSupplementalTimers, SupplementalCallback, SupplementalTimerReceipt,
    },
    timer_continuation::{TimerContinuationReceipt, qualify_continued_timer_replay},
    timer_observations::TimerReplayError,
};
use apexes_core::{ApexesError, MarketEvent, Venue};
use apexes_strategy::{
    Strategy,
    checkpoint::{CheckpointReceipt, capture, verify_checkpoint},
};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::HashSet;

const MAX_SEGMENTS: usize = 16;
const MAX_BYTES: usize = 128 * 1024 * 1024;

pub struct TimerHistorySegment<'a> {
    pub link: &'a TimerContinuationReceipt,
    pub evidence: &'a CapturedSupplementalTimers,
    pub closing: &'a CheckpointReceipt,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TimerHistoryReceipt {
    pub version: u32,
    pub opening: CheckpointReceipt,
    pub timer: SupplementalTimerReceipt,
    pub segments: usize,
    pub sha256: String,
}

impl TimerHistoryReceipt {
    pub fn build(
        opening: &CheckpointReceipt,
        previous: &CapturedSupplementalTimers,
        scope: &[(Venue, String)],
        segments: &[TimerHistorySegment<'_>],
    ) -> Result<Self, TimerReplayError> {
        use TimerReplayError as E;
        if segments.is_empty() || segments.len() > MAX_SEGMENTS {
            return Err(E::Capacity);
        }
        previous.verify(&previous.receipt, scope)?;
        let mut total = previous.encode_durable(scope)?.len();
        let mut prior = previous;
        let mut checkpoint = opening;
        let mut fills = HashSet::new();
        let mut terminals = HashSet::new();
        let mut hash = Sha256::new();
        hash.update(b"apexes-timer-history-v1\0");
        let mut frame = |bytes: &[u8]| {
            hash.update((bytes.len() as u64).to_be_bytes());
            hash.update(bytes);
        };
        frame(&serde_json::to_vec(&(opening, &previous.receipt)).map_err(|_| E::Encoding)?);
        for segment in segments {
            segment.link.verify(prior, segment.evidence, scope)?;
            total = total
                .checked_add(segment.evidence.encode_durable(scope)?.len())
                .filter(|n| *n <= MAX_BYTES)
                .ok_or(E::Capacity)?;
            let mut cursor = checkpoint.cursor;
            for turn in &segment.evidence.pending.capture.turns {
                if turn.market.is_some() {
                    cursor.ordinal = cursor.ordinal.checked_add(1).ok_or(E::Order)?;
                    if turn.observed_at < cursor.observed_at {
                        return Err(E::Order);
                    }
                    cursor.observed_at = turn.observed_at;
                }
            }
            if segment.closing.identity != checkpoint.identity
                || cursor != segment.closing.cursor
                || cursor.ordinal <= checkpoint.cursor.ordinal
            {
                return Err(E::Receipt);
            }
            frame(&serde_json::to_vec(&(segment.link, segment.closing)).map_err(|_| E::Encoding)?);
            prior = segment.evidence;
            checkpoint = segment.closing;
        }
        for row in previous
            .rows
            .iter()
            .chain(segments.iter().flat_map(|s| &s.evidence.rows))
        {
            match &row.callback {
                SupplementalCallback::Fill { fill, .. } => {
                    if !fills.insert(fill.id) || terminals.contains(&fill.order_id) {
                        return Err(E::Order);
                    }
                }
                SupplementalCallback::Terminal { order, .. } => {
                    if !terminals.insert(order.id) {
                        return Err(E::Order);
                    }
                }
            }
        }
        Ok(Self {
            version: 1,
            opening: opening.clone(),
            timer: previous.receipt.clone(),
            segments: segments.len(),
            sha256: format!("{:x}", hash.finalize()),
        })
    }

    pub fn verify(
        &self,
        opening: &CheckpointReceipt,
        previous: &CapturedSupplementalTimers,
        scope: &[(Venue, String)],
        segments: &[TimerHistorySegment<'_>],
    ) -> Result<(), TimerReplayError> {
        if &Self::build(opening, previous, scope, segments)? != self {
            return Err(TimerReplayError::Receipt);
        }
        Ok(())
    }
}

/// Validate every segment before any replay hook, then verify every
/// intermediate strategy checkpoint. Caller supplies an isolated candidate
/// already qualified at opening; discard it on any failure.
pub fn qualify_timer_history<S: Strategy>(
    expected: &TimerHistoryReceipt,
    opening: &CheckpointReceipt,
    previous: &CapturedSupplementalTimers,
    scope: &[(Venue, String)],
    segments: &[TimerHistorySegment<'_>],
    candidate: &mut S,
    mut market: impl FnMut(&mut S, &MarketEvent, DateTime<Utc>) -> Result<(), ApexesError>,
) -> Result<(), TimerReplayError> {
    expected.verify(opening, previous, scope, segments)?;
    let initial = capture(candidate, opening.identity.clone(), opening.cursor)
        .map_err(|_| TimerReplayError::Receipt)?;
    if &verify_checkpoint(&initial, &opening.identity, opening.cursor)
        .map_err(|_| TimerReplayError::Receipt)?
        != opening
    {
        return Err(TimerReplayError::Receipt);
    }
    let mut prior = previous;
    for segment in segments {
        qualify_continued_timer_replay(
            segment.link,
            prior,
            segment.evidence,
            scope,
            candidate,
            &mut market,
        )?;
        let bytes = capture(
            candidate,
            segment.closing.identity.clone(),
            segment.closing.cursor,
        )
        .map_err(|_| TimerReplayError::Receipt)?;
        if &verify_checkpoint(&bytes, &segment.closing.identity, segment.closing.cursor)
            .map_err(|_| TimerReplayError::Receipt)?
            != segment.closing
        {
            return Err(TimerReplayError::Receipt);
        }
        prior = segment.evidence;
    }
    Ok(())
}
