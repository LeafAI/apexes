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
    checkpoint::{CheckpointReceipt, StateCursor, capture, verify_checkpoint},
};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::HashSet;

/// Maximum number of independently selected continuation segments.
pub const MAX_SEGMENTS: usize = 16;
/// Maximum durable evidence bytes, including the opening evidence.
pub const MAX_BYTES: usize = 128 * 1024 * 1024;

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

// Even timer-only turns must not precede the independently selected
// opening checkpoint. Only actual market observations advance its cursor.
pub(crate) fn advance_market_cursor(
    mut cursor: StateCursor,
    turns: &[crate::timer_observations::TimerTurn],
) -> Result<StateCursor, TimerReplayError> {
    let mut last = cursor.observed_at;
    for turn in turns {
        if turn.observed_at < last {
            return Err(TimerReplayError::Order);
        }
        last = turn.observed_at;
        if turn.market.is_some() {
            cursor.ordinal = cursor
                .ordinal
                .checked_add(1)
                .ok_or(TimerReplayError::Order)?;
            cursor.observed_at = turn.observed_at;
        }
    }
    Ok(cursor)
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
        opening.validate_metadata().map_err(|_| E::Receipt)?;
        for segment in segments {
            segment
                .closing
                .validate_metadata()
                .map_err(|_| E::Receipt)?;
        }
        previous.verify(&previous.receipt, scope)?;
        let mut total = previous.encode_durable(scope)?.len();
        if total > MAX_BYTES || previous.pending.pending.watermark < opening.cursor.observed_at {
            return Err(E::Receipt);
        }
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
            let cursor =
                advance_market_cursor(checkpoint.cursor, &segment.evidence.pending.capture.turns)?;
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::timer_observations::TimerTurn;
    #[test]
    fn timer_only_turns_cannot_regress_behind_opening_or_each_other() {
        let at = |t| DateTime::<Utc>::from_timestamp(t, 0).unwrap();
        let cursor = StateCursor {
            ordinal: 5,
            observed_at: at(100),
        };
        let turn = |ordinal, t| TimerTurn {
            ordinal,
            observed_at: at(t),
            due: vec![],
            market: None,
        };
        assert_eq!(
            advance_market_cursor(cursor, &[turn(1, 101), turn(2, 102)]).unwrap(),
            cursor
        );
        assert!(advance_market_cursor(cursor, &[turn(1, 99)]).is_err());
        assert!(advance_market_cursor(cursor, &[turn(1, 102), turn(2, 101)]).is_err());
    }

    #[test]
    fn malformed_checkpoint_metadata_is_refused() {
        let mut receipt = CheckpointReceipt {
            identity: apexes_strategy::checkpoint::StateIdentity {
                strategy: "timer".into(),
                revision: "r1".into(),
                config_sha256: "a".repeat(64),
                scope: "spot".into(),
                payload_version: 1,
            },
            cursor: StateCursor {
                ordinal: 1,
                observed_at: DateTime::<Utc>::from_timestamp(100, 0).unwrap(),
            },
            envelope_sha256: "b".repeat(64),
        };
        assert!(receipt.validate_metadata().is_ok());
        receipt.envelope_sha256 = "B".repeat(64);
        assert!(receipt.validate_metadata().is_err());
        receipt.envelope_sha256 = "b".repeat(64);
        receipt.cursor.ordinal = 0;
        assert!(receipt.validate_metadata().is_err());
        receipt.cursor.ordinal = 1;
        receipt.identity.scope = "x".repeat(257);
        assert!(receipt.validate_metadata().is_err());
    }
}
