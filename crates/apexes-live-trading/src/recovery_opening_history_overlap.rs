//! F04.05: compare independently qualified opening history with retained
//! acknowledged observations. No claim about observations outside overlap.
use crate::{SeededFirstEquitySelection, SuccessorContinuityError, SuccessorInspectionError};
use apexes_backtest::observation_receipt::{
    CapturedObservations, CompletedObservation, ObservationReceipt,
};
use apexes_oms::CoherentCheckpointReceipt;
use apexes_strategy::checkpoint::StateCursor;
use sha2::{Digest, Sha256};

/// Exact shared observations, bound to the previously acknowledged capture
/// and the independently selected successor opening mark and execution.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OpeningHistoryOverlap {
    pub prior_boundary: CoherentCheckpointReceipt,
    pub opening_history_sha256: String,
    pub opening_mark_sha256: String,
    pub execution_sha256: String,
    /// Exclusive start cursor, followed by count shared observations.
    pub predecessor: StateCursor,
    pub through: StateCursor,
    pub count: usize,
    pub observations_sha256: String,
}

/// Agreement between two supplied opening histories, not equality with
/// an acknowledged execution capture or independently authenticated data.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OpeningHistoryAgreement {
    pub earlier_history_sha256: String,
    pub later_history_sha256: String,
    pub earlier_opening_mark_sha256: String,
    pub later_opening_mark_sha256: String,
    pub earlier_execution_sha256: String,
    pub later_execution_sha256: String,
    pub predecessor: StateCursor,
    pub through: StateCursor,
    pub count: usize,
    pub observations_sha256: String,
}

/// Both selected histories must have undergone full independent opening
/// seed qualification. Compare only shared ordinals; verify the common
/// cursor even when the intersection contains no observation.
pub(crate) fn compare_opening_histories(
    earlier: SeededFirstEquitySelection<'_>,
    earlier_execution: &str,
    later: SeededFirstEquitySelection<'_>,
    later_execution: &str,
) -> Result<Option<OpeningHistoryAgreement>, SuccessorInspectionError> {
    let a = earlier.history.history_receipt();
    let b = later.history.history_receipt();
    let Some((predecessor, count, observations_sha256)) =
        compare_records(a, earlier.records, b, later.records)?
    else {
        return Ok(None);
    };
    let history_digest = |seed: SeededFirstEquitySelection<'_>| {
        crate::recovery_collection_receipt::digest(b"apexes-opening-mark-history-v1:", seed.history)
    };
    Ok(Some(OpeningHistoryAgreement {
        earlier_history_sha256: history_digest(earlier)?,
        later_history_sha256: history_digest(later)?,
        earlier_opening_mark_sha256: earlier.receipt_sha256.into(),
        later_opening_mark_sha256: later.receipt_sha256.into(),
        earlier_execution_sha256: earlier_execution.into(),
        later_execution_sha256: later_execution.into(),
        predecessor,
        through: a.through,
        count,
        observations_sha256,
    }))
}

fn record_at(
    records: &[CompletedObservation],
    start: StateCursor,
    ordinal: u64,
) -> Option<&CompletedObservation> {
    let offset = ordinal.checked_sub(start.ordinal)?.checked_sub(1)?;
    records
        .get(usize::try_from(offset).ok()?)
        .filter(|r| r.cursor.ordinal == ordinal)
}

fn cursor_at(
    records: &[CompletedObservation],
    start: StateCursor,
    ordinal: u64,
) -> Option<StateCursor> {
    if ordinal == start.ordinal {
        Some(start)
    } else {
        record_at(records, start, ordinal).map(|r| r.cursor)
    }
}

/// Both sources must already have independently passed exact receipt
/// qualification. Compare the maximal ordinal intersection; also compare
/// its exclusive starting cursor, including a boundary-only intersection.
pub(crate) fn compare_history_overlap(
    capture: &CapturedObservations,
    boundary: &CoherentCheckpointReceipt,
    seed: SeededFirstEquitySelection<'_>,
    execution_sha256: &str,
) -> Result<Option<OpeningHistoryOverlap>, SuccessorInspectionError> {
    use SuccessorContinuityError::OpeningHistory as E;
    let a = &capture.receipt;
    let b = seed.history.history_receipt();
    if a.through != boundary.checkpoint.cursor {
        return Err(E.into());
    }
    let Some((predecessor, count, observations_sha256)) =
        compare_records(a, &capture.records, b, seed.records)?
    else {
        return Ok(None);
    };
    Ok(Some(OpeningHistoryOverlap {
        prior_boundary: boundary.clone(),
        opening_history_sha256: crate::recovery_collection_receipt::digest(
            b"apexes-opening-mark-history-v1:",
            seed.history,
        )?,
        opening_mark_sha256: seed.receipt_sha256.into(),
        execution_sha256: execution_sha256.into(),
        predecessor,
        through: a.through,
        count,
        observations_sha256,
    }))
}

fn compare_records(
    a: &ObservationReceipt,
    actual_records: &[CompletedObservation],
    b: &ObservationReceipt,
    history_records: &[CompletedObservation],
) -> Result<Option<(StateCursor, usize, String)>, SuccessorContinuityError> {
    use SuccessorContinuityError::OpeningHistory as E;
    if a.through.ordinal > b.through.ordinal {
        return Err(E);
    }
    if a.through.ordinal < b.predecessor.ordinal {
        // An older run outside the history's ordinal interval is not
        // silently allowed to contain observations within its time window.
        if a.through.observed_at >= b.predecessor.observed_at {
            return Err(E);
        }
        return Ok(None);
    }
    let start = a.predecessor.ordinal.max(b.predecessor.ordinal);
    let end = a.through.ordinal;
    let predecessor = cursor_at(actual_records, a.predecessor, start).ok_or(E)?;
    if cursor_at(history_records, b.predecessor, start) != Some(predecessor) {
        return Err(E);
    }
    if start == end {
        return Ok(None);
    }
    let mut hash = Sha256::new();
    hash.update(b"apexes-opening-history-overlap-v1:");
    let header = serde_json::to_vec(&(predecessor, a.through)).map_err(|_| E)?;
    hash.update((header.len() as u64).to_be_bytes());
    hash.update(header);
    for ordinal in (start + 1)..=end {
        let actual = record_at(actual_records, a.predecessor, ordinal).ok_or(E)?;
        let historical = record_at(history_records, b.predecessor, ordinal).ok_or(E)?;
        // Compare canonical bytes, not merely numeric Decimal equality.
        let bytes = serde_json::to_vec(actual).map_err(|_| E)?;
        if bytes != serde_json::to_vec(historical).map_err(|_| E)? {
            return Err(E);
        }
        hash.update((bytes.len() as u64).to_be_bytes());
        hash.update(bytes);
    }
    Ok(Some((
        predecessor,
        usize::try_from(end - start).map_err(|_| E)?,
        format!("{:x}", hash.finalize()),
    )))
}

#[cfg(test)]
mod tests {
    use super::*;
    use apexes_backtest::observation_receipt::ObservationClock;
    use apexes_core::{MarketEvent, TradeEvent, Venue};
    use chrono::{TimeDelta, Utc};
    use rust_decimal_macros::dec;

    #[test]
    fn overlap_requires_exact_shared_records_and_cursor_anchor() {
        let epoch = chrono::DateTime::<Utc>::from_timestamp(1_800_000_000, 0).unwrap();
        let cursor = |ordinal| StateCursor {
            ordinal,
            observed_at: epoch + TimeDelta::seconds(ordinal as i64),
        };
        let make = |ordinal| CompletedObservation {
            cursor: cursor(ordinal),
            event: MarketEvent::Trade(TradeEvent {
                symbol: "BTCUSDT".into(),
                venue: Venue::Binance,
                price: dec!(100),
                quantity: dec!(1),
                side: None,
                trade_id: None,
                timestamp: cursor(ordinal).observed_at,
            }),
        };
        let scope = [(Venue::Binance, "BTCUSDT".into())];
        let actual = (11..=15).map(make).collect::<Vec<_>>();
        let history = (13..=17).map(make).collect::<Vec<_>>();
        let a = ObservationReceipt::build(
            cursor(10),
            cursor(15),
            ObservationClock::SourceAvailability,
            &scope,
            &actual,
        )
        .unwrap();
        let b = ObservationReceipt::build(
            cursor(12),
            cursor(17),
            ObservationClock::SourceAvailability,
            &scope,
            &history,
        )
        .unwrap();
        let (start, count, digest) = compare_records(&a, &actual, &b, &history).unwrap().unwrap();
        assert_eq!(start, cursor(12));
        assert_eq!(count, 3);
        assert_eq!(digest.len(), 64);
        let mut altered = history.clone();
        altered.swap(0, 1);
        assert!(compare_records(&a, &actual, &b, &altered).is_err());
        altered = history.clone();
        altered.remove(1);
        assert!(compare_records(&a, &actual, &b, &altered).is_err());
        let mut changed = b.clone();
        changed.predecessor.observed_at -= TimeDelta::microseconds(1);
        assert!(compare_records(&a, &actual, &changed, &history).is_err());
        let later = (17..=18).map(make).collect::<Vec<_>>();
        let mut after = ObservationReceipt::build(
            cursor(16),
            cursor(18),
            ObservationClock::SourceAvailability,
            &scope,
            &later,
        )
        .unwrap();
        assert_eq!(compare_records(&a, &actual, &after, &later).unwrap(), None);
        after.predecessor.observed_at = a.through.observed_at;
        assert!(compare_records(&a, &actual, &after, &later).is_err());
    }
}
