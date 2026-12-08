//! F04.05: compare supplied, separately selected raw-depth collector
//! evidence with a fully requalified reference. No upstream attestation.
use crate::{
    ReferenceCoverageReceiptSelection, ReferenceObservationQualification,
    ReferenceObservationSelection, ReferenceSequenceSelection, ReferenceSuccessorSelection,
    SeededRiskSequenceRun, SeededRiskSuccessorReceiptSelection, SeededRiskSuccessorRun,
    StrategyRecoveryError, SuccessorContinuityError, SuccessorInspectionError,
    recovery_collection_receipt::digest, requalify_reference_sequence_coverage_receipt,
    requalify_reference_successor_coverage_receipt,
};
use apexes_backtest::{
    collector_receipts::{CaptureMarket, CollectorEvidence, CollectorReport},
    historical_dataset::DatasetManifest,
    observation_receipt::{CompletedObservation, ObservationClock, ObservationReceipt},
};
use apexes_core::{AssetClass, Instrument, MarketEvent, Venue};
use apexes_strategy::{Strategy, checkpoint::StateCursor};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{HashMap, HashSet};

const MAX_EVENTS: usize = 8192;
const MAX_BYTES: usize = 64 * 1024 * 1024;
const MAX_SOURCES: usize = 128;

/// Original collector journal and complete ordered exported events, with
/// externally retained selections. A caller-supplied label is not proof
/// of independently acquired data or exchange authentication.
#[derive(Clone, Copy)]
pub struct DepthSourceSelection<'a> {
    pub journal: &'a CollectorEvidence,
    pub journal_sha256: &'a str,
    pub manifest: &'a DatasetManifest,
    pub manifest_sha256: &'a str,
    pub source_id: &'a str,
    pub events: &'a [MarketEvent],
}
pub fn depth_source_manifest_sha256(
    manifest: &DatasetManifest,
) -> Result<String, StrategyRecoveryError> {
    digest(b"apexes-reference-depth-manifest-v1:", manifest)
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SourceDepthMatch {
    pub cursor: StateCursor,
    /// Index in the exact, independently selected complete collector run.
    pub source_event_index: usize,
    pub sequence: Option<u64>,
    pub source_range: Option<apexes_core::DepthSourceRange>,
    pub snapshot: bool,
    pub invalidation: bool,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SourceDepthEvidence {
    pub collector: CollectorReport,
    pub manifest_sha256: String,
    pub replay_sha256: String,
    pub matches: Vec<SourceDepthMatch>,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SourceRangeKind {
    CoveredDepth,
    ReferenceOnlyDepth,
    CoveredUnsupported,
    ReferenceOnlyUnsupported,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReferenceSourceRange {
    pub predecessor: StateCursor,
    pub through: StateCursor,
    pub count: usize,
    pub kind: SourceRangeKind,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReferenceSourceQualification {
    pub coverage_sha256: String,
    pub reference_sha256: String,
    pub sources: Vec<SourceDepthEvidence>,
    pub ranges: Vec<ReferenceSourceRange>,
}

fn refuse() -> SuccessorInspectionError {
    SuccessorContinuityError::SourceEvidence.into()
}

// Count exactly the same JSON encoding as to_vec without allocating a
// temporary buffer that can exceed the remaining aggregate capacity.
fn encoded_size_within(
    value: &impl Serialize,
    budget: usize,
) -> Result<usize, SuccessorInspectionError> {
    struct Counter {
        remaining: usize,
    }
    impl std::io::Write for Counter {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.remaining = self
                .remaining
                .checked_sub(bytes.len())
                .ok_or_else(|| std::io::Error::other("depth-source encoded budget exceeded"))?;
            Ok(bytes.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let mut counter = Counter { remaining: budget };
    serde_json::to_writer(&mut counter, value).map_err(|_| refuse())?;
    Ok(budget - counter.remaining)
}

// Reject structural and aggregate encoded capacity failures before invoking
// the original strategy recovery replay. Independently selected journal and
// manifest digests are checked here; exact replay reconciliation follows
// successful reference coverage qualification.
fn preflight_sources(sources: &[DepthSourceSelection<'_>]) -> Result<(), SuccessorInspectionError> {
    preflight_sources_with_budget(sources, MAX_BYTES)
}

fn preflight_sources_with_budget(
    sources: &[DepthSourceSelection<'_>],
    budget: usize,
) -> Result<(), SuccessorInspectionError> {
    let budget = budget.min(MAX_BYTES);
    if sources.is_empty() || sources.len() > MAX_SOURCES {
        return Err(refuse());
    }
    let mut total = 0usize;
    let mut bytes = 0usize;
    let mut ids = HashSet::new();
    for source in sources {
        total = total.checked_add(source.events.len()).ok_or_else(refuse)?;
        bytes = bytes
            .checked_add(source.journal.journal.len())
            .ok_or_else(refuse)?;
        if total > MAX_EVENTS
            || bytes > budget
            || source.events.is_empty()
            || source.manifest.partitions.len() > MAX_EVENTS
            || source.manifest.definition.streams.len() != 1
            || !ids.insert(source.source_id)
            || source.manifest.definition.source_id != source.source_id
        {
            return Err(refuse());
        }
        bytes += encoded_size_within(source.manifest, budget - bytes)?;
        for event in source.events {
            let MarketEvent::Depth(depth) = event else {
                return Err(refuse());
            };
            if depth.bids.len() > 4096 || depth.asks.len() > 4096 || depth.symbol.len() > 128 {
                return Err(refuse());
            }
            bytes += encoded_size_within(event, budget - bytes)?;
        }
        if format!("{:x}", Sha256::digest(source.journal.journal.as_bytes()))
            != source.journal_sha256
            || depth_source_manifest_sha256(source.manifest)? != source.manifest_sha256
        {
            return Err(refuse());
        }
    }
    Ok(())
}

// Only source-availability records are compatible. Select one complete
// reconciled Spot collector run for each referenced depth stream. Compare
// its entire in-window subsequence (including ties and invalidations), not
// a best-effort search by price, sequence or timestamp.
fn qualify(
    reference: ReferenceObservationSelection<'_>,
    coverage: &ReferenceObservationQualification,
    coverage_sha256: &str,
    instruments: &[Instrument],
    sources: &[DepthSourceSelection<'_>],
) -> Result<ReferenceSourceQualification, SuccessorInspectionError> {
    let history = reference.receipt.history();
    if history.clock != ObservationClock::SourceAvailability
        || coverage.clock != history.clock
        || sources.is_empty()
        || sources.len() > MAX_SOURCES
        || coverage.reference_sha256 != reference.sha256
    {
        return Err(refuse());
    }
    let mut expected: HashMap<&str, Vec<(usize, &CompletedObservation)>> = HashMap::new();
    for (i, r) in reference.records.iter().enumerate() {
        if let MarketEvent::Depth(d) = &r.event {
            if d.venue != Venue::Binance {
                return Err(refuse());
            }
            expected.entry(&d.symbol).or_default().push((i, r));
        }
    }
    if expected.len() != sources.len() {
        return Err(refuse());
    }
    let mut supported = vec![false; history.count];
    let mut result = Vec::new();
    // Both public inspection paths have already checked the immutable
    // source set's structural, encoded capacity and selected digest bounds.
    for source in sources {
        let stream = &source.manifest.definition.streams[0];
        let instrument = instruments
            .iter()
            .find(|i| {
                i.venue == stream.venue
                    && i.symbol == stream.symbol
                    && i.asset_class == AssetClass::Spot
            })
            .ok_or_else(refuse)?;
        if stream.venue != Venue::Binance
            || !reference
                .receipt
                .scope()
                .contains(&(stream.venue, stream.symbol.clone()))
        {
            return Err(refuse());
        }
        source
            .manifest
            .verify(source.events)
            .map_err(|_| refuse())?;
        let report = source
            .journal
            .verify_replay(
                source.manifest,
                source.events,
                std::slice::from_ref(instrument),
            )
            .map_err(|_| refuse())?;
        if report.market != CaptureMarket::Spot
            || report.source_id != source.source_id
            || report.journal_sha256 != source.journal_sha256
            || report.event_count != source.events.len()
        {
            return Err(refuse());
        }
        let rows = expected.remove(stream.symbol.as_str()).ok_or_else(refuse)?;
        let matches = match_window(history, &rows, source.events)?;
        for (i, _) in rows {
            supported[i] = true;
        }
        result.push(SourceDepthEvidence {
            collector: report,
            manifest_sha256: source.manifest_sha256.into(),
            replay_sha256: source.manifest.replay_sha256.clone(),
            matches,
        });
    }
    if !expected.is_empty() {
        return Err(refuse());
    }
    result.sort_by(|a, b| a.collector.symbol.cmp(&b.collector.symbol));
    let ranges = classify_ranges(history, reference.records, coverage, &supported)?;
    Ok(ReferenceSourceQualification {
        coverage_sha256: coverage_sha256.into(),
        reference_sha256: reference.sha256.into(),
        sources: result,
        ranges,
    })
}

fn match_window(
    history: &ObservationReceipt,
    rows: &[(usize, &CompletedObservation)],
    events: &[MarketEvent],
) -> Result<Vec<SourceDepthMatch>, SuccessorInspectionError> {
    let mut rows = rows.iter();
    let mut matches = Vec::new();
    for (index, event) in events.iter().enumerate() {
        let MarketEvent::Depth(d) = event else {
            return Err(refuse());
        };
        if d.timestamp <= history.predecessor.observed_at
            || d.timestamp > history.through.observed_at
        {
            continue;
        }
        let (_, row) = rows.next().ok_or_else(refuse)?;
        if row.cursor.observed_at != d.timestamp
            || serde_json::to_vec(&row.event).map_err(|_| refuse())?
                != serde_json::to_vec(event).map_err(|_| refuse())?
        {
            return Err(refuse());
        }
        matches.push(SourceDepthMatch {
            cursor: row.cursor,
            source_event_index: index,
            sequence: d.sequence,
            source_range: d.source_range,
            snapshot: d.is_snapshot,
            invalidation: d.is_invalidation(),
        });
    }
    if matches.is_empty() || rows.next().is_some() {
        return Err(refuse());
    }
    Ok(matches)
}

fn classify_ranges(
    history: &ObservationReceipt,
    records: &[CompletedObservation],
    coverage: &ReferenceObservationQualification,
    supported: &[bool],
) -> Result<Vec<ReferenceSourceRange>, SuccessorInspectionError> {
    if records.len() != history.count || supported.len() != history.count {
        return Err(refuse());
    }
    let mut only = vec![false; history.count];
    for row in &coverage.reference_only {
        let start = usize::try_from(
            row.predecessor
                .ordinal
                .checked_sub(history.predecessor.ordinal)
                .ok_or_else(refuse)?,
        )
        .map_err(|_| refuse())?;
        let end = usize::try_from(
            row.through
                .ordinal
                .checked_sub(history.predecessor.ordinal)
                .ok_or_else(refuse)?,
        )
        .map_err(|_| refuse())?;
        only.get_mut(start..end).ok_or_else(refuse)?.fill(true);
    }
    let kind = |i| match (only[i], supported[i]) {
        (false, true) => SourceRangeKind::CoveredDepth,
        (true, true) => SourceRangeKind::ReferenceOnlyDepth,
        (false, false) => SourceRangeKind::CoveredUnsupported,
        (true, false) => SourceRangeKind::ReferenceOnlyUnsupported,
    };
    let cursor = |i: usize| {
        if i == 0 {
            history.predecessor
        } else {
            records[i - 1].cursor
        }
    };
    let mut ranges = Vec::new();
    let mut i = 0;
    while i < records.len() {
        let start = i;
        let k = kind(i);
        while i < records.len() && kind(i) == k {
            i += 1;
        }
        ranges.push(ReferenceSourceRange {
            predecessor: cursor(start),
            through: cursor(i),
            count: i - start,
            kind: k,
        });
    }
    Ok(ranges)
}

/// Qualify complete original evidence first; unsupported non-depth records
/// remain explicitly unqualified. No source completeness is established.
pub async fn inspect_reference_successor_depth_sources<S: Strategy, T: Strategy>(
    prior: SeededRiskSuccessorRun<'_, S>,
    next: SeededRiskSuccessorRun<'_, T>,
    original: ReferenceSuccessorSelection<'_>,
    reference: ReferenceObservationSelection<'_>,
    coverage: ReferenceCoverageReceiptSelection<'_>,
    sources: &[DepthSourceSelection<'_>],
) -> Result<ReferenceSourceQualification, SuccessorInspectionError> {
    preflight_sources(sources)?;
    let instruments = prior.evidence.transition.instruments;
    Box::pin(requalify_reference_successor_coverage_receipt(
        prior, next, original, reference, coverage,
    ))
    .await?;
    qualify(
        reference,
        coverage.receipt.qualification(),
        coverage.sha256,
        instruments,
        sources,
    )
}

pub async fn inspect_reference_sequence_depth_sources<S: Strategy>(
    runs: &mut [SeededRiskSequenceRun<'_>],
    links: &[SeededRiskSuccessorReceiptSelection<'_>],
    strategies: impl FnMut(usize) -> ((S, S), (S, S)),
    original: ReferenceSequenceSelection<'_>,
    reference: ReferenceObservationSelection<'_>,
    coverage: ReferenceCoverageReceiptSelection<'_>,
    sources: &[DepthSourceSelection<'_>],
) -> Result<ReferenceSourceQualification, SuccessorInspectionError> {
    preflight_sources(sources)?;
    let instruments = runs
        .first()
        .ok_or_else(refuse)?
        .evidence
        .transition
        .instruments;
    Box::pin(requalify_reference_sequence_coverage_receipt(
        runs, links, strategies, original, reference, coverage,
    ))
    .await?;
    qualify(
        reference,
        coverage.receipt.qualification(),
        coverage.sha256,
        instruments,
        sources,
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ReferenceOnlyRange;
    use apexes_core::{DepthSourceRange, DepthUpdate, PriceLevel};
    use chrono::{TimeDelta, Utc};
    use rust_decimal_macros::dec;

    #[test]
    fn encoded_counter_matches_json_bytes_and_refuses_short_budget() {
        let value = serde_json::json!({"escaped": "line\nquote\"unicode雪", "rows": [1, 2, 3]});
        let size = serde_json::to_vec(&value).unwrap().len();
        assert_eq!(encoded_size_within(&value, size).unwrap(), size);
        assert_eq!(encoded_size_within(&value, size + 1).unwrap(), size);
        assert!(encoded_size_within(&value, size - 1).is_err());
        assert!(encoded_size_within(&value, 0).is_err());
    }

    #[test]
    fn source_preflight_refuses_invalid_structure_and_aggregate_event_counts() {
        use apexes_backtest::historical_dataset::{DatasetDefinition, DatasetStream, StreamKind};
        let timestamp = chrono::DateTime::<Utc>::from_timestamp(1_800_000_000, 0).unwrap();
        let make_manifest = |id: &str| DatasetManifest {
            schema_version: 1,
            definition: DatasetDefinition {
                dataset_id: "test".into(),
                version: "1".into(),
                source_id: id.into(),
                start_day: timestamp.date_naive(),
                end_day_exclusive: timestamp.date_naive().succ_opt().unwrap(),
                streams: vec![DatasetStream {
                    venue: Venue::Binance,
                    symbol: "BTCUSDT".into(),
                    kind: StreamKind::Depth,
                }],
            },
            partitions: vec![],
            replay_sha256: "a".repeat(64),
            identity_policy: None,
        };
        let manifest = make_manifest("one");
        let other = make_manifest("two");
        let journal = CollectorEvidence {
            journal: "{}".into(),
        };
        let event = MarketEvent::Depth(DepthUpdate {
            source: None,
            asset_class: None,
            symbol: "BTCUSDT".into(),
            venue: Venue::Binance,
            bids: vec![],
            asks: vec![],
            sequence: Some(100),
            source_range: None,
            is_snapshot: true,
            timestamp,
        });
        let events = vec![event; MAX_EVENTS];
        let journal_sha256 = format!("{:x}", Sha256::digest(journal.journal.as_bytes()));
        let manifest_sha256 = depth_source_manifest_sha256(&manifest).unwrap();
        let other_sha256 = depth_source_manifest_sha256(&other).unwrap();
        let a = DepthSourceSelection {
            journal: &journal,
            journal_sha256: &journal_sha256,
            manifest: &manifest,
            manifest_sha256: &manifest_sha256,
            source_id: "one",
            events: &events,
        };
        let b = DepthSourceSelection {
            manifest: &other,
            manifest_sha256: &other_sha256,
            source_id: "two",
            events: &events[..1],
            ..a
        };
        let first = DepthSourceSelection {
            events: &events[..1],
            ..a
        };
        let exact = |source: &DepthSourceSelection<'_>| {
            source.journal.journal.len()
                + serde_json::to_vec(source.manifest).unwrap().len()
                + source
                    .events
                    .iter()
                    .map(|event| serde_json::to_vec(event).unwrap().len())
                    .sum::<usize>()
        };
        let bytes = exact(&first) + exact(&b);
        assert!(preflight_sources_with_budget(&[first, b], bytes).is_ok());
        assert!(preflight_sources_with_budget(&[b, first], bytes).is_ok());
        assert!(preflight_sources_with_budget(&[first, b], bytes - 1).is_err());
        assert!(preflight_sources_with_budget(&[b, first], bytes - 1).is_err());
        assert!(preflight_sources_with_budget(&[first], 0).is_err());
        assert!(
            preflight_sources(&[DepthSourceSelection {
                journal_sha256: &"0".repeat(64),
                ..first
            }])
            .is_err()
        );
        assert!(
            preflight_sources(&[DepthSourceSelection {
                manifest_sha256: &"0".repeat(64),
                ..first
            }])
            .is_err()
        );
        assert!(preflight_sources(&[a]).is_ok());
        assert!(preflight_sources(&[a, b]).is_err());
        assert!(
            preflight_sources(&[
                DepthSourceSelection {
                    events: &events[..1],
                    ..a
                },
                b
            ])
            .is_ok()
        );
        assert!(preflight_sources(&[]).is_err());
        assert!(preflight_sources(&[a; MAX_SOURCES + 1]).is_err());
        assert!(preflight_sources(&[DepthSourceSelection { events: &[], ..a }]).is_err());
        assert!(
            preflight_sources(
                &[DepthSourceSelection {
                    events: &events[..1],
                    ..a
                }; 2]
            )
            .is_err()
        );
        assert!(
            preflight_sources(&[DepthSourceSelection {
                source_id: "wrong",
                ..a
            }])
            .is_err()
        );
        let mut malformed = manifest.clone();
        malformed.definition.streams.clear();
        assert!(
            preflight_sources(&[DepthSourceSelection {
                manifest: &malformed,
                ..a
            }])
            .is_err()
        );
        let mut large = events[0].clone();
        let MarketEvent::Depth(depth) = &mut large else {
            unreachable!()
        };
        depth.bids = vec![
            PriceLevel {
                price: dec!(1),
                quantity: dec!(1)
            };
            4097
        ];
        assert!(
            preflight_sources(&[DepthSourceSelection {
                events: &[large],
                ..a
            }])
            .is_err()
        );
    }

    #[test]
    fn exact_depth_window_preserves_ties_native_identity_and_invalidations() {
        let epoch = chrono::DateTime::<Utc>::from_timestamp(1_800_000_000, 0).unwrap();
        let cursor = |ordinal, seconds| StateCursor {
            ordinal,
            observed_at: epoch + TimeDelta::seconds(seconds),
        };
        let snapshot = |seconds, sequence| {
            MarketEvent::Depth(DepthUpdate {
                source: None,
                asset_class: None,
                symbol: "BTCUSDT".into(),
                venue: Venue::Binance,
                bids: vec![PriceLevel {
                    price: dec!(99),
                    quantity: dec!(1),
                }],
                asks: vec![],
                sequence: Some(sequence),
                source_range: None,
                is_snapshot: true,
                timestamp: cursor(1, seconds).observed_at,
            })
        };
        let mut delta = snapshot(2, 101);
        let MarketEvent::Depth(d) = &mut delta else {
            unreachable!()
        };
        d.is_snapshot = false;
        d.source_range = Some(DepthSourceRange {
            first: 101,
            last: 101,
            previous_final: None,
        });
        let invalidation = MarketEvent::Depth(DepthUpdate {
            source: None,
            asset_class: None,
            symbol: "BTCUSDT".into(),
            venue: Venue::Binance,
            bids: vec![],
            asks: vec![],
            sequence: None,
            source_range: None,
            is_snapshot: true,
            timestamp: cursor(1, 2).observed_at,
        });
        let events = vec![
            snapshot(0, 99),
            snapshot(1, 100),
            delta,
            invalidation,
            snapshot(3, 200),
        ];
        let records = events[1..4]
            .iter()
            .enumerate()
            .map(|(i, e)| {
                let MarketEvent::Depth(d) = e else {
                    unreachable!()
                };
                CompletedObservation {
                    cursor: StateCursor {
                        ordinal: 11 + i as u64,
                        observed_at: d.timestamp,
                    },
                    event: e.clone(),
                }
            })
            .collect::<Vec<_>>();
        let scope = [(Venue::Binance, "BTCUSDT".into())];
        let history = ObservationReceipt::build(
            cursor(10, 0),
            cursor(13, 2),
            ObservationClock::SourceAvailability,
            &scope,
            &records,
        )
        .unwrap();
        let rows = records.iter().enumerate().collect::<Vec<_>>();
        let qualified = match_window(&history, &rows, &events).unwrap();
        assert_eq!(
            qualified
                .iter()
                .map(|r| r.source_event_index)
                .collect::<Vec<_>>(),
            vec![1, 2, 3]
        );
        assert_eq!(qualified[1].sequence, Some(101));
        assert!(qualified[2].invalidation);
        assert!(match_window(&history, &rows[..2], &events).is_err());
        let mut omitted = events.clone();
        omitted.remove(2);
        assert!(match_window(&history, &rows, &omitted).is_err());
        let mut reordered = events.clone();
        reordered.swap(2, 3);
        assert!(match_window(&history, &rows, &reordered).is_err());
        let mut extra = events.clone();
        extra.insert(3, events[2].clone());
        assert!(match_window(&history, &rows, &extra).is_err());
        let mut changed = events.clone();
        let MarketEvent::Depth(d) = &mut changed[2] else {
            unreachable!()
        };
        d.bids[0].quantity = dec!(2);
        assert!(match_window(&history, &rows, &changed).is_err());

        let coverage = ReferenceObservationQualification {
            agreement_sha256: "a".repeat(64),
            reference_sha256: "b".repeat(64),
            clock: history.clock,
            runs: vec![],
            distinct_covered_observations: 2,
            reference_only: vec![ReferenceOnlyRange {
                predecessor: cursor(12, 2),
                through: cursor(13, 2),
                count: 1,
            }],
        };
        let ranges = classify_ranges(&history, &records, &coverage, &[true, false, true]).unwrap();
        assert_eq!(
            ranges.iter().map(|r| (r.kind, r.count)).collect::<Vec<_>>(),
            vec![
                (SourceRangeKind::CoveredDepth, 1),
                (SourceRangeKind::CoveredUnsupported, 1),
                (SourceRangeKind::ReferenceOnlyDepth, 1)
            ]
        );
    }
}
