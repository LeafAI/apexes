//! F04.05: durable raw-depth comparison evidence, not authenticated origin.
use crate::{
    DepthSourceSelection, ReferenceCoverageReceipt, ReferenceCoverageReceiptSelection,
    ReferenceObservationSelection, ReferenceSequenceSelection, ReferenceSourceQualification,
    ReferenceSuccessorSelection, SeededRiskSequenceRun, SeededRiskSuccessorReceiptSelection,
    SeededRiskSuccessorRun, SourceDepthEvidence, SourceRangeKind, StrategyRecoveryError,
    SuccessorInspectionError, inspect_reference_sequence_depth_sources,
    inspect_reference_successor_depth_sources,
    strategy_recovery::{digest_valid, read_bounded_receipt_file, write_receipt_file},
};
use apexes_backtest::{collector_receipts::CaptureMarket, observation_receipt::ObservationClock};
use apexes_core::Venue;
use apexes_strategy::{Strategy, checkpoint::StateCursor};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, HashSet},
    path::Path,
};
use uuid::Uuid;

const DOMAIN: &[u8] = b"apexes-reference-depth-source-receipt-v1:";
const MAX_BYTES: usize = 16 * 1024 * 1024;
const MAX_EVENTS: usize = 8192;

// Stop encoding before extending the output past the selected byte limit.
fn bounded_json(value: &impl Serialize, limit: usize) -> Result<Vec<u8>, StrategyRecoveryError> {
    struct BoundedBuffer {
        bytes: Vec<u8>,
        limit: usize,
    }
    impl std::io::Write for BoundedBuffer {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            if bytes.len() > self.limit.saturating_sub(self.bytes.len()) {
                return Err(std::io::Error::other(
                    "depth receipt exceeds encoded byte limit",
                ));
            }
            self.bytes.extend_from_slice(bytes);
            Ok(bytes.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let mut buffer = BoundedBuffer {
        bytes: Vec::new(),
        limit: limit.min(MAX_BYTES),
    };
    serde_json::to_writer(&mut buffer, value).map_err(|_| StrategyRecoveryError::InvalidReceipt)?;
    Ok(buffer.bytes)
}

// Hash canonical JSON incrementally; the domain prefix is not part of the
// encoded-body byte budget.
fn bounded_digest(value: &impl Serialize, limit: usize) -> Result<String, StrategyRecoveryError> {
    struct DigestWriter {
        hash: Sha256,
        remaining: usize,
    }
    impl std::io::Write for DigestWriter {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.remaining = self
                .remaining
                .checked_sub(bytes.len())
                .ok_or_else(|| std::io::Error::other("depth receipt exceeds encoded byte limit"))?;
            self.hash.update(bytes);
            Ok(bytes.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let mut writer = DigestWriter {
        hash: Sha256::new(),
        remaining: limit.min(MAX_BYTES),
    };
    writer.hash.update(DOMAIN);
    serde_json::to_writer(&mut writer, value).map_err(|_| StrategyRecoveryError::InvalidReceipt)?;
    Ok(format!("{:x}", writer.hash.finalize()))
}

#[derive(Clone, Copy)]
pub struct ReferenceDepthSourceSelection<'a> {
    pub reference: ReferenceObservationSelection<'a>,
    pub coverage: ReferenceCoverageReceiptSelection<'a>,
    pub sources: &'a [DepthSourceSelection<'a>],
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Body {
    version: u32,
    coverage: ReferenceCoverageReceipt,
    qualification: ReferenceSourceQualification,
}

// The report is retained as a commitment to the reconciled original
// collector. Validate the partition of its complete event-index range;
// never infer unseen events or authentication from these summaries.
fn valid_source(source: &SourceDepthEvidence) -> bool {
    let c = &source.collector;
    if c.market != CaptureMarket::Spot
        || c.independently_attested
        || c.upstream_completeness_verified
        || Uuid::parse_str(&c.run_id)
            .ok()
            .is_none_or(|id| id.to_string() != c.run_id)
        || c.source_id != format!("binance-raw:spot:{}", c.run_id)
        || c.symbol.is_empty()
        || c.symbol.len() > 128
        || !c
            .symbol
            .bytes()
            .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit())
        || !digest_valid(&c.journal_sha256)
        || !digest_valid(&source.manifest_sha256)
        || !digest_valid(&source.replay_sha256)
        || !(1..=MAX_EVENTS).contains(&c.event_count)
        || !(1..=c.event_count).contains(&c.committed_batches)
        || c.event_count > c.committed_batches.saturating_mul(64)
        || c.invalidations > c.event_count
        || source.matches.is_empty()
        || source.matches.len() > c.event_count
    {
        return false;
    }
    let Some(s) = &c.segmentation else {
        return false;
    };
    if s.segments.is_empty() || s.segments.len() + s.gaps.len() > c.event_count {
        return false;
    }
    let mut parts = Vec::new();
    for seg in &s.segments {
        if seg.increments == 0
            || seg.start_index >= seg.end_index_exclusive
            || seg.end_index_exclusive > c.event_count
            || seg.increments >= c.event_count
            || seg.end_index_exclusive - seg.start_index != seg.increments + 1
            || seg.final_sequence <= seg.snapshot_sequence
            || seg.first_observed_at > seg.last_observed_at
        {
            return false;
        }
        parts.push((
            seg.start_index,
            seg.end_index_exclusive,
            false,
            seg.first_observed_at,
            seg.last_observed_at,
        ));
    }
    let mut invalidations = 0usize;
    for gap in &s.gaps {
        if gap.end_index_exclusive > c.event_count {
            return false;
        }
        let Some(n) = gap
            .end_index_exclusive
            .checked_sub(gap.first_invalidation_index)
            .filter(|n| *n > 0)
        else {
            return false;
        };
        let Some(total) = invalidations.checked_add(n) else {
            return false;
        };
        invalidations = total;
        if gap.first_invalidation_at > gap.last_invalidation_at {
            return false;
        }
        parts.push((
            gap.first_invalidation_index,
            gap.end_index_exclusive,
            true,
            gap.first_invalidation_at,
            gap.last_invalidation_at,
        ));
    }
    if invalidations != c.invalidations
        || !s
            .segments
            .windows(2)
            .all(|w| w[0].start_index < w[1].start_index)
        || !s
            .gaps
            .windows(2)
            .all(|w| w[0].first_invalidation_index < w[1].first_invalidation_index)
    {
        return false;
    }
    parts.sort_by_key(|p| p.0);
    if parts.first().is_none_or(|p| p.0 != 0)
        || parts.last().is_none_or(|p| p.1 != c.event_count)
        || !parts
            .windows(2)
            .all(|w| w[0].1 == w[1].0 && w[0].2 != w[1].2 && w[0].4 <= w[1].3)
    {
        return false;
    }
    for gap in &s.gaps {
        // Partition validation above proves monotone, disjoint endpoints.
        let prev = s
            .segments
            .binary_search_by_key(&gap.first_invalidation_index, |seg| seg.end_index_exclusive)
            .ok()
            .map(|i| &s.segments[i]);
        let next = s
            .segments
            .binary_search_by_key(&gap.end_index_exclusive, |seg| seg.start_index)
            .ok()
            .map(|i| &s.segments[i]);
        if gap.previous_valid_at != prev.map(|seg| seg.last_observed_at)
            || gap.next_snapshot_at != next.map(|seg| seg.first_observed_at)
        {
            return false;
        }
    }
    if !source.matches.windows(2).all(|w| {
        w[0].source_event_index.checked_add(1) == Some(w[1].source_event_index)
            && w[0].cursor.ordinal < w[1].cursor.ordinal
            && w[0].cursor.observed_at <= w[1].cursor.observed_at
    }) {
        return false;
    }
    for (i, m) in source.matches.iter().enumerate() {
        let index = m.source_event_index;
        let at = m.cursor.observed_at;
        if index >= c.event_count {
            return false;
        }
        let gap = s
            .gaps
            .get(s.gaps.partition_point(|g| g.end_index_exclusive <= index))
            .filter(|g| g.first_invalidation_index <= index);
        let segment = s
            .segments
            .get(
                s.segments
                    .partition_point(|seg| seg.end_index_exclusive <= index),
            )
            .filter(|seg| seg.start_index <= index);
        if let Some(gap) = gap {
            if !m.invalidation
                || !m.snapshot
                || m.sequence.is_some()
                || m.source_range.is_some()
                || at < gap.first_invalidation_at
                || at > gap.last_invalidation_at
                || (index == gap.first_invalidation_index && at != gap.first_invalidation_at)
                || (index + 1 == gap.end_index_exclusive && at != gap.last_invalidation_at)
            {
                return false;
            }
        } else if let Some(seg) = segment {
            let Some(seq) = m.sequence else {
                return false;
            };
            if m.invalidation
                || at < seg.first_observed_at
                || at > seg.last_observed_at
                || (index + 1 == seg.end_index_exclusive
                    && (seq != seg.final_sequence || at != seg.last_observed_at))
            {
                return false;
            }
            if index == seg.start_index {
                if !m.snapshot
                    || m.source_range.is_some()
                    || seq != seg.snapshot_sequence
                    || at != seg.first_observed_at
                {
                    return false;
                }
            } else {
                let Some(r) = m.source_range else {
                    return false;
                };
                if m.snapshot
                    || r.previous_final.is_some()
                    || r.first > r.last
                    || r.last != seq
                    || seq <= seg.snapshot_sequence
                    || seq > seg.final_sequence
                {
                    return false;
                }
                if i > 0 {
                    let Some(prior) = source.matches[i - 1].sequence else {
                        return false;
                    };
                    if seq <= prior
                        || prior
                            .checked_add(1)
                            .is_none_or(|n| n < r.first || n > r.last)
                    {
                        return false;
                    }
                }
            }
        } else {
            return false;
        }
    }
    true
}

fn valid_event_capacity(counts: impl IntoIterator<Item = usize>) -> bool {
    counts
        .into_iter()
        .try_fold(0usize, |total, count| {
            if !(1..=MAX_EVENTS).contains(&count) {
                return None;
            }
            total.checked_add(count).filter(|n| *n <= MAX_EVENTS)
        })
        .is_some_and(|total| total > 0)
}

impl Body {
    fn valid(&self) -> bool {
        let q = &self.qualification;
        let reference = self.coverage.reference();
        let h = reference.history();
        let c = self.coverage.qualification();
        if self.version != 1
            || q.coverage_sha256 != self.coverage.sha256()
            || q.reference_sha256 != reference.sha256()
            || h.clock != ObservationClock::SourceAvailability
            || q.sources.is_empty()
            || q.sources.len() > 128
            || !q
                .sources
                .windows(2)
                .all(|w| w[0].collector.symbol < w[1].collector.symbol)
            || q.ranges.is_empty()
            || q.ranges.len() > h.count
        {
            return false;
        }
        // Reject aggregate source capacity before allocating the coverage
        // index or traversing individual source segment/gap reports.
        if !valid_event_capacity(q.sources.iter().map(|source| source.collector.event_count)) {
            return false;
        }
        let index = |cursor: StateCursor| {
            let n = usize::try_from(cursor.ordinal.checked_sub(h.predecessor.ordinal)?).ok()?;
            (n <= h.count
                && cursor.observed_at >= h.predecessor.observed_at
                && cursor.observed_at <= h.through.observed_at)
                .then_some(n)
        };
        let mut anchors = BTreeMap::from([(0, h.predecessor), (h.count, h.through)]);
        let mut anchor = |cursor: StateCursor| {
            let Some(n) = index(cursor) else {
                return false;
            };
            match anchors.entry(n) {
                std::collections::btree_map::Entry::Occupied(e) => *e.get() == cursor,
                std::collections::btree_map::Entry::Vacant(e) => {
                    e.insert(cursor);
                    true
                }
            }
        };
        let mut only = vec![false; h.count];
        for r in &c.reference_only {
            let (Some(a), Some(b)) = (index(r.predecessor), index(r.through)) else {
                return false;
            };
            if !anchor(r.predecessor) || !anchor(r.through) || a >= b {
                return false;
            }
            only[a..b].fill(true);
        }
        for r in &c.runs {
            if !anchor(r.opening.predecessor)
                || !anchor(r.opening.through)
                || !anchor(r.capture.predecessor)
                || !anchor(r.capture.through)
            {
                return false;
            }
        }
        let mut supported = vec![false; h.count];
        let mut ids = HashSet::new();
        for source in &q.sources {
            if !valid_source(source)
                || !ids.insert(&source.collector.source_id)
                || !reference
                    .scope()
                    .contains(&(Venue::Binance, source.collector.symbol.clone()))
            {
                return false;
            }
            // Known segment/gap endpoints inside the reference window
            // cannot be omitted from the claimed contiguous mapping.
            let segmentation = source.collector.segmentation.as_ref().expect("validated");
            let inside = |at| at > h.predecessor.observed_at && at <= h.through.observed_at;
            let first = source.matches[0].source_event_index;
            let last = source.matches.last().expect("validated").source_event_index;
            for (a, b, at_a, at_b) in segmentation
                .segments
                .iter()
                .map(|s| {
                    (
                        s.start_index,
                        s.end_index_exclusive,
                        s.first_observed_at,
                        s.last_observed_at,
                    )
                })
                .chain(segmentation.gaps.iter().map(|g| {
                    (
                        g.first_invalidation_index,
                        g.end_index_exclusive,
                        g.first_invalidation_at,
                        g.last_invalidation_at,
                    )
                }))
            {
                if (inside(at_a) && !(first..=last).contains(&a))
                    || (inside(at_b) && !(first..=last).contains(&(b - 1)))
                {
                    return false;
                }
            }
            for m in &source.matches {
                let Some(n) = index(m.cursor).filter(|n| *n > 0) else {
                    return false;
                };
                if m.cursor.observed_at <= h.predecessor.observed_at
                    || !anchor(m.cursor)
                    || supported[n - 1]
                {
                    return false;
                }
                supported[n - 1] = true;
            }
        }
        let kind = |i| match (only[i], supported[i]) {
            (false, true) => SourceRangeKind::CoveredDepth,
            (true, true) => SourceRangeKind::ReferenceOnlyDepth,
            (false, false) => SourceRangeKind::CoveredUnsupported,
            (true, false) => SourceRangeKind::ReferenceOnlyUnsupported,
        };
        let mut end = 0usize;
        let mut prior = None;
        for r in &q.ranges {
            let (Some(a), Some(b)) = (index(r.predecessor), index(r.through)) else {
                return false;
            };
            if a != end
                || a >= b
                || b - a != r.count
                || prior == Some(r.kind)
                || !anchor(r.predecessor)
                || !anchor(r.through)
                || (a..b).any(|i| kind(i) != r.kind)
            {
                return false;
            }
            end = b;
            prior = Some(r.kind);
        }
        end == h.count
            && anchors
                .values()
                .zip(anchors.values().skip(1))
                .all(|(a, b)| a.observed_at <= b.observed_at)
    }
}

/// Structural validation alone does not prove source payload or identity.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReferenceDepthSourceReceipt {
    body: Body,
    sha256: String,
}
#[derive(Clone, Copy)]
pub struct ReferenceDepthSourceReceiptSelection<'a> {
    pub receipt: &'a ReferenceDepthSourceReceipt,
    pub sha256: &'a str,
}
impl ReferenceDepthSourceReceipt {
    fn validate_body(body: &Body) -> Result<(), StrategyRecoveryError> {
        body.coverage.encode()?;
        if !body.valid() {
            return Err(StrategyRecoveryError::InvalidReceipt);
        }
        Ok(())
    }
    fn issue(body: Body) -> Result<Self, StrategyRecoveryError> {
        Self::validate_body(&body)?;
        let sha256 = bounded_digest(&body, MAX_BYTES)?;
        let receipt = Self { body, sha256 };
        receipt.encode_envelope()?;
        Ok(receipt)
    }
    fn encode(&self) -> Result<Vec<u8>, StrategyRecoveryError> {
        Self::validate_body(&self.body)?;
        if self.sha256 != bounded_digest(&self.body, MAX_BYTES)? {
            return Err(StrategyRecoveryError::InvalidReceipt);
        }
        self.encode_envelope()
    }
    fn encode_envelope(&self) -> Result<Vec<u8>, StrategyRecoveryError> {
        bounded_json(self, MAX_BYTES)
    }
    pub fn sha256(&self) -> &str {
        &self.sha256
    }
    pub fn qualification(&self) -> &ReferenceSourceQualification {
        &self.body.qualification
    }
    pub fn write_new(&self, path: &Path) -> Result<(), StrategyRecoveryError> {
        write_receipt_file(path, &self.encode()?)
    }
    pub fn read(path: &Path, selected: &str) -> Result<Self, StrategyRecoveryError> {
        if !digest_valid(selected) {
            return Err(StrategyRecoveryError::InvalidReceipt);
        }
        let bytes = read_bounded_receipt_file(path, MAX_BYTES)?;
        let receipt: Self =
            serde_json::from_slice(&bytes).map_err(|_| StrategyRecoveryError::InvalidReceipt)?;
        if receipt.sha256 != selected || receipt.encode()? != bytes {
            return Err(StrategyRecoveryError::InvalidReceipt);
        }
        Ok(receipt)
    }
}

pub async fn inspect_reference_successor_depth_source_receipt<S: Strategy, T: Strategy>(
    prior: SeededRiskSuccessorRun<'_, S>,
    next: SeededRiskSuccessorRun<'_, T>,
    original: ReferenceSuccessorSelection<'_>,
    source: ReferenceDepthSourceSelection<'_>,
) -> Result<ReferenceDepthSourceReceipt, SuccessorInspectionError> {
    let qualification = Box::pin(inspect_reference_successor_depth_sources(
        prior,
        next,
        original,
        source.reference,
        source.coverage,
        source.sources,
    ))
    .await?;
    Ok(ReferenceDepthSourceReceipt::issue(Body {
        version: 1,
        coverage: source.coverage.receipt.clone(),
        qualification,
    })?)
}
pub async fn requalify_reference_successor_depth_source_receipt<S: Strategy, T: Strategy>(
    prior: SeededRiskSuccessorRun<'_, S>,
    next: SeededRiskSuccessorRun<'_, T>,
    original: ReferenceSuccessorSelection<'_>,
    source: ReferenceDepthSourceSelection<'_>,
    selected: ReferenceDepthSourceReceiptSelection<'_>,
) -> Result<(), SuccessorInspectionError> {
    if !digest_valid(selected.sha256) || selected.sha256 != selected.receipt.sha256() {
        return Err(StrategyRecoveryError::InvalidReceipt.into());
    }
    selected.receipt.encode()?;
    if *selected.receipt
        != Box::pin(inspect_reference_successor_depth_source_receipt(
            prior, next, original, source,
        ))
        .await?
    {
        return Err(StrategyRecoveryError::InvalidReceipt.into());
    }
    Ok(())
}
pub async fn inspect_reference_sequence_depth_source_receipt<S: Strategy>(
    runs: &mut [SeededRiskSequenceRun<'_>],
    links: &[SeededRiskSuccessorReceiptSelection<'_>],
    strategies: impl FnMut(usize) -> ((S, S), (S, S)),
    original: ReferenceSequenceSelection<'_>,
    source: ReferenceDepthSourceSelection<'_>,
) -> Result<ReferenceDepthSourceReceipt, SuccessorInspectionError> {
    let qualification = Box::pin(inspect_reference_sequence_depth_sources(
        runs,
        links,
        strategies,
        original,
        source.reference,
        source.coverage,
        source.sources,
    ))
    .await?;
    Ok(ReferenceDepthSourceReceipt::issue(Body {
        version: 1,
        coverage: source.coverage.receipt.clone(),
        qualification,
    })?)
}
pub async fn requalify_reference_sequence_depth_source_receipt<S: Strategy>(
    runs: &mut [SeededRiskSequenceRun<'_>],
    links: &[SeededRiskSuccessorReceiptSelection<'_>],
    strategies: impl FnMut(usize) -> ((S, S), (S, S)),
    original: ReferenceSequenceSelection<'_>,
    source: ReferenceDepthSourceSelection<'_>,
    selected: ReferenceDepthSourceReceiptSelection<'_>,
) -> Result<(), SuccessorInspectionError> {
    if !digest_valid(selected.sha256) || selected.sha256 != selected.receipt.sha256() {
        return Err(StrategyRecoveryError::InvalidReceipt.into());
    }
    selected.receipt.encode()?;
    if *selected.receipt
        != Box::pin(inspect_reference_sequence_depth_source_receipt(
            runs, links, strategies, original, source,
        ))
        .await?
    {
        return Err(StrategyRecoveryError::InvalidReceipt.into());
    }
    Ok(())
}

#[cfg(test)]
mod capacity_tests {
    use super::*;

    #[test]
    fn streamed_digest_preserves_domain_and_exact_body_budget() {
        let value = serde_json::json!({"symbols": ["BTCUSDT", "é", "quoted\"value"], "count": 3});
        let bytes = serde_json::to_vec(&value).unwrap();
        let expected = crate::recovery_collection_receipt::digest(DOMAIN, &value).unwrap();
        assert_eq!(bounded_digest(&value, bytes.len()).unwrap(), expected);
        assert_eq!(bounded_digest(&value, usize::MAX).unwrap(), expected);
        assert!(matches!(
            bounded_digest(&value, bytes.len() - 1),
            Err(StrategyRecoveryError::InvalidReceipt)
        ));
        assert!(matches!(
            bounded_digest(&value, 0),
            Err(StrategyRecoveryError::InvalidReceipt)
        ));
    }

    #[test]
    fn bounded_json_preserves_canonical_bytes_at_exact_limit() {
        let value = serde_json::json!({"symbols": ["BTCUSDT", "é", "quoted\"value"], "count": 3});
        let expected = serde_json::to_vec(&value).unwrap();
        assert_eq!(bounded_json(&value, expected.len()).unwrap(), expected);
        assert!(matches!(
            bounded_json(&value, expected.len() - 1),
            Err(StrategyRecoveryError::InvalidReceipt)
        ));
        assert!(matches!(
            bounded_json(&value, 0),
            Err(StrategyRecoveryError::InvalidReceipt)
        ));
        assert_eq!(bounded_json(&value, usize::MAX).unwrap(), expected);
    }

    #[test]
    fn malformed_selected_digest_is_refused_before_file_access() {
        let directory =
            std::env::temp_dir().join(format!("apexes-depth-receipt-{}", Uuid::new_v4()));
        let absent = directory.join("absent.json");
        for malformed in [
            String::new(),
            "a".repeat(63),
            "A".repeat(64),
            "g".repeat(64),
            "a".repeat(65),
        ] {
            assert!(matches!(
                ReferenceDepthSourceReceipt::read(&absent, &malformed),
                Err(StrategyRecoveryError::InvalidReceipt)
            ));
        }
        assert!(matches!(
            ReferenceDepthSourceReceipt::read(&absent, &"a".repeat(64)),
            Err(StrategyRecoveryError::ReceiptIo)
        ));
    }

    #[test]
    fn indexed_partition_checks_leading_internal_and_trailing_gaps() {
        use crate::SourceDepthMatch;
        use apexes_backtest::{
            collector_receipts::CollectorReport,
            collector_segments::{CaptureGap, CaptureSegment, CaptureSegmentation},
        };
        let at = |index: usize| {
            chrono::DateTime::from_timestamp(1_800_000_000 + index as i64, 0).unwrap()
        };
        let segment = |start, sequence| CaptureSegment {
            start_index: start,
            end_index_exclusive: start + 2,
            first_observed_at: at(start),
            last_observed_at: at(start + 1),
            snapshot_sequence: sequence,
            final_sequence: sequence + 1,
            increments: 1,
        };
        let gap = |index, previous, next| CaptureGap {
            first_invalidation_index: index,
            end_index_exclusive: index + 1,
            first_invalidation_at: at(index),
            last_invalidation_at: at(index),
            previous_valid_at: previous,
            next_snapshot_at: next,
        };
        let run_id = "00000000-0000-4000-8000-000000000001";
        let matches = (0..7)
            .map(|index| {
                let sequence = match index {
                    1 => Some(100),
                    2 => Some(101),
                    4 => Some(200),
                    5 => Some(201),
                    _ => None,
                };
                let invalidation = sequence.is_none();
                let snapshot = invalidation || index == 1 || index == 4;
                SourceDepthMatch {
                    cursor: StateCursor {
                        ordinal: index as u64 + 1,
                        observed_at: at(index),
                    },
                    source_event_index: index,
                    sequence,
                    snapshot,
                    invalidation,
                    source_range: sequence.filter(|_| !snapshot).map(|n| {
                        apexes_core::DepthSourceRange {
                            first: n,
                            last: n,
                            previous_final: None,
                        }
                    }),
                }
            })
            .collect();
        let source = SourceDepthEvidence {
            collector: CollectorReport {
                source_id: format!("binance-raw:spot:{run_id}"),
                run_id: run_id.into(),
                symbol: "BTCUSDT".into(),
                market: CaptureMarket::Spot,
                started_at: at(0),
                journal_sha256: "a".repeat(64),
                committed_batches: 1,
                event_count: 7,
                invalidations: 3,
                segmentation: Some(CaptureSegmentation {
                    segments: vec![segment(1, 100), segment(4, 200)],
                    gaps: vec![
                        gap(0, None, Some(at(1))),
                        gap(3, Some(at(2)), Some(at(4))),
                        gap(6, Some(at(5)), None),
                    ],
                }),
                independently_attested: false,
                upstream_completeness_verified: false,
            },
            manifest_sha256: "b".repeat(64),
            replay_sha256: "c".repeat(64),
            matches,
        };
        assert!(valid_source(&source));
        // Inverted, empty, oversized and overflowing partition metadata
        // must fail before interval indexing or arithmetic.
        for (start, end, increments) in
            [(2, 1, usize::MAX), (1, 1, 1), (1, 8, 6), (1, 3, usize::MAX)]
        {
            let mut bad = source.clone();
            let segment = &mut bad.collector.segmentation.as_mut().unwrap().segments[0];
            segment.start_index = start;
            segment.end_index_exclusive = end;
            segment.increments = increments;
            assert!(!valid_source(&bad));
        }
        let mut bad = source.clone();
        bad.collector.segmentation.as_mut().unwrap().gaps[2].end_index_exclusive = usize::MAX;
        assert!(!valid_source(&bad));
        let mut partial = source.clone();
        partial.matches = source.matches[2..6].to_vec();
        assert!(valid_source(&partial));
        let mut bad = source.clone();
        bad.collector.segmentation.as_mut().unwrap().gaps[1].next_snapshot_at = Some(at(5));
        assert!(!valid_source(&bad));
        let mut bad = source.clone();
        bad.matches[3].invalidation = false;
        assert!(!valid_source(&bad));
        let mut bad = source.clone();
        bad.collector
            .segmentation
            .as_mut()
            .unwrap()
            .segments
            .swap(0, 1);
        assert!(!valid_source(&bad));
    }

    #[test]
    fn aggregate_source_counts_require_nonempty_exact_bounded_capacity() {
        assert!(valid_event_capacity([MAX_EVENTS]));
        assert!(valid_event_capacity([MAX_EVENTS / 2, MAX_EVENTS / 2]));
        assert!(valid_event_capacity([1, MAX_EVENTS - 1]));
        assert!(!valid_event_capacity([]));
        assert!(!valid_event_capacity([0]));
        assert!(!valid_event_capacity([0, 1]));
        assert!(!valid_event_capacity([MAX_EVENTS + 1]));
        assert!(!valid_event_capacity([MAX_EVENTS, 1]));
        assert!(!valid_event_capacity([1, MAX_EVENTS]));
        assert!(!valid_event_capacity([usize::MAX]));
        let mut consumed = 0;
        assert!(!valid_event_capacity(
            [MAX_EVENTS, 1, 1].into_iter().inspect(|_| consumed += 1)
        ));
        assert_eq!(consumed, 2);
    }
}
