//! F04.05: durable supplied-reference coverage, not source provenance.
use crate::{
    OpeningHistoryAgreementReceipt, ReferenceObservationQualification, ReferenceObservationReceipt,
    ReferenceObservationSelection, ReferenceOnlyRange, ReferenceSequenceSelection,
    ReferenceSuccessorSelection, SeededRiskSequenceRun, SeededRiskSuccessorReceiptSelection,
    SeededRiskSuccessorRun, StrategyRecoveryError, SuccessorInspectionError,
    inspect_reference_observation_sequence, inspect_reference_observation_successor,
    recovery_collection_receipt::digest,
    strategy_recovery::{digest_valid, read_bounded_receipt_file, write_receipt_file},
};
use apexes_backtest::observation_receipt::ObservationReceipt;
use apexes_strategy::{Strategy, checkpoint::StateCursor};
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, path::Path};

const DOMAIN: &[u8] = b"apexes-reference-coverage-receipt-v1:";
const MAX_BYTES: usize = 10 * 1024 * 1024;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Body {
    version: u32,
    agreement: OpeningHistoryAgreementReceipt,
    reference: ReferenceObservationReceipt,
    coverage: ReferenceObservationQualification,
}

// Validate exact union and complement arithmetic from the bounded declared
// intervals. Actual interior cursor values and record digests still require
// fresh comparison against the independently selected reference records.
struct Coverage {
    reference: ObservationReceipt,
    covered: Vec<bool>,
    anchors: BTreeMap<usize, StateCursor>,
}
impl Coverage {
    fn new(reference: &ObservationReceipt) -> Option<Self> {
        reference.validate().ok()?;
        Some(Self {
            reference: reference.clone(),
            covered: vec![false; reference.count],
            anchors: BTreeMap::from([
                (0, reference.predecessor),
                (reference.count, reference.through),
            ]),
        })
    }
    fn index(&self, cursor: StateCursor) -> Option<usize> {
        let offset = usize::try_from(
            cursor
                .ordinal
                .checked_sub(self.reference.predecessor.ordinal)?,
        )
        .ok()?;
        (offset <= self.reference.count
            && cursor.observed_at >= self.reference.predecessor.observed_at
            && cursor.observed_at <= self.reference.through.observed_at)
            .then_some(offset)
    }
    fn anchor_matches(&self, index: usize, cursor: StateCursor) -> bool {
        self.anchors
            .get(&index)
            .is_none_or(|existing| *existing == cursor)
    }
    fn add(&mut self, receipt: &ObservationReceipt) -> Option<()> {
        receipt.validate().ok()?;
        let start = self.index(receipt.predecessor)?;
        let end = self.index(receipt.through)?;
        if receipt.clock != self.reference.clock
            || end.checked_sub(start) != Some(receipt.count)
            || !self.anchor_matches(start, receipt.predecessor)
            || !self.anchor_matches(end, receipt.through)
        {
            return None;
        }
        self.anchors.insert(start, receipt.predecessor);
        self.anchors.insert(end, receipt.through);
        self.covered[start..end].fill(true);
        Some(())
    }
    fn complement(&self) -> Option<Vec<ReferenceOnlyRange>> {
        if !self
            .anchors
            .values()
            .zip(self.anchors.values().skip(1))
            .all(|(a, b)| a.observed_at <= b.observed_at)
        {
            return None;
        }
        let mut rows = Vec::new();
        let mut i = 0;
        while i < self.covered.len() {
            if self.covered[i] {
                i += 1;
                continue;
            }
            let start = i;
            while i < self.covered.len() && !self.covered[i] {
                i += 1;
            }
            rows.push(ReferenceOnlyRange {
                predecessor: *self.anchors.get(&start)?,
                through: *self.anchors.get(&i)?,
                count: i - start,
            });
        }
        Some(rows)
    }
}
impl Body {
    fn valid(&self) -> bool {
        let links = self.agreement.links();
        let q = &self.coverage;
        let reference = self.reference.history();
        if self.version != 1
            || links.is_empty()
            || links[0].owner_fingerprint() != self.reference.owner_fingerprint()
            || q.agreement_sha256 != self.agreement.sha256()
            || q.reference_sha256 != self.reference.sha256()
            || q.clock != reference.clock
            || q.runs.len() != links.len() + 1
            || q.runs.len() != self.agreement.histories().len()
        {
            return false;
        }
        let contexts =
            std::iter::once(links[0].prior_context()).chain(links.iter().map(|l| l.next_context()));
        let Some(mut coverage) = Coverage::new(reference) else {
            return false;
        };
        for ((row, context), history) in q.runs.iter().zip(contexts).zip(self.agreement.histories())
        {
            if row.boundary != context.boundary
                || row.opening_mark_sha256 != context.opening_mark_sha256
                || row.execution_sha256 != context.execution_sha256
                || row.opening_history_sha256 != history.sha256
                || row.opening.predecessor != history.predecessor
                || row.opening.through != history.through
                || row.capture.predecessor != context.predecessor.cursor
                || row.capture.through != context.boundary.checkpoint.cursor
                || coverage.add(&row.opening).is_none()
                || coverage.add(&row.capture).is_none()
            {
                return false;
            }
        }
        q.distinct_covered_observations == coverage.covered.iter().filter(|c| **c).count()
            && coverage.complement().as_deref() == Some(q.reference_only.as_slice())
    }
}

/// Canonical reference-coverage witness. Reading proves structure only.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReferenceCoverageReceipt {
    body: Body,
    sha256: String,
}
#[derive(Clone, Copy)]
pub struct ReferenceCoverageReceiptSelection<'a> {
    pub receipt: &'a ReferenceCoverageReceipt,
    pub sha256: &'a str,
}
impl ReferenceCoverageReceipt {
    fn issue(body: Body) -> Result<Self, StrategyRecoveryError> {
        let sha256 = digest(DOMAIN, &body)?;
        let receipt = Self { body, sha256 };
        receipt.encode()?;
        Ok(receipt)
    }
    pub(crate) fn encode(&self) -> Result<Vec<u8>, StrategyRecoveryError> {
        let b = &self.body;
        b.agreement.encode()?;
        b.reference.encode()?;
        if !b.valid() || self.sha256 != digest(DOMAIN, b)? {
            return Err(StrategyRecoveryError::InvalidReceipt);
        }
        let bytes = serde_json::to_vec(self).map_err(|_| StrategyRecoveryError::InvalidReceipt)?;
        if bytes.len() > MAX_BYTES {
            return Err(StrategyRecoveryError::InvalidReceipt);
        }
        Ok(bytes)
    }
    pub fn sha256(&self) -> &str {
        &self.sha256
    }
    pub(crate) fn reference(&self) -> &ReferenceObservationReceipt {
        &self.body.reference
    }
    pub fn qualification(&self) -> &ReferenceObservationQualification {
        &self.body.coverage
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

pub async fn inspect_reference_successor_coverage_receipt<S: Strategy, T: Strategy>(
    prior: SeededRiskSuccessorRun<'_, S>,
    next: SeededRiskSuccessorRun<'_, T>,
    selected: ReferenceSuccessorSelection<'_>,
    reference: ReferenceObservationSelection<'_>,
) -> Result<ReferenceCoverageReceipt, SuccessorInspectionError> {
    let coverage = Box::pin(inspect_reference_observation_successor(
        prior, next, selected, reference,
    ))
    .await?;
    Ok(ReferenceCoverageReceipt::issue(Body {
        version: 1,
        agreement: selected.agreement.receipt.clone(),
        reference: reference.receipt.clone(),
        coverage,
    })?)
}

pub async fn requalify_reference_successor_coverage_receipt<S: Strategy, T: Strategy>(
    prior: SeededRiskSuccessorRun<'_, S>,
    next: SeededRiskSuccessorRun<'_, T>,
    source: ReferenceSuccessorSelection<'_>,
    reference: ReferenceObservationSelection<'_>,
    selected: ReferenceCoverageReceiptSelection<'_>,
) -> Result<(), SuccessorInspectionError> {
    if !digest_valid(selected.sha256) || selected.sha256 != selected.receipt.sha256() {
        return Err(StrategyRecoveryError::InvalidReceipt.into());
    }
    selected.receipt.encode()?;
    if *selected.receipt
        != Box::pin(inspect_reference_successor_coverage_receipt(
            prior, next, source, reference,
        ))
        .await?
    {
        return Err(StrategyRecoveryError::InvalidReceipt.into());
    }
    Ok(())
}

pub async fn inspect_reference_sequence_coverage_receipt<S: Strategy>(
    runs: &mut [SeededRiskSequenceRun<'_>],
    links: &[SeededRiskSuccessorReceiptSelection<'_>],
    strategies: impl FnMut(usize) -> ((S, S), (S, S)),
    selected: ReferenceSequenceSelection<'_>,
    reference: ReferenceObservationSelection<'_>,
) -> Result<ReferenceCoverageReceipt, SuccessorInspectionError> {
    let coverage = Box::pin(inspect_reference_observation_sequence(
        runs, links, strategies, selected, reference,
    ))
    .await?;
    Ok(ReferenceCoverageReceipt::issue(Body {
        version: 1,
        agreement: selected.agreement.receipt.clone(),
        reference: reference.receipt.clone(),
        coverage,
    })?)
}

pub async fn requalify_reference_sequence_coverage_receipt<S: Strategy>(
    runs: &mut [SeededRiskSequenceRun<'_>],
    links: &[SeededRiskSuccessorReceiptSelection<'_>],
    strategies: impl FnMut(usize) -> ((S, S), (S, S)),
    source: ReferenceSequenceSelection<'_>,
    reference: ReferenceObservationSelection<'_>,
    selected: ReferenceCoverageReceiptSelection<'_>,
) -> Result<(), SuccessorInspectionError> {
    if !digest_valid(selected.sha256) || selected.sha256 != selected.receipt.sha256() {
        return Err(StrategyRecoveryError::InvalidReceipt.into());
    }
    selected.receipt.encode()?;
    if *selected.receipt
        != Box::pin(inspect_reference_sequence_coverage_receipt(
            runs, links, strategies, source, reference,
        ))
        .await?
    {
        return Err(StrategyRecoveryError::InvalidReceipt.into());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use apexes_backtest::observation_receipt::ObservationClock;
    use chrono::{TimeDelta, Utc};

    #[test]
    fn invalid_coverage_digest_refused_before_file_access() {
        let absent = std::env::temp_dir()
            .join(format!("apexes-coverage-{}", uuid::Uuid::new_v4()))
            .join("absent.json");
        for malformed in [
            String::new(),
            "a".repeat(63),
            "A".repeat(64),
            "g".repeat(64),
            "a".repeat(65),
        ] {
            assert!(matches!(
                ReferenceCoverageReceipt::read(&absent, &malformed),
                Err(StrategyRecoveryError::InvalidReceipt)
            ));
        }
        assert!(matches!(
            ReferenceCoverageReceipt::read(&absent, &"a".repeat(64)),
            Err(StrategyRecoveryError::ReceiptIo)
        ));
    }

    #[test]
    fn coverage_index_requires_valid_bounded_reference_metadata() {
        let epoch = chrono::DateTime::<Utc>::from_timestamp(1_800_000_000, 0).unwrap();
        let reference = ObservationReceipt {
            version: 1,
            predecessor: StateCursor {
                ordinal: 1,
                observed_at: epoch,
            },
            through: StateCursor {
                ordinal: 8193,
                observed_at: epoch + TimeDelta::seconds(8192),
            },
            clock: ObservationClock::SourceAvailability,
            count: 8192,
            sha256: "a".repeat(64),
        };
        let coverage = Coverage::new(&reference).unwrap();
        assert_eq!(coverage.covered.len(), 8192);
        assert_eq!(coverage.complement().unwrap()[0].count, 8192);
        let mut bad = reference.clone();
        bad.count += 1;
        bad.through.ordinal += 1;
        assert!(Coverage::new(&bad).is_none());
        let mut bad = reference.clone();
        bad.count = usize::MAX;
        assert!(Coverage::new(&bad).is_none());
        let mut bad = reference.clone();
        bad.through = bad.predecessor;
        bad.count = 0;
        assert!(Coverage::new(&bad).is_none());
        let mut bad = reference.clone();
        bad.sha256.make_ascii_uppercase();
        assert!(Coverage::new(&bad).is_none());
        let mut bad = reference.clone();
        bad.through.observed_at = epoch - TimeDelta::seconds(1);
        assert!(Coverage::new(&bad).is_none());
    }

    #[test]
    fn coverage_counts_union_and_exact_maximal_complement() {
        let epoch = chrono::DateTime::<Utc>::from_timestamp(1_800_000_000, 0).unwrap();
        let cursor = |ordinal| StateCursor {
            ordinal,
            observed_at: epoch + TimeDelta::seconds(ordinal as i64),
        };
        let range = |start, end| ObservationReceipt {
            version: 1,
            predecessor: cursor(start),
            through: cursor(end),
            clock: ObservationClock::SourceAvailability,
            count: (end - start) as usize,
            sha256: "a".repeat(64),
        };
        let mut coverage = Coverage::new(&range(10, 25)).unwrap();
        coverage.add(&range(12, 15)).unwrap();
        coverage.add(&range(13, 17)).unwrap();
        coverage.add(&range(19, 23)).unwrap();
        assert_eq!(coverage.covered.iter().filter(|c| **c).count(), 9);
        let gap = |start, end| ReferenceOnlyRange {
            predecessor: cursor(start),
            through: cursor(end),
            count: (end - start) as usize,
        };
        assert_eq!(
            coverage.complement().unwrap(),
            vec![gap(10, 12), gap(17, 19), gap(23, 25)]
        );
        let mut bad = range(17, 19);
        bad.predecessor.observed_at += TimeDelta::microseconds(1);
        assert!(coverage.add(&bad).is_none());
        let mut bad = range(17, 19);
        bad.clock = ObservationClock::ConsumerUtc;
        assert!(coverage.add(&bad).is_none());
        assert!(coverage.add(&range(9, 12)).is_none());
        assert!(coverage.add(&range(23, 26)).is_none());

        // A fresh start anchor followed by a conflicting known end must
        // leave both the anchor map and the covered positions unchanged.
        let mut atomic = Coverage::new(&range(10, 25)).unwrap();
        atomic.add(&range(19, 23)).unwrap();
        let before_anchors = atomic.anchors.clone();
        let before_covered = atomic.covered.clone();
        let mut conflicting = range(12, 19);
        conflicting.through.observed_at += TimeDelta::microseconds(1);
        assert!(atomic.add(&conflicting).is_none());
        assert_eq!(atomic.anchors, before_anchors);
        assert_eq!(atomic.covered, before_covered);
        atomic.add(&range(12, 19)).unwrap();
        assert_eq!(atomic.complement().unwrap(), vec![gap(10, 12), gap(23, 25)]);

        let mut chronology = Coverage::new(&range(10, 25)).unwrap();
        let mut a = range(11, 15);
        a.through.observed_at = cursor(18).observed_at;
        chronology.add(&a).unwrap();
        chronology.add(&range(16, 20)).unwrap();
        assert!(chronology.complement().is_none());
    }
}
