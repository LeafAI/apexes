//! Compare independently selected manifest commitments without loading events.
use super::{DatasetManifest, DatasetStream, PartitionEvidence};
use chrono::NaiveDate;
use serde::Serialize;
use std::collections::{HashMap, HashSet};

pub const MAX_CHANGE_EXAMPLES: usize = 128;
const EMPTY_SHA256: &str = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum PartitionChangeKind {
    Added,
    Removed,
    CountChanged,
    DigestChanged,
    CountAndDigestChanged,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct PartitionChange {
    pub stream: DatasetStream,
    pub day: NaiveDate,
    pub kind: PartitionChangeKind,
    pub baseline: Option<PartitionEvidence>,
    pub candidate: Option<PartitionEvidence>,
}

#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize)]
pub struct PartitionCounts {
    pub unchanged_empty: usize,
    pub unchanged_nonempty: usize,
    pub added: usize,
    pub removed: usize,
    pub count_changed: usize,
    pub digest_changed: usize,
    pub count_and_digest_changed: usize,
    pub empty_to_nonempty: usize,
    pub nonempty_to_empty: usize,
}

impl PartitionCounts {
    pub fn changed(&self) -> usize {
        self.added
            + self.removed
            + self.count_changed
            + self.digest_changed
            + self.count_and_digest_changed
    }

    pub fn overlap(&self) -> usize {
        self.unchanged_empty
            + self.unchanged_nonempty
            + self.count_changed
            + self.digest_changed
            + self.count_and_digest_changed
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ManifestComparison {
    pub schema_version: u32,
    pub kind: &'static str,
    pub baseline_selected_sha256: String,
    pub candidate_selected_sha256: String,
    pub selected_manifests_equal: bool,
    pub dataset_identity_equal: bool,
    pub version_equal: bool,
    pub source_identity_equal: bool,
    pub schema_equal: bool,
    pub date_range_equal: bool,
    pub stream_set_equal: bool,
    pub stream_order_equal: bool,
    pub identity_policy_equal: bool,
    pub replay_commitment_equal: bool,
    /// Equal partition commitments but unequal replay commitments may
    /// reflect inter-stream tie order, or a changed schema/commitment.
    /// This does not diagnose the cause without replaying events.
    pub equal_partition_commitments_different_replay: bool,
    pub baseline_partition_count: usize,
    pub candidate_partition_count: usize,
    pub baseline_declared_events: u64,
    pub candidate_declared_events: u64,
    pub baseline_empty_partitions: usize,
    pub candidate_empty_partitions: usize,
    pub partitions: PartitionCounts,
    pub change_examples: Vec<PartitionChange>,
    pub omitted_change_examples: usize,
    pub selected_manifest_bytes_verified: bool,
    pub event_bytes_verified: bool,
    pub upstream_completeness_verified: bool,
    pub replay_equivalence_verified: bool,
    pub promotion_authorized: bool,
}

fn declared_total(manifest: &DatasetManifest) -> Result<(u64, usize), String> {
    let mut count = 0u64;
    let mut empty = 0;
    for partition in &manifest.partitions {
        // Empty partition commitments have the same framing in both
        // supported schemas. Do not report a malformed empty commitment.
        if partition.event_count == 0 {
            if partition.sha256 != EMPTY_SHA256 {
                return Err("invalid empty partition commitment".into());
            }
            empty += 1;
        }
        count = count
            .checked_add(partition.event_count)
            .ok_or("declared event count exceeds capacity")?;
    }
    Ok((count, empty))
}

type Key<'a> = (&'a DatasetStream, NaiveDate);

fn index(manifest: &DatasetManifest) -> HashMap<Key<'_>, &PartitionEvidence> {
    manifest
        .partitions
        .iter()
        .map(|p| ((&p.stream, p.day), p))
        .collect()
}

fn compare_partition(
    baseline: &PartitionEvidence,
    candidate: &PartitionEvidence,
    counts: &mut PartitionCounts,
) -> Option<PartitionChangeKind> {
    if baseline.event_count == 0 && candidate.event_count > 0 {
        counts.empty_to_nonempty += 1;
    } else if baseline.event_count > 0 && candidate.event_count == 0 {
        counts.nonempty_to_empty += 1;
    }
    match (
        baseline.event_count == candidate.event_count,
        baseline.sha256 == candidate.sha256,
    ) {
        (true, true) => {
            if baseline.event_count == 0 {
                counts.unchanged_empty += 1;
            } else {
                counts.unchanged_nonempty += 1;
            }
            None
        }
        (false, true) => {
            counts.count_changed += 1;
            Some(PartitionChangeKind::CountChanged)
        }
        (true, false) => {
            counts.digest_changed += 1;
            Some(PartitionChangeKind::DigestChanged)
        }
        (false, false) => {
            counts.count_and_digest_changed += 1;
            Some(PartitionChangeKind::CountAndDigestChanged)
        }
    }
}

fn example(
    examples: &mut Vec<PartitionChange>,
    kind: PartitionChangeKind,
    baseline: Option<&PartitionEvidence>,
    candidate: Option<&PartitionEvidence>,
) {
    if examples.len() == MAX_CHANGE_EXAMPLES {
        return;
    }
    let p = baseline.or(candidate).expect("change has a partition");
    examples.push(PartitionChange {
        stream: p.stream.clone(),
        day: p.day,
        kind,
        baseline: baseline.cloned(),
        candidate: candidate.cloned(),
    });
}

/// Both manifests must pass the existing independently selected canonical
/// manifest decoder. Compare declared commitments, not underlying events.
/// Examples retain baseline partition order, then candidate-only order;
/// the full counts never depend on the example cap.
pub fn compare_selected_manifests(
    baseline_bytes: &[u8],
    baseline_sha: &str,
    candidate_bytes: &[u8],
    candidate_sha: &str,
) -> Result<ManifestComparison, String> {
    let baseline = DatasetManifest::decode_selected_manifest(baseline_bytes, baseline_sha)?;
    let candidate = DatasetManifest::decode_selected_manifest(candidate_bytes, candidate_sha)?;
    let (baseline_declared_events, baseline_empty_partitions) = declared_total(&baseline)?;
    let (candidate_declared_events, candidate_empty_partitions) = declared_total(&candidate)?;
    let before = index(&baseline);
    let after = index(&candidate);
    let mut counts = PartitionCounts::default();
    let mut examples = Vec::with_capacity(MAX_CHANGE_EXAMPLES);
    for p in &baseline.partitions {
        match after.get(&(&p.stream, p.day)) {
            Some(q) => {
                if let Some(kind) = compare_partition(p, q, &mut counts) {
                    example(&mut examples, kind, Some(p), Some(q));
                }
            }
            None => {
                counts.removed += 1;
                example(&mut examples, PartitionChangeKind::Removed, Some(p), None);
            }
        }
    }
    for p in &candidate.partitions {
        if !before.contains_key(&(&p.stream, p.day)) {
            counts.added += 1;
            example(&mut examples, PartitionChangeKind::Added, None, Some(p));
        }
    }
    let base_streams: HashSet<_> = baseline.definition.streams.iter().collect();
    let next_streams: HashSet<_> = candidate.definition.streams.iter().collect();
    let replay_commitment_equal = baseline.replay_sha256 == candidate.replay_sha256;
    Ok(ManifestComparison {
        schema_version: 1,
        kind: "selected_historical_manifest_comparison",
        baseline_selected_sha256: baseline_sha.into(),
        candidate_selected_sha256: candidate_sha.into(),
        selected_manifests_equal: baseline_bytes == candidate_bytes,
        dataset_identity_equal: baseline.definition.dataset_id == candidate.definition.dataset_id,
        version_equal: baseline.definition.version == candidate.definition.version,
        source_identity_equal: baseline.definition.source_id == candidate.definition.source_id,
        schema_equal: baseline.schema_version == candidate.schema_version,
        date_range_equal: baseline.definition.start_day == candidate.definition.start_day
            && baseline.definition.end_day_exclusive == candidate.definition.end_day_exclusive,
        stream_set_equal: base_streams == next_streams,
        stream_order_equal: baseline.definition.streams == candidate.definition.streams,
        identity_policy_equal: baseline.identity_policy == candidate.identity_policy,
        replay_commitment_equal,
        equal_partition_commitments_different_replay: counts.changed() == 0
            && !replay_commitment_equal,
        baseline_partition_count: baseline.partitions.len(),
        candidate_partition_count: candidate.partitions.len(),
        baseline_declared_events,
        candidate_declared_events,
        baseline_empty_partitions,
        candidate_empty_partitions,
        omitted_change_examples: counts.changed() - examples.len(),
        partitions: counts,
        change_examples: examples,
        selected_manifest_bytes_verified: true,
        event_bytes_verified: false,
        upstream_completeness_verified: false,
        replay_equivalence_verified: false,
        promotion_authorized: false,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::historical_dataset::{DatasetDefinition, StreamKind, seal_dataset};
    use apexes_core::Venue;
    use chrono::TimeDelta;

    fn day() -> NaiveDate {
        NaiveDate::from_ymd_opt(2026, 1, 1).unwrap()
    }

    fn fixture(days: i64) -> DatasetManifest {
        seal_dataset(
            DatasetDefinition {
                dataset_id: "fixture".into(),
                version: "v1".into(),
                source_id: "synthetic".into(),
                start_day: day(),
                end_day_exclusive: day() + TimeDelta::days(days),
                streams: vec![DatasetStream {
                    venue: Venue::Binance,
                    symbol: "BTCUSDT".into(),
                    kind: StreamKind::Tick,
                }],
            },
            &[],
        )
        .unwrap()
    }

    fn compare(a: &DatasetManifest, b: &DatasetManifest) -> Result<ManifestComparison, String> {
        compare_selected_manifests(
            &a.encode_selected_manifest()?,
            &a.selected_manifest_sha256()?,
            &b.encode_selected_manifest()?,
            &b.selected_manifest_sha256()?,
        )
    }

    fn populate(p: &mut PartitionEvidence, count: u64, digit: char) {
        p.event_count = count;
        p.sha256 = digit.to_string().repeat(64);
    }

    #[test]
    fn all_categories_and_totals_reconcile() {
        let mut a = fixture(7);
        let mut b = fixture(7);
        for i in 1..6 {
            populate(&mut a.partitions[i], 1, 'a');
            populate(&mut b.partitions[i], 1, 'a');
        }
        populate(&mut b.partitions[2], 2, 'a');
        populate(&mut b.partitions[3], 1, 'b');
        populate(&mut b.partitions[4], 3, 'b');
        b.partitions[5].event_count = 0;
        b.partitions[5].sha256 = EMPTY_SHA256.into();
        populate(&mut b.partitions[6], 1, 'b');
        let result = compare(&a, &b).unwrap();
        assert_eq!(
            result.partitions,
            PartitionCounts {
                unchanged_empty: 1,
                unchanged_nonempty: 1,
                count_changed: 1,
                digest_changed: 1,
                count_and_digest_changed: 3,
                empty_to_nonempty: 1,
                nonempty_to_empty: 1,
                ..Default::default()
            }
        );
        assert_eq!(result.baseline_declared_events, 5);
        assert_eq!(result.candidate_declared_events, 8);
        assert_eq!(result.partitions.overlap(), 7);
        assert_eq!(result.partitions.changed(), 5);
        assert_eq!(result.change_examples.len(), 5);
        assert_eq!(
            result.change_examples[0].kind,
            PartitionChangeKind::CountChanged
        );
        assert_eq!(result.omitted_change_examples, 0);
    }

    #[test]
    fn date_shift_and_disjoint_scope_preserve_missing_not_empty() {
        let a = fixture(3);
        let mut b = fixture(3);
        b.definition.start_day += TimeDelta::days(1);
        b.definition.end_day_exclusive += TimeDelta::days(1);
        for p in &mut b.partitions {
            p.day += TimeDelta::days(1);
        }
        let result = compare(&a, &b).unwrap();
        assert_eq!(result.partitions.unchanged_empty, 2);
        assert_eq!(result.partitions.added, 1);
        assert_eq!(result.partitions.removed, 1);
        assert_eq!(result.change_examples[0].kind, PartitionChangeKind::Removed);
        assert!(result.change_examples[0].candidate.is_none());
        assert!(result.change_examples[1].baseline.is_none());
        assert!(!result.date_range_equal);
        b.definition.streams[0].symbol = "OTHER".into();
        for p in &mut b.partitions {
            p.stream.symbol = "OTHER".into();
        }
        let disjoint = compare(&a, &b).unwrap();
        assert_eq!(disjoint.partitions.overlap(), 0);
        assert_eq!(disjoint.partitions.added, 3);
        assert_eq!(disjoint.partitions.removed, 3);
        assert!(!disjoint.stream_set_equal);
    }

    #[test]
    fn equal_partitions_do_not_establish_replay_or_metadata_equivalence() {
        let a = fixture(1);
        let mut b = a.clone();
        b.definition.version = "v2".into();
        b.replay_sha256 = "a".repeat(64);
        let result = compare(&a, &b).unwrap();
        assert!(result.equal_partition_commitments_different_replay);
        assert!(!result.version_equal);
        assert!(!result.selected_manifests_equal);
        assert!(!result.replay_equivalence_verified);
        assert!(!result.event_bytes_verified);
        assert!(!result.upstream_completeness_verified);
        assert!(!result.promotion_authorized);
        let exact = compare(&a, &a).unwrap();
        assert!(exact.selected_manifests_equal && exact.replay_commitment_equal);
        assert!(!exact.replay_equivalence_verified);
    }

    #[test]
    fn malformed_empty_count_overflow_and_wrong_selected_bytes_refused() {
        let a = fixture(2);
        let mut bad = a.clone();
        bad.partitions[0].sha256 = "b".repeat(64);
        assert!(compare(&a, &bad).is_err());
        populate(&mut bad.partitions[0], u64::MAX, 'b');
        populate(&mut bad.partitions[1], 1, 'b');
        assert!(compare(&a, &bad).is_err());
        let mut bytes = a.encode_selected_manifest().unwrap();
        bytes.push(b' ');
        let sha = a.selected_manifest_sha256().unwrap();
        assert!(compare_selected_manifests(&bytes, &sha, &bytes, &sha).is_err());
    }

    #[test]
    fn bounded_examples_do_not_truncate_counts() {
        let a = fixture(1_000);
        let mut b = a.clone();
        for p in &mut b.partitions {
            populate(p, 1, 'a');
        }
        let r = compare(&a, &b).unwrap();
        assert_eq!(r.partitions.changed(), 1_000);
        assert_eq!(r.partitions.empty_to_nonempty, 1_000);
        assert_eq!(r.change_examples.len(), MAX_CHANGE_EXAMPLES);
        assert_eq!(r.omitted_change_examples, 1_000 - MAX_CHANGE_EXAMPLES);
        assert_eq!(
            r.change_examples.last().unwrap().day,
            day() + TimeDelta::days(127)
        );
        assert_eq!(r, compare(&a, &b).unwrap());
    }
}
