//! Inspection of independently selected checkpoint samples, not a recovery chain.
//! Every selected envelope is verified using the existing canonical verifier.
use super::{
    CheckpointError, CheckpointReceipt, MAX_ENVELOPE_BYTES, StateCursor, verify_checkpoint,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use thiserror::Error;

pub const MAX_MANIFEST_BYTES: usize = 256 * 1024;
pub const MAX_CHECKPOINTS: usize = 128;
pub const MAX_SERIES_BYTES: usize = 64 * 1024 * 1024;

#[derive(Debug, Error, PartialEq, Eq)]
pub enum ReviewError {
    #[error("invalid selected manifest")]
    Manifest,
    #[error("manifest byte selection mismatch")]
    Selection,
    #[error("checkpoint series exceeds capacity")]
    Capacity,
    #[error("checkpoint identities differ")]
    Identity,
    #[error("checkpoint cursor ordering mismatch")]
    Cursor,
    #[error("selected checkpoint cannot be read")]
    Read,
    #[error("checkpoint envelope refused: {0}")]
    Envelope(#[from] CheckpointError),
    #[error("checkpoint receipt mismatch")]
    Receipt,
}

/// Paths are deliberately absent from the selected manifest. The CLI
/// derives each file name from the independently selected cursor ordinal.
#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SeriesSelection {
    pub schema_version: u32,
    pub checkpoints: Vec<CheckpointReceipt>,
}

fn valid_sha(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

fn sha(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

#[derive(Debug, PartialEq, Eq, Serialize)]
pub struct SelectedSample {
    pub cursor: StateCursor,
    pub envelope_sha256: String,
    pub encoded_bytes: usize,
}

/// Bounded descriptive output. No strategy payload or raw identity strings
/// are emitted. Identity equality is verified, not external authenticity.
#[derive(Debug, PartialEq, Eq, Serialize)]
pub struct SeriesReview {
    pub schema_version: u32,
    pub kind: &'static str,
    pub manifest_sha256: String,
    pub identity_sha256: String,
    pub samples: Vec<SelectedSample>,
    pub first_cursor: StateCursor,
    pub last_cursor: StateCursor,
    pub total_encoded_bytes: usize,
    pub equal_timestamp_transitions: usize,
    pub adjacent_ordinal_transitions: usize,
    pub skipped_ordinals_between_samples: u64,
    pub selected_envelopes_verified: bool,
    pub strategy_payload_restored: bool,
    pub observation_history_verified: bool,
    pub durable_publication_verified: bool,
    pub independent_source_provenance_verified: bool,
    pub recovery_authorized: bool,
    pub deployment_authorized: bool,
}

fn validate_selection(bytes: &[u8], selected_sha: &str) -> Result<SeriesSelection, ReviewError> {
    if bytes.is_empty() || bytes.len() > MAX_MANIFEST_BYTES {
        return Err(ReviewError::Capacity);
    }
    if !valid_sha(selected_sha) || sha(bytes) != selected_sha {
        return Err(ReviewError::Selection);
    }
    let selection: SeriesSelection =
        serde_json::from_slice(bytes).map_err(|_| ReviewError::Manifest)?;
    if selection.schema_version != 1 {
        return Err(ReviewError::Manifest);
    }
    if !(2..=MAX_CHECKPOINTS).contains(&selection.checkpoints.len()) {
        return Err(ReviewError::Capacity);
    }
    let identity = &selection.checkpoints[0].identity;
    for receipt in &selection.checkpoints {
        receipt.validate_metadata()?;
        if &receipt.identity != identity {
            return Err(ReviewError::Identity);
        }
    }
    for pair in selection.checkpoints.windows(2) {
        let a = pair[0].cursor;
        let b = pair[1].cursor;
        if a.ordinal >= b.ordinal || a.observed_at > b.observed_at {
            return Err(ReviewError::Cursor);
        }
    }
    Ok(selection)
}

/// Review an exact manifest selected independently of the candidate files.
/// The reader is invoked once per receipt in its selected order, with an
/// upper bound on the bytes still permitted. It must not allocate more
/// than that bound; returned data is checked again before verification.
/// No callback or restore hook is invoked.
pub fn review_series(
    manifest: &[u8],
    manifest_sha256: &str,
    mut read: impl FnMut(StateCursor, usize) -> Result<Vec<u8>, ReviewError>,
) -> Result<SeriesReview, ReviewError> {
    let selection = validate_selection(manifest, manifest_sha256)?;
    let receipts = selection.checkpoints;
    let first = &receipts[0];
    let last = receipts.last().expect("validated nonempty selection");
    let identity_sha256 =
        sha(&serde_json::to_vec(&first.identity).map_err(|_| ReviewError::Manifest)?);
    let mut result = SeriesReview {
        schema_version: 1,
        kind: "selected_checkpoint_series_review",
        manifest_sha256: manifest_sha256.to_owned(),
        identity_sha256,
        samples: Vec::with_capacity(receipts.len()),
        first_cursor: first.cursor,
        last_cursor: last.cursor,
        total_encoded_bytes: 0,
        equal_timestamp_transitions: 0,
        adjacent_ordinal_transitions: 0,
        skipped_ordinals_between_samples: 0,
        selected_envelopes_verified: true,
        strategy_payload_restored: false,
        observation_history_verified: false,
        durable_publication_verified: false,
        independent_source_provenance_verified: false,
        recovery_authorized: false,
        deployment_authorized: false,
    };
    for receipt in &receipts {
        let limit = MAX_ENVELOPE_BYTES.min(MAX_SERIES_BYTES - result.total_encoded_bytes);
        if limit == 0 {
            return Err(ReviewError::Capacity);
        }
        let bytes = read(receipt.cursor, limit)?;
        if bytes.is_empty() || bytes.len() > limit {
            return Err(ReviewError::Capacity);
        }
        if sha(&bytes) != receipt.envelope_sha256 {
            return Err(ReviewError::Receipt);
        }
        let verified = verify_checkpoint(&bytes, &receipt.identity, receipt.cursor)?;
        if &verified != receipt {
            return Err(ReviewError::Receipt);
        }
        result.total_encoded_bytes += bytes.len();
        result.samples.push(SelectedSample {
            cursor: receipt.cursor,
            envelope_sha256: verified.envelope_sha256,
            encoded_bytes: bytes.len(),
        });
    }
    // Gaps are descriptive only. A checkpoint series need not contain a
    // checkpoint for every observation, and even adjacent cursors do not
    // establish callback delivery or state continuity.
    for pair in receipts.windows(2) {
        let a = pair[0].cursor;
        let b = pair[1].cursor;
        let gap = b.ordinal - a.ordinal - 1;
        result.skipped_ordinals_between_samples = result
            .skipped_ordinals_between_samples
            .checked_add(gap)
            .ok_or(ReviewError::Capacity)?;
        result.adjacent_ordinal_transitions += usize::from(gap == 0);
        result.equal_timestamp_transitions += usize::from(a.observed_at == b.observed_at);
    }
    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::checkpoint::{Body, Envelope, StateIdentity, VERSION};
    use chrono::DateTime;
    use std::collections::BTreeMap;

    fn identity() -> StateIdentity {
        StateIdentity {
            strategy: "fixture-private-strategy".into(),
            revision: "fixture-revision".into(),
            config_sha256: "a".repeat(64),
            scope: "fixture-private-scope".into(),
            payload_version: 1,
        }
    }

    fn cursor(ordinal: u64, second: i64) -> StateCursor {
        StateCursor {
            ordinal,
            observed_at: DateTime::from_timestamp(second, 123).unwrap(),
        }
    }

    fn sample(
        identity: StateIdentity,
        cursor: StateCursor,
        payload: &str,
    ) -> (CheckpointReceipt, Vec<u8>) {
        let body = Body {
            version: VERSION,
            identity: identity.clone(),
            cursor,
            payload: payload.into(),
        };
        let sha256 = body.digest().unwrap();
        let raw = serde_json::to_vec(&Envelope { body, sha256 }).unwrap();
        let receipt = CheckpointReceipt {
            identity,
            cursor,
            envelope_sha256: sha(&raw),
        };
        (receipt, raw)
    }

    struct Fixture {
        selection: SeriesSelection,
        files: BTreeMap<u64, Vec<u8>>,
    }

    impl Fixture {
        fn new() -> Self {
            let mut result = Self {
                selection: SeriesSelection {
                    schema_version: 1,
                    checkpoints: vec![],
                },
                files: BTreeMap::new(),
            };
            for cursor in [cursor(1, 10), cursor(2, 10), cursor(7, 20)] {
                let (receipt, raw) = sample(identity(), cursor, "opaque-private-state");
                result.selection.checkpoints.push(receipt);
                result.files.insert(cursor.ordinal, raw);
            }
            result
        }

        fn manifest(&self) -> Vec<u8> {
            serde_json::to_vec_pretty(&self.selection).unwrap()
        }

        fn review(&self) -> Result<SeriesReview, ReviewError> {
            let manifest = self.manifest();
            review_series(&manifest, &sha(&manifest), |cursor, limit| {
                let raw = self.files.get(&cursor.ordinal).ok_or(ReviewError::Read)?;
                assert!(raw.len() <= limit);
                Ok(raw.clone())
            })
        }

        fn rejects_before_read(&self, expected: ReviewError) {
            let manifest = self.manifest();
            let error = review_series(&manifest, &sha(&manifest), |_, _| {
                panic!("invalid metadata must not read any candidate envelope")
            })
            .unwrap_err();
            assert_eq!(error, expected);
        }
    }

    #[test]
    fn exact_selected_samples_and_descriptive_gaps() {
        let fixture = Fixture::new();
        let review = fixture.review().unwrap();
        assert_eq!(review, fixture.review().unwrap());
        assert_eq!(review.manifest_sha256, sha(&fixture.manifest()));
        assert_eq!(review.first_cursor, cursor(1, 10));
        assert_eq!(review.last_cursor, cursor(7, 20));
        assert_eq!(review.equal_timestamp_transitions, 1);
        assert_eq!(review.adjacent_ordinal_transitions, 1);
        assert_eq!(review.skipped_ordinals_between_samples, 4);
        assert_eq!(
            review.total_encoded_bytes,
            fixture.files.values().map(Vec::len).sum::<usize>()
        );
        assert_eq!(review.samples.len(), 3);
        for (sample, receipt) in review.samples.iter().zip(&fixture.selection.checkpoints) {
            assert_eq!(sample.cursor, receipt.cursor);
            assert_eq!(sample.envelope_sha256, receipt.envelope_sha256);
            assert_eq!(
                sample.encoded_bytes,
                fixture.files[&sample.cursor.ordinal].len()
            );
        }
        let json = serde_json::to_value(&review).unwrap();
        assert_eq!(json["selected_envelopes_verified"], true);
        for key in [
            "strategy_payload_restored",
            "observation_history_verified",
            "durable_publication_verified",
            "independent_source_provenance_verified",
            "recovery_authorized",
            "deployment_authorized",
        ] {
            assert_eq!(json[key], false);
        }
        let raw = serde_json::to_string(&review).unwrap();
        for value in [
            "opaque-private-state",
            "fixture-private-strategy",
            "fixture-private-scope",
        ] {
            assert!(!raw.contains(value));
        }
    }

    #[test]
    fn selection_and_schema_errors_precede_candidate_reads() {
        let mut fixture = Fixture::new();
        let manifest = fixture.manifest();
        for selected in ["", "ABC", &"0".repeat(64), &"A".repeat(64)] {
            assert_eq!(
                review_series(&manifest, selected, |_, _| panic!("read")).unwrap_err(),
                ReviewError::Selection
            );
        }
        fixture.selection.schema_version = 2;
        fixture.rejects_before_read(ReviewError::Manifest);
        let malformed = b"{\"schema_version\":1,\"schema_version\":1,\"checkpoints\":[]}";
        assert_eq!(
            review_series(malformed, &sha(malformed), |_, _| panic!("read")).unwrap_err(),
            ReviewError::Manifest
        );
        let mut raw = fixture.manifest();
        raw.resize(MAX_MANIFEST_BYTES + 1, b' ');
        assert_eq!(
            review_series(&raw, &sha(&raw), |_, _| panic!("read")).unwrap_err(),
            ReviewError::Capacity
        );
    }

    #[test]
    fn sample_count_and_metadata_bounds() {
        let mut fixture = Fixture::new();
        fixture.selection.checkpoints.truncate(1);
        fixture.rejects_before_read(ReviewError::Capacity);
        let mut fixture = Fixture::new();
        let receipt = fixture.selection.checkpoints[0].clone();
        fixture
            .selection
            .checkpoints
            .resize(MAX_CHECKPOINTS + 1, receipt);
        fixture.rejects_before_read(ReviewError::Capacity);
        let mut fixture = Fixture::new();
        fixture.selection.checkpoints[0].cursor.ordinal = 0;
        fixture.rejects_before_read(ReviewError::Envelope(CheckpointError::Invalid));
        let mut fixture = Fixture::new();
        fixture.selection.checkpoints[0].envelope_sha256 = "bad".into();
        fixture.rejects_before_read(ReviewError::Envelope(CheckpointError::Invalid));
    }

    #[test]
    fn all_identity_fields_are_fixed() {
        for field in 0..5 {
            let mut fixture = Fixture::new();
            let identity = &mut fixture.selection.checkpoints[1].identity;
            match field {
                0 => identity.strategy.push('x'),
                1 => identity.revision.push('x'),
                2 => identity.config_sha256 = "b".repeat(64),
                3 => identity.scope.push('x'),
                4 => identity.payload_version += 1,
                _ => unreachable!(),
            }
            fixture.rejects_before_read(ReviewError::Identity);
        }
    }

    #[test]
    fn duplicate_regressing_ordinals_and_timestamps_refused() {
        for changed in [cursor(1, 10), cursor(0, 10), cursor(2, 9), cursor(9, 10)] {
            let mut fixture = Fixture::new();
            fixture.selection.checkpoints[1].cursor = changed;
            let expected = if changed.ordinal == 0 {
                ReviewError::Envelope(CheckpointError::Invalid)
            } else {
                ReviewError::Cursor
            };
            fixture.rejects_before_read(expected);
        }
    }

    #[test]
    fn wrong_bytes_and_missing_sample_fail_without_receipt() {
        let mut fixture = Fixture::new();
        fixture.files.get_mut(&2).unwrap().push(b' ');
        assert_eq!(fixture.review().unwrap_err(), ReviewError::Receipt);
        fixture.files.remove(&2);
        assert_eq!(fixture.review().unwrap_err(), ReviewError::Read);
    }

    #[test]
    fn reselected_bytes_still_require_canonical_envelope_and_correct_cursor() {
        let mut fixture = Fixture::new();
        let bytes = fixture.files.get_mut(&2).unwrap();
        bytes.push(b' ');
        fixture.selection.checkpoints[1].envelope_sha256 = sha(bytes);
        assert_eq!(
            fixture.review().unwrap_err(),
            ReviewError::Envelope(CheckpointError::Invalid)
        );
        let mut fixture = Fixture::new();
        let (_, wrong) = sample(identity(), cursor(3, 10), "changed");
        fixture.selection.checkpoints[1].envelope_sha256 = sha(&wrong);
        fixture.files.insert(2, wrong);
        assert_eq!(
            fixture.review().unwrap_err(),
            ReviewError::Envelope(CheckpointError::Cursor)
        );
    }

    #[test]
    fn read_budget_and_order_enforced() {
        let fixture = Fixture::new();
        let manifest = fixture.manifest();
        let mut calls = Vec::new();
        let result = review_series(&manifest, &sha(&manifest), |cursor, limit| {
            calls.push(cursor.ordinal);
            if cursor.ordinal == 2 {
                return Ok(vec![b'x'; limit + 1]);
            }
            Ok(fixture.files[&cursor.ordinal].clone())
        });
        assert_eq!(result.unwrap_err(), ReviewError::Capacity);
        assert_eq!(calls, [1, 2]);
    }

    #[test]
    fn largest_ordinal_gap_is_checked_without_expanding_history() {
        let mut fixture = Fixture::new();
        fixture.selection.checkpoints.truncate(1);
        let (receipt, bytes) = sample(identity(), cursor(u64::MAX, 10), "opaque");
        fixture.selection.checkpoints.push(receipt);
        fixture.files.insert(u64::MAX, bytes);
        let result = fixture.review().unwrap();
        assert_eq!(result.skipped_ordinals_between_samples, u64::MAX - 2);
        assert_eq!(result.equal_timestamp_transitions, 1);
    }
}
