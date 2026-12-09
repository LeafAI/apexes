//! Independent selection and native replay of the exact dataset artifacts
//! used by an accepted walk-forward receipt. A manifest commitment proves
//! consistency with independently retained observations, not source truth.
use std::collections::{BTreeMap, BTreeSet};

use apexes_backtest::historical_dataset::{DatasetManifest, OBSERVATION_SCHEMA};
use apexes_optimize::{
    constrained::TrainingWindow,
    walk_forward::{Period, Scenario, ValidationPlan, ValidationReceipt, Verdict},
};
use apexes_research::{ArtifactKind, ResearchStore};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use super::{PromotionError, invalid};

pub const MAX_DATASET_REVIEW_SELECTION_BYTES: usize = 256 * 1024;
const MAX_PERIODS: usize = 98;
const MAX_REVIEW_INPUT_BYTES: usize = 512 * 1024 * 1024;

fn digest(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

fn valid_digest(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(tag = "stage", rename_all = "snake_case", deny_unknown_fields)]
pub enum DatasetRole {
    FoldTraining { index: usize },
    FoldForward { index: usize },
    FinalTraining,
    Holdout,
    Regime { index: usize },
}

/// Every consuming period must be selected separately, even when a
/// training period reuses an earlier forward dataset. Cost stress uses
/// the exact holdout by construction and does not have a new data input.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SelectedDatasetPeriod {
    pub role: DatasetRole,
    pub dataset_id: String,
    pub window: TrainingWindow,
    pub content_sha256: String,
    /// Domain-separated canonical selected manifest digest from the
    /// independent historical dataset export, not a new self-sealed copy.
    pub manifest_sha256: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DatasetReviewSelection {
    pub schema_version: u32,
    pub validation_receipt: String,
    pub validation_plan: String,
    pub periods: Vec<SelectedDatasetPeriod>,
}

impl DatasetReviewSelection {
    pub fn validate(&self) -> Result<(), PromotionError> {
        if self.schema_version != 1
            || !valid_digest(&self.validation_receipt)
            || !valid_digest(&self.validation_plan)
            || self.periods.is_empty()
            || self.periods.len() > MAX_PERIODS
        {
            return Err(invalid("invalid dataset review selection"));
        }
        let mut roles = BTreeSet::new();
        let mut commitments = BTreeMap::new();
        for p in &self.periods {
            if !roles.insert(&p.role)
                || !valid_digest(&p.dataset_id)
                || !valid_digest(&p.content_sha256)
                || !valid_digest(&p.manifest_sha256)
                || p.window.start_ms >= p.window.end_ms
            {
                return Err(invalid("invalid or duplicated dataset review period"));
            }
            // The same artifact has one exact source commitment throughout
            // the campaign. Refuse a second identity under another role.
            let pair = (&p.content_sha256, &p.manifest_sha256);
            if commitments
                .insert(&p.dataset_id, pair)
                .is_some_and(|old| old != pair)
            {
                return Err(invalid("inconsistent commitments for reused dataset"));
            }
        }
        Ok(())
    }

    pub fn decode(bytes: &[u8], expected_sha256: &str) -> Result<Self, PromotionError> {
        if bytes.is_empty()
            || bytes.len() > MAX_DATASET_REVIEW_SELECTION_BYTES
            || !valid_digest(expected_sha256)
            || digest(bytes) != expected_sha256
        {
            return Err(invalid("dataset review selection digest or size mismatch"));
        }
        let selected: Self = serde_json::from_slice(bytes)?;
        selected.validate()?;
        Ok(selected)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct DatasetPeriodReview {
    pub role: DatasetRole,
    pub dataset_id: String,
    pub window: TrainingWindow,
    pub content_sha256: String,
    pub manifest_sha256: String,
    pub source_id: String,
    pub ordered_replay_sha256: String,
    pub event_count: u64,
    pub empty_partitions: usize,
    pub identity_policy_verified: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct DatasetReviewReport {
    pub schema_version: u32,
    pub kind: &'static str,
    pub selection_sha256: String,
    pub validation_receipt: String,
    pub validation_plan: String,
    pub periods: Vec<DatasetPeriodReview>,
    pub cost_scenario_indices: Vec<usize>,
    pub distinct_datasets: usize,
    pub all_selected_periods_verified: bool,
    pub upstream_completeness_verified: bool,
    pub external_source_authenticated: bool,
    pub holdout_blinding_verified: bool,
    pub historical_publication_time_authenticated: bool,
    pub validation_execution_replayed: bool,
    pub promotion_authorized: bool,
}

fn periods(plan: &ValidationPlan) -> (Vec<(DatasetRole, &Period)>, Vec<usize>) {
    let mut roles = Vec::new();
    for (index, fold) in plan.folds.iter().enumerate() {
        roles.push((DatasetRole::FoldTraining { index }, &fold.training));
        roles.push((DatasetRole::FoldForward { index }, &fold.forward));
    }
    roles.push((DatasetRole::FinalTraining, &plan.final_training));
    roles.push((DatasetRole::Holdout, &plan.holdout));
    let mut costs = Vec::new();
    for (index, scenario) in plan.scenarios.iter().enumerate() {
        match scenario {
            Scenario::Cost { .. } => costs.push(index),
            Scenario::Regime { period, .. } => roles.push((DatasetRole::Regime { index }, period)),
        }
    }
    (roles, costs)
}

fn verify_window(manifest: &DatasetManifest, window: TrainingWindow) -> Result<(), PromotionError> {
    // The observation manifests use UTC-day partitions. Require the
    // minimal day cover of the exact half-open millisecond period, never
    // silently qualify an arbitrary wider historical archive.
    let start = DateTime::<Utc>::from_timestamp_millis(window.start_ms)
        .ok_or_else(|| invalid("invalid period start"))?
        .date_naive();
    let last = window
        .end_ms
        .checked_sub(1)
        .and_then(DateTime::<Utc>::from_timestamp_millis)
        .ok_or_else(|| invalid("invalid period end"))?
        .date_naive();
    let end = last
        .succ_opt()
        .ok_or_else(|| invalid("invalid period day cover"))?;
    if manifest.schema_version != OBSERVATION_SCHEMA
        || manifest.definition.start_day != start
        || manifest.definition.end_day_exclusive != end
    {
        return Err(invalid(
            "selected manifest observation schema or day cover mismatch",
        ));
    }
    Ok(())
}

fn consume_budget(total: &mut usize, length: usize) -> Result<(), PromotionError> {
    *total = total
        .checked_add(length)
        .filter(|n| *n <= MAX_REVIEW_INPUT_BYTES)
        .ok_or_else(|| invalid("dataset review input budget exceeded"))?;
    Ok(())
}

/// Require an independently selected historical campaign to bind the
/// exact already verified release receipt and plan. Reject a different
/// campaign before loading any of its artifacts or manifests.
pub fn review_release_datasets(
    store: &ResearchStore,
    release: &super::VerifiedRelease,
    selection_bytes: &[u8],
    selection_sha256: &str,
    load_manifest: impl FnMut(&str) -> Result<Vec<u8>, PromotionError>,
) -> Result<DatasetReviewReport, PromotionError> {
    let selection = DatasetReviewSelection::decode(selection_bytes, selection_sha256)?;
    if selection.validation_receipt != release.binding().validation_receipt
        || selection.validation_plan != release.binding().validation_plan
    {
        return Err(invalid("dataset selection does not bind verified release"));
    }
    review_selected_datasets(store, selection_bytes, selection_sha256, load_manifest)
}

/// Validate the complete receipt/plan, match the independent role
/// inventory, and verify exact retained event bytes against each selected
/// canonical observation manifest. The loader receives only validated
/// lowercase manifest digests, never candidate-provided paths.
pub fn review_selected_datasets(
    store: &ResearchStore,
    selection_bytes: &[u8],
    selection_sha256: &str,
    mut load_manifest: impl FnMut(&str) -> Result<Vec<u8>, PromotionError>,
) -> Result<DatasetReviewReport, PromotionError> {
    let selection = DatasetReviewSelection::decode(selection_bytes, selection_sha256)?;
    let (receipt, plan) = ValidationReceipt::load(store, &selection.validation_receipt)?;
    if receipt.verdict != Verdict::Accepted || receipt.plan_id != selection.validation_plan {
        return Err(invalid(
            "selection does not bind an accepted validation plan",
        ));
    }
    let (expected, costs) = periods(&plan);
    let by_role: BTreeMap<_, _> = selection.periods.iter().map(|p| (&p.role, p)).collect();
    if by_role.len() != expected.len()
        || expected.iter().any(|(role, period)| {
            by_role
                .get(role)
                .is_none_or(|p| p.dataset_id != period.dataset || p.window != period.window)
        })
    {
        return Err(invalid(
            "selection must cover every exact validation period",
        ));
    }

    let mut bytes_read = 0;
    let mut distinct = BTreeSet::new();
    // A reused artifact may occur in multiple roles. Reuse its verified
    // result only for an identical window; another window must independently
    // prove its exact boundary and ordered replay.
    let mut cache: BTreeMap<(String, i64, i64), DatasetPeriodReview> = BTreeMap::new();
    let mut reviewed = Vec::with_capacity(expected.len());
    for (role, period) in expected {
        let selected = by_role[&role];
        let key = (
            period.dataset.clone(),
            period.window.start_ms,
            period.window.end_ms,
        );
        if let Some(prior) = cache.get(&key) {
            let mut copy = prior.clone();
            copy.role = role;
            reviewed.push(copy);
            continue;
        }
        let artifact = store.get(&period.dataset)?;
        consume_budget(&mut bytes_read, artifact.content().len())?;
        if artifact.kind() != ArtifactKind::Dataset
            || digest(artifact.content()) != selected.content_sha256
        {
            return Err(invalid("selected dataset content mismatch"));
        }
        let raw = load_manifest(&selected.manifest_sha256)?;
        consume_budget(&mut bytes_read, raw.len())?;
        let manifest = DatasetManifest::decode_selected_manifest(&raw, &selected.manifest_sha256)
            .map_err(|_| invalid("selected dataset manifest refused"))?;
        verify_window(&manifest, period.window)?;
        let events = period
            .window
            .decode(artifact.content())
            .map_err(|_| invalid("selected dataset window refused"))?;
        let verified = manifest
            .verify(&events)
            .map_err(|_| invalid("selected dataset partition or replay mismatch"))?;
        let row = DatasetPeriodReview {
            role,
            dataset_id: period.dataset.clone(),
            window: period.window,
            content_sha256: selected.content_sha256.clone(),
            manifest_sha256: selected.manifest_sha256.clone(),
            source_id: manifest.definition.source_id.clone(),
            ordered_replay_sha256: manifest.replay_sha256.clone(),
            event_count: verified.event_count,
            empty_partitions: verified.empty_partitions,
            identity_policy_verified: manifest.identity_policy.is_some(),
        };
        distinct.insert(period.dataset.clone());
        cache.insert(key, row.clone());
        reviewed.push(row);
    }
    Ok(DatasetReviewReport {
        schema_version: 1,
        kind: "selected_promotion_historical_dataset_review",
        selection_sha256: selection_sha256.into(),
        validation_receipt: selection.validation_receipt,
        validation_plan: selection.validation_plan,
        periods: reviewed,
        cost_scenario_indices: costs,
        distinct_datasets: distinct.len(),
        all_selected_periods_verified: true,
        upstream_completeness_verified: false,
        external_source_authenticated: false,
        holdout_blinding_verified: false,
        historical_publication_time_authenticated: false,
        validation_execution_replayed: false,
        promotion_authorized: false,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn selection() -> DatasetReviewSelection {
        DatasetReviewSelection {
            schema_version: 1,
            validation_receipt: "a".repeat(64),
            validation_plan: "b".repeat(64),
            periods: vec![SelectedDatasetPeriod {
                role: DatasetRole::Holdout,
                dataset_id: "c".repeat(64),
                window: TrainingWindow {
                    start_ms: 0,
                    end_ms: 1,
                },
                content_sha256: "d".repeat(64),
                manifest_sha256: "e".repeat(64),
            }],
        }
    }

    #[test]
    fn exact_selection_bytes_and_strict_schema() {
        let value = selection();
        let bytes = serde_json::to_vec(&value).unwrap();
        assert_eq!(
            DatasetReviewSelection::decode(&bytes, &digest(&bytes)).unwrap(),
            value
        );
        let mut changed = bytes.clone();
        changed.push(b' ');
        assert!(DatasetReviewSelection::decode(&changed, &digest(&bytes)).is_err());
        let bad = br#"{"schema_version":1,"schema_version":1}"#;
        assert!(DatasetReviewSelection::decode(bad, &digest(bad)).is_err());
        let mut object = serde_json::to_value(&value).unwrap();
        object["promotion_authorized"] = serde_json::json!(true);
        let raw = serde_json::to_vec(&object).unwrap();
        assert!(DatasetReviewSelection::decode(&raw, &digest(&raw)).is_err());
    }

    #[test]
    fn digest_names_never_admit_paths_or_uppercase() {
        for value in [
            "../manifest.json".into(),
            "A".repeat(64),
            "a".repeat(63),
            "g".repeat(64),
        ] {
            let mut s = selection();
            s.periods[0].manifest_sha256 = value;
            assert!(s.validate().is_err());
        }
    }

    #[test]
    fn maximum_review_input_budget_checked_without_overflow() {
        let mut total = 0;
        consume_budget(&mut total, MAX_REVIEW_INPUT_BYTES).unwrap();
        assert!(consume_budget(&mut total, 1).is_err());
        assert!(consume_budget(&mut total, usize::MAX).is_err());
        assert_eq!(total, MAX_REVIEW_INPUT_BYTES);
    }
}
