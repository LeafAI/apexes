//! Evidence-bound production release authorization. The legacy research
//! current-version pointer is deliberately not a deployment authority.

mod audit;
mod dataset_review;
mod evidence;
mod journal;
mod store;

pub use audit::{AuditReport, AuditSelection, MAX_AUDIT_WIRE_BYTES, PromotionAudit};
pub use dataset_review::{
    DatasetPeriodReview, DatasetReviewReport, DatasetReviewSelection, DatasetRole,
    MAX_DATASET_REVIEW_SELECTION_BYTES, SelectedDatasetPeriod, review_release_datasets,
    review_selected_datasets,
};
pub use evidence::{ReleaseBinding, VerifiedRelease};
pub use journal::{Approval, Decision, PromotionAction, PromotionSnapshot};
pub use store::{PromotionLease, PromotionStore};

#[derive(Debug, thiserror::Error)]
pub enum PromotionError {
    #[error("invalid promotion evidence: {0}")]
    Invalid(String),
    #[error(transparent)]
    Database(#[from] sqlx::Error),
    #[error(transparent)]
    Serialization(#[from] serde_json::Error),
    #[error(transparent)]
    Research(#[from] apexes_research::ResearchError),
}

fn invalid(reason: &str) -> PromotionError {
    PromotionError::Invalid(reason.into())
}

fn label(value: &str) -> bool {
    !value.is_empty() && value.len() <= 256 && !value.chars().any(char::is_control)
}

#[cfg(test)]
mod tests;
