//! Shared promotion admission check. The independent selection must match
//! the very receipt/plan already accepted by the runtime release verifier.
use crate::{
    evidence_input::read_bounded_regular,
    launch_config::{PromotionDatasetSelection, PromotionRuntimeConfig},
};
use apexes_backtest::historical_dataset::DatasetManifest;
use apexes_core::binance_network::BinanceNetwork;
use apexes_research::ResearchStore;
use apexes_strategy_registry::promotion::{
    DatasetReviewSelection, MAX_DATASET_REVIEW_SELECTION_BYTES, PromotionError, ReleaseBinding,
    VerifiedRelease, review_release_datasets,
};
use std::path::Path;

fn invalid(message: &'static str) -> PromotionError {
    PromotionError::Invalid(message.into())
}

fn read_selection(
    selected: &PromotionDatasetSelection,
    release: &ReleaseBinding,
) -> Result<Vec<u8>, PromotionError> {
    selected
        .validate()
        .map_err(|_| invalid("invalid dataset selection"))?;
    let bytes = read_bounded_regular(&selected.selection_path, MAX_DATASET_REVIEW_SELECTION_BYTES)
        .map_err(|_| invalid("independent dataset selection unavailable"))?;
    let selection = DatasetReviewSelection::decode(&bytes, &selected.selection_sha256)?;
    if selection.validation_receipt != release.validation_receipt
        || selection.validation_plan != release.validation_plan
    {
        return Err(invalid(
            "independent dataset selection belongs to another release receipt or plan",
        ));
    }
    Ok(bytes)
}

fn read_manifest(directory: &Path, sha: &str) -> Result<Vec<u8>, PromotionError> {
    // The review loader only supplies validated lowercase digest keys.
    if sha.len() != 64
        || !sha
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    {
        return Err(invalid("invalid manifest digest"));
    }
    read_bounded_regular(
        &directory.join(format!("{sha}.json")),
        DatasetManifest::MAX_SELECTED_MANIFEST_BYTES,
    )
    .map_err(|_| invalid("independent dataset manifest unavailable"))
}

/// Invoke from both operator admission and engine live startup before
/// acquiring a runtime lease or granting trading authority. Never accept
/// a serialized success report as a substitute for replaying the check.
pub fn verify_release_dataset_selection(
    network: BinanceNetwork,
    promotion: &PromotionRuntimeConfig,
    research: &ResearchStore,
    verified: &VerifiedRelease,
) -> Result<(), PromotionError> {
    promotion
        .require_dataset_selection(network)
        .map_err(|_| invalid("independent dataset selection required or invalid"))?;
    let Some(selected) = &promotion.dataset_selection else {
        return Ok(());
    };
    let bytes = read_selection(selected, verified.binding())?;
    if !std::fs::symlink_metadata(&selected.manifest_directory).is_ok_and(|m| m.is_dir()) {
        return Err(invalid("independent manifest directory unavailable"));
    }
    let report = review_release_datasets(
        research,
        verified,
        &bytes,
        &selected.selection_sha256,
        |sha| read_manifest(&selected.manifest_directory, sha),
    )?;
    if !report.all_selected_periods_verified
        || report.validation_receipt != verified.binding().validation_receipt
        || report.validation_plan != verified.binding().validation_plan
    {
        return Err(invalid(
            "independent dataset review does not match verified release",
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests;
