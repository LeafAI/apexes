use super::*;
use apexes_strategy_registry::promotion::{DatasetRole, SelectedDatasetPeriod};
use sha2::{Digest, Sha256};
use std::{collections::BTreeMap, path::PathBuf};

fn binding() -> ReleaseBinding {
    ReleaseBinding {
        strategy: "fixture".into(),
        version: 1,
        source_hash: "a".repeat(64),
        parameters: BTreeMap::new(),
        strategy_artifact: "b".repeat(64),
        configuration_artifact: "c".repeat(64),
        validation_plan: "d".repeat(64),
        validation_receipt: "e".repeat(64),
        frozen_selection: "f".repeat(64),
        holdout_dataset: "1".repeat(64),
        runtime: "fixture-v1".into(),
    }
}

fn selected() -> DatasetReviewSelection {
    let binding = binding();
    DatasetReviewSelection {
        schema_version: 1,
        validation_receipt: binding.validation_receipt,
        validation_plan: binding.validation_plan,
        periods: vec![SelectedDatasetPeriod {
            role: DatasetRole::Holdout,
            dataset_id: "1".repeat(64),
            window: serde_json::from_value(serde_json::json!({"start_ms":1,"end_ms":2})).unwrap(),
            content_sha256: "2".repeat(64),
            manifest_sha256: "3".repeat(64),
        }],
    }
}

fn pin(raw: &[u8]) -> String {
    format!("{:x}", Sha256::digest(raw))
}

fn file_selection(root: &Path, raw: &[u8]) -> PromotionDatasetSelection {
    let path = root.join("selection.json");
    std::fs::write(&path, raw).unwrap();
    PromotionDatasetSelection {
        selection_path: path,
        selection_sha256: pin(raw),
        manifest_directory: root.join("manifests"),
    }
}

fn runtime() -> PromotionRuntimeConfig {
    PromotionRuntimeConfig {
        clickhouse_url: "http://registry.invalid".into(),
        research_store_path: PathBuf::from("/trusted/research"),
        strategy_name: "fixture".into(),
        version: 1,
        validation_receipt_id: "e".repeat(64),
        catalog_selection: None,
        exchange_account_sha256: None,
        dataset_selection: None,
    }
}

#[test]
fn mainnet_admission_requires_selection_but_configuration_preparation_can_precede_receipt() {
    let mut runtime = runtime();
    assert!(runtime.validate().is_ok());
    assert!(
        runtime
            .require_dataset_selection(BinanceNetwork::Testnet)
            .is_ok()
    );
    assert!(
        runtime
            .require_dataset_selection(BinanceNetwork::Mainnet)
            .is_err()
    );
    let root = tempfile::tempdir().unwrap();
    let selection = file_selection(root.path(), &serde_json::to_vec(&selected()).unwrap());
    runtime.dataset_selection = Some(selection.clone());
    assert!(runtime.validate().is_ok());
    assert!(
        runtime
            .require_dataset_selection(BinanceNetwork::Mainnet)
            .is_ok()
    );
    for malformed in ["", "abc", &"A".repeat(64), &"/".repeat(64)] {
        runtime.dataset_selection.as_mut().unwrap().selection_sha256 = malformed.into();
        assert!(
            runtime
                .require_dataset_selection(BinanceNetwork::Mainnet)
                .is_err()
        );
        assert!(
            runtime
                .require_dataset_selection(BinanceNetwork::Testnet)
                .is_err()
        );
    }
    runtime.dataset_selection = Some(selection);
    runtime
        .dataset_selection
        .as_mut()
        .unwrap()
        .manifest_directory
        .clear();
    assert!(
        runtime
            .require_dataset_selection(BinanceNetwork::Mainnet)
            .is_err()
    );
}

#[test]
fn selected_bytes_must_bind_exact_accepted_receipt_and_plan_before_manifest_reads() {
    let root = tempfile::tempdir().unwrap();
    let mut selected = selected();
    let raw = serde_json::to_vec(&selected).unwrap();
    let file = file_selection(root.path(), &raw);
    assert_eq!(read_selection(&file, &binding()).unwrap(), raw);
    let mut wrong_pin = file.clone();
    wrong_pin.selection_sha256 = "0".repeat(64);
    assert!(read_selection(&wrong_pin, &binding()).is_err());
    selected.validation_receipt = "0".repeat(64);
    let other = file_selection(root.path(), &serde_json::to_vec(&selected).unwrap());
    assert!(read_selection(&other, &binding()).is_err());
    selected.validation_receipt = binding().validation_receipt;
    selected.validation_plan = "0".repeat(64);
    let other = file_selection(root.path(), &serde_json::to_vec(&selected).unwrap());
    assert!(read_selection(&other, &binding()).is_err());
}

#[test]
fn selected_manifest_paths_are_digest_derived_and_refuse_links_and_nonregular_files() {
    let root = tempfile::tempdir().unwrap();
    let sha = "3".repeat(64);
    let path = root.path().join(format!("{sha}.json"));
    std::fs::write(&path, b"selected").unwrap();
    assert_eq!(read_manifest(root.path(), &sha).unwrap(), b"selected");
    assert!(read_manifest(root.path(), "../other").is_err());
    assert!(read_manifest(root.path(), &"0".repeat(64)).is_err());
    std::fs::remove_file(&path).unwrap();
    std::fs::create_dir(&path).unwrap();
    assert!(read_manifest(root.path(), &sha).is_err());
    std::fs::remove_dir(&path).unwrap();
    let other = root.path().join("outside.json");
    std::fs::write(&other, b"selected").unwrap();
    std::os::unix::fs::symlink(other, &path).unwrap();
    assert!(read_manifest(root.path(), &sha).is_err());
}

#[test]
fn selection_path_must_be_bounded_and_not_a_symlink() {
    let root = tempfile::tempdir().unwrap();
    let raw = serde_json::to_vec(&selected()).unwrap();
    let file = file_selection(root.path(), &raw);
    let other = root.path().join("outside.json");
    std::fs::rename(&file.selection_path, &other).unwrap();
    std::os::unix::fs::symlink(&other, &file.selection_path).unwrap();
    assert!(read_selection(&file, &binding()).is_err());
    std::fs::remove_file(&file.selection_path).unwrap();
    std::fs::write(
        &file.selection_path,
        vec![0; MAX_DATASET_REVIEW_SELECTION_BYTES + 1],
    )
    .unwrap();
    assert!(read_selection(&file, &binding()).is_err());
}
