//! Actual CLI verification using checkpoint capture from a synthetic strategy.
use apexes_core::MarketEvent;
use apexes_strategy::{
    OrderIntent, Strategy, StrategyContext,
    checkpoint::{self, StateCursor, StateIdentity, series_review::SeriesSelection},
};
use chrono::DateTime;
use sha2::{Digest, Sha256};
use std::{
    fs,
    path::PathBuf,
    process::{Command, Output},
};
use uuid::Uuid;

struct Counter(u64);

impl Strategy for Counter {
    fn on_market_event(&mut self, _: &MarketEvent, _: &StrategyContext) -> Vec<OrderIntent> {
        Vec::new()
    }

    fn checkpoint_schema_version(&self) -> Option<u32> {
        Some(1)
    }

    fn checkpoint_payload(&self) -> Result<String, checkpoint::CheckpointError> {
        Ok(self.0.to_string())
    }
}

fn sha(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

struct Fixture {
    directory: PathBuf,
    manifest: Vec<u8>,
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.directory);
    }
}

impl Fixture {
    fn new() -> Self {
        let directory =
            std::env::temp_dir().join(format!("checkpoint-series-review-{}", Uuid::new_v4()));
        fs::create_dir(&directory).unwrap();
        let identity = StateIdentity {
            strategy: "private-counter".into(),
            revision: "fixture".into(),
            config_sha256: "c".repeat(64),
            scope: "fixture-account".into(),
            payload_version: 1,
        };
        let mut checkpoints = Vec::new();
        for ordinal in [1, 2, 5] {
            let cursor = StateCursor {
                ordinal,
                observed_at: DateTime::from_timestamp(100 + ordinal as i64, 0).unwrap(),
            };
            let bytes = checkpoint::capture(&Counter(ordinal), identity.clone(), cursor).unwrap();
            let receipt = checkpoint::verify_checkpoint(&bytes, &identity, cursor).unwrap();
            fs::write(directory.join(format!("checkpoint-{ordinal}.json")), bytes).unwrap();
            checkpoints.push(receipt);
        }
        let manifest = serde_json::to_vec_pretty(&SeriesSelection {
            schema_version: 1,
            checkpoints,
        })
        .unwrap();
        fs::write(directory.join("selection.json"), &manifest).unwrap();
        Self {
            directory,
            manifest,
        }
    }

    fn run(&self, digest: &str) -> Output {
        Command::new(env!("CARGO_BIN_EXE_review-checkpoint-series"))
            .arg(self.directory.join("selection.json"))
            .arg(digest)
            .arg(&self.directory)
            .output()
            .unwrap()
    }

    fn selected(&self) -> Output {
        self.run(&sha(&self.manifest))
    }
}

fn refused(output: Output) {
    assert!(!output.status.success());
    assert!(output.stdout.is_empty());
    assert_eq!(
        String::from_utf8_lossy(&output.stderr).trim(),
        "Checkpoint series review refused"
    );
}

#[test]
fn actual_capture_and_cli_roundtrip_are_deterministic() {
    let fixture = Fixture::new();
    let result = fixture.selected();
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    let receipt: serde_json::Value = serde_json::from_slice(&result.stdout).unwrap();
    assert_eq!(receipt["manifest_sha256"], sha(&fixture.manifest));
    assert_eq!(receipt["samples"].as_array().unwrap().len(), 3);
    assert_eq!(receipt["first_cursor"]["ordinal"], 1);
    assert_eq!(receipt["last_cursor"]["ordinal"], 5);
    assert_eq!(receipt["skipped_ordinals_between_samples"], 2);
    assert_eq!(receipt["adjacent_ordinal_transitions"], 1);
    assert_eq!(receipt["strategy_payload_restored"], false);
    assert_eq!(receipt["recovery_authorized"], false);
    let second = fixture.selected();
    assert!(second.status.success());
    assert_eq!(second.stdout, result.stdout);
    refused(fixture.run(&"0".repeat(64)));
}

#[test]
fn substitution_missing_and_nonregular_inputs_fail_closed() {
    let fixture = Fixture::new();
    let path = fixture.directory.join("checkpoint-2.json");
    let original = fs::read(&path).unwrap();
    fs::copy(fixture.directory.join("checkpoint-1.json"), &path).unwrap();
    refused(fixture.selected());
    fs::remove_file(&path).unwrap();
    refused(fixture.selected());
    fs::create_dir(&path).unwrap();
    refused(fixture.selected());
    fs::remove_dir(&path).unwrap();
    fs::write(&path, original).unwrap();
    assert!(fixture.selected().status.success());
    #[cfg(unix)]
    {
        let other = fixture.directory.join("other.json");
        fs::rename(&path, &other).unwrap();
        std::os::unix::fs::symlink(&other, &path).unwrap();
        refused(fixture.selected());
    }
}

#[test]
fn manifest_reselection_does_not_allow_unknown_path_fields() {
    let fixture = Fixture::new();
    let mut manifest: serde_json::Value = serde_json::from_slice(&fixture.manifest).unwrap();
    manifest["checkpoints"][0]["path"] = serde_json::json!("other.json");
    let changed = serde_json::to_vec(&manifest).unwrap();
    fs::write(fixture.directory.join("selection.json"), &changed).unwrap();
    refused(fixture.run(&sha(&changed)));
}
