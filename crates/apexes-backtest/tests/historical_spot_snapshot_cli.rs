//! End-to-end native executable verification of independently retained bytes.
use std::{fs, path::PathBuf, process::Command};

const PIN: &str = "8f16508fc37b70a3cacf2c72528b7761ccfea9bd90bef8676025cc71ff6e9dac";

fn fixture(name: &str) -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../docs/evidence/f0403-wayback-btcusdt-20230129")
        .join(name)
}

fn invoke(pin: &str, cdx: PathBuf, body: PathBuf) -> std::process::Output {
    Command::new(env!("CARGO_BIN_EXE_verify-historical-spot-snapshot"))
        .arg(fixture("selection.json"))
        .arg(pin)
        .arg(cdx)
        .arg(body)
        .output()
        .unwrap()
}

#[test]
fn actual_archive_native_cli_is_deterministic_and_reproduces_retained_receipt() {
    let first = invoke(PIN, fixture("cdx.json"), fixture("exchange-info.json"));
    assert!(first.status.success(), "{:?}", first.stderr);
    assert!(first.stderr.is_empty());
    let second = invoke(PIN, fixture("cdx.json"), fixture("exchange-info.json"));
    assert_eq!(first.stdout, second.stdout);
    let value: serde_json::Value = serde_json::from_slice(&first.stdout).unwrap();
    assert_eq!(value["selected_rule"]["symbol"], "BTCUSDT");
    assert_eq!(value["archive_record_matches_payload"], true);
    assert_eq!(value["selected_modeled_rules_match"], true);
    assert_eq!(value["effective_interval_continuity_verified"], false);
    assert_eq!(value["replay_authorized"], false);
    assert_eq!(value["trading_authorization"], false);
    assert_eq!(
        first.stdout,
        fs::read(fixture("native-review.json")).unwrap()
    );
}

#[test]
fn wrong_pin_changed_archive_or_missing_file_refuses_without_receipt() {
    let root = std::env::temp_dir().join(format!("apexes-archive-cli-{}", uuid::Uuid::new_v4()));
    fs::create_dir(&root).unwrap();
    let mut cdx = fs::read(fixture("cdx.json")).unwrap();
    cdx.push(b' ');
    let changed_index = root.join("cdx.json");
    fs::write(&changed_index, cdx).unwrap();
    let mut body = fs::read(fixture("exchange-info.json")).unwrap();
    body.truncate(body.len() - 1);
    let changed_body = root.join("response.json");
    fs::write(&changed_body, body).unwrap();
    for (pin, index, payload) in [
        ("bad", fixture("cdx.json"), fixture("exchange-info.json")),
        (PIN, changed_index, fixture("exchange-info.json")),
        (PIN, fixture("cdx.json"), changed_body),
        (
            PIN,
            root.join("missing.json"),
            fixture("exchange-info.json"),
        ),
    ] {
        let result = invoke(pin, index, payload);
        assert_eq!(result.status.code(), Some(1));
        assert!(result.stdout.is_empty());
        assert_eq!(result.stderr, b"Historical Spot snapshot review refused\n");
    }
    fs::remove_dir_all(root).unwrap();
}
