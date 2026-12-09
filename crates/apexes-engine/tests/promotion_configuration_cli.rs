//! Actual CLI round trip against independently constructed catalog receipt.
use apexes_engine::account_catalog::AccountConfig;
use apexes_engine::launch_config::LaunchConfig;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    fs,
    path::PathBuf,
    process::{Command, Output},
};
use uuid::Uuid;

struct Scratch(PathBuf);
impl Scratch {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!("apx-promotion-config-{}", Uuid::new_v4()));
        fs::create_dir(&path).unwrap();
        Self(path)
    }
}
impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn fixture(account: Uuid, alias: &str) -> Value {
    let mut launch: Value =
        serde_json::from_str(include_str!("../../../deploy/launch-config.example.json")).unwrap();
    let live = &mut launch["mode"]["Live"];
    live["network"] = json!("mainnet");
    live["credentials_ref"] = json!(alias);
    live["ems_postgres_url"] = json!("postgres://private:never-print@unavailable.invalid/db");
    let account_config: AccountConfig = serde_json::from_value(json!({
        "symbols": ["BTCUSDT"],
        "risk_limits": live["risk_limits"],
        "stale_data_timeout_secs": live["stale_data_timeout_secs"],
    }))
    .unwrap();
    let payload = serde_json::to_string(&account_config).unwrap();
    let mut hash = Sha256::new();
    hash.update(b"apexes-account-config-v1");
    hash.update(account.as_bytes());
    hash.update(1_i64.to_be_bytes());
    for field in ["mainnet", alias, payload.as_str()] {
        hash.update((field.len() as u64).to_be_bytes());
        hash.update(field.as_bytes());
    }
    let pin = format!("{:x}", hash.finalize());
    let identity = json!({"account_id": account, "network":"mainnet","credentials_ref":alias});
    let receipt = json!({"account_id":account,"revision":1,"sha256":pin});
    launch["promotion"] = json!({
        "clickhouse_url":"https://unavailable.invalid",
        "research_store_path":"/unavailable/research",
        "strategy_name":"alpha",
        "version":1,
        "validation_receipt_id":"selected-receipt",
        "catalog_selection":{
            "selection":{"identity":identity,"receipts":[receipt]},
            "selected_receipt":receipt,
            "evidence":{"schema_version":1,"identity":identity,"rows":[[1,payload,pin]]}
        }
    });
    launch
}

fn run(root: &Scratch, launch: &Value, pin: Option<&str>) -> Output {
    let path = root.0.join("launch.json");
    fs::write(&path, serde_json::to_vec(launch).unwrap()).unwrap();
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_apexes-promotion-configuration"));
    cmd.arg("--launch").arg(path).env_clear();
    if let Some(pin) = pin {
        cmd.arg("--expected-sha256").arg(pin);
    }
    cmd.output().unwrap()
}

#[test]
fn cli_exports_exact_account_bound_bytes_without_services_or_secrets() {
    let root = Scratch::new();
    let selected = fixture(Uuid::from_u128(42), "fixture-main");
    let typed: LaunchConfig = serde_json::from_value(selected.clone()).unwrap();
    let expected = typed.promotion_configuration_bytes().unwrap();
    let result = run(&root, &selected, None);
    assert!(result.status.success(), "{:?}", result.stderr);
    assert_eq!(result.stdout, expected);
    assert!(result.stderr.is_empty());
    let text = std::str::from_utf8(&result.stdout).unwrap();
    for value in [
        "never-print",
        "unavailable.invalid",
        "fixture-main",
        "selected-receipt",
    ] {
        assert!(!text.contains(value), "{value}");
    }
    assert_eq!(
        serde_json::from_slice::<Value>(&result.stdout).unwrap()["account_scope"]["account_id"],
        json!(Uuid::from_u128(42))
    );
    let pin = format!("{:x}", Sha256::digest(&expected));
    let verified = run(&root, &selected, Some(&pin));
    assert!(verified.status.success());
    assert_eq!(verified.stdout, expected);
    let changed = fixture(Uuid::from_u128(43), "fixture-main");
    let refused = run(&root, &changed, Some(&pin));
    assert!(!refused.status.success());
    assert!(refused.stdout.is_empty());
}

#[test]
fn cli_refuses_nonmainnet_mismatched_catalog_and_bad_pins_without_output() {
    let root = Scratch::new();
    let valid = fixture(Uuid::from_u128(42), "fixture-main");
    let mut testnet = valid.clone();
    testnet["mode"]["Live"]["network"] = json!("testnet");
    testnet["promotion"] = Value::Null;
    let mut missing = valid.clone();
    missing["promotion"]["catalog_selection"] = Value::Null;
    let mut mismatch = valid.clone();
    mismatch["mode"]["Live"]["credentials_ref"] = json!("different-alias");
    for launch in [&testnet, &missing, &mismatch] {
        let result = run(&root, launch, None);
        assert!(!result.status.success());
        assert!(result.stdout.is_empty());
    }
    for pin in ["0".repeat(64), "A".repeat(64), "../invalid".into()] {
        let result = run(&root, &valid, Some(&pin));
        assert!(!result.status.success());
        assert!(result.stdout.is_empty());
    }
}
