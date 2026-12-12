//! Offline black-box qualification of the real Futures demo operator.
//! Every subprocess starts with a cleared environment. Credentials are
//! fictional, and any configured database points to a numeric loopback
//! sentinel that must not receive a connection. No exchange operation
//! or successful ownership claim is part of this suite.

use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    fs::{self, File},
    io::ErrorKind,
    net::TcpListener,
    path::PathBuf,
    process::{Command, ExitStatus, Stdio},
    thread,
    time::{Duration, Instant},
};

const PRODUCT: &str = "binance-usdm-demo";
const RUNTIME: &str = "APEXES_FUTURES_DEMO_DATABASE_URL";
const MIGRATION: &str = "APEXES_FUTURES_DEMO_MIGRATION_DATABASE_URL";
const KEY: &str = "APEXES_FUTURES_DEMO_API_KEY";
const SECRET: &str = "APEXES_FUTURES_DEMO_API_SECRET";
const RELAY: &str = "APEXES_FUTURES_DEMO_RELAY_TOKEN";
const FAKE_KEY: &str = "SyntheticDemoCredentialNeverReal";
const FAKE_SECRET: &str = "SyntheticDemoSecretNeverReal";
const FAKE_RELAY: &str = "SyntheticRelayTokenNeverReal0123456789";
const SOURCE: &str = "function on_market_event(event, ctx) { return []; }";
const TIMEOUT: Duration = Duration::from_secs(25);

fn sha(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

struct Fixture {
    directory: tempfile::TempDir,
    config: PathBuf,
    source: PathBuf,
    listener: TcpListener,
    raw: Value,
}

struct ResultOutput {
    status: ExitStatus,
    stdout: String,
    stderr: String,
}

impl Fixture {
    fn new() -> Self {
        let directory = tempfile::tempdir().unwrap();
        let source = directory.path().join("source with spaces.drift");
        let config = directory.path().join("demo plan.json");
        fs::write(&source, SOURCE).unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let raw = json!({
            "product": PRODUCT,
            "strategy_path": source.file_name().unwrap().to_str().unwrap(),
            "source_sha256": sha(SOURCE.as_bytes()),
            "parameters": {"period":"2.00","size":"0.010"},
            "symbol":"BTCUSDT",
            "leverage":2,
            "margin_mode":"isolated",
            "minimum_available_usdt":"100.00",
            "max_order_notional_usdt":"50.00",
            "max_position_notional_usdt":"100.00",
            "fee_reserve_rate":"0.010",
            "credential_sha256":"a".repeat(64),
            "migration_database_sha256":"b".repeat(64),
            "runtime_database_sha256":"c".repeat(64)
        });
        let this = Self {
            directory,
            config,
            source,
            listener,
            raw,
        };
        this.write(&this.raw);
        this
    }

    fn write(&self, value: &Value) {
        fs::write(&self.config, serde_json::to_vec(value).unwrap()).unwrap();
    }

    fn database(&self) -> String {
        format!(
            "postgresql://fixture:synthetic_password@{}/unreachable_fixture",
            self.listener.local_addr().unwrap()
        )
    }

    fn assert_no_connection(&self) {
        match self.listener.accept() {
            Err(error) if error.kind() == ErrorKind::WouldBlock => {}
            other => panic!("unexpected database/relay connection: {other:?}"),
        }
    }

    fn invoke(&self, args: &[String], environment: &[(&str, &str)]) -> ResultOutput {
        // File-backed capture cannot deadlock if a regressing process fills
        // a pipe. Each child is explicitly killed and reaped at the deadline.
        let stdout = tempfile::NamedTempFile::new_in(self.directory.path()).unwrap();
        let stderr = tempfile::NamedTempFile::new_in(self.directory.path()).unwrap();
        let mut command = Command::new(env!("CARGO_BIN_EXE_futures-demo-operator"));
        command
            .args(args)
            .current_dir(self.directory.path())
            .env_clear()
            .env("HOME", self.directory.path())
            .env("RUST_BACKTRACE", "0")
            .envs(environment.iter().copied())
            .stdin(Stdio::null())
            .stdout(Stdio::from(File::create(stdout.path()).unwrap()))
            .stderr(Stdio::from(File::create(stderr.path()).unwrap()));
        let mut child = command.spawn().unwrap();
        let deadline = Instant::now() + TIMEOUT;
        let status = loop {
            if let Some(status) = child.try_wait().unwrap() {
                break status;
            }
            if Instant::now() >= deadline {
                let _ = child.kill();
                let _ = child.wait();
                panic!("operator failed to exit before offline deadline");
            }
            thread::sleep(Duration::from_millis(10));
        };
        let result = ResultOutput {
            status,
            stdout: fs::read_to_string(stdout.path()).unwrap(),
            stderr: fs::read_to_string(stderr.path()).unwrap(),
        };
        for token in [FAKE_KEY, FAKE_SECRET, FAKE_RELAY, "synthetic_password"] {
            assert!(
                !result.stdout.contains(token),
                "stdout exposed fixture credential"
            );
            assert!(
                !result.stderr.contains(token),
                "stderr exposed fixture credential"
            );
        }
        self.assert_no_connection();
        result
    }

    fn action(&self, action: &str) -> Vec<String> {
        vec![
            action.into(),
            self.config.file_name().unwrap().to_str().unwrap().into(),
        ]
    }

    fn plan(&self) -> Value {
        let result = self.invoke(&self.action("plan"), &[]);
        assert!(result.status.success(), "{}", result.stderr);
        assert!(result.stderr.is_empty(), "{}", result.stderr);
        let value: Value = serde_json::from_str(&result.stdout).unwrap();
        assert_eq!(
            result.stdout,
            format!("{}\n", serde_json::to_string_pretty(&value).unwrap())
        );
        value
    }

    fn confirmed(&self, action: &str, plan: &Value) -> Vec<String> {
        let mut args = self.action(action);
        let bytes = format!("{}\n", serde_json::to_string_pretty(plan).unwrap());
        let plan_digest = sha(bytes.as_bytes());
        args.extend(
            [
                "--confirm-product",
                PRODUCT,
                "--confirm-owner-sha256",
                plan["owner_sha256"].as_str().unwrap(),
                "--confirm-runtime-db-sha256",
                plan["runtime_database_sha256"].as_str().unwrap(),
                "--confirm-plan-sha256",
                &plan_digest,
            ]
            .into_iter()
            .map(str::to_owned),
        );
        if action == "provision" {
            args.extend([
                "--confirm-migration-db-sha256".into(),
                plan["migration_database_sha256"].as_str().unwrap().into(),
            ]);
        }
        args
    }

    fn execute(&self, plan: &Value) -> Vec<String> {
        let mut args = self.confirmed("execute", plan);
        args.extend(
            [
                "--duration-seconds",
                "10",
                "--drain-seconds",
                "5",
                "--max-orders",
                "1",
                "--max-market-events",
                "10",
                "--market-source",
                "direct",
                "--drain-policy",
                "observe-only",
            ]
            .into_iter()
            .map(str::to_owned),
        );
        args
    }

    fn refuse(&self, args: &[String], environment: &[(&str, &str)], expected: &str) {
        let result = self.invoke(args, environment);
        assert_eq!(result.status.code(), Some(1), "{}", result.stderr);
        assert!(result.stdout.is_empty(), "unexpected success report");
        assert!(
            result.stderr.contains(expected),
            "expected refusal {expected:?}, got {:?}",
            result.stderr
        );
    }

    fn parser_refuses(&self, args: &[String]) {
        let result = self.invoke(args, &[]);
        assert_eq!(result.status.code(), Some(2), "{}", result.stderr);
        assert!(result.stdout.is_empty());
        assert!(result.stderr.contains("error:"));
    }
}

fn change(args: &mut [String], flag: &str, value: &str) {
    let i = args.iter().position(|arg| arg == flag).unwrap();
    args[i + 1] = value.into();
}

fn remove(args: &mut Vec<String>, flag: &str) {
    let i = args.iter().position(|arg| arg == flag).unwrap();
    args.drain(i..i + 2);
}

fn canonical_sha(value: &Value) {
    let s = value.as_str().unwrap();
    assert_eq!(s.len(), 64);
    assert!(
        s.bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    );
}

#[test]
fn plan_is_offline_deterministic_and_never_an_execution_receipt() {
    let f = Fixture::new();
    let first = f.plan();
    let url = f.database();
    let output = f.invoke(
        &f.action("plan"),
        &[
            (RUNTIME, &url),
            (MIGRATION, &url),
            (KEY, FAKE_KEY),
            (SECRET, FAKE_SECRET),
            (RELAY, FAKE_RELAY),
        ],
    );
    assert!(output.status.success());
    assert_eq!(
        serde_json::from_str::<Value>(&output.stdout).unwrap(),
        first
    );
    assert_eq!(first["product"], PRODUCT);
    assert_eq!(
        first["schema"],
        format!("apexes_futures_demo_{}", "a".repeat(40))
    );
    assert_eq!(first["source_sha256"], sha(SOURCE.as_bytes()));
    assert_eq!(first["symbol"], "BTCUSDT");
    assert_eq!(first["leverage"], 2);
    assert_eq!(first["margin_mode"], "isolated");
    assert_eq!(first["parameters"], json!({"period":"2","size":"0.01"}));
    assert_eq!(first["minimum_available_usdt"], "100");
    assert_eq!(first["max_order_notional_usdt"], "50");
    assert_eq!(first["max_position_notional_usdt"], "100");
    assert_eq!(first["fee_reserve_rate"], "0.01");
    assert_eq!(first["strategy_execution_enabled"], false);
    assert_eq!(first["migration_database_sha256"], "b".repeat(64));
    assert_eq!(first["runtime_database_sha256"], "c".repeat(64));
    for key in [
        "owner_sha256",
        "source_sha256",
        "strategy_sha256",
        "configuration_sha256",
        "credential_sha256",
    ] {
        canonical_sha(&first[key]);
    }
    for key in [
        "ownership_claimed",
        "authenticated_demo_qualification_claimed",
        "read_only_lease_released",
        "orders",
        "api_key",
        "api_secret",
        "relay_token",
        "database_url",
    ] {
        assert!(first.get(key).is_none(), "plan falsely reported {key}");
    }
    // Numerically identical representations produce the same exact identity.
    let mut equivalent = f.raw.clone();
    equivalent["parameters"]["size"] = json!("0.01");
    equivalent["max_order_notional_usdt"] = json!("50");
    f.write(&equivalent);
    assert_eq!(first, f.plan());
}

#[test]
fn source_parameters_and_risk_changes_invalidate_old_execution_confirmation() {
    let f = Fixture::new();
    let original = f.plan();
    let args = f.execute(&original);
    let url = f.database();
    let env = [
        (RUNTIME, url.as_str()),
        (KEY, FAKE_KEY),
        (SECRET, FAKE_SECRET),
    ];
    for (field, value) in [
        ("symbol", json!("ETHUSDT")),
        ("leverage", json!(3)),
        ("margin_mode", json!("cross")),
        ("minimum_available_usdt", json!("101")),
        ("max_order_notional_usdt", json!("51")),
        ("max_position_notional_usdt", json!("101")),
        ("fee_reserve_rate", json!("0.02")),
        ("parameters", json!({"period":"3","size":"0.01"})),
        ("credential_sha256", json!("d".repeat(64))),
        ("runtime_database_sha256", json!("d".repeat(64))),
        ("migration_database_sha256", json!("e".repeat(64))),
    ] {
        let mut changed = f.raw.clone();
        changed[field] = value;
        f.write(&changed);
        let new = f.plan();
        assert_ne!(new, original, "{field}");
        f.refuse(
            &args,
            &env,
            "execution confirmation differs from the validated offline plan",
        );
    }
    // Exact source bytes are pinned, even if the semantic edit is only a comment.
    let changed_source = format!("{SOURCE}\n// different source bytes\n");
    fs::write(&f.source, &changed_source).unwrap();
    f.write(&f.raw);
    f.refuse(&args, &env, "strategy path or source digest is invalid");
    let mut changed = f.raw.clone();
    changed["source_sha256"] = json!(sha(changed_source.as_bytes()));
    f.write(&changed);
    assert_ne!(f.plan()["source_sha256"], original["source_sha256"]);
    f.refuse(
        &args,
        &env,
        "execution confirmation differs from the validated offline plan",
    );
}

#[test]
fn offline_preparation_requires_exact_stdout_and_never_reads_execution_environment() {
    let f = Fixture::new();
    let plan = f.plan();
    let output = f.invoke(&f.action("plan"), &[]);
    let mut args = f.execute(&plan);
    let plan_digest = sha(output.stdout.as_bytes());
    change(&mut args, "--confirm-plan-sha256", &plan_digest);
    args[0] = "prepare-execute".into();
    let direct = f.invoke(&args, &[]);
    assert!(direct.status.success(), "{}", direct.stderr);
    assert!(direct.stderr.is_empty());
    let selection: Value = serde_json::from_str(&direct.stdout).unwrap();
    assert_eq!(selection["offline_preparation_only"], true);
    assert_eq!(selection["strategy_execution_enabled"], false);
    assert_eq!(selection["ownership_release_authorized"], false);
    assert_eq!(selection["automatic_restart_allowed"], false);
    assert_eq!(selection["authenticated_demo_qualification_claimed"], false);
    assert_eq!(selection["identity"]["plan_sha256"], plan_digest);
    assert_eq!(selection["identity"]["owner_sha256"], plan["owner_sha256"]);
    assert_eq!(
        selection["identity"]["runtime_database_sha256"],
        plan["runtime_database_sha256"]
    );
    assert!(selection.get("ownership_claimed").is_none());
    assert!(selection.get("stop_reason").is_none());

    let url = f.database();
    // Even deliberately invalid environment values are irrelevant to offline preparation.
    let environment = [
        (RUNTIME, url.as_str()),
        (MIGRATION, url.as_str()),
        (KEY, "invalid"),
        (SECRET, "invalid"),
        (RELAY, "invalid"),
    ];
    let repeated = f.invoke(&args, &environment);
    assert!(repeated.status.success());
    assert_eq!(repeated.stdout, direct.stdout);

    // A matching digest of parsed but reformatted JSON is NOT the exact plan stdout.
    let compact = serde_json::to_vec(&plan).unwrap();
    assert_ne!(sha(&compact), plan_digest);
    for incorrect in [sha(&compact), sha(output.stdout.trim_end().as_bytes())] {
        let mut mismatched = args.clone();
        change(&mut mismatched, "--confirm-plan-sha256", &incorrect);
        f.refuse(&mismatched, &environment, "execution confirmation differs");
        mismatched[0] = "execute".into();
        f.refuse(&mismatched, &environment, "execution confirmation differs");
    }
    let mut missing = args.clone();
    remove(&mut missing, "--confirm-plan-sha256");
    f.parser_refuses(&missing);

    // Relay preparation pins the explicit port without reading the secret or
    // connecting; actual execution continues to require the relay credential.
    let mut relay = args.clone();
    change(&mut relay, "--market-source", "loopback-relay");
    let port = f.listener.local_addr().unwrap().port();
    relay.extend(["--relay-port".into(), port.to_string()]);
    let prepared = f.invoke(&relay, &[]);
    assert!(prepared.status.success());
    let prepared: Value = serde_json::from_str(&prepared.stdout).unwrap();
    assert_eq!(prepared["identity"]["market_source"], "loopback-relay");
    assert_eq!(
        prepared["identity"]["execution_contract"]["relay_port"],
        port
    );
    relay[0] = "execute".into();
    f.refuse(&relay, &[], "missing APEXES_FUTURES_DEMO_RELAY_TOKEN");
}

#[test]
fn changed_migration_identity_requires_reselection_even_with_unchanged_owner_and_runtime() {
    let f = Fixture::new();
    let old = f.plan();
    let original = f.execute(&old);
    let mut changed = f.raw.clone();
    changed["migration_database_sha256"] = json!("e".repeat(64));
    f.write(&changed);
    let new = f.plan();
    assert_eq!(new["owner_sha256"], old["owner_sha256"]);
    assert_eq!(
        new["runtime_database_sha256"],
        old["runtime_database_sha256"]
    );
    assert_ne!(
        new["migration_database_sha256"],
        old["migration_database_sha256"]
    );
    let mut prepare = original.clone();
    prepare[0] = "prepare-execute".into();
    f.refuse(&prepare, &[], "execution confirmation differs");
    f.refuse(&original, &[], "execution confirmation differs");
    let mut updated = f.execute(&new);
    updated[0] = "prepare-execute".into();
    assert!(f.invoke(&updated, &[]).status.success());
    updated[0] = "execute".into();
    f.refuse(&updated, &[], "missing APEXES_FUTURES_DEMO_DATABASE_URL");
}

#[test]
fn runtime_preflight_requires_exact_plan_before_database_or_other_environment() {
    let f = Fixture::new();
    let plan = f.plan();
    let mut args = f.execute(&plan);
    args[0] = "check-runtime".into();
    f.refuse(&args, &[], "missing APEXES_FUTURES_DEMO_DATABASE_URL");
    let sentinel = f.database();
    let mut invalid = args.clone();
    change(&mut invalid, "--confirm-plan-sha256", &"e".repeat(64));
    f.refuse(
        &invalid,
        &[(RUNTIME, &sentinel)],
        "execution confirmation differs",
    );
    let mut missing = args.clone();
    remove(&mut missing, "--confirm-plan-sha256");
    f.parser_refuses(&missing);
    let malformed = "postgresql://fixture:synthetic_password@127.0.0.1:99999/invalid";
    // Only the selected runtime URL is read; no credential or migration
    // fallback is allowed. The invalid port cannot connect to a real DB.
    f.refuse(
        &args,
        &[(RUNTIME, malformed), (MIGRATION, &sentinel)],
        "Futures demo ownership database operation failed",
    );
    let mut relay = args;
    change(&mut relay, "--market-source", "loopback-relay");
    relay.extend([
        "--relay-port".into(),
        f.listener.local_addr().unwrap().port().to_string(),
    ]);
    f.refuse(
        &relay,
        &[(RUNTIME, malformed)],
        "Futures demo ownership database operation failed",
    );
}

#[test]
fn product_and_configuration_fail_closed_before_any_environment_or_ownership() {
    let f = Fixture::new();
    let original = f.plan();
    let args = f.execute(&original);
    let url = f.database();
    let env = [
        (RUNTIME, url.as_str()),
        (MIGRATION, url.as_str()),
        (KEY, FAKE_KEY),
        (SECRET, FAKE_SECRET),
    ];
    for (field, value, expected) in [
        (
            "product",
            json!("binance-mainnet"),
            "only explicit binance-usdm-demo or binance-usdm-mainnet products are supported",
        ),
        (
            "product",
            json!("binance-spot-testnet"),
            "only explicit binance-usdm-demo or binance-usdm-mainnet products are supported",
        ),
        (
            "symbol",
            json!("BTCUSD"),
            "risk limits or margin policy invalid",
        ),
        (
            "margin_mode",
            json!("hedge"),
            "risk limits or margin policy invalid",
        ),
        ("leverage", json!(0), "risk limits or margin policy invalid"),
        (
            "max_order_notional_usdt",
            json!("101"),
            "risk limits or margin policy invalid",
        ),
        (
            "runtime_database_sha256",
            json!("b".repeat(64)),
            "credential or database identity invalid",
        ),
        (
            "parameters",
            json!({"period":2}),
            "configuration JSON is invalid",
        ),
        (
            "parameters",
            json!({"invalid name":"2"}),
            "parameter names or exact decimal values",
        ),
        (
            "api_secret",
            json!(FAKE_SECRET),
            "configuration JSON is invalid",
        ),
        (
            "endpoint",
            json!("https://example.invalid"),
            "configuration JSON is invalid",
        ),
    ] {
        let mut changed = f.raw.clone();
        changed[field] = value;
        f.write(&changed);
        f.refuse(&f.action("plan"), &env, expected);
        f.refuse(&args, &env, expected);
    }
    let raw = serde_json::to_string(&f.raw).unwrap();
    for duplicate in [
        raw.replace(
            "\"period\":\"2.00\"",
            "\"period\":\"2.00\",\"period\":\"3\"",
        ),
        raw.replace("\"leverage\":2", "\"leverage\":2,\"leverage\":3"),
        raw.replace(
            "\"product\":\"binance-usdm-demo\"",
            "\"product\":\"binance-usdm-demo\",\"product\":\"binance-mainnet\"",
        ),
    ] {
        assert_ne!(duplicate, raw);
        fs::write(&f.config, duplicate).unwrap();
        f.refuse(&args, &env, "configuration JSON is invalid");
    }
}

#[test]
fn exact_execute_arguments_are_required_and_bounded_in_the_binary() {
    let f = Fixture::new();
    let args = f.execute(&f.plan());
    for flag in [
        "--confirm-product",
        "--confirm-owner-sha256",
        "--confirm-runtime-db-sha256",
        "--confirm-plan-sha256",
        "--duration-seconds",
        "--drain-seconds",
        "--max-orders",
        "--max-market-events",
        "--market-source",
        "--drain-policy",
    ] {
        let mut missing = args.clone();
        remove(&mut missing, flag);
        f.parser_refuses(&missing);
    }
    let mut duplicated = args.clone();
    duplicated.extend(["--max-orders".into(), "2".into()]);
    f.parser_refuses(&duplicated);
    let mut unsupported = args.clone();
    unsupported.push("--mainnet".into());
    f.parser_refuses(&unsupported);
    for (flag, value) in [
        ("--market-source", "mainnet"),
        ("--drain-policy", "flatten"),
        ("--max-orders", "-1"),
        ("--max-market-events", "18446744073709551616"),
    ] {
        let mut invalid = args.clone();
        change(&mut invalid, flag, value);
        f.parser_refuses(&invalid);
    }
    for (flag, value) in [
        ("--duration-seconds", "0"),
        ("--duration-seconds", "3601"),
        ("--drain-seconds", "0"),
        ("--drain-seconds", "121"),
        ("--max-orders", "0"),
        ("--max-orders", "101"),
        ("--max-market-events", "0"),
        ("--max-market-events", "100001"),
    ] {
        let mut invalid = args.clone();
        change(&mut invalid, flag, value);
        f.refuse(&invalid, &[], "Futures demo run bounds invalid");
    }
    for (flag, value) in [
        ("--confirm-product", "binance-mainnet"),
        ("--confirm-owner-sha256", "invalid"),
        ("--confirm-runtime-db-sha256", "ABCDEF"),
        ("--confirm-plan-sha256", "ABCDEF"),
    ] {
        let mut invalid = args.clone();
        change(&mut invalid, flag, value);
        f.refuse(
            &invalid,
            &[],
            "explicit product and canonical owner/runtime/plan digests required",
        );
    }
    // Structurally valid but incorrect pins must fail before credentials.
    for flag in [
        "--confirm-owner-sha256",
        "--confirm-runtime-db-sha256",
        "--confirm-plan-sha256",
    ] {
        let mut invalid = args.clone();
        change(&mut invalid, flag, &"e".repeat(64));
        f.refuse(&invalid, &[], "execution confirmation differs");
    }
}

#[test]
fn nontrading_commands_and_credential_roles_have_no_legacy_fallback() {
    let f = Fixture::new();
    let plan = f.plan();
    let args = f.execute(&plan);
    let url = f.database();
    let legacy = [
        ("DATABASE_URL", url.as_str()),
        ("APEXES_DATABASE_URL", url.as_str()),
        ("BINANCE_API_KEY", FAKE_KEY),
        ("BINANCE_API_SECRET", FAKE_SECRET),
        ("APEXES_CRED_BINANCE_MAIN_TESTNET_API_KEY", FAKE_KEY),
        ("APEXES_CRED_BINANCE_MAIN_TESTNET_API_SECRET", FAKE_SECRET),
        ("APEXES_CRED_BINANCE_MAIN_MAINNET_API_KEY", FAKE_KEY),
        ("APEXES_CRED_BINANCE_MAIN_MAINNET_API_SECRET", FAKE_SECRET),
    ];
    f.refuse(&args, &legacy, "missing APEXES_FUTURES_DEMO_DATABASE_URL");
    f.refuse(
        &f.confirmed("observe", &plan),
        &legacy,
        "missing APEXES_FUTURES_DEMO_DATABASE_URL",
    );
    f.refuse(
        &f.confirmed("provision", &plan),
        &legacy,
        "missing APEXES_FUTURES_DEMO_MIGRATION_DATABASE_URL",
    );
    f.refuse(
        &args,
        &[(MIGRATION, &url)],
        "missing APEXES_FUTURES_DEMO_DATABASE_URL",
    );
    f.refuse(
        &f.confirmed("provision", &plan),
        &[(RUNTIME, &url)],
        "missing APEXES_FUTURES_DEMO_MIGRATION_DATABASE_URL",
    );
    f.refuse(
        &["inspect-db".into(), "runtime".into()],
        &[(MIGRATION, &url)],
        "missing APEXES_FUTURES_DEMO_DATABASE_URL",
    );
    f.refuse(
        &["inspect-db".into(), "migration".into()],
        &[(RUNTIME, &url)],
        "missing APEXES_FUTURES_DEMO_MIGRATION_DATABASE_URL",
    );
    let mut runtime_only = legacy.to_vec();
    runtime_only.push((RUNTIME, &url));
    f.refuse(&args, &runtime_only, "missing APEXES_FUTURES_DEMO_API_KEY");
    for command in [args, f.confirmed("observe", &plan)] {
        f.refuse(
            &command,
            &[(RUNTIME, &url), (KEY, FAKE_KEY)],
            "missing APEXES_FUTURES_DEMO_API_SECRET",
        );
        f.refuse(
            &command,
            &[(RUNTIME, &url), (KEY, ""), (SECRET, FAKE_SECRET)],
            "missing APEXES_FUTURES_DEMO_API_KEY",
        );
        f.refuse(
            &command,
            &[(RUNTIME, &url), (KEY, FAKE_KEY), (SECRET, "")],
            "missing APEXES_FUTURES_DEMO_API_SECRET",
        );
        f.refuse(
            &command,
            &[(RUNTIME, &url), (KEY, "short"), (SECRET, FAKE_SECRET)],
            "invalid futures demo credentials",
        );
        f.refuse(
            &command,
            &[(RUNTIME, &url), (KEY, FAKE_KEY), (SECRET, FAKE_SECRET)],
            "credential or database identity invalid",
        );
    }
    for action in ["trade", "run", "launch"] {
        f.parser_refuses(&f.action(action));
    }
    let mut observe = f.confirmed("observe", &plan);
    observe.extend(["--confirm-product".into(), PRODUCT.into()]);
    f.parser_refuses(&observe);
}

#[test]
fn setup_actions_require_all_independent_confirmations_before_environment() {
    let f = Fixture::new();
    let plan = f.plan();
    let url = f.database();
    let env = [
        (RUNTIME, url.as_str()),
        (MIGRATION, url.as_str()),
        (KEY, FAKE_KEY),
        (SECRET, FAKE_SECRET),
    ];
    for action in ["observe", "provision", "inspect-recovery"] {
        f.parser_refuses(&f.action(action));
        let args = f.confirmed(action, &plan);
        for flag in [
            "--confirm-product",
            "--confirm-owner-sha256",
            "--confirm-runtime-db-sha256",
            "--confirm-plan-sha256",
        ] {
            let mut missing = args.clone();
            remove(&mut missing, flag);
            f.parser_refuses(&missing);
            let mut duplicate = args.clone();
            duplicate.extend([flag.into(), "invalid".into()]);
            f.parser_refuses(&duplicate);
        }
        for (flag, value) in [
            ("--confirm-product", "binance-spot-testnet"),
            ("--confirm-owner-sha256", "short"),
            ("--confirm-runtime-db-sha256", &"A".repeat(64)),
            ("--confirm-plan-sha256", &"g".repeat(64)),
        ] {
            let mut invalid = args.clone();
            change(&mut invalid, flag, value);
            f.refuse(
                &invalid,
                &env,
                "explicit product and canonical owner/runtime/plan digests",
            );
        }
        for flag in [
            "--confirm-owner-sha256",
            "--confirm-runtime-db-sha256",
            "--confirm-plan-sha256",
        ] {
            let mut stale = args.clone();
            change(&mut stale, flag, &"e".repeat(64));
            f.refuse(&stale, &env, "execution confirmation differs");
        }
        let mut extra = args.clone();
        extra.extend(["--max-orders".into(), "1".into()]);
        f.parser_refuses(&extra);
    }
    let args = f.confirmed("provision", &plan);
    let mut missing = args.clone();
    remove(&mut missing, "--confirm-migration-db-sha256");
    f.parser_refuses(&missing);
    let mut malformed = args.clone();
    change(&mut malformed, "--confirm-migration-db-sha256", "invalid");
    f.refuse(
        &malformed,
        &env,
        "explicit canonical migration database digest",
    );
    let mut mismatched = args;
    change(
        &mut mismatched,
        "--confirm-migration-db-sha256",
        &"e".repeat(64),
    );
    f.refuse(&mismatched, &env, "provision confirmation differs");
    let mut observe = f.confirmed("observe", &plan);
    observe.extend(["--confirm-migration-db-sha256".into(), "invalid".into()]);
    f.parser_refuses(&observe);
}

#[test]
fn setup_actions_refuse_migration_only_plan_drift_with_same_owner_and_runtime() {
    let f = Fixture::new();
    let original = f.plan();
    let mut changed = f.raw.clone();
    changed["migration_database_sha256"] = json!("e".repeat(64));
    f.write(&changed);
    let updated = f.plan();
    assert_eq!(updated["owner_sha256"], original["owner_sha256"]);
    assert_eq!(
        updated["runtime_database_sha256"],
        original["runtime_database_sha256"]
    );
    assert_ne!(updated, original);
    for action in ["provision", "observe", "inspect-recovery"] {
        let old = f.confirmed(action, &original);
        f.refuse(&old, &[], "execution confirmation differs");
        let new = f.confirmed(action, &updated);
        let required = if action == "provision" {
            "missing APEXES_FUTURES_DEMO_MIGRATION_DATABASE_URL"
        } else {
            "missing APEXES_FUTURES_DEMO_DATABASE_URL"
        };
        f.refuse(&new, &[], required);
    }
    // The plan digest alone cannot replace the independently selected
    // migration-principal confirmation.
    let mut provision = f.confirmed("provision", &updated);
    change(
        &mut provision,
        "--confirm-migration-db-sha256",
        original["migration_database_sha256"].as_str().unwrap(),
    );
    f.refuse(&provision, &[], "provision confirmation differs");
}

#[test]
fn setup_actions_reject_changed_risk_and_source_and_reformatted_plan_bytes() {
    let f = Fixture::new();
    let original = f.plan();
    let observe = f.confirmed("observe", &original);
    let provision = f.confirmed("provision", &original);
    let recovery = f.confirmed("inspect-recovery", &original);
    let mut changed = f.raw.clone();
    changed["max_order_notional_usdt"] = json!("51");
    f.write(&changed);
    for args in [&observe, &provision, &recovery] {
        f.refuse(args, &[], "execution confirmation differs");
    }
    f.write(&f.raw);
    let compact = sha(&serde_json::to_vec(&original).unwrap());
    for mut args in [observe.clone(), provision.clone(), recovery.clone()] {
        change(&mut args, "--confirm-plan-sha256", &compact);
        f.refuse(&args, &[], "execution confirmation differs");
    }
    fs::write(
        &f.source,
        "function on_market_event(event, ctx) { return []; } // changed",
    )
    .unwrap();
    for args in [&observe, &provision, &recovery] {
        f.refuse(args, &[], "strategy path or source digest is invalid");
    }
}

#[test]
fn recovery_reads_only_original_runtime_url_and_never_falls_back_to_venue_or_migration() {
    let f = Fixture::new();
    let plan = f.plan();
    let args = f.confirmed("inspect-recovery", &plan);
    let url = f.database();
    let foreign_env = [
        (MIGRATION, url.as_str()),
        ("DATABASE_URL", url.as_str()),
        (KEY, FAKE_KEY),
        (SECRET, FAKE_SECRET),
        (RELAY, FAKE_RELAY),
    ];
    f.refuse(
        &args,
        &foreign_env,
        "missing APEXES_FUTURES_DEMO_DATABASE_URL",
    );
    let mut extra = args.clone();
    extra.extend(["--confirm-migration-db-sha256".into(), "invalid".into()]);
    f.parser_refuses(&extra);
    let mut extra = args.clone();
    extra.extend(["--resume".into(), "true".into()]);
    f.parser_refuses(&extra);
    let malformed = "postgresql://fixture:synthetic_password@127.0.0.1:99999/unreachable_fixture";
    let result = f.invoke(&args, &[(RUNTIME, malformed)]);
    assert_eq!(result.status.code(), Some(1));
    assert!(result.stdout.is_empty());
    assert!(result.stderr.contains("Futures demo operator refused"));
}

#[test]
fn authenticated_audit_requires_exact_plan_and_explicit_marker_before_environment() {
    let f = Fixture::new();
    let plan = f.plan();
    let common = f.confirmed("audit-recovery", &plan);
    let session = "1c5e0000-0000-4000-8000-000000000001";
    f.parser_refuses(&common);
    let mut missing = common.clone();
    missing.extend(["--confirm-epoch".into(), "1".into()]);
    f.parser_refuses(&missing);
    let mut args = missing;
    args.extend(["--confirm-session-id".into(), session.into()]);
    let url = f.database();
    let env = [
        (RUNTIME, url.as_str()),
        (KEY, FAKE_KEY),
        (SECRET, FAKE_SECRET),
    ];
    for flag in ["--confirm-epoch", "--confirm-session-id"] {
        let mut extra = args.clone();
        extra.extend([flag.into(), "1".into()]);
        f.parser_refuses(&extra);
    }
    let mut zero = args.clone();
    change(&mut zero, "--confirm-epoch", "0");
    f.refuse(&zero, &env, "explicit positive original epoch");
    let mut nil = args.clone();
    change(
        &mut nil,
        "--confirm-session-id",
        "00000000-0000-0000-0000-000000000000",
    );
    f.refuse(&nil, &env, "explicit positive original epoch");
    let mut malformed = args.clone();
    change(&mut malformed, "--confirm-session-id", "not-a-uuid");
    f.parser_refuses(&malformed);
    for flag in [
        "--confirm-plan-sha256",
        "--confirm-owner-sha256",
        "--confirm-runtime-db-sha256",
    ] {
        let mut stale = args.clone();
        change(&mut stale, flag, &"e".repeat(64));
        f.refuse(&stale, &env, "execution confirmation differs");
    }
    f.refuse(
        &args,
        &[(MIGRATION, &url), (KEY, FAKE_KEY), (SECRET, FAKE_SECRET)],
        "missing APEXES_FUTURES_DEMO_DATABASE_URL",
    );
    let mut extra = args.clone();
    extra.extend(["--resume".into(), "true".into()]);
    f.parser_refuses(&extra);
}

#[test]
fn paired_flat_audit_requires_exact_plan_and_marker_before_environment() {
    let f = Fixture::new();
    let plan = f.plan();
    let common = f.confirmed("audit-recovery-flat", &plan);
    let session = "1c5e0000-0000-4000-8000-000000000001";
    f.parser_refuses(&common);
    let mut missing = common.clone();
    missing.extend(["--confirm-epoch".into(), "1".into()]);
    f.parser_refuses(&missing);
    let mut args = missing;
    args.extend(["--confirm-session-id".into(), session.into()]);
    let url = f.database();
    let env = [
        (RUNTIME, url.as_str()),
        (KEY, FAKE_KEY),
        (SECRET, FAKE_SECRET),
    ];
    for flag in ["--confirm-epoch", "--confirm-session-id"] {
        let mut extra = args.clone();
        extra.extend([flag.into(), "1".into()]);
        f.parser_refuses(&extra);
    }
    let mut zero = args.clone();
    change(&mut zero, "--confirm-epoch", "0");
    f.refuse(&zero, &env, "explicit positive original epoch");
    let mut nil = args.clone();
    change(
        &mut nil,
        "--confirm-session-id",
        "00000000-0000-0000-0000-000000000000",
    );
    f.refuse(&nil, &env, "explicit positive original epoch");
    let mut malformed = args.clone();
    change(&mut malformed, "--confirm-session-id", "not-a-uuid");
    f.parser_refuses(&malformed);
    for flag in [
        "--confirm-plan-sha256",
        "--confirm-owner-sha256",
        "--confirm-runtime-db-sha256",
    ] {
        let mut stale = args.clone();
        change(&mut stale, flag, &"e".repeat(64));
        f.refuse(&stale, &env, "execution confirmation differs");
    }
    f.refuse(
        &args,
        &[(MIGRATION, &url), (KEY, FAKE_KEY), (SECRET, FAKE_SECRET)],
        "missing APEXES_FUTURES_DEMO_DATABASE_URL",
    );
    let mut extra = args.clone();
    extra.extend(["--resume".into(), "true".into()]);
    f.parser_refuses(&extra);
}

#[test]
fn terminal_reconciliation_requires_all_exact_independent_confirmations_before_environment() {
    let f = Fixture::new();
    let plan = f.plan();
    let mut args = f.confirmed("reconcile-terminal", &plan);
    f.parser_refuses(&args);
    args.extend([
        "--confirm-epoch".into(),
        "1".into(),
        "--confirm-session-id".into(),
        "1c5e0000-0000-4000-8000-000000000001".into(),
        "--confirm-pending-order".into(),
        "1c5e0000-0000-4000-8000-000000000002".into(),
        "--confirm-inspection-sha256".into(),
        "a".repeat(64),
        "--confirm-history-selection-sha256".into(),
        "b".repeat(64),
        "--confirm-history-not-before-ms".into(),
        "8000".into(),
        "--confirm-journal-write".into(),
        "reconcile-terminal-only".into(),
    ]);
    for flag in [
        "--confirm-product",
        "--confirm-owner-sha256",
        "--confirm-plan-sha256",
        "--confirm-runtime-db-sha256",
        "--confirm-epoch",
        "--confirm-session-id",
        "--confirm-pending-order",
        "--confirm-inspection-sha256",
        "--confirm-history-selection-sha256",
        "--confirm-history-not-before-ms",
        "--confirm-journal-write",
    ] {
        let mut missing = args.clone();
        remove(&mut missing, flag);
        f.parser_refuses(&missing);
        let mut duplicate = args.clone();
        let index = args.iter().position(|value| value == flag).unwrap();
        duplicate.extend([flag.into(), args[index + 1].clone()]);
        f.parser_refuses(&duplicate);
    }
    for (flag, value) in [
        ("--confirm-epoch", "0"),
        (
            "--confirm-session-id",
            "00000000-0000-0000-0000-000000000000",
        ),
        (
            "--confirm-pending-order",
            "00000000-0000-0000-0000-000000000000",
        ),
        ("--confirm-inspection-sha256", "invalid"),
        ("--confirm-history-selection-sha256", "invalid"),
        ("--confirm-history-not-before-ms", "0"),
        ("--confirm-journal-write", "resume"),
    ] {
        let mut wrong = args.clone();
        change(&mut wrong, flag, value);
        f.refuse(&wrong, &[], "explicit original marker");
    }
    let mut wrong = args.clone();
    change(&mut wrong, "--confirm-plan-sha256", &"f".repeat(64));
    f.refuse(&wrong, &[], "execution confirmation differs");
    let url = f.database();
    f.refuse(
        &args,
        &[(MIGRATION, &url), (KEY, FAKE_KEY), (SECRET, FAKE_SECRET)],
        "missing APEXES_FUTURES_DEMO_DATABASE_URL",
    );
    let mut resume = args.clone();
    resume.extend(["--resume".into(), "true".into()]);
    f.parser_refuses(&resume);
}

#[test]
fn finalization_actions_require_every_original_selection_and_separate_write_confirmation() {
    let f = Fixture::new();
    let plan = f.plan();
    for action in ["finalize-archived-flat", "inspect-finalized-archive"] {
        let mut args = f.confirmed(action, &plan);
        args.extend([
            "--confirm-migration-db-sha256".into(),
            plan["migration_database_sha256"].as_str().unwrap().into(),
            "--confirm-epoch".into(),
            "1".into(),
            "--confirm-session-id".into(),
            "1c5e0000-0000-4000-8000-000000000001".into(),
            "--confirm-archive-sha256".into(),
            "a".repeat(64),
            "--confirm-archive-bytes".into(),
            "4096".into(),
            "--confirm-order-count".into(),
            "2".into(),
            "--confirm-fill-count".into(),
            "2".into(),
        ]);
        if action == "finalize-archived-flat" {
            args.extend([
                "--confirm-inspection-sha256".into(),
                "b".repeat(64),
                "--confirm-history-selection-sha256".into(),
                "c".repeat(64),
                "--confirm-history-not-before-ms".into(),
                "9000".into(),
                "--confirm-dedicated-account".into(),
                "exclusive-demo-account".into(),
                "--confirm-finalization-write".into(),
                "finalize-original-flat-only".into(),
            ]);
        }
        for flag in args.iter().filter(|v| v.starts_with("--confirm-")) {
            let mut missing = args.clone();
            remove(&mut missing, flag);
            f.parser_refuses(&missing);
            let mut duplicate = args.clone();
            let i = args.iter().position(|v| v == flag).unwrap();
            duplicate.extend([flag.clone(), args[i + 1].clone()]);
            f.parser_refuses(&duplicate);
        }
        for (flag, value) in [
            ("--confirm-archive-bytes", "0"),
            ("--confirm-order-count", "21"),
            ("--confirm-fill-count", "1000"),
        ] {
            let mut wrong = args.clone();
            change(&mut wrong, flag, value);
            f.refuse(&wrong, &[], "explicit bounded archive digest");
        }
        let mut wrong = args.clone();
        change(&mut wrong, "--confirm-migration-db-sha256", &"f".repeat(64));
        f.refuse(&wrong, &[], "migration database confirmation differs");
        let url = f.database();
        f.refuse(
            &args,
            &[(RUNTIME, &url), (KEY, FAKE_KEY), (SECRET, FAKE_SECRET)],
            "missing APEXES_FUTURES_DEMO_MIGRATION_DATABASE_URL",
        );
        let mut resume = args.clone();
        resume.extend(["--resume".into(), "true".into()]);
        f.parser_refuses(&resume);
        if action == "finalize-archived-flat" {
            for (flag, value) in [
                ("--confirm-dedicated-account", "shared"),
                ("--confirm-finalization-write", "release"),
                ("--confirm-history-not-before-ms", "0"),
            ] {
                let mut wrong = args.clone();
                change(&mut wrong, flag, value);
                f.refuse(
                    &wrong,
                    &[],
                    "exclusive-demo-account and finalize-original-flat-only",
                );
            }
        } else {
            let mut wrong = args.clone();
            wrong.extend([
                "--confirm-finalization-write".into(),
                "finalize-original-flat-only".into(),
            ]);
            f.parser_refuses(&wrong);
        }
    }
}

#[test]
fn local_archive_actions_require_separate_migration_identity_and_exact_confirmations() {
    let f = Fixture::new();
    let plan = f.plan();
    for (action, extra) in [
        ("inspect-local-archive", vec![]),
        (
            "preserve-local-archive",
            vec![
                "--confirm-archive-sha256",
                "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                "--confirm-archive-write",
                "preserve-local-only",
            ],
        ),
        (
            "audit-archived-flat",
            vec![
                "--confirm-archive-sha256",
                "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                "--confirm-inspection-sha256",
                "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
            ],
        ),
    ] {
        let mut args = f.confirmed(action, &plan);
        f.parser_refuses(&args);
        args.extend([
            "--confirm-migration-db-sha256".into(),
            plan["migration_database_sha256"].as_str().unwrap().into(),
            "--confirm-epoch".into(),
            "1".into(),
            "--confirm-session-id".into(),
            "1c5e0000-0000-4000-8000-000000000001".into(),
        ]);
        args.extend(extra.iter().map(|v| v.to_string()));
        for flag in args.iter().filter(|v| v.starts_with("--confirm-")) {
            let mut missing = args.clone();
            remove(&mut missing, flag);
            f.parser_refuses(&missing);
            let mut duplicate = args.clone();
            let i = args.iter().position(|v| v == flag).unwrap();
            duplicate.extend([flag.clone(), args[i + 1].clone()]);
            f.parser_refuses(&duplicate);
        }
        let mut wrong = args.clone();
        change(&mut wrong, "--confirm-migration-db-sha256", &"f".repeat(64));
        f.refuse(&wrong, &[], "migration database confirmation differs");
        let mut wrong = args.clone();
        change(&mut wrong, "--confirm-epoch", "0");
        f.refuse(&wrong, &[], "explicit positive original epoch");
        let url = f.database();
        f.refuse(
            &args,
            &[(RUNTIME, &url), (KEY, FAKE_KEY), (SECRET, FAKE_SECRET)],
            "missing APEXES_FUTURES_DEMO_MIGRATION_DATABASE_URL",
        );
        let mut resume = args.clone();
        resume.extend(["--resume".into(), "true".into()]);
        f.parser_refuses(&resume);
        if action == "preserve-local-archive" {
            let mut wrong = args.clone();
            change(&mut wrong, "--confirm-archive-write", "release");
            f.refuse(&wrong, &[], "preserve-local-only confirmation required");
        }
        if action == "audit-archived-flat" {
            let mut wrong = args.clone();
            change(&mut wrong, "--confirm-inspection-sha256", "invalid");
            f.refuse(
                &wrong,
                &[],
                "explicit archive and original inspection digests required",
            );
        }
    }
}

#[test]
fn ownership_claim_refusal_emits_bound_unknown_state_without_network_or_trading() {
    let f = Fixture::new();
    let mut selected = f.raw.clone();
    selected["credential_sha256"] = json!(sha(format!("binance-usdm-demo:{FAKE_KEY}").as_bytes()));
    f.write(&selected);
    let plan_output = f.invoke(&f.action("plan"), &[]);
    assert!(plan_output.status.success());
    let plan: Value = serde_json::from_str(&plan_output.stdout).unwrap();
    let plan_digest = sha(plan_output.stdout.as_bytes());
    let args = f.execute(&plan);
    // An invalid port is rejected by URL parsing. There is no external
    // host, test database, valid connection, or exchange credential.
    let malformed = "postgresql://fixture:synthetic_password@127.0.0.1:99999/unreachable_fixture";
    let result = f.invoke(
        &args,
        &[(RUNTIME, malformed), (KEY, FAKE_KEY), (SECRET, FAKE_SECRET)],
    );
    assert_eq!(result.status.code(), Some(1));
    assert!(result.stderr.contains("ownership_claim_refused"));
    assert!(result.stderr.contains("Inspect original owner marker"));
    let report: Value = serde_json::from_str(&result.stdout).unwrap();
    assert_eq!(report["report_version"], "apexes-futures-demo-operator-v1");
    assert_eq!(report["identity"]["plan_sha256"], plan_digest);
    for field in [
        "product",
        "schema",
        "owner_sha256",
        "strategy_sha256",
        "runtime_database_sha256",
    ] {
        assert_eq!(report["identity"][field], plan[field], "{field}");
    }
    assert_eq!(report["identity"]["market_source"], "direct");
    assert_eq!(
        report["identity"]["execution_contract"],
        json!({
            "duration_seconds":10,"drain_seconds":5,"max_orders":1,"max_market_events":10,
            "drain_policy":"observe-only","relay_port":null
        })
    );
    assert_eq!(report["stop_reason"], "ownership_claim_refused");
    assert!(
        report["stop_detail"]
            .as_str()
            .is_some_and(|s| !s.is_empty())
    );
    assert!(report.get("ownership_claimed").is_some_and(Value::is_null));
    assert_eq!(report["read_only_lease_released"], false);
    assert_eq!(report["operator_recovery_required"], true);
    assert_eq!(report["strategy_execution_enabled"], false);
    assert_eq!(report["automatic_restart_allowed"], false);
    assert_eq!(report["authenticated_demo_qualification_claimed"], false);
    assert!(report.get("counts").is_none());
    assert!(report.get("last_local_snapshot").is_none());
    // A credential mismatch continues to refuse before the claim boundary.
    f.refuse(
        &args,
        &[
            (RUNTIME, malformed),
            (KEY, "DifferentSyntheticCredential"),
            (SECRET, FAKE_SECRET),
        ],
        "credential or database identity invalid",
    );
    // The alternate feed choice is independently pinned but never reached.
    let mut relay = args;
    change(&mut relay, "--market-source", "loopback-relay");
    let port = f.listener.local_addr().unwrap().port().to_string();
    relay.extend(["--relay-port".into(), port.clone()]);
    change(&mut relay, "--drain-policy", "cancel-owned-order");
    let result = f.invoke(
        &relay,
        &[
            (RUNTIME, malformed),
            (KEY, FAKE_KEY),
            (SECRET, FAKE_SECRET),
            (RELAY, FAKE_RELAY),
        ],
    );
    assert_eq!(result.status.code(), Some(1));
    let report: Value = serde_json::from_str(&result.stdout).unwrap();
    assert_eq!(report["stop_reason"], "ownership_claim_refused");
    assert_eq!(report["identity"]["market_source"], "loopback-relay");
    assert_eq!(
        report["identity"]["execution_contract"]["relay_port"],
        port.parse::<u16>().unwrap()
    );
    assert_eq!(
        report["identity"]["execution_contract"]["drain_policy"],
        "cancel-owned-order"
    );
    assert_eq!(report["identity"]["plan_sha256"], plan_digest);
    assert!(report.get("ownership_claimed").is_some_and(Value::is_null));
    assert_eq!(report["operator_recovery_required"], true);
    assert_eq!(report["read_only_lease_released"], false);
}

#[test]
fn relay_selection_and_credentials_are_independent_and_never_fall_back() {
    let f = Fixture::new();
    let mut args = f.execute(&f.plan());
    let port = f.listener.local_addr().unwrap().port().to_string();
    let url = f.database();
    args.extend(["--relay-port".into(), port.clone()]);
    f.refuse(&args, &[(RELAY, FAKE_RELAY)], "relay port is required only");
    change(&mut args, "--market-source", "loopback-relay");
    let mut missing_port = args.clone();
    remove(&mut missing_port, "--relay-port");
    f.refuse(
        &missing_port,
        &[(RELAY, FAKE_RELAY)],
        "relay port is required only",
    );
    let mut zero = args.clone();
    change(&mut zero, "--relay-port", "0");
    f.refuse(&zero, &[(RELAY, FAKE_RELAY)], "relay port is required only");
    f.refuse(
        &args,
        &[(RUNTIME, &url), (KEY, FAKE_KEY), (SECRET, FAKE_SECRET)],
        "missing APEXES_FUTURES_DEMO_RELAY_TOKEN",
    );
    for token in [
        "short",
        "with spaces invalid",
        "comma,invalid",
        "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa,",
    ] {
        f.refuse(
            &args,
            &[(RELAY, token)],
            "invalid loopback relay configuration",
        );
    }
    f.refuse(
        &args,
        &[(RELAY, FAKE_RELAY)],
        "missing APEXES_FUTURES_DEMO_DATABASE_URL",
    );
    f.refuse(
        &args,
        &[
            (RELAY, FAKE_RELAY),
            (RUNTIME, &url),
            (KEY, FAKE_KEY),
            (SECRET, FAKE_SECRET),
        ],
        "credential or database identity invalid",
    );
    // Direct mode ignores relay credentials, never treats them as a fallback.
    remove(&mut args, "--relay-port");
    change(&mut args, "--market-source", "direct");
    f.refuse(
        &args,
        &[(RELAY, FAKE_RELAY)],
        "missing APEXES_FUTURES_DEMO_DATABASE_URL",
    );
}

#[test]
fn config_and_source_size_and_file_type_are_refused_before_execution() {
    let f = Fixture::new();
    let args = f.execute(&f.plan());
    let expected = "cannot be read within the configured bound";
    for bytes in [Vec::new(), vec![b' '; 64 * 1024 + 1]] {
        fs::write(&f.config, bytes).unwrap();
        f.refuse(&args, &[], expected);
    }
    f.write(&f.raw);
    for bytes in [Vec::new(), vec![b' '; 256 * 1024 + 1]] {
        fs::write(&f.source, bytes).unwrap();
        f.refuse(&args, &[], expected);
    }
    fs::remove_file(&f.source).unwrap();
    fs::create_dir(&f.source).unwrap();
    f.refuse(&args, &[], expected);
    fs::remove_dir(&f.source).unwrap();
    f.refuse(&args, &[], expected);
    fs::remove_file(&f.config).unwrap();
    fs::create_dir(&f.config).unwrap();
    f.refuse(&args, &[], expected);
    fs::remove_dir(&f.config).unwrap();
    f.refuse(&args, &[], expected);
}

#[cfg(unix)]
fn fifo(path: &std::path::Path) {
    use std::{ffi::CString, os::unix::ffi::OsStrExt};
    let c = CString::new(path.as_os_str().as_bytes()).unwrap();
    // SAFETY: c is a live, NUL-terminated pathname, and the fixture
    // owns the destination directory. No other pointer is passed.
    assert_eq!(unsafe { libc::mkfifo(c.as_ptr(), 0o600) }, 0);
}

#[cfg(unix)]
#[test]
fn named_pipes_with_no_writer_are_rejected_instead_of_hanging() {
    let f = Fixture::new();
    let args = f.execute(&f.plan());
    fs::remove_file(&f.config).unwrap();
    fifo(&f.config);
    f.refuse(
        &f.action("plan"),
        &[],
        "cannot be read within the configured bound",
    );
    f.refuse(&args, &[], "cannot be read within the configured bound");
    fs::remove_file(&f.config).unwrap();
    f.write(&f.raw);
    fs::remove_file(&f.source).unwrap();
    fifo(&f.source);
    f.refuse(
        &f.action("plan"),
        &[],
        "cannot be read within the configured bound",
    );
    f.refuse(&args, &[], "cannot be read within the configured bound");
}
