//! Actual finite inbox operator, including separately scoped audit credentials.
//! No external broker or credentials are used by these tests.
#![cfg(unix)]

use apexes_core::{MarketEvent, TradeEvent, Venue};
use apexes_message_bus::{
    durable::{DurablePublisher, DurableScope, MAX_EVENT_BYTES},
    inbox::ConsumerInbox,
    jetstream::JetStreamPublisher,
    jetstream_consumer::JetStreamConsumer,
};
use async_nats::jetstream::{
    consumer::{PullConsumer, pull},
    stream::{Config, DiscardPolicy, StorageType, Stream},
};
use rust_decimal_macros::dec;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    fs,
    net::TcpListener,
    path::{Path, PathBuf},
    process::{Child, Command, Output, Stdio},
    time::Duration,
};

const STREAM: &str = "binance-testnet-audit-fixture";
const PRODUCER: &str = "binance-testnet-audit-feed";
const DURABLE: &str = "audit-worker";
const PASSWORD: &str = "isolated-fixture-password";
const POLICY: &str = "policy_reader";
const AUDIT: &str = "retained_reader";
const ADMIN: &str = "fixture_admin";
const ACK: &str = "--inspect-ack-floor";
const PREFIX: &str = "--inspect-retained-prefix";

struct Server(Child);
impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

struct Broker {
    _server: Server,
    _root: tempfile::TempDir,
    client: async_nats::Client,
    url: String,
}

impl Broker {
    async fn start() -> Self {
        let executable = std::env::var_os("APEXES_TEST_NATS_SERVER")
            .expect("explicit isolated NATS executable required");
        let root = tempfile::tempdir().unwrap();
        let port = TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port();
        let url = format!("nats://127.0.0.1:{port}");
        // Read-only principals may subscribe only to their own replies.
        // Neither is granted a pull, ACK, application publish, create,
        // update, delete, or administrative request permission.
        let info = [
            format!("$JS.API.STREAM.INFO.{STREAM}"),
            format!("$JS.API.CONSUMER.INFO.{STREAM}.{DURABLE}"),
        ];
        let mut retained = info.to_vec();
        retained.push(format!("$JS.API.STREAM.MSG.GET.{STREAM}"));
        let user = |name: &str, allow: &[String]| {
            json!({
                "user": name, "password": PASSWORD,
                "permissions": {
                    "publish": {"allow": allow},
                    "subscribe": {"allow": [format!("_INBOX.apexes.{name}.>")]}
                }
            })
        };
        let cfg = json!({
            "host": "127.0.0.1", "port": port,
            "authorization": {"users": [
                {"user": ADMIN, "password": PASSWORD},
                user(POLICY, &info), user(AUDIT, &retained),
            ]},
            "jetstream": {
                "store_dir": root.path().join("store"),
                "max_mem_store": 16*1024*1024, "max_file_store": 64*1024*1024,
            }
        });
        let path = root.path().join("server.conf");
        // JSON-like NATS configuration syntax, with unquoted field names
        // where the server parser expects them; quoted ACL subjects remain
        // literal and the only supplied secrets are synthetic.
        fs::write(&path, serde_json::to_vec_pretty(&cfg).unwrap()).unwrap();
        let mut server = Server(
            Command::new(executable)
                .arg("-c")
                .arg(&path)
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .spawn()
                .unwrap(),
        );
        let client = tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                assert!(
                    server.0.try_wait().unwrap().is_none(),
                    "isolated broker exited"
                );
                match async_nats::ConnectOptions::with_user_and_password(
                    ADMIN.into(),
                    PASSWORD.into(),
                )
                .connection_timeout(Duration::from_millis(300))
                .max_reconnects(1)
                .ignore_discovered_servers()
                .connect(url.as_str())
                .await
                {
                    Ok(client) => break client,
                    Err(_) => tokio::time::sleep(Duration::from_millis(100)).await,
                }
            }
        })
        .await
        .expect("isolated broker ready");
        Self {
            _server: server,
            _root: root,
            client,
            url,
        }
    }

    async fn stream(&self) -> Stream {
        let scope = scope();
        let stream = async_nats::jetstream::new(self.client.clone())
            .create_stream(Config {
                name: STREAM.into(),
                subjects: vec![scope.subject(), other_scope().subject()],
                storage: StorageType::File,
                discard: DiscardPolicy::New,
                max_messages: 32,
                max_bytes: 2 * 1024 * 1024,
                max_age: Duration::from_secs(3600),
                max_message_size: MAX_EVENT_BYTES as i32,
                duplicate_window: Duration::from_secs(60),
                num_replicas: 1,
                ..Default::default()
            })
            .await
            .unwrap();
        stream
            .create_consumer(pull::Config {
                durable_name: Some(DURABLE.into()),
                filter_subject: scope.subject(),
                ack_wait: Duration::from_secs(1),
                max_ack_pending: 1,
                max_deliver: -1,
                ..Default::default()
            })
            .await
            .unwrap();
        stream
    }

    async fn state(&self) -> Value {
        let stream = async_nats::jetstream::new(self.client.clone())
            .get_stream(STREAM)
            .await
            .unwrap();
        let worker: PullConsumer = stream.get_consumer(DURABLE).await.unwrap();
        let c = worker.cached_info();
        let s = &stream.cached_info().state;
        json!({
            "messages": s.messages, "bytes": s.bytes,
            "first_sequence": s.first_sequence, "last_sequence": s.last_sequence,
            "ack_consumer": c.ack_floor.consumer_sequence,
            "ack_stream": c.ack_floor.stream_sequence,
            "delivered_consumer": c.delivered.consumer_sequence,
            "delivered_stream": c.delivered.stream_sequence,
            "waiting": c.num_waiting, "ack_pending": c.num_ack_pending,
            "redelivered": c.num_redelivered, "pending": c.num_pending,
        })
    }
}

fn scope() -> DurableScope {
    DurableScope::new(
        STREAM.into(),
        PRODUCER.into(),
        Venue::Binance,
        "BTCUSDT".into(),
    )
    .unwrap()
}

fn other_scope() -> DurableScope {
    DurableScope::new(
        STREAM.into(),
        "binance-testnet-other-fixture".into(),
        Venue::Binance,
        "BTCUSDT".into(),
    )
    .unwrap()
}

fn event(id: &str) -> MarketEvent {
    MarketEvent::Trade(TradeEvent {
        symbol: "BTCUSDT".into(),
        venue: Venue::Binance,
        price: dec!(100.50),
        quantity: dec!(0.01),
        side: None,
        trade_id: Some(id.into()),
        timestamp: chrono::DateTime::from_timestamp(1700000000, 0).unwrap(),
    })
}

fn selection(local: &Path) -> Value {
    json!({
        "network":"testnet", "symbol":"BTCUSDT",
        "stream":STREAM, "producer":PRODUCER, "durable":DURABLE,
        "inbox_dir":local, "prefix_count":3,
    })
}

fn write_config(path: &Path, config: &Value) {
    fs::write(path, serde_json::to_vec(config).unwrap()).unwrap();
}

fn run(config: &Path, args: &[&str], auth: Option<(&str, &str)>) -> Output {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_apexes-jetstream-inbox"));
    cmd.env_clear().arg("--config").arg(config).args(args);
    if let Some((url, user)) = auth {
        cmd.env("APEXES_INBOX_NATS_URL", url)
            .env("APEXES_INBOX_NATS_USER", user)
            .env("APEXES_INBOX_NATS_PASSWORD", PASSWORD);
    }
    let output = cmd.output().unwrap();
    assert!(!String::from_utf8_lossy(&output.stdout).contains(PASSWORD));
    assert!(!String::from_utf8_lossy(&output.stderr).contains(PASSWORD));
    output
}

fn broker_run(config: &Path, action: &str, broker: &Broker, user: &str) -> Output {
    run(
        config,
        &[action, "--timeout-seconds", "3"],
        Some((&broker.url, user)),
    )
}

fn receipt(output: &Output, version: &str) -> Value {
    assert!(
        output.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    // async-nats can emit nonsecret connection diagnostics on stderr;
    // stdout, however, must be exactly one parseable evidence object.
    let v: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(v["version"], version);
    assert_eq!(v["stream"], STREAM);
    assert_eq!(v["producer"], PRODUCER);
    assert_eq!(v["symbol"], "BTCUSDT");
    assert_eq!(v["durable"], DURABLE);
    assert_eq!(v["network"], "testnet");
    for flag in [
        "pull_attempted",
        "ack_attempted",
        "broker_provenance_verified",
    ] {
        assert_eq!(v[flag], false, "{flag}");
    }
    v
}

fn audit_receipt(output: &Output, version: &str) -> Value {
    let v = receipt(output, version);
    assert_eq!(v["point_in_time_only"], true);
    for flag in [
        "complete_ack_history_verified",
        "distributed_ownership_verified",
        "durable_ack_survival_verified",
        "resume_authorized",
        "cleanup_authorized",
        "journal_mutated",
        "staging_removed",
    ] {
        assert_eq!(v[flag], false, "{flag}");
    }
    v["observation"].clone()
}

fn refused(output: &Output, expected: Option<&str>) {
    assert!(!output.status.success());
    assert!(output.stdout.is_empty(), "refusal emitted evidence");
    if let Some(message) = expected {
        assert!(
            String::from_utf8_lossy(&output.stderr).contains(message),
            "stderr: {}",
            String::from_utf8_lossy(&output.stderr)
        );
    }
}

struct Local {
    _root: tempfile::TempDir,
    dir: PathBuf,
    config_path: PathBuf,
    config: Value,
}

impl Local {
    fn new() -> Self {
        let root = tempfile::tempdir().unwrap();
        let dir = root.path().join("inbox");
        fs::create_dir(&dir).unwrap();
        let config_path = root.path().join("selection.json");
        let config = selection(&dir);
        write_config(&config_path, &config);
        Self {
            _root: root,
            dir,
            config_path,
            config,
        }
    }
    fn write(&self) {
        write_config(&self.config_path, &self.config);
    }
    fn bytes(&self) -> (Vec<u8>, Vec<u8>) {
        (
            fs::read(self.dir.join("consumer.json")).unwrap(),
            fs::read(self.dir.join(".consumer.tmp")).unwrap(),
        )
    }
    fn stage(&self) -> (Vec<u8>, Vec<u8>) {
        fs::write(
            self.dir.join(".consumer.tmp"),
            b"independently retained uncertain stage",
        )
        .unwrap();
        self.bytes()
    }
    async fn seed(&mut self, broker: &Broker, ack_final: bool) {
        // Obtain policy through the real read-only CLI using INFO-only
        // credentials. No local journal exists yet.
        let policy = receipt(
            &broker_run(&self.config_path, "--inspect-policy", broker, POLICY),
            "apexes-jetstream-consumer-policy-observation-v1",
        );
        assert_eq!(policy["journal_opened"], false);
        assert_eq!(policy["independent_selection_matched"], false);
        assert_eq!(fs::read_dir(&self.dir).unwrap().count(), 0);
        self.config["policy_sha256"] = policy["policy_sha256"].clone();
        self.write();
        let pin = self.config["policy_sha256"].as_str().unwrap();
        let mut inbox =
            ConsumerInbox::create_pinned(&self.dir, scope(), DURABLE.into(), pin).unwrap();
        let mut consumer = JetStreamConsumer::bind_guarded_pinned(
            broker.client.clone(),
            scope(),
            DURABLE.into(),
            Duration::from_secs(3),
            pin,
        )
        .await
        .unwrap();
        let publisher =
            JetStreamPublisher::new(broker.client.clone(), Duration::from_secs(3)).unwrap();
        for seq in 1..=3 {
            publisher
                .publish(
                    &other_scope()
                        .prepare(seq, event(&format!("other-{seq}")))
                        .unwrap(),
                )
                .await
                .unwrap();
            let ack = publisher
                .publish(
                    &scope()
                        .prepare(seq, event(&format!("event-{seq}")))
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(ack.stream_sequence, seq * 2);
            let delivery = consumer.next().await.unwrap().unwrap();
            if seq < 3 || ack_final {
                inbox.commit_and_ack(delivery).await.unwrap();
            } else {
                inbox.commit(&delivery).unwrap();
            }
        }
        let checkpoint = inbox.prefix_checkpoint(3).unwrap();
        drop(inbox);
        drop(consumer);
        self.stage();
        // Observe prefix without *any* broker environment, preserving stage.
        let result = receipt(
            &run(
                &self.config_path,
                &["--inspect-prefix", "--checkpoint-count", "3"],
                None,
            ),
            "apexes-inbox-prefix-observation-v1",
        );
        assert_eq!(
            result["checkpoint"],
            serde_json::to_value(checkpoint).unwrap()
        );
        assert_eq!(result["staging_present"], true);
        assert_eq!(result["journal_mutated"], false);
        assert_eq!(result["prior_checkpoint_matched"], false);
        self.config["prefix_checkpoint"] = result["checkpoint"].clone();
        self.write();
    }
}

/// Cross-language comparison with actual stdout, not synthesized receipts.
fn independent_review(local: &Local, floor: &Output, prefix: &Output) {
    let local_stdout = run(
        &local.config_path,
        &["--inspect-prefix", "--checkpoint-count", "3"],
        None,
    );
    assert!(local_stdout.status.success());
    let evidence = tempfile::tempdir().unwrap();
    let checkpoint = &local.config["prefix_checkpoint"];
    let count = checkpoint["count"].as_u64().unwrap().to_string();
    let manifest = Path::new(env!("CARGO_MANIFEST_DIR"));
    let script = manifest.join("../../scripts/review_jetstream_inbox_audit.py");
    let mut cmd = Command::new("python3");
    cmd.arg("-B").arg(script);
    // Copy the exact committed bytes into an isolated evidence directory;
    // the offline reviewer never reads a live runtime journal.
    for (role, bytes) in [
        (
            "snapshot",
            fs::read(local.dir.join("consumer.json")).unwrap(),
        ),
        ("local", local_stdout.stdout.clone()),
        ("ack", floor.stdout.clone()),
        ("retained", prefix.stdout.clone()),
    ] {
        let path = evidence.path().join(role);
        fs::write(&path, &bytes).unwrap();
        cmd.arg(format!("--{role}"))
            .arg(path)
            .arg(format!("{:x}", Sha256::digest(&bytes)));
    }
    for (role, output) in [
        ("local", &local_stdout),
        ("ack", floor),
        ("retained", prefix),
    ] {
        cmd.arg(format!("--{role}-exit"))
            .arg(output.status.code().unwrap().to_string());
    }
    cmd.args([
        "--network",
        "testnet",
        "--symbol",
        "BTCUSDT",
        "--stream",
        STREAM,
        "--producer",
        PRODUCER,
        "--durable",
        DURABLE,
        "--policy-sha256",
        local.config["policy_sha256"].as_str().unwrap(),
        "--checkpoint-count",
        &count,
        "--checkpoint-sha256",
        checkpoint["sha256"].as_str().unwrap(),
    ]);
    let output = cmd.output().unwrap();
    assert!(
        output.status.success(),
        "offline review refused actual CLI evidence: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let result: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(result["version"], "apexes-inbox-audit-offline-review-v1");
    assert_eq!(result["local_checkpoint_recomputed"], true);
    assert_eq!(result["recorded_payload_hashes_match"], true);
    assert_eq!(result["recorded_progress_agrees"], true);
    assert_eq!(result["retained_floor_producer_sequence"], 2);
    assert_eq!(result["retained_rows"].as_array().unwrap().len(), 3);
    assert_eq!(result["resume_authorized"], false);
    assert_eq!(result["independent_execution_verified"], false);
}

#[test]
fn actual_audit_admission_refuses_missing_selections_before_connecting() {
    let mut local = Local::new();
    for action in [ACK, PREFIX] {
        refused(
            &run(
                &local.config_path,
                &[action, "--timeout-seconds", "3"],
                None,
            ),
            Some("independent policy pin required"),
        );
    }
    local.config["policy_sha256"] = json!("a".repeat(64));
    local.write();
    for action in [ACK, PREFIX] {
        refused(
            &run(
                &local.config_path,
                &[action, "--timeout-seconds", "3"],
                None,
            ),
            Some("independent prefix checkpoint required"),
        );
    }
    local.config["prefix_checkpoint"] = json!({"count":1,"sha256":"b".repeat(64)});
    local.write();
    for action in [ACK, PREFIX] {
        let result = run(
            &local.config_path,
            &[action, "--timeout-seconds", "3"],
            None,
        );
        refused(&result, None);
        assert!(
            !String::from_utf8_lossy(&result.stderr).contains("missing explicit NATS endpoint")
        );
    }
    assert_eq!(fs::read_dir(&local.dir).unwrap().count(), 0);
}

#[tokio::test]
#[ignore = "requires pinned isolated NATS; scripts/check_jetstream.sh --rust"]
async fn actual_audits_with_read_only_principals_preserve_stage_and_ack_progress() {
    let broker = Broker::start().await;
    let _stream = broker.stream().await;
    let mut local = Local::new();
    local.seed(&broker, false).await;
    let raw = local.bytes();
    let state = broker.state().await;
    assert_eq!(state["ack_stream"], 4);
    assert_eq!(state["ack_pending"], 1);
    let floor_output = broker_run(&local.config_path, ACK, &broker, AUDIT);
    let floor = audit_receipt(&floor_output, "apexes-inbox-ack-floor-observation-v1");
    assert_eq!(floor["policy_sha256"], local.config["policy_sha256"]);
    assert_eq!(floor["checkpoint"], local.config["prefix_checkpoint"]);
    assert_eq!(floor["retained_producer_sequence"], 2);
    assert_eq!(floor["progress"]["ack_floor_stream_sequence"], 4);
    assert_eq!(floor["committed_high_water"], 3);
    assert_eq!(floor["staging_present"], true);
    assert_eq!(floor["floor_within_independent_checkpoint"], true);
    let prefix_output = broker_run(&local.config_path, PREFIX, &broker, AUDIT);
    let prefix = audit_receipt(
        &prefix_output,
        "apexes-inbox-retained-prefix-observation-v1",
    );
    assert_eq!(prefix["checkpoint"], local.config["prefix_checkpoint"]);
    assert_eq!(prefix["ack_floor_mapped_producer_sequence"], 2);
    assert_eq!(prefix["committed_high_water"], 3);
    assert_eq!(prefix["staging_present"], true);
    for (i, row) in prefix["rows"].as_array().unwrap().iter().enumerate() {
        let sequence = i as u64 + 1;
        assert_eq!(row["producer_sequence"], sequence);
        assert_eq!(row["stream_sequence"], sequence * 2);
        let payload = scope()
            .prepare(sequence, event(&format!("event-{sequence}")))
            .unwrap();
        assert_eq!(
            row["payload_sha256"],
            format!("{:x}", Sha256::digest(payload.payload()))
        );
    }
    assert_eq!(prefix["rows"].as_array().unwrap().len(), 3);
    independent_review(&local, &floor_output, &prefix_output);
    assert_eq!(local.bytes(), raw);
    assert_eq!(broker.state().await, state);
    // INFO-only credentials can observe the selected policy but cannot
    // read raw retained messages. No privileged fallback is attempted.
    let observed = receipt(
        &broker_run(&local.config_path, "--inspect-policy", &broker, POLICY),
        "apexes-jetstream-consumer-policy-observation-v1",
    );
    assert_eq!(observed["independent_selection_matched"], true);
    assert_eq!(observed["policy_sha256"], local.config["policy_sha256"]);
    for action in [ACK, PREFIX] {
        refused(
            &broker_run(&local.config_path, action, &broker, POLICY),
            None,
        );
        assert_eq!(local.bytes(), raw);
        assert_eq!(broker.state().await, state);
    }
}

#[tokio::test]
#[ignore = "requires pinned isolated NATS; scripts/check_jetstream.sh --rust"]
async fn actual_audits_refuse_missing_or_changed_history_without_repair() {
    let broker = Broker::start().await;
    let stream = broker.stream().await;
    let mut local = Local::new();
    local.seed(&broker, true).await;
    let raw = local.bytes();
    let before = broker.state().await;
    let original = local.config.clone();
    for key in ["policy_sha256", "prefix_checkpoint"] {
        let mut changed = original.clone();
        changed.as_object_mut().unwrap().remove(key);
        write_config(&local.config_path, &changed);
        for action in [ACK, PREFIX] {
            refused(
                &broker_run(&local.config_path, action, &broker, AUDIT),
                None,
            );
            assert_eq!(local.bytes(), raw);
            assert_eq!(broker.state().await, before);
        }
    }
    let mut changed = original.clone();
    changed["prefix_checkpoint"]["sha256"] = json!("f".repeat(64));
    write_config(&local.config_path, &changed);
    for action in [ACK, PREFIX] {
        refused(
            &run(
                &local.config_path,
                &[action, "--timeout-seconds", "3"],
                None,
            ),
            Some("independently selected inbox checkpoint differs"),
        );
    }
    local.write();
    // Hold an independently selected local journal through the existing
    // lock, without cleaning the staged bytes. Both subprocesses refuse.
    let checkpoint = serde_json::from_value(original["prefix_checkpoint"].clone()).unwrap();
    let held = apexes_message_bus::inbox::AckFloorAudit::open(
        &local.dir,
        scope(),
        DURABLE.into(),
        original["policy_sha256"].as_str().unwrap(),
        &checkpoint,
    )
    .unwrap();
    for action in [ACK, PREFIX] {
        let result = run(
            &local.config_path,
            &[action, "--timeout-seconds", "3"],
            None,
        );
        refused(&result, None);
        assert!(
            !String::from_utf8_lossy(&result.stderr).contains("missing explicit NATS endpoint")
        );
    }
    drop(held);
    assert_eq!(local.bytes(), raw);
    assert_eq!(broker.state().await, before);
    // Earlier selected message is gone, while the floor remains retained.
    assert!(stream.delete_message(2).await.unwrap());
    let after = broker.state().await;
    assert_eq!(after["ack_stream"], 6);
    let floor = audit_receipt(
        &broker_run(&local.config_path, ACK, &broker, AUDIT),
        "apexes-inbox-ack-floor-observation-v1",
    );
    assert_eq!(floor["retained_producer_sequence"], 3);
    refused(
        &broker_run(&local.config_path, PREFIX, &broker, AUDIT),
        Some("retained prefix producer sequence or exact local bytes differ"),
    );
    assert_eq!(local.bytes(), raw);
    assert_eq!(broker.state().await, after);
    assert!(stream.delete_message(6).await.unwrap());
    let after = broker.state().await;
    refused(
        &broker_run(&local.config_path, ACK, &broker, AUDIT),
        Some("selected ACK floor retained message unavailable"),
    );
    refused(
        &broker_run(&local.config_path, PREFIX, &broker, AUDIT),
        None,
    );
    assert_eq!(local.bytes(), raw);
    assert_eq!(broker.state().await, after);
}
