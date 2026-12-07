//! Actual finite inbox operator, including separately scoped audit credentials.
//! No external broker or credentials are used by these tests.
#![cfg(unix)]

use apexes_core::{MarketEvent, TradeEvent, Venue};
use apexes_message_bus::{
    durable::{DurablePublisher, DurableScope, MAX_EVENT_BYTES},
    inbox::{CommitOutcome, ConsumerInbox},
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
        let (server, client) = Self::launch(executable, &path, &url).await;
        Self {
            _server: server,
            _root: root,
            client,
            url,
        }
    }

    async fn launch(
        executable: std::ffi::OsString,
        path: &Path,
        url: &str,
    ) -> (Server, async_nats::Client) {
        let mut server = Server(
            Command::new(executable)
                .arg("-c")
                .arg(path)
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
                .connect(url)
                .await
                {
                    Ok(client) => break client,
                    Err(_) => tokio::time::sleep(Duration::from_millis(100)).await,
                }
            }
        })
        .await
        .expect("isolated broker ready");
        (server, client)
    }

    async fn restart(&mut self) {
        // Terminate only the explicitly spawned disposable fixture process.
        // SIGTERM allows the server to flush its file-backed state. This
        // is controlled restart qualification, not abrupt-crash survival.
        let status = Command::new("kill")
            .arg("-TERM")
            .arg(self._server.0.id().to_string())
            .status()
            .unwrap();
        assert!(status.success());
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                if let Some(status) = self._server.0.try_wait().unwrap() {
                    assert!(status.success(), "controlled broker shutdown: {status}");
                    break;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .expect("controlled broker shutdown timed out");
        let executable = std::env::var_os("APEXES_TEST_NATS_SERVER").unwrap();
        let (server, client) = Self::launch(
            executable,
            &self._root.path().join("server.conf"),
            &self.url,
        )
        .await;
        self._server = server;
        self.client = client;
        // No stream/consumer creation on restart: the original file store
        // must expose the originally selected stream and durable.
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                if let Ok(stream) = async_nats::jetstream::new(self.client.clone())
                    .get_stream(STREAM)
                    .await
                {
                    if stream.get_consumer::<pull::Config>(DURABLE).await.is_ok() {
                        break;
                    }
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .expect("original stream and durable not recovered");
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
        self.seed_with_stage(broker, ack_final, true).await;
    }
    async fn seed_with_stage(&mut self, broker: &Broker, ack_final: bool, stage: bool) {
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
        if stage {
            self.stage();
        }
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
        assert_eq!(result["staging_present"], stage);
        assert_eq!(result["journal_mutated"], false);
        assert_eq!(result["prior_checkpoint_matched"], false);
        self.config["prefix_checkpoint"] = result["checkpoint"].clone();
        self.write();
    }
}

fn append_selected_args(cmd: &mut Command, local: &Local) {
    let checkpoint = &local.config["prefix_checkpoint"];
    let count = checkpoint["count"].as_u64().unwrap().to_string();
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
}

fn offline_command(name: &str) -> Command {
    let manifest = Path::new(env!("CARGO_MANIFEST_DIR"));
    let mut cmd = Command::new("python3");
    cmd.arg("-B").arg(manifest.join("../../scripts").join(name));
    // Preserve PATH for the interpreter, but never let broker credentials
    // enter the offline subprocess environment.
    for key in [
        "APEXES_INBOX_NATS_URL",
        "APEXES_INBOX_NATS_USER",
        "APEXES_INBOX_NATS_PASSWORD",
    ] {
        cmd.env_remove(key);
    }
    cmd
}

fn offline_result(cmd: &mut Command) -> Value {
    let output = cmd.output().unwrap();
    assert!(
        output.status.success(),
        "offline process refused: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(!String::from_utf8_lossy(&output.stdout).contains(PASSWORD));
    serde_json::from_slice(&output.stdout).unwrap()
}

fn capture_bundle(local: &Local, broker: &Broker, parent: &Path, name: &str) -> (PathBuf, String) {
    capture_bundle_with_floor(local, broker, parent, name, 3)
}

fn observed_journal(local: &Local) -> (Vec<u8>, Option<Vec<u8>>) {
    let stage = match fs::read(local.dir.join(".consumer.tmp")) {
        Ok(raw) => Some(raw),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
        Err(error) => panic!("unexpected staging read error: {error}"),
    };
    (fs::read(local.dir.join("consumer.json")).unwrap(), stage)
}

fn capture_bundle_with_floor(
    local: &Local,
    broker: &Broker,
    parent: &Path,
    name: &str,
    expected_floor: u64,
) -> (PathBuf, String) {
    let original = observed_journal(local);
    let local_output = run(
        &local.config_path,
        &["--inspect-prefix", "--checkpoint-count", "3"],
        None,
    );
    let floor = broker_run(&local.config_path, ACK, broker, AUDIT);
    let prefix = broker_run(&local.config_path, PREFIX, broker, AUDIT);
    receipt(&local_output, "apexes-inbox-prefix-observation-v1");
    let floor_observation = audit_receipt(&floor, "apexes-inbox-ack-floor-observation-v1");
    let prefix_observation = audit_receipt(&prefix, "apexes-inbox-retained-prefix-observation-v1");
    assert_eq!(
        floor_observation["retained_producer_sequence"],
        expected_floor
    );
    assert_eq!(
        prefix_observation["ack_floor_mapped_producer_sequence"],
        expected_floor
    );
    assert_eq!(prefix_observation["rows"].as_array().unwrap().len(), 3);
    assert_eq!(observed_journal(local), original);

    let source = parent.join(format!("{name}-source"));
    fs::create_dir(&source).unwrap();
    let destination = parent.join(name);
    let mut cmd = offline_command("jetstream_inbox_audit_bundle.py");
    cmd.arg("publish").arg("--destination").arg(&destination);
    for (role, bytes) in [
        ("snapshot", original.0.clone()),
        ("local", local_output.stdout.clone()),
        ("ack", floor.stdout.clone()),
        ("retained", prefix.stdout.clone()),
    ] {
        let path = source.join(role);
        fs::write(&path, &bytes).unwrap();
        cmd.arg(format!("--{role}"))
            .arg(&path)
            .arg(format!("{:x}", Sha256::digest(&bytes)));
    }
    for (role, output) in [
        ("local", &local_output),
        ("ack", &floor),
        ("retained", &prefix),
    ] {
        cmd.arg(format!("--{role}-exit"))
            .arg(output.status.code().unwrap().to_string());
    }
    append_selected_args(&mut cmd, local);
    let result = offline_result(&mut cmd);
    assert_eq!(result["recorded_review_recomputed"], true);
    assert_eq!(result["review"]["recorded_progress_agrees"], true);
    assert_eq!(
        result["review"]["retained_floor_producer_sequence"],
        expected_floor
    );
    assert_eq!(result["physical_multi_host_qualified"], false);
    assert_eq!(result["resume_authorized"], false);
    let pin = result["manifest_sha256"].as_str().unwrap().to_owned();
    let mut verify = offline_command("jetstream_inbox_audit_bundle.py");
    verify
        .arg("review")
        .arg("--bundle")
        .arg(&destination)
        .arg("--manifest-sha256")
        .arg(&pin);
    append_selected_args(&mut verify, local);
    assert_eq!(offline_result(&mut verify), result);
    assert_eq!(observed_journal(local), original);
    (destination, pin)
}

fn compare_bundles(
    local: &Local,
    before: &(PathBuf, String),
    after: &(PathBuf, String),
) -> Command {
    let mut cmd = offline_command("compare_jetstream_inbox_quiescent.py");
    cmd.arg("--before")
        .arg(&before.0)
        .arg(&before.1)
        .arg("--after")
        .arg(&after.0)
        .arg(&after.1);
    append_selected_args(&mut cmd, local);
    cmd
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

#[tokio::test]
#[ignore = "requires pinned isolated NATS; scripts/check_jetstream.sh --rust"]
async fn actual_quiescent_audit_bundles_match_after_controlled_broker_restart() {
    let mut broker = Broker::start().await;
    let _stream = broker.stream().await;
    let mut local = Local::new();
    local.seed(&broker, true).await;
    let original = local.bytes();
    let state = broker.state().await;
    assert_eq!(state["messages"], 6);
    assert_eq!(state["ack_stream"], 6);
    assert_eq!(state["ack_pending"], 0);
    assert_eq!(state["pending"], 0);
    let evidence = tempfile::tempdir().unwrap();
    let before = capture_bundle(&local, &broker, evidence.path(), "before");
    assert_eq!(broker.state().await, state);

    broker.restart().await;
    assert_eq!(broker.state().await, state);
    let after = capture_bundle(&local, &broker, evidence.path(), "after");
    assert_eq!(broker.state().await, state);
    assert_eq!(local.bytes(), original);

    let result = offline_result(&mut compare_bundles(&local, &before, &after));
    assert_eq!(result["version"], "apexes-inbox-quiescent-comparison-v1");
    assert_eq!(result["recorded_quiescent_prefix_agrees"], true);
    assert_eq!(result["recorded_progress"]["ack_floor_stream_sequence"], 6);
    assert_eq!(result["retained_rows"].as_array().unwrap().len(), 3);
    assert_eq!(result["staging_present"], true);
    for flag in [
        "restart_occurred_verified",
        "durable_ack_survival_verified",
        "physical_multi_host_qualified",
        "resume_authorized",
        "cleanup_authorized",
    ] {
        assert_eq!(result[flag], false, "{flag}");
    }

    // The same retained bytes still support independent review after the
    // broker is changed, but cannot be mistaken for a fresh observation.
    let stream = async_nats::jetstream::new(broker.client.clone())
        .get_stream(STREAM)
        .await
        .unwrap();
    assert!(stream.delete_message(2).await.unwrap());
    let changed_state = broker.state().await;
    assert_eq!(changed_state["ack_stream"], 6);
    audit_receipt(
        &broker_run(&local.config_path, ACK, &broker, AUDIT),
        "apexes-inbox-ack-floor-observation-v1",
    );
    refused(
        &broker_run(&local.config_path, PREFIX, &broker, AUDIT),
        Some("retained prefix producer sequence or exact local bytes differ"),
    );
    assert_eq!(broker.state().await, changed_state);
    assert_eq!(local.bytes(), original);
    // A corrupted transferred member cannot be laundered by the old pin.
    let changed = after.0.join("retained.json");
    let mut bytes = fs::read(&changed).unwrap();
    bytes.push(b' ');
    fs::write(changed, bytes).unwrap();
    refused(
        &compare_bundles(&local, &before, &after).output().unwrap(),
        Some("quiescent inbox comparison refused"),
    );
}

#[tokio::test]
#[ignore = "requires pinned isolated NATS; scripts/check_jetstream.sh --rust"]
async fn actual_committed_pending_tail_replayed_once_after_controlled_restart() {
    let mut broker = Broker::start().await;
    let _stream = broker.stream().await;
    let mut local = Local::new();
    // No uncertain staging in this synthetic fixture. The read-only
    // observations must never be used to authorize production recovery.
    local.seed_with_stage(&broker, false, false).await;
    let original = observed_journal(&local);
    assert!(original.1.is_none());
    let initial = broker.state().await;
    assert_eq!(initial["messages"], 6);
    assert_eq!(initial["ack_stream"], 4);
    assert_eq!(initial["ack_pending"], 1);
    assert_eq!(initial["pending"], 0);
    let evidence = tempfile::tempdir().unwrap();
    let before = capture_bundle_with_floor(&local, &broker, evidence.path(), "before", 2);
    assert_eq!(broker.state().await, initial);

    broker.restart().await;
    let restarted = broker.state().await;
    assert_eq!(restarted["ack_stream"], 4);
    assert_eq!(restarted["ack_pending"], 1);
    assert_eq!(restarted["pending"], 0);
    assert_eq!(restarted["messages"], 6);
    assert_eq!(observed_journal(&local), original);
    let _restarted = capture_bundle_with_floor(&local, &broker, evidence.path(), "restarted", 2);
    assert_eq!(broker.state().await, restarted);

    // A deliberately privileged fixture operation, independent of the
    // audit commands, rebinds the same durable and original journal.
    let policy = local.config["policy_sha256"].as_str().unwrap();
    let checkpoint = serde_json::from_value(local.config["prefix_checkpoint"].clone()).unwrap();
    let mut inbox = ConsumerInbox::open_checkpointed(
        &local.dir,
        scope(),
        DURABLE.into(),
        Some(policy),
        &checkpoint,
    )
    .unwrap();
    let mut consumer = JetStreamConsumer::bind_guarded_pinned(
        broker.client.clone(),
        scope(),
        DURABLE.into(),
        Duration::from_secs(3),
        policy,
    )
    .await
    .unwrap();
    inbox.verify_consumer(&consumer).unwrap();
    let delivery = tokio::time::timeout(Duration::from_secs(12), async {
        loop {
            if let Some(delivery) = consumer.next().await.unwrap() {
                // A delivery borrows the consumer; commit it inside the loop.
                assert_eq!(delivery.sequence(), 3);
                assert_eq!(delivery.stream_sequence(), 6);
                assert!(delivery.deliveries() >= 2);
                break inbox.commit_and_ack_observed(delivery).await.unwrap();
            }
        }
    })
    .await
    .expect("pending tail was not redelivered");
    assert_eq!(delivery.outcome, CommitOutcome::AlreadyCommitted);
    assert_eq!(delivery.producer_sequence, 3);
    assert_eq!(delivery.stream_sequence, 6);
    assert_eq!(delivery.committed_high_water, 3);
    assert_eq!(inbox.prefix_checkpoint(3).unwrap(), checkpoint);
    assert_eq!(inbox.high_water().unwrap(), 3);
    assert!(consumer.next().await.unwrap().is_none());
    drop(inbox);
    drop(consumer);
    assert_eq!(observed_journal(&local), original);

    let final_state = broker.state().await;
    assert_eq!(final_state["messages"], 6);
    assert_eq!(final_state["ack_stream"], 6);
    assert_eq!(final_state["ack_pending"], 0);
    assert_eq!(final_state["pending"], 0);
    let after = capture_bundle_with_floor(&local, &broker, evidence.path(), "after", 3);
    assert_eq!(broker.state().await, final_state);
    let mut cmd = offline_command("compare_jetstream_inbox_pending_tail.py");
    cmd.arg("--before")
        .arg(&before.0)
        .arg(&before.1)
        .arg("--after")
        .arg(&after.0)
        .arg(&after.1);
    append_selected_args(&mut cmd, &local);
    let result = offline_result(&mut cmd);
    assert_eq!(result["recorded_pending_tail_to_acknowledged"], true);
    assert_eq!(result["selected_tail"]["stream_sequence"], 6);
    assert_eq!(result["committed_snapshot_unchanged"], true);
    assert!(
        result["additional_recorded_consumer_deliveries"]
            .as_u64()
            .unwrap()
            >= 1
    );
    for flag in [
        "restart_occurred_verified",
        "redelivery_identity_independently_verified",
        "causal_ack_verified",
        "physical_multi_host_qualified",
        "resume_authorized",
    ] {
        assert_eq!(result[flag], false, "{flag}");
    }
    assert_eq!(observed_journal(&local), original);
}
