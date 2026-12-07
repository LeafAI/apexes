//! The actual capture binary must reconcile and exit, never subscribe or publish.
#![cfg(unix)]

use apexes_core::{MarketEvent, TradeEvent, Venue};
use apexes_message_bus::{
    durable::{DurablePublisher, DurableScope, MAX_EVENT_BYTES, PreparedEvent, PublishReceipt},
    jetstream::JetStreamPublisher,
    outbox::ProducerOutbox,
};
use async_nats::jetstream::stream::{Config, DiscardPolicy, StorageType};
use rust_decimal_macros::dec;
use serde_json::{Value, json};
use std::{
    net::TcpListener,
    path::{Path, PathBuf},
    process::{Child, Command, Output, Stdio},
    time::Duration,
};

const STREAM: &str = "binance-testnet-market";
const PRODUCER: &str = "binance-testnet-feed";
const TOKEN: &str = "isolated-capture-test-token";

struct Server(Child);
impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

async fn isolated(root: &Path) -> (Server, async_nats::Client, String) {
    let executable = std::env::var_os("APEXES_TEST_NATS_SERVER")
        .expect("explicit isolated NATS executable required");
    let port = TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    let url = format!("nats://127.0.0.1:{port}");
    let config = root.join("server.conf");
    std::fs::write(
        &config,
        format!(
            "host: 127.0.0.1\nport: {port}\nauthorization {open} token: \"{TOKEN}\" {close}\njetstream {open} store_dir: \"{store}\"; max_mem_store: 16MB; max_file_store: 64MB {close}\n",
            open = '{', close = '}', store = root.join("store").display()
        ),
    )
    .unwrap();
    let mut server = Server(
        Command::new(executable)
            .arg("-c")
            .arg(config)
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap(),
    );
    let client = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            assert!(
                server.0.try_wait().unwrap().is_none(),
                "isolated NATS exited"
            );
            match async_nats::ConnectOptions::with_token(TOKEN.to_string())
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
    .expect("isolated NATS ready");
    (server, client, url)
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

fn config(root: &Path, outbox: &Path) -> PathBuf {
    let path = root.join("capture.json");
    std::fs::write(
        &path,
        serde_json::to_vec(&json!({
            "network": "testnet", "symbol": "BTCUSDT",
            "stream": STREAM, "producer": PRODUCER,
            "outbox_dir": outbox,
            "max_events": 1, "idle_seconds": 1, "publish_timeout_seconds": 2,
        }))
        .unwrap(),
    )
    .unwrap();
    path
}

fn command(config: &Path) -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_apexes-jetstream-capture"));
    cmd.env_clear().arg("--config").arg(config);
    cmd
}

fn run(config: &Path, selected: u64, producer: u64, url: Option<&str>) -> Output {
    let mut cmd = command(config);
    cmd.arg("--reconcile-retained")
        .arg(selected.to_string())
        .arg("--confirm-producer-sequence")
        .arg(producer.to_string());
    if let Some(url) = url {
        cmd.env("APEXES_CAPTURE_NATS_URL", url)
            .env("APEXES_CAPTURE_NATS_TOKEN", TOKEN);
    }
    cmd.output().unwrap()
}

fn receipt(output: &Output, expected: i32, outcome: &str) -> Value {
    assert_eq!(
        output.status.code(),
        Some(expected),
        "stderr: {}",
        String::from_utf8_lossy(&output.stderr),
    );
    let value: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(
        value["version"],
        "apexes-jetstream-capture-retained-reconciliation-v1"
    );
    assert_eq!(value["outcome"], outcome);
    for flag in [
        "capture_started",
        "publish_attempted",
        "consumer_ack_attempted",
        "historical_uniqueness_verified",
        "future_retention_verified",
        "application_effects_verified",
        "automatic_restart_authorized",
    ] {
        assert_eq!(value[flag], false, "{flag}");
    }
    value
}

fn refused(output: &Output, expected: &str) {
    assert!(!output.status.success());
    assert!(output.stdout.is_empty());
    assert!(
        String::from_utf8_lossy(&output.stderr).contains(expected),
        "stderr: {}",
        String::from_utf8_lossy(&output.stderr),
    );
}

struct LostReceipt<'a>(&'a JetStreamPublisher);

#[async_trait::async_trait]
impl DurablePublisher for LostReceipt<'_> {
    async fn publish(&self, prepared: &PreparedEvent) -> Result<PublishReceipt, String> {
        let ack = prepared.publish(self.0).await?;
        assert!(!ack.duplicate);
        Err("injected missing receipt after broker admission".into())
    }
}

struct Unavailable;

#[async_trait::async_trait]
impl DurablePublisher for Unavailable {
    async fn publish(&self, _: &PreparedEvent) -> Result<PublishReceipt, String> {
        Err("injected ambiguous submit".into())
    }
}

#[tokio::test]
async fn local_refusals_precede_connection_and_do_not_initialize_or_clear() {
    let root = tempfile::tempdir().unwrap();
    let local = tempfile::tempdir().unwrap();
    let config = config(root.path(), local.path());
    let before = std::fs::read_dir(local.path()).unwrap().count();
    // No NATS configuration in any of these processes.
    let absent = run(&config, 1, 1, None);
    assert!(!absent.status.success());
    assert!(absent.stdout.is_empty());
    assert!(!String::from_utf8_lossy(&absent.stderr).contains("NATS endpoint"));
    assert!(ProducerOutbox::open(local.path(), scope()).is_err());
    assert_eq!(std::fs::read_dir(local.path()).unwrap().count(), before);
    let mut outbox = ProducerOutbox::create(local.path(), scope()).unwrap();
    outbox.stage(event("unattempted")).unwrap();
    drop(outbox);
    refused(&run(&config, 1, 2, None), "selected producer sequence");
    refused(
        &run(&config, 1, 1, None),
        "existing attempted pending event",
    );

    let mut outbox = ProducerOutbox::open(local.path(), scope()).unwrap();
    assert!(!outbox.pending_attempted().unwrap());
    assert_eq!(outbox.high_water().unwrap(), 1);
    assert!(outbox.publish_pending(&Unavailable).await.is_err());
    // A second process cannot select an actively locked outbox.
    let locked = run(&config, 1, 1, None);
    assert!(!locked.status.success());
    assert!(locked.stdout.is_empty());
    assert!(!String::from_utf8_lossy(&locked.stderr).contains("NATS endpoint"));
    let original = outbox.pending().unwrap().unwrap().payload().to_vec();
    drop(outbox);
    // Matching attempted state reaches the explicitly required credentials,
    // but cannot silently take a default connection or subscribe to Binance.
    refused(&run(&config, 1, 1, None), "missing explicit NATS endpoint");
    let reopened = ProducerOutbox::open(local.path(), scope()).unwrap();
    assert!(reopened.pending_attempted().unwrap());
    assert_eq!(
        reopened.pending().unwrap().unwrap().payload(),
        original.as_slice()
    );
}

#[tokio::test]
#[ignore = "requires pinned isolated NATS; scripts/check_jetstream.sh --rust"]
async fn actual_capture_cli_reconciles_only_selected_retained_bytes_and_exits() {
    let root = tempfile::tempdir().unwrap();
    let local = tempfile::tempdir().unwrap();
    let config = config(root.path(), local.path());
    let (_server, client, url) = isolated(root.path()).await;
    tokio::time::timeout(Duration::from_secs(25), async {
        let context = async_nats::jetstream::new(client.clone());
        let mut stream = context
            .create_stream(Config {
                name: STREAM.into(),
                subjects: vec![scope().subject()],
                storage: StorageType::File,
                discard: DiscardPolicy::New,
                max_messages: 100,
                max_bytes: 2 * 1024 * 1024,
                max_age: Duration::from_secs(60),
                max_message_size: MAX_EVENT_BYTES as i32,
                duplicate_window: Duration::from_secs(1),
                num_replicas: 1,
                ..Default::default()
            })
            .await
            .unwrap();
        let publisher = JetStreamPublisher::new(client.clone(), Duration::from_secs(3)).unwrap();
        let mut outbox = ProducerOutbox::create(local.path(), scope()).unwrap();
        // A first successfully published event makes the next producer
        // selection meaningful and provides a wrong retained candidate.
        outbox.stage(event("first")).unwrap();
        outbox.publish_pending(&publisher).await.unwrap();
        outbox.stage(event("ambiguous")).unwrap();
        assert!(
            outbox
                .publish_pending(&LostReceipt(&publisher))
                .await
                .is_err()
        );
        let pending = outbox.pending().unwrap().unwrap();
        let exact = pending.payload().to_vec();
        let message_id = pending.message_id();
        assert_eq!(outbox.high_water().unwrap(), 2);
        assert_eq!(stream.info().await.unwrap().state.messages, 2);
        drop(outbox);

        // Expiry removes broker dedup protection; do not publish an identical
        // retry, even if the caller points at a different stream sequence.
        tokio::time::sleep(Duration::from_millis(1200)).await;
        refused(
            &run(&config, 2, 1, Some(&url)),
            "selected producer sequence",
        );
        for selected in [1, 99] {
            let bad = receipt(&run(&config, selected, 2, Some(&url)), 1, "unverified");
            assert!(bad["retained_observation"].is_null());
            assert_eq!(bad["pending_cleanup_confirmed"], false);
            let reopened = ProducerOutbox::open(local.path(), scope()).unwrap();
            assert!(reopened.pending_attempted().unwrap());
            assert_eq!(
                reopened.pending().unwrap().unwrap().payload(),
                exact.as_slice()
            );
            drop(reopened);
            assert_eq!(stream.info().await.unwrap().state.messages, 2);
        }
        let success = receipt(
            &run(&config, 2, 2, Some(&url)),
            0,
            "retained_cleanup_confirmed",
        );
        assert_eq!(success["selected_producer_sequence"], 2);
        assert_eq!(success["selected_stream_sequence"], 2);
        assert_eq!(success["pending_cleanup_confirmed"], true);
        assert_eq!(
            success["retained_observation"],
            json!({
                "producer_sequence": 2, "stream": STREAM, "stream_sequence": 2,
                "message_id": message_id,
            })
        );
        assert_eq!(stream.info().await.unwrap().state.messages, 2);
        assert_eq!(
            stream.get_raw_message(2).await.unwrap().payload.as_ref(),
            exact.as_slice()
        );

        // No implicit continuation, new capture, or replay occurred.
        let mut reopened = ProducerOutbox::open(local.path(), scope()).unwrap();
        assert_eq!(reopened.high_water().unwrap(), 2);
        assert!(reopened.pending().unwrap().is_none());
        assert!(!reopened.pending_attempted().unwrap());
        drop(reopened);
        refused(
            &run(&config, 2, 2, Some(&url)),
            "existing attempted pending event",
        );
        reopened = ProducerOutbox::open(local.path(), scope()).unwrap();
        assert_eq!(
            reopened.stage(event("explicit subsequent event")).unwrap(),
            3
        );
        reopened.publish_pending(&publisher).await.unwrap();
        assert_eq!(stream.info().await.unwrap().state.messages, 3);
    })
    .await
    .expect("bounded actual capture reconciliation");
}
