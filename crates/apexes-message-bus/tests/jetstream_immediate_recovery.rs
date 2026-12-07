//! Real single-node process-crash qualification of the Apexes journals.
//! A confirmed broker ACK need not survive SIGKILL. Exact durable local
//! replay must tolerate that regression, not infer broker persistence.
#![cfg(unix)]

use apexes_core::{MarketEvent, Venue};
use apexes_message_bus::{
    durable::DurableScope,
    inbox::{CommitAckFailure, CommitOutcome, ConsumerInbox, InboxTail},
    jetstream::JetStreamPublisher,
    jetstream_consumer::JetStreamConsumer,
    outbox::ProducerOutbox,
};
use async_nats::jetstream::{
    consumer::pull,
    stream::{Config, DiscardPolicy, StorageType},
};
use std::{
    fs,
    net::TcpListener,
    os::unix::{fs::PermissionsExt, process::ExitStatusExt},
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    time::{Duration, Instant},
};

const DURABLE: &str = "worker";
const TIMEOUT: Duration = Duration::from_secs(5);

struct Broker {
    child: Option<Child>,
    binary: PathBuf,
    config: PathBuf,
    port: u16,
    token: String,
    root: tempfile::TempDir,
}

impl Broker {
    async fn new() -> (Self, async_nats::Client) {
        let binary = PathBuf::from(
            std::env::var_os("APEXES_TEST_NATS_SERVER").expect("explicit pinned NATS executable"),
        );
        let version = Command::new(&binary).arg("--version").output().unwrap();
        assert!(version.status.success());
        assert_eq!(
            String::from_utf8(version.stdout).unwrap().trim(),
            "nats-server: v2.15.3"
        );
        let root = tempfile::tempdir().unwrap();
        let port = TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port();
        let token = root
            .path()
            .file_name()
            .unwrap()
            .to_str()
            .unwrap()
            .to_string();
        let config = root.path().join("nats.conf");
        fs::write(&config, format!(
            "host: 127.0.0.1\nport: {port}\nauthorization {{ token: \"{token}\" }}\njetstream {{ store_dir: \"{}\"; max_mem_store: 16MB; max_file_store: 64MB; sync_interval: always }}\n",
            root.path().join("store").display()
        )).unwrap();
        fs::set_permissions(&config, fs::Permissions::from_mode(0o600)).unwrap();
        let mut broker = Self {
            child: None,
            binary,
            config,
            port,
            token,
            root,
        };
        let client = broker.start().await;
        (broker, client)
    }

    async fn start(&mut self) -> async_nats::Client {
        assert!(self.child.is_none());
        self.child = Some(
            Command::new(&self.binary)
                .arg("-c")
                .arg(&self.config)
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .spawn()
                .unwrap(),
        );
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                assert!(
                    self.child.as_mut().unwrap().try_wait().unwrap().is_none(),
                    "isolated broker exited"
                );
                if let Ok(client) = async_nats::ConnectOptions::with_token(self.token.clone())
                    .connection_timeout(Duration::from_millis(300))
                    .max_reconnects(1)
                    .ignore_discovered_servers()
                    .connect(format!("nats://127.0.0.1:{}", self.port))
                    .await
                {
                    return client;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .expect("isolated broker ready")
    }

    fn kill_now(&mut self) -> Duration {
        let mut child = self.child.take().expect("running broker");
        let before = Instant::now();
        // No quiescence, flush, client close, drain or broker query here.
        child.kill().unwrap();
        let elapsed = before.elapsed();
        assert_eq!(child.wait().unwrap().signal(), Some(9));
        elapsed
    }

    fn directory(&self, name: &str) -> PathBuf {
        let path = self.root.path().join(name);
        fs::create_dir(&path).unwrap();
        fs::set_permissions(&path, fs::Permissions::from_mode(0o700)).unwrap();
        path
    }
}

impl Drop for Broker {
    fn drop(&mut self) {
        if let Some(mut child) = self.child.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

fn scope() -> DurableScope {
    DurableScope::new(
        "MARKET".into(),
        "feed-1".into(),
        Venue::Binance,
        "BTCUSDT".into(),
    )
    .unwrap()
}

fn event(sequence: u64) -> MarketEvent {
    let mut raw: serde_json::Value =
        serde_json::from_str(include_str!("fixtures/durable-trade-v1.json")).unwrap();
    raw["event"]["Trade"]["trade_id"] = serde_json::json!(format!("trade-{sequence}"));
    serde_json::from_value(raw["event"].clone()).unwrap()
}

async fn provision(client: &async_nats::Client, scope: &DurableScope) {
    let stream = async_nats::jetstream::new(client.clone())
        .create_stream(Config {
            name: scope.stream().into(),
            subjects: vec![scope.subject()],
            storage: StorageType::File,
            discard: DiscardPolicy::New,
            max_messages: 16,
            max_bytes: 1024 * 1024,
            max_message_size: 256 * 1024,
            max_age: Duration::from_secs(3600),
            duplicate_window: Duration::from_secs(1),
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
}

async fn bind(client: &async_nats::Client, scope: &DurableScope) -> JetStreamConsumer {
    JetStreamConsumer::bind(client.clone(), scope.clone(), DURABLE.into(), TIMEOUT)
        .await
        .unwrap()
}

async fn floor(client: &async_nats::Client, scope: &DurableScope) -> u64 {
    let stream = async_nats::jetstream::new(client.clone())
        .get_stream(scope.stream())
        .await
        .unwrap();
    let mut consumer: async_nats::jetstream::consumer::PullConsumer =
        stream.get_consumer(DURABLE).await.unwrap();
    consumer.info().await.unwrap().ack_floor.stream_sequence
}

async fn exact_stream(client: &async_nats::Client, scope: &DurableScope, count: u64) {
    // Look up existing original stream, never re-provision after a crash.
    let mut stream = async_nats::jetstream::new(client.clone())
        .get_stream(scope.stream())
        .await
        .unwrap();
    let state = &stream.info().await.unwrap().state;
    assert_eq!(state.messages, count);
    assert_eq!(state.first_sequence, 1);
    assert_eq!(state.last_sequence, count);
    for seq in 1..=count {
        let raw = stream.get_raw_message(seq).await.unwrap();
        let prepared = scope.prepare(seq, event(seq)).unwrap();
        assert_eq!(raw.subject.as_str(), prepared.subject());
        assert_eq!(raw.payload.as_ref(), prepared.payload());
        assert_eq!(
            raw.headers.get("Nats-Msg-Id").unwrap().as_str(),
            prepared.message_id()
        );
        assert_eq!(
            raw.headers.get("Nats-Expected-Stream").unwrap().as_str(),
            scope.stream()
        );
    }
}

async fn stage_publish(outbox: &mut ProducerOutbox, publisher: &JetStreamPublisher, seq: u64) {
    assert_eq!(outbox.stage(event(seq)).unwrap(), seq);
    let ack = outbox.publish_pending(publisher).await.unwrap();
    assert_eq!(ack.stream_sequence, seq);
    assert!(!ack.duplicate);
}

fn exact_prefix(inbox: &ConsumerInbox, count: u16) {
    assert_eq!(inbox.high_water().unwrap(), u64::from(count));
    assert_eq!(
        inbox.read_prefix(count).unwrap(),
        (1..=u64::from(count)).map(event).collect::<Vec<_>>()
    );
}

fn reopened_outbox(root: &Path, scope: &DurableScope, count: u64) -> ProducerOutbox {
    let outbox = ProducerOutbox::open(root, scope.clone()).unwrap();
    assert_eq!(outbox.high_water().unwrap(), count);
    assert!(outbox.pending().unwrap().is_none());
    outbox
}

#[tokio::test]
#[ignore = "requires pinned local NATS executable; scripts/check_jetstream.sh --rust"]
async fn immediate_broker_loss_recovers_exact_local_prefix_and_continues() {
    tokio::time::timeout(Duration::from_secs(65), async {
        let (mut broker, client) = Broker::new().await;
        let scope = scope();
        provision(&client, &scope).await;
        let outbox_dir = broker.directory("producer");
        let inbox_dir = broker.directory("consumer");
        let mut outbox = ProducerOutbox::create(&outbox_dir, scope.clone()).unwrap();
        let mut inbox = ConsumerInbox::create(&inbox_dir, scope.clone(), DURABLE.into()).unwrap();
        let publisher = JetStreamPublisher::new(client.clone(), TIMEOUT).unwrap();
        for seq in 1..=3 {
            stage_publish(&mut outbox, &publisher, seq).await;
        }
        exact_stream(&client, &scope, 3).await;
        let mut consumer = bind(&client, &scope).await;
        let first = consumer.next().await.unwrap().unwrap();
        assert_eq!(first.sequence(), 1);
        let receipt = inbox.commit_and_ack_observed(first).await.unwrap();
        assert_eq!(receipt.outcome, CommitOutcome::Appended);
        assert_eq!(receipt.committed_high_water, 1);
        assert_eq!(floor(&client, &scope).await, 1);
        let second = consumer.next().await.unwrap().unwrap();
        assert_eq!(second.sequence(), 2);
        assert_eq!(inbox.commit(&second).unwrap(), CommitOutcome::Appended);
        // Leave the second delivery unacknowledged and clients open.
        let first_dispatch = broker.kill_now();
        drop(second);
        drop(consumer);
        drop(inbox);
        drop(outbox);
        drop(publisher);
        drop(client);

        let client = broker.start().await;
        exact_stream(&client, &scope, 3).await;
        let recovered_floor = floor(&client, &scope).await;
        assert!(recovered_floor <= 1, "broker advanced past confirmed ACK");
        let mut inbox = ConsumerInbox::open(&inbox_dir, scope.clone(), DURABLE.into()).unwrap();
        exact_prefix(&inbox, 2);
        let outbox = reopened_outbox(&outbox_dir, &scope, 3);
        let mut consumer = bind(&client, &scope).await;
        let mut saw_second = false;
        let mut appended = false;
        for _ in 0..6 {
            let delivery = consumer
                .next()
                .await
                .unwrap()
                .expect("original retained delivery");
            let seq = delivery.sequence();
            assert_eq!(delivery.event(), &event(seq));
            assert_eq!(delivery.stream_sequence(), seq);
            let committed = inbox.commit_and_ack_observed(delivery).await.unwrap();
            if seq <= 2 {
                assert_eq!(committed.outcome, CommitOutcome::AlreadyCommitted);
                assert_eq!(committed.committed_high_water, 2);
                saw_second |= seq == 2;
            } else {
                assert_eq!(seq, 3);
                assert!(saw_second, "unacknowledged prefix was skipped");
                assert_eq!(committed.outcome, CommitOutcome::Appended);
                assert_eq!(committed.committed_high_water, 3);
                appended = true;
                break;
            }
        }
        assert!(appended);
        // Crash directly after the newly committed ACK, no query or sleep.
        let second_dispatch = broker.kill_now();
        drop(consumer);
        drop(inbox);
        drop(outbox);
        drop(client);

        let client = broker.start().await;
        exact_stream(&client, &scope, 3).await;
        let second_floor = floor(&client, &scope).await;
        assert!(second_floor <= 3);
        let inbox = ConsumerInbox::open(&inbox_dir, scope.clone(), DURABLE.into()).unwrap();
        exact_prefix(&inbox, 3);
        let mut outbox = reopened_outbox(&outbox_dir, &scope, 3);
        let publisher = JetStreamPublisher::new(client.clone(), TIMEOUT).unwrap();
        stage_publish(&mut outbox, &publisher, 4).await;
        // Fresh observer sees the exact local prefix once; any broker replay
        // is reconciled by InboxTail before the new event is exposed.
        let consumer = bind(&client, &scope).await;
        let mut tail = InboxTail::new(inbox, consumer, 4, 2).unwrap();
        assert_eq!(
            tail.retained_prefix().unwrap(),
            (1..=3).map(event).collect::<Vec<_>>()
        );
        for seq in 1..=4 {
            assert_eq!(tail.next_event().await.unwrap(), Some(event(seq)));
        }
        assert_eq!(tail.next_event().await.unwrap(), None);
        assert_eq!(tail.committed_prefix().unwrap(), 4);
        drop(tail);
        assert_eq!(floor(&client, &scope).await, 4);
        exact_stream(&client, &scope, 4).await;
        let inbox = ConsumerInbox::open(&inbox_dir, scope.clone(), DURABLE.into()).unwrap();
        exact_prefix(&inbox, 4);
        assert_eq!(outbox.high_water().unwrap(), 4);
        assert!(outbox.pending().unwrap().is_none());
        // Report actual observed floors, never require the broker to forget
        // an ACK or label this a zero-time, power-loss or multi-host proof.
        println!(
            "Immediate process kills: dispatch_ns=[{},{}], recovered_ack_floors=[{},{}]",
            first_dispatch.as_nanos(),
            second_dispatch.as_nanos(),
            recovered_floor,
            second_floor
        );
    })
    .await
    .expect("bounded immediate process recovery");
}

#[tokio::test]
#[ignore = "requires pinned local NATS executable; scripts/check_jetstream.sh --rust"]
async fn recovered_gap_refuses_new_effect_and_never_acknowledges_gap() {
    tokio::time::timeout(Duration::from_secs(35), async {
        let (mut broker, client) = Broker::new().await;
        let scope = scope();
        provision(&client, &scope).await;
        let path = broker.directory("consumer");
        let mut inbox = ConsumerInbox::create(&path, scope.clone(), DURABLE.into()).unwrap();
        let publisher = JetStreamPublisher::new(client.clone(), TIMEOUT).unwrap();
        scope
            .prepare(1, event(1))
            .unwrap()
            .publish(&publisher)
            .await
            .unwrap();
        let mut consumer = bind(&client, &scope).await;
        let first = consumer.next().await.unwrap().unwrap();
        assert_eq!(
            inbox.commit_and_ack(first).await.unwrap(),
            CommitOutcome::Appended
        );
        // Deliberately invalid producer sequence for a negative test.
        scope
            .prepare(3, event(3))
            .unwrap()
            .publish(&publisher)
            .await
            .unwrap();
        broker.kill_now();
        drop(inbox);
        drop(consumer);
        drop(publisher);
        drop(client);

        let client = broker.start().await;
        let inbox = ConsumerInbox::open(&path, scope.clone(), DURABLE.into()).unwrap();
        exact_prefix(&inbox, 1);
        let mut tail = InboxTail::new(inbox, bind(&client, &scope).await, 3, 2).unwrap();
        assert_eq!(tail.next_event().await.unwrap(), Some(event(1)));
        assert_eq!(
            tail.next_event().await.unwrap_err(),
            "tail producer sequence gap"
        );
        assert!(tail.next_event().await.is_err(), "failed tail cannot retry");
        assert_eq!(tail.committed_prefix().unwrap(), 1);
        drop(tail);
        assert_eq!(floor(&client, &scope).await, 1);
        let inbox = ConsumerInbox::open(&path, scope.clone(), DURABLE.into()).unwrap();
        exact_prefix(&inbox, 1);
    })
    .await
    .expect("bounded gap refusal");
}

#[tokio::test]
#[ignore = "requires pinned local NATS executable; scripts/check_jetstream.sh --rust"]
async fn conflicting_replay_after_dedup_window_remains_unacknowledged() {
    tokio::time::timeout(Duration::from_secs(35), async {
        let (mut broker, client) = Broker::new().await;
        let scope = scope();
        provision(&client, &scope).await;
        let path = broker.directory("consumer");
        let mut inbox = ConsumerInbox::create(&path, scope.clone(), DURABLE.into()).unwrap();
        let publisher = JetStreamPublisher::new(client.clone(), TIMEOUT).unwrap();
        scope
            .prepare(1, event(1))
            .unwrap()
            .publish(&publisher)
            .await
            .unwrap();
        let mut consumer = bind(&client, &scope).await;
        let first = consumer.next().await.unwrap().unwrap();
        assert_eq!(
            inbox.commit_and_ack(first).await.unwrap(),
            CommitOutcome::Appended
        );
        // Expire the explicitly configured dedup window. A repeated ID
        // with altered bytes is not safe merely because the broker accepts it.
        tokio::time::sleep(Duration::from_millis(1500)).await;
        let forged = scope
            .prepare(1, event(99))
            .unwrap()
            .publish(&publisher)
            .await
            .unwrap();
        assert!(!forged.duplicate);
        assert_eq!(forged.stream_sequence, 2);
        broker.kill_now();
        drop(inbox);
        drop(consumer);
        drop(publisher);
        drop(client);

        let client = broker.start().await;
        let mut inbox = ConsumerInbox::open(&path, scope.clone(), DURABLE.into()).unwrap();
        let mut consumer = bind(&client, &scope).await;
        let mut refused = false;
        for _ in 0..4 {
            let delivery = consumer.next().await.unwrap().expect("retained replay");
            if delivery.stream_sequence() == 1 {
                assert_eq!(
                    inbox.commit_and_ack(delivery).await.unwrap(),
                    CommitOutcome::AlreadyCommitted
                );
            } else {
                assert_eq!(delivery.stream_sequence(), 2);
                assert_eq!(delivery.sequence(), 1);
                assert_eq!(delivery.event(), &event(99));
                assert!(matches!(
                    inbox.commit_and_ack_observed(delivery).await,
                    Err(CommitAckFailure::CommitRefused(_))
                ));
                refused = true;
                break;
            }
        }
        assert!(refused);
        assert_eq!(floor(&client, &scope).await, 1);
        exact_prefix(&inbox, 1);
        drop(inbox);
        let inbox = ConsumerInbox::open(&path, scope.clone(), DURABLE.into()).unwrap();
        exact_prefix(&inbox, 1);
    })
    .await
    .expect("bounded conflicting replay refusal");
}
