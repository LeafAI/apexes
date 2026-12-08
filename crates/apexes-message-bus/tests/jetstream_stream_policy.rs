//! Exercise bind-time retention admission against a real isolated NATS broker.
use apexes_core::{MarketEvent, TradeEvent, Venue};
use apexes_message_bus::{
    durable::DurableScope, jetstream::JetStreamPublisher, jetstream_consumer::JetStreamConsumer,
};
use async_nats::jetstream::{
    consumer::pull,
    stream::{Config, DiscardPolicy, StorageType},
};
use rust_decimal_macros::dec;
use std::{
    net::TcpListener,
    process::{Child, Command, Stdio},
    time::Duration,
};

struct Broker {
    child: Child,
    _root: tempfile::TempDir,
    port: u16,
}

impl Drop for Broker {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

impl Broker {
    async fn start() -> (Self, async_nats::Client) {
        let binary = std::env::var_os("APEXES_TEST_NATS_SERVER")
            .expect("explicit isolated NATS executable required");
        let root = tempfile::tempdir().unwrap();
        let port = TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port();
        let token = root.path().file_name().unwrap().to_str().unwrap();
        let config = root.path().join("nats.conf");
        std::fs::write(
            &config,
            format!(
                "host: 127.0.0.1\nport: {port}\nauthorization {{ token: \"{token}\" }}\njetstream {{ store_dir: \"{}\"; max_mem_store: 16MB; max_file_store: 64MB }}\n",
                root.path().join("store").display()
            ),
        )
        .unwrap();
        let mut broker = Self {
            child: Command::new(binary)
                .arg("-c")
                .arg(config)
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .spawn()
                .unwrap(),
            _root: root,
            port,
        };
        let client = broker.connect().await;
        (broker, client)
    }

    async fn connect(&mut self) -> async_nats::Client {
        let token = self._root.path().file_name().unwrap().to_str().unwrap();
        let port = self.port;
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                assert!(self.child.try_wait().unwrap().is_none());
                match async_nats::ConnectOptions::with_token(token.to_owned())
                    .connection_timeout(Duration::from_millis(300))
                    .max_reconnects(1)
                    .ignore_discovered_servers()
                    .connect(format!("nats://127.0.0.1:{port}"))
                    .await
                {
                    Ok(client) => break client,
                    Err(_) => tokio::time::sleep(Duration::from_millis(100)).await,
                }
            }
        })
        .await
        .expect("isolated broker ready")
    }

    async fn restart(&mut self) -> async_nats::Client {
        self.child.kill().unwrap();
        self.child.wait().unwrap();
        self.child = Command::new(std::env::var_os("APEXES_TEST_NATS_SERVER").unwrap())
            .arg("-c")
            .arg(self._root.path().join("nats.conf"))
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        self.connect().await
    }
}

fn scope(stream: &str, producer: &str) -> DurableScope {
    DurableScope::new(
        stream.into(),
        producer.into(),
        Venue::Binance,
        "BTCUSDT".into(),
    )
    .unwrap()
}

fn trade(id: &str) -> MarketEvent {
    MarketEvent::Trade(TradeEvent {
        symbol: "BTCUSDT".into(),
        venue: Venue::Binance,
        price: dec!(123.45),
        quantity: dec!(0.001),
        side: None,
        trade_id: Some(id.into()),
        timestamp: chrono::DateTime::from_timestamp(1700000000, 0).unwrap(),
    })
}

fn stream_config(name: &str, subjects: Vec<String>) -> Config {
    Config {
        name: name.into(),
        subjects,
        storage: StorageType::File,
        discard: DiscardPolicy::New,
        max_messages: 16,
        max_bytes: 1024 * 1024,
        max_message_size: 256 * 1024,
        max_age: Duration::from_secs(3600),
        duplicate_window: Duration::from_secs(60),
        num_replicas: 1,
        ..Default::default()
    }
}

fn consumer_config(scope: &DurableScope, name: &str) -> pull::Config {
    pull::Config {
        durable_name: Some(name.into()),
        filter_subject: scope.subject(),
        ack_wait: Duration::from_secs(1),
        max_ack_pending: 1,
        max_deliver: -1,
        ..Default::default()
    }
}

async fn refused(
    client: &async_nats::Client,
    scope: &DurableScope,
    durable: &str,
    timeout: Duration,
    message: &str,
) {
    let result =
        JetStreamConsumer::bind(client.clone(), scope.clone(), durable.into(), timeout).await;
    match result {
        Ok(_) => panic!("admitted incompatible consumer"),
        Err(error) => assert!(error.to_string().contains(message), "{error}"),
    }
}

#[tokio::test]
#[ignore = "requires pinned local NATS; scripts/check_jetstream.sh --rust"]
async fn subject_limit_can_evict_despite_stream_discard_new() {
    let (_broker, client) = Broker::start().await;
    tokio::time::timeout(Duration::from_secs(25), async {
        let a = scope("UNSAFE", "policy-a");
        let b = scope("UNSAFE", "policy-b");
        let mut stream = async_nats::jetstream::new(client.clone())
            .create_stream(Config {
                max_messages_per_subject: 1,
                discard_new_per_subject: false,
                ..stream_config(a.stream(), vec![a.subject(), b.subject()])
            })
            .await
            .unwrap();
        let mut worker = stream
            .create_consumer(consumer_config(&a, "worker-a"))
            .await
            .unwrap();
        let publisher = JetStreamPublisher::new(client.clone(), Duration::from_secs(3)).unwrap();
        for (scope, seq, id, expected) in [(&a, 1, "a1", 1), (&b, 1, "b1", 2), (&a, 2, "a2", 3)] {
            let receipt = scope
                .prepare(seq, trade(id))
                .unwrap()
                .publish(&publisher)
                .await
                .unwrap();
            assert_eq!(receipt.stream_sequence, expected);
            assert!(!receipt.duplicate);
        }
        // This is the failure mode: all three publishes succeeded, but the
        // first event is already gone while the global limit is not reached.
        assert_eq!(stream.info().await.unwrap().state.messages, 2);
        assert!(stream.get_raw_message(1).await.is_err());
        assert_eq!(
            stream.get_raw_message(2).await.unwrap().subject.as_str(),
            b.subject()
        );
        assert_eq!(
            stream.get_raw_message(3).await.unwrap().subject.as_str(),
            a.subject()
        );
        refused(
            &client,
            &a,
            "worker-a",
            Duration::from_secs(3),
            "per-subject eviction",
        )
        .await;
        let info = worker.info().await.unwrap();
        assert_eq!(info.num_ack_pending, 0);
        assert_eq!(info.delivered.consumer_sequence, 0);
    })
    .await
    .expect("bounded retention test");
}

#[tokio::test]
#[ignore = "requires pinned local NATS; scripts/check_jetstream.sh --rust"]
async fn safe_shared_stream_refuses_new_subject_event_and_preserves_replay() {
    let (_broker, client) = Broker::start().await;
    tokio::time::timeout(Duration::from_secs(25), async {
        let a = scope("SAFE", "policy-a");
        let b = scope("SAFE", "policy-b");
        let mut stream = async_nats::jetstream::new(client.clone())
            .create_stream(Config {
                max_messages_per_subject: 1,
                discard_new_per_subject: true,
                ..stream_config(a.stream(), vec!["apexes.market.v1.*".into()])
            })
            .await
            .unwrap();
        stream
            .create_consumer(consumer_config(&a, "worker-a"))
            .await
            .unwrap();
        stream
            .create_consumer(consumer_config(&b, "worker-b"))
            .await
            .unwrap();
        let publisher = JetStreamPublisher::new(client.clone(), Duration::from_secs(3)).unwrap();
        let first = a.prepare(1, trade("a1")).unwrap();
        let other = b.prepare(1, trade("b1")).unwrap();
        assert_eq!(first.publish(&publisher).await.unwrap().stream_sequence, 1);
        assert_eq!(other.publish(&publisher).await.unwrap().stream_sequence, 2);
        assert!(
            a.prepare(2, trade("a2"))
                .unwrap()
                .publish(&publisher)
                .await
                .is_err()
        );
        let duplicate = first.publish(&publisher).await.unwrap();
        assert!(duplicate.duplicate);
        assert_eq!(duplicate.stream_sequence, 1);
        assert_eq!(stream.info().await.unwrap().state.messages, 2);
        for (scope, worker, expected, sequence) in [
            (&a, "worker-a", trade("a1"), 1),
            (&b, "worker-b", trade("b1"), 2),
        ] {
            let mut consumer = JetStreamConsumer::bind(
                client.clone(),
                scope.clone(),
                worker.into(),
                Duration::from_secs(3),
            )
            .await
            .unwrap();
            let delivered = consumer.next().await.unwrap().unwrap();
            assert_eq!(delivered.event(), &expected);
            assert_eq!(delivered.sequence(), 1);
            assert_eq!(delivered.stream_sequence(), sequence);
            delivered.ack().await.unwrap();
        }
        assert_eq!(
            stream.get_raw_message(1).await.unwrap().payload.as_ref(),
            first.payload()
        );
        assert_eq!(
            stream.get_raw_message(2).await.unwrap().payload.as_ref(),
            other.payload()
        );
        stream
            .create_consumer(consumer_config(&a, "replay-a"))
            .await
            .unwrap();
        let mut replay = JetStreamConsumer::bind(
            client.clone(),
            a.clone(),
            "replay-a".into(),
            Duration::from_secs(3),
        )
        .await
        .unwrap();
        let event = replay.next().await.unwrap().unwrap();
        assert_eq!(event.event(), &trade("a1"));
        assert_eq!(event.stream_sequence(), 1);
        event.ack().await.unwrap();
    })
    .await
    .expect("bounded shared stream test");
}

#[tokio::test]
#[ignore = "requires pinned local NATS; scripts/check_jetstream.sh --rust"]
async fn bind_rejects_rollup_and_missing_subject_before_delivery() {
    let (_broker, client) = Broker::start().await;
    tokio::time::timeout(Duration::from_secs(25), async {
        let a = scope("ROLLUP", "policy-a");
        let b = scope("DIRECT", "policy-b");
        let context = async_nats::jetstream::new(client.clone());
        let rollup = context
            .create_stream(Config {
                allow_rollup: true,
                ..stream_config(a.stream(), vec![a.subject()])
            })
            .await
            .unwrap();
        let mut worker = rollup
            .create_consumer(consumer_config(&a, "worker"))
            .await
            .unwrap();
        refused(
            &client,
            &a,
            "worker",
            Duration::from_secs(3),
            "ingestion policy",
        )
        .await;
        assert_eq!(worker.info().await.unwrap().delivered.consumer_sequence, 0);
        context
            .create_stream(stream_config(b.stream(), vec![b.subject()]))
            .await
            .unwrap();
        let absent = scope("DIRECT", "absent");
        refused(
            &client,
            &absent,
            "missing",
            Duration::from_secs(3),
            "does not cover producer subject",
        )
        .await;
    })
    .await
    .expect("bounded admission test");
}

#[tokio::test]
#[ignore = "requires pinned local NATS; scripts/check_jetstream.sh --rust"]
async fn finite_pull_expiry_must_cover_configured_request() {
    let (_broker, client) = Broker::start().await;
    tokio::time::timeout(Duration::from_secs(25), async {
        let a = scope("EXPIRY", "policy-a");
        let stream = async_nats::jetstream::new(client.clone())
            .create_stream(stream_config(a.stream(), vec![a.subject()]))
            .await
            .unwrap();
        let mut worker = stream
            .create_consumer(pull::Config {
                max_expires: Duration::from_secs(1),
                ..consumer_config(&a, "worker")
            })
            .await
            .unwrap();
        refused(
            &client,
            &a,
            "worker",
            Duration::from_secs(3),
            "consumer configuration",
        )
        .await;
        assert_eq!(worker.info().await.unwrap().delivered.consumer_sequence, 0);
        let publisher = JetStreamPublisher::new(client.clone(), Duration::from_secs(3)).unwrap();
        a.prepare(1, trade("expiry"))
            .unwrap()
            .publish(&publisher)
            .await
            .unwrap();
        let mut consumer =
            JetStreamConsumer::bind(client.clone(), a, "worker".into(), Duration::from_secs(2))
                .await
                .unwrap();
        let delivery = consumer.next().await.unwrap().unwrap();
        assert_eq!(delivery.event(), &trade("expiry"));
        delivery.ack().await.unwrap();
    })
    .await
    .expect("bounded expiry test");
}

// Actual disposable broker policy observations, not cached bind handles.
async fn guarded_fixture(
    client: &async_nats::Client,
    name: &str,
) -> (
    DurableScope,
    async_nats::jetstream::stream::Stream,
    JetStreamConsumer,
) {
    let selected = scope(name, "guarded");
    let stream = async_nats::jetstream::new(client.clone())
        .create_stream(stream_config(selected.stream(), vec![selected.subject()]))
        .await
        .unwrap();
    stream
        .create_consumer(consumer_config(&selected, "worker"))
        .await
        .unwrap();
    let consumer = JetStreamConsumer::bind_guarded(
        client.clone(),
        selected.clone(),
        "worker".into(),
        Duration::from_secs(3),
    )
    .await
    .unwrap();
    (selected, stream, consumer)
}

async fn publish_guarded_fixture(client: &async_nats::Client, scope: &DurableScope, seq: u64) {
    use apexes_message_bus::durable::DurablePublisher;
    let publisher = JetStreamPublisher::new(client.clone(), Duration::from_secs(3)).unwrap();
    let event = scope.prepare(seq, trade(&format!("event-{seq}"))).unwrap();
    let receipt = publisher.publish(&event).await.unwrap();
    assert_eq!(receipt.stream_sequence, seq);
}

async fn assert_guard_refused(consumer: &mut JetStreamConsumer, expected: &str) {
    match consumer.next().await {
        Err(error) => assert!(error.contains(expected), "{error}"),
        Ok(_) => panic!("guarded pull did not refuse"),
    }
}

#[tokio::test]
#[ignore = "requires pinned local NATS; scripts/check_jetstream.sh --rust"]
async fn guarded_pull_allows_normal_progress_and_explicit_ack() {
    let (_broker, client) = Broker::start().await;
    tokio::time::timeout(Duration::from_secs(25), async {
        let (selected, stream, mut consumer) = guarded_fixture(&client, "GUARD_OK").await;
        for seq in 1..=3 {
            publish_guarded_fixture(&client, &selected, seq).await;
            let delivery = consumer.next().await.unwrap().unwrap();
            assert_eq!(delivery.sequence(), seq);
            assert_eq!(delivery.stream_sequence(), seq);
            delivery.ack().await.unwrap();
        }
        let worker: async_nats::jetstream::consumer::PullConsumer =
            stream.get_consumer("worker").await.unwrap();
        assert_eq!(worker.cached_info().ack_floor.stream_sequence, 3);
        assert!(consumer.next().await.unwrap().is_none());
        publish_guarded_fixture(&client, &selected, 4).await;
        let delivery = consumer.next().await.unwrap().unwrap();
        assert_eq!(delivery.sequence(), 4);
        delivery.ack().await.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test]
#[ignore = "requires pinned local NATS; scripts/check_jetstream.sh --rust"]
async fn compatible_stream_change_latches_until_explicit_rebind() {
    let (_broker, client) = Broker::start().await;
    tokio::time::timeout(Duration::from_secs(25), async {
        let (selected, stream, mut consumer) = guarded_fixture(&client, "GUARD_STREAM").await;
        publish_guarded_fixture(&client, &selected, 1).await;
        let context = async_nats::jetstream::new(client.clone());
        let original = stream.cached_info().config.clone();
        let mut changed = original.clone();
        changed.max_age = Duration::from_secs(7200);
        context.update_stream(changed).await.unwrap();
        assert_guard_refused(&mut consumer, "identity/policy changed").await;
        let worker: async_nats::jetstream::consumer::PullConsumer =
            stream.get_consumer("worker").await.unwrap();
        assert_eq!(worker.cached_info().delivered.stream_sequence, 0);
        context.update_stream(original).await.unwrap();
        assert_guard_refused(&mut consumer, "latched").await;
        let mut fresh = JetStreamConsumer::bind_guarded(
            client.clone(),
            selected,
            "worker".into(),
            Duration::from_secs(3),
        )
        .await
        .unwrap();
        let delivery = fresh.next().await.unwrap().unwrap();
        assert_eq!(delivery.sequence(), 1);
        delivery.ack().await.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test]
#[ignore = "requires pinned local NATS; scripts/check_jetstream.sh --rust"]
async fn consumer_replacement_with_same_config_refuses_before_pull() {
    let (_broker, client) = Broker::start().await;
    tokio::time::timeout(Duration::from_secs(25), async {
        let (selected, stream, mut consumer) = guarded_fixture(&client, "GUARD_CONSUMER").await;
        let previous: async_nats::jetstream::consumer::PullConsumer =
            stream.get_consumer("worker").await.unwrap();
        stream.delete_consumer("worker").await.unwrap();
        let new = stream
            .create_consumer(consumer_config(&selected, "worker"))
            .await
            .unwrap();
        assert_ne!(new.cached_info().created, previous.cached_info().created);
        assert_eq!(new.cached_info().config, previous.cached_info().config);
        publish_guarded_fixture(&client, &selected, 1).await;
        assert_guard_refused(&mut consumer, "identity/policy changed").await;
        let current: async_nats::jetstream::consumer::PullConsumer =
            stream.get_consumer("worker").await.unwrap();
        assert_eq!(current.cached_info().delivered.stream_sequence, 0);
        assert_guard_refused(&mut consumer, "latched").await;
    })
    .await
    .unwrap();
}

#[tokio::test]
#[ignore = "requires pinned local NATS; scripts/check_jetstream.sh --rust"]
async fn same_named_stream_replacement_refuses_before_pull() {
    let (_broker, client) = Broker::start().await;
    tokio::time::timeout(Duration::from_secs(25), async {
        let (selected, stream, mut consumer) = guarded_fixture(&client, "GUARD_RECREATED").await;
        let context = async_nats::jetstream::new(client.clone());
        let original = stream.cached_info().config.clone();
        let created = stream.cached_info().created;
        context.delete_stream(selected.stream()).await.unwrap();
        let new = context.create_stream(original).await.unwrap();
        assert_ne!(created, new.cached_info().created);
        new.create_consumer(consumer_config(&selected, "worker"))
            .await
            .unwrap();
        publish_guarded_fixture(&client, &selected, 1).await;
        assert_guard_refused(&mut consumer, "identity/policy changed").await;
        let worker: async_nats::jetstream::consumer::PullConsumer =
            new.get_consumer("worker").await.unwrap();
        assert_eq!(worker.cached_info().delivered.stream_sequence, 0);
    })
    .await
    .unwrap();
}

#[tokio::test]
#[ignore = "requires pinned local NATS; scripts/check_jetstream.sh --rust"]
async fn policy_change_during_pending_pull_withholds_delivery() {
    let (_broker, client) = Broker::start().await;
    tokio::time::timeout(Duration::from_secs(25), async {
        let (selected, stream, mut consumer) = guarded_fixture(&client, "GUARD_PENDING").await;
        let mutation = async {
            tokio::time::timeout(Duration::from_secs(2), async {
                loop {
                    let worker: async_nats::jetstream::consumer::PullConsumer =
                        stream.get_consumer("worker").await.unwrap();
                    if worker.cached_info().num_waiting > 0 {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            })
            .await
            .unwrap();
            let mut changed = stream.cached_info().config.clone();
            changed.max_age = Duration::from_secs(7200);
            async_nats::jetstream::new(client.clone())
                .update_stream(changed)
                .await
                .unwrap();
            publish_guarded_fixture(&client, &selected, 1).await;
        };
        tokio::join!(
            mutation,
            assert_guard_refused(&mut consumer, "identity/policy changed")
        );
        let worker: async_nats::jetstream::consumer::PullConsumer =
            stream.get_consumer("worker").await.unwrap();
        assert_eq!(worker.cached_info().ack_floor.stream_sequence, 0);
        assert_guard_refused(&mut consumer, "latched").await;
    })
    .await
    .unwrap();
}

#[cfg(unix)]
#[tokio::test]
#[ignore = "requires pinned local NATS; scripts/check_jetstream.sh --rust"]
async fn policy_refusal_after_local_commit_preserves_unacked_delivery() {
    use apexes_message_bus::{
        inbox::{CommitAckFailure, ConsumerInbox},
        jetstream_consumer::AckFailure,
    };
    let (_broker, client) = Broker::start().await;
    tokio::time::timeout(Duration::from_secs(25), async {
        let (selected, stream, mut consumer) = guarded_fixture(&client, "GUARD_ACK").await;
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("inbox");
        use std::os::unix::fs::DirBuilderExt;
        std::fs::DirBuilder::new()
            .mode(0o700)
            .create(&path)
            .unwrap();
        let mut inbox = ConsumerInbox::create(&path, selected.clone(), "worker".into()).unwrap();
        publish_guarded_fixture(&client, &selected, 1).await;
        let delivery = consumer.next().await.unwrap().unwrap();
        let mut changed = consumer_config(&selected, "worker");
        changed.ack_wait = Duration::from_secs(2);
        stream.update_consumer(changed).await.unwrap();
        let failure = inbox.commit_and_ack_observed(delivery).await.unwrap_err();
        assert!(matches!(
            failure,
            CommitAckFailure::AckUnconfirmed {
                failure: AckFailure::PolicyRefusedBeforeAck,
                ..
            }
        ));
        assert_eq!(inbox.read_prefix(1).unwrap().len(), 1);
        let worker: async_nats::jetstream::consumer::PullConsumer =
            stream.get_consumer("worker").await.unwrap();
        assert_eq!(worker.cached_info().ack_floor.stream_sequence, 0);
        assert_guard_refused(&mut consumer, "latched").await;
        let mut fresh = JetStreamConsumer::bind_guarded(
            client.clone(),
            selected,
            "worker".into(),
            Duration::from_secs(3),
        )
        .await
        .unwrap();
        let delivery = fresh.next().await.unwrap().unwrap();
        assert_eq!(delivery.sequence(), 1);
        inbox.commit_and_ack(delivery).await.unwrap();
        assert_eq!(inbox.read_prefix(1).unwrap().len(), 1);
        let worker: async_nats::jetstream::consumer::PullConsumer =
            stream.get_consumer("worker").await.unwrap();
        assert_eq!(worker.cached_info().ack_floor.stream_sequence, 1);
    })
    .await
    .unwrap();
}

#[tokio::test]
#[ignore = "requires pinned local NATS; scripts/check_jetstream.sh --rust"]
async fn missing_consumer_policy_refuses_and_latches_before_replacement() {
    let (_broker, client) = Broker::start().await;
    tokio::time::timeout(Duration::from_secs(25), async {
        let (selected, stream, mut consumer) = guarded_fixture(&client, "GUARD_MISSING").await;
        stream.delete_consumer("worker").await.unwrap();
        assert_guard_refused(&mut consumer, "policy consumer lookup failed").await;
        stream
            .create_consumer(consumer_config(&selected, "worker"))
            .await
            .unwrap();
        publish_guarded_fixture(&client, &selected, 1).await;
        assert_guard_refused(&mut consumer, "latched").await;
        let worker: async_nats::jetstream::consumer::PullConsumer =
            stream.get_consumer("worker").await.unwrap();
        assert_eq!(worker.cached_info().delivered.stream_sequence, 0);
    })
    .await
    .unwrap();
}

async fn pinned_bind(
    client: &async_nats::Client,
    selected: &DurableScope,
    pin: &str,
) -> Result<JetStreamConsumer, String> {
    JetStreamConsumer::bind_guarded_pinned(
        client.clone(),
        selected.clone(),
        "worker".into(),
        Duration::from_secs(3),
        pin,
    )
    .await
}

async fn pinned_refusal(client: &async_nats::Client, scope: &DurableScope, pin: &str) {
    match pinned_bind(client, scope, pin).await {
        Err(error) => assert!(
            error.contains("independently selected policy pin differs"),
            "{error}"
        ),
        Ok(_) => panic!("replacement or changed policy admitted on restart"),
    }
}

#[tokio::test]
#[ignore = "requires pinned local NATS; scripts/check_jetstream.sh --rust"]
async fn independent_pin_survives_handle_restart_and_normal_delivery_progress() {
    let (_broker, client) = Broker::start().await;
    tokio::time::timeout(Duration::from_secs(25), async {
        let (selected, stream, mut original) = guarded_fixture(&client, "PIN_PROGRESS").await;
        let pin = original.observe_policy_sha256().await.unwrap();
        assert_eq!(pin.len(), 64);
        let worker: async_nats::jetstream::consumer::PullConsumer =
            stream.get_consumer("worker").await.unwrap();
        assert_eq!(worker.cached_info().delivered.stream_sequence, 0);
        publish_guarded_fixture(&client, &selected, 1).await;
        let delivery = original.next().await.unwrap().unwrap();
        assert_eq!(delivery.sequence(), 1);
        delivery.ack().await.unwrap();
        assert_eq!(original.observe_policy_sha256().await.unwrap(), pin);
        drop(original);
        let mut restarted = pinned_bind(&client, &selected, &pin).await.unwrap();
        assert_eq!(restarted.observe_policy_sha256().await.unwrap(), pin);
        publish_guarded_fixture(&client, &selected, 2).await;
        let delivery = restarted.next().await.unwrap().unwrap();
        assert_eq!(delivery.sequence(), 2);
        delivery.ack().await.unwrap();
        let unguarded = JetStreamConsumer::bind(
            client.clone(),
            selected.clone(),
            "worker".into(),
            Duration::from_secs(3),
        )
        .await
        .unwrap();
        assert!(unguarded.observe_policy_sha256().await.is_err());
        let worker: async_nats::jetstream::consumer::PullConsumer =
            stream.get_consumer("worker").await.unwrap();
        assert_eq!(worker.cached_info().ack_floor.stream_sequence, 2);
    })
    .await
    .unwrap();
}

#[tokio::test]
#[ignore = "requires pinned local NATS; scripts/check_jetstream.sh --rust"]
async fn independent_pin_refuses_compatible_stream_and_consumer_changes_after_restart() {
    let (_broker, client) = Broker::start().await;
    tokio::time::timeout(Duration::from_secs(25), async {
        let (selected, stream, consumer) = guarded_fixture(&client, "PIN_EDIT").await;
        let pin = consumer.observe_policy_sha256().await.unwrap();
        drop(consumer);
        let context = async_nats::jetstream::new(client.clone());
        let original = stream.cached_info().config.clone();
        let mut changed = original.clone();
        changed.max_age = Duration::from_secs(7200);
        context.update_stream(changed).await.unwrap();
        pinned_refusal(&client, &selected, &pin).await;
        context.update_stream(original).await.unwrap();
        let restored = pinned_bind(&client, &selected, &pin).await.unwrap();
        assert_eq!(restored.observe_policy_sha256().await.unwrap(), pin);
        drop(restored);
        let mut changed = consumer_config(&selected, "worker");
        changed.ack_wait = Duration::from_secs(5);
        stream.update_consumer(changed).await.unwrap();
        pinned_refusal(&client, &selected, &pin).await;
        // New observation is possible only through a separately explicit
        // unpinned bind; the refused rebind does not silently adopt it.
        let alternate = JetStreamConsumer::bind_guarded(
            client.clone(),
            selected.clone(),
            "worker".into(),
            Duration::from_secs(3),
        )
        .await
        .unwrap();
        assert_ne!(alternate.observe_policy_sha256().await.unwrap(), pin);
        let worker: async_nats::jetstream::consumer::PullConsumer =
            stream.get_consumer("worker").await.unwrap();
        assert_eq!(worker.cached_info().delivered.stream_sequence, 0);
        assert_eq!(worker.cached_info().ack_floor.stream_sequence, 0);
    })
    .await
    .unwrap();
}

#[tokio::test]
#[ignore = "requires pinned local NATS; scripts/check_jetstream.sh --rust"]
async fn independently_pinned_rebind_refuses_same_named_consumer_recreation() {
    let (_broker, client) = Broker::start().await;
    tokio::time::timeout(Duration::from_secs(25), async {
        let (selected, stream, consumer) = guarded_fixture(&client, "PIN_CONSUMER").await;
        let pin = consumer.observe_policy_sha256().await.unwrap();
        drop(consumer);
        let original: async_nats::jetstream::consumer::PullConsumer =
            stream.get_consumer("worker").await.unwrap();
        stream.delete_consumer("worker").await.unwrap();
        let replacement = stream
            .create_consumer(consumer_config(&selected, "worker"))
            .await
            .unwrap();
        assert_eq!(
            replacement.cached_info().config,
            original.cached_info().config
        );
        assert_ne!(
            replacement.cached_info().created,
            original.cached_info().created
        );
        publish_guarded_fixture(&client, &selected, 1).await;
        pinned_refusal(&client, &selected, &pin).await;
        let current: async_nats::jetstream::consumer::PullConsumer =
            stream.get_consumer("worker").await.unwrap();
        assert_eq!(current.cached_info().delivered.stream_sequence, 0);
        assert_eq!(current.cached_info().num_pending, 1);
    })
    .await
    .unwrap();
}

#[tokio::test]
#[ignore = "requires pinned local NATS; scripts/check_jetstream.sh --rust"]
async fn independently_pinned_rebind_refuses_same_named_stream_recreation() {
    let (_broker, client) = Broker::start().await;
    tokio::time::timeout(Duration::from_secs(25), async {
        let (selected, stream, consumer) = guarded_fixture(&client, "PIN_STREAM").await;
        let pin = consumer.observe_policy_sha256().await.unwrap();
        drop(consumer);
        let context = async_nats::jetstream::new(client.clone());
        let config = stream.cached_info().config.clone();
        context.delete_stream(selected.stream()).await.unwrap();
        let replacement = context.create_stream(config).await.unwrap();
        replacement
            .create_consumer(consumer_config(&selected, "worker"))
            .await
            .unwrap();
        publish_guarded_fixture(&client, &selected, 1).await;
        pinned_refusal(&client, &selected, &pin).await;
        let current: async_nats::jetstream::consumer::PullConsumer =
            replacement.get_consumer("worker").await.unwrap();
        assert_eq!(current.cached_info().delivered.stream_sequence, 0);
        assert_eq!(current.cached_info().ack_floor.stream_sequence, 0);
    })
    .await
    .unwrap();
}

#[tokio::test]
#[ignore = "requires pinned local NATS; scripts/check_jetstream.sh --rust"]
async fn independent_pin_survives_persistent_broker_process_restart() {
    let (mut broker, client) = Broker::start().await;
    tokio::time::timeout(Duration::from_secs(30), async {
        let (selected, _, consumer) = guarded_fixture(&client, "PIN_CRASH").await;
        let pin = consumer.observe_policy_sha256().await.unwrap();
        publish_guarded_fixture(&client, &selected, 1).await;
        drop(consumer);
        drop(client);
        let restarted = broker.restart().await;
        let mut consumer = pinned_bind(&restarted, &selected, &pin).await.unwrap();
        assert_eq!(consumer.observe_policy_sha256().await.unwrap(), pin);
        let delivery = consumer.next().await.unwrap().unwrap();
        assert_eq!(delivery.sequence(), 1);
        delivery.ack().await.unwrap();
        assert_eq!(consumer.observe_policy_sha256().await.unwrap(), pin);
    })
    .await
    .unwrap();
}

#[tokio::test]
#[ignore = "requires pinned local NATS; scripts/check_jetstream.sh --rust"]
async fn pinned_observation_binds_exact_application_scope_and_refuses_wrong_pin() {
    let (_broker, client) = Broker::start().await;
    tokio::time::timeout(Duration::from_secs(25), async {
        let (selected, stream, consumer) = guarded_fixture(&client, "PIN_SCOPE").await;
        let pin = consumer.observe_policy_sha256().await.unwrap();
        drop(consumer);
        // Same producer and subject but a different application symbol.
        let other = DurableScope::new(
            selected.stream().into(),
            "guarded".into(),
            Venue::Binance,
            "ETHUSDT".into(),
        )
        .unwrap();
        pinned_refusal(&client, &other, &pin).await;
        pinned_refusal(&client, &selected, &"f".repeat(64)).await;
        match pinned_bind(&client, &selected, &"A".repeat(64)).await {
            Err(error) => assert!(error.contains("invalid JetStream policy SHA-256")),
            Ok(_) => panic!("noncanonical pin admitted"),
        }
        let worker: async_nats::jetstream::consumer::PullConsumer =
            stream.get_consumer("worker").await.unwrap();
        assert_eq!(worker.cached_info().delivered.stream_sequence, 0);
    })
    .await
    .unwrap();
}

#[cfg(unix)]
#[tokio::test]
#[ignore = "requires pinned local NATS; scripts/check_jetstream.sh --rust"]
async fn pinned_inbox_reopen_replays_exact_unacked_prefix_then_extends() {
    use apexes_message_bus::inbox::{CommitOutcome, ConsumerInbox};
    let (_broker, client) = Broker::start().await;
    tokio::time::timeout(Duration::from_secs(25), async {
        let (selected, stream, observer) = guarded_fixture(&client, "PIN_INBOX_REPLAY").await;
        let pin = observer.observe_policy_sha256().await.unwrap();
        drop(observer);
        let root = tempfile::tempdir().unwrap();
        let mut inbox =
            ConsumerInbox::create_pinned(root.path(), selected.clone(), "worker".into(), &pin)
                .unwrap();
        let mut consumer = pinned_bind(&client, &selected, &pin).await.unwrap();
        inbox.verify_consumer(&consumer).unwrap();
        publish_guarded_fixture(&client, &selected, 1).await;
        let delivery = consumer.next().await.unwrap().unwrap();
        assert_eq!(inbox.commit(&delivery).unwrap(), CommitOutcome::Appended);
        drop(delivery);
        drop(consumer);
        drop(inbox);
        let raw = std::fs::read(root.path().join("consumer.json")).unwrap();
        let mut inbox =
            ConsumerInbox::open_pinned(root.path(), selected.clone(), "worker".into(), &pin)
                .unwrap();
        let mut consumer = pinned_bind(&client, &selected, &pin).await.unwrap();
        let replay = consumer.next().await.unwrap().unwrap();
        assert_eq!(replay.sequence(), 1);
        assert!(replay.deliveries() >= 2);
        let result = inbox.commit_and_ack_observed(replay).await.unwrap();
        assert_eq!(result.outcome, CommitOutcome::AlreadyCommitted);
        assert_eq!(
            std::fs::read(root.path().join("consumer.json")).unwrap(),
            raw
        );
        publish_guarded_fixture(&client, &selected, 2).await;
        let next = consumer.next().await.unwrap().unwrap();
        assert_eq!(
            inbox.commit_and_ack(next).await.unwrap(),
            CommitOutcome::Appended
        );
        assert_eq!(inbox.high_water().unwrap(), 2);
        let worker: async_nats::jetstream::consumer::PullConsumer =
            stream.get_consumer("worker").await.unwrap();
        assert_eq!(worker.cached_info().ack_floor.stream_sequence, 2);
        let state: serde_json::Value =
            serde_json::from_slice(&std::fs::read(root.path().join("consumer.json")).unwrap())
                .unwrap();
        assert_eq!(state["version"], 2);
        assert_eq!(state["policy_sha256"], pin);
    })
    .await
    .unwrap();
}

#[cfg(unix)]
#[tokio::test]
#[ignore = "requires pinned local NATS; scripts/check_jetstream.sh --rust"]
async fn pinned_inbox_refuses_unpinned_delivery_before_commit_or_ack() {
    use apexes_message_bus::inbox::{CommitAckFailure, ConsumerInbox};
    let (_broker, client) = Broker::start().await;
    tokio::time::timeout(Duration::from_secs(25), async {
        let (selected, stream, mut unpinned) = guarded_fixture(&client, "PIN_INBOX_UNPINNED").await;
        let pin = unpinned.observe_policy_sha256().await.unwrap();
        let root = tempfile::tempdir().unwrap();
        let mut inbox =
            ConsumerInbox::create_pinned(root.path(), selected.clone(), "worker".into(), &pin)
                .unwrap();
        assert!(inbox.verify_consumer(&unpinned).is_err());
        let raw = std::fs::read(root.path().join("consumer.json")).unwrap();
        publish_guarded_fixture(&client, &selected, 1).await;
        let delivery = unpinned.next().await.unwrap().unwrap();
        let result = inbox.commit_and_ack_observed(delivery).await;
        assert!(matches!(result, Err(CommitAckFailure::CommitRefused(_))));
        assert_eq!(inbox.high_water().unwrap(), 0);
        assert_eq!(
            std::fs::read(root.path().join("consumer.json")).unwrap(),
            raw
        );
        let worker: async_nats::jetstream::consumer::PullConsumer =
            stream.get_consumer("worker").await.unwrap();
        assert_eq!(worker.cached_info().ack_floor.stream_sequence, 0);
        drop(unpinned);
        let mut pinned = pinned_bind(&client, &selected, &pin).await.unwrap();
        let replay = pinned.next().await.unwrap().unwrap();
        assert!(replay.deliveries() >= 2);
        inbox.commit_and_ack(replay).await.unwrap();
        assert_eq!(inbox.high_water().unwrap(), 1);
    })
    .await
    .unwrap();
}

#[cfg(unix)]
#[tokio::test]
#[ignore = "requires pinned local NATS; scripts/check_jetstream.sh --rust"]
async fn tail_and_journal_refuse_freshly_selected_replacement_consumer() {
    use apexes_message_bus::inbox::{ConsumerInbox, InboxTail};
    let (_broker, client) = Broker::start().await;
    tokio::time::timeout(Duration::from_secs(25), async {
        let (selected, stream, original) = guarded_fixture(&client, "PIN_INBOX_REPLACED").await;
        let original_pin = original.observe_policy_sha256().await.unwrap();
        drop(original);
        let root = tempfile::tempdir().unwrap();
        let inbox = ConsumerInbox::create_pinned(
            root.path(),
            selected.clone(),
            "worker".into(),
            &original_pin,
        )
        .unwrap();
        stream.delete_consumer("worker").await.unwrap();
        stream
            .create_consumer(consumer_config(&selected, "worker"))
            .await
            .unwrap();
        let alternate = JetStreamConsumer::bind_guarded(
            client.clone(),
            selected.clone(),
            "worker".into(),
            Duration::from_secs(3),
        )
        .await
        .unwrap();
        let alternate_pin = alternate.observe_policy_sha256().await.unwrap();
        assert_ne!(original_pin, alternate_pin);
        drop(alternate);
        let replacement = pinned_bind(&client, &selected, &alternate_pin)
            .await
            .unwrap();
        assert!(inbox.verify_consumer(&replacement).is_err());
        assert!(InboxTail::new(inbox, replacement, 2, 1).is_err());
        assert!(
            ConsumerInbox::open_pinned(
                root.path(),
                selected.clone(),
                "worker".into(),
                &alternate_pin
            )
            .is_err()
        );
        let original = ConsumerInbox::open_pinned(
            root.path(),
            selected.clone(),
            "worker".into(),
            &original_pin,
        )
        .unwrap();
        assert_eq!(original.high_water().unwrap(), 0);
        let worker: async_nats::jetstream::consumer::PullConsumer =
            stream.get_consumer("worker").await.unwrap();
        assert_eq!(worker.cached_info().delivered.stream_sequence, 0);
    })
    .await
    .unwrap();
}

#[cfg(unix)]
#[tokio::test]
#[ignore = "requires pinned local NATS; scripts/check_jetstream.sh --rust"]
async fn pinned_tail_keeps_original_policy_while_replaying_and_extending() {
    use apexes_message_bus::inbox::{ConsumerInbox, InboxTail};
    let (_broker, client) = Broker::start().await;
    tokio::time::timeout(Duration::from_secs(25), async {
        let (selected, _, observer) = guarded_fixture(&client, "PIN_INBOX_TAIL").await;
        let pin = observer.observe_policy_sha256().await.unwrap();
        drop(observer);
        let root = tempfile::tempdir().unwrap();
        let mut inbox =
            ConsumerInbox::create_pinned(root.path(), selected.clone(), "worker".into(), &pin)
                .unwrap();
        let mut consumer = pinned_bind(&client, &selected, &pin).await.unwrap();
        publish_guarded_fixture(&client, &selected, 1).await;
        inbox
            .commit_and_ack(consumer.next().await.unwrap().unwrap())
            .await
            .unwrap();
        drop(inbox);
        drop(consumer);
        let inbox =
            ConsumerInbox::open_pinned(root.path(), selected.clone(), "worker".into(), &pin)
                .unwrap();
        let consumer = pinned_bind(&client, &selected, &pin).await.unwrap();
        let mut tail = InboxTail::new(inbox, consumer, 2, 1).unwrap();
        assert_eq!(tail.retained_prefix().unwrap(), vec![trade("event-1")]);
        assert_eq!(tail.next_event().await.unwrap(), Some(trade("event-1")));
        publish_guarded_fixture(&client, &selected, 2).await;
        assert_eq!(tail.next_event().await.unwrap(), Some(trade("event-2")));
        assert_eq!(tail.next_event().await.unwrap(), None);
        drop(tail);
        let inbox =
            ConsumerInbox::open_pinned(root.path(), selected, "worker".into(), &pin).unwrap();
        assert_eq!(
            inbox.read_prefix(2).unwrap(),
            vec![trade("event-1"), trade("event-2")]
        );
    })
    .await
    .unwrap();
}

#[cfg(unix)]
#[tokio::test]
#[ignore = "requires pinned local NATS; scripts/check_jetstream.sh --rust"]
async fn legacy_inbox_refuses_pinned_consumer_without_explicit_migration() {
    use apexes_message_bus::inbox::{CommitAckFailure, ConsumerInbox};
    let (_broker, client) = Broker::start().await;
    tokio::time::timeout(Duration::from_secs(25), async {
        let (selected, stream, observer) = guarded_fixture(&client, "PIN_LEGACY").await;
        let pin = observer.observe_policy_sha256().await.unwrap();
        drop(observer);
        let root = tempfile::tempdir().unwrap();
        let mut inbox =
            ConsumerInbox::create(root.path(), selected.clone(), "worker".into()).unwrap();
        let mut pinned = pinned_bind(&client, &selected, &pin).await.unwrap();
        assert!(inbox.verify_consumer(&pinned).is_err());
        let raw = std::fs::read(root.path().join("consumer.json")).unwrap();
        publish_guarded_fixture(&client, &selected, 1).await;
        let delivery = pinned.next().await.unwrap().unwrap();
        assert!(matches!(
            inbox.commit_and_ack_observed(delivery).await,
            Err(CommitAckFailure::CommitRefused(_))
        ));
        assert_eq!(inbox.high_water().unwrap(), 0);
        assert_eq!(
            std::fs::read(root.path().join("consumer.json")).unwrap(),
            raw
        );
        let worker: async_nats::jetstream::consumer::PullConsumer =
            stream.get_consumer("worker").await.unwrap();
        assert_eq!(worker.cached_info().ack_floor.stream_sequence, 0);
        drop(pinned);
        let mut legacy = JetStreamConsumer::bind_guarded(
            client.clone(),
            selected,
            "worker".into(),
            Duration::from_secs(3),
        )
        .await
        .unwrap();
        let delivery = legacy.next().await.unwrap().unwrap();
        assert!(delivery.deliveries() >= 2);
        inbox.commit_and_ack(delivery).await.unwrap();
        assert_eq!(inbox.high_water().unwrap(), 1);
    })
    .await
    .unwrap();
}

#[cfg(unix)]
mod ack_floor_audit {
    use super::*;
    use apexes_message_bus::{
        durable::DurablePublisher,
        inbox::{AckFloorAudit, ConsumerInbox, PrefixCheckpoint},
    };
    use sha2::Digest;

    async fn fixture(
        client: &async_nats::Client,
        name: &str,
    ) -> (DurableScope, async_nats::jetstream::stream::Stream, String) {
        let (scope, stream, observer) = guarded_fixture(client, name).await;
        let pin = observer.observe_policy_sha256().await.unwrap();
        (scope, stream, pin)
    }

    fn selected(
        root: &std::path::Path,
        scope: &DurableScope,
        pin: &str,
        checkpoint: &PrefixCheckpoint,
    ) -> AckFloorAudit {
        AckFloorAudit::open(root, scope.clone(), "worker".into(), pin, checkpoint).unwrap()
    }

    fn stage(root: &std::path::Path) -> Vec<u8> {
        std::fs::write(root.join(".consumer.tmp"), b"uncertain staging").unwrap();
        std::fs::read(root.join("consumer.json")).unwrap()
    }

    fn unchanged(root: &std::path::Path, raw: &[u8]) {
        assert_eq!(std::fs::read(root.join("consumer.json")).unwrap(), raw);
        assert_eq!(
            std::fs::read(root.join(".consumer.tmp")).unwrap(),
            b"uncertain staging"
        );
    }

    async fn floor(stream: &async_nats::jetstream::stream::Stream) -> u64 {
        let worker: async_nats::jetstream::consumer::PullConsumer =
            stream.get_consumer("worker").await.unwrap();
        worker.cached_info().ack_floor.stream_sequence
    }

    #[tokio::test]
    #[ignore = "requires pinned local NATS; scripts/check_jetstream.sh --rust"]
    async fn exact_ack_floor_readback_preserves_stage_and_distinguishes_unselected_suffix() {
        let (_broker, client) = Broker::start().await;
        tokio::time::timeout(Duration::from_secs(25), async {
            let (scope, stream, pin) = fixture(&client, "FLOOR_EXACT").await;
            let root = tempfile::tempdir().unwrap();
            let mut inbox =
                ConsumerInbox::create_pinned(root.path(), scope.clone(), "worker".into(), &pin)
                    .unwrap();
            let mut consumer = pinned_bind(&client, &scope, &pin).await.unwrap();
            publish_guarded_fixture(&client, &scope, 1).await;
            inbox
                .commit_and_ack(consumer.next().await.unwrap().unwrap())
                .await
                .unwrap();
            let first = inbox.prefix_checkpoint(1).unwrap();
            publish_guarded_fixture(&client, &scope, 2).await;
            inbox
                .commit_and_ack(consumer.next().await.unwrap().unwrap())
                .await
                .unwrap();
            let second = inbox.prefix_checkpoint(2).unwrap();
            drop(inbox);
            drop(consumer);
            let raw = stage(root.path());
            let audit = selected(root.path(), &scope, &pin, &first);
            let readback = audit
                .observe(pinned_bind(&client, &scope, &pin).await.unwrap())
                .await
                .unwrap();
            assert_eq!(readback.checkpoint, first);
            assert_eq!(readback.committed_high_water, 2);
            assert_eq!(readback.retained_producer_sequence, Some(2));
            assert!(readback.retained_floor_bytes_match);
            assert!(!readback.floor_within_independent_checkpoint);
            assert!(readback.staging_present);
            assert_eq!(readback.progress.ack_floor_stream_sequence, 2);
            assert_eq!(readback.progress.num_ack_pending, 0);
            assert_eq!(readback.retained_payload_sha256.as_ref().unwrap().len(), 64);
            let audit = selected(root.path(), &scope, &pin, &second);
            let readback = audit
                .observe(pinned_bind(&client, &scope, &pin).await.unwrap())
                .await
                .unwrap();
            assert!(readback.floor_within_independent_checkpoint);
            assert_eq!(floor(&stream).await, 2);
            unchanged(root.path(), &raw);
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    #[ignore = "requires pinned local NATS; scripts/check_jetstream.sh --rust"]
    async fn committed_unacked_event_is_not_claimed_as_acknowledged() {
        let (_broker, client) = Broker::start().await;
        tokio::time::timeout(Duration::from_secs(25), async {
            let (scope, stream, pin) = fixture(&client, "FLOOR_UNACKED").await;
            let root = tempfile::tempdir().unwrap();
            let mut inbox =
                ConsumerInbox::create_pinned(root.path(), scope.clone(), "worker".into(), &pin)
                    .unwrap();
            let mut consumer = pinned_bind(&client, &scope, &pin).await.unwrap();
            publish_guarded_fixture(&client, &scope, 1).await;
            let delivery = consumer.next().await.unwrap().unwrap();
            inbox.commit(&delivery).unwrap();
            drop(delivery);
            drop(consumer);
            let checkpoint = inbox.prefix_checkpoint(1).unwrap();
            drop(inbox);
            let raw = stage(root.path());
            let readback = selected(root.path(), &scope, &pin, &checkpoint)
                .observe(pinned_bind(&client, &scope, &pin).await.unwrap())
                .await
                .unwrap();
            assert_eq!(readback.progress.ack_floor_stream_sequence, 0);
            assert_eq!(readback.progress.num_ack_pending, 1);
            assert_eq!(readback.retained_producer_sequence, None);
            assert_eq!(readback.retained_payload_sha256, None);
            assert!(!readback.retained_floor_bytes_match);
            assert!(!readback.floor_within_independent_checkpoint);
            assert_eq!(floor(&stream).await, 0);
            unchanged(root.path(), &raw);
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    #[ignore = "requires pinned local NATS; scripts/check_jetstream.sh --rust"]
    async fn ack_floor_beyond_local_prefix_refuses_even_when_original_checkpoint_matches() {
        let (_broker, client) = Broker::start().await;
        tokio::time::timeout(Duration::from_secs(25), async {
            let (scope, stream, pin) = fixture(&client, "FLOOR_AHEAD").await;
            let root = tempfile::tempdir().unwrap();
            let mut inbox =
                ConsumerInbox::create_pinned(root.path(), scope.clone(), "worker".into(), &pin)
                    .unwrap();
            let mut consumer = pinned_bind(&client, &scope, &pin).await.unwrap();
            publish_guarded_fixture(&client, &scope, 1).await;
            inbox
                .commit_and_ack(consumer.next().await.unwrap().unwrap())
                .await
                .unwrap();
            let checkpoint = inbox.prefix_checkpoint(1).unwrap();
            drop(inbox);
            // Simulate an external application acknowledging without
            // extending this local journal, or an unselected suffix loss.
            publish_guarded_fixture(&client, &scope, 2).await;
            consumer.next().await.unwrap().unwrap().ack().await.unwrap();
            drop(consumer);
            let raw = stage(root.path());
            let result = selected(root.path(), &scope, &pin, &checkpoint)
                .observe(pinned_bind(&client, &scope, &pin).await.unwrap())
                .await;
            assert!(result.unwrap_err().contains("beyond committed local inbox"));
            assert_eq!(floor(&stream).await, 2);
            unchanged(root.path(), &raw);
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    #[ignore = "requires pinned local NATS; scripts/check_jetstream.sh --rust"]
    async fn deleted_retained_ack_floor_refuses_without_guessing_producer_sequence() {
        let (_broker, client) = Broker::start().await;
        tokio::time::timeout(Duration::from_secs(25), async {
            let (scope, stream, pin) = fixture(&client, "FLOOR_DELETED").await;
            let root = tempfile::tempdir().unwrap();
            let mut inbox =
                ConsumerInbox::create_pinned(root.path(), scope.clone(), "worker".into(), &pin)
                    .unwrap();
            let mut consumer = pinned_bind(&client, &scope, &pin).await.unwrap();
            publish_guarded_fixture(&client, &scope, 1).await;
            inbox
                .commit_and_ack(consumer.next().await.unwrap().unwrap())
                .await
                .unwrap();
            let checkpoint = inbox.prefix_checkpoint(1).unwrap();
            drop(inbox);
            drop(consumer);
            assert!(stream.delete_message(1).await.unwrap());
            let raw = stage(root.path());
            let result = selected(root.path(), &scope, &pin, &checkpoint)
                .observe(pinned_bind(&client, &scope, &pin).await.unwrap())
                .await;
            assert!(result.unwrap_err().contains("retained message unavailable"));
            assert_eq!(floor(&stream).await, 1);
            unchanged(root.path(), &raw);
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    #[ignore = "requires pinned local NATS; scripts/check_jetstream.sh --rust"]
    async fn matching_count_and_policy_do_not_admit_conflicting_retained_payload() {
        let (_broker, client) = Broker::start().await;
        tokio::time::timeout(Duration::from_secs(25), async {
            let (scope, stream, pin) = fixture(&client, "FLOOR_CONFLICT").await;
            let root = tempfile::tempdir().unwrap();
            let mut inbox =
                ConsumerInbox::create_pinned(root.path(), scope.clone(), "worker".into(), &pin)
                    .unwrap();
            // The independently selected local bytes are valid but differ
            // from what the broker actually delivered and acknowledged.
            let mut consumer = pinned_bind(&client, &scope, &pin).await.unwrap();
            publish_guarded_fixture(&client, &scope, 1).await;
            inbox
                .commit_and_ack(consumer.next().await.unwrap().unwrap())
                .await
                .unwrap();
            drop(inbox);
            drop(consumer);
            // Explicitly construct a contradictory local fixture without
            // granting any public journal mutation API. Retain the same
            // envelope sequence, canonical encoding, and policy pin.
            let path = root.path().join("consumer.json");
            let original = std::fs::read_to_string(&path).unwrap();
            assert_eq!(original.matches("event-1").count(), 1);
            std::fs::write(&path, original.replace("event-1", "independent-local")).unwrap();
            let mut inbox =
                ConsumerInbox::open_pinned(root.path(), scope.clone(), "worker".into(), &pin)
                    .unwrap();
            let checkpoint = inbox.prefix_checkpoint(1).unwrap();
            drop(inbox);
            let raw = stage(root.path());
            let result = selected(root.path(), &scope, &pin, &checkpoint)
                .observe(pinned_bind(&client, &scope, &pin).await.unwrap())
                .await;
            assert!(
                result
                    .unwrap_err()
                    .contains("differs from exact local payload")
            );
            assert_eq!(floor(&stream).await, 1);
            unchanged(root.path(), &raw);
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    #[ignore = "requires pinned local NATS; scripts/check_jetstream.sh --rust"]
    async fn filtered_multisubject_stream_uses_producer_sequence_not_stream_sequence() {
        let (_broker, client) = Broker::start().await;
        tokio::time::timeout(Duration::from_secs(25), async {
            let selected_scope = scope("FLOOR_MULTI", "guarded");
            let other = scope("FLOOR_MULTI", "other");
            let stream = async_nats::jetstream::new(client.clone())
                .create_stream(stream_config(
                    selected_scope.stream(),
                    vec![selected_scope.subject(), other.subject()],
                ))
                .await
                .unwrap();
            stream
                .create_consumer(consumer_config(&selected_scope, "worker"))
                .await
                .unwrap();
            let observer = JetStreamConsumer::bind_guarded(
                client.clone(),
                selected_scope.clone(),
                "worker".into(),
                Duration::from_secs(3),
            )
            .await
            .unwrap();
            let pin = observer.observe_policy_sha256().await.unwrap();
            drop(observer);
            let publisher =
                JetStreamPublisher::new(client.clone(), Duration::from_secs(3)).unwrap();
            let receipt = publisher
                .publish(&other.prepare(1, trade("other-1")).unwrap())
                .await
                .unwrap();
            assert_eq!(receipt.stream_sequence, 1);
            let receipt = publisher
                .publish(&selected_scope.prepare(1, trade("event-1")).unwrap())
                .await
                .unwrap();
            assert_eq!(receipt.stream_sequence, 2);
            let root = tempfile::tempdir().unwrap();
            let mut inbox = ConsumerInbox::create_pinned(
                root.path(),
                selected_scope.clone(),
                "worker".into(),
                &pin,
            )
            .unwrap();
            let mut consumer = pinned_bind(&client, &selected_scope, &pin).await.unwrap();
            inbox
                .commit_and_ack(consumer.next().await.unwrap().unwrap())
                .await
                .unwrap();
            let checkpoint = inbox.prefix_checkpoint(1).unwrap();
            drop(inbox);
            drop(consumer);
            let raw = stage(root.path());
            let readback = selected(root.path(), &selected_scope, &pin, &checkpoint)
                .observe(pinned_bind(&client, &selected_scope, &pin).await.unwrap())
                .await
                .unwrap();
            assert_eq!(readback.progress.ack_floor_stream_sequence, 2);
            assert_eq!(readback.progress.ack_floor_consumer_sequence, 1);
            assert_eq!(readback.retained_producer_sequence, Some(1));
            assert!(readback.floor_within_independent_checkpoint);
            assert_eq!(floor(&stream).await, 2);
            unchanged(root.path(), &raw);
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    #[ignore = "requires pinned local NATS; scripts/check_jetstream.sh --rust"]
    async fn audit_requires_independent_checkpoint_and_exact_pinned_consumer() {
        let (_broker, client) = Broker::start().await;
        tokio::time::timeout(Duration::from_secs(25), async {
            let (scope, stream, pin) = fixture(&client, "FLOOR_ADMISSION").await;
            let root = tempfile::tempdir().unwrap();
            let mut inbox =
                ConsumerInbox::create_pinned(root.path(), scope.clone(), "worker".into(), &pin)
                    .unwrap();
            let mut consumer = pinned_bind(&client, &scope, &pin).await.unwrap();
            publish_guarded_fixture(&client, &scope, 1).await;
            inbox
                .commit(&consumer.next().await.unwrap().unwrap())
                .unwrap();
            let checkpoint = inbox.prefix_checkpoint(1).unwrap();
            drop(inbox);
            drop(consumer);
            let raw = stage(root.path());
            let bad = PrefixCheckpoint {
                count: 1,
                sha256: "f".repeat(64),
            };
            assert!(
                AckFloorAudit::open(root.path(), scope.clone(), "worker".into(), &pin, &bad)
                    .is_err()
            );
            assert!(
                AckFloorAudit::open(
                    root.path(),
                    scope.clone(),
                    "worker".into(),
                    &"f".repeat(64),
                    &checkpoint
                )
                .is_err()
            );
            let unpinned = JetStreamConsumer::bind_guarded(
                client.clone(),
                scope.clone(),
                "worker".into(),
                Duration::from_secs(3),
            )
            .await
            .unwrap();
            assert!(
                selected(root.path(), &scope, &pin, &checkpoint)
                    .observe(unpinned)
                    .await
                    .is_err()
            );
            assert_eq!(floor(&stream).await, 0);
            unchanged(root.path(), &raw);
        })
        .await
        .unwrap();
    }
    async fn prefix_fixture(
        client: &async_nats::Client,
        name: &str,
        count: u64,
        acknowledge: bool,
    ) -> (
        DurableScope,
        async_nats::jetstream::stream::Stream,
        String,
        tempfile::TempDir,
        PrefixCheckpoint,
    ) {
        let (scope, stream, pin) = fixture(client, name).await;
        let root = tempfile::tempdir().unwrap();
        let mut inbox =
            ConsumerInbox::create_pinned(root.path(), scope.clone(), "worker".into(), &pin)
                .unwrap();
        let mut consumer = pinned_bind(client, &scope, &pin).await.unwrap();
        for seq in 1..=count {
            publish_guarded_fixture(client, &scope, seq).await;
            let delivery = consumer.next().await.unwrap().unwrap();
            if acknowledge || seq < count {
                inbox.commit_and_ack(delivery).await.unwrap();
            } else {
                inbox.commit(&delivery).unwrap();
            }
        }
        let checkpoint = inbox.prefix_checkpoint(count as u16).unwrap();
        drop(inbox);
        drop(consumer);
        (scope, stream, pin, root, checkpoint)
    }

    #[tokio::test]
    #[ignore = "requires pinned local NATS; scripts/check_jetstream.sh --rust"]
    async fn retained_prefix_twice_correlates_every_selected_row_and_preserves_stage() {
        let (_broker, client) = Broker::start().await;
        tokio::time::timeout(Duration::from_secs(25), async {
            let (scope, stream, pin, root, checkpoint) =
                prefix_fixture(&client, "PREFIX_ALL", 3, true).await;
            let raw = stage(root.path());
            let audit = selected(root.path(), &scope, &pin, &checkpoint);
            let result = audit
                .observe_retained_prefix(pinned_bind(&client, &scope, &pin).await.unwrap())
                .await
                .unwrap();
            assert_eq!(result.checkpoint, checkpoint);
            assert_eq!(result.committed_high_water, 3);
            assert_eq!(result.rows.len(), 3);
            for (index, row) in result.rows.iter().enumerate() {
                let sequence = index as u64 + 1;
                assert_eq!(row.producer_sequence, sequence);
                assert_eq!(row.stream_sequence, sequence);
                assert_eq!(
                    row.payload_sha256,
                    format!(
                        "{:x}",
                        sha2::Sha256::digest(
                            scope
                                .prepare(sequence, trade(&format!("event-{sequence}")))
                                .unwrap()
                                .payload()
                        )
                    )
                );
            }
            assert_eq!(result.ack_floor_mapped_producer_sequence, Some(3));
            assert!(result.staging_present);
            assert_eq!(floor(&stream).await, 3);
            unchanged(root.path(), &raw);
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    #[ignore = "requires pinned local NATS; scripts/check_jetstream.sh --rust"]
    async fn retained_prefix_refuses_deleted_first_or_middle_even_if_floor_matches() {
        let (_broker, client) = Broker::start().await;
        tokio::time::timeout(Duration::from_secs(25), async {
            for deleted in [1, 2] {
                let (scope, stream, pin, root, checkpoint) =
                    prefix_fixture(&client, &format!("PREFIX_MISSING_{deleted}"), 3, true).await;
                assert!(stream.delete_message(deleted).await.unwrap());
                let raw = stage(root.path());
                let error = selected(root.path(), &scope, &pin, &checkpoint)
                    .observe_retained_prefix(pinned_bind(&client, &scope, &pin).await.unwrap())
                    .await
                    .unwrap_err();
                assert!(
                    error.contains("retained prefix producer sequence or exact local bytes differ"),
                    "{error}"
                );
                assert_eq!(floor(&stream).await, 3);
                unchanged(root.path(), &raw);
                async_nats::jetstream::new(client.clone())
                    .delete_stream(scope.stream())
                    .await
                    .unwrap();
            }
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    #[ignore = "requires pinned local NATS; scripts/check_jetstream.sh --rust"]
    async fn retained_prefix_refuses_deleted_final_row() {
        let (_broker, client) = Broker::start().await;
        tokio::time::timeout(Duration::from_secs(25), async {
            let (scope, stream, pin, root, checkpoint) =
                prefix_fixture(&client, "PREFIX_END", 2, true).await;
            assert!(stream.delete_message(2).await.unwrap());
            let raw = stage(root.path());
            let error = selected(root.path(), &scope, &pin, &checkpoint)
                .observe_retained_prefix(pinned_bind(&client, &scope, &pin).await.unwrap())
                .await
                .unwrap_err();
            assert!(
                error.contains("retained prefix message unavailable"),
                "{error}"
            );
            assert_eq!(floor(&stream).await, 2);
            unchanged(root.path(), &raw);
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    #[ignore = "requires pinned local NATS; scripts/check_jetstream.sh --rust"]
    async fn retained_prefix_refuses_conflicting_earlier_payload_with_matching_floor() {
        let (_broker, client) = Broker::start().await;
        tokio::time::timeout(Duration::from_secs(25), async {
            let (scope, stream, pin, root, _) =
                prefix_fixture(&client, "PREFIX_CONFLICT", 3, true).await;
            let path = root.path().join("consumer.json");
            let original = std::fs::read_to_string(&path).unwrap();
            assert_eq!(original.matches("event-1").count(), 1);
            std::fs::write(&path, original.replace("event-1", "different-first")).unwrap();
            let mut inbox =
                ConsumerInbox::open_pinned(root.path(), scope.clone(), "worker".into(), &pin)
                    .unwrap();
            let checkpoint = inbox.prefix_checkpoint(3).unwrap();
            drop(inbox);
            let raw = stage(root.path());
            let error = selected(root.path(), &scope, &pin, &checkpoint)
                .observe_retained_prefix(pinned_bind(&client, &scope, &pin).await.unwrap())
                .await
                .unwrap_err();
            assert!(error.contains("exact local bytes differ"), "{error}");
            assert_eq!(floor(&stream).await, 3);
            unchanged(root.path(), &raw);
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    #[ignore = "requires pinned local NATS; scripts/check_jetstream.sh --rust"]
    async fn retained_prefix_does_not_claim_ack_for_unacked_event_or_unselected_suffix() {
        let (_broker, client) = Broker::start().await;
        tokio::time::timeout(Duration::from_secs(25), async {
            let (scope, stream, pin, root, checkpoint) =
                prefix_fixture(&client, "PREFIX_UNACKED", 3, false).await;
            let mut inbox =
                ConsumerInbox::open_pinned(root.path(), scope.clone(), "worker".into(), &pin)
                    .unwrap();
            let first = inbox.prefix_checkpoint(1).unwrap();
            drop(inbox);
            let raw = stage(root.path());
            let complete = selected(root.path(), &scope, &pin, &checkpoint)
                .observe_retained_prefix(pinned_bind(&client, &scope, &pin).await.unwrap())
                .await
                .unwrap();
            assert_eq!(complete.rows.len(), 3);
            assert_eq!(complete.ack_floor_mapped_producer_sequence, Some(2));
            assert_eq!(complete.progress.num_ack_pending, 1);
            let limited = selected(root.path(), &scope, &pin, &first)
                .observe_retained_prefix(pinned_bind(&client, &scope, &pin).await.unwrap())
                .await
                .unwrap();
            assert_eq!(limited.rows.len(), 1);
            assert_eq!(limited.committed_high_water, 3);
            assert_eq!(limited.ack_floor_mapped_producer_sequence, None);
            assert_eq!(floor(&stream).await, 2);
            unchanged(root.path(), &raw);
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    #[ignore = "requires pinned local NATS; scripts/check_jetstream.sh --rust"]
    async fn retained_prefix_maps_interleaved_subjects_without_conflating_sequences() {
        let (_broker, client) = Broker::start().await;
        tokio::time::timeout(Duration::from_secs(25), async {
            let chosen = scope("PREFIX_MULTI", "guarded");
            let other = scope("PREFIX_MULTI", "other");
            let stream = async_nats::jetstream::new(client.clone())
                .create_stream(stream_config(
                    chosen.stream(),
                    vec![chosen.subject(), other.subject()],
                ))
                .await
                .unwrap();
            stream
                .create_consumer(consumer_config(&chosen, "worker"))
                .await
                .unwrap();
            let observer = JetStreamConsumer::bind_guarded(
                client.clone(),
                chosen.clone(),
                "worker".into(),
                Duration::from_secs(3),
            )
            .await
            .unwrap();
            let pin = observer.observe_policy_sha256().await.unwrap();
            drop(observer);
            let publisher =
                JetStreamPublisher::new(client.clone(), Duration::from_secs(3)).unwrap();
            let root = tempfile::tempdir().unwrap();
            let mut inbox =
                ConsumerInbox::create_pinned(root.path(), chosen.clone(), "worker".into(), &pin)
                    .unwrap();
            let mut consumer = pinned_bind(&client, &chosen, &pin).await.unwrap();
            for seq in 1..=3 {
                publisher
                    .publish(&other.prepare(seq, trade(&format!("other-{seq}"))).unwrap())
                    .await
                    .unwrap();
                publisher
                    .publish(&chosen.prepare(seq, trade(&format!("event-{seq}"))).unwrap())
                    .await
                    .unwrap();
                inbox
                    .commit_and_ack(consumer.next().await.unwrap().unwrap())
                    .await
                    .unwrap();
            }
            let checkpoint = inbox.prefix_checkpoint(3).unwrap();
            drop(inbox);
            drop(consumer);
            let raw = stage(root.path());
            let result = selected(root.path(), &chosen, &pin, &checkpoint)
                .observe_retained_prefix(pinned_bind(&client, &chosen, &pin).await.unwrap())
                .await
                .unwrap();
            assert_eq!(
                result
                    .rows
                    .iter()
                    .map(|row| row.stream_sequence)
                    .collect::<Vec<_>>(),
                vec![2, 4, 6]
            );
            assert_eq!(
                result
                    .rows
                    .iter()
                    .map(|row| row.producer_sequence)
                    .collect::<Vec<_>>(),
                vec![1, 2, 3]
            );
            assert_eq!(result.ack_floor_mapped_producer_sequence, Some(3));
            assert_eq!(floor(&stream).await, 6);
            unchanged(root.path(), &raw);
        })
        .await
        .unwrap();
    }
}

// Guarded operations are intentionally stricter than the legacy handle.
// These tests observe the actual broker cursor, not a mocked pull result.
mod interrupted_operations {
    use super::*;
    use async_nats::jetstream::consumer::PullConsumer;

    async fn progress(
        stream: &async_nats::jetstream::stream::Stream,
    ) -> async_nats::jetstream::consumer::Info {
        let worker: PullConsumer = stream.get_consumer("worker").await.unwrap();
        worker.cached_info().clone()
    }

    async fn wait_for_waiting(stream: &async_nats::jetstream::stream::Stream, waiting: bool) {
        tokio::time::timeout(Duration::from_secs(4), async {
            loop {
                if (progress(stream).await.num_waiting > 0) == waiting {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("broker waiting state did not reach selected value");
    }

    // Observe the server's actual outstanding pull before dropping the
    // future. An unpolled future does not count as an interrupted operation.
    async fn cancel_pending_pull(
        consumer: &mut JetStreamConsumer,
        stream: &async_nats::jetstream::stream::Stream,
    ) {
        let mut pending = Box::pin(consumer.next());
        tokio::select! {
            result = &mut pending => panic!("unexpected completion: {}", result.is_ok()),
            () = wait_for_waiting(stream, true) => {}
        }
        drop(pending);
    }

    #[tokio::test]
    #[ignore = "requires pinned local NATS; scripts/check_jetstream.sh --rust"]
    async fn cancelled_broker_waiting_pull_latches_guard_and_never_acks() {
        let (_broker, client) = Broker::start().await;
        tokio::time::timeout(Duration::from_secs(20), async {
            let (selected, stream, mut consumer) = guarded_fixture(&client, "FENCE_PULL").await;
            let pin = consumer.observe_policy_sha256().await.unwrap();
            cancel_pending_pull(&mut consumer, &stream).await;
            assert_guard_refused(&mut consumer, "latched").await;
            assert!(
                consumer
                    .observe_policy_sha256()
                    .await
                    .unwrap_err()
                    .contains("latched")
            );
            let after = progress(&stream).await;
            assert_eq!(after.ack_floor.stream_sequence, 0);
            assert_eq!(after.delivered.stream_sequence, 0);
            // Do not assume a locally cancelled request has been removed at
            // the server. Wait for expiry before explicitly rebinding.
            wait_for_waiting(&stream, false).await;
            publish_guarded_fixture(&client, &selected, 1).await;
            assert_guard_refused(&mut consumer, "latched").await;
            drop(consumer);
            let mut rebound = JetStreamConsumer::bind_guarded_pinned(
                client.clone(),
                selected.clone(),
                "worker".into(),
                Duration::from_secs(3),
                &pin,
            )
            .await
            .unwrap();
            let delivery = rebound.next().await.unwrap().unwrap();
            assert_eq!(delivery.sequence(), 1);
            assert_eq!(delivery.stream_sequence(), 1);
            assert_eq!(progress(&stream).await.ack_floor.stream_sequence, 0);
            delivery.ack().await.unwrap();
            assert_eq!(progress(&stream).await.ack_floor.stream_sequence, 1);
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    #[ignore = "requires pinned local NATS; scripts/check_jetstream.sh --rust"]
    async fn dropping_unpolled_future_and_clean_empty_batch_leave_guard_usable() {
        let (_broker, client) = Broker::start().await;
        tokio::time::timeout(Duration::from_secs(20), async {
            let (selected, stream, mut consumer) = guarded_fixture(&client, "FENCE_UNPOLLED").await;
            let pin = consumer.observe_policy_sha256().await.unwrap();
            drop(consumer.next());
            assert_eq!(consumer.observe_policy_sha256().await.unwrap(), pin);
            assert!(consumer.next().await.unwrap().is_none());
            assert_eq!(consumer.observe_policy_sha256().await.unwrap(), pin);
            publish_guarded_fixture(&client, &selected, 1).await;
            let delivery = consumer.next().await.unwrap().unwrap();
            assert_eq!(delivery.sequence(), 1);
            // Merely constructing an ACK future does not send an ACK.
            drop(delivery.ack_observed());
            assert_eq!(progress(&stream).await.ack_floor.stream_sequence, 0);
            assert_eq!(consumer.observe_policy_sha256().await.unwrap(), pin);
            let delivery = consumer.next().await.unwrap().unwrap();
            assert_eq!(delivery.sequence(), 1);
            assert!(delivery.deliveries() >= 2);
            delivery.ack().await.unwrap();
            assert_eq!(progress(&stream).await.ack_floor.stream_sequence, 1);
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    #[ignore = "requires pinned local NATS; scripts/check_jetstream.sh --rust"]
    async fn deliberately_dropped_delivery_remains_replayable_without_rebind() {
        let (_broker, client) = Broker::start().await;
        tokio::time::timeout(Duration::from_secs(20), async {
            let (selected, stream, mut consumer) = guarded_fixture(&client, "FENCE_DROP").await;
            let pin = consumer.observe_policy_sha256().await.unwrap();
            publish_guarded_fixture(&client, &selected, 1).await;
            let delivery = consumer.next().await.unwrap().unwrap();
            let seq = delivery.stream_sequence();
            drop(delivery);
            assert_eq!(progress(&stream).await.ack_floor.stream_sequence, 0);
            assert_eq!(consumer.observe_policy_sha256().await.unwrap(), pin);
            let repeat = consumer.next().await.unwrap().unwrap();
            assert_eq!(repeat.stream_sequence(), seq);
            assert_eq!(repeat.sequence(), 1);
            assert!(repeat.deliveries() >= 2);
            repeat.ack().await.unwrap();
            assert_eq!(progress(&stream).await.ack_floor.stream_sequence, seq);
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    #[ignore = "requires pinned local NATS; scripts/check_jetstream.sh --rust"]
    async fn malformed_delivery_latches_without_ack_or_consuming_next_row() {
        let (_broker, client) = Broker::start().await;
        tokio::time::timeout(Duration::from_secs(20), async {
            let (selected, stream, mut consumer) = guarded_fixture(&client, "FENCE_POISON").await;
            let pin = consumer.observe_policy_sha256().await.unwrap();
            let js = async_nats::jetstream::new(client.clone());
            let ack = js
                .publish(
                    selected.subject(),
                    b"not a durable envelope".as_slice().into(),
                )
                .await
                .unwrap()
                .await
                .unwrap();
            assert_eq!(ack.sequence, 1);
            let error = match consumer.next().await {
                Err(error) => error,
                Ok(_) => panic!("malformed row admitted"),
            };
            assert!(error.contains("missing durable event headers"), "{error}");
            let cursor = progress(&stream).await;
            assert_eq!(cursor.ack_floor.stream_sequence, 0);
            assert_eq!(cursor.delivered.stream_sequence, 1);
            assert_eq!(cursor.num_ack_pending, 1);
            let good = selected.prepare(1, trade("good")).unwrap();
            use apexes_message_bus::durable::DurablePublisher;
            let ack = JetStreamPublisher::new(client.clone(), Duration::from_secs(3))
                .unwrap()
                .publish(&good)
                .await
                .unwrap();
            assert_eq!(ack.stream_sequence, 2);
            assert_guard_refused(&mut consumer, "latched").await;
            let after = progress(&stream).await;
            assert_eq!(after.ack_floor.stream_sequence, 0);
            assert_eq!(
                after.delivered.consumer_sequence,
                cursor.delivered.consumer_sequence
            );
            assert_eq!(after.delivered.stream_sequence, 1);
            assert_eq!(after.num_pending, 1);
            // Explicit same-policy rebind must still refuse the poison, not
            // infer it was acknowledged or skip to the valid later event.
            drop(consumer);
            let mut rebound = JetStreamConsumer::bind_guarded_pinned(
                client.clone(),
                selected,
                "worker".into(),
                Duration::from_secs(3),
                &pin,
            )
            .await
            .unwrap();
            assert_guard_refused(&mut rebound, "missing durable event headers").await;
            assert_guard_refused(&mut rebound, "latched").await;
            assert_eq!(progress(&stream).await.ack_floor.stream_sequence, 0);
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    #[ignore = "requires pinned local NATS; scripts/check_jetstream.sh --rust"]
    async fn legacy_unguarded_handle_preserves_retry_after_cancelled_empty_pull() {
        let (_broker, client) = Broker::start().await;
        tokio::time::timeout(Duration::from_secs(20), async {
            let (selected, stream, guarded) = guarded_fixture(&client, "FENCE_LEGACY").await;
            drop(guarded);
            let mut consumer = JetStreamConsumer::bind(
                client.clone(),
                selected.clone(),
                "worker".into(),
                Duration::from_secs(3),
            )
            .await
            .unwrap();
            cancel_pending_pull(&mut consumer, &stream).await;
            wait_for_waiting(&stream, false).await;
            publish_guarded_fixture(&client, &selected, 1).await;
            let delivery = consumer.next().await.unwrap().unwrap();
            assert_eq!(delivery.sequence(), 1);
            delivery.ack().await.unwrap();
            assert_eq!(progress(&stream).await.ack_floor.stream_sequence, 1);
        })
        .await
        .unwrap();
    }
    // Transparent loopback test proxy. Once the selected client writes an
    // ACK request, suppress server-to-client bytes without suppressing the
    // ACK request itself. A separate direct admin client observes the real
    // broker floor. No production transport or credential changes.
    struct AckReplyCut {
        port: u16,
        seen: std::sync::Arc<tokio::sync::Notify>,
        task: tokio::task::JoinHandle<()>,
    }

    impl Drop for AckReplyCut {
        fn drop(&mut self) {
            self.task.abort();
        }
    }

    impl AckReplyCut {
        async fn start(broker_port: u16) -> Self {
            use std::sync::{
                Arc,
                atomic::{AtomicBool, Ordering},
            };
            use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
            let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
                .await
                .unwrap();
            let port = listener.local_addr().unwrap().port();
            let seen = Arc::new(tokio::sync::Notify::new());
            let notification = seen.clone();
            let task = tokio::spawn(async move {
                let (client, _) = listener.accept().await.unwrap();
                let server = tokio::net::TcpStream::connect(("127.0.0.1", broker_port))
                    .await
                    .unwrap();
                let (from_client, mut to_client) = client.into_split();
                let (mut from_server, mut to_server) = server.into_split();
                let cut = AtomicBool::new(false);
                let outgoing = async {
                    let mut reader = BufReader::new(from_client);
                    let mut line = Vec::new();
                    loop {
                        line.clear();
                        if reader.read_until(b'\n', &mut line).await? == 0 {
                            return Ok::<(), std::io::Error>(());
                        }
                        let command = std::str::from_utf8(&line).unwrap();
                        let payload = command.starts_with("PUB ") || command.starts_with("HPUB ");
                        let ack = command.starts_with("PUB $JS.ACK.")
                            || command.starts_with("HPUB $JS.ACK.");
                        let body = if payload {
                            let len: usize = command
                                .split_ascii_whitespace()
                                .last()
                                .unwrap()
                                .parse()
                                .unwrap();
                            assert!(len <= 1024 * 1024);
                            let mut body = vec![0; len + 2];
                            reader.read_exact(&mut body).await?;
                            Some(body)
                        } else {
                            None
                        };
                        if ack {
                            // This precedes forwarding the ACK, so no reply
                            // to that ACK can already have reached the client.
                            cut.store(true, Ordering::Release);
                        }
                        to_server.write_all(&line).await?;
                        if let Some(body) = body {
                            to_server.write_all(&body).await?;
                        }
                        if ack {
                            notification.notify_one();
                        }
                    }
                };
                let incoming = async {
                    let mut bytes = [0; 8192];
                    loop {
                        let n = from_server.read(&mut bytes).await?;
                        if n == 0 {
                            return Ok::<(), std::io::Error>(());
                        }
                        if !cut.load(Ordering::Acquire) {
                            to_client.write_all(&bytes[..n]).await?;
                        }
                    }
                };
                tokio::select! {
                    _ = outgoing => {}
                    _ = incoming => {}
                }
            });
            Self { port, seen, task }
        }

        async fn client(&self, broker: &Broker) -> async_nats::Client {
            let token = broker._root.path().file_name().unwrap().to_str().unwrap();
            async_nats::ConnectOptions::with_token(token.to_owned())
                .connection_timeout(Duration::from_secs(2))
                .max_reconnects(1)
                .ignore_discovered_servers()
                .connect(format!("nats://127.0.0.1:{}", self.port))
                .await
                .unwrap()
        }
    }

    async fn wait_for_ack_floor(stream: &async_nats::jetstream::stream::Stream, expected: u64) {
        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                if progress(stream).await.ack_floor.stream_sequence == expected {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("broker did not apply selected ACK");
    }

    #[tokio::test]
    #[ignore = "requires pinned local NATS; scripts/check_jetstream.sh --rust"]
    async fn ack_applied_but_confirmation_cancelled_latches_guard() {
        let (broker, admin) = Broker::start().await;
        tokio::time::timeout(Duration::from_secs(20), async {
            let (selected, stream, original) = guarded_fixture(&admin, "FENCE_ACK_CANCEL").await;
            let pin = original.observe_policy_sha256().await.unwrap();
            drop(original);
            let proxy = AckReplyCut::start(broker.port).await;
            let mut consumer = JetStreamConsumer::bind_guarded_pinned(
                proxy.client(&broker).await,
                selected.clone(),
                "worker".into(),
                Duration::from_secs(3),
                &pin,
            )
            .await
            .unwrap();
            publish_guarded_fixture(&admin, &selected, 1).await;
            let delivery = consumer.next().await.unwrap().unwrap();
            let mut ack = Box::pin(delivery.ack_observed());
            tokio::select! {
                outcome = &mut ack => panic!("confirmation was not cut: {outcome:?}"),
                () = async {
                    proxy.seen.notified().await;
                    wait_for_ack_floor(&stream, 1).await;
                } => {}
            }
            drop(ack);
            assert_guard_refused(&mut consumer, "latched").await;
            assert_eq!(progress(&stream).await.ack_floor.stream_sequence, 1);
            // The observed broker state proves this ACK happened; it does
            // not turn the interrupted caller's outcome into a confirmation.
            drop(consumer);
            drop(proxy);
            let mut rebound = JetStreamConsumer::bind_guarded_pinned(
                admin.clone(),
                selected.clone(),
                "worker".into(),
                Duration::from_secs(3),
                &pin,
            )
            .await
            .unwrap();
            publish_guarded_fixture(&admin, &selected, 2).await;
            let delivery = rebound.next().await.unwrap().unwrap();
            assert_eq!(delivery.sequence(), 2);
            delivery.ack().await.unwrap();
            assert_eq!(progress(&stream).await.ack_floor.stream_sequence, 2);
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    #[ignore = "requires pinned local NATS; scripts/check_jetstream.sh --rust"]
    async fn ack_applied_but_confirmation_is_lost_remains_ambiguous() {
        use apexes_message_bus::jetstream_consumer::AckFailure;
        let (broker, admin) = Broker::start().await;
        tokio::time::timeout(Duration::from_secs(20), async {
            let (selected, stream, original) = guarded_fixture(&admin, "FENCE_ACK_TIMEOUT").await;
            let pin = original.observe_policy_sha256().await.unwrap();
            drop(original);
            let proxy = AckReplyCut::start(broker.port).await;
            let mut consumer = JetStreamConsumer::bind_guarded_pinned(
                proxy.client(&broker).await,
                selected.clone(),
                "worker".into(),
                Duration::from_secs(3),
                &pin,
            )
            .await
            .unwrap();
            publish_guarded_fixture(&admin, &selected, 1).await;
            let delivery = consumer.next().await.unwrap().unwrap();
            let (result, ()) = tokio::join!(delivery.ack_observed(), async {
                proxy.seen.notified().await;
                wait_for_ack_floor(&stream, 1).await;
            });
            // The inner async-nats confirmation and outer deadline have
            // the same budget. Either can report first; neither proves
            // that the broker did not apply the ACK.
            assert!(
                matches!(
                    result,
                    Err(AckFailure::DeadlineElapsed | AckFailure::BrokerOrTransport)
                ),
                "{result:?}"
            );
            assert_guard_refused(&mut consumer, "latched").await;
            assert_eq!(progress(&stream).await.ack_floor.stream_sequence, 1);
        })
        .await
        .unwrap();
    }
}
