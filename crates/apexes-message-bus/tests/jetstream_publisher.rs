//! Explicit real-server test. Starts only its own authenticated loopback server.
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

struct Server(Child);
impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[tokio::test]
#[ignore = "requires the pinned local NATS executable; scripts/check_jetstream.sh --rust"]
async fn publishes_exact_bytes_and_validates_broker_receipts() {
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
    std::fs::write(&config, format!("host: 127.0.0.1\nport: {port}\nauthorization {{ token: \"{token}\" }}\njetstream {{ store_dir: \"{}\"; max_mem_store: 16MB; max_file_store: 64MB }}\n", root.path().join("store").display())).unwrap();
    let mut server = Server(
        Command::new(binary)
            .arg("-c")
            .arg(&config)
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap(),
    );
    let client = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            assert!(
                server.0.try_wait().unwrap().is_none(),
                "isolated server exited"
            );
            match async_nats::ConnectOptions::with_token(token.to_string())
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
    .expect("isolated server ready");
    tokio::time::timeout(Duration::from_secs(25), async {
        let scope = DurableScope::new(
            "MARKET".into(),
            "feed-1".into(),
            Venue::Binance,
            "BTCUSDT".into(),
        )
        .unwrap();
        let event = MarketEvent::Trade(TradeEvent {
            symbol: "BTCUSDT".into(),
            venue: Venue::Binance,
            price: dec!(123.45),
            quantity: dec!(0.001),
            side: None,
            trade_id: Some("trade-1".into()),
            timestamp: chrono::DateTime::from_timestamp(1700000000, 0).unwrap(),
        });
        let mut stream = async_nats::jetstream::new(client.clone())
            .create_stream(Config {
                name: scope.stream().into(),
                subjects: vec![scope.subject()],
                storage: StorageType::File,
                discard: DiscardPolicy::New,
                max_messages: 1,
                max_bytes: 1024 * 1024,
                max_message_size: 256 * 1024,
                max_age: Duration::from_secs(3600),
                duplicate_window: Duration::from_secs(60),
                num_replicas: 1,
                ..Default::default()
            })
            .await
            .unwrap();
        assert!(JetStreamPublisher::new(client.clone(), Duration::ZERO).is_err());
        assert!(JetStreamPublisher::new(client.clone(), Duration::from_secs(31)).is_err());
        let publisher = JetStreamPublisher::new(client.clone(), Duration::from_secs(3)).unwrap();
        let prepared = scope.prepare(1, event.clone()).unwrap();
        let wrong_scope = DurableScope::new(
            "OTHER".into(),
            "feed-1".into(),
            Venue::Binance,
            "BTCUSDT".into(),
        )
        .unwrap();
        assert!(
            wrong_scope
                .prepare(1, event.clone())
                .unwrap()
                .publish(&publisher)
                .await
                .is_err()
        );
        assert_eq!(stream.info().await.unwrap().state.messages, 0);
        #[cfg(unix)]
        qualify_outbox(&publisher, scope.clone(), event.clone()).await;
        #[cfg(not(unix))]
        {
            let first = prepared.publish(&publisher).await.unwrap();
            assert_eq!(first.stream, "MARKET");
            assert_eq!(first.stream_sequence, 1);
            assert!(!first.duplicate);
        }
        let retry = prepared.publish(&publisher).await.unwrap();
        assert_eq!(retry.stream_sequence, 1);
        assert!(retry.duplicate);
        assert!(
            scope
                .prepare(2, event.clone())
                .unwrap()
                .publish(&publisher)
                .await
                .is_err()
        );
        assert_eq!(stream.info().await.unwrap().state.messages, 1);
        let raw = stream.get_raw_message(1).await.unwrap();
        assert_eq!(raw.subject.as_str(), prepared.subject());
        assert_eq!(
            raw.payload.as_ref(),
            include_bytes!("fixtures/durable-trade-v1.json")
        );
        assert_eq!(
            raw.headers.get("Nats-Expected-Stream").unwrap().as_str(),
            "MARKET"
        );
        let id = raw.headers.get("Nats-Msg-Id").unwrap().as_str();
        assert_eq!(
            scope
                .decode(raw.subject.as_str(), id, &raw.payload)
                .unwrap(),
            (1, event.clone())
        );
        qualify_consumer(client, scope, event, &stream).await;
    })
    .await
    .expect("bounded real-server test");
}

async fn qualify_consumer(
    client: async_nats::Client,
    scope: DurableScope,
    event: MarketEvent,
    stream: &async_nats::jetstream::stream::Stream,
) {
    let config = pull::Config {
        durable_name: Some("worker".into()),
        filter_subject: scope.subject(),
        ack_wait: Duration::from_secs(1),
        max_ack_pending: 1,
        max_deliver: -1,
        ..Default::default()
    };
    stream
        .create_consumer(pull::Config {
            durable_name: Some("bad-worker".into()),
            max_ack_pending: 2,
            ..config.clone()
        })
        .await
        .unwrap();
    assert!(
        JetStreamConsumer::bind(
            client.clone(),
            scope.clone(),
            "bad-worker".into(),
            Duration::from_secs(3)
        )
        .await
        .is_err()
    );
    assert!(
        JetStreamConsumer::bind(
            client.clone(),
            scope.clone(),
            "missing-worker".into(),
            Duration::from_secs(3)
        )
        .await
        .is_err()
    );
    let mut broker_consumer = stream.create_consumer(config).await.unwrap();
    let mut consumer = JetStreamConsumer::bind(
        client.clone(),
        scope.clone(),
        "worker".into(),
        Duration::from_secs(3),
    )
    .await
    .unwrap();
    #[cfg(unix)]
    let inbox_root = tempfile::tempdir().unwrap();
    #[cfg(unix)]
    let mut inbox = apexes_message_bus::inbox::ConsumerInbox::create(
        inbox_root.path(),
        scope.clone(),
        "worker".into(),
    )
    .unwrap();
    let first = consumer.next().await.unwrap().unwrap();
    assert_eq!(first.event(), &event);
    assert_eq!(first.sequence(), 1);
    assert_eq!(first.stream_sequence(), 1);
    assert_eq!(first.deliveries(), 1);
    #[cfg(unix)]
    {
        use apexes_message_bus::inbox::CommitOutcome;
        assert_eq!(inbox.commit(&first).unwrap(), CommitOutcome::Appended);
        assert_eq!(inbox.event(1).unwrap(), Some(event.clone()));
        drop(inbox);
    }
    drop(first);
    assert_eq!(broker_consumer.info().await.unwrap().num_ack_pending, 1);
    drop(consumer);
    let mut consumer = JetStreamConsumer::bind(
        client.clone(),
        scope.clone(),
        "worker".into(),
        Duration::from_secs(3),
    )
    .await
    .unwrap();
    let retry = consumer.next().await.unwrap().unwrap();
    assert_eq!(retry.event(), &event);
    assert_eq!(retry.stream_sequence(), 1);
    assert!(retry.deliveries() >= 2);
    #[cfg(unix)]
    {
        use apexes_message_bus::inbox::{CommitOutcome, ConsumerInbox};
        let mut inbox =
            ConsumerInbox::open(inbox_root.path(), scope.clone(), "worker".into()).unwrap();
        let receipt = inbox.commit_and_ack_observed(retry).await.unwrap();
        assert_eq!(receipt.outcome, CommitOutcome::AlreadyCommitted);
        assert_eq!(receipt.producer_sequence, 1);
        assert_eq!(receipt.stream_sequence, 1);
        assert!(receipt.delivery_count >= 2);
        assert_eq!(receipt.committed_high_water, 1);
        assert_eq!(inbox.high_water().unwrap(), 1);
        assert_eq!(inbox.event(1).unwrap(), Some(event.clone()));
    }
    #[cfg(not(unix))]
    retry.ack().await.unwrap();
    let info = broker_consumer.info().await.unwrap();
    assert_eq!(info.num_ack_pending, 0);
    assert_eq!(info.ack_floor.stream_sequence, 1);
    drop(consumer);
    let mut consumer = JetStreamConsumer::bind(
        client.clone(),
        scope,
        "worker".into(),
        Duration::from_secs(3),
    )
    .await
    .unwrap();
    assert!(consumer.next().await.unwrap().is_none());

    // A raw producer bypassing the adapter must not be acknowledged. The
    // consumer rejects a malformed identity and leaves the durable pending.
    let poison = DurableScope::new(
        "POISON".into(),
        "poison-feed".into(),
        Venue::Binance,
        "BTCUSDT".into(),
    )
    .unwrap();
    let context = async_nats::jetstream::new(client.clone());
    let poison_stream = context
        .create_stream(Config {
            name: poison.stream().into(),
            subjects: vec![poison.subject()],
            storage: StorageType::File,
            discard: DiscardPolicy::New,
            max_messages: 1,
            max_bytes: 1024 * 1024,
            max_message_size: 256 * 1024,
            max_age: Duration::from_secs(3600),
            num_replicas: 1,
            ..Default::default()
        })
        .await
        .unwrap();
    let mut poison_broker = poison_stream
        .create_consumer(pull::Config {
            durable_name: Some("poison-worker".into()),
            filter_subject: poison.subject(),
            ack_wait: Duration::from_secs(1),
            max_ack_pending: 1,
            max_deliver: -1,
            ..Default::default()
        })
        .await
        .unwrap();
    let prepared = poison.prepare(1, event).unwrap();
    let mut headers = async_nats::HeaderMap::new();
    headers.insert("Nats-Expected-Stream", poison.stream());
    headers.insert("Nats-Msg-Id", "v1:poison-feed:999");
    context
        .publish_with_headers(
            poison.subject(),
            headers,
            prepared.payload().to_vec().into(),
        )
        .await
        .unwrap()
        .await
        .unwrap();
    let mut consumer = JetStreamConsumer::bind(
        client,
        poison,
        "poison-worker".into(),
        Duration::from_secs(3),
    )
    .await
    .unwrap();
    assert!(consumer.next().await.is_err());
    assert_eq!(poison_broker.info().await.unwrap().num_ack_pending, 1);
    assert!(consumer.next().await.is_err());
    assert_eq!(
        poison_broker
            .info()
            .await
            .unwrap()
            .ack_floor
            .stream_sequence,
        0
    );
}

#[cfg(unix)]
async fn qualify_outbox(publisher: &JetStreamPublisher, scope: DurableScope, event: MarketEvent) {
    use apexes_message_bus::{
        durable::{DurablePublisher, PreparedEvent, PublishReceipt},
        outbox::{ProducerOutbox, PublishFailure},
    };

    struct LostReceipt<'a>(&'a JetStreamPublisher);
    #[async_trait::async_trait]
    impl DurablePublisher for LostReceipt<'_> {
        async fn publish(&self, event: &PreparedEvent) -> Result<PublishReceipt, String> {
            let receipt = event.publish(self.0).await?;
            assert_eq!(receipt.stream, "MARKET");
            assert_eq!(receipt.stream_sequence, 1);
            assert!(!receipt.duplicate);
            Err("injected lost receipt after broker acceptance".into())
        }
    }

    let root = tempfile::tempdir().unwrap();
    let mut outbox = ProducerOutbox::create(root.path(), scope.clone()).unwrap();
    assert_eq!(outbox.stage(event.clone()).unwrap(), 1);
    drop(outbox);
    let mut outbox = ProducerOutbox::open(root.path(), scope.clone()).unwrap();
    assert_eq!(
        outbox
            .publish_pending_observed(&LostReceipt(publisher))
            .await
            .unwrap_err(),
        PublishFailure::PublishUnconfirmed {
            producer_sequence: 1,
            explicit_retry: false,
            reason: "injected lost receipt after broker acceptance".into(),
        }
    );
    drop(outbox);
    let mut outbox = ProducerOutbox::open(root.path(), scope.clone()).unwrap();
    assert!(outbox.pending_attempted().unwrap());
    assert!(outbox.publish_pending(publisher).await.is_err());
    let confirmed = outbox.retry_pending_observed(publisher).await.unwrap();
    assert_eq!(confirmed.producer_sequence, 1);
    assert!(confirmed.explicit_retry);
    assert_eq!(confirmed.receipt.stream, "MARKET");
    assert_eq!(confirmed.receipt.stream_sequence, 1);
    assert!(confirmed.receipt.duplicate);
    drop(outbox);
    let mut outbox = ProducerOutbox::open(root.path(), scope).unwrap();
    assert!(outbox.pending().unwrap().is_none());
    assert_eq!(outbox.stage(event).unwrap(), 2);
}
