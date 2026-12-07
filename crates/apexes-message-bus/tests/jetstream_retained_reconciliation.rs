//! Isolated real-broker qualification, no external account or market feed.
#![cfg(unix)]
use apexes_core::{MarketEvent, TradeEvent, Venue};
use apexes_message_bus::{
    durable::{DurablePublisher, DurableScope, PreparedEvent, PublishReceipt},
    jetstream::JetStreamPublisher,
    outbox::{ProducerOutbox, ReconcileFailure, RetainedPublication},
};
use async_nats::{
    HeaderMap, header,
    jetstream::stream::{Config, DiscardPolicy, StorageType},
};
use rust_decimal_macros::dec;
use std::{
    net::TcpListener,
    path::Path,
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

async fn isolated(root: &Path) -> (Server, async_nats::Client) {
    let executable = std::env::var_os("APEXES_TEST_NATS_SERVER")
        .expect("explicit isolated NATS executable required");
    let port = TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    let config = root.join("server.conf");
    let token = root.file_name().unwrap().to_str().unwrap();
    std::fs::write(&config, format!(
        "host: 127.0.0.1\nport: {port}\nauthorization {{ token: \"{token}\" }}\njetstream {{ store_dir: \"{}\"; max_mem_store: 16MB; max_file_store: 64MB }}\n",
        root.join("store").display()
    )).unwrap();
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
            match async_nats::ConnectOptions::with_token(token.to_string())
                .connection_timeout(Duration::from_millis(300))
                .max_reconnects(1)
                .ignore_discovered_servers()
                .connect(format!("nats://127.0.0.1:{port}"))
                .await
            {
                Ok(c) => break c,
                Err(_) => tokio::time::sleep(Duration::from_millis(100)).await,
            }
        }
    })
    .await
    .expect("isolated broker ready");
    (server, client)
}

fn scope(producer: &str) -> DurableScope {
    DurableScope::new(
        "MARKET".into(),
        producer.into(),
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

struct LostReceipt<'a>(&'a JetStreamPublisher);
#[async_trait::async_trait]
impl DurablePublisher for LostReceipt<'_> {
    async fn publish(&self, event: &PreparedEvent) -> Result<PublishReceipt, String> {
        let receipt = event.publish(self.0).await?;
        assert!(!receipt.duplicate);
        Err("injected receipt loss".into())
    }
}

async fn raw_publish(
    context: &async_nats::jetstream::Context,
    subject: String,
    message_id: &str,
    payload: &[u8],
) -> u64 {
    let mut headers = HeaderMap::new();
    headers.insert(header::NATS_MESSAGE_ID, message_id);
    headers.insert(header::NATS_EXPECTED_STREAM, "MARKET");
    let ack = context
        .publish_with_headers(subject, headers, payload.to_vec().into())
        .await
        .unwrap()
        .await
        .unwrap();
    assert!(!ack.duplicate);
    ack.sequence
}

#[tokio::test]
#[ignore = "requires pinned isolated NATS; scripts/check_jetstream.sh --rust"]
async fn selected_retained_publication_recovers_without_republish_after_dedup_expiry() {
    let root = tempfile::tempdir().unwrap();
    let (_server, client) = isolated(root.path()).await;
    tokio::time::timeout(Duration::from_secs(20), async {
        let context = async_nats::jetstream::new(client.clone());
        let mut stream = context
            .create_stream(Config {
                name: "MARKET".into(),
                subjects: vec!["apexes.market.v1.*".into()],
                storage: StorageType::File,
                discard: DiscardPolicy::New,
                max_messages: 100,
                max_bytes: 1024 * 1024,
                max_age: Duration::from_secs(60),
                duplicate_window: Duration::from_secs(1),
                num_replicas: 1,
                ..Default::default()
            })
            .await
            .unwrap();
        let publisher = JetStreamPublisher::new(client.clone(), Duration::from_secs(3)).unwrap();
        let source = scope("source");
        let foreign = scope("foreign");
        // A shared stream sequence is intentionally not the producer sequence.
        let other = foreign
            .prepare(1, event("foreign"))
            .unwrap()
            .publish(&publisher)
            .await
            .unwrap();
        assert_eq!(other.stream_sequence, 1);
        let local = tempfile::tempdir().unwrap();
        let mut outbox = ProducerOutbox::create(local.path(), source.clone()).unwrap();
        assert!(matches!(
            outbox.reconcile_pending_retained(&publisher, 1).await,
            Err(ReconcileFailure::Refused(_))
        ));
        assert_eq!(outbox.stage(event("original")).unwrap(), 1);
        assert!(matches!(
            outbox.reconcile_pending_retained(&publisher, 1).await,
            Err(ReconcileFailure::Refused(_))
        ));
        assert!(
            outbox
                .publish_pending(&LostReceipt(&publisher))
                .await
                .is_err()
        );
        let original = outbox.pending().unwrap().unwrap();
        assert_eq!(stream.info().await.unwrap().state.messages, 2);
        drop(outbox);
        // An identical ID can be accepted again once the dedup window expires.
        tokio::time::sleep(Duration::from_millis(1500)).await;
        let conflict = source.prepare(1, event("conflict")).unwrap();
        let seq = conflict.publish(&publisher).await.unwrap();
        assert_eq!(seq.stream_sequence, 3);
        assert!(!seq.duplicate);
        let wrong_id =
            raw_publish(&context, source.subject(), "wrong-id", original.payload()).await;
        assert_eq!(wrong_id, 4);
        let wrong_subject = raw_publish(
            &context,
            foreign.subject(),
            "wrong-subject",
            original.payload(),
        )
        .await;
        assert_eq!(wrong_subject, 5);
        let mut outbox = ProducerOutbox::open(local.path(), source.clone()).unwrap();
        let snapshot = std::fs::read(local.path().join("producer.json")).unwrap();
        for wrong in [1, 3, 4, 5, 999] {
            assert!(matches!(
                outbox.reconcile_pending_retained(&publisher, wrong).await,
                Err(ReconcileFailure::Unverified(_))
            ));
            assert_eq!(
                std::fs::read(local.path().join("producer.json")).unwrap(),
                snapshot
            );
            assert!(outbox.pending_attempted().unwrap());
            assert_eq!(
                outbox.pending().unwrap().unwrap().payload(),
                original.payload()
            );
            assert_eq!(stream.info().await.unwrap().state.messages, 5);
        }
        let result = outbox
            .reconcile_pending_retained(&publisher, 2)
            .await
            .unwrap();
        assert_eq!(
            result,
            RetainedPublication {
                producer_sequence: 1,
                stream: "MARKET".into(),
                stream_sequence: 2,
                message_id: original.message_id(),
            }
        );
        assert_eq!(stream.info().await.unwrap().state.messages, 5);
        assert_eq!(
            stream.get_raw_message(2).await.unwrap().payload.as_ref(),
            original.payload()
        );
        assert_eq!(
            stream.get_raw_message(3).await.unwrap().payload.as_ref(),
            conflict.payload()
        );
        drop(outbox);
        let mut outbox = ProducerOutbox::open(local.path(), source).unwrap();
        assert!(outbox.pending().unwrap().is_none());
        assert_eq!(outbox.high_water().unwrap(), 1);
        assert!(matches!(
            outbox.reconcile_pending_retained(&publisher, 2).await,
            Err(ReconcileFailure::Refused(_))
        ));
        assert_eq!(outbox.stage(event("next")).unwrap(), 2);
        let next = outbox.publish_pending_observed(&publisher).await.unwrap();
        assert_eq!(next.producer_sequence, 2);
        assert_eq!(next.receipt.stream_sequence, 6);
        assert_eq!(stream.info().await.unwrap().state.messages, 6);
    })
    .await
    .expect("bounded real-broker reconciliation");
}

#[tokio::test]
#[ignore = "requires pinned isolated NATS; scripts/check_jetstream.sh --rust"]
async fn missing_or_incompatible_stream_never_authorizes_cleanup() {
    let root = tempfile::tempdir().unwrap();
    let (_server, client) = isolated(root.path()).await;
    tokio::time::timeout(Duration::from_secs(15), async {
        let context = async_nats::jetstream::new(client.clone());
        let publisher = JetStreamPublisher::new(client, Duration::from_secs(3)).unwrap();
        let source = scope("source");
        let local = tempfile::tempdir().unwrap();
        let mut outbox = ProducerOutbox::create(local.path(), source.clone()).unwrap();
        outbox.stage(event("pending")).unwrap();
        assert!(outbox.publish_pending(&publisher).await.is_err());
        let original = outbox.pending().unwrap().unwrap();
        let snapshot = std::fs::read(local.path().join("producer.json")).unwrap();
        assert!(matches!(
            outbox.reconcile_pending_retained(&publisher, 1).await,
            Err(ReconcileFailure::Unverified(_))
        ));
        let mut stream = context
            .create_stream(Config {
                name: "MARKET".into(),
                subjects: vec![source.subject()],
                storage: StorageType::Memory,
                discard: DiscardPolicy::New,
                max_messages: 10,
                max_bytes: 1024 * 1024,
                max_age: Duration::from_secs(60),
                ..Default::default()
            })
            .await
            .unwrap();
        // Even exact bytes in an incompatible stream are refused.
        let ack = original.publish(&publisher).await.unwrap();
        assert_eq!(ack.stream_sequence, 1);
        assert!(matches!(
            outbox.reconcile_pending_retained(&publisher, 1).await,
            Err(ReconcileFailure::Unverified(_))
        ));
        assert_eq!(
            std::fs::read(local.path().join("producer.json")).unwrap(),
            snapshot
        );
        assert!(outbox.pending_attempted().unwrap());
        assert_eq!(stream.info().await.unwrap().state.messages, 1);
    })
    .await
    .expect("bounded negative broker qualification");
}
