//! Worker for the isolated routed TLS cluster qualification. Never invoked
//! against a production deployment; the launcher supplies ephemeral settings.
#![cfg(unix)]

use apexes_core::{MarketEvent, Venue};
use apexes_message_bus::{
    connection::ConnectionConfig,
    durable::DurableScope,
    inbox::{CommitOutcome, ConsumerInbox},
    jetstream::JetStreamPublisher,
    jetstream_consumer::JetStreamConsumer,
    outbox::ProducerOutbox,
};
use async_nats::{Client, connection::State};
use std::{
    fs::{self, DirBuilder},
    os::unix::fs::DirBuilderExt,
    path::{Path, PathBuf},
    time::Duration,
};

async fn connect(role: &str, endpoints: &str, ca: &Path) -> Client {
    ConnectionConfig::new_user(
        endpoints,
        format!("testnet_{role}"),
        std::env::var(format!("APEXES_REMOTE_{}_PASSWORD", role.to_uppercase())).unwrap(),
        Some(ca.into()),
    )
    .unwrap()
    .connect()
    .await
    .unwrap()
}

async fn wait_for_file(path: &Path) {
    tokio::time::timeout(Duration::from_secs(65), async {
        while !path.is_file() {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("partition orchestration did not advance");
}

async fn reconnected(client: &Client, old_leader: &str) {
    tokio::time::timeout(Duration::from_secs(35), async {
        loop {
            if client.connection_state() == State::Connected {
                let node = client.server_info().server_name;
                if node != old_leader && ["node-0", "node-1", "node-2"].contains(&node.as_str()) {
                    client.flush().await.unwrap();
                    return;
                }
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("original client did not reconnect to a surviving broker");
}

#[tokio::test]
#[ignore = "requires isolated TLS cluster launcher; scripts/check_jetstream.sh --rust --partition"]
async fn remote_tls_partition_worker() {
    let root = PathBuf::from(std::env::var_os("APEXES_REMOTE_TEST_DIR").unwrap());
    let endpoints = std::env::var("APEXES_REMOTE_ENDPOINTS").unwrap();
    let old_leader = std::env::var("APEXES_REMOTE_LEADER").unwrap();
    let ca = root.join("ca.pem");
    let outbox_dir = root.join("rust-outbox");
    let inbox_dir = root.join("rust-inbox");
    for directory in [&outbox_dir, &inbox_dir] {
        DirBuilder::new().mode(0o700).create(directory).unwrap();
    }

    let scope = DurableScope::new(
        "binance-testnet-btc-01".into(),
        "binance-testnet-btc-01".into(),
        Venue::Binance,
        "BTCUSDT".into(),
    )
    .unwrap();
    let fixture: serde_json::Value =
        serde_json::from_str(include_str!("fixtures/durable-trade-v1.json")).unwrap();
    let event: MarketEvent = serde_json::from_value(fixture["event"].clone()).unwrap();

    tokio::time::timeout(Duration::from_secs(125), async {
        let capture = connect("capture", &endpoints, &ca).await;
        let inbox_client = connect("inbox", &endpoints, &ca).await;
        assert_eq!(capture.server_info().server_name, old_leader);
        assert_eq!(inbox_client.server_info().server_name, old_leader);

        let publisher = JetStreamPublisher::new(capture.clone(), Duration::from_secs(5)).unwrap();
        let mut consumer = JetStreamConsumer::bind(
            inbox_client.clone(),
            scope.clone(),
            "paper-01".into(),
            Duration::from_secs(8),
        )
        .await
        .unwrap();
        let mut outbox = ProducerOutbox::create(&outbox_dir, scope.clone()).unwrap();
        let mut inbox =
            ConsumerInbox::create(&inbox_dir, scope.clone(), "paper-01".into()).unwrap();

        for seq in 1..=2 {
            assert_eq!(outbox.stage(event.clone()).unwrap(), seq);
            let receipt = outbox.publish_pending(&publisher).await.unwrap();
            assert_eq!(receipt.stream_sequence, seq);
            assert!(!receipt.duplicate);
            let delivery = consumer.next().await.unwrap().unwrap();
            assert_eq!(delivery.sequence(), seq);
            assert_eq!(delivery.event(), &event);
            if seq == 1 {
                let committed = inbox.commit_and_ack_observed(delivery).await.unwrap();
                assert_eq!(committed.outcome, CommitOutcome::Appended);
                assert_eq!(committed.producer_sequence, 1);
                assert_eq!(committed.stream_sequence, 1);
                assert_eq!(committed.delivery_count, 1);
                assert_eq!(committed.committed_high_water, 1);
            } else {
                // Commit the second event but deliberately leave the broker ACK
                // outstanding. Drop the delivery before the partition.
                assert_eq!(inbox.commit(&delivery).unwrap(), CommitOutcome::Appended);
            }
        }
        drop(inbox);
        drop(outbox);
        fs::write(root.join("rust-ready"), b"ready").unwrap();

        // The orchestrator partitions the original broker, confirms election,
        // then authorizes further application work. No application retry or
        // manual transport reconnect occurs during the outage.
        wait_for_file(&root.join("rust-continue")).await;
        reconnected(&capture, &old_leader).await;
        reconnected(&inbox_client, &old_leader).await;
        let mut inbox = ConsumerInbox::open(&inbox_dir, scope.clone(), "paper-01".into()).unwrap();
        let mut outbox = ProducerOutbox::open(&outbox_dir, scope.clone()).unwrap();
        assert_eq!(inbox.high_water().unwrap(), 2);
        assert_eq!(outbox.high_water().unwrap(), 2);
        assert!(outbox.pending().unwrap().is_none());

        let delivery = consumer.next().await.unwrap().unwrap();
        assert_eq!(delivery.sequence(), 2);
        assert!(delivery.deliveries() >= 2);
        assert_eq!(delivery.event(), &event);
        let committed = inbox.commit_and_ack_observed(delivery).await.unwrap();
        assert_eq!(committed.outcome, CommitOutcome::AlreadyCommitted);
        assert_eq!(committed.producer_sequence, 2);
        assert_eq!(committed.stream_sequence, 2);
        assert!(committed.delivery_count >= 2);
        assert_eq!(committed.committed_high_water, 2);
        let duplicate = scope
            .prepare(1, event.clone())
            .unwrap()
            .publish(&publisher)
            .await
            .unwrap();
        assert!(duplicate.duplicate);
        assert_eq!(duplicate.stream_sequence, 1);

        // Reconnected restricted user still cannot publish a foreign scope.
        let foreign = DurableScope::new(
            "binance-mainnet-btc-01".into(),
            "binance-mainnet-btc-01".into(),
            Venue::Binance,
            "BTCUSDT".into(),
        )
        .unwrap();
        assert!(
            foreign
                .prepare(1, event.clone())
                .unwrap()
                .publish(&publisher)
                .await
                .is_err()
        );
        assert_eq!(outbox.stage(event.clone()).unwrap(), 3);
        let receipt = outbox.publish_pending(&publisher).await.unwrap();
        assert_eq!(receipt.stream_sequence, 3);
        assert!(!receipt.duplicate);
        let delivery = consumer.next().await.unwrap().unwrap();
        assert_eq!(delivery.sequence(), 3);
        assert_eq!(
            inbox.commit_and_ack(delivery).await.unwrap(),
            CommitOutcome::Appended
        );
        assert_eq!(inbox.high_water().unwrap(), 3);
        assert_eq!(outbox.high_water().unwrap(), 3);
        assert!(outbox.pending().unwrap().is_none());
        for seq in 1..=3 {
            assert_eq!(inbox.event(seq).unwrap().as_ref(), Some(&event));
        }
    })
    .await
    .expect("bounded remote recovery worker timed out");
}
