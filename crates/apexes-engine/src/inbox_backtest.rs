//! Replay a selected local inbox prefix without contacting a broker or trading.
use apexes_backtest::InMemoryMarketDataSource;
use apexes_engine::launch_config::LaunchConfig;
use std::path::Path;

#[cfg(unix)]
use apexes_core::{AssetClass, MarketEvent, MarketType, Venue};
#[cfg(unix)]
use apexes_engine::{jetstream_inbox::InboxSelection, launch_config::SessionMode};

#[cfg(unix)]
fn validate_mode(config: &LaunchConfig, selection: &InboxSelection) -> Result<(), String> {
    if !matches!(config.mode, SessionMode::Backtest { .. }) {
        return Err("JetStream inbox replay requires Backtest mode".into());
    }
    let [instrument] = config.instruments.as_slice() else {
        return Err("inbox replay requires one instrument".into());
    };
    if instrument.venue != Venue::Binance
        || instrument.market_type != MarketType::Crypto
        || instrument.asset_class != AssetClass::Spot
        || instrument.symbol != selection.symbol
    {
        return Err("inbox does not match the single Binance Spot instrument".into());
    }
    if config.event_latency.is_some()
        || config.simulated_depth.is_some()
        || config.live_observation.is_some()
    {
        return Err(
            "inbox trade-only replay does not support depth or observation latency policies".into(),
        );
    }
    Ok(())
}

#[cfg(unix)]
fn trades(
    events: impl IntoIterator<Item = MarketEvent>,
    range: &std::ops::Range<chrono::NaiveDate>,
) -> Result<InMemoryMarketDataSource, String> {
    let events = events.into_iter().filter(|event| matches!(event, MarketEvent::Trade(trade) if range.contains(&trade.timestamp.date_naive()))).collect::<Vec<_>>();
    if events.is_empty() {
        return Err("selected inbox prefix contains no trades within the UTC date range".into());
    }
    Ok(InMemoryMarketDataSource::new(events))
}

pub fn prepare(
    config: &LaunchConfig,
    path: Option<&Path>,
) -> Result<Option<InMemoryMarketDataSource>, String> {
    let Some(path) = path else {
        return Ok(None);
    };
    #[cfg(not(unix))]
    {
        let _ = (config, path);
        Err("inbox replay requires Unix-local storage".into())
    }
    #[cfg(unix)]
    {
        let selection = InboxSelection::load(path)?;
        validate_mode(config, &selection)?;
        let SessionMode::Backtest { date_range, .. } = &config.mode else {
            return Err("inbox replay requires Backtest mode".into());
        };
        let events = selection.read_prefix()?;
        Ok(Some(trades(events, date_range)?))
    }
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use crate::tests::{sample_instrument, sample_launch_config};
    use apexes_backtest::HistoricalMarketDataSource;
    use apexes_core::{TradeEvent, binance_network::BinanceNetwork};
    use apexes_message_bus::inbox::ConsumerInbox;
    use chrono::{NaiveDate, TimeZone, Utc};
    use rust_decimal_macros::dec;

    fn selection(path: &Path) -> InboxSelection {
        InboxSelection {
            network: BinanceNetwork::Testnet,
            symbol: "BTCUSDT".into(),
            stream: "binance-testnet-market".into(),
            producer: "binance-testnet-feed".into(),
            durable: "engine-1".into(),
            inbox_dir: path.into(),
            prefix_count: 2,
            policy_sha256: None,
            prefix_checkpoint: None,
        }
    }
    fn config() -> LaunchConfig {
        let start = NaiveDate::from_ymd_opt(2026, 12, 1).unwrap();
        let mut config = sample_launch_config(SessionMode::Backtest {
            date_range: start..start.succ_opt().unwrap(),
            clickhouse_url: "http://127.0.0.1:1".into(),
        });
        config.instruments = vec![sample_instrument("BTCUSDT", Venue::Binance)];
        config
    }
    fn trade(day: u32, hour: u32, id: &str) -> MarketEvent {
        MarketEvent::Trade(TradeEvent {
            symbol: "BTCUSDT".into(),
            venue: Venue::Binance,
            price: dec!(123.45),
            quantity: dec!(0.001),
            side: None,
            trade_id: Some(id.into()),
            timestamp: Utc.with_ymd_and_hms(2026, 12, day, hour, 0, 0).unwrap(),
        })
    }
    #[tokio::test]
    async fn selects_only_trades_in_range_and_preserves_equal_time_order() {
        let config = config();
        let SessionMode::Backtest { date_range, .. } = config.mode else {
            panic!("backtest expected")
        };
        let first = trade(1, 1, "first");
        let second = trade(1, 1, "second");
        let later = trade(1, 2, "later");
        let outside = trade(2, 0, "outside");
        let tick = MarketEvent::Tick(apexes_core::Tick {
            symbol: "BTCUSDT".into(),
            venue: Venue::Binance,
            bid_price: dec!(120),
            bid_size: dec!(1),
            ask_price: dec!(121),
            ask_size: dec!(1),
            timestamp: Utc.with_ymd_and_hms(2026, 12, 1, 1, 0, 0).unwrap(),
        });
        let source = trades(
            vec![
                later.clone(),
                first.clone(),
                outside.clone(),
                second.clone(),
                tick,
            ],
            &date_range,
        )
        .unwrap();
        assert_eq!(source.events().await.unwrap(), vec![first, second, later]);
        assert!(trades(vec![outside], &date_range).is_err());
    }
    #[test]
    fn refuses_incomplete_prefix_and_mismatched_mode_before_replay() {
        let root = tempfile::tempdir().unwrap();
        let dir = root.path().join("inbox");
        std::fs::create_dir(&dir).unwrap();
        let selected = selection(&dir);
        let mut config = config();
        assert!(validate_mode(&config, &selected).is_ok());
        assert!(prepare(&config, None).unwrap().is_none());
        let path = root.path().join("selection.json");
        std::fs::write(&path, serde_json::to_vec(&serde_json::json!({"network":"testnet","symbol":"BTCUSDT","stream":"binance-testnet-market","producer":"binance-testnet-feed","durable":"engine-1","inbox_dir":dir,"prefix_count":2})).unwrap()).unwrap();
        let inbox =
            ConsumerInbox::create(&dir, selected.scope().unwrap(), selected.durable.clone())
                .unwrap();
        drop(inbox);
        let error = prepare(&config, Some(&path)).err().unwrap();
        assert!(error.contains("incomplete"), "{error}");
        config.instruments[0].symbol = "ETHUSDT".into();
        assert!(validate_mode(&config, &selected).is_err());
        config.mode = SessionMode::Paper;
        assert!(validate_mode(&config, &selected).is_err());
    }
    #[tokio::test]
    #[ignore = "requires pinned isolated NATS server; scripts/check_jetstream.sh --rust"]
    async fn real_broker_gateway_to_engine_recovery() {
        use apexes_core::{ApexesError, Instrument, MarketDataProvider};
        use apexes_engine::jetstream_inbox::capture as capture_inbox;
        use apexes_market_data_gateway::jetstream_capture::{
            CaptureConfig, capture as capture_gateway,
        };
        use apexes_message_bus::{
            durable::{DurablePublisher, PreparedEvent, PublishReceipt},
            inbox::CommitOutcome,
            jetstream::JetStreamPublisher,
            jetstream_consumer::JetStreamConsumer,
            outbox::ProducerOutbox,
        };
        use async_nats::jetstream::{
            consumer::pull,
            stream::{Config, DiscardPolicy, StorageType},
        };
        use async_trait::async_trait;
        use futures::{
            StreamExt,
            stream::{self, BoxStream},
        };
        use std::{
            net::TcpListener,
            process::{Child, Command, Stdio},
            sync::atomic::{AtomicUsize, Ordering},
            time::Duration,
        };

        struct Server(Child);
        impl Drop for Server {
            fn drop(&mut self) {
                let _ = self.0.kill();
                let _ = self.0.wait();
            }
        }
        struct Provider {
            events: Vec<MarketEvent>,
            calls: AtomicUsize,
        }
        #[async_trait]
        impl MarketDataProvider for Provider {
            async fn subscribe(
                &self,
                instruments: &[Instrument],
            ) -> Result<BoxStream<'static, MarketEvent>, ApexesError> {
                assert_eq!(instruments.len(), 1);
                assert_eq!(instruments[0].symbol, "BTCUSDT");
                assert_eq!(instruments[0].asset_class, AssetClass::Spot);
                self.calls.fetch_add(1, Ordering::SeqCst);
                Ok(stream::iter(self.events.clone()).boxed())
            }
        }
        struct LostReceipt<'a>(&'a JetStreamPublisher);
        #[async_trait]
        impl DurablePublisher for LostReceipt<'_> {
            async fn publish(&self, event: &PreparedEvent) -> Result<PublishReceipt, String> {
                let receipt = event.publish(self.0).await?;
                assert!(!receipt.duplicate);
                Err("injected lost successful broker receipt".into())
            }
        }
        let binary = std::env::var_os("APEXES_TEST_NATS_SERVER")
            .expect("explicit isolated NATS binary required");
        let root = tempfile::tempdir().unwrap();
        let port = TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port();
        let token = format!(
            "qualification-{}",
            root.path().file_name().unwrap().to_str().unwrap()
        );
        let server_config = root.path().join("nats.conf");
        std::fs::write(&server_config, format!("host: 127.0.0.1\nport: {port}\nauthorization {{ token: \"{token}\" }}\njetstream {{ store_dir: \"{}\"; max_mem_store: 16MB; max_file_store: 64MB }}\n", root.path().join("store").display())).unwrap();
        let mut server = Server(
            Command::new(binary)
                .arg("-c")
                .arg(&server_config)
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
                match async_nats::ConnectOptions::with_token(token.clone())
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
        .expect("isolated broker ready");
        tokio::time::timeout(Duration::from_secs(35), async {
            let inbox_dir = root.path().join("inbox");
            let outbox_dir = root.path().join("outbox");
            std::fs::create_dir(&inbox_dir).unwrap();
            std::fs::create_dir(&outbox_dir).unwrap();
            let selected = selection(&inbox_dir);
            let scope = selected.scope().unwrap();
            let mut capture_config = CaptureConfig { network: selected.network, symbol: selected.symbol.clone(), stream: selected.stream.clone(), producer: selected.producer.clone(), outbox_dir: outbox_dir.clone(), max_events: 1, idle_seconds: 2, publish_timeout_seconds: 3 };
            let mut stream = async_nats::jetstream::new(client.clone()).create_stream(Config {
                name: selected.stream.clone(), subjects: vec![scope.subject()], storage: StorageType::File, discard: DiscardPolicy::New, max_messages: 16, max_bytes: 1024 * 1024, max_message_size: 256 * 1024, max_age: Duration::from_secs(3600), duplicate_window: Duration::from_secs(120), num_replicas: 1, ..Default::default()
            }).await.unwrap();
            let mut broker_consumer = stream.create_consumer(pull::Config { durable_name: Some(selected.durable.clone()), filter_subject: scope.subject(), ack_wait: Duration::from_secs(1), max_ack_pending: 1, max_deliver: -1, ..Default::default() }).await.unwrap();
            let publisher = JetStreamPublisher::new(client.clone(), Duration::from_secs(3)).unwrap();
            let later = trade(1, 2, "later");
            let first = trade(1, 1, "first");
            let tied = trade(1, 1, "tied");
            let outside = trade(2, 0, "outside");
            let tick = MarketEvent::Tick(apexes_core::Tick { symbol: "BTCUSDT".into(), venue: Venue::Binance, bid_price: dec!(120), bid_size: dec!(1), ask_price: dec!(121), ask_size: dec!(1), timestamp: Utc.with_ymd_and_hms(2026, 12, 1, 1, 0, 0).unwrap() });
            let expected = [later.clone(), tick.clone(), first.clone(), tied.clone(), outside.clone()];
            let initial = Provider { events: vec![later.clone()], calls: AtomicUsize::new(0) };
            let mut outbox = ProducerOutbox::create(&outbox_dir, scope.clone()).unwrap();
            assert!(capture_gateway(&capture_config, &initial, &mut outbox, &LostReceipt(&publisher), false).await.is_err());
            assert_eq!(initial.calls.load(Ordering::SeqCst), 1);
            assert!(outbox.pending_attempted().unwrap());
            assert_eq!(stream.info().await.unwrap().state.messages, 1);
            drop(outbox);
            let mut outbox = ProducerOutbox::open(&outbox_dir, scope.clone()).unwrap();
            capture_config.max_events = 4;
            let remaining = Provider { events: vec![tick, first.clone(), tied.clone(), outside], calls: AtomicUsize::new(0) };
            assert!(capture_gateway(&capture_config, &remaining, &mut outbox, &publisher, false).await.is_err());
            assert_eq!(remaining.calls.load(Ordering::SeqCst), 0);
            assert_eq!(capture_gateway(&capture_config, &remaining, &mut outbox, &publisher, true).await.unwrap(), 4);
            assert_eq!(remaining.calls.load(Ordering::SeqCst), 1);
            assert_eq!(outbox.high_water().unwrap(), 5);
            assert!(outbox.pending().unwrap().is_none());
            assert_eq!(stream.info().await.unwrap().state.messages, 5);
            for (i, event) in expected.iter().enumerate() {
                let sequence = i as u64 + 1;
                let raw = stream.get_raw_message(sequence).await.unwrap();
                let prepared = scope.prepare(sequence, event.clone()).unwrap();
                assert_eq!(raw.payload.as_ref(), prepared.payload());
                assert_eq!(raw.headers.get("Nats-Msg-Id").unwrap().as_str(), prepared.message_id());
            }
            let mut inbox = ConsumerInbox::create(&inbox_dir, scope.clone(), selected.durable.clone()).unwrap();
            let mut consumer = JetStreamConsumer::bind(client.clone(), scope.clone(), selected.durable.clone(), Duration::from_secs(3)).await.unwrap();
            let delivery = consumer.next().await.unwrap().unwrap();
            assert_eq!(delivery.sequence(), 1);
            assert_eq!(inbox.commit(&delivery).unwrap(), CommitOutcome::Appended);
            drop(delivery); // crash boundary: no broker ack
            drop(consumer);
            drop(inbox);
            assert_eq!(broker_consumer.info().await.unwrap().num_ack_pending, 1);
            let mut inbox = selected.open().unwrap();
            let mut consumer = JetStreamConsumer::bind(client.clone(), scope.clone(), selected.durable.clone(), Duration::from_secs(3)).await.unwrap();
            assert_eq!(capture_inbox(&mut inbox, &mut consumer, 5).await.unwrap(), 5);
            assert_eq!(inbox.high_water().unwrap(), 5);
            for (i, event) in expected.iter().enumerate() { assert_eq!(inbox.event(i as u64 + 1).unwrap().as_ref(), Some(event)); }
            let info = broker_consumer.info().await.unwrap();
            assert_eq!(info.num_ack_pending, 0);
            assert_eq!(info.ack_floor.stream_sequence, 5);
            assert_eq!(stream.info().await.unwrap().state.messages, 5);
            drop(inbox);
            let path = root.path().join("selection.json");
            std::fs::write(&path, serde_json::to_vec(&serde_json::json!({"network":"testnet","symbol":"BTCUSDT","stream":selected.stream,"producer":selected.producer,"durable":selected.durable,"inbox_dir":inbox_dir,"prefix_count":5})).unwrap()).unwrap();
            let source = prepare(&config(), Some(&path)).unwrap().unwrap();
            assert_eq!(source.events().await.unwrap(), vec![first, tied, later]);
            let mut paper_config = config();
            paper_config.mode = SessionMode::Paper;
            assert_eq!(crate::inbox_paper::prepare(&paper_config, Some(&path)).unwrap().unwrap(), expected.to_vec());
            // A recovered local receipt must not be delivered twice to the
            // fresh simulated session when the broker redelivers it.
            use apexes_engine::jetstream_inbox::InboxTail;
            use futures::TryStreamExt;
            let sixth = trade(2, 1, "sixth");
            let seventh = trade(2, 2, "seventh");
            assert_eq!(outbox.stage(sixth.clone()).unwrap(), 6);
            outbox.publish_pending(&publisher).await.unwrap();
            let mut inbox = selected.open().unwrap();
            let delivery = consumer.next().await.unwrap().unwrap();
            assert_eq!(delivery.sequence(), 6);
            assert_eq!(inbox.commit(&delivery).unwrap(), CommitOutcome::Appended);
            drop(delivery);
            drop(consumer);
            drop(inbox);
            assert_eq!(broker_consumer.info().await.unwrap().num_ack_pending, 1);
            let mut selected = InboxSelection { prefix_count: 7, ..selected };
            assert!(InboxTail::bind(&selected, client.clone(), Duration::from_secs(3), 0).await.is_err());
            let tail = InboxTail::bind(&selected, client.clone(), Duration::from_secs(3), 5).await.unwrap();
            assert_eq!(tail.committed_prefix().unwrap(), 6);
            assert!(selected.open().is_err(), "tail owns inbox exclusively");
            let (events, ()) = tokio::join!(
                crate::inbox_paper::tail_stream(Box::new(tail)).try_collect::<Vec<_>>(),
                async {
                    // Allow at least one empty-pull interval; an empty pull
                    // must not be mistaken for successful prefix exhaustion.
                    tokio::time::sleep(Duration::from_millis(3500)).await;
                    assert_eq!(outbox.stage(seventh.clone()).unwrap(), 7);
                    outbox.publish_pending(&publisher).await.unwrap();
                }
            );
            let mut expected = expected.to_vec();
            expected.extend([sixth, seventh]);
            assert_eq!(events.unwrap(), expected);
            let info = broker_consumer.info().await.unwrap();
            assert_eq!(info.num_ack_pending, 0);
            assert_eq!(info.ack_floor.stream_sequence, 7);
            assert_eq!(stream.info().await.unwrap().state.messages, 7);
            assert_eq!(selected.open().unwrap().high_water().unwrap(), 7);
            selected.prefix_count = 8;
            let mut tail = InboxTail::bind(&selected, client, Duration::from_secs(3), 1).await.unwrap();
            for event in expected { assert_eq!(tail.next_event().await.unwrap(), Some(event)); }
            assert!(tail.next_event().await.err().unwrap().contains("idle budget"));
            assert!(tail.next_event().await.err().unwrap().contains("previously failed"));

        }).await.expect("bounded gateway-to-engine qualification");
    }
}
