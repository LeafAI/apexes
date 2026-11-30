//! Live integration test: subscribes to real Binance market data and
//! ingests it into a real local ClickHouse instance via
//! `run_ingestion_loop`. Excluded from default `cargo test` -- run
//! explicitly:
//!   docker compose up -d clickhouse
//!   cargo test -p apexes-market-data --test live_ingestion -- --ignored

use apexes_core::{AssetClass, Instrument, MarketType, Venue};
use apexes_market_data::BinanceMarketDataProvider;
use apexes_market_data::ingestion::run_ingestion_loop;
use apexes_message_bus::MarketEventBus;
use apexes_storage::{EventType, StorageReader, StorageWriter};
use rust_decimal_macros::dec;
use std::time::Duration;

const CLICKHOUSE_URL: &str = "http://localhost:8123";

#[tokio::test]
#[ignore]
async fn ingests_real_binance_trades_into_clickhouse() {
    let provider = BinanceMarketDataProvider::new();
    let bus = MarketEventBus::new(Box::new(provider));
    let writer = StorageWriter::new(CLICKHOUSE_URL)
        .await
        .expect("StorageWriter::new should succeed with ClickHouse running locally");
    let reader = StorageReader::new(CLICKHOUSE_URL)
        .await
        .expect("StorageReader::new should succeed");

    let instrument = Instrument::new(
        "BTCUSDT",
        MarketType::Crypto,
        Venue::Binance,
        AssetClass::Spot,
        Some("BTC".to_string()),
        Some("USDT".to_string()),
        dec!(0.01),
        dec!(0.00001),
        dec!(1),
    )
    .unwrap();

    let (stop_tx, stop_rx) = tokio::sync::oneshot::channel();
    let ingestion_handle =
        tokio::spawn(
            async move { run_ingestion_loop(&bus, &writer, &[instrument], stop_rx).await },
        );

    // Let ingestion run long enough to accumulate at least one trade
    // and cross the 5-second flush interval.
    tokio::time::sleep(Duration::from_secs(20)).await;
    let _ = stop_tx.send(());
    ingestion_handle
        .await
        .expect("ingestion task should not panic")
        .expect("run_ingestion_loop should return Ok on graceful stop");

    let today = chrono::Utc::now().date_naive();
    let read_back = reader
        .read_batch(
            "BTCUSDT",
            Venue::Binance,
            today..today.succ_opt().unwrap(),
            EventType::Trade,
        )
        .await
        .expect("read_batch should succeed");

    assert!(
        !read_back.is_empty(),
        "expected at least one ingested trade to be readable back from ClickHouse"
    );
}

// No exchange/network feed is required. The unique symbol isolates readback
// from previous test runs and other agents sharing the storage service.
struct FiniteTradeFeed(Vec<apexes_core::MarketEvent>);

#[async_trait::async_trait]
impl apexes_core::MarketDataProvider for FiniteTradeFeed {
    async fn subscribe(
        &self,
        _: &[Instrument],
    ) -> Result<
        futures::stream::BoxStream<'static, apexes_core::MarketEvent>,
        apexes_core::ApexesError,
    > {
        Ok(Box::pin(futures::stream::iter(self.0.clone())))
    }
}

#[tokio::test]
#[ignore = "requires local ClickHouse, no exchange connection"]
async fn finite_provider_closure_flushes_exact_trade_ids_to_clickhouse() {
    use apexes_core::{MarketEvent, TradeEvent};
    let writer = StorageWriter::new(CLICKHOUSE_URL).await.unwrap();
    let reader = StorageReader::new(CLICKHOUSE_URL).await.unwrap();
    let symbol = format!("TESTCLOSURE{}", uuid::Uuid::new_v4().simple());
    let now = chrono::Utc::now();
    let instrument = Instrument::new(
        &symbol,
        MarketType::Crypto,
        Venue::Binance,
        AssetClass::Spot,
        Some("BTC".into()),
        Some("USDT".into()),
        dec!(0.01),
        dec!(0.0001),
        dec!(1),
    )
    .unwrap();
    let events = (0..2)
        .map(|id| {
            MarketEvent::Trade(TradeEvent {
                symbol: symbol.clone(),
                venue: Venue::Binance,
                price: dec!(100),
                quantity: dec!(1),
                side: None,
                trade_id: Some(id.to_string()),
                timestamp: now,
            })
        })
        .collect();
    let bus = MarketEventBus::new(Box::new(FiniteTradeFeed(events)));
    let (_stop, receiver) = tokio::sync::oneshot::channel();
    tokio::time::timeout(
        Duration::from_secs(10),
        run_ingestion_loop(&bus, &writer, &[instrument], receiver),
    )
    .await
    .expect("finite ingestion must finish on upstream closure")
    .unwrap();
    let date = now.date_naive();
    let rows = reader
        .read_batch(
            &symbol,
            Venue::Binance,
            date..date.succ_opt().unwrap(),
            EventType::Trade,
        )
        .await
        .unwrap();
    let mut ids: Vec<_> = rows
        .into_iter()
        .map(|row| {
            let MarketEvent::Trade(trade) = row else {
                panic!("unexpected variant")
            };
            assert_eq!(trade.symbol, symbol);
            assert_eq!(trade.quantity, dec!(1));
            trade.trade_id.unwrap()
        })
        .collect();
    ids.sort();
    assert_eq!(ids, ["0", "1"]);
}
