//! [`run_ingestion_loop`]: the project's first general-purpose
//! live-market-data-to-ClickHouse ingestion path. Subscribes to `bus`
//! for `instruments`, buffers incoming `MarketEvent`s by variant
//! (`StorageWriter::write_batch` requires a homogeneous batch), and
//! flushes each variant's buffer to `writer` whenever it reaches
//! `MAX_BATCH_SIZE` events OR `FLUSH_INTERVAL` has elapsed since that
//! variant's last flush, whichever comes first -- balances write
//! latency (a low-volume symbol's data shouldn't wait indefinitely)
//! against ClickHouse insert efficiency (one-row-at-a-time inserts are
//! wasteful). Runs until `stop_signal` fires, or the underlying
//! scoped `MarketEventBus` receiver ends --
//! buffered observations are flushed on either exit. A failed write is
//! surfaced to the caller; it is not an acknowledged durable batch and is
//! never automatically retried after an ambiguous storage outcome. Known
//! local lag or a foreign observation terminates with an error after flushing
//! only the already admitted prefix; never silently skip a detected gap.

use apexes_core::{ApexesError, Instrument, MarketEvent};
use apexes_message_bus::MarketEventBus;
use apexes_storage::StorageWriter;
use std::time::Duration;
use tokio::sync::oneshot;

const MAX_BATCH_SIZE: usize = 500;
const FLUSH_INTERVAL: Duration = Duration::from_secs(5);

#[derive(Default)]
struct Buffers {
    tick: Vec<MarketEvent>,
    depth: Vec<MarketEvent>,
    bar: Vec<MarketEvent>,
    trade: Vec<MarketEvent>,
    mark_price: Vec<MarketEvent>,
}

impl Buffers {
    fn push(&mut self, event: MarketEvent) {
        match &event {
            MarketEvent::Tick(_) => self.tick.push(event),
            MarketEvent::Depth(_) => self.depth.push(event),
            MarketEvent::Bar(_) => self.bar.push(event),
            MarketEvent::Trade(_) => self.trade.push(event),
            MarketEvent::MarkPrice(_) => self.mark_price.push(event),
        }
    }

    fn any_over_size_threshold(&self) -> bool {
        [
            &self.tick,
            &self.depth,
            &self.bar,
            &self.trade,
            &self.mark_price,
        ]
        .iter()
        .any(|buf| buf.len() >= MAX_BATCH_SIZE)
    }
}

#[async_trait::async_trait]
trait IngestionWriter: Sync {
    async fn write(&self, events: &[MarketEvent]) -> Result<(), apexes_storage::StorageError>;
}

#[async_trait::async_trait]
impl IngestionWriter for StorageWriter {
    async fn write(&self, events: &[MarketEvent]) -> Result<(), apexes_storage::StorageError> {
        self.write_batch(events).await
    }
}

async fn flush_if_nonempty(
    writer: &impl IngestionWriter,
    buffer: &mut Vec<MarketEvent>,
) -> Result<(), ApexesError> {
    if buffer.is_empty() {
        return Ok(());
    }
    writer
        .write(buffer)
        .await
        .map_err(|error| ApexesError::ConnectionFailed {
            reason: format!(
                "ingestion batch of {} events was not acknowledged; reconciliation required",
                buffer.len()
            ),
            source_detail: Some(error.to_string()),
        })?;
    buffer.clear();
    Ok(())
}

async fn flush_all(
    writer: &impl IngestionWriter,
    buffers: &mut Buffers,
) -> Result<(), ApexesError> {
    flush_if_nonempty(writer, &mut buffers.tick).await?;
    flush_if_nonempty(writer, &mut buffers.depth).await?;
    flush_if_nonempty(writer, &mut buffers.bar).await?;
    flush_if_nonempty(writer, &mut buffers.trade).await?;
    flush_if_nonempty(writer, &mut buffers.mark_price).await?;
    Ok(())
}

pub async fn run_ingestion_loop(
    bus: &MarketEventBus,
    writer: &StorageWriter,
    instruments: &[Instrument],
    stop_signal: oneshot::Receiver<()>,
) -> Result<(), ApexesError> {
    run_ingestion(bus, writer, instruments, stop_signal).await
}

async fn run_ingestion(
    bus: &MarketEventBus,
    writer: &impl IngestionWriter,
    instruments: &[Instrument],
    stop_signal: oneshot::Receiver<()>,
) -> Result<(), ApexesError> {
    let stream = bus.subscribe_scoped(instruments).await?;
    ingest_scoped(stream, writer, stop_signal).await
}

async fn ingest_scoped(
    mut stream: apexes_message_bus::ScopedReceiver,
    writer: &impl IngestionWriter,
    mut stop_signal: oneshot::Receiver<()>,
) -> Result<(), ApexesError> {
    let mut buffers = Buffers::default();
    let mut flush_timer = tokio::time::interval(FLUSH_INTERVAL);
    flush_timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    // Consume the immediate initial tick before accumulating events.
    flush_timer.tick().await;

    loop {
        tokio::select! {
            _ = &mut stop_signal => {
                tracing::info!("run_ingestion_loop: stop signal received, flushing remaining buffers");
                flush_all(writer, &mut buffers).await?;
                return Ok(());
            }
            event = stream.recv() => {
                let event = match event {
                    Ok(Some(event)) => event,
                    Ok(None) => {
                        tracing::warn!("run_ingestion_loop: provider stream ended, flushing remaining buffers");
                        flush_all(writer, &mut buffers).await?;
                        return Ok(());
                    }
                    Err(gap) => {
                        // Preserve already admitted observations, but never
                        // write the retained suffix after a detected gap.
                        tracing::warn!(%gap, "ingestion stopped after a detected market bus gap");
                        flush_all(writer, &mut buffers).await?;
                        return Err(gap);
                    }
                };
                buffers.push(event);
                if buffers.any_over_size_threshold() {
                    flush_all(writer, &mut buffers).await?;
                }
            }
            _ = flush_timer.tick() => {
                flush_all(writer, &mut buffers).await?;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use apexes_core::{TradeEvent, Venue};
    use chrono::Utc;
    use rust_decimal_macros::dec;

    fn sample_trade() -> MarketEvent {
        MarketEvent::Trade(TradeEvent {
            symbol: "BTCUSDT".to_string(),
            venue: Venue::Binance,
            price: dec!(65000),
            quantity: dec!(1),
            side: None,
            trade_id: None,
            timestamp: Utc::now(),
        })
    }

    #[test]
    fn buffers_push_routes_events_to_the_correct_variant_buffer() {
        let mut buffers = Buffers::default();
        buffers.push(sample_trade());
        assert_eq!(buffers.trade.len(), 1);
        assert_eq!(buffers.tick.len(), 0);
    }

    #[test]
    fn any_over_size_threshold_detects_a_full_buffer() {
        let mut buffers = Buffers::default();
        for _ in 0..MAX_BATCH_SIZE {
            buffers.push(sample_trade());
        }
        assert!(buffers.any_over_size_threshold());
    }

    #[test]
    fn any_over_size_threshold_is_false_when_under_the_limit() {
        let mut buffers = Buffers::default();
        buffers.push(sample_trade());
        assert!(!buffers.any_over_size_threshold());
    }

    struct FiniteFeed(Vec<MarketEvent>);

    #[async_trait::async_trait]
    impl apexes_core::MarketDataProvider for FiniteFeed {
        async fn subscribe(
            &self,
            _: &[Instrument],
        ) -> Result<futures::stream::BoxStream<'static, MarketEvent>, ApexesError> {
            Ok(Box::pin(futures::stream::iter(self.0.clone())))
        }
    }

    #[derive(Default)]
    struct RecordingWriter {
        batches: std::sync::Mutex<Vec<Vec<MarketEvent>>>,
        fail: bool,
    }

    #[async_trait::async_trait]
    impl IngestionWriter for RecordingWriter {
        async fn write(&self, events: &[MarketEvent]) -> Result<(), apexes_storage::StorageError> {
            self.batches.lock().unwrap().push(events.to_vec());
            if self.fail {
                Err(apexes_storage::StorageError::QueryFailed {
                    reason: "injected unacknowledged write".into(),
                })
            } else {
                Ok(())
            }
        }
    }

    #[tokio::test]
    async fn finite_feed_flushes_exactly_once_and_refuses_unacknowledged_write() {
        for fail in [false, true] {
            let events: Vec<_> = (0..2)
                .map(|id| {
                    let MarketEvent::Trade(mut trade) = sample_trade() else {
                        unreachable!()
                    };
                    trade.trade_id = Some(id.to_string());
                    MarketEvent::Trade(trade)
                })
                .collect();
            let bus = MarketEventBus::new(Box::new(FiniteFeed(events.clone())));
            let writer = RecordingWriter {
                fail,
                ..Default::default()
            };
            let (_stop, receiver) = oneshot::channel();
            let result = tokio::time::timeout(
                Duration::from_secs(2),
                run_ingestion(&bus, &writer, &[sample_instrument_for_bus_test()], receiver),
            )
            .await
            .unwrap();
            assert_eq!(result.is_err(), fail);
            if let Err(error) = result {
                assert!(error.to_string().contains("not acknowledged"));
            }
            let batches = writer.batches.lock().unwrap();
            assert_eq!(
                batches.len(),
                1,
                "final batch must be attempted once without retry"
            );
            let ids: Vec<_> = batches[0]
                .iter()
                .map(|event| {
                    let MarketEvent::Trade(trade) = event else {
                        panic!("unexpected variant")
                    };
                    trade.trade_id.as_deref().unwrap()
                })
                .collect();
            assert_eq!(ids, ["0", "1"]);
        }
    }

    #[tokio::test]
    async fn foreign_observation_flushes_only_admitted_prefix_and_returns_error() {
        let first = sample_trade();
        let mut foreign = first.clone();
        if let MarketEvent::Trade(t) = &mut foreign {
            t.venue = Venue::Okx;
        }
        let mut suffix = first.clone();
        if let MarketEvent::Trade(t) = &mut suffix {
            t.trade_id = Some("suffix".into());
        }
        let bus = MarketEventBus::new(Box::new(FiniteFeed(vec![first.clone(), foreign, suffix])));
        let writer = RecordingWriter::default();
        let (_stop, receiver) = oneshot::channel();
        let err = run_ingestion(&bus, &writer, &[sample_instrument_for_bus_test()], receiver)
            .await
            .unwrap_err();
        assert!(err.to_string().contains("out-of-scope"));
        assert_eq!(*writer.batches.lock().unwrap(), vec![vec![first]]);
    }

    #[tokio::test]
    async fn lagged_ingestion_never_writes_retained_suffix() {
        let mock = MockMarketDataProvider::new();
        let handle = mock.handle();
        let bus = MarketEventBus::new_with_capacity(Box::new(mock), 1);
        let instruments = [sample_instrument_for_bus_test()];
        let mut witness = bus.subscribe(&instruments).await.unwrap();
        let stream = bus.subscribe_scoped(&instruments).await.unwrap();
        // Synchronize with the actual forwarding task rather than a sleep.
        for _ in 0..3 {
            let event = sample_trade();
            handle.push_event(event.clone());
            assert_eq!(witness.recv().await.unwrap(), event);
        }
        let writer = RecordingWriter::default();
        let (_stop, receiver) = oneshot::channel();
        let err = ingest_scoped(stream, &writer, receiver).await.unwrap_err();
        assert!(err.to_string().contains("lagged by 2 observations"));
        assert!(writer.batches.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn write_failure_after_detected_gap_is_not_retried() {
        let first = sample_trade();
        let mut foreign = first.clone();
        if let MarketEvent::Trade(t) = &mut foreign {
            t.symbol = "OTHER".into();
        }
        let bus = MarketEventBus::new(Box::new(FiniteFeed(vec![first.clone(), foreign])));
        let writer = RecordingWriter {
            fail: true,
            ..Default::default()
        };
        let (_stop, receiver) = oneshot::channel();
        let error = run_ingestion(&bus, &writer, &[sample_instrument_for_bus_test()], receiver)
            .await
            .unwrap_err();
        assert!(error.to_string().contains("not acknowledged"));
        assert_eq!(*writer.batches.lock().unwrap(), vec![vec![first]]);
    }

    use apexes_message_bus::test_support::MockMarketDataProvider;

    #[tokio::test]
    async fn two_concurrent_bus_subscribes_share_one_upstream_connection() {
        // This test proves the integration point `run_ingestion_loop`
        // itself relies on -- `bus.subscribe()` (which is what triggers
        // a real upstream connection) -- shares one upstream connection
        // across concurrent callers, WITHOUT actually invoking
        // `run_ingestion_loop` itself: a `StorageWriter` cannot be
        // constructed without a real ClickHouse connection in this
        // crate's existing API, so a full end-to-end
        // `run_ingestion_loop` invocation isn't possible here. This
        // test therefore calls `bus.subscribe()` directly TWICE
        // (simulating what two independent `run_ingestion_loop`
        // invocations against the same `bus` and instrument set would
        // each do internally) rather than spawning two full
        // `run_ingestion_loop` tasks end-to-end -- the name reflects
        // this: no `run_ingestion_loop` call occurs in this test.
        let mock = MockMarketDataProvider::new();
        let handle = mock.handle();
        let bus = MarketEventBus::new(Box::new(mock));
        let instruments = vec![sample_instrument_for_bus_test()];

        let _receiver_1 = bus.subscribe(&instruments).await.unwrap();
        let _receiver_2 = bus.subscribe(&instruments).await.unwrap();

        assert_eq!(
            handle.subscribe_call_count(),
            1,
            "two subscribe() calls with the same instrument set must share one upstream connection"
        );
    }

    fn sample_instrument_for_bus_test() -> apexes_core::Instrument {
        apexes_core::Instrument::new(
            "BTCUSDT",
            apexes_core::MarketType::Crypto,
            apexes_core::Venue::Binance,
            apexes_core::AssetClass::Spot,
            Some("BTC".to_string()),
            Some("USDT".to_string()),
            rust_decimal_macros::dec!(0.01),
            rust_decimal_macros::dec!(0.0001),
            rust_decimal_macros::dec!(1),
        )
        .unwrap()
    }
    struct InterruptedFeed(Vec<MarketEvent>);

    #[async_trait::async_trait]
    impl apexes_core::MarketDataProvider for InterruptedFeed {
        async fn subscribe(
            &self,
            _: &[Instrument],
        ) -> Result<futures::stream::BoxStream<'static, MarketEvent>, ApexesError> {
            use futures::StreamExt;
            Ok(futures::stream::iter(self.0.clone())
                .chain(futures::stream::poll_fn(|_| {
                    panic!("injected ingestion source interruption")
                }))
                .boxed())
        }
    }

    #[tokio::test]
    async fn interrupted_feed_flushes_only_admitted_prefix_and_refuses_success() {
        let events = vec![sample_trade(), sample_trade()];
        let bus = MarketEventBus::new(Box::new(InterruptedFeed(events.clone())));
        let writer = RecordingWriter::default();
        let (_stop, receiver) = oneshot::channel();
        let error = tokio::time::timeout(
            Duration::from_secs(2),
            run_ingestion(&bus, &writer, &[sample_instrument_for_bus_test()], receiver),
        )
        .await
        .unwrap()
        .unwrap_err();
        assert!(error.to_string().contains("forwarding task interrupted"));
        assert_eq!(*writer.batches.lock().unwrap(), vec![events]);
    }
}
