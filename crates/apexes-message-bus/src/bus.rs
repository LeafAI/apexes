//! [`MarketEventBus`]: an in-process, multi-subscriber broadcast layer
//! over one real `apexes_core::MarketDataProvider`. Deliberately does
//! NOT implement `MarketDataProvider` itself -- see this crate's
//! `lib.rs` doc comment for the full rationale. See
//! `docs/superpowers/specs/2026-08-03-apexes-message-bus-design.md`
//! for the complete design.

use apexes_core::{ApexesError, BarInterval, Instrument, MarketDataProvider, MarketEvent, Venue};
use std::collections::HashMap;
use std::time::Duration;
#[path = "bus/scoped.rs"]
mod scoped;
use futures::StreamExt;
use scoped::connection_fault;
pub use scoped::{MarketEventScope, ScopedReceiver};
use tokio::sync::{Mutex, broadcast, watch};
#[path = "bus/forwarding.rs"]
mod forwarding;
use forwarding::{Forwarding, Termination};

/// Default `tokio::sync::broadcast` channel capacity used by
/// `MarketEventBus::new` -- callers needing a different capacity (e.g.
/// a very bursty feed with slow consumers) should use
/// `MarketEventBus::new_with_capacity` instead.
const DEFAULT_BROADCAST_CAPACITY: usize = 1024;
const MAX_BROADCAST_CAPACITY: usize = 1_048_576;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum EventKind {
    Tick,
    Depth,
    Bar(BarInterval),
    Trade,
    MarkPrice,
}

type Bucket = (Venue, String, EventKind);

enum BusState {
    NotConnected,
    Connected {
        instruments: Vec<Instrument>,
        sender: broadcast::WeakSender<MarketEvent>,
        termination: watch::Receiver<Termination>,
    },
}

pub struct MarketEventBus {
    provider: Box<dyn MarketDataProvider>,
    capacity: usize,
    state: Mutex<BusState>,
}

impl MarketEventBus {
    pub fn new(provider: Box<dyn MarketDataProvider>) -> Self {
        Self::new_with_capacity(provider, DEFAULT_BROADCAST_CAPACITY)
    }

    pub fn new_with_capacity(provider: Box<dyn MarketDataProvider>, capacity: usize) -> Self {
        Self {
            provider,
            capacity,
            state: Mutex::new(BusState::NotConnected),
        }
    }

    /// Compare the full instrument multiset, not merely a symbol/venue
    /// ordering that can tie for distinct products or metadata.
    fn same_instrument_set(a: &[Instrument], b: &[Instrument]) -> bool {
        if a.len() != b.len() {
            return false;
        }
        let mut counts = HashMap::new();
        for instrument in a {
            *counts.entry(instrument).or_insert(0usize) += 1;
        }
        for instrument in b {
            let Some(count) = counts.get_mut(instrument) else {
                return false;
            };
            if *count == 0 {
                return false;
            }
            *count -= 1;
        }
        true
    }

    pub async fn subscribe(
        &self,
        instruments: &[Instrument],
    ) -> Result<broadcast::Receiver<MarketEvent>, ApexesError> {
        self.subscribe_raw(instruments)
            .await
            .map(|(receiver, _)| receiver)
    }

    async fn subscribe_raw(
        &self,
        instruments: &[Instrument],
    ) -> Result<
        (
            broadcast::Receiver<MarketEvent>,
            watch::Receiver<Termination>,
        ),
        ApexesError,
    > {
        if !(1..=MAX_BROADCAST_CAPACITY).contains(&self.capacity) {
            return Err(connection_fault("market bus capacity outside bounds"));
        }
        let mut state = self.state.lock().await;
        match &*state {
            BusState::Connected {
                instruments: connected_instruments,
                sender,
                termination,
            } => {
                if Self::same_instrument_set(connected_instruments, instruments) {
                    let sender = sender.upgrade().ok_or_else(|| ApexesError::SubscriptionFailed {
                        symbol: instruments.first().map(|i| i.symbol.clone()).unwrap_or_default(),
                        venue: instruments.first().map(|i| i.venue).unwrap_or(apexes_core::Venue::Binance),
                        reason: "MarketEventBus upstream provider stream has ended; restart required".into(),
                        source_detail: None,
                    })?;
                    Ok((sender.subscribe(), termination.clone()))
                } else {
                    Err(ApexesError::SubscriptionFailed {
                        symbol: instruments
                            .first()
                            .map(|i| i.symbol.clone())
                            .unwrap_or_else(|| "*".to_string()),
                        venue: instruments
                            .first()
                            .map(|i| i.venue)
                            .unwrap_or(apexes_core::Venue::Binance),
                        reason: "MarketEventBus is already connected with a different, fixed \
                                 instrument set -- dynamically changing a live bus's instrument \
                                 set is not supported"
                            .to_string(),
                        source_detail: None,
                    })
                }
            }
            BusState::NotConnected => {
                let stream = self.provider.subscribe(instruments).await?;
                let (sender, receiver) = broadcast::channel(self.capacity);
                let weak_sender = sender.downgrade();
                let (forwarding, termination) = Forwarding::new(sender);
                tokio::spawn(forwarding.run(stream));
                *state = BusState::Connected {
                    instruments: instruments.to_vec(),
                    sender: weak_sender,
                    termination: termination.clone(),
                };
                Ok((receiver, termination))
            }
        }
    }

    /// Opt-in strict subscription for ingestion and other consumers that
    /// must distinguish a detected transport gap from normal EOF.
    pub async fn subscribe_scoped(
        &self,
        instruments: &[Instrument],
    ) -> Result<ScopedReceiver, ApexesError> {
        let scope = MarketEventScope::new(instruments)?;
        let (receiver, termination) = self.subscribe_raw(instruments).await?;
        Ok(ScopedReceiver::with_termination(
            receiver,
            scope,
            termination,
        ))
    }

    fn downsample_bucket_key(event: &MarketEvent) -> Bucket {
        let kind = match event {
            MarketEvent::Tick(_) => EventKind::Tick,
            MarketEvent::Depth(_) => EventKind::Depth,
            MarketEvent::Bar(bar) => EventKind::Bar(bar.interval),
            MarketEvent::Trade(_) => EventKind::Trade,
            MarketEvent::MarkPrice(_) => EventKind::MarkPrice,
        };
        (event.venue(), event.symbol().to_owned(), kind)
    }

    /// Lossy display projection: last admitted event per venue/symbol/kind
    /// (including exact bar interval) per complete sampling window.
    /// Known upstream gaps close this projection instead of continuing
    /// with deceptively complete-looking windows. The output broadcast
    /// itself remains lossy; do not use it as a durable evidence stream.
    pub async fn subscribe_downsampled(
        &self,
        instruments: &[Instrument],
        interval: Duration,
    ) -> Result<broadcast::Receiver<MarketEvent>, ApexesError> {
        if interval.is_zero() || interval > Duration::from_secs(86_400) {
            return Err(connection_fault("downsampling interval outside bounds"));
        }
        let raw_receiver = self.subscribe_scoped(instruments).await?;
        let (sender, receiver) = broadcast::channel(self.capacity);
        tokio::spawn(Self::forward_windows(raw_receiver, sender, interval));
        Ok(receiver)
    }

    async fn forward_windows(
        mut raw: ScopedReceiver,
        sender: broadcast::Sender<MarketEvent>,
        interval: Duration,
    ) {
        let mut latest_per_bucket = HashMap::<Bucket, MarketEvent>::new();
        let mut window_timer = tokio::time::interval(interval);
        window_timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        window_timer.tick().await;
        loop {
            tokio::select! {
                _ = sender.closed() => return,
                event = raw.recv() => match event {
                    Ok(Some(event)) => {
                        latest_per_bucket.insert(Self::downsample_bucket_key(&event), event);
                    }
                    Ok(None) => return,
                    Err(error) => {
                        tracing::warn!(%error, "downsampling stopped after a detected upstream gap");
                        return;
                    }
                },
                _ = window_timer.tick() => {
                    for (_, event) in latest_per_bucket.drain() {
                        if sender.send(event).is_err() { return; }
                    }
                }
            }
        }
    }
}

/// Adapts a `tokio::sync::broadcast::Receiver<MarketEvent>` (as
/// returned by `MarketEventBus::subscribe`/`subscribe_downsampled`)
/// into a `Stream<Item = MarketEvent> + Unpin`, so it can be passed
/// anywhere this project's existing code expects a plain `MarketEvent`
/// stream (e.g. `apexes_backtest::unified_loop::run_unified_event_loop`). A
/// `Lagged(n)` error (a slow consumer that fell behind) is caught,
/// logged via `tracing::warn!` with the lag count, and skipped --
/// matching `MarketEventBus`'s own established lagged-receiver
/// handling convention (log and continue, never panic, never
/// silently stop). `Closed` (the sender side was dropped) ends the
/// adapted stream cleanly, matching a real upstream disconnection.
pub fn receiver_into_stream(
    receiver: broadcast::Receiver<MarketEvent>,
) -> impl futures::Stream<Item = MarketEvent> + Unpin {
    use tokio_stream::wrappers::BroadcastStream;
    use tokio_stream::wrappers::errors::BroadcastStreamRecvError;

    Box::pin(
        BroadcastStream::new(receiver).filter_map(|item| async move {
            match item {
                Ok(event) => Some(event),
                Err(BroadcastStreamRecvError::Lagged(skipped)) => {
                    tracing::warn!(
                        skipped,
                        "receiver_into_stream: receiver lagged, some events skipped"
                    );
                    None
                }
            }
        }),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::MockMarketDataProvider;
    use apexes_core::{AssetClass, Instrument, MarketType, Venue};
    use rust_decimal_macros::dec;

    /// Yields repeatedly to let multi-hop spawned-task chains (e.g.
    /// mock -> `subscribe`'s raw-stream-forwarding task -> broadcast ->
    /// `subscribe_downsampled`'s bucketing task) fully drain before a
    /// test proceeds. A single `yield_now` only guarantees one hop's
    /// worth of scheduling progress, which made downsampling tests
    /// flaky depending on scheduling order (confirmed via repeated
    /// local runs) -- this settles every pending hop deterministically.
    async fn settle() {
        for _ in 0..8 {
            tokio::task::yield_now().await;
        }
    }

    fn sample_instrument() -> Instrument {
        Instrument::new(
            "BTCUSDT",
            MarketType::Crypto,
            Venue::Binance,
            AssetClass::Spot,
            Some("BTC".to_string()),
            Some("USDT".to_string()),
            dec!(0.01),
            dec!(0.0001),
            dec!(1),
        )
        .unwrap()
    }

    #[tokio::test]
    async fn new_does_not_call_subscribe_on_the_wrapped_provider() {
        let mock = MockMarketDataProvider::new();
        let handle = mock.handle();
        let _bus = MarketEventBus::new(Box::new(mock));
        assert_eq!(handle.subscribe_call_count(), 0);
    }

    #[tokio::test]
    async fn new_with_capacity_also_does_not_call_subscribe() {
        let mock = MockMarketDataProvider::new();
        let handle = mock.handle();
        let _bus = MarketEventBus::new_with_capacity(Box::new(mock), 4);
        assert_eq!(handle.subscribe_call_count(), 0);
    }

    fn sample_instrument_2() -> Instrument {
        Instrument::new(
            "ETHUSDT",
            MarketType::Crypto,
            Venue::Binance,
            AssetClass::Spot,
            Some("ETH".to_string()),
            Some("USDT".to_string()),
            dec!(0.01),
            dec!(0.0001),
            dec!(1),
        )
        .unwrap()
    }

    fn sample_trade_event(symbol: &str) -> MarketEvent {
        MarketEvent::Trade(apexes_core::TradeEvent {
            symbol: symbol.to_string(),
            venue: Venue::Binance,
            price: dec!(65000),
            quantity: dec!(1),
            side: None,
            trade_id: None,
            timestamp: chrono::Utc::now(),
        })
    }

    struct EndedProvider;

    #[async_trait::async_trait]
    impl MarketDataProvider for EndedProvider {
        async fn subscribe(
            &self,
            _: &[Instrument],
        ) -> Result<futures::stream::BoxStream<'static, MarketEvent>, ApexesError> {
            Ok(Box::pin(futures::stream::iter([sample_trade_event(
                "BTCUSDT",
            )])))
        }
    }

    #[tokio::test]
    async fn upstream_end_drains_buffer_and_refuses_reuse() {
        let bus = MarketEventBus::new(Box::new(EndedProvider));
        let instruments = [sample_instrument()];
        let mut receiver = bus.subscribe(&instruments).await.unwrap();
        assert!(receiver.recv().await.is_ok());
        assert!(matches!(
            tokio::time::timeout(std::time::Duration::from_secs(2), receiver.recv())
                .await
                .unwrap(),
            Err(broadcast::error::RecvError::Closed)
        ));
        assert!(matches!(
            bus.subscribe(&instruments).await,
            Err(ApexesError::SubscriptionFailed { .. })
        ));
    }

    #[tokio::test]
    async fn first_subscribe_calls_the_wrapped_provider_exactly_once() {
        let mock = MockMarketDataProvider::new();
        let handle = mock.handle();
        let bus = MarketEventBus::new(Box::new(mock));
        let instruments = vec![sample_instrument()];

        let _receiver = bus.subscribe(&instruments).await.unwrap();
        assert_eq!(handle.subscribe_call_count(), 1);
    }

    #[tokio::test]
    async fn second_subscribe_with_the_same_instruments_reuses_the_connection() {
        let mock = MockMarketDataProvider::new();
        let handle = mock.handle();
        let bus = MarketEventBus::new(Box::new(mock));
        let instruments = vec![sample_instrument()];

        let _receiver_1 = bus.subscribe(&instruments).await.unwrap();
        let _receiver_2 = bus.subscribe(&instruments).await.unwrap();
        assert_eq!(handle.subscribe_call_count(), 1);
    }

    #[tokio::test]
    async fn second_subscribe_with_a_reordered_same_set_still_reuses_the_connection() {
        let mock = MockMarketDataProvider::new();
        let handle = mock.handle();
        let bus = MarketEventBus::new(Box::new(mock));
        let forward_order = vec![sample_instrument(), sample_instrument_2()];
        let reverse_order = vec![sample_instrument_2(), sample_instrument()];

        let _receiver_1 = bus.subscribe(&forward_order).await.unwrap();
        let _receiver_2 = bus.subscribe(&reverse_order).await.unwrap();
        assert_eq!(handle.subscribe_call_count(), 1);
    }

    #[tokio::test]
    async fn subscribe_with_a_different_instrument_set_after_connection_returns_err() {
        let mock = MockMarketDataProvider::new();
        let bus = MarketEventBus::new(Box::new(mock));
        let first_set = vec![sample_instrument()];
        let second_set = vec![sample_instrument_2()];

        let _receiver = bus.subscribe(&first_set).await.unwrap();
        let result = bus.subscribe(&second_set).await;
        assert!(matches!(
            result,
            Err(ApexesError::SubscriptionFailed { .. })
        ));
    }

    #[tokio::test]
    async fn two_receivers_both_get_the_same_broadcast_event() {
        let mock = MockMarketDataProvider::new();
        let handle = mock.handle();
        let bus = MarketEventBus::new(Box::new(mock));
        let instruments = vec![sample_instrument()];

        let mut receiver_1 = bus.subscribe(&instruments).await.unwrap();
        let mut receiver_2 = bus.subscribe(&instruments).await.unwrap();

        handle.push_event(sample_trade_event("BTCUSDT"));

        let event_1 = receiver_1.recv().await.unwrap();
        let event_2 = receiver_2.recv().await.unwrap();
        assert_eq!(event_1, event_2);
    }

    fn sample_tick_event(symbol: &str, bid_price: rust_decimal::Decimal) -> MarketEvent {
        apexes_core::MarketEvent::Tick(apexes_core::Tick {
            symbol: symbol.to_string(),
            venue: Venue::Binance,
            bid_price,
            bid_size: dec!(1),
            ask_price: bid_price + dec!(1),
            ask_size: dec!(1),
            timestamp: chrono::Utc::now(),
        })
    }

    #[tokio::test(start_paused = true)]
    async fn subscribe_downsampled_forwards_only_the_last_event_per_window() {
        let mock = MockMarketDataProvider::new();
        let handle = mock.handle();
        let bus = MarketEventBus::new(Box::new(mock));
        let instruments = vec![sample_instrument()];

        let mut downsampled = bus
            .subscribe_downsampled(&instruments, std::time::Duration::from_secs(1))
            .await
            .unwrap();

        // Three ticks arrive within the same window; only the last
        // (bid_price = dec!(3)) should be forwarded once the window elapses.
        handle.push_event(sample_tick_event("BTCUSDT", dec!(1)));
        settle().await;
        handle.push_event(sample_tick_event("BTCUSDT", dec!(2)));
        settle().await;
        handle.push_event(sample_tick_event("BTCUSDT", dec!(3)));
        settle().await;

        tokio::time::advance(std::time::Duration::from_secs(1)).await;
        settle().await;

        let forwarded = downsampled.recv().await.unwrap();
        match forwarded {
            MarketEvent::Tick(tick) => assert_eq!(tick.bid_price, dec!(3)),
            other => panic!("expected a Tick event, got {other:?}"),
        }
    }

    #[tokio::test(start_paused = true)]
    async fn subscribe_downsampled_keeps_separate_windows_per_symbol() {
        let mock = MockMarketDataProvider::new();
        let handle = mock.handle();
        let bus = MarketEventBus::new(Box::new(mock));
        let instruments = vec![sample_instrument(), sample_instrument_2()];

        let mut downsampled = bus
            .subscribe_downsampled(&instruments, std::time::Duration::from_secs(1))
            .await
            .unwrap();

        handle.push_event(sample_tick_event("BTCUSDT", dec!(100)));
        settle().await;
        handle.push_event(sample_tick_event("ETHUSDT", dec!(200)));
        settle().await;

        tokio::time::advance(std::time::Duration::from_secs(1)).await;
        settle().await;

        let mut seen_symbols = std::collections::HashSet::new();
        for _ in 0..2 {
            let forwarded = downsampled.recv().await.unwrap();
            if let MarketEvent::Tick(tick) = forwarded {
                seen_symbols.insert(tick.symbol);
            }
        }
        assert!(seen_symbols.contains("BTCUSDT"));
        assert!(seen_symbols.contains("ETHUSDT"));
    }

    #[tokio::test]
    async fn a_slow_receiver_falling_behind_does_not_panic_the_consumer() {
        // A small capacity so it's easy to make a receiver "lag" (fall far
        // enough behind that the broadcast channel drops old messages for
        // it) without needing to send an enormous number of events.
        let mock = MockMarketDataProvider::new();
        let handle = mock.handle();
        let bus = MarketEventBus::new_with_capacity(Box::new(mock), 2);
        let instruments = vec![sample_instrument()];

        let mut slow_receiver = bus.subscribe(&instruments).await.unwrap();

        // Send more events than the channel's capacity while `slow_receiver`
        // never polls -- this guarantees it falls behind.
        for i in 0..10u32 {
            handle.push_event(sample_trade_event(&format!("SYMBOL{i}")));
            tokio::task::yield_now().await;
        }

        // The receiver's next `recv()` must surface as `Err(Lagged(_))`,
        // not a panic and not a silently-stuck future.
        let result = slow_receiver.recv().await;
        assert!(matches!(
            result,
            Err(tokio::sync::broadcast::error::RecvError::Lagged(_))
        ));

        // After the Lagged error, the receiver can keep reading -- it is
        // not permanently broken.
        let next = slow_receiver.recv().await;
        assert!(
            next.is_ok()
                || matches!(
                    next,
                    Err(tokio::sync::broadcast::error::RecvError::Lagged(_))
                )
        );
    }

    #[tokio::test]
    async fn receiver_into_stream_yields_events_in_order() {
        let (sender, receiver) = broadcast::channel::<MarketEvent>(16);
        let mut stream = receiver_into_stream(receiver);

        sender.send(sample_trade_event("BTCUSDT")).unwrap();
        sender.send(sample_trade_event("ETHUSDT")).unwrap();
        drop(sender);

        let first = stream.next().await.unwrap();
        let second = stream.next().await.unwrap();
        match (first, second) {
            (MarketEvent::Trade(a), MarketEvent::Trade(b)) => {
                assert_eq!(a.symbol, "BTCUSDT");
                assert_eq!(b.symbol, "ETHUSDT");
            }
            other => panic!("expected two Trade events, got {other:?}"),
        }
        // Sender was dropped -- the stream must end cleanly, not hang.
        assert!(stream.next().await.is_none());
    }

    #[tokio::test]
    async fn receiver_into_stream_skips_lagged_items_without_ending_the_stream() {
        // Small capacity so it's easy to force a lag.
        let (sender, receiver) = broadcast::channel::<MarketEvent>(2);
        let mut stream = receiver_into_stream(receiver);

        for i in 0..10u32 {
            let _ = sender.send(sample_trade_event(&format!("SYMBOL{i}")));
        }
        // The adapted stream must still yield SOMETHING (the lag is
        // logged and skipped, not surfaced as a stream-ending error) --
        // it must not immediately return None because of the lag.
        let next = stream.next().await;
        assert!(
            next.is_some(),
            "a lagged receiver must not end the adapted stream"
        );
    }

    #[tokio::test]
    async fn subscribe_downsampled_rejects_out_of_bounds_intervals_without_connecting() {
        let mock = MockMarketDataProvider::new();
        let handle = mock.handle();
        let bus = MarketEventBus::new(Box::new(mock));
        let instruments = vec![sample_instrument()];

        assert!(
            bus.subscribe_downsampled(&instruments, Duration::ZERO)
                .await
                .is_err()
        );
        assert!(
            bus.subscribe_downsampled(&instruments, Duration::from_secs(86_401))
                .await
                .is_err()
        );
        assert_eq!(handle.subscribe_call_count(), 0);
    }

    #[tokio::test]
    async fn subscribe_downsampled_keeps_separate_buckets_for_tick_and_trade_on_same_symbol() {
        let mock = MockMarketDataProvider::new();
        let handle = mock.handle();
        let bus = MarketEventBus::new(Box::new(mock));
        let instruments = vec![sample_instrument()];

        let mut downsampled = bus
            .subscribe_downsampled(&instruments, Duration::from_millis(50))
            .await
            .unwrap();
        handle.push_event(sample_tick_event("BTCUSDT", dec!(100)));
        handle.push_event(sample_trade_event("BTCUSDT"));
        handle.push_event(sample_tick_event("BTCUSDT", dec!(102)));

        let mut received = Vec::new();
        for _ in 0..2 {
            let ev = tokio::time::timeout(Duration::from_secs(2), downsampled.recv())
                .await
                .expect("window must flush both tick and trade buckets")
                .unwrap();
            received.push(ev);
        }
        assert_eq!(received.len(), 2);
        let tick = received
            .iter()
            .find_map(|e| match e {
                MarketEvent::Tick(t) => Some(t.clone()),
                _ => None,
            })
            .expect("tick bucket must not be overwritten by trade");
        assert_eq!(tick.bid_price, dec!(102));
        assert!(
            received
                .iter()
                .any(|e| matches!(e, MarketEvent::Trade(t) if t.symbol == "BTCUSDT"))
        );
    }
}

#[cfg(test)]
#[path = "bus/scoped_tests.rs"]
mod scoped_tests;

#[cfg(test)]
#[path = "bus/termination_tests.rs"]
mod termination_tests;
