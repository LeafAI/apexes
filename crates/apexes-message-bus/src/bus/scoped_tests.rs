//! Deterministic local receiver and downsampling boundary regressions.
use super::*;
use crate::test_support::MockMarketDataProvider;
use apexes_core::{AssetClass, Bar, MarketType, TradeEvent};
use chrono::{TimeDelta, Utc};
use rust_decimal_macros::dec;

fn instrument(symbol: &str, venue: Venue) -> Instrument {
    Instrument::new(
        symbol,
        MarketType::Crypto,
        venue,
        AssetClass::Spot,
        None,
        None,
        dec!(0.01),
        dec!(0.01),
        dec!(1),
    )
    .unwrap()
}

fn trade(symbol: &str, venue: Venue, id: u64) -> MarketEvent {
    MarketEvent::Trade(TradeEvent {
        symbol: symbol.into(),
        venue,
        price: dec!(1),
        quantity: dec!(1),
        side: None,
        trade_id: Some(id.to_string()),
        timestamp: Utc::now(),
    })
}

fn bar(interval: BarInterval, price: rust_decimal::Decimal) -> MarketEvent {
    let seconds = match interval {
        BarInterval::OneSecond => 1,
        BarInterval::OneMinute => 60,
        BarInterval::FiveMinutes => 300,
        BarInterval::FifteenMinutes => 900,
        BarInterval::OneHour => 3600,
        BarInterval::OneDay => 86400,
    };
    let close = chrono::DateTime::from_timestamp(86400, 0).unwrap();
    MarketEvent::Bar(Bar {
        symbol: "BTCUSDT".into(),
        venue: Venue::Binance,
        interval,
        open_time: close - TimeDelta::seconds(seconds),
        close_time: close,
        open: price,
        high: price,
        low: price,
        close: price,
        volume: dec!(1),
    })
}

fn scope() -> MarketEventScope {
    MarketEventScope::new(&[instrument("BTCUSDT", Venue::Binance)]).unwrap()
}

#[test]
fn full_instrument_multiset_equality_is_independent_of_tied_sort_keys() {
    let spot = instrument("BTCUSDT", Venue::Binance);
    let mut perp = spot.clone();
    perp.asset_class = AssetClass::Perpetual;
    let mut changed = spot.clone();
    changed.tick_size = dec!(0.02);
    assert!(MarketEventBus::same_instrument_set(
        &[spot.clone(), perp.clone()],
        &[perp.clone(), spot.clone()]
    ));
    assert!(!MarketEventBus::same_instrument_set(
        &[spot.clone(), perp.clone()],
        &[spot.clone(), spot.clone()]
    ));
    assert!(!MarketEventBus::same_instrument_set(
        std::slice::from_ref(&spot),
        &[changed]
    ));
    assert!(MarketEventBus::same_instrument_set(
        &[spot.clone(), perp.clone(), spot.clone()],
        &[spot.clone(), spot, perp]
    ));
}

#[tokio::test]
async fn strict_scope_rejects_empty_duplicate_ambiguous_and_invalid_before_subscribe() {
    let mock = MockMarketDataProvider::new();
    let handle = mock.handle();
    let bus = MarketEventBus::new(Box::new(mock));
    let spot = instrument("BTCUSDT", Venue::Binance);
    let mut perp = spot.clone();
    perp.asset_class = AssetClass::Perpetual;
    let mut wrong_market = spot.clone();
    wrong_market.market_type = MarketType::UsEquity;
    let mut blank = spot.clone();
    blank.symbol = " ".into();
    let mut long = spot.clone();
    long.symbol = "x".repeat(129);
    for invalid in [
        vec![],
        vec![spot.clone(), spot.clone()],
        vec![spot.clone(), perp],
        vec![wrong_market],
        vec![blank],
        vec![long],
        (0..4097)
            .map(|i| instrument(&format!("SYM{i}"), Venue::Binance))
            .collect(),
    ] {
        assert!(bus.subscribe_scoped(&invalid).await.is_err());
        assert!(
            bus.subscribe_downsampled(&invalid, Duration::from_secs(1))
                .await
                .is_err()
        );
    }
    assert_eq!(handle.subscribe_call_count(), 0);
    assert!(
        bus.subscribe_scoped(&[spot, instrument("BTCUSDT", Venue::Okx)])
            .await
            .is_ok()
    );
    assert_eq!(handle.subscribe_call_count(), 1);
}

#[tokio::test]
async fn invalid_capacity_and_interval_refuse_before_provider_side_effect() {
    let selected = [instrument("BTCUSDT", Venue::Binance)];
    for cap in [0, MAX_BROADCAST_CAPACITY + 1, usize::MAX] {
        let mock = MockMarketDataProvider::new();
        let handle = mock.handle();
        let bus = MarketEventBus::new_with_capacity(Box::new(mock), cap);
        assert!(bus.subscribe(&selected).await.is_err());
        assert!(bus.subscribe_scoped(&selected).await.is_err());
        assert_eq!(handle.subscribe_call_count(), 0);
    }
    let mock = MockMarketDataProvider::new();
    let handle = mock.handle();
    let bus = MarketEventBus::new(Box::new(mock));
    for interval in [Duration::ZERO, Duration::from_secs(86_401), Duration::MAX] {
        assert!(
            bus.subscribe_downsampled(&selected, interval)
                .await
                .is_err()
        );
    }
    assert_eq!(handle.subscribe_call_count(), 0);
}

#[tokio::test]
async fn scoped_receiver_drains_clean_prefix_and_stable_eof() {
    let (sender, raw) = broadcast::channel(4);
    let mut rx = ScopedReceiver::new(raw, scope());
    let a = trade("BTCUSDT", Venue::Binance, 1);
    let b = trade("BTCUSDT", Venue::Binance, 2);
    sender.send(a.clone()).unwrap();
    sender.send(b.clone()).unwrap();
    drop(sender);
    assert_eq!(rx.recv().await.unwrap(), Some(a));
    assert_eq!(rx.recv().await.unwrap(), Some(b));
    assert_eq!(rx.recv().await.unwrap(), None);
    assert_eq!(rx.recv().await.unwrap(), None);
}

#[tokio::test]
async fn lag_is_terminal_for_one_receiver_not_its_healthy_peer() {
    let (sender, raw) = broadcast::channel(2);
    let mut slow = ScopedReceiver::new(raw, scope());
    let mut healthy = ScopedReceiver::new(sender.subscribe(), scope());
    for id in 0..6 {
        let event = trade("BTCUSDT", Venue::Binance, id);
        sender.send(event.clone()).unwrap();
        assert_eq!(healthy.recv().await.unwrap(), Some(event));
    }
    let first = slow.recv().await.unwrap_err().to_string();
    assert!(first.contains("lagged by 4 observations"));
    assert_eq!(sender.receiver_count(), 1);
    let next = trade("BTCUSDT", Venue::Binance, 9);
    sender.send(next.clone()).unwrap();
    assert_eq!(healthy.recv().await.unwrap(), Some(next));
    assert_eq!(slow.recv().await.unwrap_err().to_string(), first);
}

#[tokio::test]
async fn foreign_venue_and_symbol_are_terminal_without_suffix_delivery() {
    for foreign in [
        trade("BTCUSDT", Venue::Okx, 2),
        trade("ETHUSDT", Venue::Binance, 2),
    ] {
        let (sender, raw) = broadcast::channel(4);
        let mut rx = ScopedReceiver::new(raw, scope());
        let first = trade("BTCUSDT", Venue::Binance, 1);
        sender.send(first.clone()).unwrap();
        sender.send(foreign).unwrap();
        sender.send(trade("BTCUSDT", Venue::Binance, 3)).unwrap();
        assert_eq!(rx.recv().await.unwrap(), Some(first));
        let err = rx.recv().await.unwrap_err().to_string();
        assert!(err.contains("out-of-scope"));
        assert_eq!(rx.recv().await.unwrap_err().to_string(), err);
        assert_eq!(sender.receiver_count(), 0);
    }
}

#[tokio::test(start_paused = true)]
async fn cancellation_of_wait_does_not_consume_next_observation() {
    let (sender, raw) = broadcast::channel(4);
    let mut rx = ScopedReceiver::new(raw, scope());
    assert!(
        tokio::time::timeout(Duration::from_millis(1), rx.recv())
            .await
            .is_err()
    );
    let value = trade("BTCUSDT", Venue::Binance, 1);
    sender.send(value.clone()).unwrap();
    assert_eq!(rx.recv().await.unwrap(), Some(value));
}

#[tokio::test(start_paused = true)]
async fn downsample_distinct_bar_intervals_and_trade_kind_in_one_window() {
    let (up, raw) = broadcast::channel(32);
    let (out, mut receiver) = broadcast::channel(32);
    let task = tokio::spawn(MarketEventBus::forward_windows(
        ScopedReceiver::new(raw, scope()),
        out,
        Duration::from_secs(1),
    ));
    tokio::task::yield_now().await;
    up.send(bar(BarInterval::OneMinute, dec!(1))).unwrap();
    up.send(bar(BarInterval::OneSecond, dec!(2))).unwrap();
    up.send(trade("BTCUSDT", Venue::Binance, 3)).unwrap();
    let latest = bar(BarInterval::OneMinute, dec!(4));
    up.send(latest.clone()).unwrap();
    for _ in 0..8 {
        tokio::task::yield_now().await;
    }
    assert!(receiver.try_recv().is_err());
    tokio::time::advance(Duration::from_secs(1)).await;
    let mut received = Vec::new();
    for _ in 0..3 {
        received.push(
            tokio::time::timeout(Duration::from_millis(10), receiver.recv())
                .await
                .unwrap()
                .unwrap(),
        );
    }
    assert!(received.contains(&latest));
    assert!(received.contains(&bar(BarInterval::OneSecond, dec!(2))));
    assert!(
        received
            .iter()
            .any(|event| matches!(event, MarketEvent::Trade(_)))
    );
    assert!(receiver.try_recv().is_err());
    drop(receiver);
    task.await.unwrap();
    assert_eq!(up.receiver_count(), 0);
}

#[tokio::test(start_paused = true)]
async fn downsample_drops_incomplete_window_on_foreign_event() {
    let (up, raw) = broadcast::channel(8);
    let (out, mut receiver) = broadcast::channel(8);
    let task = tokio::spawn(MarketEventBus::forward_windows(
        ScopedReceiver::new(raw, scope()),
        out,
        Duration::from_secs(30),
    ));
    up.send(trade("BTCUSDT", Venue::Binance, 1)).unwrap();
    up.send(trade("BTCUSDT", Venue::Okx, 2)).unwrap();
    up.send(trade("BTCUSDT", Venue::Binance, 3)).unwrap();
    task.await.unwrap();
    assert_eq!(
        receiver.recv().await,
        Err(broadcast::error::RecvError::Closed)
    );
    assert_eq!(up.receiver_count(), 0);
}

#[tokio::test(start_paused = true)]
async fn downsample_lag_does_not_emit_retained_suffix() {
    let (up, raw) = broadcast::channel(1);
    let (out, mut receiver) = broadcast::channel(8);
    up.send(trade("BTCUSDT", Venue::Binance, 1)).unwrap();
    up.send(trade("BTCUSDT", Venue::Binance, 2)).unwrap();
    MarketEventBus::forward_windows(
        ScopedReceiver::new(raw, scope()),
        out,
        Duration::from_secs(30),
    )
    .await;
    assert_eq!(
        receiver.recv().await,
        Err(broadcast::error::RecvError::Closed)
    );
    assert_eq!(up.receiver_count(), 0);
}

#[tokio::test(start_paused = true)]
async fn dropping_idle_downsample_subscriber_releases_raw_receiver_immediately() {
    let (up, raw) = broadcast::channel(8);
    let (out, receiver) = broadcast::channel(8);
    let task = tokio::spawn(MarketEventBus::forward_windows(
        ScopedReceiver::new(raw, scope()),
        out,
        Duration::from_secs(3600),
    ));
    drop(receiver);
    tokio::time::timeout(Duration::from_millis(10), task)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(up.receiver_count(), 0);
}

#[tokio::test]
async fn fallible_stream_emits_single_terminal_error_and_stable_eof() {
    let (sender, raw) = broadcast::channel(4);
    let mut stream = Box::pin(ScopedReceiver::new(raw, scope()).into_stream());
    let first = trade("BTCUSDT", Venue::Binance, 1);
    sender.send(first.clone()).unwrap();
    sender.send(trade("ETHUSDT", Venue::Binance, 2)).unwrap();
    sender.send(trade("BTCUSDT", Venue::Binance, 3)).unwrap();
    assert_eq!(stream.next().await.unwrap().unwrap(), first);
    assert!(
        stream
            .next()
            .await
            .unwrap()
            .unwrap_err()
            .to_string()
            .contains("out-of-scope")
    );
    assert_eq!(sender.receiver_count(), 0);
    assert!(stream.next().await.is_none());
    assert!(stream.next().await.is_none());
}

#[tokio::test]
async fn fallible_stream_lag_drops_retained_suffix_without_harming_peer() {
    let (sender, raw) = broadcast::channel(2);
    let mut peer = sender.subscribe();
    let mut stream = Box::pin(ScopedReceiver::new(raw, scope()).into_stream());
    for id in 0..5 {
        let next = trade("BTCUSDT", Venue::Binance, id);
        sender.send(next.clone()).unwrap();
        assert_eq!(peer.recv().await.unwrap(), next);
    }
    assert!(
        stream
            .next()
            .await
            .unwrap()
            .unwrap_err()
            .to_string()
            .contains("lagged by 3 observations")
    );
    assert!(stream.next().await.is_none());
    assert_eq!(sender.receiver_count(), 1);
    let next = trade("BTCUSDT", Venue::Binance, 6);
    sender.send(next.clone()).unwrap();
    assert_eq!(peer.recv().await.unwrap(), next);
}

#[tokio::test(start_paused = true)]
async fn fallible_stream_pending_poll_cancels_without_losing_event_and_drop_releases_receiver() {
    let (sender, raw) = broadcast::channel(4);
    let mut stream = Box::pin(ScopedReceiver::new(raw, scope()).into_stream());
    assert!(
        tokio::time::timeout(Duration::from_millis(1), stream.next())
            .await
            .is_err()
    );
    assert_eq!(sender.receiver_count(), 1);
    let next = trade("BTCUSDT", Venue::Binance, 1);
    sender.send(next.clone()).unwrap();
    assert_eq!(stream.next().await.unwrap().unwrap(), next);
    assert!(
        tokio::time::timeout(Duration::from_millis(1), stream.next())
            .await
            .is_err()
    );
    drop(stream);
    assert_eq!(sender.receiver_count(), 0);
}

#[tokio::test]
async fn fallible_stream_clean_eof_drains_exact_prefix() {
    let (sender, raw) = broadcast::channel(4);
    let stream = ScopedReceiver::new(raw, scope()).into_stream();
    let events: Vec<_> = (0..3)
        .map(|id| trade("BTCUSDT", Venue::Binance, id))
        .collect();
    for event in &events {
        sender.send(event.clone()).unwrap();
    }
    drop(sender);
    let actual = stream.collect::<Vec<_>>().await;
    assert_eq!(actual, events.into_iter().map(Ok).collect::<Vec<_>>());
}
