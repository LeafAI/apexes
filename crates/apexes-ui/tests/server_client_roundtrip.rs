//! Real end-to-end integration test: binds a real `127.0.0.1:0`
//! listener (mirroring the `TcpListener::bind("127.0.0.1:0")` pattern
//! already used in `crates/apexes-gateway-ibkr/tests/mock_tws.rs` and
//! `crates/apexes-market-data-chain/src/eth_rpc_provider.rs`), serves
//! the real `apexes_ui::server::build_app` router over it, runs the
//! real `apexes_ui::client::run` client task against that address,
//! and asserts a `MarketEvent` pushed through a mock upstream
//! provider is received end-to-end on the client side. Uses
//! `apexes_message_bus::test_support::MockMarketDataProvider`, not a
//! real Binance connection -- matches this project's established
//! "unit/integration tests never depend on real external services"
//! convention.

use apexes_core::{AssetClass, Instrument, MarketEvent, MarketType, TradeEvent, Venue};
use apexes_message_bus::MarketEventBus;
use apexes_message_bus::test_support::MockMarketDataProvider;
use apexes_ui::client::ConnectionStatus;
use rust_decimal_macros::dec;
use std::sync::Arc;
use tokio::net::TcpListener;
use tokio::sync::{mpsc, watch};

fn btc_usdt() -> Instrument {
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
async fn a_trade_pushed_upstream_is_received_end_to_end_by_the_client() {
    let mock = MockMarketDataProvider::new();
    let handle = mock.handle();
    let bus = Arc::new(MarketEventBus::new(Box::new(mock)));
    let app = apexes_ui::server::build_app(Arc::clone(&bus), vec![btc_usdt()]);

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });

    let (tx, mut rx) = mpsc::unbounded_channel::<MarketEvent>();
    let (status_tx, mut status_rx) = watch::channel(ConnectionStatus::default());
    let url = format!("ws://{addr}/ws");
    tokio::spawn(apexes_ui::client::run(url, tx, status_tx));

    // A successful upgrade now requires the upstream subscription first.
    // Also observe the provider call before injecting an event.
    loop {
        status_rx.changed().await.unwrap();
        if *status_rx.borrow() == ConnectionStatus::Connected {
            break;
        }
    }
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while handle.subscribe_call_count() == 0 {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("server should have subscribed to the bus within 5 seconds of the client connecting");

    handle.push_event(MarketEvent::Trade(TradeEvent {
        symbol: "BTCUSDT".to_string(),
        venue: Venue::Binance,
        price: dec!(65000),
        quantity: dec!(1),
        side: None,
        trade_id: None,
        timestamp: chrono::Utc::now(),
    }));

    let received = tokio::time::timeout(std::time::Duration::from_secs(5), rx.recv())
        .await
        .expect("should receive an event within 5 seconds")
        .expect("channel should not be closed");

    match received {
        MarketEvent::Trade(trade) => {
            assert_eq!(trade.symbol, "BTCUSDT");
            assert_eq!(trade.price, dec!(65000));
        }
        other => panic!("expected a Trade event, got {other:?}"),
    }
}

#[tokio::test]
async fn upstream_end_closes_socket_and_refuses_new_upgrade() {
    use futures::StreamExt;
    use tokio_tungstenite::tungstenite::{Error, Message};
    let mock = MockMarketDataProvider::new();
    let handle = mock.handle();
    let bus = Arc::new(MarketEventBus::new(Box::new(mock)));
    let app = apexes_ui::server::build_app(bus, vec![btc_usdt()]);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}/ws", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    let (mut socket, _) = tokio_tungstenite::connect_async(&url).await.unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while handle.subscribe_call_count() == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    handle.close_stream();
    let message = tokio::time::timeout(std::time::Duration::from_secs(5), socket.next())
        .await
        .unwrap();
    assert!(
        matches!(message, Some(Ok(Message::Close(_)))),
        "expected explicit close frame, got {message:?}"
    );
    let retry = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        tokio_tungstenite::connect_async(&url),
    )
    .await
    .unwrap();
    assert!(matches!(retry, Err(Error::Http(response)) if response.status().as_u16() == 503));
    assert_eq!(handle.subscribe_call_count(), 1);
    server.abort();
}

#[tokio::test]
async fn client_exits_when_event_receiver_is_dropped_while_feed_idle() {
    let mock = MockMarketDataProvider::new();
    let bus = Arc::new(MarketEventBus::new(Box::new(mock)));
    let app = apexes_ui::server::build_app(bus, vec![btc_usdt()]);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}/ws", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    let (tx, rx) = mpsc::unbounded_channel();
    let (status_tx, mut status_rx) = watch::channel(ConnectionStatus::default());
    let task = tokio::spawn(apexes_ui::client::run(url, tx, status_tx));
    tokio::time::timeout(
        std::time::Duration::from_secs(5),
        status_rx.wait_for(|state| *state == ConnectionStatus::Connected),
    )
    .await
    .unwrap()
    .unwrap();
    drop(rx);
    tokio::time::timeout(std::time::Duration::from_secs(2), task)
        .await
        .expect("idle client must terminate without a market event")
        .unwrap();
    assert_eq!(*status_rx.borrow(), ConnectionStatus::Disconnected);
    server.abort();
}

#[tokio::test]
async fn depth_endpoint_resets_then_delivers_observations_in_order() {
    use apexes_core::{DepthUpdate, PriceLevel};
    let mock = MockMarketDataProvider::new();
    let handle = mock.handle();
    let bus = Arc::new(MarketEventBus::new(Box::new(mock)));
    let app = apexes_ui::server::build_app(bus, vec![btc_usdt()]);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}/ws/depth", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    let (tx, mut rx) = mpsc::unbounded_channel();
    let (status_tx, _status_rx) = watch::channel(ConnectionStatus::default());
    let client = tokio::spawn(apexes_ui::client::run(url, tx, status_tx));
    let event = tokio::time::timeout(std::time::Duration::from_secs(5), rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(event, MarketEvent::Depth(d) if d.symbol == "BTCUSDT" && d.is_invalidation()));
    let snapshot = DepthUpdate {
        source: None,
        asset_class: None,
        symbol: "BTCUSDT".into(),
        venue: Venue::Binance,
        bids: vec![PriceLevel {
            price: dec!(99),
            quantity: dec!(1),
        }],
        asks: vec![PriceLevel {
            price: dec!(101),
            quantity: dec!(2),
        }],
        sequence: Some(1),
        source_range: None,
        is_snapshot: true,
        timestamp: chrono::Utc::now(),
    };
    let mut delta = snapshot.clone();
    delta.is_snapshot = false;
    delta.sequence = Some(2);
    delta.bids[0].quantity = dec!(0);
    for depth in [snapshot, delta] {
        handle.push_event(MarketEvent::Depth(depth.clone()));
        let got = tokio::time::timeout(std::time::Duration::from_secs(5), rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(got, MarketEvent::Depth(depth));
    }
    client.abort();
    server.abort();
}

#[tokio::test]
async fn client_reconnects_after_server_restart_and_receives_fresh_depth() {
    use apexes_core::{DepthUpdate, PriceLevel};
    use tokio::sync::watch;

    fn server_parts() -> (
        apexes_message_bus::test_support::MockMarketDataProviderHandle,
        axum::Router,
    ) {
        let mock = MockMarketDataProvider::new();
        let handle = mock.handle();
        let bus = Arc::new(MarketEventBus::new(Box::new(mock)));
        (handle, apexes_ui::server::build_app(bus, vec![btc_usdt()]))
    }

    let (first_handle, first_app) = server_parts();
    let first_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = first_listener.local_addr().unwrap();
    let first_server = tokio::spawn(async move {
        axum::serve(first_listener, first_app).await.unwrap();
    });

    let (tx, mut rx) = mpsc::unbounded_channel();
    let (status_tx, mut status_rx) = watch::channel(ConnectionStatus::default());
    let url = format!("ws://{address}/ws/depth");
    let client = tokio::spawn(apexes_ui::client::run(url, tx, status_tx));

    tokio::time::timeout(
        std::time::Duration::from_secs(5),
        status_rx.wait_for(|status| *status == ConnectionStatus::Connected),
    )
    .await
    .unwrap()
    .unwrap();
    let first_reset = tokio::time::timeout(std::time::Duration::from_secs(5), rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(first_reset, MarketEvent::Depth(depth) if depth.is_invalidation()));

    // End the upstream subscription so the WebSocket handler sends an
    // explicit close frame; aborting only the listener would leave its
    // already-upgraded socket task alive.
    first_handle.close_stream();
    tokio::time::timeout(
        std::time::Duration::from_secs(5),
        status_rx.wait_for(|status| *status == ConnectionStatus::Reconnecting),
    )
    .await
    .unwrap()
    .unwrap();
    first_server.abort();
    let _ = first_server.await;

    let (restarted_handle, restarted_app) = server_parts();
    let restarted_listener = TcpListener::bind(address).await.unwrap();
    let restarted_server = tokio::spawn(async move {
        axum::serve(restarted_listener, restarted_app)
            .await
            .unwrap();
    });
    tokio::time::timeout(
        std::time::Duration::from_secs(10),
        status_rx.wait_for(|status| *status == ConnectionStatus::Connected),
    )
    .await
    .unwrap()
    .unwrap();
    let second_reset = tokio::time::timeout(std::time::Duration::from_secs(5), rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(second_reset, MarketEvent::Depth(depth) if depth.is_invalidation()));

    let fresh = DepthUpdate {
        source: None,
        asset_class: None,
        symbol: "BTCUSDT".into(),
        venue: Venue::Binance,
        bids: vec![PriceLevel {
            price: dec!(99),
            quantity: dec!(2),
        }],
        asks: vec![PriceLevel {
            price: dec!(101),
            quantity: dec!(3),
        }],
        sequence: Some(42),
        source_range: None,
        is_snapshot: true,
        timestamp: chrono::Utc::now(),
    };
    restarted_handle.push_event(MarketEvent::Depth(fresh.clone()));
    let received = tokio::time::timeout(std::time::Duration::from_secs(5), rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(received, MarketEvent::Depth(fresh));

    client.abort();
    restarted_server.abort();
}
