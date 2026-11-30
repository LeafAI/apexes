use apexes_core::{DepthUpdate, MarketEvent, Tick, Venue};
use apexes_market_data_gateway::{Gateway, build_app_with_metrics};
use apexes_message_bus::test_support::MockMarketDataProvider;
use apexes_security::BearerToken;
use chrono::Utc;
use reqwest::{Client, StatusCode};
use rust_decimal_macros::dec;
use std::{sync::Arc, time::Duration};
use tokio::net::TcpListener;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;

const TOKEN: &str = "metrics-only-test-token";
const MARKET_TOKEN: &str = "market-only-test-token";

async fn serve(gateway: Arc<Gateway>, enable: bool) -> (String, tokio::task::JoinHandle<()>) {
    let app = build_app_with_metrics(
        gateway,
        None,
        vec![],
        Some(Arc::new(BearerToken::new(MARKET_TOKEN))),
        Some("testnet".into()),
        enable.then(|| Arc::new(BearerToken::new(TOKEN))),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let task = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    (addr.to_string(), task)
}

async fn scrape(client: &Client, addr: &str) -> String {
    let response = client
        .get(format!("http://{addr}/metrics"))
        .bearer_auth(TOKEN)
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response.headers()["content-type"],
        "text/plain; version=0.0.4; charset=utf-8"
    );
    response.text().await.unwrap()
}

fn has(text: &str, name: &str, value: u64) -> bool {
    text.lines()
        .any(|line| line == format!("apexes_gateway_{name} {value}"))
}

async fn await_metric(client: &Client, addr: &str, name: &str, value: u64) -> String {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let text = scrape(client, addr).await;
            if has(&text, name, value) {
                return text;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn metrics_require_separate_opt_in_token_and_keep_health_public() {
    let client = Client::new();
    let gateway = Arc::new(Gateway::new(Box::new(MockMarketDataProvider::new()), 8));
    let (addr, task) = serve(Arc::clone(&gateway), false).await;
    assert_eq!(
        client
            .get(format!("http://{addr}/metrics"))
            .bearer_auth(TOKEN)
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::NOT_FOUND
    );
    task.abort();
    let (addr, task) = serve(gateway, true).await;
    let url = format!("http://{addr}/metrics");
    assert_eq!(
        client.get(&url).send().await.unwrap().status(),
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        client
            .get(&url)
            .bearer_auth(MARKET_TOKEN)
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::UNAUTHORIZED
    );
    assert!(has(&scrape(&client, &addr).await, "stream_active", 0));
    assert_eq!(
        client
            .get(format!("http://{addr}/healthz"))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );
    let mut req = format!("ws://{addr}/market").into_client_request().unwrap();
    req.headers_mut()
        .insert("authorization", format!("Bearer {TOKEN}").parse().unwrap());
    assert!(tokio_tungstenite::connect_async(req).await.is_err());
    task.abort();
}

#[tokio::test]
async fn metrics_track_real_forwarding_lifecycle_and_rejected_depth() {
    let mock = MockMarketDataProvider::new();
    let handle = mock.handle();
    let gateway = Arc::new(Gateway::new(Box::new(mock), 8));
    let client = Client::new();
    let (addr, task) = serve(Arc::clone(&gateway), true).await;
    gateway.connect(&[]).await.unwrap();
    await_metric(&client, &addr, "stream_active", 1).await;

    let tick = MarketEvent::Tick(Tick {
        symbol: "BTCUSDT".into(),
        venue: Venue::Binance,
        bid_price: dec!(10),
        bid_size: dec!(1),
        ask_price: dec!(11),
        ask_size: dec!(2),
        timestamp: Utc::now(),
    });
    handle.push_event(tick.clone());
    await_metric(&client, &addr, "no_receivers_total", 1).await;
    let mut req = format!("ws://{addr}/market").into_client_request().unwrap();
    req.headers_mut().insert(
        "authorization",
        format!("Bearer {MARKET_TOKEN}").parse().unwrap(),
    );
    let (mut ws, _) = tokio_tungstenite::connect_async(req).await.unwrap();
    await_metric(&client, &addr, "clients", 1).await;
    handle.push_event(MarketEvent::Depth(DepthUpdate {
        symbol: "BTCUSDT".into(),
        venue: Venue::Binance,
        sequence: Some(2),
        source_range: None,
        is_snapshot: false,
        bids: vec![],
        asks: vec![],
        timestamp: Utc::now(),
    }));
    handle.push_event(tick);
    let text = await_metric(&client, &addr, "events_forwarded_total", 2).await;
    assert!(has(&text, "events_received_total", 3));
    assert!(has(&text, "depth_rejected_total", 1));
    assert!(has(&text, "client_connections_total", 1));
    ws.close(None).await.unwrap();
    await_metric(&client, &addr, "clients", 0).await;
    handle.close_stream();
    await_metric(&client, &addr, "stream_active", 0).await;
    task.abort();
}
