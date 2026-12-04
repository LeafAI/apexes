//! Opt-in live-feed cache qualification. Uses public Binance Spot market data
//! only; no credentials, orders, accounts or trading commands are involved.

use apexes_core::{
    AssetClass, Instrument, MarketEvent, MarketType, Venue, binance_network::BinanceNetwork,
};
use apexes_market_data::BinanceMarketDataProvider;
use apexes_market_data_gateway::{CacheLimits, Gateway, build_app_with_metrics};
use apexes_security::BearerToken;
use chrono::Utc;
use futures::{StreamExt, future::join_all};
use reqwest::{Client, StatusCode};
use rust_decimal_macros::dec;
use std::{
    collections::HashMap,
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::{
    net::{TcpListener, TcpStream},
    task::JoinHandle,
};
use tokio_tungstenite::{
    MaybeTlsStream, WebSocketStream, connect_async,
    tungstenite::{Message, client::IntoClientRequest},
};

mod support;

const SYMBOL: &str = "BTCUSDT";
const SUBSCRIBERS: usize = 4;
const DEPTH_EVENTS_PER_SUBSCRIBER: usize = 100;
const MARKET_TOKEN: &str = "live-cache-market-observer";
const METRICS_TOKEN: &str = "live-cache-metrics-observer";
const TIMEOUT: Duration = Duration::from_secs(60);
type Socket = WebSocketStream<MaybeTlsStream<TcpStream>>;

struct LiveServer {
    address: String,
    client: Client,
    task: JoinHandle<()>,
}

impl LiveServer {
    async fn start() -> Self {
        let instrument = Instrument::new(
            SYMBOL,
            MarketType::Crypto,
            Venue::Binance,
            AssetClass::Spot,
            Some("BTC".into()),
            Some("USDT".into()),
            dec!(0.01),
            dec!(0.00001),
            dec!(1),
        )
        .unwrap();
        let instruments = vec![instrument];
        // The public capture path uses Binance's standard TLS port (443),
        // which is also the production raw-depth recovery endpoint.
        let provider =
            BinanceMarketDataProvider::for_network(BinanceNetwork::Mainnet).with_quiet_bars(true);
        let gateway = Arc::new(Gateway::with_cache_limits(
            Box::new(provider),
            1024,
            CacheLimits::default(),
        ));
        gateway.connect(&instruments).await.unwrap();
        let app = build_app_with_metrics(
            gateway,
            None,
            instruments,
            Some(Arc::new(BearerToken::new(MARKET_TOKEN))),
            Some("mainnet".into()),
            Some(Arc::new(BearerToken::new(METRICS_TOKEN))),
        );
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap().to_string();
        let task = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let client = Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(10))
            .build()
            .unwrap();
        Self {
            address,
            client,
            task,
        }
    }

    async fn metrics(&self) -> HashMap<String, u64> {
        let response = self
            .client
            .get(format!("http://{}/metrics", self.address))
            .bearer_auth(METRICS_TOKEN)
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        response
            .text()
            .await
            .unwrap()
            .lines()
            .filter_map(|line| {
                let line = line.strip_prefix("apexes_gateway_")?;
                let (key, value) = line.split_once(' ')?;
                Some((key.to_owned(), value.parse::<u64>().ok()?))
            })
            .collect()
    }

    async fn wait_for_book(&self) -> HashMap<String, u64> {
        tokio::time::timeout(TIMEOUT, async {
            loop {
                let metrics = self.metrics().await;
                if metrics.get("cached_books").copied().unwrap_or_default() >= 1 {
                    return metrics;
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        })
        .await
        .expect("public feed did not populate the depth cache")
    }

    async fn connect(&self) -> Socket {
        let mut request = format!("ws://{}/market", self.address)
            .into_client_request()
            .unwrap();
        request.headers_mut().insert(
            "authorization",
            format!("Bearer {MARKET_TOKEN}").parse().unwrap(),
        );
        let (socket, response) = tokio::time::timeout(TIMEOUT, connect_async(request))
            .await
            .expect("market WebSocket connect timed out")
            .unwrap();
        assert_eq!(response.status().as_u16(), 101);
        assert_eq!(response.headers()["x-apexes-network"], "mainnet");
        socket
    }
}

impl Drop for LiveServer {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn next_event(socket: &mut Socket) -> MarketEvent {
    tokio::time::timeout(TIMEOUT, async {
        loop {
            match socket.next().await.expect("live WebSocket ended").unwrap() {
                Message::Text(text) => return serde_json::from_str(text.as_ref()).unwrap(),
                Message::Ping(_) | Message::Pong(_) => {}
                other => panic!("unexpected live WebSocket frame: {other:?}"),
            }
        }
    })
    .await
    .expect("public depth event timed out")
}

async fn collect_source_ages(socket: &mut Socket) -> Vec<u64> {
    let first = next_event(socket).await;
    let MarketEvent::Depth(snapshot) = first else {
        panic!("expected initial depth snapshot, received {first:?}");
    };
    assert_eq!(snapshot.symbol, SYMBOL);
    assert!(snapshot.is_snapshot);
    let mut ages = Vec::with_capacity(DEPTH_EVENTS_PER_SUBSCRIBER);
    while ages.len() < DEPTH_EVENTS_PER_SUBSCRIBER {
        if let MarketEvent::Depth(update) = next_event(socket).await {
            assert_eq!(update.symbol, SYMBOL);
            let age_ms = Utc::now()
                .signed_duration_since(update.timestamp)
                .num_milliseconds();
            // A negative value indicates local clock skew; don't mislabel it
            // as a negative network latency measurement.
            if age_ms >= 0 {
                ages.push(age_ms as u64);
            }
        }
    }
    ages
}

#[tokio::test]
#[ignore = "requires public Binance Spot mainnet WebSocket connectivity"]
async fn live_binance_depth_cache_reports_source_age_and_process_memory_under_subscriber_load() {
    let server = LiveServer::start().await;
    let initial = server.wait_for_book().await;
    assert_eq!(initial.get("cached_books"), Some(&1));
    let initial_levels = initial.get("cached_levels").copied().unwrap_or_default();
    assert!(initial_levels > 0);
    let rss_before = support::process_peak_rss_bytes();

    let mut sockets = join_all((0..SUBSCRIBERS).map(|_| server.connect())).await;
    let started = Instant::now();
    let ages = join_all(sockets.iter_mut().map(collect_source_ages)).await;
    let elapsed = started.elapsed();
    let samples: Vec<u64> = ages.into_iter().flatten().collect();
    assert!(samples.len() >= SUBSCRIBERS * DEPTH_EVENTS_PER_SUBSCRIBER);
    let p50 = support::percentile(&samples, 50).unwrap();
    let p95 = support::percentile(&samples, 95).unwrap();
    let p99 = support::percentile(&samples, 99).unwrap();
    assert!(p50 <= p95 && p95 <= p99);

    let final_metrics = server.metrics().await;
    assert_eq!(final_metrics.get("cached_books"), Some(&1));
    assert!(
        final_metrics
            .get("cached_levels")
            .copied()
            .unwrap_or_default()
            <= 20_000
    );
    assert!(
        final_metrics
            .get("cache_peak_books")
            .copied()
            .unwrap_or_default()
            <= 128
    );
    assert!(
        final_metrics
            .get("cache_peak_levels")
            .copied()
            .unwrap_or_default()
            <= 200_000
    );
    assert_eq!(final_metrics.get("cache_invalidations_total"), Some(&0));
    let rss_after = support::process_peak_rss_bytes();

    eprintln!(
        "live Binance Spot cache: symbol={SYMBOL}, subscribers={SUBSCRIBERS}, depth_samples={}, elapsed_ms={}, source_age_ms_p50={p50}, source_age_ms_p95={p95}, source_age_ms_p99={p99}, cache_levels_before={initial_levels}, cache_levels_after={}, process_peak_rss_before_bytes={rss_before:?}, process_peak_rss_after_bytes={rss_after:?}",
        samples.len(),
        elapsed.as_millis(),
        final_metrics
            .get("cached_levels")
            .copied()
            .unwrap_or_default(),
    );
    for mut socket in sockets {
        tokio::time::timeout(Duration::from_secs(5), socket.close(None))
            .await
            .unwrap()
            .unwrap();
    }
}
