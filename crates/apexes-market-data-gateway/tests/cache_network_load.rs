//! 8.4: bounded synthetic cache qualification through actual loopback sockets.
//! No exchange connectivity, real accounts or production performance claim.

mod support;

use apexes_core::{DepthUpdate, MarketEvent, PriceLevel, Tick, Venue};
use apexes_market_data_gateway::{CacheLimits, Gateway, build_app_with_metrics};
use apexes_message_bus::test_support::{MockMarketDataProvider, MockMarketDataProviderHandle};
use apexes_security::BearerToken;
use chrono::{DateTime, TimeDelta, Utc};
use futures::{StreamExt, future::join_all};
use reqwest::{Client, StatusCode};
use rust_decimal::Decimal;
use std::{
    collections::{BTreeMap, HashMap},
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

const MARKET_TOKEN: &str = "synthetic-cache-market";
const METRICS_TOKEN: &str = "synthetic-cache-metrics";
const BOOKS: usize = 4;
const SIDE_LEVELS: usize = 32;
const LEVELS: usize = 2 * SIDE_LEVELS;
const TOTAL: usize = BOOKS * LEVELS;
const TIMEOUT: Duration = Duration::from_secs(10);
type Socket = WebSocketStream<MaybeTlsStream<TcpStream>>;

fn stamp(sequence: u64) -> DateTime<Utc> {
    DateTime::from_timestamp(1_767_225_600, 0).unwrap()
        + TimeDelta::milliseconds(i64::try_from(sequence).unwrap())
}

fn symbol(index: usize) -> String {
    format!("SYNTH{index}USDT")
}

fn level(price: i64, quantity: u64) -> PriceLevel {
    PriceLevel {
        price: Decimal::from(price),
        quantity: Decimal::from(quantity),
    }
}

fn base(index: usize) -> i64 {
    1000 + i64::try_from(index).unwrap() * 1000
}

fn snapshot(index: usize, sequence: u64) -> DepthUpdate {
    let price = base(index);
    DepthUpdate {
        source: None,
        asset_class: None,
        symbol: symbol(index),
        venue: Venue::Binance,
        bids: (0..SIDE_LEVELS)
            .map(|i| level(price - i as i64, 1))
            .collect(),
        asks: (0..SIDE_LEVELS)
            .map(|i| level(price + 1 + i as i64, 2))
            .collect(),
        sequence: Some(sequence),
        source_range: None,
        is_snapshot: true,
        timestamp: stamp(sequence),
    }
}

fn delta(index: usize, sequence: u64) -> DepthUpdate {
    DepthUpdate {
        source: None,
        asset_class: None,
        symbol: symbol(index),
        venue: Venue::Binance,
        bids: vec![level(base(index), sequence)],
        asks: vec![level(base(index) + 1, sequence + 1)],
        sequence: Some(sequence),
        source_range: None,
        is_snapshot: false,
        timestamp: stamp(sequence),
    }
}

fn marker(sequence: u64) -> MarketEvent {
    MarketEvent::Tick(Tick {
        symbol: "SYNTHMARKER".into(),
        venue: Venue::Binance,
        bid_price: Decimal::from(sequence),
        ask_price: Decimal::from(sequence + 1),
        bid_size: Decimal::ONE,
        ask_size: Decimal::ONE,
        timestamp: stamp(sequence),
    })
}

struct Server {
    address: String,
    upstream: MockMarketDataProviderHandle,
    client: Client,
    task: JoinHandle<()>,
}

impl Server {
    async fn start() -> Self {
        let provider = MockMarketDataProvider::new();
        let upstream = provider.handle();
        let limits = CacheLimits::try_new(BOOKS, LEVELS, TOTAL).unwrap();
        let gateway = Arc::new(Gateway::with_cache_limits(Box::new(provider), 64, limits));
        gateway.connect(&[]).await.unwrap();
        let app = build_app_with_metrics(
            gateway,
            None,
            vec![],
            Some(Arc::new(BearerToken::new(MARKET_TOKEN))),
            Some("testnet".into()),
            Some(Arc::new(BearerToken::new(METRICS_TOKEN))),
        );
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap().to_string();
        let task = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let client = Client::builder()
            .no_proxy()
            .timeout(TIMEOUT)
            .build()
            .unwrap();
        let server = Self {
            address,
            upstream,
            client,
            task,
        };
        server.wait("stream_active", 1).await;
        server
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
            .expect("WebSocket connect timed out")
            .unwrap();
        assert_eq!(response.status().as_u16(), 101);
        assert_eq!(response.headers()["x-apexes-network"], "testnet");
        socket
    }

    fn push(&self, depth: DepthUpdate) {
        self.upstream.push_event(MarketEvent::Depth(depth));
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
        let text = response.text().await.unwrap();
        text.lines()
            .filter_map(|line| {
                let line = line.strip_prefix("apexes_gateway_")?;
                let (key, value) = line.split_once(' ')?;
                // The selected cardinality/counter metrics are unsigned integers;
                // unrelated latency/idle gauges can use a fractional representation.
                Some((key.to_owned(), value.parse::<u64>().ok()?))
            })
            .collect()
    }

    async fn wait(&self, key: &str, expected: u64) -> HashMap<String, u64> {
        tokio::time::timeout(TIMEOUT, async {
            loop {
                let metrics = self.metrics().await;
                if metrics.get(key) == Some(&expected) {
                    return metrics;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("metric {key} did not reach {expected}"))
    }

    async fn seed(&self) -> BookSet {
        let mut books = BookSet::new();
        for index in 0..BOOKS {
            let event = snapshot(index, 1);
            books.apply(&event);
            self.push(event);
        }
        self.wait("cached_levels", TOTAL as u64).await;
        books
    }

    async fn close(&self, mut socket: Socket) {
        tokio::time::timeout(TIMEOUT, socket.close(None))
            .await
            .unwrap()
            .unwrap();
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn event(socket: &mut Socket) -> MarketEvent {
    tokio::time::timeout(TIMEOUT, async {
        loop {
            match socket.next().await.expect("socket ended").unwrap() {
                Message::Text(text) => return serde_json::from_str(text.as_ref()).unwrap(),
                Message::Ping(_) | Message::Pong(_) => {}
                other => panic!("unexpected WebSocket frame: {other:?}"),
            }
        }
    })
    .await
    .expect("event receive timed out")
}

async fn depth(socket: &mut Socket) -> DepthUpdate {
    match event(socket).await {
        MarketEvent::Depth(update) => update,
        other => panic!("expected depth, received {other:?}"),
    }
}

// Independent reference representation. A Vec-based replay, not the
// gateway's BTreeMap cache or its admission implementation.
#[derive(Clone, Debug, PartialEq)]
struct BookSet(BTreeMap<String, DepthUpdate>);

impl BookSet {
    fn new() -> Self {
        Self(BTreeMap::new())
    }

    fn apply(&mut self, update: &DepthUpdate) {
        if update.is_invalidation() {
            assert!(self.0.remove(&update.symbol).is_some());
            return;
        }
        if update.is_snapshot {
            assert!(
                self.0
                    .insert(update.symbol.clone(), update.clone())
                    .is_none()
            );
            return;
        }
        let book = self
            .0
            .get_mut(&update.symbol)
            .expect("delta after snapshot");
        assert_eq!(update.venue, book.venue);
        assert!(update.sequence > book.sequence);
        for (side, changes) in [
            (&mut book.bids, &update.bids),
            (&mut book.asks, &update.asks),
        ] {
            for change in changes {
                if let Some(index) = side.iter().position(|old| old.price == change.price) {
                    if change.quantity.is_zero() {
                        side.remove(index);
                    } else {
                        side[index] = *change;
                    }
                } else if !change.quantity.is_zero() {
                    side.push(*change);
                }
            }
        }
        book.bids.sort_by_key(|item| std::cmp::Reverse(item.price));
        book.asks.sort_by_key(|item| item.price);
        book.sequence = update.sequence;
        book.timestamp = update.timestamp;
        book.source_range = None;
    }

    async fn receive_snapshots(socket: &mut Socket, count: usize) -> Self {
        let mut books = Self::new();
        for _ in 0..count {
            let update = depth(socket).await;
            assert!(update.is_snapshot && !update.is_invalidation());
            assert!(update.source_range.is_none());
            books.apply(&update);
        }
        books
    }

    async fn receive_updates(&mut self, socket: &mut Socket, expected: &[DepthUpdate]) {
        for wanted in expected {
            let update = depth(socket).await;
            assert_eq!(&update, wanted);
            self.apply(&update);
        }
    }
}

fn selected(metrics: &HashMap<String, u64>, expected: &[(&str, u64)]) {
    for (key, value) in expected {
        assert_eq!(metrics.get(*key), Some(value), "metric {key}");
    }
}

#[tokio::test]
async fn shared_snapshot_work_is_reconciled_across_authenticated_subscribers() {
    let server = Server::start().await;
    let mut expected = server.seed().await;
    let mut first = server.connect().await;
    let mut first_view = BookSet::receive_snapshots(&mut first, BOOKS).await;
    assert_eq!(first_view, expected);
    let mut peers = join_all((0..8).map(|_| server.connect())).await;
    let views = join_all(
        peers
            .iter_mut()
            .map(|socket| BookSet::receive_snapshots(socket, BOOKS)),
    )
    .await;
    assert!(views.iter().all(|view| view == &expected));
    let metrics = server.wait("cache_snapshot_subscriptions_total", 9).await;
    selected(
        &metrics,
        &[
            ("cache_snapshot_books_total", 9 * BOOKS as u64),
            ("cache_snapshot_levels_total", 9 * TOTAL as u64),
            ("cache_snapshot_built_books_total", BOOKS as u64),
            ("cache_snapshot_built_levels_total", TOTAL as u64),
            ("cache_snapshot_reused_books_total", 8 * BOOKS as u64),
        ],
    );
    for socket in peers {
        server.close(socket).await;
    }
    server.wait("clients", 1).await;

    // An accepted update to one book must refresh only that book.
    let update = delta(0, 2);
    expected.apply(&update);
    server.push(update.clone());
    first_view.receive_updates(&mut first, &[update]).await;
    assert_eq!(first_view, expected);
    let mut fresh = server.connect().await;
    assert_eq!(
        BookSet::receive_snapshots(&mut fresh, BOOKS).await,
        expected
    );
    let metrics = server.wait("cache_snapshot_subscriptions_total", 10).await;
    selected(
        &metrics,
        &[
            ("cache_snapshot_built_books_total", BOOKS as u64 + 1),
            ("cache_snapshot_built_levels_total", (TOTAL + LEVELS) as u64),
            ("cache_snapshot_reused_books_total", (9 * BOOKS - 1) as u64),
            ("cache_snapshot_books_total", 10 * BOOKS as u64),
        ],
    );

    // Rejected older input must not replace or rebuild the shared book.
    server.push(delta(0, 1));
    server.wait("depth_rejected_total", 1).await;
    let mut after_rejection = server.connect().await;
    assert_eq!(
        BookSet::receive_snapshots(&mut after_rejection, BOOKS).await,
        expected
    );
    let metrics = server.wait("cache_snapshot_subscriptions_total", 11).await;
    selected(
        &metrics,
        &[
            ("cache_snapshot_built_books_total", BOOKS as u64 + 1),
            ("cache_snapshot_built_levels_total", (TOTAL + LEVELS) as u64),
            ("cache_snapshot_reused_books_total", (10 * BOOKS - 1) as u64),
        ],
    );
    server.close(first).await;
    server.close(fresh).await;
    server.close(after_rejection).await;
    server.wait("clients", 0).await;
}

#[tokio::test]
async fn authenticated_network_churn_reconstructs_exact_books_and_counts_copies() {
    let server = Server::start().await;
    let mut expected = server.seed().await;
    let mut sockets = join_all((0..4).map(|_| server.connect())).await;
    let mut views = join_all(
        sockets
            .iter_mut()
            .map(|socket| BookSet::receive_snapshots(socket, BOOKS)),
    )
    .await;
    assert!(views.iter().all(|view| view == &expected));
    server.wait("clients", 4).await;
    let baseline_rss = support::process_peak_rss_bytes();
    let started = Instant::now();
    let mut round_latencies_us = Vec::with_capacity(32);
    let mut forwarded = BOOKS as u64;
    let mut sequences = [1; BOOKS];
    for round in 0..32 {
        let round_started = Instant::now();
        let mut batch = Vec::new();
        for step in 0..8 {
            let index = (round + step) % BOOKS;
            sequences[index] += 1;
            let update = delta(index, sequences[index]);
            expected.apply(&update);
            server.push(update.clone());
            batch.push(update);
        }
        forwarded += batch.len() as u64;
        join_all(
            views
                .iter_mut()
                .zip(sockets.iter_mut())
                .map(|(view, socket)| view.receive_updates(socket, &batch)),
        )
        .await;
        assert!(views.iter().all(|view| view == &expected));
        // Replace one peer every two rounds. A new socket must reconstruct
        // the exact latest state, rather than the old peer's initial snapshot.
        if round % 2 == 0 {
            let old = sockets.remove(0);
            views.remove(0);
            server.close(old).await;
            server.wait("clients", 3).await;
            let mut fresh = server.connect().await;
            let fresh_books = BookSet::receive_snapshots(&mut fresh, BOOKS).await;
            assert_eq!(fresh_books, expected);
            sockets.push(fresh);
            views.push(fresh_books);
            server.wait("clients", 4).await;
        }
        round_latencies_us
            .push(u64::try_from(round_started.elapsed().as_micros()).unwrap_or(u64::MAX));
    }
    let elapsed = started.elapsed();
    let final_rss = support::process_peak_rss_bytes();
    let p50_us = support::percentile(&round_latencies_us, 50).unwrap();
    let p95_us = support::percentile(&round_latencies_us, 95).unwrap();
    let p99_us = support::percentile(&round_latencies_us, 99).unwrap();
    assert!(p50_us <= p95_us && p95_us <= p99_us);
    let metrics = server.wait("events_forwarded_total", forwarded).await;
    selected(
        &metrics,
        &[
            ("events_received_total", forwarded),
            ("cached_books", BOOKS as u64),
            ("cached_levels", TOTAL as u64),
            ("cache_peak_books", BOOKS as u64),
            ("cache_peak_levels", TOTAL as u64),
            ("cache_book_limit", BOOKS as u64),
            ("cache_levels_per_book_limit", LEVELS as u64),
            ("cache_total_levels_limit", TOTAL as u64),
            ("cache_snapshot_subscriptions_total", 20),
            ("cache_snapshot_books_total", 20 * BOOKS as u64),
            ("cache_snapshot_levels_total", 20 * TOTAL as u64),
            ("client_connections_total", 20),
            ("lagged_clients_total", 0),
            ("depth_rejected_total", 0),
            ("cache_invalidations_total", 0),
        ],
    );
    assert_eq!(server.upstream.subscribe_call_count(), 1);
    for socket in sockets {
        server.close(socket).await;
    }
    server.wait("clients", 0).await;
    // Includes allocations by this test harness and its sockets, not just
    // the gateway cache. Diagnostic only, deliberately no RSS/latency SLA.
    eprintln!(
        "synthetic network churn: updates=256, peer_deliveries=1024, rounds=32, elapsed_ms={}, batch_latency_us_p50={p50_us}, batch_latency_us_p95={p95_us}, batch_latency_us_p99={p99_us}, process_peak_rss_before_bytes={baseline_rss:?}, process_peak_rss_after_bytes={final_rss:?}",
        elapsed.as_millis()
    );
}

#[tokio::test]
async fn recreated_gateway_starts_empty_and_rebuilds_only_from_fresh_upstream_snapshots() {
    let previous = Server::start().await;
    previous.seed().await;
    assert_eq!(
        previous.metrics().await.get("cached_books"),
        Some(&(BOOKS as u64))
    );
    drop(previous);

    // A replacement gateway is a cold cache. It cannot expose the previous
    // process's books and must wait for new upstream snapshots to repopulate.
    let restarted = Server::start().await;
    let empty = restarted.metrics().await;
    selected(
        &empty,
        &[
            ("cached_books", 0),
            ("cached_levels", 0),
            ("cache_peak_books", 0),
        ],
    );
    let mut client = restarted.connect().await;
    let mut expected = BookSet::new();
    for index in 0..BOOKS {
        let update = snapshot(index, 100 + index as u64);
        expected.apply(&update);
        restarted.push(update);
    }
    restarted.wait("cached_books", BOOKS as u64).await;
    assert_eq!(
        BookSet::receive_snapshots(&mut client, BOOKS).await,
        expected
    );
    let metrics = restarted.metrics().await;
    selected(
        &metrics,
        &[
            ("cached_books", BOOKS as u64),
            ("cache_peak_books", BOOKS as u64),
            ("cache_snapshot_subscriptions_total", 1),
        ],
    );
    restarted.close(client).await;
    restarted.wait("clients", 0).await;
}

#[tokio::test]
async fn concurrent_subscription_has_no_missing_or_duplicate_update_at_boundary() {
    let server = Server::start().await;
    let mut expected = server.seed().await;
    for sequence in 2..=17 {
        let mut established = server.connect().await;
        assert_eq!(
            BookSet::receive_snapshots(&mut established, BOOKS).await,
            expected
        );
        let update = delta(0, sequence);
        let (mut fresh, ()) = tokio::join!(server.connect(), async {
            tokio::task::yield_now().await;
            server.push(update.clone());
        });
        let mut joined = BookSet::receive_snapshots(&mut fresh, BOOKS).await;
        // Receiving the snapshots proves that the atomic subscription
        // boundary has completed. A marker pushed now must arrive after the
        // selected update if the snapshot did not already include it.
        server.upstream.push_event(marker(1000 + sequence));
        assert_eq!(depth(&mut established).await, update);
        assert_eq!(event(&mut established).await, marker(1000 + sequence));
        let joined_sequence = joined.0[&symbol(0)].sequence.unwrap();
        if joined_sequence == sequence - 1 {
            assert_eq!(joined, expected);
            assert_eq!(depth(&mut fresh).await, update);
            joined.apply(&update);
        } else {
            assert_eq!(joined_sequence, sequence);
        }
        expected.apply(&update);
        assert_eq!(joined, expected);
        assert_eq!(event(&mut fresh).await, marker(1000 + sequence));
        server.close(fresh).await;
        server.close(established).await;
        server.wait("clients", 0).await;
    }
    let metrics = server
        .wait("events_forwarded_total", BOOKS as u64 + 32)
        .await;
    selected(
        &metrics,
        &[
            ("cache_snapshot_subscriptions_total", 32),
            ("cache_snapshot_books_total", 32 * BOOKS as u64),
            ("cache_snapshot_levels_total", 32 * TOTAL as u64),
            ("lagged_clients_total", 0),
            ("cache_invalidations_total", 0),
        ],
    );
}

#[tokio::test]
async fn capacity_invalidation_reclaims_space_and_preserves_other_network_books() {
    let server = Server::start().await;
    let mut expected = server.seed().await;
    let mut first = server.connect().await;
    assert_eq!(
        BookSet::receive_snapshots(&mut first, BOOKS).await,
        expected
    );

    let mut overflow = delta(0, 2);
    overflow.bids.push(level(base(0) - SIDE_LEVELS as i64, 1));
    server.push(overflow.clone());
    let invalid = depth(&mut first).await;
    assert!(invalid.is_invalidation());
    assert_eq!(invalid.symbol, symbol(0));
    assert_eq!(invalid.timestamp, overflow.timestamp);
    expected.apply(&invalid);
    server.wait("cached_levels", (TOTAL - LEVELS) as u64).await;

    // An orphan delta must not appear on either the old or new peer.
    server.push(delta(0, 3));
    server.wait("depth_rejected_total", 2).await;
    let mut fresh = server.connect().await;
    assert_eq!(
        BookSet::receive_snapshots(&mut fresh, BOOKS - 1).await,
        expected
    );
    let other = delta(1, 2);
    server.push(other.clone());
    assert_eq!(depth(&mut first).await, other);
    assert_eq!(depth(&mut fresh).await, other);
    expected.apply(&other);

    let recovery = snapshot(0, 4);
    server.push(recovery.clone());
    assert_eq!(depth(&mut first).await, recovery);
    assert_eq!(depth(&mut fresh).await, recovery);
    expected.apply(&recovery);
    let mut after = server.connect().await;
    assert_eq!(
        BookSet::receive_snapshots(&mut after, BOOKS).await,
        expected
    );

    let metrics = server.wait("cached_levels", TOTAL as u64).await;
    selected(
        &metrics,
        &[
            ("cached_books", BOOKS as u64),
            ("cache_invalidations_total", 1),
            ("depth_rejected_total", 2),
            ("cache_peak_levels", TOTAL as u64),
            ("cache_snapshot_subscriptions_total", 3),
            ("cache_snapshot_books_total", (3 * BOOKS - 1) as u64),
            ("cache_snapshot_levels_total", (3 * TOTAL - LEVELS) as u64),
        ],
    );

    // Provider termination invalidates every retained book on all existing
    // peers; a subsequent subscription sees no stale cache.
    server.upstream.close_stream();
    for socket in [&mut first, &mut fresh, &mut after] {
        let mut remaining = expected.clone();
        for _ in 0..BOOKS {
            let event = depth(socket).await;
            assert!(event.is_invalidation());
            remaining.apply(&event);
        }
        assert!(remaining.0.is_empty());
    }
    let metrics = server.wait("stream_active", 0).await;
    selected(
        &metrics,
        &[
            ("cached_books", 0),
            ("cached_levels", 0),
            ("cache_invalidations_total", (BOOKS + 1) as u64),
            ("cache_peak_books", BOOKS as u64),
            ("cache_peak_levels", TOTAL as u64),
        ],
    );
    let empty = server.connect().await;
    let metrics = server.wait("cache_snapshot_subscriptions_total", 4).await;
    selected(
        &metrics,
        &[
            ("cache_snapshot_books_total", (3 * BOOKS - 1) as u64),
            ("cache_snapshot_levels_total", (3 * TOTAL - LEVELS) as u64),
            ("cached_books", 0),
            ("cached_levels", 0),
        ],
    );
    for socket in [first, fresh, after, empty] {
        server.close(socket).await;
    }
    server.wait("clients", 0).await;
}

#[test]
fn cache_load_percentiles_use_nearest_rank_and_reject_invalid_samples() {
    assert_eq!(support::percentile(&[50, 10, 40, 20, 30], 50), Some(30));
    assert_eq!(support::percentile(&[50, 10, 40, 20, 30], 95), Some(50));
    assert_eq!(support::percentile(&[], 50), None);
    assert_eq!(support::percentile(&[1, 2], 101), None);
}

#[test]
fn process_peak_rss_is_reported_on_linux_and_macos() {
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    assert!(support::process_peak_rss_bytes().is_some());
}
