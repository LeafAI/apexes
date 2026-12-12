//! Real loopback sockets exercise the same bounded connection and fan-in
//! as the direct provider, without a release-build endpoint override.
use super::*;
use rust_decimal_macros::dec;
use std::{
    collections::BTreeMap,
    net::SocketAddr,
    sync::{Arc, Mutex},
};
use tokio::net::TcpListener;
use tokio::task::JoinHandle;
use tokio::time::timeout;
use tokio_tungstenite::{
    accept_hdr_async,
    tungstenite::handshake::server::{Callback, ErrorResponse, Request, Response},
};

const IO: Duration = Duration::from_secs(5);
type Peer = WebSocketStream<TcpStream>;

struct CaptureRoute(Arc<Mutex<Option<String>>>);

impl Callback for CaptureRoute {
    // The tungstenite trait fixes its error type to an HTTP response.
    #[allow(clippy::result_large_err)]
    fn on_request(self, request: &Request, response: Response) -> Result<Response, ErrorResponse> {
        assert!(request.uri().query().is_none());
        for header in ["authorization", "x-mbx-apikey", "x-apexes-network"] {
            assert!(!request.headers().contains_key(header));
        }
        let route = request.uri().path().to_owned();
        assert!(self.0.lock().unwrap().replace(route).is_none());
        Ok(response)
    }
}

fn instrument(symbol: &str) -> Instrument {
    Instrument::new(
        symbol,
        MarketType::Crypto,
        Venue::Binance,
        AssetClass::Perpetual,
        None,
        Some("USDT".into()),
        dec!(0.1),
        dec!(0.001),
        Decimal::ONE,
    )
    .unwrap()
}

fn route(symbol: &str, feed: Feed) -> String {
    Subscription {
        environment: UsdmEnvironment::Demo,
        symbol: symbol.into(),
        feed,
    }
    .path()
}

async fn listener() -> (TcpListener, SocketAddr) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    assert!(address.ip().is_loopback());
    (listener, address)
}

async fn accept_peer(listener: &TcpListener) -> (String, Peer) {
    let (tcp, address) = timeout(IO, listener.accept()).await.unwrap().unwrap();
    assert!(address.ip().is_loopback());
    let captured = Arc::new(Mutex::new(None));
    let socket = timeout(IO, accept_hdr_async(tcp, CaptureRoute(captured.clone())))
        .await
        .unwrap()
        .unwrap();
    let path = captured.lock().unwrap().take().unwrap();
    (path, socket)
}

async fn peers(listener: TcpListener, count: usize) -> BTreeMap<String, Peer> {
    let mut sockets = BTreeMap::new();
    for _ in 0..count {
        let (route, socket) = accept_peer(&listener).await;
        assert!(sockets.insert(route, socket).is_none());
    }
    sockets
}

struct Fixture {
    output: BoxStream<'static, MarketEvent>,
    peers: BTreeMap<String, Peer>,
}

impl Fixture {
    async fn new(symbols: &[&str]) -> Self {
        let (listener, address) = listener().await;
        let instruments: Vec<_> = symbols.iter().map(|s| instrument(s)).collect();
        let accepted: JoinHandle<_> = tokio::spawn(peers(listener, 3 * symbols.len()));
        let output = timeout(
            IO,
            subscribe_inner(UsdmEnvironment::Demo, &instruments, Some(address)),
        )
        .await
        .unwrap()
        .unwrap();
        let peers = timeout(IO, accepted).await.unwrap().unwrap();
        let expected: HashSet<_> = symbols
            .iter()
            .flat_map(|s| {
                [Feed::Trade, Feed::Tick, Feed::Mark]
                    .into_iter()
                    .map(move |feed| route(s, feed))
            })
            .collect();
        assert_eq!(peers.keys().cloned().collect::<HashSet<_>>(), expected);
        Self { output, peers }
    }

    fn peer(&mut self, symbol: &str, feed: Feed) -> &mut Peer {
        self.peers.get_mut(&route(symbol, feed)).unwrap()
    }

    async fn send(&mut self, symbol: &str, feed: Feed, message: Message) {
        timeout(IO, self.peer(symbol, feed).send(message))
            .await
            .unwrap()
            .unwrap();
    }

    async fn observation(&mut self) -> MarketEvent {
        timeout(IO, self.output.next()).await.unwrap().unwrap()
    }

    async fn ended(&mut self) {
        assert!(timeout(IO, self.output.next()).await.unwrap().is_none());
        // EOF must be permanent, even when a caller polls again.
        assert!(timeout(IO, self.output.next()).await.unwrap().is_none());
    }

    async fn text(&mut self, symbol: &str, feed: Feed, value: serde_json::Value) {
        self.send(symbol, feed, Message::Text(value.to_string().into()))
            .await;
    }
}

fn frame(symbol: &str, feed: Feed, ms: i64, id: u64) -> serde_json::Value {
    use serde_json::json;
    match feed {
        Feed::Trade => json!({
            "e":"aggTrade","s":symbol,"E":ms,"T":ms,"a":id,
            "p":"10.123","q":"0.002","m":false,"st":1
        }),
        Feed::Tick => json!({
            "e":"bookTicker","s":symbol,"E":ms,"T":ms,"u":id,
            "b":"10.1","B":"2","a":"10.2","A":"3","st":1
        }),
        Feed::Mark => json!({"e":"markPriceUpdate","s":symbol,"E":ms,"p":"10.15","st":1}),
    }
}

#[tokio::test]
async fn exact_six_routes_emit_independent_symbol_and_feed_events() {
    let mut fixture = Fixture::new(&["ETHUSDT", "BTCUSDT"]).await;
    for symbol in ["BTCUSDT", "ETHUSDT"] {
        for feed in [Feed::Trade, Feed::Tick, Feed::Mark] {
            fixture
                .text(
                    symbol,
                    feed,
                    frame(symbol, feed, Utc::now().timestamp_millis(), 1),
                )
                .await;
            let event = fixture.observation().await;
            assert_eq!(event.symbol(), symbol);
            assert_eq!(event.venue(), Venue::Binance);
            match (feed, event) {
                (Feed::Trade, MarketEvent::Trade(t)) => {
                    assert_eq!(t.trade_id.as_deref(), Some("agg:1"));
                    assert_eq!(t.price, dec!(10.123));
                    assert_eq!(t.side, Some(Side::Buy));
                }
                (Feed::Tick, MarketEvent::Tick(t)) => {
                    assert_eq!((t.bid_price, t.ask_price), (dec!(10.1), dec!(10.2)));
                }
                (Feed::Mark, MarketEvent::MarkPrice(t)) => assert_eq!(t.mark_price, dec!(10.15)),
                _ => panic!("wrong feed"),
            }
        }
    }
}

#[tokio::test]
async fn a_refused_handshake_never_returns_partial_subscription() {
    let (listener, address) = listener().await;
    let task = tokio::spawn(async move {
        let (_, first) = accept_peer(&listener).await;
        let (refused, _) = timeout(IO, listener.accept()).await.unwrap().unwrap();
        drop(refused);
        // Keep the first healthy socket open through the refusal.
        first
    });
    assert!(
        timeout(
            IO,
            subscribe_inner(
                UsdmEnvironment::Demo,
                &[instrument("BTCUSDT")],
                Some(address)
            )
        )
        .await
        .unwrap()
        .is_err()
    );
    drop(timeout(IO, task).await.unwrap().unwrap());
}

#[tokio::test]
async fn foreign_symbol_or_product_ends_all_sockets() {
    for product in [false, true] {
        let mut fixture = Fixture::new(&["BTCUSDT", "ETHUSDT"]).await;
        let mut invalid = frame("ETHUSDT", Feed::Trade, Utc::now().timestamp_millis(), 1);
        if product {
            invalid["s"] = "BTCUSDT".into();
            invalid["st"] = 2.into();
        }
        fixture.text("BTCUSDT", Feed::Trade, invalid).await;
        fixture.ended().await;
        // All other sockets, not just the offending stream, were released.
        let observed = timeout(IO, fixture.peer("ETHUSDT", Feed::Mark).next())
            .await
            .unwrap();
        assert!(matches!(
            observed,
            None | Some(Err(_)) | Some(Ok(Message::Close(_)))
        ));
    }
}

#[tokio::test]
async fn duplicate_aggregate_id_and_regressing_tick_are_terminal() {
    for feed in [Feed::Trade, Feed::Tick] {
        let mut fixture = Fixture::new(&["BTCUSDT"]).await;
        let now = Utc::now().timestamp_millis();
        fixture
            .text("BTCUSDT", feed, frame("BTCUSDT", feed, now, 7))
            .await;
        let _ = fixture.observation().await;
        let invalid = match feed {
            Feed::Trade => frame("BTCUSDT", feed, now, 7),
            Feed::Tick => frame("BTCUSDT", feed, now - 1, 8),
            Feed::Mark => unreachable!(),
        };
        fixture.text("BTCUSDT", feed, invalid).await;
        fixture.ended().await;
    }
}

#[tokio::test]
async fn oversize_and_binary_frames_end_all_observations() {
    for message in [
        Message::Text("x".repeat(MAX_MESSAGE_BYTES + 1).into()),
        Message::Binary(vec![1, 2, 3].into()),
    ] {
        let mut fixture = Fixture::new(&["BTCUSDT"]).await;
        fixture.send("BTCUSDT", Feed::Mark, message).await;
        fixture.ended().await;
    }
}

#[tokio::test]
async fn one_closed_socket_stops_even_when_other_feeds_were_healthy() {
    let mut fixture = Fixture::new(&["BTCUSDT"]).await;
    for feed in [Feed::Trade, Feed::Mark, Feed::Tick] {
        fixture
            .text(
                "BTCUSDT",
                feed,
                frame("BTCUSDT", feed, Utc::now().timestamp_millis(), 1),
            )
            .await;
        let _ = fixture.observation().await;
    }
    fixture
        .send("BTCUSDT", Feed::Tick, Message::Close(None))
        .await;
    fixture.ended().await;
}

#[tokio::test]
async fn stale_and_future_frames_fail_at_transport_boundary() {
    for offset in [-MAX_EVENT_AGE_MS - 1_000, MAX_FUTURE_MS + 5_000] {
        let mut fixture = Fixture::new(&["BTCUSDT"]).await;
        fixture
            .text(
                "BTCUSDT",
                Feed::Mark,
                frame(
                    "BTCUSDT",
                    Feed::Mark,
                    Utc::now().timestamp_millis() + offset,
                    1,
                ),
            )
            .await;
        fixture.ended().await;
    }
}

#[tokio::test]
async fn dropping_subscription_releases_every_socket() {
    let Fixture { output, mut peers } = Fixture::new(&["BTCUSDT"]).await;
    drop(output);
    for socket in peers.values_mut() {
        let observed = timeout(IO, socket.next()).await.unwrap();
        assert!(matches!(
            observed,
            None | Some(Err(_)) | Some(Ok(Message::Close(_)))
        ));
    }
}
