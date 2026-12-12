//! Isolated public USD-M demo market data. This provider is deliberately
//! not registered in the Spot gateway or live engine. MarketEvent itself
//! does not carry a product identity, so mixing products is unsafe.
//! A lost or stale component terminates the entire subscription. A caller
//! must establish a new observation boundary before resubscribing.

use std::collections::HashSet;
use std::time::Duration;

use apexes_core::{
    ApexesError, AssetClass, Instrument, MarkPriceUpdate, MarketDataProvider, MarketEvent,
    MarketType, Side, Tick, TradeEvent, UsdmEnvironment, Venue,
};
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use futures::stream::{self, BoxStream};
use futures::{SinkExt, StreamExt};
use rust_decimal::Decimal;
use serde::Deserialize;
use tokio::net::TcpStream;
use tokio::time::{Instant, timeout_at};
use tokio_tungstenite::{
    MaybeTlsStream, WebSocketStream, connect_async_with_config,
    tungstenite::{Message, protocol::WebSocketConfig},
};

#[cfg(test)]
const BASE: &str = "wss://demo-fstream.binance.com";
const MAX_SYMBOLS: usize = 4;
const MAX_MESSAGE_BYTES: usize = 16 * 1024;
const MAX_EVENT_AGE_MS: i64 = 30_000;
const MAX_FUTURE_MS: i64 = 2_000;
const CONNECT_TIMEOUT: Duration = Duration::from_secs(15);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Feed {
    Trade,
    Tick,
    Mark,
}

impl Feed {
    fn route(self) -> &'static str {
        match self {
            Self::Tick => "public",
            Self::Trade | Self::Mark => "market",
        }
    }

    fn suffix(self) -> &'static str {
        match self {
            Self::Trade => "aggTrade",
            Self::Tick => "bookTicker",
            Self::Mark => "markPrice@1s",
        }
    }

    fn idle(self) -> Duration {
        match self {
            Self::Trade => Duration::from_secs(120),
            Self::Tick | Self::Mark => Duration::from_secs(30),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct Subscription {
    environment: UsdmEnvironment,
    symbol: String,
    feed: Feed,
}

impl Subscription {
    fn path(&self) -> String {
        format!(
            "/{}/ws/{}@{}",
            self.feed.route(),
            self.symbol.to_ascii_lowercase(),
            self.feed.suffix()
        )
    }

    fn url(&self) -> String {
        format!(
            "{}{}",
            self.environment.endpoints().market_ws_base,
            self.path()
        )
    }
}

fn failure(symbol: &str, reason: &str) -> ApexesError {
    ApexesError::SubscriptionFailed {
        symbol: symbol.to_owned(),
        venue: Venue::Binance,
        reason: reason.to_owned(),
        source_detail: None,
    }
}

fn subscriptions(
    environment: UsdmEnvironment,
    instruments: &[Instrument],
) -> Result<Vec<Subscription>, ApexesError> {
    if instruments.is_empty() || instruments.len() > MAX_SYMBOLS {
        return Err(failure("", "demo feed requires one to four instruments"));
    }
    let mut seen = HashSet::new();
    let mut result = Vec::with_capacity(instruments.len() * 3);
    for instrument in instruments {
        let symbol = instrument.symbol.as_str();
        let valid_symbol = symbol.strip_suffix("USDT").is_some_and(|base| {
            (1..=14).contains(&base.len())
                && base
                    .bytes()
                    .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit())
        });
        if instrument.venue != Venue::Binance
            || instrument.market_type != MarketType::Crypto
            || instrument.asset_class != AssetClass::Perpetual
            || instrument.quote_currency.as_deref() != Some("USDT")
            || !valid_symbol
            || !seen.insert(symbol)
        {
            return Err(failure(
                symbol,
                "expected unique Binance USDT perpetual instrument",
            ));
        }
        for feed in [Feed::Trade, Feed::Tick, Feed::Mark] {
            result.push(Subscription {
                environment,
                symbol: symbol.to_owned(),
                feed,
            });
        }
    }
    Ok(result)
}

/// Canonical symbol scope shared with the isolated cross-process relay.
pub(crate) fn canonical_scope(instruments: &[Instrument]) -> Result<Vec<String>, ApexesError> {
    let specs = subscriptions(UsdmEnvironment::Demo, instruments)?;
    let mut symbols: Vec<_> = specs.into_iter().map(|spec| spec.symbol).collect();
    symbols.sort_unstable();
    symbols.dedup();
    Ok(symbols)
}

// Typed deserialization rejects duplicate recognized keys, numeric strings
// in integer fields, and missing required fields. Unknown exchange additions
// are allowed. Optional st identifies the merged UM/CM stream product.
#[derive(Deserialize)]
struct TradeWire {
    #[serde(rename = "e")]
    kind: String,
    #[serde(rename = "s")]
    symbol: String,
    #[serde(rename = "E")]
    event_ms: i64,
    #[serde(rename = "T")]
    trade_ms: i64,
    #[serde(rename = "a")]
    id: u64,
    #[serde(rename = "p")]
    price: String,
    #[serde(rename = "q")]
    quantity: String,
    #[serde(rename = "m")]
    buyer_maker: bool,
    st: Option<u8>,
}

#[derive(Deserialize)]
struct TickWire {
    #[serde(rename = "e")]
    kind: String,
    #[serde(rename = "s")]
    symbol: String,
    #[serde(rename = "E")]
    event_ms: i64,
    #[serde(rename = "T")]
    transaction_ms: i64,
    #[serde(rename = "u")]
    id: u64,
    #[serde(rename = "b")]
    bid: String,
    #[serde(rename = "B")]
    bid_size: String,
    #[serde(rename = "a")]
    ask: String,
    #[serde(rename = "A")]
    ask_size: String,
    st: Option<u8>,
}

#[derive(Deserialize)]
struct MarkWire {
    #[serde(rename = "e")]
    kind: String,
    #[serde(rename = "s")]
    symbol: String,
    #[serde(rename = "E")]
    event_ms: i64,
    #[serde(rename = "p")]
    price: String,
    st: Option<u8>,
}

fn positive(raw: &str) -> Result<Decimal, &'static str> {
    if raw.is_empty() || raw.len() > 30 || !raw.bytes().all(|b| b.is_ascii_digit() || b == b'.') {
        return Err("invalid fixed-point decimal");
    }
    let value = Decimal::from_str_exact(raw).map_err(|_| "invalid fixed-point decimal")?;
    if value <= Decimal::ZERO {
        return Err("nonpositive market value");
    }
    Ok(value)
}

fn time(ms: i64, now: i64) -> Result<DateTime<Utc>, &'static str> {
    if ms <= 0
        || ms < now.saturating_sub(MAX_EVENT_AGE_MS)
        || ms > now.saturating_add(MAX_FUTURE_MS)
    {
        return Err("market timestamp outside freshness window");
    }
    DateTime::from_timestamp_millis(ms).ok_or("invalid market timestamp")
}

fn identity(
    spec: &Subscription,
    symbol: &str,
    kind: &str,
    expected: &str,
    product: Option<u8>,
) -> Result<(), &'static str> {
    if symbol != spec.symbol || kind != expected || product.is_some_and(|p| p != 1) {
        return Err("unexpected demo feed identity");
    }
    Ok(())
}

#[derive(Default)]
struct Watermark {
    last_time: Option<i64>,
    last_id: Option<u64>,
}

impl Watermark {
    fn accept(&mut self, ms: i64, id: Option<u64>) -> Result<(), &'static str> {
        if self.last_time.is_some_and(|last| ms < last)
            || id.is_some_and(|n| n == 0 || self.last_id.is_some_and(|last| n <= last))
        {
            return Err("regressing or duplicate market observation");
        }
        self.last_time = Some(ms);
        self.last_id = id;
        Ok(())
    }
}

fn parse(
    spec: &Subscription,
    raw: &str,
    now: i64,
    state: &mut Watermark,
) -> Result<MarketEvent, &'static str> {
    if raw.len() > MAX_MESSAGE_BYTES {
        return Err("oversized market observation");
    }
    match spec.feed {
        Feed::Trade => {
            let v: TradeWire = serde_json::from_str(raw).map_err(|_| "invalid aggregate trade")?;
            identity(spec, &v.symbol, &v.kind, "aggTrade", v.st)?;
            time(v.event_ms, now)?;
            let timestamp = time(v.trade_ms, now)?;
            if v.trade_ms > v.event_ms {
                return Err("trade follows event timestamp");
            }
            let price = positive(&v.price)?;
            let quantity = positive(&v.quantity)?;
            state.accept(v.trade_ms, Some(v.id))?;
            Ok(MarketEvent::Trade(TradeEvent {
                symbol: v.symbol,
                venue: Venue::Binance,
                price,
                quantity,
                side: Some(if v.buyer_maker { Side::Sell } else { Side::Buy }),
                // Aggregate ID is not an individual matching-engine trade ID.
                trade_id: Some(format!("agg:{}", v.id)),
                timestamp,
            }))
        }
        Feed::Tick => {
            let v: TickWire = serde_json::from_str(raw).map_err(|_| "invalid book ticker")?;
            identity(spec, &v.symbol, &v.kind, "bookTicker", v.st)?;
            let timestamp = time(v.event_ms, now)?;
            time(v.transaction_ms, now)?;
            if v.transaction_ms > v.event_ms {
                return Err("quote follows event timestamp");
            }
            let bid_price = positive(&v.bid)?;
            let ask_price = positive(&v.ask)?;
            let bid_size = positive(&v.bid_size)?;
            let ask_size = positive(&v.ask_size)?;
            if bid_price >= ask_price {
                return Err("locked or crossed quote");
            }
            state.accept(v.event_ms, Some(v.id))?;
            Ok(MarketEvent::Tick(Tick {
                symbol: v.symbol,
                venue: Venue::Binance,
                bid_price,
                bid_size,
                ask_price,
                ask_size,
                timestamp,
            }))
        }
        Feed::Mark => {
            let v: MarkWire = serde_json::from_str(raw).map_err(|_| "invalid mark price")?;
            identity(spec, &v.symbol, &v.kind, "markPriceUpdate", v.st)?;
            let timestamp = time(v.event_ms, now)?;
            let mark_price = positive(&v.price)?;
            state.accept(v.event_ms, None)?;
            Ok(MarketEvent::MarkPrice(MarkPriceUpdate {
                symbol: v.symbol,
                venue: Venue::Binance,
                mark_price,
                timestamp,
                funding: None,
            }))
        }
    }
}

type Socket = WebSocketStream<MaybeTlsStream<TcpStream>>;
type Observation = Result<MarketEvent, &'static str>;

struct Connection {
    socket: Socket,
    spec: Subscription,
    watermark: Watermark,
    deadline: Instant,
}

impl Connection {
    async fn open(
        spec: Subscription,
        #[cfg(test)] fixture: Option<std::net::SocketAddr>,
    ) -> Result<Self, ApexesError> {
        let url = spec.url();
        #[cfg(test)]
        let url = match fixture {
            Some(address) => {
                assert!(address.ip().is_loopback());
                format!("ws://{address}{}", spec.path())
            }
            None => url,
        };
        let config = WebSocketConfig::default()
            .max_message_size(Some(MAX_MESSAGE_BYTES))
            .max_frame_size(Some(MAX_MESSAGE_BYTES));
        let result = tokio::time::timeout(
            CONNECT_TIMEOUT,
            connect_async_with_config(url, Some(config), false),
        )
        .await;
        let (socket, _) = result
            .map_err(|_| failure(&spec.symbol, "demo websocket connect timeout"))?
            .map_err(|_| failure(&spec.symbol, "demo websocket connection failed"))?;
        let deadline = Instant::now() + spec.feed.idle();
        Ok(Self {
            socket,
            spec,
            watermark: Watermark::default(),
            deadline,
        })
    }

    async fn observation(&mut self) -> Observation {
        // Neither control frames nor malformed data extend the absolute
        // observation deadline. Pong writes share that same deadline.
        loop {
            if Instant::now() >= self.deadline {
                return Err("demo observation deadline expired");
            }
            let received = timeout_at(self.deadline, self.socket.next()).await;
            if Instant::now() >= self.deadline {
                return Err("demo observation deadline expired");
            }
            match received {
                Ok(Some(Ok(Message::Text(raw)))) => {
                    let event = parse(
                        &self.spec,
                        &raw,
                        Utc::now().timestamp_millis(),
                        &mut self.watermark,
                    )?;
                    self.deadline = Instant::now() + self.spec.feed.idle();
                    return Ok(event);
                }
                Ok(Some(Ok(Message::Ping(payload)))) => {
                    timeout_at(self.deadline, self.socket.send(Message::Pong(payload)))
                        .await
                        .map_err(|_| "demo websocket pong deadline")?
                        .map_err(|_| "demo websocket pong failed")?;
                }
                Ok(Some(Ok(Message::Pong(_)))) => (),
                _ => return Err("demo websocket closed, failed or idle"),
            }
        }
    }

    fn stream(self) -> BoxStream<'static, Observation> {
        stream::unfold(Some(self), |connection| async move {
            let mut connection = connection?;
            let result = connection.observation().await;
            let next = result.is_ok().then_some(connection);
            Some((result, next))
        })
        .boxed()
    }
}

fn all_or_stop(feeds: Vec<BoxStream<'static, Observation>>) -> BoxStream<'static, MarketEvent> {
    stream::unfold(stream::select_all(feeds), |mut feeds| async move {
        match feeds.next().await {
            Some(Ok(event)) => Some((event, feeds)),
            Some(Err(reason)) => {
                tracing::warn!(reason, "demo market observation boundary ended");
                None
            }
            None => None,
        }
    })
    .fuse()
    .boxed()
}

async fn subscribe_inner(
    environment: UsdmEnvironment,
    instruments: &[Instrument],
    #[cfg(test)] fixture: Option<std::net::SocketAddr>,
) -> Result<BoxStream<'static, MarketEvent>, ApexesError> {
    let specs = subscriptions(environment, instruments)?;
    let connections = futures::future::try_join_all(specs.into_iter().map(|spec| {
        Connection::open(
            spec,
            #[cfg(test)]
            fixture,
        )
    }))
    .await?;
    Ok(all_or_stop(
        connections.into_iter().map(Connection::stream).collect(),
    ))
}

/// Explicitly isolated public USD-M demo provider. No credentials, order
/// routes, depth, synthetic bars or automatic reconnect. Every symbol gets
/// three separately supervised raw sockets. Drop the stream to release all
/// sockets; no detached producer tasks or unbounded channel buffers.
#[derive(Debug, Default)]
pub struct BinanceFuturesDemoProvider;

/// Explicitly environment-scoped public USD-M provider supporting Demo or Mainnet.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BinanceFuturesProvider {
    environment: UsdmEnvironment,
}

impl BinanceFuturesProvider {
    pub fn new(environment: UsdmEnvironment) -> Self {
        Self { environment }
    }

    pub fn environment(&self) -> UsdmEnvironment {
        self.environment
    }
}

#[async_trait]
impl MarketDataProvider for BinanceFuturesProvider {
    async fn subscribe(
        &self,
        instruments: &[Instrument],
    ) -> Result<BoxStream<'static, MarketEvent>, ApexesError> {
        subscribe_inner(
            self.environment,
            instruments,
            #[cfg(test)]
            None,
        )
        .await
    }
}

#[async_trait]
impl MarketDataProvider for BinanceFuturesDemoProvider {
    async fn subscribe(
        &self,
        instruments: &[Instrument],
    ) -> Result<BoxStream<'static, MarketEvent>, ApexesError> {
        subscribe_inner(
            UsdmEnvironment::Demo,
            instruments,
            #[cfg(test)]
            None,
        )
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    const NOW: i64 = 1_800_000_000_000;

    fn instrument(symbol: &str) -> Instrument {
        Instrument::new(
            symbol,
            MarketType::Crypto,
            Venue::Binance,
            AssetClass::Perpetual,
            Some("BTC".to_owned()),
            Some("USDT".to_owned()),
            dec!(0.1),
            dec!(0.001),
            Decimal::ONE,
        )
        .unwrap()
    }

    fn spec(feed: Feed) -> Subscription {
        Subscription {
            environment: UsdmEnvironment::Demo,
            symbol: "BTCUSDT".to_owned(),
            feed,
        }
    }

    fn trade(id: u64, ms: i64) -> String {
        format!(
            r#"{{"e":"aggTrade","s":"BTCUSDT","E":{ms},"T":{ms},"a":{id},"p":"10.123456789","q":"0.001","m":true,"st":1}}"#
        )
    }

    fn ticker() -> String {
        format!(
            r#"{{"e":"bookTicker","s":"BTCUSDT","E":{NOW},"T":{NOW},"u":7,"b":"10.1","B":"2","a":"10.2","A":"3"}}"#
        )
    }

    fn mark() -> String {
        format!(r#"{{"e":"markPriceUpdate","s":"BTCUSDT","E":{NOW},"p":"10.15"}}"#)
    }

    #[test]
    fn exact_demo_routes() {
        for (feed, expected) in [
            (Feed::Trade, "/market/ws/btcusdt@aggTrade"),
            (Feed::Tick, "/public/ws/btcusdt@bookTicker"),
            (Feed::Mark, "/market/ws/btcusdt@markPrice@1s"),
        ] {
            assert_eq!(spec(feed).url(), format!("{BASE}{expected}"));
        }
    }

    #[test]
    fn subscription_is_all_or_nothing() {
        let good = instrument("BTCUSDT");
        let mut bad = good.clone();
        bad.asset_class = AssetClass::Spot;
        assert!(subscriptions(UsdmEnvironment::Demo, &[good.clone(), bad]).is_err());
        let mut bad = good.clone();
        bad.quote_currency = Some("USDC".into());
        assert!(subscriptions(UsdmEnvironment::Demo, &[bad]).is_err());
        assert!(subscriptions(UsdmEnvironment::Demo, &[good.clone(), good]).is_err());
        for symbol in ["btcusdt", "BTCUSD", "BTC/USDT", "BTCUSDT?x", "USDT"] {
            assert!(subscriptions(UsdmEnvironment::Demo, &[instrument(symbol)]).is_err());
        }
        assert!(subscriptions(UsdmEnvironment::Demo, &[]).is_err());
        let many: Vec<_> = (0..5).map(|i| instrument(&format!("B{i}USDT"))).collect();
        assert!(subscriptions(UsdmEnvironment::Demo, &many).is_err());
        assert_eq!(
            subscriptions(UsdmEnvironment::Demo, &many[..4])
                .unwrap()
                .len(),
            12
        );
    }

    #[test]
    fn aggregate_trade_exact_values_and_taker_side() {
        let mut state = Watermark::default();
        let MarketEvent::Trade(event) =
            parse(&spec(Feed::Trade), &trade(1, NOW), NOW, &mut state).unwrap()
        else {
            panic!("trade expected");
        };
        assert_eq!(event.price, dec!(10.123456789));
        assert_eq!(event.quantity, dec!(0.001));
        assert_eq!(event.side, Some(Side::Sell));
        assert_eq!(event.trade_id.as_deref(), Some("agg:1"));
        let raw = trade(2, NOW).replace("true", "false");
        let MarketEvent::Trade(event) = parse(&spec(Feed::Trade), &raw, NOW, &mut state).unwrap()
        else {
            panic!("trade expected");
        };
        assert_eq!(event.side, Some(Side::Buy));
    }

    #[test]
    fn tick_and_mark_are_independent_event_types() {
        let MarketEvent::Tick(tick) =
            parse(&spec(Feed::Tick), &ticker(), NOW, &mut Watermark::default()).unwrap()
        else {
            panic!("tick expected");
        };
        assert_eq!((tick.bid_price, tick.ask_price), (dec!(10.1), dec!(10.2)));
        let MarketEvent::MarkPrice(mark) =
            parse(&spec(Feed::Mark), &mark(), NOW, &mut Watermark::default()).unwrap()
        else {
            panic!("mark expected");
        };
        assert_eq!(mark.mark_price, dec!(10.15));
    }

    #[test]
    fn malformed_identity_and_duplicate_fields_refused() {
        for raw in [
            trade(1, NOW).replace("BTCUSDT", "ETHUSDT"),
            trade(1, NOW).replace("aggTrade", "trade"),
            trade(1, NOW).replace("\"st\":1", "\"st\":2"),
            trade(1, NOW).replace("\"a\":1", "\"a\":1,\"a\":2"),
            trade(1, NOW).replace("\"m\":true", "\"m\":1"),
            trade(1, NOW).replace("10.123456789", "1e3"),
        ] {
            assert!(parse(&spec(Feed::Trade), &raw, NOW, &mut Watermark::default()).is_err());
        }
    }

    #[test]
    fn stale_future_and_regressing_events_refused() {
        let mut state = Watermark::default();
        let s = spec(Feed::Trade);
        for stamp in [NOW - MAX_EVENT_AGE_MS - 1, NOW + MAX_FUTURE_MS + 1] {
            assert!(parse(&s, &trade(1, stamp), NOW, &mut state).is_err());
        }
        assert!(parse(&s, &trade(2, NOW), NOW, &mut state).is_ok());
        assert!(parse(&s, &trade(2, NOW), NOW, &mut state).is_err());
        assert!(parse(&s, &trade(3, NOW - 1), NOW, &mut state).is_err());
        assert!(parse(&s, &trade(4, NOW), NOW, &mut state).is_ok());
    }

    #[test]
    fn invalid_quote_never_advances_watermark() {
        let s = spec(Feed::Tick);
        let mut state = Watermark::default();
        for raw in [
            ticker().replace("10.2", "10.1"),
            ticker().replace("10.2", "10.0"),
            ticker().replace("\"B\":\"2\"", "\"B\":\"0\""),
        ] {
            assert!(parse(&s, &raw, NOW, &mut state).is_err());
        }
        assert!(parse(&s, &ticker(), NOW, &mut state).is_ok());
    }

    #[test]
    fn fixed_point_and_message_bounds() {
        for raw in [
            "",
            "0",
            "-1",
            "1e-3",
            "NaN",
            "1..1",
            " 1",
            "1234567890123456789012345678901",
        ] {
            assert!(positive(raw).is_err());
        }
        assert_eq!(positive("0.00000001").unwrap(), dec!(0.00000001));
        assert!(
            parse(
                &spec(Feed::Mark),
                &" ".repeat(MAX_MESSAGE_BYTES + 1),
                NOW,
                &mut Watermark::default()
            )
            .is_err()
        );
    }

    #[tokio::test]
    async fn component_failure_stops_whole_subscription() {
        let healthy = stream::pending::<Observation>().boxed();
        let failed = stream::iter([Err("component failed")]).boxed();
        let mut output = all_or_stop(vec![failed, healthy]);
        assert!(output.next().await.is_none());
    }

    #[tokio::test]
    async fn local_socket_ping_and_exact_mark_observation() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (tcp, _) = listener.accept().await.unwrap();
            let mut ws = tokio_tungstenite::accept_async(tcp).await.unwrap();
            ws.send(Message::Ping(vec![7, 8].into())).await.unwrap();
            let received = tokio::time::timeout(Duration::from_secs(2), ws.next())
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            assert_eq!(received, Message::Pong(vec![7, 8].into()));
            let ms = Utc::now().timestamp_millis();
            let raw = format!(r#"{{"e":"markPriceUpdate","s":"BTCUSDT","E":{ms},"p":"10.15"}}"#);
            ws.send(Message::Text(raw.into())).await.unwrap();
        });
        let (socket, _) = tokio_tungstenite::connect_async(format!("ws://{address}"))
            .await
            .unwrap();
        let mut conn = Connection {
            socket,
            spec: spec(Feed::Mark),
            watermark: Watermark::default(),
            deadline: Instant::now() + Duration::from_secs(3),
        };
        let MarketEvent::MarkPrice(event) = conn.observation().await.unwrap() else {
            panic!("expected mark");
        };
        assert_eq!(event.mark_price, dec!(10.15));
        server.await.unwrap();
    }

    #[tokio::test]
    async fn control_frames_do_not_extend_idle_deadline() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (tcp, _) = listener.accept().await.unwrap();
            let mut ws = tokio_tungstenite::accept_async(tcp).await.unwrap();
            loop {
                if ws.send(Message::Pong(vec![1].into())).await.is_err() {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        });
        let (socket, _) = tokio_tungstenite::connect_async(format!("ws://{address}"))
            .await
            .unwrap();
        let mut conn = Connection {
            socket,
            spec: spec(Feed::Mark),
            watermark: Watermark::default(),
            deadline: Instant::now() + Duration::from_millis(80),
        };
        assert!(
            tokio::time::timeout(Duration::from_secs(2), conn.observation())
                .await
                .unwrap()
                .is_err()
        );
        drop(conn);
        server.abort();
        let _ = server.await;
    }

    #[tokio::test]
    async fn bad_instrument_refused_before_any_connection() {
        let mut bad = instrument("BTCUSDT");
        bad.asset_class = AssetClass::Spot;
        let provider = BinanceFuturesDemoProvider;
        assert!(provider.subscribe(&[bad]).await.is_err());
    }
}

#[cfg(test)]
#[path = "futures_demo/transport_fixture.rs"]
mod transport_fixture;
