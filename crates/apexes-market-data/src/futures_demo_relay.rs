//! Product-scoped wire contract for the loopback USD-M demo relay.
//! It is distinct from the Spot gateway, including its route, network
//! identity and exact symbol inventory. No automatic reconnection or replay.

use std::collections::BTreeMap;
use std::time::Duration;

use apexes_core::{ApexesError, Instrument, MarketDataProvider, MarketEvent, Venue};
use async_trait::async_trait;
use chrono::Utc;
use futures::stream::{self, BoxStream};
use futures::{SinkExt, StreamExt};
use rust_decimal::Decimal;
use tokio::net::TcpStream;
use tokio::time::{Instant, timeout_at};
use tokio_tungstenite::tungstenite::{
    Message, client::IntoClientRequest, http::HeaderMap, protocol::WebSocketConfig,
};
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, connect_async_with_config};

pub const PATH: &str = "/futures-demo/market";
pub const NETWORK_HEADER: &str = "x-apexes-network";
pub const PRODUCT_HEADER: &str = "x-apexes-product";
pub const SCOPE_HEADER: &str = "x-apexes-symbol-scope";
pub const NETWORK: &str = "futures-demo";
pub const PRODUCT: &str = "binance-usdm-perpetual-v1";
pub const MAX_FRAME: usize = 16 * 1024;
const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);

fn failure(reason: &str) -> ApexesError {
    ApexesError::SubscriptionFailed {
        symbol: String::new(),
        venue: Venue::Binance,
        reason: reason.to_owned(),
        source_detail: None,
    }
}

/// Scope cannot be constructed from an arbitrary unvalidated header.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DemoRelayScope(Vec<String>);

impl DemoRelayScope {
    pub fn from_instruments(instruments: &[Instrument]) -> Result<Self, ApexesError> {
        Ok(Self(super::futures_demo::canonical_scope(instruments)?))
    }

    pub fn header(&self) -> String {
        self.0.join(",")
    }

    pub fn symbols(&self) -> &[String] {
        &self.0
    }

    pub fn matches_headers(&self, headers: &HeaderMap) -> bool {
        let scope = self.header();
        [
            (NETWORK_HEADER, NETWORK),
            (PRODUCT_HEADER, PRODUCT),
            (SCOPE_HEADER, scope.as_str()),
        ]
        .into_iter()
        .all(|(name, value)| {
            let values = headers.get_all(name);
            let mut all = values.iter();
            all.next()
                .is_some_and(|actual| actual.as_bytes() == value.as_bytes())
                && all.next().is_none()
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Kind {
    Trade,
    Tick,
    Mark,
}

impl Kind {
    fn idle(self) -> Duration {
        match self {
            Self::Trade => Duration::from_secs(120),
            Self::Tick | Self::Mark => Duration::from_secs(30),
        }
    }
}

#[derive(Debug)]
struct FeedState {
    seen: bool,
    deadline: Instant,
    last_ms: Option<i64>,
    last_trade_id: Option<u64>,
}

/// Independent per-symbol, per-feed coverage and freshness tracking. The
/// same bounds are checked at the relay and receiving process; heartbeat
/// frames never satisfy coverage. Not a global event ordering claim.
#[derive(Debug)]
pub struct DemoRelayCoverage {
    feeds: BTreeMap<(String, Kind), FeedState>,
}

impl DemoRelayCoverage {
    pub fn new(scope: &DemoRelayScope, now: Instant) -> Self {
        let feeds = scope
            .symbols()
            .iter()
            .flat_map(|symbol| {
                [Kind::Trade, Kind::Tick, Kind::Mark]
                    .into_iter()
                    .map(move |kind| {
                        (
                            (symbol.clone(), kind),
                            FeedState {
                                seen: false,
                                deadline: now + kind.idle(),
                                last_ms: None,
                                last_trade_id: None,
                            },
                        )
                    })
            })
            .collect();
        Self { feeds }
    }

    pub fn deadline(&self) -> Instant {
        self.feeds
            .values()
            .map(|s| s.deadline)
            .min()
            .expect("validated nonempty scope")
    }

    pub fn ready(&self, now: Instant) -> bool {
        now < self.deadline() && self.feeds.values().all(|s| s.seen)
    }

    pub fn accept(
        &mut self,
        event: &MarketEvent,
        now: Instant,
        wall_ms: i64,
    ) -> Result<(), &'static str> {
        if now >= self.deadline() || event.venue() != Venue::Binance {
            return Err("demo relay coverage expired or wrong venue");
        }
        let positive = |v: Decimal| v > Decimal::ZERO;
        let (kind, ms, id) = match event {
            MarketEvent::Trade(t) => {
                if !positive(t.price) || !positive(t.quantity) || t.side.is_none() {
                    return Err("invalid demo relay trade");
                }
                let id = t
                    .trade_id
                    .as_deref()
                    .and_then(|s| s.strip_prefix("agg:"))
                    .and_then(|s| s.parse::<u64>().ok())
                    .filter(|id| *id > 0)
                    .ok_or("missing demo aggregate identity")?;
                (Kind::Trade, t.timestamp.timestamp_millis(), Some(id))
            }
            MarketEvent::Tick(t) => {
                if !positive(t.bid_price)
                    || t.ask_price <= t.bid_price
                    || !positive(t.bid_size)
                    || !positive(t.ask_size)
                {
                    return Err("invalid demo relay quote");
                }
                (Kind::Tick, t.timestamp.timestamp_millis(), None)
            }
            MarketEvent::MarkPrice(t) => {
                if !positive(t.mark_price) {
                    return Err("invalid demo relay mark");
                }
                (Kind::Mark, t.timestamp.timestamp_millis(), None)
            }
            _ => return Err("unsupported demo relay event kind"),
        };
        if ms <= 0 || ms < wall_ms.saturating_sub(30_000) || ms > wall_ms.saturating_add(2_000) {
            return Err("stale or future demo relay event");
        }
        let state = self
            .feeds
            .get_mut(&(event.symbol().to_owned(), kind))
            .ok_or("event outside exact demo relay scope")?;
        if state.last_ms.is_some_and(|last| ms < last)
            || id.is_some_and(|v| state.last_trade_id.is_some_and(|last| v <= last))
        {
            return Err("regressing demo relay observation");
        }
        state.last_ms = Some(ms);
        state.last_trade_id = id;
        state.seen = true;
        state.deadline = now + kind.idle();
        Ok(())
    }
}

type Socket = WebSocketStream<MaybeTlsStream<TcpStream>>;

struct Connection {
    socket: Socket,
    coverage: DemoRelayCoverage,
}

impl Connection {
    async fn next_event(&mut self) -> Result<MarketEvent, &'static str> {
        loop {
            let deadline = self.coverage.deadline();
            if Instant::now() >= deadline {
                return Err("demo relay coverage deadline");
            }
            let message = timeout_at(deadline, self.socket.next())
                .await
                .map_err(|_| "demo relay coverage deadline")?;
            if Instant::now() >= deadline {
                return Err("demo relay coverage deadline");
            }
            match message {
                Some(Ok(Message::Text(raw))) if raw.len() <= MAX_FRAME => {
                    let event =
                        serde_json::from_str(&raw).map_err(|_| "invalid demo relay frame")?;
                    self.coverage
                        .accept(&event, Instant::now(), Utc::now().timestamp_millis())?;
                    return Ok(event);
                }
                Some(Ok(Message::Ping(payload))) => {
                    timeout_at(deadline, self.socket.send(Message::Pong(payload)))
                        .await
                        .map_err(|_| "demo relay pong timeout")?
                        .map_err(|_| "demo relay pong failed")?;
                }
                Some(Ok(Message::Pong(_))) => {}
                _ => return Err("demo relay disconnected or invalid frame"),
            }
        }
    }
}

/// Loopback-only consumer. The caller must explicitly choose this type;
/// Spot gateway clients retain their existing network checks. Tokens are
/// never part of URLs, logs or error output.
pub struct BinanceFuturesDemoRelayProvider {
    port: u16,
    token: String,
}

impl BinanceFuturesDemoRelayProvider {
    pub fn new(port: u16, token: String) -> Result<Self, ApexesError> {
        if port == 0
            || !(32..=512).contains(&token.len())
            || !token.bytes().all(|b| b.is_ascii_graphic() && b != b',')
        {
            return Err(failure("invalid demo relay port or bearer credential"));
        }
        Ok(Self { port, token })
    }
}

#[async_trait]
impl MarketDataProvider for BinanceFuturesDemoRelayProvider {
    async fn subscribe(
        &self,
        instruments: &[Instrument],
    ) -> Result<BoxStream<'static, MarketEvent>, ApexesError> {
        let scope = DemoRelayScope::from_instruments(instruments)?;
        let mut request = format!("ws://127.0.0.1:{}{PATH}", self.port)
            .into_client_request()
            .map_err(|_| failure("invalid demo relay request"))?;
        let mut auth = format!("Bearer {}", self.token)
            .parse::<tokio_tungstenite::tungstenite::http::HeaderValue>()
            .map_err(|_| failure("invalid demo relay credential"))?;
        auth.set_sensitive(true);
        request.headers_mut().insert("authorization", auth);
        request
            .headers_mut()
            .insert(NETWORK_HEADER, NETWORK.parse().expect("static network"));
        request
            .headers_mut()
            .insert(PRODUCT_HEADER, PRODUCT.parse().expect("static product"));
        request.headers_mut().insert(
            SCOPE_HEADER,
            scope.header().parse().expect("validated scope"),
        );
        let config = WebSocketConfig::default()
            .max_message_size(Some(MAX_FRAME))
            .max_frame_size(Some(MAX_FRAME));
        let (socket, response) = tokio::time::timeout(
            CONNECT_TIMEOUT,
            connect_async_with_config(request, Some(config), false),
        )
        .await
        .map_err(|_| failure("demo relay handshake timed out"))?
        .map_err(|_| failure("demo relay handshake refused"))?;
        if !scope.matches_headers(response.headers()) {
            return Err(failure("demo relay product/network/scope mismatch"));
        }
        let connection = Connection {
            socket,
            coverage: DemoRelayCoverage::new(&scope, Instant::now()),
        };
        Ok(stream::unfold(connection, |mut conn| async move {
            match conn.next_event().await {
                Ok(event) => Some((event, conn)),
                Err(reason) => {
                    tracing::warn!(reason, "demo relay observation boundary ended");
                    None
                }
            }
        })
        .fuse()
        .boxed())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use apexes_core::{AssetClass, MarkPriceUpdate, MarketType, Side, Tick, TradeEvent};
    use chrono::DateTime;
    use rust_decimal_macros::dec;
    use tokio_tungstenite::tungstenite::http::HeaderValue;

    fn instrument(symbol: &str) -> Instrument {
        Instrument::new(
            symbol,
            MarketType::Crypto,
            Venue::Binance,
            AssetClass::Perpetual,
            None,
            Some("USDT".to_owned()),
            dec!(0.1),
            dec!(0.001),
            Decimal::ONE,
        )
        .unwrap()
    }

    fn scope() -> DemoRelayScope {
        DemoRelayScope::from_instruments(&[instrument("ETHUSDT"), instrument("BTCUSDT")]).unwrap()
    }

    const WALL: i64 = 1_800_000_000_000;

    fn observations(symbol: &str) -> [MarketEvent; 3] {
        let timestamp = DateTime::from_timestamp_millis(WALL).unwrap();
        [
            MarketEvent::Trade(TradeEvent {
                symbol: symbol.into(),
                venue: Venue::Binance,
                timestamp,
                price: dec!(10),
                quantity: dec!(1),
                side: Some(Side::Buy),
                trade_id: Some("agg:1".into()),
            }),
            MarketEvent::Tick(Tick {
                symbol: symbol.into(),
                venue: Venue::Binance,
                timestamp,
                bid_price: dec!(10),
                ask_price: dec!(11),
                bid_size: dec!(1),
                ask_size: dec!(1),
            }),
            MarketEvent::MarkPrice(MarkPriceUpdate {
                symbol: symbol.into(),
                venue: Venue::Binance,
                timestamp,
                mark_price: dec!(10),

                funding: None,
            }),
        ]
    }

    #[test]
    fn canonical_scope_rejects_spot_duplicates_and_wrong_quote() {
        assert_eq!(scope().header(), "BTCUSDT,ETHUSDT");
        let good = instrument("BTCUSDT");
        assert!(DemoRelayScope::from_instruments(&[good.clone(), good.clone()]).is_err());
        let mut bad = good.clone();
        bad.asset_class = AssetClass::Spot;
        assert!(DemoRelayScope::from_instruments(&[bad]).is_err());
        let mut bad = good;
        bad.quote_currency = Some("USDC".into());
        assert!(DemoRelayScope::from_instruments(&[bad]).is_err());
    }

    #[test]
    fn exact_handshake_requires_all_unique_fields() {
        let scope = scope();
        let mut headers = HeaderMap::new();
        headers.insert(NETWORK_HEADER, HeaderValue::from_static(NETWORK));
        headers.insert(PRODUCT_HEADER, HeaderValue::from_static(PRODUCT));
        headers.insert(SCOPE_HEADER, HeaderValue::from_static("BTCUSDT,ETHUSDT"));
        assert!(scope.matches_headers(&headers));
        headers.append(NETWORK_HEADER, HeaderValue::from_static("testnet"));
        assert!(!scope.matches_headers(&headers));
        headers.remove(NETWORK_HEADER);
        assert!(!scope.matches_headers(&headers));
        headers.insert(NETWORK_HEADER, HeaderValue::from_static(NETWORK));
        headers.insert(SCOPE_HEADER, HeaderValue::from_static("BTCUSDT"));
        assert!(!scope.matches_headers(&headers));
    }

    #[test]
    fn readiness_requires_each_feed_for_each_symbol() {
        let now = Instant::now();
        let mut coverage = DemoRelayCoverage::new(&scope(), now);
        for event in observations("BTCUSDT") {
            coverage.accept(&event, now, WALL).unwrap();
        }
        assert!(!coverage.ready(now));
        for event in observations("ETHUSDT") {
            coverage.accept(&event, now, WALL).unwrap();
        }
        assert!(coverage.ready(now));
        assert!(!coverage.ready(now + Duration::from_secs(30)));
    }

    #[test]
    fn healthy_mark_does_not_mask_stale_quote() {
        let now = Instant::now();
        let mut coverage = DemoRelayCoverage::new(&scope(), now);
        for symbol in ["BTCUSDT", "ETHUSDT"] {
            for event in observations(symbol) {
                coverage.accept(&event, now, WALL).unwrap();
            }
        }
        let mark = &observations("BTCUSDT")[2];
        coverage
            .accept(mark, now + Duration::from_secs(20), WALL)
            .unwrap();
        assert!(
            coverage
                .accept(mark, now + Duration::from_secs(30), WALL)
                .is_err()
        );
    }

    #[test]
    fn reject_wrong_symbol_stale_data_and_duplicate_aggregate_id() {
        let now = Instant::now();
        let mut coverage = DemoRelayCoverage::new(&scope(), now);
        assert!(
            coverage
                .accept(&observations("SOLUSDT")[0], now, WALL)
                .is_err()
        );
        let trade = &observations("BTCUSDT")[0];
        assert!(coverage.accept(trade, now, WALL + 30_001).is_err());
        assert!(coverage.accept(trade, now, WALL - 2_001).is_err());
        coverage.accept(trade, now, WALL).unwrap();
        assert!(coverage.accept(trade, now, WALL).is_err());
    }

    #[test]
    fn consumer_requires_nonzero_loopback_port_and_token() {
        assert!(BinanceFuturesDemoRelayProvider::new(0, "a".repeat(32)).is_err());
        assert!(BinanceFuturesDemoRelayProvider::new(9700, "short".into()).is_err());
        assert!(BinanceFuturesDemoRelayProvider::new(9700, "a".repeat(32)).is_ok());
    }
}

#[cfg(test)]
#[path = "futures_demo/relay_fixture.rs"]
mod relay_fixture;
