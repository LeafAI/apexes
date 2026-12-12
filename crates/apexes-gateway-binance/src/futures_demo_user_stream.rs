//! Authenticated USD-M demo account observation. This is intentionally a
//! separate private-stream boundary, not the Spot user stream and not an
//! order executor. Gaps terminate; callers must reconcile before restarting.

use std::time::Duration;

use apexes_core::{MarginMode, OrderStatus, OrderType, Side, UsdmEnvironment};
use chrono::Utc;
use futures::{SinkExt, StreamExt};
use reqwest::{Method, header::HeaderValue};
use rust_decimal::Decimal;
use serde::Deserialize;
use sha2::{Digest, Sha256};
use tokio::net::TcpStream;
use tokio::time::{Instant, timeout, timeout_at};
use tokio_tungstenite::{
    MaybeTlsStream, WebSocketStream, connect_async_with_config,
    tungstenite::{Message, protocol::WebSocketConfig},
};
use uuid::Uuid;

use crate::futures_demo_account::DemoFlatInventory;

const MAX_FRAME: usize = 64 * 1024;
const MAX_KEY_BODY: usize = 1024;
const REQUEST_TIMEOUT: Duration = Duration::from_secs(5);
const SOCKET_TIMEOUT: Duration = Duration::from_secs(15);
const HEARTBEAT_TIMEOUT: Duration = Duration::from_secs(300);
const KEEPALIVE: Duration = Duration::from_secs(20 * 60);
const LEASE_LIMIT: Duration = Duration::from_secs(50 * 60);
const CONNECTION_LIMIT: Duration = Duration::from_secs(23 * 3600);

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum DemoUserStreamError {
    #[error("invalid dedicated demo user stream credentials or scope")]
    Scope,
    #[error("demo listen-key operation failed")]
    ListenKey,
    #[error("demo listen-key operation was refused (HTTP {0})")]
    Http(u16),
    #[error("demo listen-key identity changed")]
    KeyChanged,
    #[error("demo private websocket connection failed")]
    Connect,
    #[error("demo private websocket disconnected")]
    Disconnected,
    #[error("demo private stream heartbeat or lease deadline expired")]
    Deadline,
    #[error("demo private observation malformed")]
    Frame,
    #[error("demo account observation outside qualified scope")]
    Foreign,
    #[error("demo account change requires full reconciliation")]
    Reconcile,
    #[error("demo private observation stale or regressing")]
    Ordering,
    #[error("demo private observation boundary already ended")]
    Ended,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DemoUserScope {
    environment: UsdmEnvironment,
    symbol: String,
    margin_mode: MarginMode,
    fingerprint: String,
}

impl DemoUserScope {
    pub fn new(
        api_key: &str,
        symbol: &str,
        margin_mode: MarginMode,
    ) -> Result<Self, DemoUserStreamError> {
        Self::new_for_environment(UsdmEnvironment::Demo, api_key, symbol, margin_mode)
    }

    pub fn new_for_environment(
        environment: UsdmEnvironment,
        api_key: &str,
        symbol: &str,
        margin_mode: MarginMode,
    ) -> Result<Self, DemoUserStreamError> {
        if !(16..=128).contains(&api_key.len())
            || !api_key.bytes().all(|b| b.is_ascii_alphanumeric())
            || !symbol.strip_suffix("USDT").is_some_and(|base| {
                (1..=14).contains(&base.len())
                    && base
                        .bytes()
                        .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit())
            })
        {
            return Err(DemoUserStreamError::Scope);
        }
        Ok(Self {
            environment,
            symbol: symbol.into(),
            margin_mode,
            fingerprint: hex::encode(Sha256::digest(
                environment.credential_digest_input(api_key).as_bytes(),
            )),
        })
    }

    pub fn environment(&self) -> UsdmEnvironment {
        self.environment
    }

    pub fn matches_inventory(&self, inventory: &DemoFlatInventory) -> bool {
        self.matches_identity(
            &inventory.symbol,
            inventory.margin_mode,
            &inventory.credential_fingerprint,
        )
    }

    pub(crate) fn matches_identity(
        &self,
        symbol: &str,
        margin_mode: MarginMode,
        fingerprint: &str,
    ) -> bool {
        self.symbol == symbol && self.margin_mode == margin_mode && self.fingerprint == fingerprint
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DemoBalanceDelta {
    pub wallet_usdt: Decimal,
    pub cross_wallet_usdt: Decimal,
    /// Exchange reported balance change excluding PnL and commission.
    pub balance_change: Decimal,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DemoPositionDelta {
    pub symbol: String,
    pub quantity: Decimal,
    pub entry_price: Decimal,
    pub break_even_price: Decimal,
    pub realized_pnl: Decimal,
    pub unrealized_pnl: Decimal,
    pub isolated_wallet: Decimal,
    pub margin_mode: MarginMode,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DemoAccountReason {
    Order,
    Funding,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DemoAccountDelta {
    pub reason: DemoAccountReason,
    /// Absent means unchanged/unspecified, never zero balance.
    pub balance: Option<DemoBalanceDelta>,
    /// Absent means unchanged/unspecified, never flat.
    pub position: Option<DemoPositionDelta>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DemoFillObservation {
    pub trade_id: i64,
    pub quantity: Decimal,
    pub price: Decimal,
    pub fee: Decimal,
    pub fee_asset: String,
    pub realized_pnl: Decimal,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DemoOrderObservation {
    pub symbol: String,
    pub client_id: Uuid,
    pub exchange_id: i64,
    pub side: Side,
    pub order_type: OrderType,
    pub reduce_only: bool,
    pub status: OrderStatus,
    pub original_quantity: Decimal,
    pub limit_price: Option<Decimal>,
    pub cumulative_quantity: Decimal,
    /// Only the full ORDER_TRADE_UPDATE TRADE message carries a fill.
    pub fill: Option<DemoFillObservation>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DemoPrivateEvent {
    Account(DemoAccountDelta),
    Order(DemoOrderObservation),
    /// A notification to refresh, never additional fill evidence.
    TradeHint {
        client_id: Uuid,
        exchange_id: i64,
        trade_id: i64,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DemoPrivateObservation {
    pub event_ms: i64,
    pub transaction_ms: i64,
    pub event: DemoPrivateEvent,
}

#[derive(Deserialize)]
#[serde(tag = "e")]
enum Wire {
    #[serde(rename = "ACCOUNT_UPDATE")]
    Account {
        #[serde(rename = "E")]
        event_ms: i64,
        #[serde(rename = "T")]
        transaction_ms: i64,
        #[serde(rename = "a")]
        account: AccountWire,
    },
    #[serde(rename = "ORDER_TRADE_UPDATE")]
    Order {
        #[serde(rename = "E")]
        event_ms: i64,
        #[serde(rename = "T")]
        transaction_ms: i64,
        #[serde(rename = "o")]
        order: Box<OrderWire>,
    },
    #[serde(rename = "TRADE_LITE")]
    TradeHint {
        #[serde(rename = "E")]
        event_ms: i64,
        #[serde(rename = "T")]
        transaction_ms: i64,
        #[serde(rename = "s")]
        symbol: String,
        #[serde(rename = "c")]
        client_id: String,
        #[serde(rename = "i")]
        exchange_id: i64,
        #[serde(rename = "t")]
        trade_id: i64,
    },
    #[serde(rename = "listenKeyExpired")]
    Expired,
    #[serde(other)]
    Unsupported,
}

#[derive(Deserialize)]
struct AccountWire {
    #[serde(rename = "m")]
    reason: String,
    #[serde(rename = "B", default)]
    balances: Vec<BalanceWire>,
    #[serde(rename = "P", default)]
    positions: Vec<PositionWire>,
}

#[derive(Deserialize)]
struct BalanceWire {
    #[serde(rename = "a")]
    asset: String,
    #[serde(rename = "wb")]
    wallet: String,
    #[serde(rename = "cw")]
    cross_wallet: String,
    #[serde(rename = "bc")]
    change: String,
}

#[derive(Deserialize)]
struct PositionWire {
    #[serde(rename = "s")]
    symbol: String,
    #[serde(rename = "pa")]
    quantity: String,
    #[serde(rename = "ep")]
    entry: String,
    #[serde(rename = "bep")]
    break_even: String,
    #[serde(rename = "cr")]
    realized: String,
    #[serde(rename = "up")]
    unrealized: String,
    #[serde(rename = "iw")]
    isolated: String,
    #[serde(rename = "mt")]
    mode: String,
    #[serde(rename = "ps")]
    side: String,
}

#[derive(Deserialize)]
struct OrderWire {
    #[serde(rename = "s")]
    symbol: String,
    #[serde(rename = "c")]
    client_id: String,
    #[serde(rename = "i")]
    exchange_id: i64,
    #[serde(rename = "S")]
    side: String,
    #[serde(rename = "o")]
    kind: String,
    #[serde(rename = "ot")]
    original_kind: String,
    #[serde(rename = "x")]
    execution: String,
    #[serde(rename = "X")]
    status: String,
    #[serde(rename = "q")]
    quantity: String,
    #[serde(rename = "p")]
    price: String,
    #[serde(rename = "z")]
    cumulative: String,
    #[serde(rename = "l")]
    last_quantity: String,
    #[serde(rename = "L")]
    last_price: String,
    #[serde(rename = "t")]
    trade_id: i64,
    #[serde(rename = "n")]
    fee: Option<String>,
    #[serde(rename = "N")]
    fee_asset: Option<String>,
    #[serde(rename = "rp")]
    realized: String,
    #[serde(rename = "R")]
    reduce_only: bool,
    #[serde(rename = "cp")]
    close_position: bool,
    #[serde(rename = "ps")]
    position_side: String,
}

fn decimal(raw: &str) -> Result<Decimal, DemoUserStreamError> {
    if raw.is_empty()
        || raw.len() > 32
        || !raw
            .strip_prefix('-')
            .unwrap_or(raw)
            .bytes()
            .all(|b| b.is_ascii_digit() || b == b'.')
    {
        return Err(DemoUserStreamError::Frame);
    }
    Decimal::from_str_exact(raw).map_err(|_| DemoUserStreamError::Frame)
}

fn nonnegative(raw: &str) -> Result<Decimal, DemoUserStreamError> {
    let value = decimal(raw)?;
    if value < Decimal::ZERO {
        return Err(DemoUserStreamError::Frame);
    }
    Ok(value)
}

fn client_id(raw: &str) -> Result<Uuid, DemoUserStreamError> {
    let id = Uuid::parse_str(raw).map_err(|_| DemoUserStreamError::Foreign)?;
    if id.is_nil() || id.to_string() != raw {
        return Err(DemoUserStreamError::Foreign);
    }
    Ok(id)
}

fn account_delta(
    scope: &DemoUserScope,
    wire: AccountWire,
) -> Result<DemoAccountDelta, DemoUserStreamError> {
    let reason = match wire.reason.as_str() {
        "ORDER" => DemoAccountReason::Order,
        "FUNDING_FEE" => DemoAccountReason::Funding,
        _ => return Err(DemoUserStreamError::Reconcile),
    };
    if wire.balances.len() > 1
        || wire.positions.len() > 1
        || (wire.balances.is_empty() && wire.positions.is_empty())
    {
        return Err(DemoUserStreamError::Foreign);
    }
    let balance = wire
        .balances
        .into_iter()
        .next()
        .map(|row| {
            if row.asset != "USDT" {
                return Err(DemoUserStreamError::Foreign);
            }
            let wallet = nonnegative(&row.wallet)?;
            let cross = nonnegative(&row.cross_wallet)?;
            if cross > wallet {
                return Err(DemoUserStreamError::Frame);
            }
            Ok(DemoBalanceDelta {
                wallet_usdt: wallet,
                cross_wallet_usdt: cross,
                balance_change: decimal(&row.change)?,
            })
        })
        .transpose()?;
    let position = wire
        .positions
        .into_iter()
        .next()
        .map(|row| {
            let mode = match row.mode.as_str() {
                "isolated" => MarginMode::Isolated,
                "cross" => MarginMode::Cross,
                _ => return Err(DemoUserStreamError::Foreign),
            };
            if row.symbol != scope.symbol || row.side != "BOTH" || mode != scope.margin_mode {
                return Err(DemoUserStreamError::Foreign);
            }
            let quantity = decimal(&row.quantity)?;
            let entry = nonnegative(&row.entry)?;
            let break_even = nonnegative(&row.break_even)?;
            let isolated = nonnegative(&row.isolated)?;
            if (!quantity.is_zero() && (entry.is_zero() || break_even.is_zero()))
                || (mode == MarginMode::Cross && !isolated.is_zero())
            {
                return Err(DemoUserStreamError::Frame);
            }
            Ok(DemoPositionDelta {
                symbol: row.symbol,
                quantity,
                entry_price: entry,
                break_even_price: break_even,
                realized_pnl: decimal(&row.realized)?,
                unrealized_pnl: decimal(&row.unrealized)?,
                isolated_wallet: isolated,
                margin_mode: mode,
            })
        })
        .transpose()?;
    Ok(DemoAccountDelta {
        reason,
        balance,
        position,
    })
}

fn order_delta(
    scope: &DemoUserScope,
    wire: OrderWire,
) -> Result<DemoOrderObservation, DemoUserStreamError> {
    if wire.symbol != scope.symbol
        || wire.position_side != "BOTH"
        || wire.close_position
        || wire.exchange_id <= 0
        || wire.kind != wire.original_kind
    {
        return Err(DemoUserStreamError::Foreign);
    }
    let id = client_id(&wire.client_id)?;
    let side = match wire.side.as_str() {
        "BUY" => Side::Buy,
        "SELL" => Side::Sell,
        _ => return Err(DemoUserStreamError::Frame),
    };
    let quantity = nonnegative(&wire.quantity)?;
    let price = nonnegative(&wire.price)?;
    let (kind, limit) = match wire.kind.as_str() {
        "MARKET" if price.is_zero() => (OrderType::Market, None),
        "LIMIT" if price > Decimal::ZERO => (OrderType::Limit, Some(price)),
        _ => return Err(DemoUserStreamError::Reconcile),
    };
    let cumulative = nonnegative(&wire.cumulative)?;
    let last = nonnegative(&wire.last_quantity)?;
    let last_price = nonnegative(&wire.last_price)?;
    if quantity.is_zero() || cumulative > quantity || last > cumulative {
        return Err(DemoUserStreamError::Frame);
    }
    let status = match wire.status.as_str() {
        "NEW" if cumulative.is_zero() => OrderStatus::New,
        "PARTIALLY_FILLED" if cumulative > Decimal::ZERO && cumulative < quantity => {
            OrderStatus::PartiallyFilled
        }
        "FILLED" if cumulative == quantity => OrderStatus::Filled,
        "CANCELED" | "EXPIRED" | "EXPIRED_IN_MATCH" if cumulative < quantity => {
            OrderStatus::Cancelled
        }
        _ => return Err(DemoUserStreamError::Frame),
    };
    let fill = match wire.execution.as_str() {
        "TRADE" if matches!(status, OrderStatus::PartiallyFilled | OrderStatus::Filled) => {
            if last.is_zero() || last_price.is_zero() || wire.trade_id <= 0 {
                return Err(DemoUserStreamError::Frame);
            }
            let fee = decimal(wire.fee.as_deref().ok_or(DemoUserStreamError::Frame)?)?;
            let fee_asset = wire.fee_asset.ok_or(DemoUserStreamError::Frame)?;
            if fee_asset != "USDT" {
                return Err(DemoUserStreamError::Reconcile);
            }
            Some(DemoFillObservation {
                trade_id: wire.trade_id,
                quantity: last,
                price: last_price,
                fee,
                fee_asset,
                realized_pnl: decimal(&wire.realized)?,
            })
        }
        "NEW" if status == OrderStatus::New && last.is_zero() => None,
        "CANCELED" | "EXPIRED" if status == OrderStatus::Cancelled && last.is_zero() => None,
        _ => return Err(DemoUserStreamError::Reconcile),
    };
    Ok(DemoOrderObservation {
        symbol: wire.symbol,
        client_id: id,
        exchange_id: wire.exchange_id,
        side,
        order_type: kind,
        reduce_only: wire.reduce_only,
        status,
        original_quantity: quantity,
        limit_price: limit,
        cumulative_quantity: cumulative,
        fill,
    })
}

#[derive(Default)]
struct Watermarks([Option<(i64, i64)>; 3]);

impl Watermarks {
    fn parse(
        &mut self,
        scope: &DemoUserScope,
        raw: &str,
        now: i64,
    ) -> Result<DemoPrivateObservation, DemoUserStreamError> {
        if raw.len() > MAX_FRAME {
            return Err(DemoUserStreamError::Frame);
        }
        let wire: Wire = serde_json::from_str(raw).map_err(|_| DemoUserStreamError::Frame)?;
        let (kind, event_ms, transaction_ms, event) = match wire {
            Wire::Account {
                event_ms,
                transaction_ms,
                account,
            } => (
                0,
                event_ms,
                transaction_ms,
                DemoPrivateEvent::Account(account_delta(scope, account)?),
            ),
            Wire::Order {
                event_ms,
                transaction_ms,
                order,
            } => (
                1,
                event_ms,
                transaction_ms,
                DemoPrivateEvent::Order(order_delta(scope, *order)?),
            ),
            Wire::TradeHint {
                event_ms,
                transaction_ms,
                symbol,
                client_id: raw,
                exchange_id,
                trade_id,
            } => {
                if symbol != scope.symbol || exchange_id <= 0 || trade_id <= 0 {
                    return Err(DemoUserStreamError::Foreign);
                }
                (
                    2,
                    event_ms,
                    transaction_ms,
                    DemoPrivateEvent::TradeHint {
                        client_id: client_id(&raw)?,
                        exchange_id,
                        trade_id,
                    },
                )
            }
            Wire::Expired => return Err(DemoUserStreamError::Deadline),
            Wire::Unsupported => return Err(DemoUserStreamError::Reconcile),
        };
        if event_ms <= 0
            || transaction_ms <= 0
            || transaction_ms > event_ms
            || transaction_ms < now.saturating_sub(30_000)
            || event_ms > now.saturating_add(2_000)
            || self.0[kind].is_some_and(|(e, t)| event_ms < e || transaction_ms < t)
        {
            return Err(DemoUserStreamError::Ordering);
        }
        self.0[kind] = Some((event_ms, transaction_ms));
        Ok(DemoPrivateObservation {
            event_ms,
            transaction_ms,
            event,
        })
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct KeyResponse {
    listen_key: String,
}

fn key_response(raw: &[u8]) -> Result<String, DemoUserStreamError> {
    if raw.len() > MAX_KEY_BODY {
        return Err(DemoUserStreamError::ListenKey);
    }
    let key: KeyResponse =
        serde_json::from_slice(raw).map_err(|_| DemoUserStreamError::ListenKey)?;
    if !(16..=256).contains(&key.listen_key.len())
        || !key.listen_key.bytes().all(|b| b.is_ascii_alphanumeric())
    {
        return Err(DemoUserStreamError::ListenKey);
    }
    Ok(key.listen_key)
}

struct KeyClient {
    environment: UsdmEnvironment,
    http: reqwest::Client,
    api_key: HeaderValue,
    #[cfg(test)]
    fixture_rest: Option<String>,
}

impl KeyClient {
    #[cfg(test)]
    fn new(api_key: &str) -> Result<Self, DemoUserStreamError> {
        Self::new_for_environment(UsdmEnvironment::Demo, api_key)
    }

    fn new_for_environment(
        environment: UsdmEnvironment,
        api_key: &str,
    ) -> Result<Self, DemoUserStreamError> {
        let mut header = HeaderValue::from_str(api_key).map_err(|_| DemoUserStreamError::Scope)?;
        header.set_sensitive(true);
        let http = reqwest::Client::builder()
            .https_only(true)
            .no_proxy()
            .retry(reqwest::retry::never())
            .redirect(reqwest::redirect::Policy::none())
            .connect_timeout(REQUEST_TIMEOUT)
            .timeout(REQUEST_TIMEOUT)
            .build()
            .map_err(|_| DemoUserStreamError::ListenKey)?;
        Ok(Self {
            environment,
            http,
            api_key: header,
            #[cfg(test)]
            fixture_rest: None,
        })
    }

    fn endpoint(&self) -> &str {
        #[cfg(test)]
        if let Some(endpoint) = &self.fixture_rest {
            return endpoint;
        }
        self.environment.endpoints().listen_key_url
    }

    async fn key(&self, method: Method) -> Result<String, DemoUserStreamError> {
        let mut response = self
            .http
            .request(method, self.endpoint())
            .header("X-MBX-APIKEY", self.api_key.clone())
            .send()
            .await
            .map_err(|_| DemoUserStreamError::ListenKey)?;
        if response.status() != reqwest::StatusCode::OK {
            return Err(DemoUserStreamError::Http(response.status().as_u16()));
        }
        if response
            .content_length()
            .is_some_and(|n| n > MAX_KEY_BODY as u64)
        {
            return Err(DemoUserStreamError::ListenKey);
        }
        let mut body = Vec::new();
        while let Some(chunk) = response
            .chunk()
            .await
            .map_err(|_| DemoUserStreamError::ListenKey)?
        {
            if chunk.len() > MAX_KEY_BODY - body.len() {
                return Err(DemoUserStreamError::ListenKey);
            }
            body.extend_from_slice(&chunk);
        }
        key_response(&body)
    }
}

#[derive(Debug)]
struct Deadlines {
    heartbeat: Instant,
    keepalive: Instant,
    lease: Instant,
    connection: Instant,
}

impl Deadlines {
    fn new(now: Instant) -> Self {
        Self {
            heartbeat: now + HEARTBEAT_TIMEOUT,
            keepalive: now + KEEPALIVE,
            lease: now + LEASE_LIMIT,
            connection: now + CONNECTION_LIMIT,
        }
    }
    fn hard(&self) -> Instant {
        self.heartbeat.min(self.lease).min(self.connection)
    }
    fn next(&self) -> Instant {
        self.hard().min(self.keepalive)
    }
    fn observe(&mut self, now: Instant) {
        self.heartbeat = now + HEARTBEAT_TIMEOUT;
    }
    fn renewed(&mut self, now: Instant) {
        self.keepalive = now + KEEPALIVE;
        self.lease = now + LEASE_LIMIT;
    }
}

type Socket = WebSocketStream<MaybeTlsStream<TcpStream>>;

/// A pull-driven authenticated observation stream. Poll continuously;
/// holding it idle past a deadline invalidates the boundary. Neither
/// credentials nor listen keys appear in Debug, error values or logs.
/// Dropping closes only the socket, not a potentially shared account key.
pub struct BinanceFuturesDemoUserStream {
    client: KeyClient,
    key: String,
    socket: Option<Socket>,
    scope: DemoUserScope,
    deadlines: Deadlines,
    watermarks: Watermarks,
    ended: bool,
}

impl BinanceFuturesDemoUserStream {
    pub async fn connect(
        api_key: &str,
        symbol: &str,
        margin_mode: MarginMode,
    ) -> Result<Self, DemoUserStreamError> {
        Self::connect_for_environment(UsdmEnvironment::Demo, api_key, symbol, margin_mode).await
    }

    pub async fn connect_for_environment(
        environment: UsdmEnvironment,
        api_key: &str,
        symbol: &str,
        margin_mode: MarginMode,
    ) -> Result<Self, DemoUserStreamError> {
        let scope = DemoUserScope::new_for_environment(environment, api_key, symbol, margin_mode)?;
        let client = KeyClient::new_for_environment(environment, api_key)?;
        Self::connect_inner(scope, client, environment.endpoints().private_ws_url).await
    }

    // The only release-build caller supplies the fixed demo websocket host.
    async fn connect_inner(
        scope: DemoUserScope,
        client: KeyClient,
        websocket: &str,
    ) -> Result<Self, DemoUserStreamError> {
        let created = Instant::now();
        // POST may return an existing account key: no blind retry or DELETE.
        let key = client.key(Method::POST).await?;
        let config = WebSocketConfig::default()
            .max_message_size(Some(MAX_FRAME))
            .max_frame_size(Some(MAX_FRAME));
        let (socket, _) = timeout(
            SOCKET_TIMEOUT,
            connect_async_with_config(format!("{websocket}/{key}"), Some(config), false),
        )
        .await
        .map_err(|_| DemoUserStreamError::Connect)?
        .map_err(|_| DemoUserStreamError::Connect)?;
        Ok(Self {
            client,
            key,
            socket: Some(socket),
            scope,
            deadlines: Deadlines::new(created),
            watermarks: Watermarks::default(),
            ended: false,
        })
    }

    pub fn scope(&self) -> &DemoUserScope {
        &self.scope
    }

    /// Receipt of a transport heartbeat is not a fresh balance snapshot.
    /// The first returned error permanently ends this observation boundary.
    pub async fn next_observation(
        &mut self,
    ) -> Result<DemoPrivateObservation, DemoUserStreamError> {
        if self.ended {
            let _ = self.socket.take();
            return Err(DemoUserStreamError::Ended);
        }
        // Cancellation while receiving or renewing is an uncertain
        // observation boundary. Do not reuse this socket on another poll.
        self.ended = true;
        let result = self.next_inner().await;
        if result.is_ok() {
            self.ended = false;
        } else {
            let _ = self.socket.take();
        }
        result
    }

    async fn next_inner(&mut self) -> Result<DemoPrivateObservation, DemoUserStreamError> {
        loop {
            let now = Instant::now();
            if now >= self.deadlines.hard() {
                return Err(DemoUserStreamError::Deadline);
            }
            if now >= self.deadlines.keepalive {
                let key = timeout_at(self.deadlines.hard(), self.client.key(Method::PUT))
                    .await
                    .map_err(|_| DemoUserStreamError::Deadline)??;
                if key != self.key {
                    return Err(DemoUserStreamError::KeyChanged);
                }
                if Instant::now() >= self.deadlines.hard() {
                    return Err(DemoUserStreamError::Deadline);
                }
                self.deadlines.renewed(Instant::now());
                continue;
            }
            let message = match timeout_at(
                self.deadlines.next(),
                self.socket
                    .as_mut()
                    .ok_or(DemoUserStreamError::Ended)?
                    .next(),
            )
            .await
            {
                Ok(message) => message,
                Err(_) => continue,
            };
            let now = Instant::now();
            if now >= self.deadlines.hard() {
                return Err(DemoUserStreamError::Deadline);
            }
            match message {
                Some(Ok(Message::Text(raw))) => {
                    let event =
                        self.watermarks
                            .parse(&self.scope, &raw, Utc::now().timestamp_millis())?;
                    self.deadlines.observe(now);
                    return Ok(event);
                }
                Some(Ok(Message::Ping(payload))) => {
                    self.deadlines.observe(now);
                    timeout(
                        REQUEST_TIMEOUT,
                        self.socket
                            .as_mut()
                            .ok_or(DemoUserStreamError::Ended)?
                            .send(Message::Pong(payload)),
                    )
                    .await
                    .map_err(|_| DemoUserStreamError::Deadline)?
                    .map_err(|_| DemoUserStreamError::Disconnected)?;
                }
                Some(Ok(Message::Pong(_))) => self.deadlines.observe(now),
                _ => return Err(DemoUserStreamError::Disconnected),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;
    use serde_json::{Value, json};
    use tokio::net::TcpListener;
    use tokio_tungstenite::{accept_async, connect_async};

    const NOW: i64 = 1_800_000_000_000;
    const KEY: &str = "demoApiKeyFixture123456789";
    const CLIENT: &str = "69f70895-4a0e-4506-9c2e-f26b536a1af1";

    fn scope() -> DemoUserScope {
        DemoUserScope::new(KEY, "BTCUSDT", MarginMode::Isolated).unwrap()
    }

    fn account(ms: i64) -> Value {
        json!({"e":"ACCOUNT_UPDATE","E":ms,"T":ms-1,"a":{
            "m":"ORDER",
            "B":[{"a":"USDT","wb":"200.12345678","cw":"150","bc":"-0.01"}],
            "P":[{"s":"BTCUSDT","pa":"-0.001","ep":"60000","bep":"60001",
                "cr":"-0.1","up":"-0.2","iw":"50","mt":"isolated","ps":"BOTH"}]
        }})
    }

    fn order(ms: i64) -> Value {
        json!({"e":"ORDER_TRADE_UPDATE","E":ms,"T":ms-1,"o":{
            "s":"BTCUSDT","c":CLIENT,"i":42,"S":"BUY","o":"MARKET","ot":"MARKET",
            "x":"TRADE","X":"PARTIALLY_FILLED","q":"0.002","p":"0","z":"0.001",
            "l":"0.001","L":"60000","t":13,"n":"0.03","N":"USDT","rp":"-0.5",
            "R":true,"cp":false,"ps":"BOTH"
        }})
    }

    fn parse(value: Value) -> Result<DemoPrivateObservation, DemoUserStreamError> {
        Watermarks::default().parse(&scope(), &value.to_string(), NOW)
    }

    #[test]
    fn signed_position_and_exact_usdt_delta_preserved() {
        let DemoPrivateEvent::Account(delta) = parse(account(NOW)).unwrap().event else {
            panic!("account")
        };
        assert_eq!(delta.reason, DemoAccountReason::Order);
        let balance = delta.balance.unwrap();
        assert_eq!(balance.wallet_usdt, dec!(200.12345678));
        assert_eq!(balance.balance_change, dec!(-0.01));
        let position = delta.position.unwrap();
        assert_eq!(position.quantity, dec!(-0.001));
        assert_eq!(position.realized_pnl, dec!(-0.1));
        assert_eq!(position.isolated_wallet, dec!(50));
    }

    #[test]
    fn funding_only_delta_never_implies_flat_position() {
        let mut value = account(NOW);
        value["a"]["m"] = json!("FUNDING_FEE");
        value["a"].as_object_mut().unwrap().remove("P");
        let DemoPrivateEvent::Account(delta) = parse(value).unwrap().event else {
            panic!("account")
        };
        assert_eq!(delta.reason, DemoAccountReason::Funding);
        assert!(delta.balance.is_some());
        assert!(delta.position.is_none());
    }

    #[test]
    fn foreign_asset_position_mode_and_external_transfer_require_reconciliation() {
        for (field, value) in [("s", "ETHUSDT"), ("ps", "SHORT"), ("mt", "cross")] {
            let mut raw = account(NOW);
            raw["a"]["P"][0][field] = json!(value);
            assert_eq!(parse(raw), Err(DemoUserStreamError::Foreign));
        }
        let mut raw = account(NOW);
        raw["a"]["B"][0]["a"] = json!("BNB");
        assert_eq!(parse(raw), Err(DemoUserStreamError::Foreign));
        let mut raw = account(NOW);
        raw["a"]["m"] = json!("MARGIN_TYPE_CHANGE");
        assert_eq!(parse(raw), Err(DemoUserStreamError::Reconcile));
    }

    #[test]
    fn full_order_trade_preserves_protective_identity_and_actual_fill() {
        let DemoPrivateEvent::Order(update) = parse(order(NOW)).unwrap().event else {
            panic!("order")
        };
        assert_eq!(update.client_id, Uuid::parse_str(CLIENT).unwrap());
        assert!(update.reduce_only);
        assert_eq!(update.status, OrderStatus::PartiallyFilled);
        assert_eq!(update.cumulative_quantity, dec!(0.001));
        let fill = update.fill.unwrap();
        assert_eq!(fill.trade_id, 13);
        assert_eq!(fill.quantity, dec!(0.001));
        assert_eq!(fill.fee, dec!(0.03));
        assert_eq!(fill.realized_pnl, dec!(-0.5));
    }

    #[test]
    fn new_and_cancel_are_not_fills() {
        let mut raw = order(NOW);
        raw["o"]["x"] = json!("NEW");
        raw["o"]["X"] = json!("NEW");
        raw["o"]["z"] = json!("0");
        raw["o"]["l"] = json!("0");
        raw["o"]["L"] = json!("0");
        raw["o"]["t"] = json!(0);
        let DemoPrivateEvent::Order(update) = parse(raw.clone()).unwrap().event else {
            panic!("order")
        };
        assert_eq!(update.status, OrderStatus::New);
        assert!(update.fill.is_none());
        raw["o"]["x"] = json!("CANCELED");
        raw["o"]["X"] = json!("CANCELED");
        raw["o"]["z"] = json!("0.001");
        let DemoPrivateEvent::Order(update) = parse(raw).unwrap().event else {
            panic!("order")
        };
        assert_eq!(update.status, OrderStatus::Cancelled);
        assert_eq!(update.cumulative_quantity, dec!(0.001));
        assert!(update.fill.is_none());
    }

    #[test]
    fn malformed_and_unowned_orders_never_become_fills() {
        for (field, value) in [
            ("c", json!("autoclose-123")),
            ("ps", json!("LONG")),
            ("cp", json!(true)),
            ("z", json!("0.003")),
            ("l", json!("0")),
            ("t", json!(0)),
            ("q", json!("1e-3")),
            ("N", json!("BNB")),
            ("R", json!("true")),
            ("x", json!("CALCULATED")),
        ] {
            let mut raw = order(NOW);
            raw["o"][field] = value;
            assert!(parse(raw).is_err(), "{field}");
        }
        let mut raw = order(NOW);
        raw["o"].as_object_mut().unwrap().remove("R");
        assert_eq!(parse(raw), Err(DemoUserStreamError::Frame));
    }

    #[test]
    fn trade_lite_is_only_a_wakeup_not_fill_evidence() {
        let event = parse(json!({"e":"TRADE_LITE","E":NOW,"T":NOW-1,
            "s":"BTCUSDT","c":CLIENT,"i":42,"t":13}))
        .unwrap()
        .event;
        assert!(matches!(
            event,
            DemoPrivateEvent::TradeHint {
                exchange_id: 42,
                trade_id: 13,
                ..
            }
        ));
    }

    #[test]
    fn independent_ordering_and_freshness_watermarks() {
        let mut watermarks = Watermarks::default();
        assert!(
            watermarks
                .parse(&scope(), &account(NOW).to_string(), NOW)
                .is_ok()
        );
        assert!(
            watermarks
                .parse(&scope(), &order(NOW - 1).to_string(), NOW)
                .is_ok()
        );
        // Binance USD-M legitimately emits NEW and TRADE/FILLED updates with
        // identical E/T timestamps in the same millisecond for fast market fills.
        assert!(
            watermarks
                .parse(&scope(), &order(NOW - 1).to_string(), NOW)
                .is_ok()
        );
        assert_eq!(
            watermarks.parse(&scope(), &order(NOW - 2).to_string(), NOW),
            Err(DemoUserStreamError::Ordering)
        );
        assert_eq!(
            parse(order(NOW - 30_001)),
            Err(DemoUserStreamError::Ordering)
        );
        assert_eq!(
            parse(order(NOW + 2_001)),
            Err(DemoUserStreamError::Ordering)
        );
    }

    #[test]
    fn key_expiry_configuration_and_unknown_events_end_boundary() {
        for kind in [
            "ACCOUNT_CONFIG_UPDATE",
            "MARGIN_CALL",
            "ALGO_UPDATE",
            "UNKNOWN",
        ] {
            assert_eq!(
                parse(json!({"e":kind,"E":NOW})),
                Err(DemoUserStreamError::Reconcile)
            );
        }
        assert_eq!(
            parse(json!({"e":"listenKeyExpired","E":NOW})),
            Err(DemoUserStreamError::Deadline)
        );
    }

    #[test]
    fn key_validation_and_scope_redaction() {
        assert_eq!(
            key_response(br#"{"listenKey":"abc0123456789DEFghi"}"#).unwrap(),
            "abc0123456789DEFghi"
        );
        for raw in [
            br#"{"listenKey":"key/path?secret"}"#.as_slice(),
            br#"{"listenKey":"abc0123456789DEFghi","listenKey":"abc0123456789DEFghi"}"#.as_slice(),
            br#"{"code":-1125}"#.as_slice(),
        ] {
            assert_eq!(key_response(raw), Err(DemoUserStreamError::ListenKey));
        }
        assert!(!format!("{:?}", scope()).contains(KEY));
        assert!(DemoUserScope::new(KEY, "BTCUSD", MarginMode::Cross).is_err());
        assert!(DemoUserScope::new("bad\nkey", "BTCUSDT", MarginMode::Cross).is_err());
    }

    #[test]
    fn heartbeat_and_lease_deadlines_are_independent() {
        let now = Instant::now();
        let mut d = Deadlines::new(now);
        assert_eq!(d.hard(), now + HEARTBEAT_TIMEOUT);
        d.observe(now + Duration::from_secs(240));
        assert_eq!(d.keepalive, now + KEEPALIVE);
        assert_eq!(d.lease, now + LEASE_LIMIT);
        d.renewed(now + KEEPALIVE);
        assert_eq!(d.connection, now + CONNECTION_LIMIT);
        assert_eq!(
            d.heartbeat,
            now + Duration::from_secs(240) + HEARTBEAT_TIMEOUT
        );
    }

    fn local_stream(socket: Socket) -> BinanceFuturesDemoUserStream {
        BinanceFuturesDemoUserStream {
            client: KeyClient::new(KEY).unwrap(),
            key: "fixture-listen-key".into(),
            socket: Some(socket),
            scope: scope(),
            deadlines: Deadlines::new(Instant::now()),
            watermarks: Watermarks::default(),
            ended: false,
        }
    }

    #[tokio::test]
    async fn loopback_ping_order_and_disconnect_are_observed() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (tcp, _) = listener.accept().await.unwrap();
            let mut socket = accept_async(tcp).await.unwrap();
            socket.send(Message::Ping(vec![7, 8].into())).await.unwrap();
            let pong = timeout(Duration::from_secs(2), socket.next())
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            assert_eq!(pong, Message::Pong(vec![7, 8].into()));
            socket
                .send(Message::Text(
                    order(Utc::now().timestamp_millis()).to_string().into(),
                ))
                .await
                .unwrap();
            socket.close(None).await.unwrap();
        });
        let (socket, _) = connect_async(format!("ws://{address}")).await.unwrap();
        let mut stream = local_stream(socket);
        assert!(matches!(
            timeout(Duration::from_secs(3), stream.next_observation())
                .await
                .unwrap()
                .unwrap()
                .event,
            DemoPrivateEvent::Order(_)
        ));
        assert_eq!(
            stream.next_observation().await,
            Err(DemoUserStreamError::Disconnected)
        );
        assert_eq!(
            stream.next_observation().await,
            Err(DemoUserStreamError::Ended)
        );
        assert!(stream.socket.is_none());
        server.await.unwrap();
    }

    #[tokio::test]
    async fn cancelled_poll_cannot_resume_unmarked_boundary() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (tcp, _) = listener.accept().await.unwrap();
            let _socket = accept_async(tcp).await.unwrap();
            futures::future::pending::<()>().await;
        });
        let (socket, _) = connect_async(format!("ws://{address}")).await.unwrap();
        let mut stream = local_stream(socket);
        assert!(
            timeout(Duration::from_millis(30), stream.next_observation())
                .await
                .is_err()
        );
        assert_eq!(
            stream.next_observation().await,
            Err(DemoUserStreamError::Ended)
        );
        assert!(stream.socket.is_none());
        server.abort();
    }
}

#[cfg(test)]
pub(crate) mod fixture;
