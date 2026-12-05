//! Explicit opt-in Alpaca v2 IEX trade stream (1.4.1).
//! The core venue is the configured listing/routing identity, not the
//! execution exchange. Only source exchange V (IEX) is admitted.
//! No continuity across a disconnect, correction or cancellation is implied.

use apexes_core::{
    ApexesError, AssetClass, Instrument, MarketDataProvider, MarketEvent, MarketType, TradeEvent,
    Venue,
};
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use futures::{
    SinkExt, StreamExt,
    stream::{self, BoxStream},
};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use serde_json::{json, value::RawValue};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
    time::Duration,
};
use tokio::{
    net::TcpStream,
    sync::{OwnedSemaphorePermit, Semaphore},
    time::{Instant, sleep, timeout},
};
use tokio_tungstenite::{
    MaybeTlsStream, WebSocketStream, connect_async_with_config,
    tungstenite::{Message, protocol::WebSocketConfig},
};

pub mod observation;
mod startup;
pub use startup::{StartupAttempt, StartupPhase, StartupTrace};

const ENDPOINT: &str = "wss://stream.data.alpaca.markets/v2/iex";
const MAX_SYMBOLS: usize = 30;
const MAX_MESSAGE: usize = 256 * 1024;
const MAX_BATCH: usize = 1024;
const MAX_CREDENTIAL: usize = 256;
const HANDSHAKE: Duration = Duration::from_secs(8);
const IDLE: Duration = Duration::from_secs(180);
const RETRY_DELAYS: [u64; 2] = [2, 4];
type Socket = WebSocketStream<MaybeTlsStream<TcpStream>>;
type Scope = BTreeMap<String, Venue>;
pub type TradeStream = BoxStream<'static, Result<TradeEvent, FeedFailure>>;
pub type TradeBatchStream = BoxStream<'static, Result<TradeBatch, FeedFailure>>;

/// One completely validated nonempty WebSocket text-message batch.
/// Its ordinal is local to this subscription, not an exchange sequence.
#[derive(Debug, Clone, PartialEq)]
pub struct TradeBatch {
    ordinal: u64,
    trades: Vec<TradeEvent>,
}

impl TradeBatch {
    pub fn ordinal(&self) -> u64 {
        self.ordinal
    }

    pub fn trades(&self) -> &[TradeEvent] {
        &self.trades
    }

    pub fn into_trades(self) -> Vec<TradeEvent> {
        self.trades
    }
}

fn flatten_batches(batches: TradeBatchStream) -> TradeStream {
    batches
        .flat_map(|batch| {
            // Preserve the admitted batch's order and every duplicate ID.
            // No subsequent message is polled while these rows are pending.
            let (trades, error) = match batch {
                Ok(batch) => (batch.into_trades(), None),
                Err(error) => (Vec::new(), Some(error)),
            };
            stream::iter(trades.into_iter().map(Ok).chain(error.into_iter().map(Err)))
        })
        .fuse()
        .boxed()
}

/// Fixed nonsecret failure classes. Neither remote error text nor
/// credential-bearing messages are included in the error or logs.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum FeedFailure {
    Scope,
    Credential,
    Busy,
    Transport,
    Timeout,
    Protocol,
    Authentication,
    Entitlement,
    Limit,
    SlowClient,
    Correction,
    Disconnected,
}

impl FeedFailure {
    fn retryable_startup(self) -> bool {
        matches!(self, Self::Transport | Self::Timeout | Self::Disconnected)
    }

    fn core(self) -> ApexesError {
        ApexesError::ConnectionFailed {
            reason: format!("Alpaca IEX: {self:?}"),
            source_detail: None,
        }
    }
}

fn credential(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= MAX_CREDENTIAL
        && value.bytes().all(|b| b.is_ascii_graphic())
}

/// Holds explicit operator-provided keys in memory. Not Debug or serializable.
/// The production endpoint is fixed; callers cannot redirect credentials.
/// One active connection per provider, including concurrent clones.
#[derive(Clone)]
pub struct AlpacaIexProvider {
    key: Arc<str>,
    secret: Arc<str>,
    gate: Arc<Semaphore>,
}

impl AlpacaIexProvider {
    pub fn new(key: &str, secret: &str) -> Result<Self, FeedFailure> {
        if !credential(key) || !credential(secret) {
            return Err(FeedFailure::Credential);
        }
        Ok(Self {
            key: Arc::from(key),
            secret: Arc::from(secret),
            gate: Arc::new(Semaphore::new(1)),
        })
    }

    /// Explicit fallible stream: after admission the first terminal failure
    /// is returned once, then EOF. A new subscription is a new observation
    /// epoch; the caller must reconcile any gap before trusting continuity.
    pub async fn subscribe_trades(
        &self,
        instruments: &[Instrument],
    ) -> Result<TradeStream, FeedFailure> {
        self.subscribe_trades_with_startup_trace(instruments)
            .await
            .0
    }

    /// Observe the bounded startup attempt history, including failed admission.
    /// No credentials, symbols, raw response text, or endpoint are retained.
    /// Cancelling this future yields no completed trace. The existing retry
    /// policy and terminal stream behavior are unchanged.
    pub async fn subscribe_trades_with_startup_trace(
        &self,
        instruments: &[Instrument],
    ) -> (Result<TradeStream, FeedFailure>, StartupTrace) {
        let (result, trace) = self
            .subscribe_trade_batches_with_startup_trace(instruments)
            .await;
        (result.map(flatten_batches), trace)
    }

    /// Subscribe to intact validated message batches. Pull-driven, no
    /// background read task, implicit reconnect or source deduplication.
    /// A terminal error is emitted once; the socket and permit are
    /// released before that error is returned.
    pub async fn subscribe_trade_batches(
        &self,
        instruments: &[Instrument],
    ) -> Result<TradeBatchStream, FeedFailure> {
        self.subscribe_trade_batches_with_startup_trace(instruments)
            .await
            .0
    }

    /// Same bounded admission as the individual-trade interface.
    pub async fn subscribe_trade_batches_with_startup_trace(
        &self,
        instruments: &[Instrument],
    ) -> (Result<TradeBatchStream, FeedFailure>, StartupTrace) {
        self.subscribe_batches_at_with_trace(instruments, ENDPOINT)
            .await
    }

    #[cfg(test)]
    async fn subscribe_at(
        &self,
        instruments: &[Instrument],
        endpoint: &str,
    ) -> Result<TradeStream, FeedFailure> {
        self.subscribe_at_with_trace(instruments, endpoint).await.0
    }

    #[cfg(test)]
    async fn subscribe_at_with_trace(
        &self,
        instruments: &[Instrument],
        endpoint: &str,
    ) -> (Result<TradeStream, FeedFailure>, StartupTrace) {
        let (result, trace) = self
            .subscribe_batches_at_with_trace(instruments, endpoint)
            .await;
        (result.map(flatten_batches), trace)
    }

    async fn subscribe_batches_at_with_trace(
        &self,
        instruments: &[Instrument],
        endpoint: &str,
    ) -> (Result<TradeBatchStream, FeedFailure>, StartupTrace) {
        let started = Instant::now();
        let mut trace = StartupTrace::new();
        let result = self
            .subscribe_inner(instruments, endpoint, started, &mut trace)
            .await;
        trace.finish(started.elapsed(), result.as_ref().err().copied());
        (result, trace)
    }

    async fn subscribe_inner(
        &self,
        instruments: &[Instrument],
        endpoint: &str,
        started: Instant,
        trace: &mut StartupTrace,
    ) -> Result<TradeBatchStream, FeedFailure> {
        let scope = scope(instruments)?;
        let permit = self
            .gate
            .clone()
            .try_acquire_owned()
            .map_err(|_| FeedFailure::Busy)?;
        let mut retries = RETRY_DELAYS.into_iter();
        let socket = loop {
            let attempt_started = started.elapsed();
            let mut phase = StartupPhase::Connect;
            let outcome = match timeout(HANDSHAKE, self.connect(endpoint, &scope, &mut phase)).await
            {
                Ok(result) => result,
                Err(_) => Err(FeedFailure::Timeout),
            };
            let attempt_ended = started.elapsed();
            match outcome {
                Ok(socket) => {
                    trace.record(phase, attempt_started, attempt_ended, None, None);
                    break socket;
                }
                Err(error) => {
                    let delay = if error.retryable_startup() {
                        retries.next()
                    } else {
                        None
                    };
                    trace.record(phase, attempt_started, attempt_ended, Some(error), delay);
                    let Some(delay) = delay else {
                        return Err(error);
                    };
                    sleep(Duration::from_secs(delay)).await;
                }
            }
        };
        let state = Session {
            socket,
            scope,
            _permit: permit,
            ordinal: 0,
        };
        Ok(stream::unfold(Some(state), |state| async move {
            let mut state = state?;
            match state.next_batch().await {
                Ok(batch) => Some((Ok(batch), Some(state))),
                Err(error) => {
                    // No need to poll EOF to release the sole connection.
                    drop(state);
                    Some((Err(error), None))
                }
            }
        })
        .fuse()
        .boxed())
    }

    async fn connect(
        &self,
        endpoint: &str,
        scope: &Scope,
        phase: &mut StartupPhase,
    ) -> Result<Socket, FeedFailure> {
        let config = WebSocketConfig::default()
            .max_message_size(Some(MAX_MESSAGE))
            .max_frame_size(Some(MAX_MESSAGE));
        let (mut socket, _) = connect_async_with_config(endpoint, Some(config), false)
            .await
            .map_err(classify_socket)?;
        *phase = StartupPhase::Greeting;
        success(&read_frame(&mut socket).await?, "connected")?;
        *phase = StartupPhase::Authentication;
        send(
            &mut socket,
            json!({"action":"auth","key":self.key.as_ref(),"secret":self.secret.as_ref()}),
        )
        .await?;
        success(&read_frame(&mut socket).await?, "authenticated")?;
        *phase = StartupPhase::Subscription;
        send(
            &mut socket,
            json!({"action":"subscribe","trades":scope.keys().collect::<Vec<_>>()}),
        )
        .await?;
        subscription(&read_frame(&mut socket).await?, scope)?;
        Ok(socket)
    }
}

#[async_trait]
impl MarketDataProvider for AlpacaIexProvider {
    async fn subscribe(
        &self,
        instruments: &[Instrument],
    ) -> Result<BoxStream<'static, MarketEvent>, ApexesError> {
        let stream = self
            .subscribe_trades(instruments)
            .await
            .map_err(FeedFailure::core)?;
        // The old infallible interface has no gap/correction marker. Never
        // silently reconnect or continue on it after a terminal failure.
        Ok(stream
            .filter_map(|value| async move {
                match value {
                    Ok(trade) => Some(MarketEvent::Trade(trade)),
                    Err(error) => {
                        tracing::warn!(?error, "Alpaca IEX observation epoch ended");
                        None
                    }
                }
            })
            .boxed())
    }
}

fn scope(instruments: &[Instrument]) -> Result<Scope, FeedFailure> {
    if instruments.is_empty() || instruments.len() > MAX_SYMBOLS {
        return Err(FeedFailure::Scope);
    }
    let mut scope = Scope::new();
    for item in instruments {
        if item.market_type != MarketType::UsEquity
            || item.asset_class != AssetClass::Equity
            || !matches!(item.venue, Venue::Nasdaq | Venue::Nyse)
            || item.quote_currency.as_deref() != Some("USD")
            || item.multiplier != Decimal::ONE
            || item.tick_size <= Decimal::ZERO
            || item.lot_size <= Decimal::ZERO
            || item.symbol.is_empty()
            || item.symbol.len() > 12
            || !item
                .symbol
                .bytes()
                .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit())
            || !item.symbol.as_bytes()[0].is_ascii_uppercase()
            || scope.insert(item.symbol.clone(), item.venue).is_some()
        {
            return Err(FeedFailure::Scope);
        }
    }
    Ok(scope)
}

fn classify_socket(error: tokio_tungstenite::tungstenite::Error) -> FeedFailure {
    use tokio_tungstenite::tungstenite::Error;
    match error {
        Error::Io(_) | Error::ConnectionClosed | Error::AlreadyClosed => FeedFailure::Transport,
        Error::Http(response) => match response.status().as_u16() {
            401 | 403 => FeedFailure::Authentication,
            429 => FeedFailure::Limit,
            500..=599 => FeedFailure::Transport,
            _ => FeedFailure::Protocol,
        },
        _ => FeedFailure::Protocol,
    }
}

async fn send(socket: &mut Socket, message: serde_json::Value) -> Result<(), FeedFailure> {
    socket
        .send(Message::Text(message.to_string().into()))
        .await
        .map_err(classify_socket)
}

async fn read_frame(socket: &mut Socket) -> Result<String, FeedFailure> {
    loop {
        match socket.next().await {
            Some(Ok(Message::Text(text))) if text.len() <= MAX_MESSAGE => {
                return Ok(text.to_string());
            }
            Some(Ok(Message::Ping(_))) => socket.flush().await.map_err(classify_socket)?,
            Some(Ok(Message::Pong(_))) => {}
            Some(Ok(Message::Close(_))) | None => return Err(FeedFailure::Disconnected),
            Some(Err(error)) => return Err(classify_socket(error)),
            _ => return Err(FeedFailure::Protocol),
        }
    }
}

// Deserialize the price's original JSON token directly; do not buffer
// the trade through serde's internally tagged enum or a binary float.
#[derive(Deserialize)]
struct TradeWire {
    #[serde(rename = "S")]
    symbol: String,
    i: u64,
    x: String,
    p: Box<RawValue>,
    s: u64,
    t: String,
    z: String,
    c: Vec<String>,
}

#[derive(Deserialize)]
#[serde(tag = "T")]
enum Control {
    #[serde(rename = "success")]
    Success { msg: String },
    #[serde(rename = "error")]
    Error { code: u16 },
    #[serde(rename = "subscription")]
    Subscription {
        trades: Vec<String>,
        quotes: Vec<String>,
        bars: Vec<String>,
        #[serde(rename = "updatedBars", default)]
        updated_bars: Vec<String>,
        #[serde(rename = "dailyBars", default)]
        daily_bars: Vec<String>,
        #[serde(default)]
        statuses: Vec<String>,
        #[serde(default)]
        lulds: Vec<String>,
        corrections: Vec<String>,
        #[serde(rename = "cancelErrors")]
        cancel_errors: Vec<String>,
    },
    #[serde(rename = "c")]
    Correction,
    #[serde(rename = "x")]
    Cancel,
}

enum Wire {
    Control(Control),
    Trade(TradeWire),
}

#[derive(Deserialize)]
struct Tag {
    #[serde(rename = "T")]
    kind: String,
}

fn decode(raw: &str) -> Result<Vec<Wire>, FeedFailure> {
    if raw.is_empty() || raw.len() > MAX_MESSAGE {
        return Err(FeedFailure::Protocol);
    }
    let batch: Vec<&RawValue> = serde_json::from_str(raw).map_err(|_| FeedFailure::Protocol)?;
    if batch.is_empty() || batch.len() > MAX_BATCH {
        return Err(FeedFailure::Protocol);
    }
    batch
        .into_iter()
        .map(|raw| {
            let tag: Tag = serde_json::from_str(raw.get()).map_err(|_| FeedFailure::Protocol)?;
            if tag.kind == "t" {
                serde_json::from_str(raw.get())
                    .map(Wire::Trade)
                    .map_err(|_| FeedFailure::Protocol)
            } else {
                serde_json::from_str(raw.get())
                    .map(Wire::Control)
                    .map_err(|_| FeedFailure::Protocol)
            }
        })
        .collect()
}

fn remote(code: u16) -> FeedFailure {
    match code {
        401..=404 => FeedFailure::Authentication,
        405 | 406 | 429 => FeedFailure::Limit,
        407 => FeedFailure::SlowClient,
        409 => FeedFailure::Entitlement,
        500 => FeedFailure::Transport,
        _ => FeedFailure::Protocol,
    }
}

fn single(raw: &str) -> Result<Control, FeedFailure> {
    let mut batch = decode(raw)?;
    if batch.len() != 1 {
        return Err(FeedFailure::Protocol);
    }
    match batch.pop().ok_or(FeedFailure::Protocol)? {
        Wire::Control(Control::Error { code }) => Err(remote(code)),
        Wire::Control(item) => Ok(item),
        Wire::Trade(_) => Err(FeedFailure::Protocol),
    }
}

fn success(raw: &str, expected: &str) -> Result<(), FeedFailure> {
    match single(raw)? {
        Control::Success { msg } if msg == expected => Ok(()),
        _ => Err(FeedFailure::Protocol),
    }
}

fn subscription(raw: &str, scope: &Scope) -> Result<(), FeedFailure> {
    let Control::Subscription {
        trades,
        quotes,
        bars,
        updated_bars,
        daily_bars,
        statuses,
        lulds,
        corrections,
        cancel_errors,
    } = single(raw)?
    else {
        return Err(FeedFailure::Protocol);
    };
    let expected: BTreeSet<_> = scope.keys().collect();
    let matches = |values: &[String]| {
        values.len() == expected.len() && values.iter().collect::<BTreeSet<_>>() == expected
    };
    if !matches(&trades)
        || !matches(&corrections)
        || !matches(&cancel_errors)
        || [
            &quotes,
            &bars,
            &updated_bars,
            &daily_bars,
            &statuses,
            &lulds,
        ]
        .iter()
        .any(|v| !v.is_empty())
    {
        return Err(FeedFailure::Protocol);
    }
    Ok(())
}

fn normalize(item: Wire, scope: &Scope) -> Result<TradeEvent, FeedFailure> {
    let Wire::Trade(TradeWire {
        symbol,
        i,
        x,
        p,
        s,
        t,
        z,
        c,
    }) = item
    else {
        return Err(match item {
            Wire::Control(Control::Correction | Control::Cancel) => FeedFailure::Correction,
            Wire::Control(Control::Error { code }) => remote(code),
            _ => FeedFailure::Protocol,
        });
    };
    let venue = *scope.get(&symbol).ok_or(FeedFailure::Scope)?;
    let tape = if venue == Venue::Nasdaq { "C" } else { "A" };
    if x != "V"
        || z != tape
        || s == 0
        || c.len() > 32
        || c.iter()
            .any(|v| v.is_empty() || v.len() > 8 || !v.is_ascii())
        || !(20..=30).contains(&t.len())
        || !t.is_ascii()
        || !t.ends_with('Z')
        || t.as_bytes()[10] != b'T'
        || (t.len() > 20
            && (t.as_bytes()[19] != b'.'
                || !t.as_bytes()[20..t.len() - 1].iter().all(u8::is_ascii_digit)))
    {
        return Err(FeedFailure::Protocol);
    }
    let timestamp = DateTime::parse_from_rfc3339(&t)
        .map_err(|_| FeedFailure::Protocol)?
        .with_timezone(&Utc);
    let raw = p.get();
    if raw.len() > 40 || !raw.bytes().all(|b| b.is_ascii_digit() || b == b'.') {
        return Err(FeedFailure::Protocol);
    }
    let price = Decimal::from_str_exact(raw).map_err(|_| FeedFailure::Protocol)?;
    if price <= Decimal::ZERO
        || timestamp.timestamp() <= 0
        || timestamp.timestamp_subsec_nanos() >= 1_000_000_000
    {
        return Err(FeedFailure::Protocol);
    }
    Ok(TradeEvent {
        symbol,
        venue,
        price,
        quantity: Decimal::from(s),
        side: None,
        trade_id: Some(format!("V:{i}")),
        timestamp,
    })
}

struct Session {
    socket: Socket,
    scope: Scope,
    _permit: OwnedSemaphorePermit,
    ordinal: u64,
}

impl Session {
    async fn next_batch(&mut self) -> Result<TradeBatch, FeedFailure> {
        let raw = timeout(IDLE, read_frame(&mut self.socket))
            .await
            .map_err(|_| FeedFailure::Timeout)??;
        self.admit_batch(&raw)
    }

    fn admit_batch(&mut self, raw: &str) -> Result<TradeBatch, FeedFailure> {
        // Validate the entire message before advancing the local ordinal or
        // exposing any row. No sorting, deduplication or background queue.
        let trades = decode(raw)?
            .into_iter()
            .map(|item| normalize(item, &self.scope))
            .collect::<Result<Vec<_>, _>>()?;
        let ordinal = self.ordinal.checked_add(1).ok_or(FeedFailure::Protocol)?;
        self.ordinal = ordinal;
        Ok(TradeBatch { ordinal, trades })
    }
}

#[cfg(test)]
mod tests;
