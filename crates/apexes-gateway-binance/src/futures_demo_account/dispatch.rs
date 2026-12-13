//! Guarded, single-symbol USD-M demo dispatch. No Spot or mainnet route.
//! The session owns the exclusive writer lease and continuous private
//! stream; ambiguous outcomes retain the durable unresolved marker.

use super::settled::{DemoSettledAccount, DemoSettledProjection, SettledError};
use super::*;
use crate::futures_demo_user_stream::{
    BinanceFuturesDemoUserStream, DemoAccountDelta, DemoAccountReason, DemoPrivateEvent,
    DemoPrivateObservation, DemoUserScope,
};
use apexes_core::{MarkPriceUpdate, Order, OrderId, OrderStatus, OrderType, Side, Venue};
use apexes_oms::store::futures_demo_order_evidence::{
    FuturesDemoDurableFill, FuturesDemoOrderEvidence,
};
use apexes_strategy::{DemoAccountAmounts, DemoAccountObservation, DemoAccountSource, OrderIntent};
use chrono::{DateTime, TimeZone};
use tokio::{
    sync::{mpsc, watch},
    task::JoinHandle,
};
use uuid::Uuid;

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum DemoDispatchError {
    #[error("operator drain prohibits new orders")]
    Draining,
    #[error("working order deadline expired; operator reconciliation or cancellation required")]
    OrderDeadline,
    #[error("cancellation has already been attempted; reconcile without retrying")]
    CancelAttempted,
    #[error("demo strategy decision expired before submission")]
    DecisionDeadline,
    #[error("demo dispatch session ended or has uncertain state")]
    Ended,
    #[error("demo dispatch configuration invalid")]
    Configuration,
    #[error("demo dispatch account observation refused: {0}")]
    Account(DemoAccountError),
    #[error("demo dispatch settled reconciliation refused: {0}")]
    Settled(SettledError),
    #[error("demo dispatch symbol rules refused: {0}")]
    Rules(DemoRuleError),
    #[error("demo dispatch ownership or durable order evidence refused")]
    Durable,
    #[error("demo dispatch requires a continuous private stream")]
    Stream,
    #[error("demo dispatch requires processing queued private observations")]
    Pending,
    #[error("demo dispatch order would violate position or collateral limit")]
    Risk,
    #[error("demo dispatch private observation does not match owned order")]
    Foreign,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DemoDispatchLimits {
    max_order_notional: Decimal,
    max_position_notional: Decimal,
    fee_reserve_rate: Decimal,
}

impl DemoDispatchLimits {
    pub fn new(
        max_order_notional: Decimal,
        max_position_notional: Decimal,
        fee_reserve_rate: Decimal,
    ) -> Result<Self, DemoDispatchError> {
        if max_order_notional <= Decimal::ZERO
            || max_position_notional < max_order_notional
            || max_position_notional > Decimal::from(1000)
            || fee_reserve_rate < Decimal::new(1, 2)
            || fee_reserve_rate > Decimal::new(5, 2)
        {
            return Err(DemoDispatchError::Configuration);
        }
        Ok(Self {
            max_order_notional,
            max_position_notional,
            fee_reserve_rate,
        })
    }
    /// Pin the exact risk limits into the independently selected
    /// configuration digest used when provisioning the owner.
    pub fn configuration_digest(&self, strategy_sha256: &str) -> Result<String, DemoDispatchError> {
        if strategy_sha256.len() != 64
            || !strategy_sha256
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        {
            return Err(DemoDispatchError::Configuration);
        }
        let identity = format!(
            "apexes-futures-dispatch-v1:{strategy_sha256}:{}:{}:{}",
            self.max_order_notional.normalize(),
            self.max_position_notional.normalize(),
            self.fee_reserve_rate.normalize()
        );
        Ok(hex::encode(Sha256::digest(identity.as_bytes())))
    }
}

/// Diagnostic preview errors; none grants permission to create or
/// submit an order. A stale account is not refreshed by this API.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum DemoV7PreviewError {
    #[error("V7 diagnostic requires the BTCUSDT isolated 2x demo scope")]
    Scope,
    #[error("V7 diagnostic account snapshot is absent, stale or not quiet")]
    Account,
    #[error("V7 diagnostic requires zero settled position and no pending order")]
    NonFlat,
    #[error("V7 diagnostic risk or collateral reserve refused")]
    Risk,
    #[error("V7 diagnostic market sizing refused: {0}")]
    Rules(DemoRuleError),
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct DemoV7OpeningPreview {
    pub sizing: crate::futures_demo_rules::DemoMarketSizing,
    pub effective_cap_usdt: Decimal,
    pub margin_estimate_usdt: Decimal,
    pub fee_reserve_usdt: Decimal,
    pub required_usdt: Decimal,
    pub minimum_remaining_usdt: Decimal,
    pub available_after_estimate_usdt: Decimal,
    pub account_requested_at_ms: i64,
    pub account_received_at_ms: i64,
    pub evaluated_at_ms: i64,
    pub live_execution_authorized: bool,
}

fn preview_v7_flat(
    inventory: &DemoFlatInventory,
    projection: &DemoSettledProjection,
    account: &DemoAccountObservation,
    limits: DemoDispatchLimits,
    minimum: Decimal,
    prices: crate::futures_demo_rules::DemoMarketPrices,
    now: DateTime<Utc>,
) -> Result<DemoV7OpeningPreview, DemoV7PreviewError> {
    use DemoV7PreviewError::*;
    if inventory.symbol.trim().is_empty()
        || inventory.leverage != 2
        || inventory.margin_mode != MarginMode::Isolated
        || account.symbol() != inventory.symbol
    {
        return Err(Scope);
    }
    if !account.fresh_at(now)
        || !account.matches_projection(projection.wallet_usdt(), projection.position_quantity())
    {
        return Err(Account);
    }
    let amounts = account.amounts();
    if !amounts.position_quantity.is_zero() || !amounts.isolated_wallet_usdt.is_zero() {
        return Err(NonFlat);
    }
    // A flat account must not claim collateral exceeding wallet balance.
    if amounts.available_usdt > amounts.wallet_usdt || minimum <= Decimal::ZERO {
        return Err(Risk);
    }
    let effective_cap_usdt = Decimal::from(120)
        .min(limits.max_order_notional)
        .min(limits.max_position_notional)
        .min(inventory.exchange_max_notional);
    let sizing = inventory
        .symbol_rules
        .preview_market_target(prices, Decimal::from(65), effective_cap_usdt)
        .map_err(Rules)?;
    let (margin_estimate_usdt, fee_reserve_usdt, required_usdt) = opening_reserve(
        sizing.conservative_notional,
        inventory.leverage,
        limits.fee_reserve_rate,
    )
    .ok_or(Risk)?;
    let available_after_estimate_usdt = amounts
        .available_usdt
        .checked_sub(required_usdt)
        .ok_or(Risk)?;
    if available_after_estimate_usdt < minimum {
        return Err(Risk);
    }
    Ok(DemoV7OpeningPreview {
        sizing,
        effective_cap_usdt,
        margin_estimate_usdt,
        fee_reserve_usdt,
        required_usdt,
        minimum_remaining_usdt: minimum,
        available_after_estimate_usdt,
        account_requested_at_ms: account.requested_at().timestamp_millis(),
        account_received_at_ms: account.received_at().timestamp_millis(),
        evaluated_at_ms: now.timestamp_millis(),
        live_execution_authorized: false,
    })
}

// Share the native opening reserve calculation rather than allow the
// diagnostic to independently choose leverage or a cheaper fee reserve.
fn opening_reserve(
    upper: Decimal,
    leverage: u8,
    fee_rate: Decimal,
) -> Option<(Decimal, Decimal, Decimal)> {
    let margin = upper.checked_div(Decimal::from(leverage))?;
    let fees = upper.checked_mul(fee_rate)?;
    let required = margin.checked_add(fees)?;
    Some((margin, fees, required))
}

fn admit(
    inventory: &DemoFlatInventory,
    projection: &DemoSettledProjection,
    settled: &DemoSettledAccount,
    (limits, minimum): (DemoDispatchLimits, Decimal),
    intent: &OrderIntent,
    mark: &MarkPriceUpdate,
    now: DateTime<Utc>,
) -> Result<Decimal, DemoDispatchError> {
    if intent.symbol != inventory.symbol
        || intent.leverage != Some(Decimal::from(inventory.leverage))
        || intent.margin_mode != Some(inventory.margin_mode)
        || settled.position_quantity != projection.position_quantity()
        || settled.wallet_usdt != projection.wallet_usdt()
    {
        return Err(DemoDispatchError::Risk);
    }
    let upper = inventory
        .symbol_rules
        .check_direct(
            intent,
            mark,
            now,
            limits
                .max_order_notional
                .min(inventory.exchange_max_notional),
        )
        .map_err(DemoDispatchError::Rules)?;
    let quantity = projection.position_quantity();
    let opposite = (quantity > Decimal::ZERO && intent.side == Side::Sell)
        || (quantity < Decimal::ZERO && intent.side == Side::Buy);
    if (intent.reduce_only && (!opposite || intent.quantity > quantity.abs()))
        || (!intent.reduce_only && opposite)
    {
        return Err(DemoDispatchError::Risk);
    }
    let mul = |a: Decimal, b: Decimal| a.checked_mul(b).ok_or(DemoDispatchError::Risk);
    let required = if intent.reduce_only {
        mul(upper, limits.fee_reserve_rate)?
    } else {
        let prior = mul(quantity.abs(), mark.mark_price)?;
        if prior.checked_add(upper).ok_or(DemoDispatchError::Risk)?
            > limits
                .max_position_notional
                .min(inventory.exchange_max_notional)
        {
            return Err(DemoDispatchError::Risk);
        }
        opening_reserve(upper, inventory.leverage, limits.fee_reserve_rate)
            .ok_or(DemoDispatchError::Risk)?
            .2
    };
    // Keep minimum available collateral as a reserve after admission.
    // This is a conservative preflight, not a guarantee of fill price.
    if settled
        .available_usdt
        .checked_sub(required)
        .ok_or(DemoDispatchError::Risk)?
        < minimum
    {
        return Err(DemoDispatchError::Risk);
    }
    Ok(upper)
}

fn make_order(intent: &OrderIntent, now: DateTime<Utc>) -> Order {
    let now = Utc
        .timestamp_millis_opt(now.timestamp_millis())
        .single()
        .expect("valid UTC millisecond");
    Order {
        id: OrderId(Uuid::new_v4()),
        exchange_order_id: None,
        symbol: intent.symbol.clone(),
        venue: intent.venue,
        asset_class: intent.asset_class,
        side: intent.side,
        order_type: intent.order_type,
        quantity: intent.quantity,
        price: intent.price,
        stop_price: intent.stop_price,
        leverage: intent.leverage,
        margin_mode: intent.margin_mode,
        reduce_only: intent.reduce_only,
        filled_quantity: Decimal::ZERO,
        status: OrderStatus::New,
        created_at: now,
        updated_at: now,
    }
}

fn wire_query(order: &Order, timestamp: i64) -> Result<String, DemoDispatchError> {
    if !apexes_core::order::reduce_only_scope(
        order.asset_class,
        order.venue,
        &order.symbol,
        order.order_type,
        order.quantity,
        order.price,
        order.stop_price,
    ) || order.id.0.is_nil()
        || order.exchange_order_id.is_some()
        || order.status != OrderStatus::New
        || !order.filled_quantity.is_zero()
        || timestamp <= 0
    {
        return Err(DemoDispatchError::Configuration);
    }
    let side = match order.side {
        Side::Buy => "BUY",
        Side::Sell => "SELL",
    };
    let (kind, price) = match order.order_type {
        OrderType::Market => ("MARKET", String::new()),
        OrderType::Limit => (
            "LIMIT",
            format!(
                "&timeInForce=GTC&price={}",
                order
                    .price
                    .ok_or(DemoDispatchError::Configuration)?
                    .normalize()
            ),
        ),
        _ => return Err(DemoDispatchError::Configuration),
    };
    Ok(format!(
        "symbol={}&side={side}&positionSide=BOTH&type={kind}&quantity={}&reduceOnly={}&newClientOrderId={}&newOrderRespType=ACK{price}&timestamp={timestamp}&recvWindow=5000",
        order.symbol,
        order.quantity.normalize(),
        order.reduce_only,
        order.id.0
    ))
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Ack {
    order_id: i64,
    client_order_id: String,
    symbol: String,
    side: String,
    #[serde(rename = "type")]
    kind: String,
    position_side: String,
    reduce_only: bool,
    orig_qty: String,
    price: String,
}

fn ack_id(body: &[u8], order: &Order) -> Option<i64> {
    let ack: Ack = decode(body).ok()?;
    let side = match order.side {
        Side::Buy => "BUY",
        Side::Sell => "SELL",
    };
    let kind = match order.order_type {
        OrderType::Market => "MARKET",
        OrderType::Limit => "LIMIT",
        _ => return None,
    };
    (ack.order_id > 0
        && ack.client_order_id == order.id.0.to_string()
        && ack.symbol == order.symbol
        && ack.side == side
        && ack.kind == kind
        && ack.position_side == "BOTH"
        && ack.reduce_only == order.reduce_only
        && Decimal::from_str_exact(&ack.orig_qty).ok() == Some(order.quantity)
        && Decimal::from_str_exact(&ack.price).ok() == Some(order.price.unwrap_or(Decimal::ZERO)))
    .then_some(ack.order_id)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DemoDispatchOutcome {
    Acknowledged {
        order_id: OrderId,
        exchange_id: i64,
    },
    /// Never resubmit. Resolve via authenticated private-order evidence.
    Uncertain {
        order_id: OrderId,
    },
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct MarkWire {
    symbol: String,
    mark_price: String,
    time: i64,
}

fn parse_mark(
    raw: MarkWire,
    symbol: &str,
    now: DateTime<Utc>,
) -> Result<MarkPriceUpdate, DemoDispatchError> {
    let time = Utc
        .timestamp_millis_opt(raw.time)
        .single()
        .ok_or(DemoDispatchError::Risk)?;
    let price = Decimal::from_str_exact(&raw.mark_price).map_err(|_| DemoDispatchError::Risk)?;
    if raw.symbol != symbol
        || !valid_symbol(symbol)
        || price <= Decimal::ZERO
        || raw.time <= 0
        || !(-2000..=5000).contains(&now.signed_duration_since(time).num_milliseconds())
    {
        return Err(DemoDispatchError::Risk);
    }
    Ok(MarkPriceUpdate {
        symbol: raw.symbol,
        venue: Venue::Binance,
        mark_price: price,
        timestamp: time,
        funding: None,
    })
}

impl BinanceFuturesDemoAccount {
    async fn dispatch_mark(&self, symbol: &str) -> Result<MarkPriceUpdate, DemoDispatchError> {
        if !valid_symbol(symbol) {
            return Err(DemoDispatchError::Configuration);
        }
        let raw = self
            .get(&format!("/fapi/v1/premiumIndex?symbol={symbol}"), None)
            .await
            .map_err(DemoDispatchError::Account)?;
        parse_mark(raw, symbol, Utc::now())
    }

    async fn dispatch_once(
        &self,
        order: &Order,
        pump: &PrivatePump,
        mark: &MarkPriceUpdate,
        snapshot_at: Instant,
        guard: Option<SubmissionGuard<'_>>,
    ) -> Option<i64> {
        let start = Instant::now();
        let before = Utc::now().timestamp_millis();
        let clock: Clock = self.get("/fapi/v1/time", None).await.ok()?;
        let after = Utc::now().timestamp_millis();
        check_clock(clock.server_time, before, after, start.elapsed()).ok()?;
        // Check the last available local stream/clock boundary immediately
        // before I/O. Neither this nor REST implies exchange atomicity.
        pump.quiet().ok()?;
        if check_submission(guard).is_err()
            || snapshot_at.elapsed() > Duration::from_secs(5)
            || !(-2000..=5000).contains(
                &Utc::now()
                    .signed_duration_since(mark.timestamp)
                    .num_milliseconds(),
            )
        {
            return None;
        }
        let query = wire_query(order, after).ok()?;
        let signature = sign_query_string(&self.secret, &query);
        // The only order mutation in this boundary. No leverage, margin,
        // cancel-all or transfer endpoints. No redirect or retry loop.
        let mut response = self
            .client
            .post(format!("{}/fapi/v1/order", self.host()))
            .header("X-MBX-APIKEY", self.api_key.clone())
            .header(
                reqwest::header::CONTENT_TYPE,
                "application/x-www-form-urlencoded",
            )
            .body(format!("{query}&signature={signature}"))
            .send()
            .await
            .ok()?;
        if response.status() != reqwest::StatusCode::OK
            || response
                .content_length()
                .is_some_and(|n| n > MAX_BODY as u64)
        {
            return None;
        }
        let mut body = Vec::new();
        while let Some(chunk) = response.chunk().await.ok()? {
            if chunk.len() > MAX_BODY - body.len() {
                return None;
            }
            body.extend_from_slice(&chunk);
        }
        ack_id(&body, order)
    }
}

#[derive(Clone, Copy)]
struct SubmissionGuard<'a> {
    deadline: Instant,
    stop: &'a watch::Receiver<bool>,
}

fn check_submission(guard: Option<SubmissionGuard<'_>>) -> Result<(), DemoDispatchError> {
    if let Some(guard) = guard {
        if *guard.stop.borrow() || guard.stop.has_changed().is_err() {
            return Err(DemoDispatchError::Draining);
        }
        if Instant::now() >= guard.deadline {
            return Err(DemoDispatchError::DecisionDeadline);
        }
    }
    Ok(())
}

const STREAM_CAPACITY: usize = 64;
struct PrivatePump {
    scope: DemoUserScope,
    events: mpsc::Receiver<DemoPrivateObservation>,
    staged: Option<DemoPrivateObservation>,
    task: JoinHandle<()>,
}
impl PrivatePump {
    fn start(mut stream: BinanceFuturesDemoUserStream) -> Self {
        let scope = stream.scope().clone();
        let (sender, events) = mpsc::channel(STREAM_CAPACITY);
        let task = tokio::spawn(async move {
            loop {
                match stream.next_observation().await {
                    Ok(event) => {
                        // Never block the socket on backpressure. A dropped
                        // observation ends the stream and requires recovery.
                        if sender.try_send(event).is_err() {
                            tracing::warn!("demo private user stream channel closed or full");
                            break;
                        }
                    }
                    Err(err) => {
                        tracing::warn!(error = %err, "demo private user stream ended");
                        break;
                    }
                }
            }
        });
        Self {
            scope,
            events,
            staged: None,
            task,
        }
    }
    /// Only receive and retain the next event; cancellation before receipt
    /// is safe. Once received there is no further await before staging it.
    async fn stage(&mut self) -> bool {
        if self.staged.is_none() {
            self.staged = self.events.recv().await;
        }
        self.staged.is_some()
    }

    fn quiet(&self) -> Result<(), DemoDispatchError> {
        if self.task.is_finished() || self.events.is_closed() {
            return Err(DemoDispatchError::Stream);
        }
        if self.staged.is_some() || !self.events.is_empty() {
            return Err(DemoDispatchError::Pending);
        }
        Ok(())
    }
}
impl Drop for PrivatePump {
    fn drop(&mut self) {
        self.task.abort();
    }
}

#[derive(Debug)]
struct PendingOrder {
    cancel_attempted: bool,
    id: OrderId,
    ack: Option<i64>,
    started_at: Instant,
    latest_balance: Option<(i64, crate::futures_demo_user_stream::DemoBalanceDelta)>,
    latest_position: Option<(i64, crate::futures_demo_user_stream::DemoPositionDelta)>,
}

/// Exact identity of a single owned dispatch session. Only the actual
/// lease can supply this binding; a configuration digest alone is not enough.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DemoSessionBinding {
    owner_sha256: String,
    epoch: i64,
    session_id: Uuid,
    symbol: String,
    leverage: u8,
    margin_mode: MarginMode,
}

impl DemoSessionBinding {
    pub fn owner_sha256(&self) -> &str {
        &self.owner_sha256
    }
    pub fn epoch(&self) -> i64 {
        self.epoch
    }
    pub fn session_id(&self) -> Uuid {
        self.session_id
    }
    pub fn symbol(&self) -> &str {
        &self.symbol
    }
    pub fn leverage(&self) -> u8 {
        self.leverage
    }
    pub fn margin_mode(&self) -> MarginMode {
        self.margin_mode
    }
}

/// Full terminal history from the actual leased writer, returned only
/// after the account reconciles. Contains original persisted fill IDs,
/// including fills committed during earlier private updates or cancel lookup.
/// No public constructor; cloning is not permission to deliver it twice.
#[derive(Debug, Clone, PartialEq)]
pub struct DemoTerminalReceipt {
    binding: DemoSessionBinding,
    evidence: FuturesDemoOrderEvidence,
    account: DemoSettledAccount,
}

impl DemoTerminalReceipt {
    pub fn binding(&self) -> &DemoSessionBinding {
        &self.binding
    }
    pub fn order(&self) -> &Order {
        &self.evidence.order
    }
    pub fn fills(&self) -> &[FuturesDemoDurableFill] {
        &self.evidence.fills
    }
    pub fn account(&self) -> &DemoSettledAccount {
        &self.account
    }
}

/// Positive owned funding receipt returned only after durable append.
#[derive(Debug, Clone, PartialEq)]
pub struct DemoFundingReceipt {
    binding: DemoSessionBinding,
    record: apexes_oms::futures_demo_ownership::v7_funding::FundingRecord,
}
impl DemoFundingReceipt {
    pub fn binding(&self) -> &DemoSessionBinding {
        &self.binding
    }
    pub fn record(&self) -> &apexes_oms::futures_demo_ownership::v7_funding::FundingRecord {
        &self.record
    }
}

#[derive(Debug, Clone, PartialEq)]
pub enum DemoSessionUpdate {
    AccountObserved,
    FundingSettled(Box<DemoFundingReceipt>),
    OrderCommitted {
        order: Order,
        new_fill_count: usize,
    },
    Settled {
        order: Order,
        new_fill_count: usize,
        account: DemoSettledAccount,
        terminal: Box<DemoTerminalReceipt>,
    },
}

/// Non-cloneable session owns the private pump and the actual leased
/// connection. A canceled mutation/reconciliation invalidates it.
/// This is an isolated demo API, not the general live strategy launcher.
pub struct DemoDispatchSession {
    account: BinanceFuturesDemoAccount,
    policy: DemoStartupPolicy,
    configuration_sha256: String,
    limits: DemoDispatchLimits,
    lease: FuturesDemoOwnershipLease,
    pump: PrivatePump,
    inventory: DemoFlatInventory,
    startup_observed_ms: i64,
    last_account_observation: Option<DemoAccountObservation>,
    v7_enabled: bool,
    projection: DemoSettledProjection,
    pending: Option<PendingOrder>,
    last_settled: Option<(OrderId, i64)>,
    draining: bool,
    ended: bool,
}

impl DemoDispatchSession {
    pub fn environment(&self) -> UsdmEnvironment {
        self.account.environment()
    }

    pub async fn start(
        account: BinanceFuturesDemoAccount,
        policy: DemoStartupPolicy,
        strategy_sha256: String,
        limits: DemoDispatchLimits,
        mut lease: FuturesDemoOwnershipLease,
    ) -> Result<Self, DemoDispatchError> {
        let configuration_sha256 = limits.configuration_digest(&strategy_sha256)?;
        Self::validate_start(&account, &policy, &configuration_sha256, &mut lease).await?;
        let key = account
            .api_key
            .to_str()
            .map_err(|_| DemoDispatchError::Configuration)?;
        let stream = BinanceFuturesDemoUserStream::connect_for_environment(
            account.environment(),
            key,
            &policy.symbol,
            policy.margin_mode,
        )
        .await
        .map_err(|_| DemoDispatchError::Stream)?;
        let pump = PrivatePump::start(stream);
        Self::start_observing(account, policy, configuration_sha256, limits, lease, pump).await
    }

    async fn validate_start(
        account: &BinanceFuturesDemoAccount,
        policy: &DemoStartupPolicy,
        configuration_sha256: &str,
        lease: &mut FuturesDemoOwnershipLease,
    ) -> Result<(), DemoDispatchError> {
        let expected = account
            .ownership_identity(policy, configuration_sha256)
            .map_err(DemoDispatchError::Account)?;
        if !lease.is_oms_writer()
            || lease.owner() != &expected
            || lease.phase() != FuturesDemoOwnershipPhase::Observing
        {
            return Err(DemoDispatchError::Durable);
        }
        if !lease
            .supports_startup_baseline()
            .await
            .map_err(|_| DemoDispatchError::Durable)?
        {
            return Err(DemoDispatchError::Durable);
        }
        Ok(())
    }

    async fn start_observing(
        account: BinanceFuturesDemoAccount,
        policy: DemoStartupPolicy,
        configuration_sha256: String,
        limits: DemoDispatchLimits,
        mut lease: FuturesDemoOwnershipLease,
        pump: PrivatePump,
    ) -> Result<Self, DemoDispatchError> {
        let requested_at = Utc::now();
        let inventory = account
            .observe_flat_start_owned(&policy, &configuration_sha256, &mut lease)
            .await
            .map_err(DemoDispatchError::Account)?;
        if !pump.scope.matches_inventory(&inventory) {
            return Err(DemoDispatchError::Foreign);
        }
        pump.quiet()?;
        let projection = DemoSettledProjection::from_flat(inventory.clone())
            .map_err(DemoDispatchError::Settled)?;
        let received_at = Utc::now();
        let last_account_observation = DemoAccountObservation::new(
            inventory.symbol.clone(),
            DemoAccountSource::FlatStartup,
            requested_at,
            received_at,
            DemoAccountAmounts {
                wallet_usdt: inventory.wallet_usdt,
                available_usdt: inventory.available_usdt,
                isolated_wallet_usdt: Decimal::ZERO,
                position_quantity: Decimal::ZERO,
            },
        );
        Ok(Self {
            account,
            policy,
            configuration_sha256,
            limits,
            lease,
            pump,
            inventory,
            last_account_observation,
            v7_enabled: false,
            startup_observed_ms: Utc::now().timestamp_millis(),
            projection,
            pending: None,
            last_settled: None,
            draining: false,
            ended: false,
        })
    }

    /// Explicit restart of the original, fully reconciled V7
    /// session. No pending order or remote suffix is adopted. The caller
    /// must also verify the exact latest strategy checkpoint and restore
    /// its risk state before driving this session. The native operator
    /// does that on the same original guard, before entering the run.
    pub async fn resume_v7_reconciled(
        account: BinanceFuturesDemoAccount,
        policy: DemoStartupPolicy,
        strategy_sha256: String,
        limits: DemoDispatchLimits,
        mut guard: apexes_oms::futures_demo_ownership::recovery::RecoveryAuditLock,
        dedicated_account_confirmed: bool,
        confirmed_position: Decimal,
    ) -> Result<Self, DemoDispatchError> {
        use apexes_oms::futures_demo_ownership::{
            recovery::V7ResumeProof, v7_funding::project_funding,
        };
        if !dedicated_account_confirmed
            || policy.symbol.trim().is_empty()
            || policy.leverage != 2
            || policy.margin_mode != MarginMode::Isolated
        {
            return Err(DemoDispatchError::Configuration);
        }
        let configuration_sha256 = limits.configuration_digest(&strategy_sha256)?;
        let expected = account
            .ownership_identity(&policy, &configuration_sha256)
            .map_err(DemoDispatchError::Account)?;
        if guard.owner() != &expected {
            return Err(DemoDispatchError::Durable);
        }
        let local = guard.evidence().clone();
        let baseline = local
            .startup_baseline
            .as_ref()
            .ok_or(DemoDispatchError::Durable)?;
        let projected = project_funding(&local).map_err(|_| DemoDispatchError::Durable)?;
        if local.pending_order.is_some()
            || projected.signed_position != confirmed_position
            || local.orders.len() >= 20
        {
            return Err(DemoDispatchError::Durable);
        }
        // The history endpoint loses some cancelled orders after three days.
        // Use the existing strict 48-hour history bound even for funded runs.
        super::recovery_history::window(baseline.observed_at_ms, Utc::now().timestamp_millis())
            .map_err(|_| DemoDispatchError::Foreign)?;
        let key = account
            .api_key
            .to_str()
            .map_err(|_| DemoDispatchError::Configuration)?;
        let stream = BinanceFuturesDemoUserStream::connect_for_environment(
            account.environment(),
            key,
            &policy.symbol,
            policy.margin_mode,
        )
        .await
        .map_err(|_| DemoDispatchError::Stream)?;
        let pump = PrivatePump::start(stream);
        let audit = account
            .audit_unresolved_v7_funding(&policy, &configuration_sha256, &mut guard)
            .await
            .map_err(|_| DemoDispatchError::Foreign)?;
        if audit.known.projection.missing_fill_count != 0
            || audit.funding.len() != local.v7_funding.len()
            || audit.wallet_after_funding_usdt != projected.wallet_usdt
            || audit.reconciled_account.position_quantity != confirmed_position
        {
            return Err(DemoDispatchError::Foreign);
        }
        let first_end = account
            .income_clock()
            .await
            .map_err(|_| DemoDispatchError::Foreign)?;
        let first = account
            .history_observation(
                &policy,
                &local,
                &audit.known,
                baseline.observed_at_ms,
                first_end,
            )
            .await
            .map_err(|_| DemoDispatchError::Foreign)?;
        let (sample, max, rules) = account
            .recovery_sample(&policy, confirmed_position)
            .await
            .map_err(|_| DemoDispatchError::Foreign)?;
        let second_end = account
            .income_clock()
            .await
            .map_err(|_| DemoDispatchError::Foreign)?;
        if second_end < first_end || first_end < audit.income.second_end_ms {
            return Err(DemoDispatchError::Foreign);
        }
        let second = account
            .history_observation(
                &policy,
                &local,
                &audit.known,
                baseline.observed_at_ms,
                second_end,
            )
            .await
            .map_err(|_| DemoDispatchError::Foreign)?;
        let funding = account
            .running_funding_rows(&local, &policy.symbol)
            .await
            .map_err(|_| DemoDispatchError::Foreign)?;
        let requested_at = Utc::now();
        let (last, max2, rules2) = account
            .recovery_sample(&policy, confirmed_position)
            .await
            .map_err(|_| DemoDispatchError::Foreign)?;
        let received_at = Utc::now();
        if first != second
            || funding != audit.funding
            || sample.wallet_usdt != last.wallet_usdt
            || sample.position_quantity != last.position_quantity
            || sample.isolated_wallet != last.isolated_wallet
            || max != max2
            || rules != rules2
            || last.wallet_usdt != projected.wallet_usdt
            || last.position_quantity != confirmed_position
            || (confirmed_position.is_zero()
                && (last.available_usdt != last.wallet_usdt || !last.isolated_wallet.is_zero()))
            || (!confirmed_position.is_zero()
                && (last.isolated_wallet <= Decimal::ZERO
                    || last.isolated_wallet > last.wallet_usdt))
            || sample.available_usdt > sample.wallet_usdt
            || last.available_usdt > last.wallet_usdt
        {
            return Err(DemoDispatchError::Foreign);
        }
        let inventory = DemoFlatInventory {
            symbol: policy.symbol.clone(),
            leverage: policy.leverage,
            margin_mode: policy.margin_mode,
            wallet_usdt: baseline.wallet_usdt,
            available_usdt: baseline.available_usdt,
            exchange_max_notional: max,
            credential_fingerprint: account.fingerprint.clone(),
            symbol_rules: rules,
        };
        if !pump.scope.matches_inventory(&inventory) {
            return Err(DemoDispatchError::Foreign);
        }
        pump.quiet()?;
        let projection = DemoSettledProjection::restore_v7_reconciled(inventory.clone(), &local)
            .map_err(DemoDispatchError::Settled)?;
        let lease = guard
            .resume_v7_reconciled(V7ResumeProof {
                owner_sha256: expected.digest(),
                epoch: local.epoch,
                session_id: local.session_id.ok_or(DemoDispatchError::Durable)?,
                order_count: local.orders.len(),
                fill_count: local.orders.iter().map(|o| o.fills.len()).sum(),
                funding_count: local.v7_funding.len(),
                wallet_usdt: last.wallet_usdt,
                available_usdt: sample.available_usdt.min(last.available_usdt),
                signed_position: confirmed_position,
                isolated_wallet_usdt: last.isolated_wallet,
                observed_at_ms: received_at.timestamp_millis(),
                dedicated_account_confirmed,
            })
            .await
            .map_err(|_| DemoDispatchError::Durable)?;
        pump.quiet()?;
        let last_settled = local.orders.last().and_then(|o| {
            Some((
                o.order.id,
                o.order.exchange_order_id.as_deref()?.parse().ok()?,
            ))
        });
        let symbol = policy.symbol.clone();
        Ok(Self {
            account,
            policy,
            configuration_sha256,
            limits,
            lease,
            pump,
            inventory,
            startup_observed_ms: baseline.observed_at_ms,
            last_account_observation: DemoAccountObservation::new(
                symbol,
                DemoAccountSource::QuiescentReconciliation,
                requested_at,
                received_at,
                DemoAccountAmounts {
                    wallet_usdt: last.wallet_usdt,
                    available_usdt: sample.available_usdt.min(last.available_usdt),
                    isolated_wallet_usdt: last.isolated_wallet,
                    position_quantity: last.position_quantity,
                },
            ),
            projection,
            pending: None,
            last_settled,
            draining: false,
            ended: false,
            v7_enabled: true,
        })
    }

    /// Explicit V7 mode, only at the original flat startup with the
    /// dedicated append-only schema. Legacy dispatch never adopts funding.
    pub async fn enable_v7_funding(&mut self) -> Result<(), DemoDispatchError> {
        if self.strategy_startup_wallet().is_none()
            || self.policy.symbol.trim().is_empty()
            || self.policy.leverage != 2
            || self.policy.margin_mode != MarginMode::Isolated
            || self.v7_enabled
        {
            return Err(DemoDispatchError::Configuration);
        }
        self.pump.quiet()?;
        if !self
            .lease
            .v7_journal_available()
            .await
            .map_err(|_| DemoDispatchError::Durable)?
        {
            return Err(DemoDispatchError::Configuration);
        }
        self.v7_enabled = true;
        Ok(())
    }
    pub async fn v7_runtime_evidence(
        &mut self,
    ) -> Result<apexes_oms::futures_demo_ownership::recovery::RecoveryEvidence, DemoDispatchError>
    {
        if !self.v7_enabled {
            return Err(DemoDispatchError::Configuration);
        }
        let before = self.strategy_quiescent_projection()?;
        let evidence = self
            .lease
            .v7_settlement_evidence()
            .await
            .map_err(|_| DemoDispatchError::Durable)?;
        if self.strategy_quiescent_projection()? != before || evidence.signed_quantity != before.1 {
            return Err(DemoDispatchError::Durable);
        }
        if self.lease.phase() == FuturesDemoOwnershipPhase::ExecutionUnresolved {
            let p = apexes_oms::futures_demo_ownership::v7_funding::project_funding(&evidence)
                .map_err(|_| DemoDispatchError::Durable)?;
            if p.wallet_usdt != before.0 {
                return Err(DemoDispatchError::Durable);
            }
        }
        Ok(evidence)
    }

    pub fn v7_enabled(&self) -> bool {
        self.v7_enabled
    }

    async fn settle_v7_funding(
        &mut self,
        observation: &DemoPrivateObservation,
        delta: &DemoAccountDelta,
    ) -> Result<DemoSessionUpdate, DemoDispatchError> {
        use apexes_oms::futures_demo_ownership::v7_funding::{FundingRecord, project_funding};
        if !self.v7_enabled
            || self.pending.is_some()
            || self.projection.position_quantity().is_zero()
        {
            return Err(DemoDispatchError::Foreign);
        }
        let balance = delta.balance.as_ref().ok_or(DemoDispatchError::Foreign)?;
        let position = delta.position.as_ref().ok_or(DemoDispatchError::Foreign)?;
        if position.symbol != self.policy.symbol
            || position.margin_mode != self.policy.margin_mode
            || position.quantity != self.projection.position_quantity()
            || self
                .projection
                .wallet_usdt()
                .checked_add(balance.balance_change)
                != Some(balance.wallet_usdt)
        {
            return Err(DemoDispatchError::Foreign);
        }
        self.last_account_observation = None;
        self.pump.quiet()?;
        let evidence = self
            .lease
            .v7_settlement_evidence()
            .await
            .map_err(|_| DemoDispatchError::Durable)?;
        let old = project_funding(&evidence).map_err(|_| DemoDispatchError::Durable)?;
        if old.wallet_usdt != self.projection.wallet_usdt()
            || old.signed_position != position.quantity
        {
            return Err(DemoDispatchError::Durable);
        }
        let first = self
            .account
            .running_funding_rows(&evidence, &self.policy.symbol)
            .await
            .map_err(|_| DemoDispatchError::Foreign)?;
        if first.len() != evidence.v7_funding.len() + 1
            || first.iter().zip(&evidence.v7_funding).any(|(a, b)| {
                a.transaction_id != b.transaction_id
                    || a.time_ms != b.settlement_ms
                    || a.amount_usdt != b.amount_usdt
                    || a.signed_position != b.signed_position
            })
        {
            return Err(DemoDispatchError::Foreign);
        }
        let last = first.last().ok_or(DemoDispatchError::Foreign)?;
        if last.time_ms.abs_diff(observation.transaction_ms) > 2000
            || last.amount_usdt != balance.balance_change
            || last.signed_position != position.quantity
        {
            return Err(DemoDispatchError::Foreign);
        }
        let binding = self.strategy_binding();
        let mut record = FundingRecord {
            sequence: first.len() as i64,
            owner_sha256: binding.owner_sha256().into(),
            epoch: binding.epoch(),
            session_id: binding.session_id(),
            transaction_id: last.transaction_id,
            settlement_ms: last.time_ms,
            observed_at_ms: Utc::now().timestamp_millis(),
            fill_count: evidence.orders.iter().map(|o| o.fills.len() as i64).sum(),
            signed_position: position.quantity,
            amount_usdt: last.amount_usdt,
            wallet_before_usdt: old.wallet_usdt,
            wallet_after_usdt: balance.wallet_usdt,
        };
        let mut candidate = self.projection.clone();
        candidate
            .apply_funding_record(&record)
            .map_err(DemoDispatchError::Settled)?;
        let requested_at = Utc::now();
        let account = self
            .account
            .observe_settled_account(&self.policy, &candidate)
            .await
            .map_err(DemoDispatchError::Settled)?;
        let second = self
            .account
            .running_funding_rows(&evidence, &self.policy.symbol)
            .await
            .map_err(|_| DemoDispatchError::Foreign)?;
        if first != second || account.isolated_wallet != position.isolated_wallet {
            return Err(DemoDispatchError::Foreign);
        }
        self.pump.quiet()?;
        record.observed_at_ms = Utc::now().timestamp_millis();
        let next = self
            .lease
            .commit_v7_funding(&evidence, record.clone())
            .await
            .map_err(|_| DemoDispatchError::Durable)?;
        if next.wallet_usdt != candidate.wallet_usdt()
            || next.signed_position != candidate.position_quantity()
        {
            return Err(DemoDispatchError::Durable);
        }
        self.pump.quiet()?;
        self.projection = candidate;
        self.last_account_observation = DemoAccountObservation::new(
            self.policy.symbol.clone(),
            DemoAccountSource::QuiescentReconciliation,
            requested_at,
            Utc::now(),
            DemoAccountAmounts {
                wallet_usdt: account.wallet_usdt,
                available_usdt: account.available_usdt,
                isolated_wallet_usdt: account.isolated_wallet,
                position_quantity: account.position_quantity,
            },
        );
        Ok(DemoSessionUpdate::FundingSettled(Box::new(
            DemoFundingReceipt { binding, record },
        )))
    }

    /// Only the original, never-armed flat startup can seed callback state.
    /// This is wallet evidence, not free collateral or submission authority.
    pub fn strategy_startup_wallet(&self) -> Option<Decimal> {
        (self.operator_snapshot().state == DemoOperatorState::Observing)
            .then_some(self.inventory.wallet_usdt)
    }

    /// Local settled wallet/quantity projection at a quiet private-stream
    /// seam. Not a fresh REST sample, atomic remote snapshot, or authority
    /// to submit. A queued private observation must be processed first.
    pub fn strategy_quiescent_projection(&self) -> Result<(Decimal, Decimal), DemoDispatchError> {
        if !matches!(
            self.operator_snapshot().state,
            DemoOperatorState::Observing | DemoOperatorState::Ready
        ) {
            return Err(DemoDispatchError::Ended);
        }
        self.pump.quiet()?;
        Ok((
            self.projection.wallet_usdt(),
            self.projection.position_quantity(),
        ))
    }

    /// The bounded last reconciled account, not a fresh REST request or
    /// spendable collateral. Quiet/owned state is required even when absent.
    pub fn strategy_quiescent_account(
        &self,
        at: DateTime<Utc>,
    ) -> Result<Option<DemoAccountObservation>, DemoDispatchError> {
        let (wallet, quantity) = self.strategy_quiescent_projection()?;
        Ok(self
            .last_account_observation
            .as_ref()
            .filter(|value| value.fresh_at(at) && value.matches_projection(wallet, quantity))
            .cloned())
    }

    /// Refresh the bounded account observation at a quiet, already owned
    /// V7 seam. Both authenticated samples must agree with the committed
    /// projection, unchanged rules and empty working-order inventory.
    /// No funding adoption, submission or lease phase transition.
    /// A canceled/failed refresh leaves no cached observation to reuse.
    pub async fn refresh_v7_quiescent_account(&mut self) -> Result<(), DemoDispatchError> {
        if self.policy.symbol.trim().is_empty()
            || self.policy.leverage != 2
            || self.policy.margin_mode != MarginMode::Isolated
            || self.pending.is_some()
        {
            return Err(DemoDispatchError::Configuration);
        }
        let before = self.strategy_quiescent_projection()?;
        let requested_at = Utc::now();
        self.last_account_observation = None;
        // The session owns its lease, policy and projection. Verify the
        // original owner before and after the two fixed read-only samples.
        let result = async {
            let expected = self
                .account
                .ownership_identity(&self.policy, &self.configuration_sha256)
                .map_err(DemoDispatchError::Account)?;
            if self.lease.owner() != &expected || !self.lease.is_oms_writer() {
                return Err(DemoDispatchError::Durable);
            }
            self.lease
                .verify()
                .await
                .map_err(|_| DemoDispatchError::Durable)?;
            if self.v7_enabled
                && self.lease.phase() == FuturesDemoOwnershipPhase::ExecutionUnresolved
            {
                let evidence = self
                    .lease
                    .v7_settlement_evidence()
                    .await
                    .map_err(|_| DemoDispatchError::Durable)?;
                let funding = self
                    .account
                    .running_funding_rows(&evidence, &self.policy.symbol)
                    .await
                    .map_err(|_| DemoDispatchError::Foreign)?;
                if funding.len() != evidence.v7_funding.len()
                    || funding.iter().zip(&evidence.v7_funding).any(|(a, b)| {
                        a.transaction_id != b.transaction_id
                            || a.time_ms != b.settlement_ms
                            || a.amount_usdt != b.amount_usdt
                            || a.signed_position != b.signed_position
                    })
                {
                    return Err(DemoDispatchError::Foreign);
                }
            }
            let observed = self
                .account
                .observe_settled_account(&self.policy, &self.projection)
                .await
                .map_err(DemoDispatchError::Settled)?;
            self.lease
                .verify()
                .await
                .map_err(|_| DemoDispatchError::Durable)?;
            if self.strategy_quiescent_projection()? != before
                || (observed.wallet_usdt, observed.position_quantity) != before
            {
                return Err(DemoDispatchError::Risk);
            }
            DemoAccountObservation::new(
                self.policy.symbol.clone(),
                DemoAccountSource::QuiescentReconciliation,
                requested_at,
                Utc::now(),
                DemoAccountAmounts {
                    wallet_usdt: observed.wallet_usdt,
                    available_usdt: observed.available_usdt,
                    isolated_wallet_usdt: observed.isolated_wallet,
                    position_quantity: observed.position_quantity,
                },
            )
            .ok_or(DemoDispatchError::Risk)
        }
        .await;
        match result {
            Ok(observed) => {
                self.last_account_observation = Some(observed);
                Ok(())
            }
            Err(error) => {
                self.ended = true;
                Err(error)
            }
        }
    }

    /// Read-only V7 sizing preview from the original owned session.
    /// No REST refresh, account mutation, lease transition or submission.
    /// Do not accept a caller-supplied account snapshot or risk limits.
    pub fn strategy_v7_opening_preview(
        &self,
        prices: crate::futures_demo_rules::DemoMarketPrices,
    ) -> Result<DemoV7OpeningPreview, DemoV7PreviewError> {
        let now = Utc::now();
        if self.pending_order().is_some() || !self.position_quantity().is_zero() {
            return Err(DemoV7PreviewError::NonFlat);
        }
        let account = self
            .strategy_quiescent_account(now)
            .map_err(|_| DemoV7PreviewError::Account)?
            .ok_or(DemoV7PreviewError::Account)?;
        preview_v7_flat(
            &self.inventory,
            &self.projection,
            &account,
            self.limits,
            self.policy.minimum_available_usdt,
            prices,
            now,
        )
    }

    /// The selected perpetual instrument from startup-verified symbol rules.
    /// It is not a live quote or an authorization to submit an order.
    pub fn strategy_instrument(&self) -> Result<apexes_core::Instrument, DemoDispatchError> {
        self.inventory
            .symbol_rules
            .instrument()
            .map_err(DemoDispatchError::Rules)
    }

    pub fn strategy_binding(&self) -> DemoSessionBinding {
        DemoSessionBinding {
            owner_sha256: self.lease.owner().digest(),
            epoch: self.lease.epoch(),
            session_id: self.lease.session_id(),
            symbol: self.policy.symbol.clone(),
            leverage: self.policy.leverage,
            margin_mode: self.policy.margin_mode,
        }
    }

    pub fn position_quantity(&self) -> Decimal {
        self.projection.position_quantity()
    }
    pub fn pending_order(&self) -> Option<OrderId> {
        self.pending.as_ref().map(|p| p.id)
    }

    /// Observe a new authoritative settled account and prepare a single
    /// order before making the fixed demo POST. No caller-provided
    /// settled receipt, account or client UUID can bypass this seam.
    pub async fn dispatch(
        &mut self,
        intent: &OrderIntent,
    ) -> Result<DemoDispatchOutcome, DemoDispatchError> {
        self.dispatch_bounded(intent, None).await
    }

    /// Strategy-specific dispatch: the local decision deadline must still
    /// hold at the actual one-shot POST boundary, not just before preflight.
    /// An expiry after preparation retains the durable unresolved marker.
    pub async fn dispatch_before(
        &mut self,
        intent: &OrderIntent,
        deadline: Instant,
        stop: &watch::Receiver<bool>,
    ) -> Result<DemoDispatchOutcome, DemoDispatchError> {
        self.dispatch_bounded(intent, Some(SubmissionGuard { deadline, stop }))
            .await
    }

    async fn dispatch_bounded(
        &mut self,
        intent: &OrderIntent,
        guard: Option<SubmissionGuard<'_>>,
    ) -> Result<DemoDispatchOutcome, DemoDispatchError> {
        check_submission(guard)?;
        if self.ended {
            return Err(DemoDispatchError::Ended);
        }
        if self.draining {
            return Err(DemoDispatchError::Draining);
        }
        if self.pending.is_some() {
            return Err(DemoDispatchError::Pending);
        }
        self.pump.quiet()?;
        // A cancellation at any await after this point must prevent reuse.
        self.ended = true;
        let result = self.dispatch_inner(intent, guard).await;
        if result.is_ok() {
            self.ended = false;
        }
        result
    }

    async fn dispatch_inner(
        &mut self,
        intent: &OrderIntent,
        guard: Option<SubmissionGuard<'_>>,
    ) -> Result<DemoDispatchOutcome, DemoDispatchError> {
        if self.lease.phase() == FuturesDemoOwnershipPhase::Observing {
            self.lease
                .arm_with_startup_baseline(
                    self.inventory.wallet_usdt,
                    self.inventory.available_usdt,
                    self.startup_observed_ms,
                )
                .await
                .map_err(|_| DemoDispatchError::Durable)?;
        }
        let settled = self
            .account
            .observe_settled_account_owned(
                &self.policy,
                &self.configuration_sha256,
                &mut self.lease,
                &self.projection,
            )
            .await
            .map_err(DemoDispatchError::Settled)?;
        let snapshot_at = Instant::now();
        check_submission(guard)?;
        self.pump.quiet()?;
        let mark = self.account.dispatch_mark(&self.policy.symbol).await?;
        let now = Utc::now();
        admit(
            &self.inventory,
            &self.projection,
            &settled,
            (self.limits, self.policy.minimum_available_usdt),
            intent,
            &mark,
            now,
        )?;
        check_submission(guard)?;
        let order = make_order(intent, now);
        self.lease
            .prepare_oms_order(&order)
            .await
            .map_err(|_| DemoDispatchError::Durable)?;
        self.pending = Some(PendingOrder {
            id: order.id,
            cancel_attempted: false,
            ack: None,
            started_at: Instant::now(),
            latest_balance: None,
            latest_position: None,
        });
        self.lease
            .verify()
            .await
            .map_err(|_| DemoDispatchError::Durable)?;
        self.pump.quiet()?;
        check_submission(guard)?;
        // The REST preflight/DB transaction took time. Never send an
        // already expired mark or silently round the prepared order.
        admit(
            &self.inventory,
            &self.projection,
            &settled,
            (self.limits, self.policy.minimum_available_usdt),
            intent,
            &mark,
            Utc::now(),
        )?;
        let ack = self
            .account
            .dispatch_once(&order, &self.pump, &mark, snapshot_at, guard)
            .await;
        if let Some(pending) = &mut self.pending {
            pending.ack = ack;
        }
        Ok(match ack {
            Some(exchange_id) => DemoDispatchOutcome::Acknowledged {
                order_id: order.id,
                exchange_id,
            },
            None => DemoDispatchOutcome::Uncertain { order_id: order.id },
        })
    }

    /// Cancellation-safe readiness only. Do not select against the
    /// subsequent reconciliation future: receiving an event and performing
    /// owned REST/OMS work are deliberately separate operations.
    pub async fn stage_next_update(&mut self) -> Result<(), DemoDispatchError> {
        if self.ended {
            return Err(DemoDispatchError::Ended);
        }
        if self.pump.staged.is_some() {
            return Ok(());
        }
        if !self.draining
            && self
                .pending
                .as_ref()
                .is_some_and(|p| p.started_at.elapsed() >= Duration::from_secs(120))
        {
            self.draining = true;
            return Err(DemoDispatchError::OrderDeadline);
        }
        if self.pump.healthy().is_err() {
            self.ended = true;
            return Err(DemoDispatchError::Stream);
        }
        let received = if let Some(pending) = &self.pending {
            let remaining = if self.draining {
                Duration::from_secs(30)
            } else {
                Duration::from_secs(120).saturating_sub(pending.started_at.elapsed())
            };
            match tokio::time::timeout(remaining, self.pump.stage()).await {
                Ok(received) => received,
                Err(_) => {
                    self.draining = true;
                    return Err(DemoDispatchError::OrderDeadline);
                }
            }
        } else {
            self.pump.stage().await
        };
        if !received {
            self.ended = true;
            return Err(DemoDispatchError::Stream);
        }
        Ok(())
    }

    /// Consume exactly the staged private event. Cancellation during this
    /// operation poisons the session, just as in the original next_update.
    pub async fn process_staged_update(&mut self) -> Result<DemoSessionUpdate, DemoDispatchError> {
        if self.ended {
            return Err(DemoDispatchError::Ended);
        }
        let event = self.pump.staged.take().ok_or(DemoDispatchError::Pending)?;
        self.ended = true;
        self.pump.healthy()?;
        let result = self.process(event).await;
        if result.is_ok() {
            self.ended = false;
        }
        result
    }

    pub async fn next_update(&mut self) -> Result<DemoSessionUpdate, DemoDispatchError> {
        self.stage_next_update().await?;
        self.process_staged_update().await
    }

    async fn process(
        &mut self,
        observation: DemoPrivateObservation,
    ) -> Result<DemoSessionUpdate, DemoDispatchError> {
        if let DemoPrivateEvent::Account(delta) = &observation.event {
            if delta.reason == DemoAccountReason::Funding {
                return self.settle_v7_funding(&observation, delta).await;
            }
            if delta.reason != DemoAccountReason::Order {
                return Err(DemoDispatchError::Foreign);
            }
            if let Some(pending) = &mut self.pending {
                if let Some(balance) = &delta.balance {
                    pending.latest_balance = Some((observation.transaction_ms, balance.clone()));
                }
                if let Some(position) = &delta.position {
                    pending.latest_position = Some((observation.transaction_ms, position.clone()));
                }
            } else {
                self.projection
                    .compare_account_delta(&observation)
                    .map_err(DemoDispatchError::Settled)?;
            }
            return Ok(DemoSessionUpdate::AccountObserved);
        }
        let (id, exchange_id) = match &observation.event {
            DemoPrivateEvent::Order(o) => (OrderId(o.client_id), o.exchange_id),
            DemoPrivateEvent::TradeHint {
                client_id,
                exchange_id,
                ..
            } => (OrderId(*client_id), *exchange_id),
            DemoPrivateEvent::Account(_) => return Err(DemoDispatchError::Foreign),
        };
        let replay = match self.pending.as_ref() {
            Some(pending)
                if pending.id == id && pending.ack.is_none_or(|ack| ack == exchange_id) =>
            {
                false
            }
            None if self.last_settled == Some((id, exchange_id)) => true,
            _ => return Err(DemoDispatchError::Foreign),
        };
        let receipt = self
            .account
            .reconcile_and_commit_private_order(
                &self.pump.scope,
                &self.policy,
                &self.configuration_sha256,
                &mut self.lease,
                &observation,
            )
            .await
            .map_err(|_| DemoDispatchError::Durable)?;
        self.apply_receipt(receipt, id, exchange_id, replay).await
    }

    async fn apply_receipt(
        &mut self,
        receipt: apexes_oms::futures_demo_ownership::execution::FuturesDemoCommitReceipt,
        id: OrderId,
        exchange_id: i64,
        replay: bool,
    ) -> Result<DemoSessionUpdate, DemoDispatchError> {
        let order = receipt.order;
        let new_fill_count = receipt.new_fills.len();
        if order.id != id
            || order.exchange_order_id.as_deref() != Some(exchange_id.to_string().as_str())
        {
            return Err(DemoDispatchError::Foreign);
        }
        if replay {
            if new_fill_count != 0
                || !matches!(order.status, OrderStatus::Filled | OrderStatus::Cancelled)
            {
                return Err(DemoDispatchError::Foreign);
            }
            return Ok(DemoSessionUpdate::OrderCommitted {
                order,
                new_fill_count,
            });
        }
        if let Some(pending) = &mut self.pending {
            if pending.id != id || pending.ack.is_some_and(|n| n != exchange_id) {
                return Err(DemoDispatchError::Foreign);
            }
            pending.ack = Some(exchange_id);
        }
        if !matches!(order.status, OrderStatus::Filled | OrderStatus::Cancelled) {
            return Ok(DemoSessionUpdate::OrderCommitted {
                order,
                new_fill_count,
            });
        }
        // Reconcile terminal history and account before another order.
        // Any mismatch is a stop, never external position adoption.
        let evidence = self
            .account
            .apply_owned_terminal_order(
                &self.policy,
                &self.configuration_sha256,
                &mut self.lease,
                &mut self.projection,
                id,
            )
            .await
            .map_err(DemoDispatchError::Settled)?;
        if evidence.order != order {
            return Err(DemoDispatchError::Foreign);
        }
        if let Some(pending) = &self.pending {
            let at = order.updated_at.timestamp_millis();
            let balance = pending
                .latest_balance
                .as_ref()
                .filter(|(t, _)| *t >= at)
                .map(|(_, v)| v.clone());
            let position = pending
                .latest_position
                .as_ref()
                .filter(|(t, _)| *t >= at)
                .map(|(_, v)| v.clone());
            if balance.is_some() || position.is_some() {
                self.projection
                    .compare_account_fields(&DemoAccountDelta {
                        reason: DemoAccountReason::Order,
                        balance,
                        position,
                    })
                    .map_err(DemoDispatchError::Settled)?;
            }
        }
        let requested_at = Utc::now();
        let account = self
            .account
            .observe_settled_account_owned(
                &self.policy,
                &self.configuration_sha256,
                &mut self.lease,
                &self.projection,
            )
            .await
            .map_err(DemoDispatchError::Settled)?;
        if self.pump.task.is_finished() || self.pump.events.is_closed() {
            return Err(DemoDispatchError::Stream);
        }
        self.last_account_observation = DemoAccountObservation::new(
            self.policy.symbol.clone(),
            DemoAccountSource::TerminalReconciliation,
            requested_at,
            Utc::now(),
            DemoAccountAmounts {
                wallet_usdt: account.wallet_usdt,
                available_usdt: account.available_usdt,
                isolated_wallet_usdt: account.isolated_wallet,
                position_quantity: account.position_quantity,
            },
        );
        let terminal = Box::new(DemoTerminalReceipt {
            binding: self.strategy_binding(),
            evidence,
            account: account.clone(),
        });
        self.pending = None;
        self.last_settled = Some((id, exchange_id));
        Ok(DemoSessionUpdate::Settled {
            order,
            new_fill_count,
            account,
            terminal,
        })
    }

    /// Local drain completion only. An armed lease must still be retained
    /// for authenticated recovery even if no pending order remains.
    pub fn drain_quiet(&self) -> Result<bool, DemoDispatchError> {
        if !self.draining || self.ended {
            return Err(DemoDispatchError::Ended);
        }
        self.pump.healthy()?;
        Ok(self.pending.is_none() && self.pump.staged.is_none() && self.pump.events.is_empty())
    }

    /// Only a never-armed observation session may release its marker.
    /// An armed session remains unresolved even if currently flat.
    pub async fn finish_read_only(self) -> Result<(), DemoDispatchError> {
        if self.ended
            || self.pending.is_some()
            || self.lease.phase() != FuturesDemoOwnershipPhase::Observing
        {
            return Err(DemoDispatchError::Ended);
        }
        self.pump.quiet()?;
        self.lease
            .finish_read_only()
            .await
            .map_err(|_| DemoDispatchError::Durable)
    }
}

mod control;
pub use control::{DemoCancelOutcome, DemoOperatorSnapshot, DemoOperatorState};

#[cfg(test)]
mod tests {
    #[test]
    fn strategy_binding_pins_owner_epoch_session_and_contract() {
        let binding = DemoSessionBinding {
            owner_sha256: "a".repeat(64),
            epoch: 1,
            session_id: Uuid::new_v4(),
            symbol: "BTCUSDT".into(),
            leverage: 2,
            margin_mode: MarginMode::Isolated,
        };
        assert_eq!(binding, binding.clone());
        let mut different = binding.clone();
        different.session_id = Uuid::new_v4();
        assert_ne!(binding, different);
        let mut different = binding.clone();
        different.epoch += 1;
        assert_ne!(binding, different);
        let mut different = binding.clone();
        different.owner_sha256 = "b".repeat(64);
        assert_ne!(binding, different);
        let mut different = binding.clone();
        different.symbol = "ETHUSDT".into();
        assert_ne!(binding, different);
        let mut different = binding.clone();
        different.leverage = 3;
        assert_ne!(binding, different);
        let mut different = binding.clone();
        different.margin_mode = MarginMode::Cross;
        assert_ne!(binding, different);
    }

    use super::super::settled::SettledTrade;
    use super::*;
    use apexes_core::AssetClass;
    use apexes_strategy::OrderRouting;
    use rust_decimal_macros::dec;
    use serde_json::json;

    const NOW: i64 = 1_800_000_000_000;
    fn now() -> DateTime<Utc> {
        Utc.timestamp_millis_opt(NOW).single().unwrap()
    }
    fn inventory() -> DemoFlatInventory {
        let info:ExchangeInfo=serde_json::from_value(json!({"symbols":[{
            "symbol":"BTCUSDT","pair":"BTCUSDT","contractType":"PERPETUAL","status":"TRADING",
            "baseAsset":"BTC","quoteAsset":"USDT","marginAsset":"USDT",
            "orderTypes":["LIMIT","MARKET"],"timeInForce":["GTC"],"marketTakeBound":"0.30",
            "filters":[
                {"filterType":"PRICE_FILTER","minPrice":"0.1","maxPrice":"1000000","tickSize":"0.1"},
                {"filterType":"LOT_SIZE","minQty":"0.001","maxQty":"100","stepSize":"0.001"},
                {"filterType":"MARKET_LOT_SIZE","minQty":"0.001","maxQty":"10","stepSize":"0.001"},
                {"filterType":"MIN_NOTIONAL","notional":"5"},
                {"filterType":"PERCENT_PRICE","multiplierUp":"1.10","multiplierDown":"0.90"},
                {"filterType":"MAX_NUM_ORDERS","limit":100}
            ]
        }]})).unwrap();
        DemoFlatInventory {
            symbol: "BTCUSDT".into(),
            leverage: 2,
            margin_mode: MarginMode::Isolated,
            wallet_usdt: dec!(200),
            available_usdt: dec!(200),
            exchange_max_notional: dec!(1000),
            credential_fingerprint: "fixture".into(),
            symbol_rules: DemoSymbolRules::select(info, "BTCUSDT").unwrap(),
        }
    }
    fn intent() -> OrderIntent {
        OrderIntent {
            symbol: "BTCUSDT".into(),
            venue: Venue::Binance,
            asset_class: AssetClass::Perpetual,
            side: Side::Buy,
            order_type: OrderType::Market,
            quantity: dec!(0.1),
            price: None,
            stop_price: None,
            leverage: Some(dec!(2)),
            margin_mode: Some(MarginMode::Isolated),
            reduce_only: false,
            execution_algo: None,
            routing: OrderRouting::Fixed,
        }
    }
    fn mark() -> MarkPriceUpdate {
        MarkPriceUpdate {
            symbol: "BTCUSDT".into(),
            venue: Venue::Binance,
            mark_price: dec!(1000),
            timestamp: now(),
            funding: None,
        }
    }
    fn limits() -> DemoDispatchLimits {
        DemoDispatchLimits::new(dec!(150), dec!(250), dec!(0.01)).unwrap()
    }
    fn settled(p: &DemoSettledProjection, available: Decimal) -> DemoSettledAccount {
        DemoSettledAccount {
            wallet_usdt: p.wallet_usdt(),
            position_quantity: p.position_quantity(),
            isolated_wallet: Decimal::ZERO,
            available_usdt: available,
        }
    }
    fn check(
        p: &DemoSettledProjection,
        available: Decimal,
        i: &OrderIntent,
    ) -> Result<Decimal, DemoDispatchError> {
        admit(
            &inventory(),
            p,
            &settled(p, available),
            (limits(), dec!(10)),
            i,
            &mark(),
            now(),
        )
    }
    fn long() -> DemoSettledProjection {
        let mut p = DemoSettledProjection::from_flat(inventory()).unwrap();
        let mut order = make_order(&intent(), now());
        order.exchange_order_id = Some("42".into());
        order.status = OrderStatus::Filled;
        order.filled_quantity = order.quantity;
        p.apply_terminal_order(
            &order,
            &[SettledTrade {
                trade_id: 1,
                quantity: order.quantity,
                price: dec!(1000),
                fee_usdt: dec!(0.1),
                realized_pnl_usdt: Decimal::ZERO,
                time_ms: NOW,
            }],
        )
        .unwrap();
        p
    }
    fn v7_prices() -> crate::futures_demo_rules::DemoMarketPrices {
        crate::futures_demo_rules::DemoMarketPrices {
            reference_close: dec!(1000),
            mark: dec!(1000),
            trade: dec!(1000),
            bid: dec!(999),
            ask: dec!(1001),
        }
    }

    fn v7_account(
        p: &DemoSettledProjection,
        available: Decimal,
        requested_at: DateTime<Utc>,
        received_at: DateTime<Utc>,
    ) -> DemoAccountObservation {
        DemoAccountObservation::new(
            "BTCUSDT".into(),
            DemoAccountSource::TerminalReconciliation,
            requested_at,
            received_at,
            DemoAccountAmounts {
                wallet_usdt: p.wallet_usdt(),
                available_usdt: available,
                isolated_wallet_usdt: Decimal::ZERO,
                position_quantity: p.position_quantity(),
            },
        )
        .unwrap()
    }

    fn v7_flat_preview(
        p: &DemoSettledProjection,
        available: Decimal,
    ) -> Result<DemoV7OpeningPreview, DemoV7PreviewError> {
        preview_v7_flat(
            &inventory(),
            p,
            &v7_account(p, available, now(), now()),
            limits(),
            dec!(100),
            v7_prices(),
            now(),
        )
    }

    #[test]
    fn v7_flat_preview_uses_exact_quantity_and_shared_native_reserve() {
        let p = DemoSettledProjection::from_flat(inventory()).unwrap();
        let preview = v7_flat_preview(&p, dec!(200)).unwrap();
        assert_eq!(preview.sizing.quantity, dec!(0.065));
        assert_eq!(preview.sizing.reference_notional, dec!(65));
        assert_eq!(preview.sizing.conservative_notional, dec!(84.5845));
        assert_eq!(preview.effective_cap_usdt, dec!(120));
        assert_eq!(preview.margin_estimate_usdt, dec!(42.29225));
        assert_eq!(preview.fee_reserve_usdt, dec!(0.845845));
        assert_eq!(preview.required_usdt, dec!(43.138095));
        assert_eq!(preview.available_after_estimate_usdt, dec!(156.861905));
        assert!(!preview.live_execution_authorized);
        // On identical fixture prices the stricter preview is at least
        // as conservative as the real dispatch admission arithmetic.
        let mut hypothetical = intent();
        hypothetical.quantity = preview.sizing.quantity;
        for side in [Side::Buy, Side::Sell] {
            hypothetical.side = side;
            let native = check(&p, dec!(200), &hypothetical).unwrap();
            assert!(preview.sizing.conservative_notional >= native);
        }
        assert_eq!(
            v7_flat_preview(&p, dec!(143.138095))
                .unwrap()
                .available_after_estimate_usdt,
            dec!(100)
        );
        assert_eq!(
            v7_flat_preview(&p, dec!(143.138094)),
            Err(DemoV7PreviewError::Risk)
        );
    }

    #[test]
    fn v7_preview_refuses_nonflat_mismatched_or_excess_collateral() {
        let p = long();
        assert_eq!(
            v7_flat_preview(&p, dec!(200)),
            Err(DemoV7PreviewError::NonFlat)
        );
        let p = DemoSettledProjection::from_flat(inventory()).unwrap();
        assert_eq!(
            v7_flat_preview(&p, dec!(201)),
            Err(DemoV7PreviewError::Risk)
        );
        let mut amounts = v7_account(&p, dec!(200), now(), now()).amounts();
        amounts.wallet_usdt += Decimal::ONE;
        let wrong = DemoAccountObservation::new(
            "BTCUSDT".into(),
            DemoAccountSource::TerminalReconciliation,
            now(),
            now(),
            amounts,
        )
        .unwrap();
        assert_eq!(
            preview_v7_flat(
                &inventory(),
                &p,
                &wrong,
                limits(),
                dec!(100),
                v7_prices(),
                now()
            ),
            Err(DemoV7PreviewError::Account)
        );
        let wrong = DemoAccountObservation::new(
            "ETHUSDT".into(),
            DemoAccountSource::TerminalReconciliation,
            now(),
            now(),
            v7_account(&p, dec!(200), now(), now()).amounts(),
        )
        .unwrap();
        assert_eq!(
            preview_v7_flat(
                &inventory(),
                &p,
                &wrong,
                limits(),
                dec!(100),
                v7_prices(),
                now()
            ),
            Err(DemoV7PreviewError::Scope)
        );
    }

    #[test]
    fn v7_preview_refuses_stale_or_future_reconciliation() {
        let p = DemoSettledProjection::from_flat(inventory()).unwrap();
        for a in [
            v7_account(
                &p,
                dec!(200),
                now() - chrono::TimeDelta::seconds(31),
                now() - chrono::TimeDelta::seconds(1),
            ),
            v7_account(
                &p,
                dec!(200),
                now(),
                now() + chrono::TimeDelta::milliseconds(1),
            ),
        ] {
            assert_eq!(
                preview_v7_flat(
                    &inventory(),
                    &p,
                    &a,
                    limits(),
                    dec!(100),
                    v7_prices(),
                    now()
                ),
                Err(DemoV7PreviewError::Account)
            );
        }
    }

    #[test]
    fn v7_preview_cannot_raise_owner_caps_or_select_other_leverage() {
        let p = DemoSettledProjection::from_flat(inventory()).unwrap();
        let account = v7_account(&p, dec!(200), now(), now());
        let mut inv = inventory();
        inv.exchange_max_notional = dec!(84);
        assert_eq!(
            preview_v7_flat(&inv, &p, &account, limits(), dec!(100), v7_prices(), now()),
            Err(DemoV7PreviewError::Rules(DemoRuleError::MaximumNotional))
        );
        let restricted = DemoDispatchLimits::new(dec!(84), dec!(84), dec!(0.01)).unwrap();
        assert_eq!(
            preview_v7_flat(
                &inventory(),
                &p,
                &account,
                restricted,
                dec!(100),
                v7_prices(),
                now()
            ),
            Err(DemoV7PreviewError::Rules(DemoRuleError::MaximumNotional))
        );
        for (leverage, mode) in [
            (1, MarginMode::Isolated),
            (2, MarginMode::Cross),
            (3, MarginMode::Isolated),
        ] {
            let mut inv = inventory();
            inv.leverage = leverage;
            inv.margin_mode = mode;
            assert_eq!(
                preview_v7_flat(&inv, &p, &account, limits(), dec!(100), v7_prices(), now()),
                Err(DemoV7PreviewError::Scope)
            );
        }
    }

    #[test]
    fn risk_configuration_digest_binds_limits_and_canonical_decimals() {
        let sha = "a".repeat(64);
        let a = limits().configuration_digest(&sha).unwrap();
        let equivalent = DemoDispatchLimits::new(dec!(150.0), dec!(250.00), dec!(0.010)).unwrap();
        assert_eq!(a, equivalent.configuration_digest(&sha).unwrap());
        assert_ne!(
            a,
            DemoDispatchLimits::new(dec!(151), dec!(250), dec!(0.01))
                .unwrap()
                .configuration_digest(&sha)
                .unwrap()
        );
        assert_ne!(a, limits().configuration_digest(&"b".repeat(64)).unwrap());
        assert!(limits().configuration_digest("not-a-digest").is_err());
    }

    #[test]
    fn caps_and_collateral_reserve_are_conservative() {
        let p = DemoSettledProjection::from_flat(inventory()).unwrap();
        assert_eq!(check(&p, dec!(200), &intent()), Ok(dec!(130)));
        assert_eq!(check(&p, dec!(76), &intent()), Err(DemoDispatchError::Risk));
        assert!(DemoDispatchLimits::new(dec!(150), dec!(100), dec!(0.01)).is_err());
        assert!(DemoDispatchLimits::new(dec!(150), dec!(250), dec!(0.001)).is_err());
        let mut i = intent();
        i.quantity = dec!(0.2);
        assert_eq!(
            check(&p, dec!(200), &i),
            Err(DemoDispatchError::Rules(DemoRuleError::MaximumNotional))
        );
    }
    #[test]
    fn reducing_requires_owned_opposing_position_and_no_flip() {
        let p = long();
        let mut i = intent();
        i.side = Side::Sell;
        assert_eq!(check(&p, dec!(200), &i), Err(DemoDispatchError::Risk));
        i.reduce_only = true;
        assert_eq!(check(&p, dec!(20), &i), Ok(dec!(130)));
        i.quantity = dec!(0.101);
        assert_eq!(check(&p, dec!(200), &i), Err(DemoDispatchError::Risk));
        i.quantity = dec!(0.1);
        i.side = Side::Buy;
        assert_eq!(check(&p, dec!(200), &i), Err(DemoDispatchError::Risk));
    }
    #[test]
    fn cumulative_position_cap_is_checked_not_only_order_cap() {
        let p = long();
        let mut i = intent();
        i.quantity = dec!(0.115);
        assert_eq!(check(&p, dec!(200), &i), Ok(dec!(149.5)));
        i.quantity = dec!(0.116);
        assert!(check(&p, dec!(200), &i).is_err());
        let low = DemoDispatchLimits::new(dec!(150), dec!(200), dec!(0.01)).unwrap();
        assert_eq!(
            admit(
                &inventory(),
                &p,
                &settled(&p, dec!(200)),
                (low, dec!(10)),
                &intent(),
                &mark(),
                now()
            ),
            Err(DemoDispatchError::Risk)
        );
    }
    #[test]
    fn only_exact_direct_scope_and_margin_terms_are_admitted() {
        let p = DemoSettledProjection::from_flat(inventory()).unwrap();
        let mut i = intent();
        i.asset_class = AssetClass::Spot;
        assert!(check(&p, dec!(200), &i).is_err());
        i = intent();
        i.leverage = Some(dec!(3));
        assert_eq!(check(&p, dec!(200), &i), Err(DemoDispatchError::Risk));
        i = intent();
        i.quantity = dec!(0.1005);
        assert_eq!(
            check(&p, dec!(200), &i),
            Err(DemoDispatchError::Rules(DemoRuleError::Quantity))
        );
    }
    #[test]
    fn wire_market_and_limit_bind_native_identity_and_protective_flag() {
        let mut i = intent();
        i.side = Side::Sell;
        i.reduce_only = true;
        let order = make_order(&i, now());
        let q = wire_query(&order, NOW).unwrap();
        assert!(q.contains("positionSide=BOTH&type=MARKET&quantity=0.1&reduceOnly=true"));
        assert!(q.contains(&format!("newClientOrderId={}", order.id.0)));
        assert!(!q.contains("price="));
        assert!(!q.contains("leverage"));
        i.order_type = OrderType::Limit;
        i.price = Some(dec!(1000));
        let q = wire_query(&make_order(&i, now()), NOW).unwrap();
        assert!(q.contains("timeInForce=GTC&price=1000"));
    }
    #[test]
    fn wire_rejects_invalid_scope_before_http() {
        let mut order = make_order(&intent(), now());
        order.symbol = "BTCUSDT&reduceOnly=true".into();
        assert!(wire_query(&order, NOW).is_err());
        order = make_order(&intent(), now());
        order.asset_class = AssetClass::Spot;
        assert!(wire_query(&order, NOW).is_err());
        order = make_order(&intent(), now());
        order.exchange_order_id = Some("42".into());
        assert!(wire_query(&order, NOW).is_err());
    }
    #[test]
    fn ack_requires_exact_identity_never_just_http_success() {
        let order = make_order(&intent(), now());
        let ack = json!({"orderId":42,"clientOrderId":order.id.0.to_string(),"symbol":"BTCUSDT","side":"BUY","type":"MARKET",
            "positionSide":"BOTH","reduceOnly":false,"origQty":"0.100","price":"0"});
        assert_eq!(ack_id(ack.to_string().as_bytes(), &order), Some(42));
        for (field, value) in [
            ("reduceOnly", json!(true)),
            ("symbol", json!("ETHUSDT")),
            ("positionSide", json!("LONG")),
            ("origQty", json!("0.101")),
            ("orderId", json!(0)),
            ("clientOrderId", json!("manual")),
            ("price", json!("1")),
        ] {
            let mut bad = ack.clone();
            bad[field] = value;
            assert_eq!(ack_id(bad.to_string().as_bytes(), &order), None);
        }
        let mut bad = ack;
        bad.as_object_mut().unwrap().remove("reduceOnly");
        assert_eq!(ack_id(bad.to_string().as_bytes(), &order), None);
    }
    #[test]
    fn fixed_demo_mark_requires_fresh_exact_symbol() {
        let m = |symbol: &str, price: &str, time: i64| MarkWire {
            symbol: symbol.into(),
            mark_price: price.into(),
            time,
        };
        assert_eq!(
            parse_mark(m("BTCUSDT", "1000", NOW), "BTCUSDT", now())
                .unwrap()
                .mark_price,
            dec!(1000)
        );
        for invalid in [
            m("ETHUSDT", "1000", NOW),
            m("BTCUSDT", "0", NOW),
            m("BTCUSDT", "1000", NOW - 5001),
            m("BTCUSDT", "1000", NOW + 2001),
            m("BTCUSDT", "1e3", NOW),
        ] {
            assert!(parse_mark(invalid, "BTCUSDT", now()).is_err());
        }
    }
    #[tokio::test]
    async fn private_pump_refuses_pending_or_closed_observation_boundary() {
        let (sender, events) = mpsc::channel(1);
        let pump = PrivatePump {
            scope: DemoUserScope::new(
                "DemoApiKeyFixture123456789",
                "BTCUSDT",
                MarginMode::Isolated,
            )
            .unwrap(),
            events,
            staged: None,
            task: tokio::spawn(std::future::pending::<()>()),
        };
        assert_eq!(pump.quiet(), Ok(()));
        sender
            .try_send(DemoPrivateObservation {
                event_ms: NOW,
                transaction_ms: NOW,
                event: DemoPrivateEvent::Account(DemoAccountDelta {
                    reason: DemoAccountReason::Order,
                    balance: None,
                    position: None,
                }),
            })
            .unwrap();
        assert_eq!(pump.quiet(), Err(DemoDispatchError::Pending));
        drop(sender);
        assert_eq!(pump.quiet(), Err(DemoDispatchError::Stream));
    }

    #[test]
    fn submission_guard_refuses_expiry_stop_and_closed_controller() {
        let (tx, rx) = watch::channel(false);
        let guard = SubmissionGuard {
            deadline: Instant::now() + Duration::from_secs(30),
            stop: &rx,
        };
        assert_eq!(check_submission(Some(guard)), Ok(()));
        assert_eq!(
            check_submission(Some(SubmissionGuard {
                deadline: Instant::now(),
                ..guard
            })),
            Err(DemoDispatchError::DecisionDeadline)
        );
        tx.send(true).unwrap();
        assert_eq!(
            check_submission(Some(guard)),
            Err(DemoDispatchError::Draining)
        );
        tx.send(false).unwrap();
        drop(tx);
        assert_eq!(
            check_submission(Some(guard)),
            Err(DemoDispatchError::Draining)
        );
        assert_eq!(check_submission(None), Ok(()));
    }

    #[tokio::test]
    async fn canceled_readiness_and_repeated_staging_do_not_lose_or_reorder_events() {
        let (sender, events) = mpsc::channel(2);
        let mut pump = PrivatePump {
            scope: DemoUserScope::new(
                "DemoApiKeyFixture123456789",
                "BTCUSDT",
                MarginMode::Isolated,
            )
            .unwrap(),
            events,
            staged: None,
            task: tokio::spawn(std::future::pending::<()>()),
        };
        tokio::select! {
            biased;
            _ = pump.stage() => panic!("empty channel staged an event"),
            _ = tokio::task::yield_now() => {},
        }
        assert!(pump.staged.is_none());
        assert_eq!(pump.quiet(), Ok(()));
        for ms in [NOW, NOW + 1] {
            sender
                .try_send(DemoPrivateObservation {
                    event_ms: ms,
                    transaction_ms: ms,
                    event: DemoPrivateEvent::Account(DemoAccountDelta {
                        reason: DemoAccountReason::Order,
                        balance: None,
                        position: None,
                    }),
                })
                .unwrap();
        }
        assert!(pump.stage().await);
        assert!(pump.stage().await);
        assert_eq!(pump.staged.as_ref().unwrap().event_ms, NOW);
        assert_eq!(pump.events.len(), 1);
        assert_eq!(pump.quiet(), Err(DemoDispatchError::Pending));
        assert_eq!(pump.staged.take().unwrap().event_ms, NOW);
        assert!(pump.stage().await);
        assert!(pump.events.is_empty());
        assert_eq!(pump.quiet(), Err(DemoDispatchError::Pending));
        assert_eq!(pump.staged.take().unwrap().event_ms, NOW + 1);
        assert_eq!(pump.quiet(), Ok(()));
    }
}

#[cfg(test)]
mod durable_fixture;
