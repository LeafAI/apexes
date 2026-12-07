//! Strict read-only private order reconciliation. A stream message is
//! a wake-up; the only proposed fills come from a complete bounded
//! authenticated demo REST trade page reconciled to the durable prefix.
//! This module never mutates an order, advances a ledger or opens a session.

use std::collections::HashSet;
use std::time::Duration;

use apexes_core::{Order, OrderId, OrderStatus, OrderType, Side};
use apexes_oms::{
    OrderStore,
    futures_demo_ownership::{
        FuturesDemoOwnershipLease, FuturesDemoOwnershipPhase,
        execution::{FuturesDemoCommitReceipt, FuturesDemoExecution, FuturesDemoTrade},
    },
    store::futures_demo_order_evidence::{FuturesDemoOrderEvidence, MAX_FUTURES_DEMO_TRADES},
};
use chrono::{TimeZone, Utc};
use rust_decimal::Decimal;
use serde::Deserialize;
use uuid::Uuid;

use super::{BinanceFuturesDemoAccount, DemoAccountError, DemoStartupPolicy, exact};
use crate::futures_demo_user_stream::{
    DemoOrderObservation, DemoPrivateEvent, DemoPrivateObservation, DemoUserScope,
};

const DEADLINE: Duration = Duration::from_secs(30);

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum DemoReconciliationError {
    #[error("private stream credential or contract does not match account policy")]
    Scope,
    #[error("private observation requires account-level reconciliation")]
    Account,
    #[error("durable Futures demo order evidence unavailable or invalid")]
    Durable,
    #[error("private event references an unowned client order")]
    Unknown,
    #[error("authenticated demo read failed: {0}")]
    Remote(DemoAccountError),
    #[error("exchange order identity or lifecycle conflicts with durable order")]
    Identity,
    #[error("exchange trade page incomplete or inconsistent")]
    Trades,
    #[error("private event contradicted by authoritative exchange history")]
    Observation,
    #[error("remote or local order evidence changed during observation")]
    Changed,
    #[error("order reconciliation timed out")]
    Timeout,
}
type Error = DemoReconciliationError;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DemoReconciledTrade {
    pub trade_id: i64,
    pub quantity: Decimal,
    pub price: Decimal,
    pub fee: Decimal,
    pub realized_pnl: Decimal,
    pub time_ms: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DemoReconciledOrder {
    pub order_id: OrderId,
    pub exchange_id: i64,
    pub status: OrderStatus,
    pub executed_quantity: Decimal,
    /// Only the strict suffix not yet present in durable OMS rows.
    /// This is a proposal for the future transactional commit path.
    pub new_trades: Vec<DemoReconciledTrade>,
    pub update_time_ms: i64,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct OrderWire {
    symbol: String,
    order_id: i64,
    pub(super) client_order_id: String,
    side: String,
    #[serde(rename = "type")]
    kind: String,
    orig_type: String,
    position_side: String,
    reduce_only: bool,
    close_position: bool,
    orig_qty: String,
    price: String,
    stop_price: String,
    executed_qty: String,
    status: String,
    time: i64,
    update_time: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct RemoteOrder {
    pub(super) exchange_id: i64,
    pub(super) status: OrderStatus,
    pub(super) executed: Decimal,
    pub(super) created_ms: i64,
    pub(super) updated_ms: i64,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct TradeWire {
    id: i64,
    pub(super) order_id: i64,
    symbol: String,
    side: String,
    position_side: String,
    qty: String,
    price: String,
    commission: String,
    commission_asset: String,
    realized_pnl: String,
    time: i64,
}

fn status(raw: &str, filled: Decimal, quantity: Decimal) -> Result<OrderStatus, Error> {
    if filled < Decimal::ZERO || filled > quantity {
        return Err(Error::Identity);
    }
    match raw {
        "NEW" if filled.is_zero() => Ok(OrderStatus::New),
        "PARTIALLY_FILLED" if filled > Decimal::ZERO && filled < quantity => {
            Ok(OrderStatus::PartiallyFilled)
        }
        "FILLED" if filled == quantity => Ok(OrderStatus::Filled),
        "CANCELED" | "EXPIRED" | "EXPIRED_IN_MATCH" if filled < quantity => {
            Ok(OrderStatus::Cancelled)
        }
        _ => Err(Error::Identity),
    }
}

fn wire_side(side: Side) -> &'static str {
    match side {
        Side::Buy => "BUY",
        Side::Sell => "SELL",
    }
}
fn wire_type(kind: OrderType) -> Result<&'static str, Error> {
    match kind {
        OrderType::Market => Ok("MARKET"),
        OrderType::Limit => Ok("LIMIT"),
        _ => Err(Error::Identity),
    }
}

fn lifecycle(earlier: OrderStatus, later: OrderStatus) -> bool {
    match earlier {
        OrderStatus::New => later != OrderStatus::Rejected,
        OrderStatus::PartiallyFilled => matches!(
            later,
            OrderStatus::PartiallyFilled | OrderStatus::Filled | OrderStatus::Cancelled
        ),
        OrderStatus::Filled | OrderStatus::Cancelled => earlier == later,
        OrderStatus::Rejected => false,
    }
}

fn decimal(raw: &str, error: Error) -> Result<Decimal, Error> {
    exact(raw).map_err(|_| error)
}

pub(super) fn remote_order(
    wire: OrderWire,
    local: &Order,
    now_ms: i64,
) -> Result<RemoteOrder, Error> {
    let expected_kind = wire_type(local.order_type)?;
    let quantity = decimal(&wire.orig_qty, Error::Identity)?;
    let price = decimal(&wire.price, Error::Identity)?;
    let stop = decimal(&wire.stop_price, Error::Identity)?;
    let executed = decimal(&wire.executed_qty, Error::Identity)?;
    let state = status(&wire.status, executed, quantity)?;
    if wire.symbol != local.symbol
        || wire.client_order_id != local.id.0.to_string()
        || wire.order_id <= 0
        || local
            .exchange_order_id
            .as_ref()
            .is_some_and(|id| id != &wire.order_id.to_string())
        || wire.side != wire_side(local.side)
        || wire.kind != expected_kind
        || wire.orig_type != expected_kind
        || wire.position_side != "BOTH"
        || wire.close_position
        || wire.reduce_only != local.reduce_only
        || quantity != local.quantity
        || price != local.price.unwrap_or(Decimal::ZERO)
        || !stop.is_zero()
        || executed < local.filled_quantity
        || !lifecycle(local.status, state)
        || (matches!(local.status, OrderStatus::Filled | OrderStatus::Cancelled)
            && executed != local.filled_quantity)
        || wire.time <= 0
        || wire.update_time < wire.time
        || wire.update_time > now_ms.saturating_add(2000)
        || wire.time < local.created_at.timestamp_millis().saturating_sub(2000)
    {
        return Err(Error::Identity);
    }
    Ok(RemoteOrder {
        exchange_id: wire.order_id,
        status: state,
        executed,
        created_ms: wire.time,
        updated_ms: wire.update_time,
    })
}

/// Mutation ACK is not authoritative trade history, even when it
/// reports a terminal status. Only return the verified identity.
pub(super) fn cancellation_ack(body: &[u8], order: &Order, exchange_id: i64, now_ms: i64) -> bool {
    let Ok(wire) = serde_json::from_slice::<OrderWire>(body) else {
        return false;
    };
    remote_order(wire, order, now_ms)
        .is_ok_and(|r| r.exchange_id == exchange_id && r.status == OrderStatus::Cancelled)
}

pub(super) fn remote_trades(
    rows: Vec<TradeWire>,
    local: &Order,
    remote: &RemoteOrder,
) -> Result<Vec<DemoReconciledTrade>, Error> {
    // No paging conjecture: a full-sized page could have omitted trades.
    if rows.len() >= MAX_FUTURES_DEMO_TRADES {
        return Err(Error::Trades);
    }
    let mut seen = HashSet::new();
    let mut trades = Vec::with_capacity(rows.len());
    let mut total = Decimal::ZERO;
    for row in rows {
        let quantity = decimal(&row.qty, Error::Trades)?;
        let price = decimal(&row.price, Error::Trades)?;
        let fee = decimal(&row.commission, Error::Trades)?;
        let pnl = decimal(&row.realized_pnl, Error::Trades)?;
        if row.id <= 0
            || !seen.insert(row.id)
            || row.order_id != remote.exchange_id
            || row.symbol != local.symbol
            || row.side != wire_side(local.side)
            || row.position_side != "BOTH"
            || row.commission_asset != "USDT"
            || quantity <= Decimal::ZERO
            || price <= Decimal::ZERO
            || fee < Decimal::ZERO
            || row.time < remote.created_ms
            || row.time > remote.updated_ms
            || Utc.timestamp_millis_opt(row.time).single().is_none()
            || local.price.is_some_and(|limit| match local.side {
                Side::Buy => price > limit,
                Side::Sell => price < limit,
            })
        {
            return Err(Error::Trades);
        }
        total = total.checked_add(quantity).ok_or(Error::Trades)?;
        trades.push(DemoReconciledTrade {
            trade_id: row.id,
            quantity,
            price,
            fee,
            realized_pnl: pnl,
            time_ms: row.time,
        });
    }
    if total != remote.executed {
        return Err(Error::Trades);
    }
    trades.sort_by_key(|t| t.trade_id);
    if trades
        .windows(2)
        .any(|pair| pair[0].time_ms > pair[1].time_ms)
    {
        return Err(Error::Trades);
    }
    Ok(trades)
}

pub(super) fn compare_prefix(
    local: &FuturesDemoOrderEvidence,
    trades: &[DemoReconciledTrade],
) -> Result<usize, Error> {
    if local.fills.len() > trades.len() {
        return Err(Error::Trades);
    }
    for (known, observed) in local.fills.iter().zip(trades) {
        if known.exchange_trade_id != observed.trade_id
            || known.fill.quantity != observed.quantity
            || known.fill.price != observed.price
            || known.fill.fee != observed.fee
            || known
                .realized_pnl_usdt
                .is_some_and(|p| p != observed.realized_pnl)
            || known.fill.filled_at.timestamp_millis() != observed.time_ms
        {
            return Err(Error::Trades);
        }
    }
    Ok(local.fills.len())
}

fn verify_order_event(
    event: &DemoOrderObservation,
    local: &Order,
    remote: &RemoteOrder,
    trades: &[DemoReconciledTrade],
    event_ms: i64,
) -> Result<(), Error> {
    if event.symbol != local.symbol
        || event.client_id != local.id.0
        || event.exchange_id != remote.exchange_id
        || event.side != local.side
        || event.order_type != local.order_type
        || event.reduce_only != local.reduce_only
        || event.original_quantity != local.quantity
        || event.limit_price != local.price
        || event.cumulative_quantity < Decimal::ZERO
        || event.cumulative_quantity > remote.executed
        || !match event.status {
            OrderStatus::New => event.cumulative_quantity.is_zero(),
            OrderStatus::PartiallyFilled => {
                event.cumulative_quantity > Decimal::ZERO
                    && event.cumulative_quantity < local.quantity
            }
            OrderStatus::Filled => event.cumulative_quantity == local.quantity,
            OrderStatus::Cancelled => event.cumulative_quantity < local.quantity,
            OrderStatus::Rejected => false,
        }
        || !lifecycle(event.status, remote.status)
        || (matches!(event.status, OrderStatus::Filled | OrderStatus::Cancelled)
            && event.cumulative_quantity != remote.executed)
    {
        return Err(Error::Observation);
    }
    if let Some(fill) = &event.fill {
        let mut cumulative = Decimal::ZERO;
        let mut matched = false;
        for trade in trades {
            cumulative = cumulative
                .checked_add(trade.quantity)
                .ok_or(Error::Trades)?;
            if trade.trade_id == fill.trade_id {
                matched = trade.quantity == fill.quantity
                    && trade.price == fill.price
                    && trade.fee == fill.fee
                    && fill.fee_asset == "USDT"
                    && trade.realized_pnl == fill.realized_pnl
                    && trade.time_ms <= event_ms
                    && cumulative == event.cumulative_quantity;
                break;
            }
        }
        if !matched
            || !matches!(
                event.status,
                OrderStatus::PartiallyFilled | OrderStatus::Filled
            )
        {
            return Err(Error::Observation);
        }
    } else if !matches!(event.status, OrderStatus::New | OrderStatus::Cancelled)
        || (event.status == OrderStatus::New && !event.cumulative_quantity.is_zero())
    {
        return Err(Error::Observation);
    }
    Ok(())
}

fn observation_identity(observation: &DemoPrivateObservation) -> Result<Uuid, Error> {
    match &observation.event {
        DemoPrivateEvent::Order(order) => Ok(order.client_id),
        DemoPrivateEvent::TradeHint { client_id, .. } => Ok(*client_id),
        DemoPrivateEvent::Account(_) => Err(Error::Account),
    }
}

fn reconcile(
    local: &FuturesDemoOrderEvidence,
    remote: RemoteOrder,
    trades: Vec<DemoReconciledTrade>,
    observation: &DemoPrivateObservation,
) -> Result<DemoReconciledOrder, Error> {
    if observation.event_ms < remote.created_ms
        || observation.transaction_ms <= 0
        || observation.transaction_ms > observation.event_ms
    {
        return Err(Error::Observation);
    }
    match &observation.event {
        DemoPrivateEvent::Order(event) => {
            verify_order_event(event, &local.order, &remote, &trades, observation.event_ms)?
        }
        DemoPrivateEvent::TradeHint {
            client_id,
            exchange_id,
            trade_id,
        } => {
            if *client_id != local.order.id.0
                || *exchange_id != remote.exchange_id
                || !trades
                    .iter()
                    .any(|t| t.trade_id == *trade_id && t.time_ms <= observation.event_ms)
            {
                return Err(Error::Observation);
            }
        }
        DemoPrivateEvent::Account(_) => return Err(Error::Account),
    }
    propose(local, remote, trades)
}

fn propose(
    local: &FuturesDemoOrderEvidence,
    remote: RemoteOrder,
    trades: Vec<DemoReconciledTrade>,
) -> Result<DemoReconciledOrder, Error> {
    let prefix = compare_prefix(local, &trades)?;
    Ok(DemoReconciledOrder {
        order_id: local.order.id,
        exchange_id: remote.exchange_id,
        status: remote.status,
        executed_quantity: remote.executed,
        new_trades: trades.into_iter().skip(prefix).collect(),
        update_time_ms: remote.updated_ms,
    })
}

enum EvidenceSource<'a> {
    Unbound(&'a OrderStore),
    Owned(&'a mut FuturesDemoOwnershipLease),
}

impl EvidenceSource<'_> {
    async fn read(
        &mut self,
        id: OrderId,
        policy: &DemoStartupPolicy,
    ) -> Result<Option<FuturesDemoOrderEvidence>, Error> {
        match self {
            Self::Unbound(store) => store
                .futures_demo_order_evidence(
                    id,
                    &policy.symbol,
                    policy.leverage,
                    policy.margin_mode,
                )
                .await
                .map_err(|_| Error::Durable),
            Self::Owned(lease) => lease
                .read_oms_order_evidence(id)
                .await
                .map_err(|_| Error::Durable),
        }
    }
}

impl BinanceFuturesDemoAccount {
    /// Reconcile a private order observation against independently read
    /// durable local identity, two matching authenticated order reads and
    /// one complete bounded trade page. Recheck the durable evidence
    /// after REST. A hint or push is never itself a fill source.
    ///
    /// The caller must provide the selected product-owned OMS store and
    /// continuous private-stream scope. This read-only proposal does not
    /// establish writer authority, position/balance reconciliation or
    /// permission to commit executions.
    pub async fn reconcile_private_order(
        &self,
        scope: &DemoUserScope,
        policy: &DemoStartupPolicy,
        store: &OrderStore,
        observation: &DemoPrivateObservation,
    ) -> Result<DemoReconciledOrder, Error> {
        self.reconcile_private_order_with_source(
            scope,
            policy,
            EvidenceSource::Unbound(store),
            observation,
        )
        .await
        .map(|(_, proposal)| proposal)
    }

    /// The product-owned counterpart reads both durable prefixes on the
    /// actual leased connection, checking ownership and catalog identity
    /// before and after each read. It never adopts a caller-selected pool.
    pub async fn reconcile_private_order_owned(
        &self,
        scope: &DemoUserScope,
        policy: &DemoStartupPolicy,
        configuration_sha256: &str,
        lease: &mut FuturesDemoOwnershipLease,
        observation: &DemoPrivateObservation,
    ) -> Result<DemoReconciledOrder, Error> {
        let owner = self
            .ownership_identity(policy, configuration_sha256)
            .map_err(|_| Error::Scope)?;
        if lease.owner() != &owner
            || lease.phase() != FuturesDemoOwnershipPhase::ExecutionUnresolved
        {
            return Err(Error::Scope);
        }
        self.reconcile_private_order_with_source(
            scope,
            policy,
            EvidenceSource::Owned(lease),
            observation,
        )
        .await
        .map(|(_, proposal)| proposal)
    }

    /// Reconcile and commit without losing the exact read prefix across
    /// the authenticated REST seam. No exchange mutation is made.
    pub async fn reconcile_and_commit_private_order(
        &self,
        scope: &DemoUserScope,
        policy: &DemoStartupPolicy,
        configuration_sha256: &str,
        lease: &mut FuturesDemoOwnershipLease,
        observation: &DemoPrivateObservation,
    ) -> Result<FuturesDemoCommitReceipt, Error> {
        let owner = self
            .ownership_identity(policy, configuration_sha256)
            .map_err(|_| Error::Scope)?;
        if lease.owner() != &owner
            || lease.phase() != FuturesDemoOwnershipPhase::ExecutionUnresolved
        {
            return Err(Error::Scope);
        }
        let (local, proposal) = self
            .reconcile_private_order_with_source(
                scope,
                policy,
                EvidenceSource::Owned(&mut *lease),
                observation,
            )
            .await?;
        Self::commit_proposal(lease, &local, proposal).await
    }

    /// Authenticated explicit lookup of a *known local* order. No
    /// fabricated stream event, no inference from not-found/HTTP errors.
    /// Requires the actual writer, bound stream scope, and optional
    /// previously verified exchange ID. Never queries another UUID.
    pub(super) async fn lookup_and_commit_owned_order(
        &self,
        scope: &DemoUserScope,
        policy: &DemoStartupPolicy,
        configuration_sha256: &str,
        lease: &mut FuturesDemoOwnershipLease,
        id: OrderId,
        exchange_id: Option<i64>,
    ) -> Result<FuturesDemoCommitReceipt, Error> {
        let owner = self
            .ownership_identity(policy, configuration_sha256)
            .map_err(|_| Error::Scope)?;
        if lease.owner() != &owner
            || !lease.is_oms_writer()
            || lease.phase() != FuturesDemoOwnershipPhase::ExecutionUnresolved
            || !scope.matches_identity(&policy.symbol, policy.margin_mode, &self.fingerprint)
            || id.0.is_nil()
            || exchange_id.is_some_and(|n| n <= 0)
        {
            return Err(Error::Scope);
        }
        let (local, proposal) = self
            .reconcile_order_with_source(
                policy,
                EvidenceSource::Owned(&mut *lease),
                id,
                None,
                exchange_id,
            )
            .await?;
        Self::commit_proposal(lease, &local, proposal).await
    }

    async fn commit_proposal(
        lease: &mut FuturesDemoOwnershipLease,
        local: &FuturesDemoOrderEvidence,
        proposal: DemoReconciledOrder,
    ) -> Result<FuturesDemoCommitReceipt, Error> {
        let batch = FuturesDemoExecution {
            order_id: proposal.order_id,
            exchange_id: proposal.exchange_id,
            status: proposal.status,
            executed_quantity: proposal.executed_quantity,
            update_time_ms: proposal.update_time_ms,
            new_trades: proposal
                .new_trades
                .into_iter()
                .map(|t| FuturesDemoTrade {
                    trade_id: t.trade_id,
                    quantity: t.quantity,
                    price: t.price,
                    fee_usdt: t.fee,
                    realized_pnl_usdt: t.realized_pnl,
                    time_ms: t.time_ms,
                })
                .collect(),
        };
        lease
            .commit_oms_execution(local, &batch)
            .await
            .map_err(|_| Error::Durable)
    }

    async fn reconcile_private_order_with_source(
        &self,
        scope: &DemoUserScope,
        policy: &DemoStartupPolicy,
        source: EvidenceSource<'_>,
        observation: &DemoPrivateObservation,
    ) -> Result<(FuturesDemoOrderEvidence, DemoReconciledOrder), Error> {
        if !scope.matches_identity(&policy.symbol, policy.margin_mode, &self.fingerprint) {
            return Err(Error::Scope);
        }
        let id = observation_identity(observation)?;
        let now = Utc::now().timestamp_millis();
        if id.is_nil()
            || observation.transaction_ms <= 0
            || observation.event_ms > now.saturating_add(2000)
            || observation.transaction_ms > observation.event_ms
            || observation.transaction_ms < now.saturating_sub(30_000)
        {
            return Err(Error::Observation);
        }
        self.reconcile_order_with_source(policy, source, OrderId(id), Some(observation), None)
            .await
    }

    async fn reconcile_order_with_source(
        &self,
        policy: &DemoStartupPolicy,
        mut source: EvidenceSource<'_>,
        order_id: OrderId,
        observation: Option<&DemoPrivateObservation>,
        expected_exchange_id: Option<i64>,
    ) -> Result<(FuturesDemoOrderEvidence, DemoReconciledOrder), Error> {
        let id = order_id.0;
        tokio::time::timeout(DEADLINE,async{
            let local=source.read(OrderId(id),policy).await?.ok_or(Error::Unknown)?;
            let query=|timestamp|format!("symbol={}&origClientOrderId={id}&timestamp={timestamp}&recvWindow=5000",policy.symbol);
            let first:OrderWire=self.read_signed_query("/fapi/v1/order",query)
                .await.map_err(Error::Remote)?;
            let first=remote_order(first,&local.order,Utc::now().timestamp_millis())?;
            if expected_exchange_id.is_some_and(|n|n!=first.exchange_id){return Err(Error::Identity);}
            let rows:Vec<TradeWire>=self.read_signed_query("/fapi/v1/userTrades",|timestamp|
                format!("symbol={}&orderId={}&limit={MAX_FUTURES_DEMO_TRADES}&timestamp={timestamp}&recvWindow=5000",policy.symbol,first.exchange_id))
                .await.map_err(Error::Remote)?;
            let trades=remote_trades(rows,&local.order,&first)?;
            let second:OrderWire=self.read_signed_query("/fapi/v1/order",query)
                .await.map_err(Error::Remote)?;
            let second=remote_order(second,&local.order,Utc::now().timestamp_millis())?;
            if first!=second{return Err(Error::Changed);}
            let after=source.read(OrderId(id),policy).await?.ok_or(Error::Changed)?;
            if local!=after{return Err(Error::Changed);}
            let proposal=match observation {
                Some(observation)=>reconcile(&local,second,trades,observation)?,
                None=>propose(&local,second,trades)?,
            };
            Ok((local,proposal))
        }).await.map_err(|_|Error::Timeout)?
    }
}

/// Exact authenticated recovery lookup of a known durable order, no
/// private event fabricated and no mutation/commit. Full page and two
/// matching order reads are required, including explicit PnL prefix.
pub(super) async fn audit_known_order(
    account: &BinanceFuturesDemoAccount,
    policy: &DemoStartupPolicy,
    local: &FuturesDemoOrderEvidence,
) -> Result<DemoReconciledOrder, Error> {
    if local.order.symbol != policy.symbol
        || local.order.id.0.is_nil()
        || local.fills.iter().any(|f| f.realized_pnl_usdt.is_none())
    {
        return Err(Error::Durable);
    }
    let id = local.order.id.0;
    tokio::time::timeout(DEADLINE,async{
        let query=|timestamp|format!("symbol={}&origClientOrderId={id}&timestamp={timestamp}&recvWindow=5000",policy.symbol);
        let first:OrderWire=account.read_signed_query("/fapi/v1/order",query).await.map_err(Error::Remote)?;
        let first=remote_order(first,&local.order,Utc::now().timestamp_millis())?;
        let rows:Vec<TradeWire>=account.read_signed_query("/fapi/v1/userTrades",|timestamp|
            format!("symbol={}&orderId={}&limit={MAX_FUTURES_DEMO_TRADES}&timestamp={timestamp}&recvWindow=5000",policy.symbol,first.exchange_id))
            .await.map_err(Error::Remote)?;
        let trades=remote_trades(rows,&local.order,&first)?;
        let second:OrderWire=account.read_signed_query("/fapi/v1/order",query).await.map_err(Error::Remote)?;
        let second=remote_order(second,&local.order,Utc::now().timestamp_millis())?;
        if first!=second{return Err(Error::Changed);}
        let prefix=compare_prefix(local,&trades)?;
        Ok(DemoReconciledOrder{
            order_id:local.order.id,exchange_id:second.exchange_id,status:second.status,
            executed_quantity:second.executed,new_trades:trades.into_iter().skip(prefix).collect(),
            update_time_ms:second.updated_ms,
        })
    }).await.map_err(|_|Error::Timeout)?
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::futures_demo_user_stream::{
        DemoAccountDelta, DemoAccountReason, DemoFillObservation,
    };
    use apexes_core::{AssetClass, Fill, FillId, MarginMode, Venue};
    use apexes_oms::{SubmissionState, store::futures_demo_order_evidence::FuturesDemoDurableFill};
    use rust_decimal_macros::dec;
    use serde_json::{Value, json};

    const NOW: i64 = 1_800_000_000_000;

    fn local() -> FuturesDemoOrderEvidence {
        let id = OrderId(Uuid::new_v4());
        let time = Utc.timestamp_millis_opt(NOW - 100).single().unwrap();
        let order = Order {
            reduce_only: true,
            id,
            exchange_order_id: Some("42".into()),
            symbol: "BTCUSDT".into(),
            venue: Venue::Binance,
            asset_class: AssetClass::Perpetual,
            side: Side::Sell,
            order_type: OrderType::Limit,
            quantity: dec!(3),
            price: Some(dec!(100)),
            stop_price: None,
            leverage: Some(dec!(2)),
            margin_mode: Some(MarginMode::Isolated),
            filled_quantity: dec!(1),
            status: OrderStatus::PartiallyFilled,
            created_at: time,
            updated_at: time,
        };
        let fill = Fill {
            id: FillId(Uuid::new_v4()),
            order_id: id,
            symbol: order.symbol.clone(),
            venue: order.venue,
            side: order.side,
            price: dec!(101),
            quantity: dec!(1),
            fee: dec!(0.01),
            fee_currency: Some("USDT".into()),
            filled_at: Utc.timestamp_millis_opt(NOW - 80).single().unwrap(),
            leverage: order.leverage,
            margin_mode: order.margin_mode,
        };
        FuturesDemoOrderEvidence {
            order,
            submission: SubmissionState::Accepted,
            fills: vec![FuturesDemoDurableFill {
                exchange_trade_id: 13,
                fill,
                realized_pnl_usdt: None,
            }],
        }
    }

    fn order_wire(local: &Order) -> Value {
        json!({"symbol":"BTCUSDT","orderId":42,"clientOrderId":local.id.0.to_string(),"side":"SELL",
            "type":"LIMIT","origType":"LIMIT","positionSide":"BOTH","reduceOnly":true,"closePosition":false,
            "origQty":"3","price":"100","stopPrice":"0","executedQty":"2","status":"PARTIALLY_FILLED",
            "time":NOW-100,"updateTime":NOW-20})
    }

    fn trade_wire(id: i64, time: i64) -> Value {
        json!({"id":id,"orderId":42,"symbol":"BTCUSDT","side":"SELL","positionSide":"BOTH",
            "qty":"1","price":"101","commission":"0.01","commissionAsset":"USDT","realizedPnl":"-0.5","time":time})
    }

    fn remote(l: &FuturesDemoOrderEvidence) -> RemoteOrder {
        remote_order(
            serde_json::from_value(order_wire(&l.order)).unwrap(),
            &l.order,
            NOW,
        )
        .unwrap()
    }

    fn trades(l: &FuturesDemoOrderEvidence, r: &RemoteOrder) -> Vec<DemoReconciledTrade> {
        remote_trades(
            vec![
                serde_json::from_value(trade_wire(15, NOW - 30)).unwrap(),
                serde_json::from_value(trade_wire(13, NOW - 80)).unwrap(),
            ],
            &l.order,
            r,
        )
        .unwrap()
    }

    fn observation(l: &FuturesDemoOrderEvidence) -> DemoPrivateObservation {
        DemoPrivateObservation {
            event_ms: NOW - 10,
            transaction_ms: NOW - 30,
            event: DemoPrivateEvent::Order(DemoOrderObservation {
                symbol: l.order.symbol.clone(),
                client_id: l.order.id.0,
                exchange_id: 42,
                side: Side::Sell,
                order_type: OrderType::Limit,
                reduce_only: true,
                status: OrderStatus::PartiallyFilled,
                original_quantity: dec!(3),
                limit_price: Some(dec!(100)),
                cumulative_quantity: dec!(2),
                fill: Some(DemoFillObservation {
                    trade_id: 15,
                    quantity: dec!(1),
                    price: dec!(101),
                    fee: dec!(0.01),
                    fee_asset: "USDT".into(),
                    realized_pnl: dec!(-0.5),
                }),
            }),
        }
    }

    #[test]
    fn explicit_lookup_uses_exact_prefix_without_synthetic_private_event() {
        let l = local();
        let r = remote(&l);
        let t = trades(&l, &r);
        assert_eq!(
            propose(&l, r.clone(), t.clone()),
            reconcile(&l, r, t, &observation(&l))
        );
    }

    #[test]
    fn cancellation_ack_requires_full_identity_and_terminal_status() {
        let l = local();
        let mut wire = order_wire(&l.order);
        assert!(!cancellation_ack(
            wire.to_string().as_bytes(),
            &l.order,
            42,
            NOW
        ));
        wire["status"] = json!("CANCELED");
        assert!(cancellation_ack(
            wire.to_string().as_bytes(),
            &l.order,
            42,
            NOW
        ));
        assert!(!cancellation_ack(
            wire.to_string().as_bytes(),
            &l.order,
            43,
            NOW
        ));
        for (field, value) in [
            ("symbol", json!("ETHUSDT")),
            ("clientOrderId", json!("manual")),
            ("orderId", json!(0)),
            ("reduceOnly", json!(false)),
            ("closePosition", json!(true)),
            ("positionSide", json!("SHORT")),
            ("origQty", json!("4")),
            ("executedQty", json!("0")),
            ("price", json!("101")),
            ("updateTime", json!(NOW + 2001)),
            ("status", json!("FILLED")),
        ] {
            let mut bad = wire.clone();
            bad[field] = value;
            assert!(
                !cancellation_ack(bad.to_string().as_bytes(), &l.order, 42, NOW),
                "{field}"
            );
        }
        wire.as_object_mut().unwrap().remove("reduceOnly");
        assert!(!cancellation_ack(
            wire.to_string().as_bytes(),
            &l.order,
            42,
            NOW
        ));
    }

    #[test]
    fn cancel_lookup_cannot_rewrite_committed_trade_prefix() {
        let mut l = local();
        let mut wire = order_wire(&l.order);
        wire["status"] = json!("CANCELED");
        let r = remote_order(serde_json::from_value(wire).unwrap(), &l.order, NOW).unwrap();
        let t = trades(&l, &r);
        let p = propose(&l, r.clone(), t.clone()).unwrap();
        assert_eq!(p.status, OrderStatus::Cancelled);
        assert_eq!(p.executed_quantity, dec!(2));
        assert_eq!(p.new_trades.len(), 1);
        l.fills[0].realized_pnl_usdt = Some(dec!(7));
        assert_eq!(propose(&l, r, t), Err(Error::Trades));
    }

    #[test]
    fn exact_authenticated_suffix_excludes_durable_trades() {
        let l = local();
        let r = remote(&l);
        let t = trades(&l, &r);
        let result = reconcile(&l, r, t, &observation(&l)).unwrap();
        assert_eq!(result.exchange_id, 42);
        assert_eq!(result.executed_quantity, dec!(2));
        assert_eq!(result.new_trades.len(), 1);
        assert_eq!(result.new_trades[0].trade_id, 15);
        assert_eq!(result.new_trades[0].realized_pnl, dec!(-0.5));
    }

    #[test]
    fn exact_replay_proposes_no_duplicate_fill() {
        let mut l = local();
        let mut next = l.fills[0].clone();
        next.exchange_trade_id = 15;
        next.fill.id = FillId(Uuid::new_v4());
        next.fill.filled_at = Utc.timestamp_millis_opt(NOW - 30).single().unwrap();
        l.fills.push(next);
        l.order.filled_quantity = dec!(2);
        let r = remote(&l);
        let t = trades(&l, &r);
        assert!(
            reconcile(&l, r, t, &observation(&l))
                .unwrap()
                .new_trades
                .is_empty()
        );
    }

    #[test]
    fn remote_identity_must_match_every_protective_field() {
        let l = local();
        for (field, value) in [
            ("reduceOnly", json!(false)),
            ("closePosition", json!(true)),
            ("orderId", json!(43)),
            ("clientOrderId", json!("manual")),
            ("symbol", json!("ETHUSDT")),
            ("side", json!("BUY")),
            ("origType", json!("STOP")),
            ("type", json!("MARKET")),
            ("positionSide", json!("SHORT")),
            ("origQty", json!("4")),
            ("price", json!("99")),
            ("stopPrice", json!("1")),
            ("executedQty", json!("0")),
            ("status", json!("NEW")),
            ("updateTime", json!(NOW + 2001)),
        ] {
            let mut raw = order_wire(&l.order);
            raw[field] = value;
            assert_eq!(
                remote_order(serde_json::from_value(raw).unwrap(), &l.order, NOW),
                Err(Error::Identity),
                "{field}"
            );
        }
    }

    #[test]
    fn ambiguous_submission_resolves_only_matching_client_identity() {
        let mut l = local();
        l.order.exchange_order_id = None;
        l.order.filled_quantity = Decimal::ZERO;
        l.order.status = OrderStatus::New;
        l.submission = SubmissionState::Uncertain;
        l.fills.clear();
        let r = remote(&l);
        let t = trades(&l, &r);
        assert_eq!(
            reconcile(&l, r, t, &observation(&l))
                .unwrap()
                .new_trades
                .len(),
            2
        );
        let mut raw = order_wire(&l.order);
        raw["clientOrderId"] = json!(Uuid::new_v4().to_string());
        assert_eq!(
            remote_order(serde_json::from_value(raw).unwrap(), &l.order, NOW),
            Err(Error::Identity)
        );
    }

    #[test]
    fn truncated_missing_duplicate_or_foreign_trade_pages_are_refused() {
        let l = local();
        let r = remote(&l);
        for (field, value) in [
            ("orderId", json!(43)),
            ("symbol", json!("ETHUSDT")),
            ("side", json!("BUY")),
            ("positionSide", json!("SHORT")),
            ("commissionAsset", json!("BNB")),
            ("commission", json!("-0.1")),
            ("qty", json!("0")),
            ("price", json!("99")),
            ("time", json!(NOW)),
        ] {
            let mut raw = trade_wire(15, NOW - 30);
            raw[field] = value;
            let rows = vec![
                serde_json::from_value(trade_wire(13, NOW - 80)).unwrap(),
                serde_json::from_value(raw).unwrap(),
            ];
            assert_eq!(
                remote_trades(rows, &l.order, &r),
                Err(Error::Trades),
                "{field}"
            );
        }
        let rows = vec![serde_json::from_value(trade_wire(13, NOW - 80)).unwrap()];
        assert_eq!(remote_trades(rows, &l.order, &r), Err(Error::Trades));
        let rows = (0..2)
            .map(|_| serde_json::from_value(trade_wire(13, NOW - 80)).unwrap())
            .collect();
        assert_eq!(remote_trades(rows, &l.order, &r), Err(Error::Trades));
        let rows = (0..1000)
            .map(|i| serde_json::from_value(trade_wire(i + 1, NOW - 80)).unwrap())
            .collect();
        assert_eq!(remote_trades(rows, &l.order, &r), Err(Error::Trades));
    }

    #[test]
    fn stream_fill_must_match_authoritative_trade_and_prefix() {
        let l = local();
        for variant in 0..6 {
            let mut obs = observation(&l);
            let DemoPrivateEvent::Order(event) = &mut obs.event else {
                unreachable!()
            };
            let fill = event.fill.as_mut().unwrap();
            match variant {
                0 => fill.trade_id = 99,
                1 => fill.realized_pnl = dec!(5),
                2 => fill.fee = dec!(0.02),
                3 => event.cumulative_quantity = dec!(1),
                4 => event.reduce_only = false,
                _ => event.exchange_id = 43,
            }
            let r = remote(&l);
            let t = trades(&l, &r);
            assert_eq!(reconcile(&l, r, t, &obs), Err(Error::Observation));
        }
    }

    #[test]
    fn earlier_trade_event_can_reconcile_later_authoritative_prefix() {
        let l = local();
        let mut obs = observation(&l);
        let DemoPrivateEvent::Order(event) = &mut obs.event else {
            unreachable!()
        };
        event.cumulative_quantity = dec!(1);
        event.fill.as_mut().unwrap().trade_id = 13;
        obs.event_ms = NOW - 60;
        obs.transaction_ms = NOW - 80;
        let r = remote(&l);
        let t = trades(&l, &r);
        let result = reconcile(&l, r, t, &obs).unwrap();
        assert_eq!(result.executed_quantity, dec!(2));
        assert_eq!(result.new_trades[0].trade_id, 15);
    }

    #[test]
    fn trade_hint_requires_owned_matching_trade_and_is_not_a_second_fill() {
        let l = local();
        let mut obs = observation(&l);
        obs.event = DemoPrivateEvent::TradeHint {
            client_id: l.order.id.0,
            exchange_id: 42,
            trade_id: 13,
        };
        let r = remote(&l);
        let t = trades(&l, &r);
        assert_eq!(
            reconcile(&l, r, t, &obs).unwrap().new_trades[0].trade_id,
            15
        );
        obs.event = DemoPrivateEvent::TradeHint {
            client_id: l.order.id.0,
            exchange_id: 42,
            trade_id: 999,
        };
        let r = remote(&l);
        let t = trades(&l, &r);
        assert_eq!(reconcile(&l, r, t, &obs), Err(Error::Observation));
    }

    #[test]
    fn committed_realized_pnl_is_immutable_prefix_evidence() {
        let mut l = local();
        let r = remote(&l);
        let trades = trades(&l, &r);
        l.fills[0].realized_pnl_usdt = Some(dec!(-0.5));
        assert_eq!(compare_prefix(&l, &trades), Ok(1));
        l.fills[0].realized_pnl_usdt = Some(dec!(0));
        assert_eq!(compare_prefix(&l, &trades), Err(Error::Trades));
    }

    #[test]
    fn durable_prefix_cannot_be_rewritten_or_reordered() {
        let mut l = local();
        l.fills[0].fill.fee = dec!(0.02);
        let r = remote(&l);
        let t = trades(&l, &r);
        assert_eq!(reconcile(&l, r, t, &observation(&l)), Err(Error::Trades));
        l.fills[0].fill.fee = dec!(0.01);
        l.fills[0].exchange_trade_id = 15;
        let r = remote(&l);
        let t = trades(&l, &r);
        assert_eq!(reconcile(&l, r, t, &observation(&l)), Err(Error::Trades));
    }

    #[test]
    fn account_events_cannot_be_silently_discarded_as_order_updates() {
        let obs = DemoPrivateObservation {
            event_ms: NOW,
            transaction_ms: NOW - 1,
            event: DemoPrivateEvent::Account(DemoAccountDelta {
                reason: DemoAccountReason::Funding,
                balance: None,
                position: None,
            }),
        };
        assert_eq!(observation_identity(&obs), Err(Error::Account));
    }

    #[test]
    fn terminal_order_cannot_regress_or_gain_new_quantity() {
        let mut l = local();
        l.order.status = OrderStatus::Cancelled;
        let mut raw = order_wire(&l.order);
        assert_eq!(
            remote_order(serde_json::from_value(raw.clone()).unwrap(), &l.order, NOW),
            Err(Error::Identity)
        );
        raw["status"] = json!("CANCELED");
        assert_eq!(
            remote_order(serde_json::from_value(raw.clone()).unwrap(), &l.order, NOW),
            Err(Error::Identity)
        );
        raw["executedQty"] = json!("1");
        assert_eq!(
            remote_order(serde_json::from_value(raw).unwrap(), &l.order, NOW)
                .unwrap()
                .status,
            OrderStatus::Cancelled
        );
    }
}
