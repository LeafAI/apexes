//! Read-only account-wide Spot open-order reconciliation against the exact
//! selected OMS/EMS journal. This reports discrepancies; it never cancels,
//! repairs, acknowledges or authorizes a live session.
use crate::{CoherentInspectionError, CoherentRecoverySelection};
use apexes_core::{AssetClass, Instrument, Order, OrderId, OrderStatus, OrderType, Venue};
use apexes_oms::{OrderStore, SpotAccountTradeEvidence, SpotEvidenceSource, SpotOpenOrderEvidence};
use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use std::collections::{HashMap, HashSet};
use std::time::{Duration, Instant};
use uuid::Uuid;

const MAX_ACCOUNT_OPEN_ORDERS: usize = 1024;
const MAX_ACCOUNT_TRADES: usize = 8192;
const COLLECTION_DEADLINE: Duration = Duration::from_secs(60);

#[derive(Debug, thiserror::Error)]
pub enum AccountReconciliationError {
    #[error("selected journal inspection failed: {0}")]
    Inspection(#[from] CoherentInspectionError),
    #[error("authenticated source does not match the selected Spot owner/instrument scope")]
    Owner,
    #[error("account-wide open-order evidence query failed")]
    Source,
    #[error("account-wide open-order evidence is incomplete, duplicated or invalid")]
    InvalidEvidence,
    #[error("journal changed or collection exceeded its deadline")]
    ChangedOrExpired,
}

#[derive(Debug, Clone)]
pub struct MismatchedOpenOrder {
    pub local_order_id: OrderId,
    pub exchange: SpotOpenOrderEvidence,
}

#[derive(Debug, Clone)]
pub struct MismatchedAccountTrade {
    pub local_order_id: OrderId,
    pub exchange: SpotAccountTradeEvidence,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LocalTradeIdentity {
    pub symbol: String,
    pub exchange_trade_id: String,
}

/// Account-wide trade history compared with the exact fills in the selected
/// coherent OMS journal. `is_exact` describes the captured response set only:
/// the exchange pages are collected sequentially, not under an exchange-side
/// snapshot fence. It is read-only and bounded; it does not repair rows.
#[derive(Debug, Clone)]
pub struct AccountTradeReconciliation {
    pub owner_fingerprint: String,
    pub started_at: DateTime<Utc>,
    pub finished_at: DateTime<Utc>,
    pub matched_local_trades: Vec<LocalTradeIdentity>,
    pub missing_local_trades: Vec<LocalTradeIdentity>,
    pub mismatched_local_trades: Vec<MismatchedAccountTrade>,
    pub untracked_exchange_trades: Vec<SpotAccountTradeEvidence>,
    pub foreign_exchange_trades: Vec<SpotAccountTradeEvidence>,
    pub exchange_trades: Vec<SpotAccountTradeEvidence>,
}

impl AccountTradeReconciliation {
    /// True only when every captured exchange row and selected journal fill
    /// agrees. This is not an atomic exchange snapshot or permission to trade.
    pub fn is_exact(&self) -> bool {
        self.missing_local_trades.is_empty()
            && self.mismatched_local_trades.is_empty()
            && self.untracked_exchange_trades.is_empty()
            && self.foreign_exchange_trades.is_empty()
            && self.matched_local_trades.len() == self.exchange_trades.len()
    }
}

/// Full account-wide comparison at one historical observation time. Foreign
/// and untracked rows are preserved verbatim so they cannot disappear behind
/// the OMS gateway's UUID-only reconciliation view.
#[derive(Debug, Clone)]
pub struct AccountOpenOrderReconciliation {
    pub owner_fingerprint: String,
    pub started_at: DateTime<Utc>,
    pub finished_at: DateTime<Utc>,
    pub local_open_order_ids: Vec<OrderId>,
    pub matched_local_order_ids: Vec<OrderId>,
    pub missing_local_order_ids: Vec<OrderId>,
    pub mismatched_local_orders: Vec<MismatchedOpenOrder>,
    pub untracked_exchange_orders: Vec<SpotOpenOrderEvidence>,
    pub foreign_exchange_orders: Vec<SpotOpenOrderEvidence>,
    pub exchange_open_orders: Vec<SpotOpenOrderEvidence>,
}

impl AccountOpenOrderReconciliation {
    /// Exact means every local open order has an exact exchange counterpart
    /// and the account contains no foreign, untracked, missing or mismatched
    /// order. It is still a point-in-time observation, not an exchange fence.
    pub fn is_exact(&self) -> bool {
        self.missing_local_order_ids.is_empty()
            && self.mismatched_local_orders.is_empty()
            && self.untracked_exchange_orders.is_empty()
            && self.foreign_exchange_orders.is_empty()
            && self.matched_local_order_ids.len() == self.local_open_order_ids.len()
            && self.exchange_open_orders.len() == self.matched_local_order_ids.len()
    }
}

fn valid_instrument_scope(instruments: &[Instrument]) -> bool {
    if instruments.is_empty() || instruments.len() > 128 {
        return false;
    }
    let mut symbols = HashSet::new();
    instruments.iter().all(|instrument| {
        instrument.venue == Venue::Binance
            && instrument.asset_class == AssetClass::Spot
            && !instrument.symbol.is_empty()
            && instrument.symbol.len() <= 24
            && instrument
                .symbol
                .bytes()
                .all(|byte| byte.is_ascii_uppercase() || byte.is_ascii_digit())
            && symbols.insert(instrument.symbol.as_str())
    })
}

fn valid_exchange_order(order: &SpotOpenOrderEvidence) -> bool {
    let price_shape_valid = match order.order_type {
        OrderType::Market => order.price.is_none() && order.stop_price.is_none(),
        OrderType::Limit | OrderType::LimitMaker => {
            order.price.is_some_and(|value| value > Decimal::ZERO) && order.stop_price.is_none()
        }
        OrderType::Stop => {
            order.price.is_none() && order.stop_price.is_some_and(|value| value > Decimal::ZERO)
        }
        OrderType::StopLimit => {
            order.price.is_some_and(|value| value > Decimal::ZERO)
                && order.stop_price.is_some_and(|value| value > Decimal::ZERO)
        }
    };
    !order.client_order_id.is_empty()
        && order.client_order_id.len() <= 36
        && order
            .exchange_order_id
            .parse::<i64>()
            .is_ok_and(|id| id > 0)
        && !order.symbol.is_empty()
        && order.symbol.len() <= 24
        && order
            .symbol
            .bytes()
            .all(|byte| byte.is_ascii_uppercase() || byte.is_ascii_digit())
        && order.original_quantity > Decimal::ZERO
        && order.executed_quantity >= Decimal::ZERO
        && order.executed_quantity < order.original_quantity
        && matches!(
            order.status,
            OrderStatus::New | OrderStatus::PartiallyFilled
        )
        && price_shape_valid
}

fn exact_match(local: &Order, remote: &SpotOpenOrderEvidence) -> bool {
    remote.client_order_id == local.id.0.to_string()
        && remote.exchange_order_id == local.exchange_order_id.as_deref().unwrap_or_default()
        && remote.symbol == local.symbol
        && remote.side == local.side
        && remote.order_type == local.order_type
        && remote.original_quantity == local.quantity
        && remote.executed_quantity == local.filled_quantity
        && remote.price == local.price
        && remote.stop_price == local.stop_price
        && remote.status == local.status
}

#[derive(Debug, Default)]
struct OpenOrderComparison {
    local_open_order_ids: Vec<OrderId>,
    matched_local_order_ids: Vec<OrderId>,
    missing_local_order_ids: Vec<OrderId>,
    mismatched_local_orders: Vec<MismatchedOpenOrder>,
    untracked_exchange_orders: Vec<SpotOpenOrderEvidence>,
    foreign_exchange_orders: Vec<SpotOpenOrderEvidence>,
}

fn compare_open_orders(
    local_open: &[Order],
    exchange_open: &[SpotOpenOrderEvidence],
) -> OpenOrderComparison {
    let local_by_id: HashMap<OrderId, &Order> =
        local_open.iter().map(|order| (order.id, order)).collect();
    let mut seen_local = HashSet::new();
    let mut comparison = OpenOrderComparison::default();
    for remote in exchange_open {
        let Ok(uuid) = Uuid::parse_str(&remote.client_order_id) else {
            comparison.foreign_exchange_orders.push(remote.clone());
            continue;
        };
        let local_id = OrderId(uuid);
        let Some(local) = local_by_id.get(&local_id) else {
            comparison.untracked_exchange_orders.push(remote.clone());
            continue;
        };
        seen_local.insert(local_id);
        if exact_match(local, remote) {
            comparison.matched_local_order_ids.push(local_id);
        } else {
            comparison
                .mismatched_local_orders
                .push(MismatchedOpenOrder {
                    local_order_id: local_id,
                    exchange: remote.clone(),
                });
        }
    }
    comparison.local_open_order_ids = local_by_id.keys().copied().collect();
    comparison.missing_local_order_ids = comparison
        .local_open_order_ids
        .iter()
        .copied()
        .filter(|id| !seen_local.contains(id))
        .collect();
    comparison.local_open_order_ids.sort_by_key(|id| id.0);
    comparison.matched_local_order_ids.sort_by_key(|id| id.0);
    comparison.missing_local_order_ids.sort_by_key(|id| id.0);
    comparison
        .mismatched_local_orders
        .sort_by_key(|item| item.local_order_id.0);
    comparison
        .untracked_exchange_orders
        .sort_by(|a, b| a.exchange_order_id.cmp(&b.exchange_order_id));
    comparison
        .foreign_exchange_orders
        .sort_by(|a, b| a.exchange_order_id.cmp(&b.exchange_order_id));
    comparison
}

/// Compare the entire exchange Spot open-order inventory with the orders in
/// the independently selected coherent journal. The adapter must return every
/// account row, including manual and foreign client IDs; missing detail fails
/// closed. The journal is re-inspected after the network call to detect drift.
fn valid_account_trade(trade: &SpotAccountTradeEvidence, symbols: &HashSet<&str>) -> bool {
    !trade.exchange_trade_id.is_empty()
        && trade.exchange_trade_id.len() <= 64
        && trade
            .exchange_trade_id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
        && !trade.exchange_order_id.is_empty()
        && trade.exchange_order_id.len() <= 64
        && trade
            .exchange_order_id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
        && symbols.contains(trade.symbol.as_str())
        && trade.price > Decimal::ZERO
        && trade.quantity > Decimal::ZERO
        && trade.fee >= Decimal::ZERO
        && !trade.fee_currency.is_empty()
        && trade.fee_currency.len() <= 24
        && trade
            .fee_currency
            .bytes()
            .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit())
}

#[derive(Default)]
struct AccountTradeComparison {
    matched: Vec<LocalTradeIdentity>,
    missing: Vec<LocalTradeIdentity>,
    mismatched: Vec<MismatchedAccountTrade>,
    untracked: Vec<SpotAccountTradeEvidence>,
    foreign: Vec<SpotAccountTradeEvidence>,
}

pub(crate) fn account_trade_evidence_matches(
    orders: &[Order],
    fills: &[apexes_oms::schema::FillRow],
    exchange: &[SpotAccountTradeEvidence],
) -> bool {
    if exchange.len() > MAX_ACCOUNT_TRADES {
        return false;
    }
    let symbols: HashSet<&str> = orders.iter().map(|order| order.symbol.as_str()).collect();
    let mut local_ids = HashSet::new();
    if fills
        .iter()
        .any(|fill| !local_ids.insert((fill.symbol.clone(), fill.exchange_trade_id.clone())))
    {
        return false;
    }
    let mut exchange_ids = HashSet::new();
    if exchange.iter().any(|trade| {
        !valid_account_trade(trade, &symbols)
            || !exchange_ids.insert((trade.symbol.clone(), trade.exchange_trade_id.clone()))
    }) {
        return false;
    }
    let comparison = compare_account_trades(orders, fills, exchange);
    comparison.missing.is_empty()
        && comparison.mismatched.is_empty()
        && comparison.untracked.is_empty()
        && comparison.foreign.is_empty()
        && comparison.matched.len() == exchange.len()
}

fn compare_account_trades(
    orders: &[Order],
    fills: &[apexes_oms::schema::FillRow],
    exchange: &[SpotAccountTradeEvidence],
) -> AccountTradeComparison {
    let orders_by_exchange: HashMap<(String, String), &Order> = orders
        .iter()
        .filter_map(|order| {
            order
                .exchange_order_id
                .as_ref()
                .map(|id| ((order.symbol.clone(), id.clone()), order))
        })
        .collect();
    let local: HashMap<(String, String), &apexes_oms::schema::FillRow> = fills
        .iter()
        .map(|fill| ((fill.symbol.clone(), fill.exchange_trade_id.clone()), fill))
        .collect();
    let orders_by_id: HashMap<Uuid, &Order> =
        orders.iter().map(|order| (order.id.0, order)).collect();
    let mut seen = HashSet::new();
    let mut result = AccountTradeComparison::default();
    for remote in exchange {
        let key = (remote.symbol.clone(), remote.exchange_trade_id.clone());
        let Some(fill) = local.get(&key) else {
            if orders_by_exchange
                .contains_key(&(remote.symbol.clone(), remote.exchange_order_id.clone()))
            {
                result.untracked.push(remote.clone());
            } else {
                result.foreign.push(remote.clone());
            }
            continue;
        };
        let Some(order) = orders_by_id.get(&fill.order_id).copied() else {
            result.foreign.push(remote.clone());
            continue;
        };
        seen.insert(key.clone());
        let exact = order.exchange_order_id.as_deref() == Some(remote.exchange_order_id.as_str())
            && fill.side == format!("{:?}", remote.side)
            && fill.price == remote.price
            && fill.quantity == remote.quantity
            && fill.fee == remote.fee
            && (fill.fee.is_zero()
                || fill.fee_currency.as_deref() == Some(remote.fee_currency.as_str()))
            && fill.filled_at == remote.filled_at
            && fill.symbol == remote.symbol;
        if exact {
            result.matched.push(LocalTradeIdentity {
                symbol: key.0,
                exchange_trade_id: key.1,
            });
        } else {
            result.mismatched.push(MismatchedAccountTrade {
                local_order_id: OrderId(fill.order_id),
                exchange: remote.clone(),
            });
        }
    }
    for (key, fill) in local {
        if !seen.contains(&key) {
            result.missing.push(LocalTradeIdentity {
                symbol: fill.symbol.clone(),
                exchange_trade_id: fill.exchange_trade_id.clone(),
            });
        }
    }
    let by_trade_id = |a: &LocalTradeIdentity, b: &LocalTradeIdentity| {
        a.symbol
            .cmp(&b.symbol)
            .then_with(|| a.exchange_trade_id.cmp(&b.exchange_trade_id))
    };
    result.matched.sort_by(by_trade_id);
    result.missing.sort_by(by_trade_id);
    result
}

/// Compare every trade returned for each selected Binance Spot symbol with
/// the selected OMS journal. The source must provide a complete oldest-first
/// history from trade ID zero; capacity/deadline failures are refusals. Since
/// symbol histories are fetched sequentially, this is not an atomic exchange
/// snapshot and `is_exact` is only an observation-window comparison.
pub async fn inspect_account_trades(
    store: &mut OrderStore,
    ems_postgres_url: &str,
    selection: &CoherentRecoverySelection,
    source: &dyn SpotEvidenceSource,
    strategy_ref: &serde_json::Value,
    instruments: &[Instrument],
) -> Result<AccountTradeReconciliation, AccountReconciliationError> {
    if !valid_instrument_scope(instruments) {
        return Err(AccountReconciliationError::Owner);
    }
    let owner = source
        .owner_fingerprint(strategy_ref, instruments)
        .map_err(|_| AccountReconciliationError::Owner)?;
    if owner != selection.predecessor.owner_fingerprint() {
        return Err(AccountReconciliationError::Owner);
    }
    let snapshot = store
        .inspect_coherent_recovery(
            selection.predecessor.receipt(),
            selection.receipt(),
            &owner,
            ems_postgres_url,
        )
        .await
        .map_err(CoherentInspectionError::from)?;
    let mut local_exchange_orders = HashSet::new();
    let duplicate_local_exchange_order = snapshot.orders.iter().any(|order| {
        order
            .exchange_order_id
            .as_ref()
            .is_some_and(|id| !local_exchange_orders.insert((order.symbol.clone(), id.clone())))
    });
    if duplicate_local_exchange_order
        || snapshot.orders.len() > 2048
        || snapshot.fills.len() > MAX_ACCOUNT_TRADES
        || snapshot.orders.iter().any(|order| {
            order.venue != Venue::Binance
                || order.asset_class != AssetClass::Spot
                || !instruments.iter().any(|i| i.symbol == order.symbol)
        })
        || snapshot.fills.iter().any(|fill| {
            fill.venue != "Binance"
                || !instruments.iter().any(|i| i.symbol == fill.symbol)
                || fill.exchange_trade_id.is_empty()
                || fill.exchange_trade_id.len() > 64
                || !fill
                    .exchange_trade_id
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
                || fill.price <= Decimal::ZERO
                || fill.quantity <= Decimal::ZERO
                || fill.fee < Decimal::ZERO
                || !matches!(fill.side.as_str(), "Buy" | "Sell")
                || fill.fee_currency.as_ref().is_some_and(|asset| {
                    asset.is_empty()
                        || asset.len() > 24
                        || !asset
                            .bytes()
                            .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit())
                })
                || !snapshot.orders.iter().any(|order| {
                    order.id.0 == fill.order_id
                        && order.symbol == fill.symbol
                        && order
                            .exchange_order_id
                            .as_ref()
                            .is_some_and(|id| !id.is_empty() && id.len() <= 64)
                })
        })
    {
        return Err(AccountReconciliationError::InvalidEvidence);
    }
    let started_at = Utc::now();
    let monotonic = Instant::now();
    let mut exchange =
        tokio::time::timeout(COLLECTION_DEADLINE, source.account_trades(instruments))
            .await
            .map_err(|_| AccountReconciliationError::ChangedOrExpired)?
            .map_err(|_| AccountReconciliationError::Source)?;
    if exchange.len() > MAX_ACCOUNT_TRADES {
        return Err(AccountReconciliationError::InvalidEvidence);
    }
    let symbols: HashSet<&str> = instruments.iter().map(|i| i.symbol.as_str()).collect();
    let mut identities = HashSet::new();
    let mut local_identities = HashSet::new();
    for fill in &snapshot.fills {
        if !local_identities.insert((fill.symbol.clone(), fill.exchange_trade_id.clone())) {
            return Err(AccountReconciliationError::InvalidEvidence);
        }
    }
    for trade in &exchange {
        if !valid_account_trade(trade, &symbols)
            || !identities.insert((trade.symbol.clone(), trade.exchange_trade_id.clone()))
        {
            return Err(AccountReconciliationError::InvalidEvidence);
        }
    }
    exchange.sort_by(|a, b| {
        a.symbol
            .cmp(&b.symbol)
            .then_with(|| a.exchange_trade_id.cmp(&b.exchange_trade_id))
    });
    let comparison = compare_account_trades(&snapshot.orders, &snapshot.fills, &exchange);
    let after = store
        .inspect_coherent_recovery(
            selection.predecessor.receipt(),
            selection.receipt(),
            &owner,
            ems_postgres_url,
        )
        .await
        .map_err(CoherentInspectionError::from)?;
    let finished_at = Utc::now();
    if after.envelope != snapshot.envelope
        || after.capture != snapshot.capture
        || after.orders != snapshot.orders
        || after.accepted_intents != snapshot.accepted_intents
        || after.fill_delivery_order != snapshot.fill_delivery_order
        || after.terminal_delivery_order != snapshot.terminal_delivery_order
        || after.fills.len() != snapshot.fills.len()
        || after.fills.iter().zip(&snapshot.fills).any(|(a, b)| {
            a.id != b.id
                || a.order_id != b.order_id
                || a.exchange_trade_id != b.exchange_trade_id
                || a.symbol != b.symbol
                || a.venue != b.venue
                || a.side != b.side
                || a.price != b.price
                || a.quantity != b.quantity
                || a.fee != b.fee
                || a.fee_currency != b.fee_currency
                || a.filled_at != b.filled_at
        })
        || finished_at < started_at
        || monotonic.elapsed() > COLLECTION_DEADLINE
    {
        return Err(AccountReconciliationError::ChangedOrExpired);
    }
    Ok(AccountTradeReconciliation {
        owner_fingerprint: owner,
        started_at,
        finished_at,
        matched_local_trades: comparison.matched,
        missing_local_trades: comparison.missing,
        mismatched_local_trades: comparison.mismatched,
        untracked_exchange_trades: comparison.untracked,
        foreign_exchange_trades: comparison.foreign,
        exchange_trades: exchange,
    })
}

pub async fn inspect_account_open_orders(
    store: &mut OrderStore,
    ems_postgres_url: &str,
    selection: &CoherentRecoverySelection,
    source: &dyn SpotEvidenceSource,
    strategy_ref: &serde_json::Value,
    instruments: &[Instrument],
) -> Result<AccountOpenOrderReconciliation, AccountReconciliationError> {
    if !valid_instrument_scope(instruments) {
        return Err(AccountReconciliationError::Owner);
    }
    let owner = source
        .owner_fingerprint(strategy_ref, instruments)
        .map_err(|_| AccountReconciliationError::Owner)?;
    if owner != selection.predecessor.owner_fingerprint() {
        return Err(AccountReconciliationError::Owner);
    }
    let snapshot = store
        .inspect_coherent_recovery(
            selection.predecessor.receipt(),
            selection.receipt(),
            &owner,
            ems_postgres_url,
        )
        .await
        .map_err(CoherentInspectionError::from)?;
    if snapshot.orders.len() > 2048
        || snapshot.orders.iter().any(|order| {
            order.venue != Venue::Binance
                || order.asset_class != AssetClass::Spot
                || !instruments
                    .iter()
                    .any(|instrument| instrument.symbol == order.symbol)
        })
    {
        return Err(AccountReconciliationError::Owner);
    }
    let local_open: Vec<Order> = snapshot
        .orders
        .iter()
        .filter(|order| {
            matches!(
                order.status,
                OrderStatus::New | OrderStatus::PartiallyFilled
            )
        })
        .cloned()
        .collect();
    if local_open.len() > MAX_ACCOUNT_OPEN_ORDERS {
        return Err(AccountReconciliationError::InvalidEvidence);
    }

    let started_at = Utc::now();
    let monotonic = Instant::now();
    let mut exchange_open = tokio::time::timeout(COLLECTION_DEADLINE, source.account_open_orders())
        .await
        .map_err(|_| AccountReconciliationError::ChangedOrExpired)?
        .map_err(|_| AccountReconciliationError::Source)?;
    if exchange_open.len() > MAX_ACCOUNT_OPEN_ORDERS {
        return Err(AccountReconciliationError::InvalidEvidence);
    }
    let mut client_ids = HashSet::new();
    let mut exchange_ids = HashSet::new();
    for order in &exchange_open {
        if !valid_exchange_order(order)
            || !client_ids.insert((order.symbol.clone(), order.client_order_id.clone()))
            || !exchange_ids.insert((order.symbol.clone(), order.exchange_order_id.clone()))
        {
            return Err(AccountReconciliationError::InvalidEvidence);
        }
    }

    exchange_open.sort_by(|a, b| a.exchange_order_id.cmp(&b.exchange_order_id));
    let comparison = compare_open_orders(&local_open, &exchange_open);

    let after = store
        .inspect_coherent_recovery(
            selection.predecessor.receipt(),
            selection.receipt(),
            &owner,
            ems_postgres_url,
        )
        .await
        .map_err(CoherentInspectionError::from)?;
    let finished_at = Utc::now();
    if after.orders != snapshot.orders
        || finished_at < started_at
        || monotonic.elapsed() > COLLECTION_DEADLINE
    {
        return Err(AccountReconciliationError::ChangedOrExpired);
    }

    Ok(AccountOpenOrderReconciliation {
        owner_fingerprint: owner,
        started_at,
        finished_at,
        local_open_order_ids: comparison.local_open_order_ids,
        matched_local_order_ids: comparison.matched_local_order_ids,
        missing_local_order_ids: comparison.missing_local_order_ids,
        mismatched_local_orders: comparison.mismatched_local_orders,
        untracked_exchange_orders: comparison.untracked_exchange_orders,
        foreign_exchange_orders: comparison.foreign_exchange_orders,
        exchange_open_orders: exchange_open,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use apexes_core::{OrderId, OrderStatus, OrderType, Side};
    use rust_decimal_macros::dec;

    fn local_order() -> Order {
        Order {
            reduce_only: false,
            id: OrderId(Uuid::from_u128(7)),
            exchange_order_id: Some("91".into()),
            symbol: "BTCUSDT".into(),
            venue: Venue::Binance,
            asset_class: AssetClass::Spot,
            side: Side::Buy,
            order_type: OrderType::Limit,
            quantity: dec!(2),
            price: Some(dec!(100)),
            stop_price: None,
            leverage: None,
            margin_mode: None,
            filled_quantity: dec!(0.5),
            status: OrderStatus::PartiallyFilled,
            created_at: Utc::now(),
            updated_at: Utc::now(),
        }
    }

    fn remote_order() -> SpotOpenOrderEvidence {
        SpotOpenOrderEvidence {
            client_order_id: Uuid::from_u128(7).to_string(),
            exchange_order_id: "91".into(),
            symbol: "BTCUSDT".into(),
            side: Side::Buy,
            order_type: OrderType::Limit,
            original_quantity: dec!(2),
            executed_quantity: dec!(0.5),
            price: Some(dec!(100)),
            stop_price: None,
            status: OrderStatus::PartiallyFilled,
        }
    }

    fn local_fill_row(filled_at: DateTime<Utc>) -> apexes_oms::schema::FillRow {
        apexes_oms::schema::FillRow {
            id: Uuid::from_u128(700),
            order_id: Uuid::from_u128(7),
            exchange_trade_id: "100".into(),
            symbol: "BTCUSDT".into(),
            venue: "Binance".into(),
            side: "Buy".into(),
            price: dec!(100),
            quantity: dec!(0.5),
            fee: dec!(0.01),
            fee_currency: Some("USDT".into()),
            filled_at,
        }
    }

    fn remote_trade(filled_at: DateTime<Utc>) -> SpotAccountTradeEvidence {
        SpotAccountTradeEvidence {
            exchange_trade_id: "100".into(),
            exchange_order_id: "91".into(),
            symbol: "BTCUSDT".into(),
            side: Side::Buy,
            price: dec!(100),
            quantity: dec!(0.5),
            fee: dec!(0.01),
            fee_currency: "USDT".into(),
            filled_at,
        }
    }

    #[test]
    fn account_trade_comparison_classifies_exact_missing_mismatched_untracked_and_foreign() {
        let order = local_order();
        let at = Utc::now();
        let fill = local_fill_row(at);
        let exact = remote_trade(at);
        let matched = compare_account_trades(
            std::slice::from_ref(&order),
            std::slice::from_ref(&fill),
            std::slice::from_ref(&exact),
        );
        assert_eq!(matched.matched.len(), 1);
        assert!(matched.missing.is_empty() && matched.mismatched.is_empty());
        assert!(account_trade_evidence_matches(
            std::slice::from_ref(&order),
            std::slice::from_ref(&fill),
            std::slice::from_ref(&exact),
        ));
        let mut zero_fee_fill = fill.clone();
        zero_fee_fill.fee = Decimal::ZERO;
        zero_fee_fill.fee_currency = None;
        let mut zero_fee_remote = exact.clone();
        zero_fee_remote.fee = Decimal::ZERO;
        assert!(account_trade_evidence_matches(
            std::slice::from_ref(&order),
            std::slice::from_ref(&zero_fee_fill),
            std::slice::from_ref(&zero_fee_remote),
        ));

        let missing = compare_account_trades(
            std::slice::from_ref(&order),
            std::slice::from_ref(&fill),
            &[],
        );
        assert_eq!(missing.missing.len(), 1);
        assert!(!account_trade_evidence_matches(
            std::slice::from_ref(&order),
            std::slice::from_ref(&fill),
            &[],
        ));

        let mut changed = exact.clone();
        changed.fee = dec!(0.02);
        let mismatch = compare_account_trades(
            std::slice::from_ref(&order),
            std::slice::from_ref(&fill),
            &[changed],
        );
        assert_eq!(mismatch.mismatched.len(), 1);

        let mut untracked = exact.clone();
        untracked.exchange_trade_id = "101".into();
        let mut foreign = exact;
        foreign.exchange_trade_id = "102".into();
        foreign.exchange_order_id = "999".into();
        let extras = compare_account_trades(
            std::slice::from_ref(&order),
            std::slice::from_ref(&fill),
            &[untracked, foreign],
        );
        assert_eq!(extras.untracked.len(), 1);
        assert_eq!(extras.foreign.len(), 1);
        assert_eq!(extras.missing.len(), 1);
    }

    #[test]
    fn account_open_order_match_requires_exact_exchange_identity_and_state() {
        let local = local_order();
        let remote = remote_order();
        assert!(exact_match(&local, &remote));
        let mut changed = remote.clone();
        changed.executed_quantity = dec!(0.6);
        assert!(!exact_match(&local, &changed));
        changed = remote.clone();
        changed.exchange_order_id = "92".into();
        assert!(!exact_match(&local, &changed));
        changed = remote;
        changed.client_order_id = "manual-order".into();
        assert!(!exact_match(&local, &changed));
    }

    #[test]
    fn account_open_order_comparison_separates_matches_mismatches_untracked_and_foreign_rows() {
        let local = local_order();
        let mut mismatched = remote_order();
        mismatched.exchange_order_id = "92".into();
        let mut untracked = remote_order();
        untracked.client_order_id = Uuid::from_u128(8).to_string();
        untracked.exchange_order_id = "93".into();
        let mut foreign = remote_order();
        foreign.client_order_id = "manual-order".into();
        foreign.exchange_order_id = "94".into();

        let comparison = compare_open_orders(
            std::slice::from_ref(&local),
            &[foreign, untracked, mismatched.clone()],
        );
        assert!(comparison.matched_local_order_ids.is_empty());
        assert!(comparison.missing_local_order_ids.is_empty());
        assert_eq!(comparison.mismatched_local_orders.len(), 1);
        assert_eq!(
            comparison.mismatched_local_orders[0]
                .exchange
                .exchange_order_id,
            "92"
        );
        assert_eq!(comparison.untracked_exchange_orders.len(), 1);
        assert_eq!(
            comparison.untracked_exchange_orders[0].exchange_order_id,
            "93"
        );
        assert_eq!(comparison.foreign_exchange_orders.len(), 1);
        assert_eq!(
            comparison.foreign_exchange_orders[0].exchange_order_id,
            "94"
        );
    }

    #[test]
    fn account_open_order_comparison_reports_missing_local_orders_and_exact_match() {
        let local = local_order();
        let exact = compare_open_orders(std::slice::from_ref(&local), &[remote_order()]);
        assert_eq!(exact.matched_local_order_ids, vec![local.id]);
        assert!(exact.missing_local_order_ids.is_empty());
        assert!(exact.mismatched_local_orders.is_empty());
        assert!(exact.untracked_exchange_orders.is_empty());
        assert!(exact.foreign_exchange_orders.is_empty());

        let missing = compare_open_orders(std::slice::from_ref(&local), &[]);
        assert_eq!(missing.missing_local_order_ids, vec![local.id]);
        assert!(missing.matched_local_order_ids.is_empty());
    }

    #[test]
    fn account_open_order_evidence_rejects_incomplete_or_terminal_rows() {
        let mut remote = remote_order();
        assert!(valid_exchange_order(&remote));
        remote.executed_quantity = remote.original_quantity;
        assert!(!valid_exchange_order(&remote));
        remote = remote_order();
        remote.status = OrderStatus::Filled;
        assert!(!valid_exchange_order(&remote));
        remote = remote_order();
        remote.price = None;
        assert!(!valid_exchange_order(&remote));
    }
}
