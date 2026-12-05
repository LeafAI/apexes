//! Read-only account-wide Spot open-order reconciliation against the exact
//! selected OMS/EMS journal. This reports discrepancies; it never cancels,
//! repairs, acknowledges or authorizes a live session.
use crate::{CoherentInspectionError, CoherentRecoverySelection};
use apexes_core::{AssetClass, Instrument, Order, OrderId, OrderStatus, OrderType, Venue};
use apexes_oms::{OrderStore, SpotEvidenceSource, SpotOpenOrderEvidence};
use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use std::collections::{HashMap, HashSet};
use std::time::{Duration, Instant};
use uuid::Uuid;

const MAX_ACCOUNT_OPEN_ORDERS: usize = 1024;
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
        OrderType::Limit => {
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
