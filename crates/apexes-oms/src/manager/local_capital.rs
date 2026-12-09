//! Conservative local direct-order holds. Never calculate exchange free
//! balance or infer an untracked parent budget from its child orders.
use super::SpotReservation;
use apexes_core::{AssetClass, Instrument, Order, OrderId, OrderStatus, Side, Venue};
use apexes_strategy::CapitalObservation;
use rust_decimal::Decimal;
use std::collections::HashMap;

const MAX_ORDERS: usize = 4096;

pub(super) fn project(
    instruments: &[Instrument],
    balances: &HashMap<String, Decimal>,
    orders: &HashMap<OrderId, Order>,
    reservations: &HashMap<OrderId, SpotReservation>,
) -> Option<HashMap<String, CapitalObservation>> {
    project_with_parents(instruments, balances, orders, reservations, &HashMap::new())
}

pub(super) fn project_with_parents(
    instruments: &[Instrument],
    balances: &HashMap<String, Decimal>,
    orders: &HashMap<OrderId, Order>,
    reservations: &HashMap<OrderId, SpotReservation>,
    additional: &HashMap<String, Vec<Decimal>>,
) -> Option<HashMap<String, CapitalObservation>> {
    if instruments.is_empty()
        || instruments.len() > 128
        || orders.len() > MAX_ORDERS
        || orders.len() != reservations.len()
    {
        return None;
    }
    let mut scope = HashMap::new();
    let mut holds: HashMap<&str, Vec<Decimal>> = HashMap::new();
    for i in instruments {
        let (base, quote) = apexes_core::spot_wallet::wallet_pair(i)?;
        if scope.insert(i.symbol.as_str(), (base, quote)).is_some() {
            return None;
        }
        holds.entry(base).or_default();
        holds.entry(quote).or_default();
    }
    for (id, order) in orders {
        let r = reservations.get(id)?;
        let (base, quote) = *scope.get(order.symbol.as_str())?;
        let (spend, receipt) = match order.side {
            Side::Buy => (quote, base),
            Side::Sell => (base, quote),
        };
        if order.id != *id
            || order.venue != Venue::Binance
            || order.asset_class != AssetClass::Spot
            || order.leverage.is_some()
            || order.margin_mode.is_some()
            || order.reduce_only
            || !matches!(
                order.status,
                OrderStatus::New | OrderStatus::PartiallyFilled
            )
            || order.quantity <= Decimal::ZERO
            || order.filled_quantity < Decimal::ZERO
            || order.filled_quantity >= order.quantity
            || r.spend_asset != spend
            || r.receipt_asset != receipt
            || r.amount <= Decimal::ZERO
            || r.reference_price <= Decimal::ZERO
            || r.owned_quantity < Decimal::ZERO
        {
            return None;
        }
        // The OMS deliberately retains the full original reservation
        // until terminal evidence; do not release a partially filled hold.
        holds.get_mut(spend)?.push(r.amount);
        let commission = r.commission.as_ref()?;
        if !commission.valid() {
            return None;
        }
        let third = commission
            .discount_asset
            .as_deref()
            .filter(|asset| *asset != spend && *asset != receipt);
        match (
            third,
            r.discount_fee_amount,
            r.discount_fee_price,
            r.discount_fee_at,
        ) {
            (None, None, None, None) => {}
            (Some(asset), Some(amount), Some(price), Some(_))
                if !asset.is_empty() && amount >= Decimal::ZERO && price > Decimal::ZERO =>
            {
                holds.entry(asset).or_default().push(amount);
            }
            _ => return None,
        }
    }
    for (asset, amounts) in additional {
        holds.entry(asset.as_str()).or_default().extend(amounts);
    }
    // Missing ledger rows remain missing. An invalid known amount or
    // nonrepresentable exact sum refuses the entire projection.
    let mut rows = HashMap::new();
    for (asset, reserved) in holds {
        if let Some(balance) = balances.get(asset) {
            rows.insert(
                asset.to_owned(),
                CapitalObservation::from_reservations(*balance, reserved)?,
            );
        }
    }
    (!rows.is_empty()).then_some(rows)
}

#[cfg(test)]
mod tests;
