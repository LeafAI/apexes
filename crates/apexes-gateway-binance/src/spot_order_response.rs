//! Exact response identities for the runtime Spot order paths.
use super::*;
use apexes_core::{Side, Venue};

pub(super) fn validate_scope(order: &Order) -> Result<(), String> {
    if order.reduce_only
        || order.asset_class != AssetClass::Spot
        || order.venue != Venue::Binance
        || order.id.0.is_nil()
        || order.symbol.is_empty()
        || order.symbol.len() > 128
        || !order
            .symbol
            .bytes()
            .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit())
    {
        return Err("invalid Spot order scope".into());
    }
    Ok(())
}

pub(super) fn selected_exchange_id(order: &Order) -> Result<i64, String> {
    validate_scope(order)?;
    let id = order
        .exchange_order_id
        .as_deref()
        .ok_or("missing Spot exchange order ID")?;
    let parsed = id
        .parse::<i64>()
        .map_err(|_| "invalid Spot exchange order ID")?;
    if parsed <= 0 || parsed.to_string() != id {
        return Err("invalid Spot exchange order ID".into());
    }
    Ok(parsed)
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Submit {
    symbol: String,
    order_id: i64,
    client_order_id: String,
}

pub(super) fn submit(body: &str, order: &Order) -> Result<i64, String> {
    let response: Submit =
        serde_json::from_str(body).map_err(|_| "invalid Spot submit acknowledgement")?;
    if response.symbol != order.symbol
        || response.client_order_id != order.id.0.to_string()
        || response.order_id <= 0
        || order
            .exchange_order_id
            .as_ref()
            .is_some_and(|id| *id != response.order_id.to_string())
    {
        return Err("Spot submit acknowledgement identity mismatch".into());
    }
    Ok(response.order_id)
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Cancel {
    symbol: String,
    order_id: i64,
    orig_client_order_id: String,
    status: String,
}

pub(super) fn cancel(body: &str, order: &Order) -> Result<i64, String> {
    let response: Cancel =
        serde_json::from_str(body).map_err(|_| "invalid Spot cancel acknowledgement")?;
    if response.symbol != order.symbol
        || response.order_id != selected_exchange_id(order)?
        || response.orig_client_order_id != order.id.0.to_string()
        || response.status != "CANCELED"
    {
        return Err("Spot cancel acknowledgement identity or state mismatch".into());
    }
    Ok(response.order_id)
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Execution {
    symbol: String,
    order_id: i64,
    client_order_id: String,
    side: String,
    status: String,
    orig_qty: Decimal,
    executed_qty: Decimal,
}

pub(super) fn wire_quantity(order: &Order) -> Result<Decimal, String> {
    wire_decimal(order.quantity)?
        .parse()
        .map_err(|_| "invalid selected Spot quantity".into())
}

pub(super) fn execution(
    body: &str,
    order: &Order,
) -> Result<apexes_oms::OrderExecutionSnapshot, String> {
    let response: Execution =
        serde_json::from_str(body).map_err(|_| "invalid Spot execution snapshot")?;
    let quantity = wire_quantity(order)?;
    if response.symbol != order.symbol
        || response.order_id != selected_exchange_id(order)?
        || response.side
            != match order.side {
                Side::Buy => "BUY",
                Side::Sell => "SELL",
            }
        || response.client_order_id.is_empty()
        || response.client_order_id.len() > 36
        || (response.status != "CANCELED" && response.client_order_id != order.id.0.to_string())
        || response.orig_qty != quantity
        || response.executed_qty < Decimal::ZERO
        || response.executed_qty > quantity
    {
        return Err("Spot execution snapshot identity or quantity mismatch".into());
    }
    let status = parse_binance_status(&response.status)?;
    let consistent = match status {
        OrderStatus::New | OrderStatus::Rejected => response.executed_qty == Decimal::ZERO,
        OrderStatus::PartiallyFilled => {
            response.executed_qty > Decimal::ZERO && response.executed_qty < quantity
        }
        OrderStatus::Filled => response.executed_qty == quantity,
        OrderStatus::Cancelled => response.executed_qty < quantity,
    };
    if !consistent {
        return Err("Spot execution snapshot state contradicts quantity".into());
    }
    Ok(apexes_oms::OrderExecutionSnapshot {
        status,
        executed_quantity: response.executed_qty,
    })
}
