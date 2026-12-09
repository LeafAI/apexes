//! Detached local working-order quantity envelope, not a venue position,
//! margin requirement, execution prediction or order-admission decision.
use crate::{NextFundingContext, ParentOrderStatus, StrategyContext, depth_arithmetic as exact};
use apexes_core::{FuturesFeeSchedule, MarketEvent, Order, OrderStatus, Side};
use chrono::{DateTime, Utc};
use rust_decimal::Decimal;

const MAX_TRACKED_ORDERS: usize = 4096;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UsdmWorkingExposure {
    pub symbol: String,
    pub quote_currency: String,
    pub decision_at: DateTime<Utc>,
    pub local_position_present: bool,
    pub local_signed_quantity: Decimal,
    pub working_orders: usize,
    pub remaining_buy: Decimal,
    pub remaining_sell: Decimal,
    pub reduce_only_buy: Decimal,
    pub reduce_only_sell: Decimal,
    /// Unconditional arithmetic over the tracked quantities (even if the
    /// reduce-only flags are not independently verified at the venue).
    pub minimum_signed_quantity: Decimal,
    pub maximum_signed_quantity: Decimal,
    /// Conditional on reduce-only enforcement and no untracked executions.
    pub conditional_reduce_only_minimum: Decimal,
    pub conditional_reduce_only_maximum: Decimal,
    pub mark: Option<UsdmWorkingExposureMark>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UsdmWorkingExposureMark {
    pub price: Decimal,
    pub event_at: DateTime<Utc>,
    pub received_at: DateTime<Utc>,
    pub payload_sha256: String,
    pub next_boundary: DateTime<Utc>,
    pub maximum_absolute_quote_notional: Decimal,
    pub conditional_maximum_absolute_quote_notional: Decimal,
}

fn signed_add(a: Decimal, b: Decimal) -> Option<Decimal> {
    let (a_abs, b_abs) = (a.abs(), b.abs());
    let (magnitude, negative) = if a.is_sign_negative() == b.is_sign_negative() {
        (exact::add(a_abs, b_abs)?, a.is_sign_negative())
    } else if a_abs >= b_abs {
        (exact::sub(a_abs, b_abs)?, a.is_sign_negative())
    } else {
        (exact::sub(b_abs, a_abs)?, b.is_sign_negative())
    };
    Some(if negative && !magnitude.is_zero() {
        -magnitude
    } else {
        magnitude
    })
}

fn remaining(order: &Order, now: DateTime<Utc>) -> Option<Decimal> {
    if order.id.0.is_nil()
        || order.quantity <= Decimal::ZERO
        || order.created_at > order.updated_at
        || order.updated_at > now
        || order.filled_quantity < Decimal::ZERO
        || order.filled_quantity >= order.quantity
        || !matches!(
            (order.status, order.filled_quantity.is_zero()),
            (OrderStatus::New, true) | (OrderStatus::PartiallyFilled, false)
        )
        || (order.reduce_only && !order.valid_reduce_only_scope())
    {
        return None;
    }
    exact::sub(order.quantity, order.filled_quantity)
}

impl UsdmWorkingExposure {
    /// All currently tracked orders for the unique supported event
    /// instrument. Parent status lacks symbol/remaining quantity, so any
    /// scheduling parent makes coverage unavailable rather than pretending
    /// that its future children are included. Missing position is explicitly
    /// a local empty map entry, not a venue-flat assertion.
    pub fn for_event(event: &MarketEvent, ctx: &StrategyContext<'_>) -> Option<Self> {
        let market = ctx.market_for_event(event)?;
        let instrument = market.instrument();
        if !FuturesFeeSchedule::supports(instrument)
            || ctx.open_orders.len() > MAX_TRACKED_ORDERS
            || ctx.open_parent_orders.len() > MAX_TRACKED_ORDERS
            || ctx.open_parent_orders.iter().any(|(id, status)| {
                id.0.is_nil() || matches!(status, ParentOrderStatus::Scheduling)
            })
        {
            return None;
        }
        let position = ctx.positions.get(&instrument.symbol);
        if position.is_some_and(|p| {
            p.symbol != instrument.symbol
                || p.allocated_margin < Decimal::ZERO
                || if p.quantity.is_zero() {
                    !p.allocated_margin.is_zero()
                } else {
                    p.leverage.is_none_or(|v| v <= Decimal::ZERO)
                        || p.margin_mode.is_none()
                        || p.average_entry_price <= Decimal::ZERO
                }
        }) {
            return None;
        }
        let local_signed_quantity = position.map_or(Decimal::ZERO, |p| p.quantity);
        let mut ordinary_buy = exact::NonnegativeSum::default();
        let mut ordinary_sell = exact::NonnegativeSum::default();
        let mut reduce_buy = exact::NonnegativeSum::default();
        let mut reduce_sell = exact::NonnegativeSum::default();
        let mut count = 0usize;
        for (id, order) in ctx.open_orders {
            if order.symbol != instrument.symbol {
                continue;
            }
            if *id != order.id
                || order.venue != instrument.venue
                || order.asset_class != instrument.asset_class
            {
                return None;
            }
            let amount = remaining(order, ctx.now)?;
            let target = match (order.side, order.reduce_only) {
                (Side::Buy, false) => &mut ordinary_buy,
                (Side::Sell, false) => &mut ordinary_sell,
                (Side::Buy, true) => &mut reduce_buy,
                (Side::Sell, true) => &mut reduce_sell,
            };
            target.push(amount)?;
            count += 1;
        }
        let ordinary_buy = ordinary_buy.finish()?;
        let ordinary_sell = ordinary_sell.finish()?;
        let reduce_only_buy = reduce_buy.finish()?;
        let reduce_only_sell = reduce_sell.finish()?;
        let remaining_buy = exact::add(ordinary_buy, reduce_only_buy)?;
        let remaining_sell = exact::add(ordinary_sell, reduce_only_sell)?;
        let minimum_signed_quantity = signed_add(local_signed_quantity, -remaining_sell)?;
        let maximum_signed_quantity = signed_add(local_signed_quantity, remaining_buy)?;
        // At a lower extreme, a reducing sell can remove at most the
        // initial positive net position beyond ordinary sells. Any buys
        // that create extra reducible position offset their own effect.
        // The symmetric argument holds for the upper extreme.
        let conditional_sell = exact::add(
            ordinary_sell,
            reduce_only_sell.min(local_signed_quantity.max(Decimal::ZERO)),
        )?;
        let conditional_buy = exact::add(
            ordinary_buy,
            reduce_only_buy.min((-local_signed_quantity).max(Decimal::ZERO)),
        )?;
        let conditional_reduce_only_minimum = signed_add(local_signed_quantity, -conditional_sell)?;
        let conditional_reduce_only_maximum = signed_add(local_signed_quantity, conditional_buy)?;
        let mark = NextFundingContext::for_event(event, ctx)
            .filter(|funding| funding.retained_live() && funding.matches_at(instrument, ctx.now))
            .and_then(|funding| {
                Some(UsdmWorkingExposureMark {
                    price: funding.mark_price(),
                    event_at: funding.event_at(),
                    received_at: funding.received_at(),
                    payload_sha256: funding.payload_sha256().into(),
                    next_boundary: funding.next_boundary(),
                    maximum_absolute_quote_notional: exact::mul(
                        minimum_signed_quantity
                            .abs()
                            .max(maximum_signed_quantity.abs()),
                        funding.mark_price(),
                    )?,
                    conditional_maximum_absolute_quote_notional: exact::mul(
                        conditional_reduce_only_minimum
                            .abs()
                            .max(conditional_reduce_only_maximum.abs()),
                        funding.mark_price(),
                    )?,
                })
            });
        Some(Self {
            symbol: instrument.symbol.clone(),
            quote_currency: instrument.quote_currency.clone()?,
            decision_at: ctx.now,
            local_position_present: position.is_some(),
            local_signed_quantity,
            working_orders: count,
            remaining_buy,
            remaining_sell,
            reduce_only_buy,
            reduce_only_sell,
            minimum_signed_quantity,
            maximum_signed_quantity,
            conditional_reduce_only_minimum,
            conditional_reduce_only_maximum,
            mark,
        })
    }
}

#[cfg(test)]
pub(crate) mod tests;
