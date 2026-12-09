//! Shared arithmetic over already validated, best-to-worst depth levels.
//! No source or freshness admission is performed here. The live and
//! modeled callers independently qualify their own provenance.
use crate::depth_arithmetic as exact;
use apexes_core::{PriceLevel, Side};
use rust_decimal::Decimal;

#[derive(Debug, Clone, Copy)]
pub(crate) struct Walk {
    pub(crate) levels_used: usize,
    pub(crate) quote_notional: Decimal,
    pub(crate) vwap: Decimal,
    pub(crate) midpoint: Decimal,
    pub(crate) midpoint_crossing_cost: Decimal,
    pub(crate) slippage_bps: Decimal,
}

/// Both callers require full quantity coverage, exact quote amounts and
/// one crossing-notional ratio. Only the displayed ratios may round.
pub(crate) fn walk(
    bids: &[PriceLevel],
    asks: &[PriceLevel],
    side: Side,
    quantity: Decimal,
) -> Option<Walk> {
    if quantity <= Decimal::ZERO {
        return None;
    }
    let levels = match side {
        Side::Buy => asks,
        Side::Sell => bids,
    };
    let mut remaining = quantity;
    let mut notional = Decimal::ZERO;
    let mut levels_used = 0;
    for level in levels {
        let taken = remaining.min(level.quantity);
        let amount = exact::mul(level.price, taken)?;
        let next_notional = exact::add(notional, amount)?;
        let next_remaining = exact::sub(remaining, taken)?;
        if amount <= Decimal::ZERO
            || next_notional <= notional
            || next_notional < amount
            || (notional > Decimal::ZERO && next_notional == amount)
            || next_remaining >= remaining
        {
            return None;
        }
        notional = next_notional;
        remaining = next_remaining;
        levels_used += 1;
        if remaining.is_zero() {
            break;
        }
    }
    if !remaining.is_zero() {
        return None;
    }
    let vwap = notional.checked_div(quantity)?;
    let bid = bids.first()?.price;
    let ask = asks.first()?.price;
    let midpoint = exact::midpoint(bid, ask)?;
    if midpoint <= bid || midpoint >= ask || vwap <= Decimal::ZERO {
        return None;
    }
    let midpoint_notional = exact::mul(midpoint, quantity)?;
    if midpoint_notional <= Decimal::ZERO {
        return None;
    }
    let midpoint_crossing_cost = match side {
        Side::Buy => exact::sub(notional, midpoint_notional)?,
        Side::Sell => exact::sub(midpoint_notional, notional)?,
    };
    if midpoint_crossing_cost <= Decimal::ZERO {
        return None;
    }
    // Use one notional-based ratio in both public estimates. VWAP
    // rounding is presentation only, never a second slippage basis.
    let slippage_bps = midpoint_crossing_cost
        .checked_div(midpoint_notional)?
        .checked_mul(Decimal::from(10_000))?;
    if slippage_bps <= Decimal::ZERO {
        return None;
    }
    Some(Walk {
        levels_used,
        quote_notional: notional,
        vwap,
        midpoint,
        midpoint_crossing_cost,
        slippage_bps,
    })
}

impl Walk {
    /// Exact scaled fee and combined quote cost; no intermediate
    /// multiplication rounding or silently lost fee component.
    pub(crate) fn with_taker_fee(self, fee_bps: Decimal) -> Option<(Decimal, Decimal)> {
        let fee = exact::mul_scaled(self.quote_notional, fee_bps, 4)?;
        let total = exact::add(self.midpoint_crossing_cost, fee)?;
        Some((fee, total))
    }
}

#[cfg(test)]
mod tests;
