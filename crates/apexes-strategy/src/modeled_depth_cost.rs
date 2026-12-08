//! A bounded hypothetical multi-level walk of the strict simulator's
//! remaining depth. Never a live quote, submission decision, or fill.
use crate::{BookObservation, BookSource, CostObservation, CostSource, FeeRole, StrategyContext};
use apexes_core::{AssetClass, Instrument, MarketEvent, PriceLevel, Side};
use chrono::{DateTime, Utc};
use rust_decimal::Decimal;

pub const MAX_MODELED_DEPTH_LEVELS: usize = 1_000;

#[derive(Debug, Clone, PartialEq)]
pub struct ModeledDepthCostContext {
    instrument: Instrument,
    book: BookObservation,
    costs: CostObservation,
    bids: Vec<PriceLevel>,
    asks: Vec<PriceLevel>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ModeledDepthCostEstimate {
    pub quantity: Decimal,
    pub levels_used: usize,
    pub vwap: Decimal,
    pub midpoint: Decimal,
    pub quote_notional: Decimal,
    pub midpoint_crossing_cost: Decimal,
    pub slippage_bps: Decimal,
    pub taker_fee: Decimal,
    pub combined_cost: Decimal,
}

impl ModeledDepthCostContext {
    /// Called by the strict matching executor with the same book and
    /// consumption overlay it uses for orders. Refuse oversized books
    /// rather than silently truncate them or approximate missing levels.
    pub fn new(
        instrument: &Instrument,
        book: BookObservation,
        costs: CostObservation,
        bids: Vec<PriceLevel>,
        asks: Vec<PriceLevel>,
        event: &MarketEvent,
    ) -> Option<Self> {
        if instrument.asset_class != AssetClass::Spot
            || instrument.multiplier != Decimal::ONE
            || book.source != BookSource::SimulatedRemainingDepth
            || costs.source() != CostSource::FrozenSimulated
            || !costs.matches(event, instrument)
            || matches!(event, MarketEvent::Depth(depth)
                if depth.asset_class.is_some_and(|product| product != instrument.asset_class))
            || !book.matches_at(event, book.decision_at)
            || !valid_levels(&bids, true)
            || !valid_levels(&asks, false)
            || bids.first().copied() != book.best_bid
            || asks.first().copied() != book.best_ask
            || book.spread().is_none()
        {
            return None;
        }
        Some(Self {
            instrument: instrument.clone(),
            book,
            costs,
            bids,
            asks,
        })
    }

    pub fn matches_at(
        &self,
        instrument: &Instrument,
        event: &MarketEvent,
        now: DateTime<Utc>,
    ) -> bool {
        &self.instrument == instrument
            && self.book.matches_at(event, now)
            && self.costs.matches_at(event, instrument, now)
            && !matches!(event, MarketEvent::Depth(depth)
                if depth.asset_class.is_some_and(|product| product != instrument.asset_class))
    }

    /// Require the attached executor snapshot and independently exposed
    /// callback top-of-book and fee inputs to agree. Frozen funding is
    /// not part of this Spot estimate.
    pub fn for_event<'a>(event: &MarketEvent, ctx: &StrategyContext<'a>) -> Option<&'a Self> {
        let market = ctx.market.filter(|market| market.matches(event))?;
        let selected = market.modeled_depth_cost()?;
        let costs = ctx.costs.as_ref()?;
        (selected.matches_at(market.instrument(), event, ctx.now)
            && ctx.book.as_ref() == Some(&selected.book)
            && costs.source() == CostSource::FrozenSimulated
            && costs.matches_at(event, market.instrument(), ctx.now)
            && costs.maker_fee_bps() == selected.costs.maker_fee_bps()
            && costs.taker_fee_bps() == selected.costs.taker_fee_bps())
        .then_some(selected)
    }

    pub fn book(&self) -> &BookObservation {
        &self.book
    }

    pub fn quote_currency(&self) -> &str {
        self.costs.quote_currency()
    }

    pub fn taker_fee_bps(&self) -> Decimal {
        self.costs.taker_fee_bps()
    }

    pub fn bid_levels(&self) -> usize {
        self.bids.len()
    }

    pub fn ask_levels(&self) -> usize {
        self.asks.len()
    }

    /// Fully covered quantities only. Estimates against detached
    /// remaining liquidity, without mutating the execution book.
    pub fn estimate(&self, side: Side, quantity: Decimal) -> Option<ModeledDepthCostEstimate> {
        if quantity <= Decimal::ZERO {
            return None;
        }
        let (bid, ask) = (self.book.best_bid?.price, self.book.best_ask?.price);
        let midpoint = bid.checked_add(ask.checked_sub(bid)?.checked_div(Decimal::TWO)?)?;
        if midpoint <= bid || midpoint >= ask {
            return None;
        }
        let levels = match side {
            Side::Buy => &self.asks,
            Side::Sell => &self.bids,
        };
        let mut remaining = quantity;
        let mut quote_notional = Decimal::ZERO;
        let mut levels_used = 0;
        for level in levels {
            let taken = remaining.min(level.quantity);
            let amount = level.price.checked_mul(taken)?;
            let next = quote_notional.checked_add(amount)?;
            let unfilled = remaining.checked_sub(taken)?;
            // Refuse nonzero components erased by Decimal rounding.
            if amount <= Decimal::ZERO
                || next <= quote_notional
                || (quote_notional > Decimal::ZERO && next <= amount)
                || unfilled >= remaining
                || unfilled.is_sign_negative()
            {
                return None;
            }
            quote_notional = next;
            remaining = unfilled;
            levels_used += 1;
            if remaining.is_zero() {
                break;
            }
        }
        if !remaining.is_zero() || quote_notional <= Decimal::ZERO {
            return None;
        }
        let vwap = quote_notional.checked_div(quantity)?;
        let midpoint_notional = midpoint.checked_mul(quantity)?;
        if vwap <= Decimal::ZERO || midpoint_notional <= Decimal::ZERO {
            return None;
        }
        let midpoint_crossing_cost = match side {
            Side::Buy => quote_notional.checked_sub(midpoint_notional)?,
            Side::Sell => midpoint_notional.checked_sub(quote_notional)?,
        };
        if midpoint_crossing_cost <= Decimal::ZERO {
            return None;
        }
        let slippage_bps = midpoint_crossing_cost
            .checked_div(midpoint_notional)?
            .checked_mul(Decimal::from(10_000))?;
        if slippage_bps <= Decimal::ZERO {
            return None;
        }
        let taker_fee = self.costs.estimate_fee(quote_notional, FeeRole::Taker)?;
        let combined_cost = midpoint_crossing_cost.checked_add(taker_fee)?;
        if combined_cost <= taker_fee
            || combined_cost < midpoint_crossing_cost
            || (taker_fee > Decimal::ZERO && combined_cost == midpoint_crossing_cost)
        {
            return None;
        }
        Some(ModeledDepthCostEstimate {
            quantity,
            levels_used,
            vwap,
            midpoint,
            quote_notional,
            midpoint_crossing_cost,
            slippage_bps,
            taker_fee,
            combined_cost,
        })
    }
}

fn valid_levels(levels: &[PriceLevel], bids: bool) -> bool {
    !levels.is_empty()
        && levels.len() <= MAX_MODELED_DEPTH_LEVELS
        && levels
            .iter()
            .all(|level| level.price > Decimal::ZERO && level.quantity > Decimal::ZERO)
        && levels.windows(2).all(|pair| {
            if bids {
                pair[0].price > pair[1].price
            } else {
                pair[0].price < pair[1].price
            }
        })
}

#[cfg(test)]
pub(crate) mod tests;
