//! A bounded hypothetical multi-level walk of the strict simulator's
//! remaining depth. Never a live quote, submission decision, or fill.
use crate::{BookObservation, BookSource, CostObservation, CostSource, StrategyContext};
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
        let walk = crate::depth_walk::walk(&self.bids, &self.asks, side, quantity)?;
        let (taker_fee, combined_cost) = walk.with_taker_fee(self.costs.taker_fee_bps())?;
        Some(ModeledDepthCostEstimate {
            quantity,
            levels_used: walk.levels_used,
            vwap: walk.vwap,
            midpoint: walk.midpoint,
            quote_notional: walk.quote_notional,
            midpoint_crossing_cost: walk.midpoint_crossing_cost,
            slippage_bps: walk.slippage_bps,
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
