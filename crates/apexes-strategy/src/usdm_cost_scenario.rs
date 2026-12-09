//! A detached hypothetical USD-M execution and next-settlement cost scenario.
//! The caller chooses both order size and signed exposure at the boundary;
//! neither implies that the order executes or that a position will be held.
use crate::{
    CostSource, LiveDepthCostContext, LiveDepthCostEstimate, NextFundingContext, StrategyContext,
    depth_arithmetic as exact,
};
use apexes_core::{FuturesFeeSchedule, MarketEvent, Side};
use chrono::{DateTime, Utc};
use rust_decimal::Decimal;

#[derive(Debug, Clone, PartialEq)]
pub struct UsdmCostScenario {
    execution: LiveDepthCostContext,
    funding: NextFundingContext,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct UsdmCostScenarioEstimate {
    pub execution: LiveDepthCostEstimate,
    pub signed_boundary_quantity: Decimal,
    pub indicative_boundary_notional: Decimal,
    /// Positive is a hypothetical debit; negative is a credit.
    pub indicative_funding_payment: Decimal,
    /// Crossing cost plus taker fee plus signed indicative payment.
    /// Can be negative. Not P&L, realized funding, or guaranteed savings.
    pub net_hypothetical_cost: Decimal,
}

impl UsdmCostScenario {
    /// Require all three sources at the same actual callback decision time,
    /// the same exact supported linear instrument, and the owned live funding
    /// cache. Never fall back to a directly decoded simulated mark event.
    pub fn for_event(event: &MarketEvent, ctx: &StrategyContext<'_>) -> Option<Self> {
        let market = ctx.market_for_event(event)?;
        let instrument = market.instrument();
        if !FuturesFeeSchedule::supports(instrument) {
            return None;
        }
        let execution = LiveDepthCostContext::for_event(event, ctx)?;
        let funding = NextFundingContext::for_event(event, ctx)?;
        if execution.fee_source() != CostSource::LiveBinanceUsdmCommission
            || !funding.retained_live()
            || !funding.matches_at(instrument, ctx.now)
            || execution.quote_currency() != funding.quote_currency()
        {
            return None;
        }
        Some(Self { execution, funding })
    }

    pub fn execution(&self) -> &LiveDepthCostContext {
        &self.execution
    }

    pub fn funding(&self) -> &NextFundingContext {
        &self.funding
    }

    pub fn decision_at(&self) -> DateTime<Utc> {
        self.funding.decision_at()
    }

    /// Estimate only a complete retained depth walk and an explicitly supplied
    /// signed base-unit position at the next boundary. Zero exposure is an
    /// explicit flat scenario, not a substitute for missing mark evidence.
    /// Does not infer existing holdings, closing/reducing orders, leverage,
    /// margin, future fills, position persistence or future funding rates.
    pub fn estimate(
        &self,
        side: Side,
        order_quantity: Decimal,
        signed_boundary_quantity: Decimal,
    ) -> Option<UsdmCostScenarioEstimate> {
        let execution = self.execution.estimate(side, order_quantity)?;
        let indicative_boundary_notional =
            exact::mul(signed_boundary_quantity.abs(), self.funding.mark_price())?;
        let indicative_funding_payment = if signed_boundary_quantity.is_zero() {
            Decimal::ZERO
        } else {
            self.funding.estimate_payment(signed_boundary_quantity)?
        };
        let crossing_and_fee = execution.combined_quote_equivalent;
        // Preserve signed credits without rounded subtraction or unsigned
        // underflow. Refuse any amount that cannot be represented exactly.
        let net_hypothetical_cost = if indicative_funding_payment.is_sign_negative() {
            let credit = indicative_funding_payment.abs();
            if credit > crossing_and_fee {
                -exact::sub(credit, crossing_and_fee)?
            } else {
                exact::sub(crossing_and_fee, credit)?
            }
        } else {
            exact::add(crossing_and_fee, indicative_funding_payment)?
        };
        Some(UsdmCostScenarioEstimate {
            execution,
            signed_boundary_quantity,
            indicative_boundary_notional,
            indicative_funding_payment,
            net_hypothetical_cost,
        })
    }
}

#[cfg(test)]
pub(crate) mod tests;
