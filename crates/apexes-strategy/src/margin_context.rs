//! F04.03 — Read-only local ledger margin context for a unique event instrument.
//! Not an exchange balance, available capital calculation or admission decision.
use crate::StrategyContext;
use apexes_core::{AssetClass, MarginMode, MarketEvent};
use rust_decimal::Decimal;

/// Coverage of local maintenance inputs, not verification of account equity,
/// mark freshness, exchange rules, or economic validity of the ratio.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MarginInputCoverage {
    pub scoped_positions: usize,
    pub maintenance_requirements_known: usize,
    pub positive_marks_present: usize,
}

impl MarginInputCoverage {
    pub fn maintenance_complete(self) -> bool {
        self.scoped_positions > 0 && self.maintenance_requirements_known == self.scoped_positions
    }

    pub fn marks_complete(self) -> bool {
        self.scoped_positions > 0 && self.positive_marks_present == self.scoped_positions
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MarginObservation {
    pub mode: MarginMode,
    pub leverage: Decimal,
    pub allocated_margin: Decimal,
    pub margin_ratio: Option<Decimal>,
    pub liquidation_price: Option<Decimal>,
    pub input_coverage: Option<MarginInputCoverage>,
}

impl StrategyContext<'_> {
    /// The symbol-keyed ledger is usable only for a unique perpetual event
    /// instrument. Missing margin data is unavailable, never zero.
    pub fn event_margin(&self, event: &MarketEvent) -> Option<MarginObservation> {
        let market = self.market.filter(|m| m.matches(event))?;
        let instrument = market.instrument();
        if instrument.asset_class != AssetClass::Perpetual {
            return None;
        }
        let position = self.positions.get(&instrument.symbol)?;
        let status = self.margin_status.get(&instrument.symbol)?;
        let mode = position.margin_mode?;
        let leverage = position.leverage?;
        if position.symbol != instrument.symbol
            || position.quantity.is_zero()
            || leverage <= Decimal::ZERO
            || position.allocated_margin < Decimal::ZERO
        {
            return None;
        }
        Some(MarginObservation {
            mode,
            leverage,
            allocated_margin: position.allocated_margin,
            input_coverage: market.margin_input_coverage(),
            margin_ratio: status.margin_ratio,
            liquidation_price: if mode == MarginMode::Isolated {
                status.liquidation_price
            } else {
                None
            },
        })
    }
}
