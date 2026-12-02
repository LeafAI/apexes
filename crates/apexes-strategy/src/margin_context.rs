//! F04.03 — Read-only local ledger margin context for a unique event instrument.
//! Not an exchange balance, available capital calculation or admission decision.
use crate::StrategyContext;
use apexes_core::{AssetClass, MarginMode, MarketEvent};
use rust_decimal::Decimal;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MarginObservation {
    pub mode: MarginMode,
    pub leverage: Decimal,
    pub allocated_margin: Decimal,
    pub margin_ratio: Option<Decimal>,
    pub liquidation_price: Option<Decimal>,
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
            margin_ratio: status.margin_ratio,
            liquidation_price: if mode == MarginMode::Isolated {
                status.liquidation_price
            } else {
                None
            },
        })
    }
}
