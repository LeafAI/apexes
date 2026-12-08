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

/// Local ledger margin-allocation view for a unique perpetual event
/// instrument. Not an exchange free-collateral query or admission decision.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MarginCapitalObservation {
    pub quote_currency: String,
    pub ledger_balance: Option<Decimal>,
    pub total_allocated_margin: Decimal,
    pub event_allocated_margin: Decimal,
    pub unallocated_quote: Option<Decimal>,
    pub allocation_shortfall: Option<Decimal>,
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

    /// Margin-aware local ledger capital for a unique perpetual event
    /// instrument. Missing quote balance remains unavailable, never zero;
    /// Spot instruments and invalid/overflowing ledger values return `None`.
    pub fn margin_capital(&self, event: &MarketEvent) -> Option<MarginCapitalObservation> {
        let market = self.market.filter(|m| m.matches(event))?;
        let instrument = market.instrument();
        if instrument.asset_class != AssetClass::Perpetual {
            return None;
        }
        let quote_currency = instrument
            .quote_currency
            .as_deref()
            .filter(|s| !s.is_empty())?;
        let mut total_allocated_margin = Decimal::ZERO;
        for position in self.positions.values() {
            if position.allocated_margin < Decimal::ZERO {
                return None;
            }
            if position.leverage.is_some() || !position.allocated_margin.is_zero() {
                total_allocated_margin =
                    total_allocated_margin.checked_add(position.allocated_margin)?;
            }
        }
        let event_allocated_margin = self
            .positions
            .get(&instrument.symbol)
            .map_or(Decimal::ZERO, |p| p.allocated_margin);
        let ledger_balance = match self.balances.get(quote_currency).copied() {
            Some(bal) if bal < Decimal::ZERO => return None,
            other => other,
        };
        let (unallocated_quote, allocation_shortfall) = match ledger_balance {
            Some(bal) => (
                Some(bal.checked_sub(total_allocated_margin)?.max(Decimal::ZERO)),
                Some(total_allocated_margin.checked_sub(bal)?.max(Decimal::ZERO)),
            ),
            None => (None, None),
        };
        Some(MarginCapitalObservation {
            quote_currency: quote_currency.to_owned(),
            ledger_balance,
            total_allocated_margin,
            event_allocated_margin,
            unallocated_quote,
            allocation_shortfall,
            input_coverage: market.margin_input_coverage(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{InstrumentContext, Position};
    use apexes_core::{AssetClass, Instrument, MarketType, TradeEvent, Venue};
    use rust_decimal_macros::dec;
    use std::collections::HashMap;

    fn perp(symbol: &str) -> Instrument {
        Instrument::new(
            symbol,
            MarketType::Crypto,
            Venue::Binance,
            AssetClass::Perpetual,
            Some("BTC".into()),
            Some("USDT".into()),
            dec!(0.1),
            dec!(0.001),
            dec!(1),
        )
        .unwrap()
    }

    fn trade(symbol: &str, now: chrono::DateTime<chrono::Utc>) -> MarketEvent {
        MarketEvent::Trade(TradeEvent {
            symbol: symbol.into(),
            venue: Venue::Binance,
            price: dec!(50000),
            quantity: dec!(1),
            side: None,
            trade_id: None,
            timestamp: now,
        })
    }

    #[test]
    fn margin_capital_preserves_missing_balance_shortfall_and_spot_exclusion() {
        let now = chrono::DateTime::from_timestamp(1_800_000_000, 0).unwrap();
        let btc_perp = perp("BTCUSDT");
        let eth_perp = perp("ETHUSDT");
        let instruments = vec![btc_perp.clone(), eth_perp];
        let rules = HashMap::new();
        let event = trade("BTCUSDT", now);
        let market = InstrumentContext::for_event(&event, &instruments, &rules)
            .unwrap()
            .with_margin_input_coverage(Some(MarginInputCoverage {
                scoped_positions: 2,
                maintenance_requirements_known: 2,
                positive_marks_present: 2,
            }));

        let positions = HashMap::from([
            (
                "BTCUSDT".into(),
                Position {
                    symbol: "BTCUSDT".into(),
                    quantity: dec!(1),
                    average_entry_price: dec!(50000),
                    leverage: Some(dec!(10)),
                    margin_mode: Some(MarginMode::Isolated),
                    allocated_margin: dec!(5000),
                },
            ),
            (
                "ETHUSDT".into(),
                Position {
                    symbol: "ETHUSDT".into(),
                    quantity: dec!(2),
                    average_entry_price: dec!(3000),
                    leverage: Some(dec!(5)),
                    margin_mode: Some(MarginMode::Cross),
                    allocated_margin: dec!(1200),
                },
            ),
        ]);
        let balances = HashMap::from([("USDT".into(), dec!(10000))]);
        let open_orders = HashMap::new();
        let open_parent_orders = HashMap::new();
        let margin_status = HashMap::new();

        macro_rules! make_ctx {
            ($p:expr, $b:expr, $m:expr) => {
                StrategyContext {
                    positions: $p,
                    balances: $b,
                    open_orders: &open_orders,
                    open_parent_orders: &open_parent_orders,
                    margin_status: &margin_status,
                    now,
                    market: $m,
                    book: None,
                    depth_book: None,
                    costs: None,
                    capital: None,
                    health: None,
                }
            };
        }
        let ctx = make_ctx!(&positions, &balances, Some(market));
        let obs = ctx.margin_capital(&event).unwrap();
        assert_eq!(obs.quote_currency, "USDT");
        assert_eq!(obs.ledger_balance, Some(dec!(10000)));
        assert_eq!(obs.total_allocated_margin, dec!(6200));
        assert_eq!(obs.event_allocated_margin, dec!(5000));
        assert_eq!(obs.unallocated_quote, Some(dec!(3800)));
        assert_eq!(obs.allocation_shortfall, Some(Decimal::ZERO));
        assert!(obs.input_coverage.unwrap().maintenance_complete());

        // Shortfall is visible when allocated_margin exceeds ledger_balance.
        let low_balances = HashMap::from([("USDT".into(), dec!(4000))]);
        let low_ctx = make_ctx!(&positions, &low_balances, Some(market));
        let low_obs = low_ctx.margin_capital(&event).unwrap();
        assert_eq!(low_obs.unallocated_quote, Some(Decimal::ZERO));
        assert_eq!(low_obs.allocation_shortfall, Some(dec!(2200)));

        // Missing quote balance stays unavailable, never zero.
        let empty_balances = HashMap::new();
        let missing_ctx = make_ctx!(&positions, &empty_balances, Some(market));
        let missing_obs = missing_ctx.margin_capital(&event).unwrap();
        assert_eq!(missing_obs.ledger_balance, None);
        assert_eq!(missing_obs.unallocated_quote, None);
        assert_eq!(missing_obs.allocation_shortfall, None);
        assert_eq!(missing_obs.total_allocated_margin, dec!(6200));

        // Negative balance or negative allocated margin refuses.
        let neg_balances = HashMap::from([("USDT".into(), dec!(-1))]);
        assert!(
            make_ctx!(&positions, &neg_balances, Some(market))
                .margin_capital(&event)
                .is_none()
        );
        let mut neg_positions = positions.clone();
        neg_positions.get_mut("ETHUSDT").unwrap().allocated_margin = dec!(-1);
        assert!(
            make_ctx!(&neg_positions, &balances, Some(market))
                .margin_capital(&event)
                .is_none()
        );

        // Spot instruments return None.
        let spot = Instrument::new(
            "BTCUSDT",
            MarketType::Crypto,
            Venue::Binance,
            AssetClass::Spot,
            Some("BTC".into()),
            Some("USDT".into()),
            dec!(0.01),
            dec!(0.001),
            dec!(1),
        )
        .unwrap();
        let spot_instruments = vec![spot];
        let spot_market = InstrumentContext::for_event(&event, &spot_instruments, &rules).unwrap();
        assert!(
            make_ctx!(&positions, &balances, Some(spot_market))
                .margin_capital(&event)
                .is_none()
        );
    }
}
