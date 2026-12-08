//! Exchange-observed fee and execution-cost evidence shared across gateways,
//! OMS, live trading, and strategy context.

use chrono::{DateTime, Utc};
use rust_decimal::Decimal;

/// Authenticated account-level Spot fee schedule observed from an exchange.
/// Rates are fractions (not basis points); maker/taker rates are the
/// conservative maximum across buy and sell sides. Discounted rates are
/// informational only and never replace the undiscounted reservation rate.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SpotFeeSchedule {
    pub symbol: String,
    pub maker_rate: Decimal,
    pub taker_rate: Decimal,
    pub discounted_maker_rate: Decimal,
    pub discounted_taker_rate: Decimal,
    pub observed_at: DateTime<Utc>,
    pub discount_asset: Option<String>,
}

impl SpotFeeSchedule {
    pub fn valid(&self) -> bool {
        let valid_asset = |asset: &str| {
            !asset.is_empty()
                && asset.len() <= 24
                && asset
                    .bytes()
                    .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit())
        };
        !self.symbol.is_empty()
            && self.symbol.len() <= 32
            && self
                .symbol
                .bytes()
                .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit())
            && self.maker_rate >= Decimal::ZERO
            && self.maker_rate < Decimal::ONE
            && self.taker_rate >= Decimal::ZERO
            && self.taker_rate < Decimal::ONE
            && self.discounted_maker_rate >= Decimal::ZERO
            && self.discounted_maker_rate <= self.maker_rate
            && self.discounted_taker_rate >= Decimal::ZERO
            && self.discounted_taker_rate <= self.taker_rate
            && self.discount_asset.as_deref().is_none_or(valid_asset)
            && (self.discount_asset.is_some()
                || (self.discounted_maker_rate == self.maker_rate
                    && self.discounted_taker_rate == self.taker_rate))
    }
}

/// Authenticated account-level Binance USD-M perpetual commission rates.
/// Fractions, not bps. This is not a funding observation, a fee-asset
/// reservation, a guarantee of discounts, or a venue execution quote.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FuturesFeeSchedule {
    pub symbol: String,
    pub maker_rate: Decimal,
    pub taker_rate: Decimal,
    pub observed_at: DateTime<Utc>,
}

impl FuturesFeeSchedule {
    /// Only explicitly configured unit-multiplier linear USDT/USDC perpetuals
    /// with exact native symbol identity. No inverse, dated or inferred pair.
    pub fn supports(instrument: &crate::Instrument) -> bool {
        let Some(base) = instrument.base_currency.as_deref() else {
            return false;
        };
        let Some(quote) = instrument.quote_currency.as_deref() else {
            return false;
        };
        let valid = |asset: &str| {
            !asset.is_empty()
                && asset.len() <= 24
                && asset
                    .bytes()
                    .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit())
        };
        instrument.venue == crate::Venue::Binance
            && instrument.market_type == crate::MarketType::Crypto
            && instrument.asset_class == crate::AssetClass::Perpetual
            && instrument.multiplier == Decimal::ONE
            && matches!(quote, "USDT" | "USDC")
            && valid(base)
            && base != quote
            && instrument.symbol.len() <= 32
            && instrument.symbol == format!("{base}{quote}")
    }

    pub fn valid(&self) -> bool {
        !self.symbol.is_empty()
            && self.symbol.len() <= 32
            && self
                .symbol
                .bytes()
                .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit())
            && [self.maker_rate, self.taker_rate]
                .iter()
                .all(|rate| *rate >= Decimal::ZERO && *rate < Decimal::ONE)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    fn schedule() -> SpotFeeSchedule {
        SpotFeeSchedule {
            symbol: "BTCUSDT".into(),
            maker_rate: dec!(0.001),
            taker_rate: dec!(0.0012),
            discounted_maker_rate: dec!(0.00075),
            discounted_taker_rate: dec!(0.0009),
            observed_at: Utc::now(),
            discount_asset: Some("BNB".into()),
        }
    }

    #[test]
    fn fee_schedule_validates_rates_symbol_and_discount_semantics() {
        assert!(schedule().valid());

        let mut invalid = schedule();
        invalid.symbol = "BTC/USDT".into();
        assert!(!invalid.valid());

        let mut invalid = schedule();
        invalid.maker_rate = Decimal::ONE;
        assert!(!invalid.valid());

        let mut invalid = schedule();
        invalid.taker_rate = dec!(-0.001);
        assert!(!invalid.valid());

        let mut invalid = schedule();
        invalid.discounted_taker_rate = invalid.taker_rate + dec!(0.0001);
        assert!(!invalid.valid());

        let mut invalid = schedule();
        invalid.discount_asset = None;
        assert!(!invalid.valid());

        let mut invalid = schedule();
        invalid.discount_asset = Some("bnb".into());
        assert!(!invalid.valid());

        let mut invalid = schedule();
        invalid.discount_asset = Some("BNB-USD".into());
        assert!(!invalid.valid());

        let mut invalid = schedule();
        invalid.discount_asset = Some(String::new());
        assert!(!invalid.valid());

        let mut invalid = schedule();
        invalid.discounted_maker_rate = Decimal::ZERO;
        invalid.discount_asset = None;
        assert!(!invalid.valid());

        let mut invalid = schedule();
        invalid.discounted_maker_rate = Decimal::ONE;
        assert!(!invalid.valid());
    }
    #[test]
    fn futures_scope_requires_explicit_native_linear_contract() {
        let instrument = crate::Instrument::new(
            "BTCUSDT",
            crate::MarketType::Crypto,
            crate::Venue::Binance,
            crate::AssetClass::Perpetual,
            Some("BTC".into()),
            Some("USDT".into()),
            dec!(0.01),
            dec!(0.001),
            Decimal::ONE,
        )
        .unwrap();
        assert!(FuturesFeeSchedule::supports(&instrument));
        assert!(FuturesFeeSchedule::supports(&crate::Instrument {
            symbol: "BTCUSDC".into(),
            quote_currency: Some("USDC".into()),
            ..instrument.clone()
        }));
        for invalid in [
            crate::Instrument {
                multiplier: dec!(10),
                ..instrument.clone()
            },
            crate::Instrument {
                quote_currency: Some("USD".into()),
                ..instrument.clone()
            },
            crate::Instrument {
                base_currency: None,
                ..instrument.clone()
            },
            crate::Instrument {
                base_currency: Some("ETH".into()),
                ..instrument.clone()
            },
            crate::Instrument {
                asset_class: crate::AssetClass::Spot,
                ..instrument.clone()
            },
            crate::Instrument {
                symbol: "BTCUSDT_260101".into(),
                ..instrument.clone()
            },
        ] {
            assert!(!FuturesFeeSchedule::supports(&invalid), "{invalid:?}");
        }
    }

    #[test]
    fn futures_schedule_refuses_negative_or_unbounded_rates_and_bad_symbol() {
        let schedule = FuturesFeeSchedule {
            symbol: "BTCUSDT".into(),
            maker_rate: dec!(0.0002),
            taker_rate: dec!(0.0004),
            observed_at: Utc::now(),
        };
        assert!(schedule.valid());
        assert!(
            FuturesFeeSchedule {
                maker_rate: Decimal::ZERO,
                taker_rate: Decimal::ZERO,
                ..schedule.clone()
            }
            .valid()
        );
        for invalid in [
            FuturesFeeSchedule {
                maker_rate: dec!(-0.001),
                ..schedule.clone()
            },
            FuturesFeeSchedule {
                taker_rate: Decimal::ONE,
                ..schedule.clone()
            },
            FuturesFeeSchedule {
                symbol: "BTC/USDT".into(),
                ..schedule.clone()
            },
            FuturesFeeSchedule {
                symbol: "".into(),
                ..schedule.clone()
            },
            FuturesFeeSchedule {
                symbol: "A".repeat(33),
                ..schedule.clone()
            },
        ] {
            assert!(!invalid.valid());
        }
    }
}
