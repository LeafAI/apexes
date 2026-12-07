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
}
