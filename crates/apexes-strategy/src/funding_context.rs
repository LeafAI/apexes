//! Settlement-boundary historical final funding observation, not a forecast.
use apexes_core::{AssetClass, Instrument, Venue};
use chrono::{DateTime, Utc};
use rust_decimal::Decimal;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObservedFundingContext {
    pub source_id: String,
    pub symbol: String,
    pub venue: Venue,
    pub quote_currency: String,
    pub boundary: DateTime<Utc>,
    pub published_at: DateTime<Utc>,
    pub rate_bps: Decimal,
    pub settlement_price: Decimal,
}

impl ObservedFundingContext {
    /// Shared source-label preflight for offline policy admission and callback views.
    /// This checks metadata, not source authenticity.
    pub fn valid_source_id(source_id: &str) -> bool {
        !source_id.is_empty()
            && source_id.len() <= 256
            && source_id.trim() == source_id
            && !source_id.chars().any(char::is_control)
    }

    fn valid(&self) -> bool {
        Self::valid_source_id(&self.source_id)
            && !self.symbol.is_empty()
            && !self.quote_currency.is_empty()
            && self.boundary.timestamp().rem_euclid(28800) == 0
            && self.boundary.timestamp_subsec_nanos() == 0
            && self.published_at == self.boundary
            && self.settlement_price > Decimal::ZERO
            && self.rate_bps >= Decimal::from(-10000)
            && self.rate_bps <= Decimal::from(10000)
    }

    /// No forward fill or lookahead: final rates belong to one boundary.
    pub fn matches_at(&self, instrument: &Instrument, now: DateTime<Utc>) -> bool {
        self.valid()
            && now == self.boundary
            && instrument.symbol == self.symbol
            && instrument.venue == self.venue
            && instrument.asset_class == AssetClass::Perpetual
            && instrument.multiplier == Decimal::ONE
            && instrument.quote_currency.as_deref() == Some(self.quote_currency.as_str())
    }

    /// Hypothetical payment for signed position quantity at this historical
    /// settlement only. Positive is paid, negative received, in quote units.
    /// Not the actual ledger movement and not the next funding estimate.
    pub fn estimate_payment(&self, signed_quantity: Decimal) -> Option<Decimal> {
        if !self.valid() || signed_quantity.is_zero() {
            return None;
        }
        crate::funding_arithmetic::payment(signed_quantity, self.settlement_price, self.rate_bps, 4)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use apexes_core::MarketType;
    use chrono::TimeDelta;
    use rust_decimal_macros::dec;

    #[test]
    fn funding_source_metadata_requires_bounded_unpadded_control_free_label() {
        for invalid in [
            String::new(),
            " ".into(),
            " source".into(),
            "source ".into(),
            "bad\nsource".into(),
            "a".repeat(257),
        ] {
            assert!(!ObservedFundingContext::valid_source_id(&invalid));
        }
        assert!(ObservedFundingContext::valid_source_id(
            "fixture final settlement rates v1"
        ));
        assert!(ObservedFundingContext::valid_source_id(&"a".repeat(256)));
    }

    #[test]
    fn final_funding_scope_and_arithmetic_fail_closed() {
        let boundary = DateTime::from_timestamp(28800, 0).unwrap();
        let mut context = ObservedFundingContext {
            source_id: "fixture".into(),
            symbol: "BTCUSDT".into(),
            venue: Venue::Binance,
            quote_currency: "USDT".into(),
            boundary,
            published_at: boundary,
            rate_bps: dec!(10),
            settlement_price: dec!(120),
        };
        let mut instrument = Instrument::new(
            "BTCUSDT",
            MarketType::Crypto,
            Venue::Binance,
            AssetClass::Perpetual,
            Some("BTC".into()),
            Some("USDT".into()),
            dec!(0.01),
            dec!(0.001),
            Decimal::ONE,
        )
        .unwrap();
        assert!(context.matches_at(&instrument, boundary));
        context.published_at = boundary - TimeDelta::nanoseconds(1);
        assert!(!context.matches_at(&instrument, boundary));
        context.published_at = boundary;
        assert!(!context.matches_at(&instrument, boundary - TimeDelta::nanoseconds(1)));
        assert!(!context.matches_at(&instrument, boundary + TimeDelta::nanoseconds(1)));
        instrument.multiplier = dec!(2);
        assert!(!context.matches_at(&instrument, boundary));
        instrument.multiplier = Decimal::ONE;
        instrument.asset_class = AssetClass::Spot;
        assert!(!context.matches_at(&instrument, boundary));
        assert_eq!(context.estimate_payment(dec!(1)), Some(dec!(0.12)));
        assert_eq!(context.estimate_payment(dec!(-1)), Some(dec!(-0.12)));
        assert_eq!(context.estimate_payment(Decimal::MAX), None);
        assert_eq!(context.estimate_payment(Decimal::ZERO), None);
        context.settlement_price = dec!(0.01);
        assert_eq!(context.estimate_payment(Decimal::new(1, 28)), None);
        context.settlement_price = dec!(120);
        context.rate_bps = Decimal::ZERO;
        assert_eq!(context.estimate_payment(Decimal::ONE), Some(Decimal::ZERO));
        context.published_at = boundary + TimeDelta::nanoseconds(1);
        assert_eq!(context.estimate_payment(Decimal::ONE), None);
    }
    #[test]
    fn final_funding_amount_requires_exact_notional_and_scaled_payment() {
        let boundary = DateTime::from_timestamp(28800, 0).unwrap();
        let mut context = ObservedFundingContext {
            source_id: "fixture".into(),
            symbol: "BTCUSDT".into(),
            venue: Venue::Binance,
            quote_currency: "USDT".into(),
            boundary,
            published_at: boundary,
            rate_bps: dec!(5000),
            settlement_price: dec!(3),
        };
        let tiny = Decimal::new(1, 28);
        assert_eq!(context.estimate_payment(tiny), None);
        assert_eq!(context.estimate_payment(-tiny), None);
        assert_eq!(
            context.estimate_payment(tiny * dec!(2)),
            Some(tiny * dec!(3))
        );
        context.settlement_price = Decimal::ONE;
        context.rate_bps = dec!(10000);
        assert_eq!(context.estimate_payment(Decimal::MAX), Some(Decimal::MAX));
        assert_eq!(context.estimate_payment(Decimal::MIN), Some(Decimal::MIN));
        context.rate_bps = dec!(-10000);
        assert_eq!(context.estimate_payment(Decimal::MAX), Some(Decimal::MIN));
        context.settlement_price = dec!(1.5);
        context.rate_bps = Decimal::ZERO;
        assert_eq!(context.estimate_payment(tiny), None);
        assert_eq!(context.estimate_payment(dec!(2)), Some(Decimal::ZERO));
    }
}
