//! Narrow USD-M demo account observation from the owned quiescent session.
//! This is a historical reconciled snapshot, never a live collateral guarantee.
use apexes_core::{AssetClass, Instrument, MarketType, Venue};
use chrono::{DateTime, TimeDelta, Utc};
use rust_decimal::Decimal;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DemoAccountSource {
    FlatStartup,
    TerminalReconciliation,
    QuiescentReconciliation,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DemoAccountAmounts {
    pub wallet_usdt: Decimal,
    pub available_usdt: Decimal,
    pub isolated_wallet_usdt: Decimal,
    pub position_quantity: Decimal,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DemoAccountObservation {
    symbol: String,
    source: DemoAccountSource,
    requested_at: DateTime<Utc>,
    received_at: DateTime<Utc>,
    amounts: DemoAccountAmounts,
}

impl DemoAccountObservation {
    /// Bound age by the beginning of reconciliation, not just its completion.
    pub const MAX_AGE: TimeDelta = TimeDelta::seconds(30);

    pub fn new(
        symbol: String,
        source: DemoAccountSource,
        requested_at: DateTime<Utc>,
        received_at: DateTime<Utc>,
        amounts: DemoAccountAmounts,
    ) -> Option<Self> {
        let base = symbol.strip_suffix("USDT")?;
        if base.is_empty()
            || symbol.len() > 32
            || !base
                .bytes()
                .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit())
            || received_at < requested_at
            || received_at - requested_at > Self::MAX_AGE
            || amounts.wallet_usdt < Decimal::ZERO
            || amounts.available_usdt < Decimal::ZERO
            || amounts.isolated_wallet_usdt < Decimal::ZERO
            || (amounts.position_quantity.is_zero() && !amounts.isolated_wallet_usdt.is_zero())
            || (source == DemoAccountSource::FlatStartup
                && (!amounts.position_quantity.is_zero()
                    || amounts.available_usdt > amounts.wallet_usdt))
        {
            return None;
        }
        // Available balance can exceed wallet in a nonflat profitable account.
        // Neither of these amounts implies what this strategy may spend.
        Some(Self {
            symbol,
            source,
            requested_at,
            received_at,
            amounts,
        })
    }

    pub fn symbol(&self) -> &str {
        &self.symbol
    }

    pub fn source(&self) -> DemoAccountSource {
        self.source
    }

    pub fn requested_at(&self) -> DateTime<Utc> {
        self.requested_at
    }

    pub fn received_at(&self) -> DateTime<Utc> {
        self.received_at
    }

    pub fn amounts(&self) -> DemoAccountAmounts {
        self.amounts
    }

    pub fn fresh_at(&self, now: DateTime<Utc>) -> bool {
        self.received_at <= now && now - self.requested_at <= Self::MAX_AGE
    }

    pub fn matches_at(&self, instrument: &Instrument, now: DateTime<Utc>) -> bool {
        self.fresh_at(now)
            && instrument.symbol == self.symbol
            && instrument.venue == Venue::Binance
            && instrument.market_type == MarketType::Crypto
            && instrument.asset_class == AssetClass::Perpetual
            && instrument.multiplier == Decimal::ONE
            && instrument.quote_currency.as_deref() == Some("USDT")
            && instrument.base_currency.as_deref() == self.symbol.strip_suffix("USDT")
    }

    pub fn matches_projection(&self, wallet: Decimal, quantity: Decimal) -> bool {
        self.amounts.wallet_usdt == wallet && self.amounts.position_quantity == quantity
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    fn at() -> DateTime<Utc> {
        DateTime::from_timestamp(1_800_000_000, 0).unwrap()
    }

    fn amounts() -> DemoAccountAmounts {
        DemoAccountAmounts {
            wallet_usdt: dec!(100),
            available_usdt: dec!(110),
            isolated_wallet_usdt: dec!(20),
            position_quantity: dec!(-1),
        }
    }

    fn instrument() -> Instrument {
        Instrument::new(
            "BTCUSDT",
            MarketType::Crypto,
            Venue::Binance,
            AssetClass::Perpetual,
            Some("BTC".into()),
            Some("USDT".into()),
            dec!(0.1),
            dec!(0.001),
            Decimal::ONE,
        )
        .unwrap()
    }

    fn observation() -> DemoAccountObservation {
        DemoAccountObservation::new(
            "BTCUSDT".into(),
            DemoAccountSource::TerminalReconciliation,
            at(),
            at() + TimeDelta::seconds(2),
            amounts(),
        )
        .unwrap()
    }

    #[test]
    fn reconciled_snapshot_preserves_exact_amounts_and_boundaries() {
        let value = observation();
        assert_eq!(value.amounts(), amounts());
        assert_eq!(value.source(), DemoAccountSource::TerminalReconciliation);
        assert!(!value.fresh_at(at()));
        assert!(value.fresh_at(at() + TimeDelta::seconds(2)));
        assert!(value.fresh_at(at() + TimeDelta::seconds(30)));
        assert!(!value.fresh_at(at() + TimeDelta::seconds(30) + TimeDelta::nanoseconds(1)));
        assert!(value.matches_projection(dec!(100), dec!(-1)));
        assert!(!value.matches_projection(dec!(100), dec!(1)));
        assert!(!value.matches_projection(dec!(99), dec!(-1)));
    }

    #[test]
    fn no_future_or_slow_reconciliation() {
        for end in [
            at() - TimeDelta::nanoseconds(1),
            at() + TimeDelta::seconds(31),
        ] {
            assert!(
                DemoAccountObservation::new(
                    "BTCUSDT".into(),
                    DemoAccountSource::TerminalReconciliation,
                    at(),
                    end,
                    amounts()
                )
                .is_none()
            );
        }
    }

    #[test]
    fn exact_native_perpetual_scope_only() {
        let value = observation();
        let original = instrument();
        let now = at() + TimeDelta::seconds(2);
        assert!(value.matches_at(&original, now));
        for instrument in [
            Instrument {
                symbol: "ETHUSDT".into(),
                ..original.clone()
            },
            Instrument {
                asset_class: AssetClass::Spot,
                ..original.clone()
            },
            Instrument {
                base_currency: Some("ETH".into()),
                ..original.clone()
            },
            Instrument {
                quote_currency: Some("USDC".into()),
                ..original.clone()
            },
            Instrument {
                multiplier: dec!(2),
                ..original
            },
        ] {
            assert!(!value.matches_at(&instrument, now));
        }
        for symbol in ["USDT", "BTCUSDC", "btcusdt", "BTC-USDT", " BTCUSDT"] {
            assert!(
                DemoAccountObservation::new(
                    symbol.into(),
                    DemoAccountSource::TerminalReconciliation,
                    at(),
                    at(),
                    amounts()
                )
                .is_none()
            );
        }
    }

    #[test]
    fn flat_startup_requires_known_zero_position_and_valid_balances() {
        let flat = DemoAccountAmounts {
            wallet_usdt: dec!(100),
            available_usdt: dec!(100),
            isolated_wallet_usdt: Decimal::ZERO,
            position_quantity: Decimal::ZERO,
        };
        let zero = DemoAccountAmounts {
            wallet_usdt: Decimal::ZERO,
            available_usdt: Decimal::ZERO,
            ..flat
        };
        for a in [flat, zero] {
            assert!(
                DemoAccountObservation::new(
                    "BTCUSDT".into(),
                    DemoAccountSource::FlatStartup,
                    at(),
                    at(),
                    a
                )
                .is_some()
            );
        }
        for a in [
            DemoAccountAmounts {
                available_usdt: dec!(101),
                ..flat
            },
            DemoAccountAmounts {
                position_quantity: dec!(1),
                ..flat
            },
            DemoAccountAmounts {
                isolated_wallet_usdt: dec!(1),
                ..flat
            },
            DemoAccountAmounts {
                wallet_usdt: dec!(-1),
                ..flat
            },
            DemoAccountAmounts {
                available_usdt: dec!(-1),
                ..flat
            },
        ] {
            assert!(
                DemoAccountObservation::new(
                    "BTCUSDT".into(),
                    DemoAccountSource::FlatStartup,
                    at(),
                    at(),
                    a
                )
                .is_none()
            );
        }
    }

    #[test]
    fn terminal_snapshot_does_not_invent_nonflat_isolation_or_negative_balances() {
        for a in [
            DemoAccountAmounts {
                wallet_usdt: dec!(-1),
                ..amounts()
            },
            DemoAccountAmounts {
                available_usdt: dec!(-1),
                ..amounts()
            },
            DemoAccountAmounts {
                isolated_wallet_usdt: dec!(-1),
                ..amounts()
            },
            DemoAccountAmounts {
                position_quantity: Decimal::ZERO,
                ..amounts()
            },
        ] {
            assert!(
                DemoAccountObservation::new(
                    "BTCUSDT".into(),
                    DemoAccountSource::TerminalReconciliation,
                    at(),
                    at(),
                    a
                )
                .is_none()
            );
        }
    }
}
