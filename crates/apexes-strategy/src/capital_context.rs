//! F04.03 — Local Spot capital after tracked simulated or managed OMS reservations.
//! This is neither an exchange free-balance query nor an admission decision.
use crate::StrategyContext;
use apexes_core::{AssetClass, MarketEvent, SpotWalletObservation};
use rust_decimal::Decimal;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CapitalObservation {
    pub ledger_balance: Decimal,
    pub reserved: Decimal,
    pub unreserved: Decimal,
}

impl CapitalObservation {
    /// A shortfall is visible in ledger_balance versus reserved; never
    /// publish negative spendable capital or hide the outstanding hold.
    pub fn from_balances(ledger_balance: Decimal, reserved: Decimal) -> Option<Self> {
        let (unreserved, _) = crate::depth_arithmetic::surplus_deficit(ledger_balance, reserved)?;
        Some(Self {
            ledger_balance,
            reserved,
            unreserved,
        })
    }
    /// Read-only exact total of independently recorded nonnegative holds.
    /// Normalize only after summing; a rounded intermediate Decimal must
    /// not manufacture spendable capital. Empty input is known zero.
    pub fn from_reservations(
        ledger_balance: Decimal,
        reservations: impl IntoIterator<Item = Decimal>,
    ) -> Option<Self> {
        let mut total = crate::depth_arithmetic::NonnegativeSum::default();
        for amount in reservations {
            total.push(amount)?;
        }
        Self::from_balances(ledger_balance, total.finish()?)
    }

    /// Outstanding reservation deficit in the same asset. A valid, fully
    /// covered wallet has an explicit zero; inconsistent snapshots are unknown.
    pub fn reservation_shortfall(&self) -> Option<Decimal> {
        if Self::from_balances(self.ledger_balance, self.reserved)? != *self {
            return None;
        }
        Some(crate::depth_arithmetic::surplus_deficit(self.ledger_balance, self.reserved)?.1)
    }
}

/// Source provenance of the whole local reservation snapshot. A managed
/// observation is still modeled local capital, not exchange reconciliation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CapitalSource {
    SimulatedSpotReservations,
    ManagedOmsSpotReservations,
}

impl CapitalSource {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::SimulatedSpotReservations => "simulated_spot_reservations",
            Self::ManagedOmsSpotReservations => "managed_oms_spot_reservations",
        }
    }
}

/// Keep source and amounts together, including an explicitly empty map.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CapitalSnapshot {
    source: CapitalSource,
    rows: std::collections::HashMap<String, CapitalObservation>,
}

impl CapitalSnapshot {
    pub fn simulated(rows: std::collections::HashMap<String, CapitalObservation>) -> Self {
        Self {
            source: CapitalSource::SimulatedSpotReservations,
            rows,
        }
    }

    pub fn managed_oms(rows: std::collections::HashMap<String, CapitalObservation>) -> Self {
        Self {
            source: CapitalSource::ManagedOmsSpotReservations,
            rows,
        }
    }

    pub fn source(&self) -> CapitalSource {
        self.source
    }

    pub fn rows(&self) -> &std::collections::HashMap<String, CapitalObservation> {
        &self.rows
    }
}

/// Pair-scoped view of independently sourced Spot capital. Local modeled
/// reservations and account wallet balances are not interchangeable.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SpotCapitalObservation {
    pub base_currency: String,
    pub quote_currency: String,
    pub local_source: Option<CapitalSource>,
    pub local_base: Option<CapitalObservation>,
    pub local_quote: Option<CapitalObservation>,
    pub venue_wallet: Option<SpotWalletObservation>,
}

impl StrategyContext<'_> {
    /// Read a qualified local reservation row. A missing asset, stale
    /// ledger value, negative or arithmetically inconsistent row is unknown.
    pub fn local_capital(&self, asset: &str) -> Option<CapitalObservation> {
        if asset.is_empty() {
            return None;
        }
        let row = *self.capital.as_ref()?.rows().get(asset)?;
        (self.ledger_balance(asset) == Some(row.ledger_balance)
            && row.reservation_shortfall().is_some())
        .then_some(row)
    }

    /// Scope authenticated wallet evidence to the actual callback and exact
    /// instrument. Neither a local ledger nor a missing wallet supplies it.
    pub fn event_spot_wallet(&self, event: &MarketEvent) -> Option<SpotWalletObservation> {
        self.market
            .filter(|market| market.matches(event))?
            .spot_wallet(self.now)
    }

    /// Observe local reservation rows for the selected Spot pair and, when
    /// independently qualified, its venue wallet. Local rows must agree
    /// with the current ledger and their exact reservation arithmetic.
    /// No local or venue evidence means the entire view is unavailable.
    pub fn spot_capital(&self, event: &MarketEvent) -> Option<SpotCapitalObservation> {
        let market = self.market.filter(|market| market.matches(event))?;
        let instrument = market.instrument();
        if instrument.asset_class != AssetClass::Spot || instrument.multiplier != Decimal::ONE {
            return None;
        }
        let base = instrument
            .base_currency
            .as_deref()
            .filter(|s| !s.is_empty())?;
        let quote = instrument
            .quote_currency
            .as_deref()
            .filter(|s| !s.is_empty() && *s != base)?;
        let local_base = self.local_capital(base);
        let local_quote = self.local_capital(quote);
        let venue_wallet = market.spot_wallet(self.now);
        if local_base.is_none() && local_quote.is_none() && venue_wallet.is_none() {
            return None;
        }
        Some(SpotCapitalObservation {
            base_currency: base.into(),
            quote_currency: quote.into(),
            local_source: if local_base.is_some() || local_quote.is_some() {
                self.capital.as_ref().map(CapitalSnapshot::source)
            } else {
                None
            },
            local_base,
            local_quote,
            venue_wallet,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn capital_keeps_shortfalls_visible_and_rejects_invalid_amounts() {
        let d = Decimal::from;
        let c = CapitalObservation::from_balances(d(100), d(40)).unwrap();
        assert_eq!(c.unreserved, d(60));
        let c = CapitalObservation::from_balances(d(10), d(20)).unwrap();
        assert_eq!(c.unreserved, Decimal::ZERO);
        assert_eq!(c.reserved, d(20));
        assert!(CapitalObservation::from_balances(d(-1), d(0)).is_none());
        assert!(CapitalObservation::from_balances(d(1), d(-1)).is_none());
    }
    #[test]
    fn reservation_shortfall_distinguishes_deficit_zero_and_invalid_snapshot() {
        let d = Decimal::from;
        assert_eq!(
            CapitalObservation::from_balances(d(100), d(40))
                .unwrap()
                .reservation_shortfall(),
            Some(Decimal::ZERO)
        );
        assert_eq!(
            CapitalObservation::from_balances(d(10), d(20))
                .unwrap()
                .reservation_shortfall(),
            Some(d(10))
        );
        assert_eq!(
            CapitalObservation::from_balances(Decimal::ZERO, Decimal::MAX)
                .unwrap()
                .reservation_shortfall(),
            Some(Decimal::MAX)
        );
        let inconsistent = CapitalObservation {
            ledger_balance: d(100),
            reserved: d(40),
            unreserved: d(99),
        };
        assert_eq!(inconsistent.reservation_shortfall(), None);
        let negative = CapitalObservation {
            ledger_balance: d(-1),
            reserved: d(1),
            unreserved: Decimal::ZERO,
        };
        assert_eq!(negative.reservation_shortfall(), None);
    }
    #[test]
    fn reservation_amounts_refuse_nonzero_rounding_and_keep_exact_complement() {
        use rust_decimal_macros::dec;
        let tiny = Decimal::new(1, 28);
        for (balance, reserved) in [
            (dec!(10), tiny),
            (tiny, dec!(10)),
            (Decimal::MAX, tiny),
            (tiny, Decimal::MAX),
        ] {
            assert!(CapitalObservation::from_balances(balance, reserved).is_none());
        }
        let covered = CapitalObservation::from_balances(dec!(2), tiny).unwrap();
        assert_eq!(covered.unreserved, dec!(1.9999999999999999999999999999));
        assert_eq!(covered.reservation_shortfall(), Some(Decimal::ZERO));
        let short = CapitalObservation::from_balances(tiny, dec!(2)).unwrap();
        assert_eq!(short.unreserved, Decimal::ZERO);
        assert_eq!(
            short.reservation_shortfall(),
            Some(dec!(1.9999999999999999999999999999))
        );
        let fabricated = CapitalObservation {
            ledger_balance: dec!(10),
            reserved: tiny,
            unreserved: dec!(10),
        };
        assert_eq!(fabricated.reservation_shortfall(), None);
    }
}

#[cfg(test)]
mod spot_capital_tests;

#[cfg(test)]
mod exact_reservation_tests;
