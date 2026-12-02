//! F04.03 — Local simulated Spot capital after tracked order reservations.
//! This is neither an exchange free-balance query nor an admission decision.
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
        if ledger_balance < Decimal::ZERO || reserved < Decimal::ZERO {
            return None;
        }
        Some(Self {
            ledger_balance,
            reserved,
            unreserved: ledger_balance.checked_sub(reserved)?.max(Decimal::ZERO),
        })
    }
    /// Outstanding reservation deficit in the same asset. A valid, fully
    /// covered wallet has an explicit zero; inconsistent snapshots are unknown.
    pub fn reservation_shortfall(&self) -> Option<Decimal> {
        if Self::from_balances(self.ledger_balance, self.reserved)? != *self {
            return None;
        }
        Some(
            self.reserved
                .checked_sub(self.ledger_balance)?
                .max(Decimal::ZERO),
        )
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
}
