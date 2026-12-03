//! Per-strategy Spot inventory and fixed-reference value attribution.

use std::collections::BTreeMap;

use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::{Amounts, ExecutionDebit, Reservation};

pub type StrategyAllocations = BTreeMap<String, Amounts>;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StrategyAttribution {
    pub opening: Amounts,
    pub balances: Amounts,
    pub available: Amounts,
    pub orders: BTreeMap<Uuid, Reservation>,
    pub fills: BTreeMap<String, (Uuid, ExecutionDebit)>,
    pub fees: Amounts,
    /// Net change in inventory value at the supplied common reference
    /// marks (including fees), not realized or live mark-to-market P&L.
    pub reference_pnl: Decimal,
}

/// One account's strategy partitions at one ledger boundary. Reference
/// value is not realized cost-basis or live mark-to-market P&L.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AccountAttributionReview {
    pub frozen: bool,
    pub reference_marks: Amounts,
    pub opening: Amounts,
    pub balances: Amounts,
    pub native_fees: Amounts,
    pub reference_pnl: Decimal,
    pub strategies: BTreeMap<String, StrategyAttribution>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct AttributionState {
    pub(super) opening: StrategyAllocations,
    pub(super) balances: StrategyAllocations,
    pub(super) marks: Amounts,
}

pub(super) fn total(allocations: &StrategyAllocations) -> Option<Amounts> {
    let mut totals = Amounts::new();
    for balances in allocations.values() {
        for (asset, amount) in balances {
            super::ledger::add(&mut totals, asset, *amount)?;
        }
    }
    Some(totals)
}

pub(super) fn value(balances: &Amounts, marks: &Amounts) -> Option<Decimal> {
    balances
        .iter()
        .try_fold(Decimal::ZERO, |sum, (asset, amount)| {
            sum.checked_add(amount.checked_mul(*marks.get(asset)?)?)
        })
}

impl AttributionState {
    pub(super) fn report(
        &self,
        strategy: &str,
        orders: BTreeMap<Uuid, Reservation>,
        fills: BTreeMap<String, (Uuid, ExecutionDebit)>,
        frozen: bool,
    ) -> Result<StrategyAttribution, String> {
        let opening = self.opening.get(strategy).ok_or("unknown strategy")?;
        let balances = self
            .balances
            .get(strategy)
            .ok_or("missing strategy balances")?;
        let mut available = if frozen {
            Amounts::new()
        } else {
            balances.clone()
        };
        if !frozen {
            for reservation in orders.values().filter(|r| !r.terminal) {
                for (asset, amount) in &reservation.remaining {
                    super::ledger::add(&mut available, asset, -*amount)
                        .ok_or("invalid strategy reservation")?;
                }
            }
        }
        let mut fees = Amounts::new();
        for (_, execution) in fills.values() {
            for (asset, amount) in &execution.fees {
                super::ledger::add(&mut fees, asset, *amount).ok_or("fee sum overflow")?;
            }
        }
        let reference_pnl = value(balances, &self.marks)
            .and_then(|closing| closing.checked_sub(value(opening, &self.marks)?))
            .ok_or("reference valuation unavailable")?;
        Ok(StrategyAttribution {
            opening: opening.clone(),
            balances: balances.clone(),
            available,
            orders,
            fills,
            fees,
            reference_pnl,
        })
    }
}
