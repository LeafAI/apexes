//! Read-only cross-source diagnostic. Equality of two sampled amounts is
//! not account reconciliation, a proof of ownership, or trading authority.
use crate::{CapitalObservation, CapitalSource, HealthPhase, StrategyContext, depth_arithmetic};
use apexes_core::{MarketEvent, SpotWalletBalance};
use chrono::{DateTime, Utc};
use rust_decimal::Decimal;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CapitalDifference {
    Equal,
    LocalExcess,
    VenueExcess,
}

impl CapitalDifference {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Equal => "equal",
            Self::LocalExcess => "local_excess",
            Self::VenueExcess => "venue_excess",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CapitalAmountComparison {
    pub ledger_balance: Decimal,
    pub venue_total: Decimal,
    pub difference: CapitalDifference,
    pub absolute_difference: Decimal,
}

impl CapitalAmountComparison {
    fn new(local: CapitalObservation, venue: SpotWalletBalance) -> Option<Self> {
        // Quiescent selected assets only. Do not subtract a second hold
        // from venue free balance or compare free against total when locked.
        if !local.reserved.is_zero()
            || local.reservation_shortfall()? != Decimal::ZERO
            || !venue.locked.is_zero()
        {
            return None;
        }
        let total = venue.total()?;
        let (surplus, deficit) = depth_arithmetic::surplus_deficit(local.ledger_balance, total)?;
        let (difference, absolute_difference) = if surplus > Decimal::ZERO {
            (CapitalDifference::LocalExcess, surplus)
        } else if deficit > Decimal::ZERO {
            (CapitalDifference::VenueExcess, deficit)
        } else {
            (CapitalDifference::Equal, Decimal::ZERO)
        };
        Some(Self {
            ledger_balance: local.ledger_balance,
            venue_total: total,
            difference,
            absolute_difference,
        })
    }
}

/// Both selected assets have explicit local and venue rows, in a managed
/// callback with no tracked orders or parent schedules and no relevant
/// locks/holds. Wallet time remains independent of local callback time.
/// Equality alone cannot establish external account exclusivity, exact
/// fill continuity or that the exchange snapshot is atomic with the OMS.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SpotCapitalComparison {
    pub base_currency: String,
    pub quote_currency: String,
    pub decision_at: DateTime<Utc>,
    pub wallet_requested_at: DateTime<Utc>,
    pub wallet_received_at: DateTime<Utc>,
    pub base: CapitalAmountComparison,
    pub quote: CapitalAmountComparison,
}

impl SpotCapitalComparison {
    pub fn amounts_match(&self) -> bool {
        self.base.difference == CapitalDifference::Equal
            && self.quote.difference == CapitalDifference::Equal
    }
}

impl StrategyContext<'_> {
    /// Compare explicit local ledger and venue totals only in a quiescent
    /// managed Spot callback. A simulated source, unavailable/stale rows,
    /// active orders, locked balances or exact arithmetic failure refuses
    /// the diagnostic rather than returning a false match.
    pub fn spot_capital_comparison(&self, event: &MarketEvent) -> Option<SpotCapitalComparison> {
        if !self.health.is_some_and(|h| {
            h.phase == Some(HealthPhase::Running) && !h.kill_switch_engaged && !h.blocks_submissions
        }) || !self.open_orders.is_empty()
            || !self.open_parent_orders.is_empty()
        {
            return None;
        }
        let capital = self.spot_capital(event)?;
        if capital.local_source != Some(CapitalSource::ManagedOmsSpotReservations) {
            return None;
        }
        let wallet = capital.venue_wallet?;
        Some(SpotCapitalComparison {
            base_currency: capital.base_currency,
            quote_currency: capital.quote_currency,
            decision_at: self.now,
            wallet_requested_at: wallet.requested_at(),
            wallet_received_at: wallet.received_at(),
            base: CapitalAmountComparison::new(capital.local_base?, wallet.base())?,
            quote: CapitalAmountComparison::new(capital.local_quote?, wallet.quote())?,
        })
    }
}

#[cfg(test)]
mod tests;
