//! F04.03 — A detached, causal top-of-book observation from an executor.
//! Simulated liquidity reflects that executor's consumption overlay, not
//! an exchange promise or independent source-completeness attestation.

use apexes_core::{MarketEvent, PriceLevel, Side, Venue};
use chrono::{DateTime, TimeDelta, Utc};
use rust_decimal::Decimal;

/// The configured validation policy behind a simulated book observation.
/// These names describe evidence requirements, not exchange guarantees.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BookIntegrity {
    SnapshotOnly,
    Contiguous,
    VerifiedRanges,
}

#[derive(Debug, Clone, PartialEq)]
pub struct BookObservation {
    pub symbol: String,
    pub venue: Venue,
    pub observed_at: DateTime<Utc>,
    pub decision_at: DateTime<Utc>,
    pub max_age_ms: u32,
    pub integrity: BookIntegrity,
    pub sequence: Option<u64>,
    /// Best remaining simulated liquidity (not raw source quantities).
    pub best_bid: Option<PriceLevel>,
    pub best_ask: Option<PriceLevel>,
}

impl BookObservation {
    /// Check scope, exact callback time and configured freshness. A saved
    /// snapshot cannot be passed off as a fresh observation.
    pub fn matches_at(&self, event: &MarketEvent, now: DateTime<Utc>) -> bool {
        self.symbol == event.symbol()
            && self.venue == event.venue()
            && self.decision_at == now
            && self.max_age_ms > 0
            && self.observed_at <= now
            && now - self.observed_at <= TimeDelta::milliseconds(i64::from(self.max_age_ms))
    }

    pub fn age_ms(&self) -> i64 {
        (self.decision_at - self.observed_at).num_milliseconds()
    }

    pub fn spread(&self) -> Option<Decimal> {
        self.best_ask?.price.checked_sub(self.best_bid?.price)
    }

    /// Hypothetical spread-crossing cost in basis points relative to the
    /// observed midpoint, at this snapshot's decision time. Only quantities
    /// fully covered by the selected simulated best level qualify. This is
    /// not a multi-level fill, live execution quote, fee or funding estimate.
    pub fn estimate_top_of_book_slippage_bps(
        &self,
        side: Side,
        quantity: Decimal,
    ) -> Option<Decimal> {
        if quantity <= Decimal::ZERO
            || self.max_age_ms == 0
            || self.observed_at > self.decision_at
            || self.decision_at - self.observed_at
                > TimeDelta::milliseconds(i64::from(self.max_age_ms))
        {
            return None;
        }
        let bid = self.best_bid?;
        let ask = self.best_ask?;
        if bid.price <= Decimal::ZERO
            || ask.price <= bid.price
            || bid.quantity <= Decimal::ZERO
            || ask.quantity <= Decimal::ZERO
        {
            return None;
        }
        let available = match side {
            Side::Buy => ask.quantity,
            Side::Sell => bid.quantity,
        };
        if quantity > available {
            return None;
        }
        let half_spread = ask
            .price
            .checked_sub(bid.price)?
            .checked_div(Decimal::TWO)?;
        let midpoint = bid.price.checked_add(half_spread)?;
        half_spread
            .checked_div(midpoint)?
            .checked_mul(Decimal::from(10000))
    }
}
