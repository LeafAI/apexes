//! F04.03 — A detached, causal top-of-book observation from an executor.
//! Simulated liquidity reflects that executor's consumption overlay, not
//! an exchange promise or independent source-completeness attestation.

use apexes_core::{MarketEvent, PriceLevel, Side, Venue};
use chrono::{DateTime, TimeDelta, Utc};
use rust_decimal::Decimal;

/// Validation strength of the supplied quote/book observation. These names
/// describe evidence requirements, not exchange guarantees.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BookIntegrity {
    /// A complete but unsequenced book snapshot.
    SnapshotOnly,
    /// A live best-bid/ask quote; it is not full depth.
    TopOfBookQuote,
    Contiguous,
    VerifiedRanges,
}

/// Distinguishes simulated remaining liquidity from exchange observations.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BookSource {
    SimulatedRemainingDepth,
    LiveTopOfBookTicker,
}

#[derive(Debug, Clone, PartialEq)]
pub struct BookObservation {
    pub symbol: String,
    pub venue: Venue,
    pub observed_at: DateTime<Utc>,
    pub decision_at: DateTime<Utc>,
    pub max_age_ms: u32,
    pub integrity: BookIntegrity,
    pub source: BookSource,
    pub sequence: Option<u64>,
    /// Best available bid/ask at the source. Simulation applies its consumed-depth overlay.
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
            && self.is_fresh_and_valid()
    }

    pub fn age_ms(&self) -> i64 {
        (self.decision_at - self.observed_at).num_milliseconds()
    }

    /// Empty or one-sided remaining depth is legitimate; malformed levels
    /// and crossed or locked two-sided snapshots are not.
    pub fn is_fresh_and_valid(&self) -> bool {
        self.max_age_ms > 0
            && self.observed_at <= self.decision_at
            && self.decision_at - self.observed_at
                <= TimeDelta::milliseconds(i64::from(self.max_age_ms))
            && [self.best_bid, self.best_ask]
                .into_iter()
                .flatten()
                .all(|level| level.price > Decimal::ZERO && level.quantity > Decimal::ZERO)
            && self
                .best_bid
                .zip(self.best_ask)
                .is_none_or(|(bid, ask)| bid.price < ask.price)
    }

    pub fn spread(&self) -> Option<Decimal> {
        if !self.is_fresh_and_valid() {
            return None;
        }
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
        let (half_spread, midpoint) = self.crossing_inputs(side, quantity)?;
        half_spread
            .checked_div(midpoint)?
            .checked_mul(Decimal::from(10000))
            .filter(|bps| *bps > Decimal::ZERO)
    }

    /// Hypothetical cost of crossing half the spread for the full requested
    /// quantity, in price-times-quantity units. For unit-multiplier quote
    /// priced Spot this is quote currency; no multiplier or fee is inferred.
    pub fn estimate_top_of_book_crossing_cost(
        &self,
        side: Side,
        quantity: Decimal,
    ) -> Option<Decimal> {
        let (half_spread, _) = self.crossing_inputs(side, quantity)?;
        half_spread
            .checked_mul(quantity)
            .filter(|cost| *cost > Decimal::ZERO)
    }

    fn crossing_inputs(&self, side: Side, quantity: Decimal) -> Option<(Decimal, Decimal)> {
        if quantity <= Decimal::ZERO || !self.is_fresh_and_valid() {
            return None;
        }
        let bid = self.best_bid?;
        let ask = self.best_ask?;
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
        if half_spread <= Decimal::ZERO || midpoint <= bid.price || midpoint >= ask.price {
            return None;
        }
        Some((half_spread, midpoint))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    fn book() -> BookObservation {
        let at = DateTime::<Utc>::from_timestamp(1_800_000_000, 0).unwrap();
        BookObservation {
            symbol: "BTCUSDT".into(),
            venue: Venue::Binance,
            observed_at: at,
            decision_at: at + TimeDelta::milliseconds(100),
            max_age_ms: 100,
            integrity: BookIntegrity::VerifiedRanges,
            source: BookSource::SimulatedRemainingDepth,
            sequence: Some(10),
            best_bid: Some(PriceLevel {
                price: dec!(99),
                quantity: dec!(2),
            }),
            best_ask: Some(PriceLevel {
                price: dec!(101),
                quantity: dec!(3),
            }),
        }
    }

    #[test]
    fn crossing_cost_scales_with_quantity_and_checks_precision_and_capacity() {
        let mut b = book();
        assert_eq!(
            b.estimate_top_of_book_crossing_cost(Side::Buy, dec!(3)),
            Some(dec!(3))
        );
        assert_eq!(
            b.estimate_top_of_book_crossing_cost(Side::Sell, dec!(2)),
            Some(dec!(2))
        );
        assert_eq!(
            b.estimate_top_of_book_crossing_cost(Side::Buy, dec!(0.25)),
            Some(dec!(0.25))
        );
        assert_eq!(
            b.estimate_top_of_book_crossing_cost(Side::Buy, dec!(3.01)),
            None
        );
        assert_eq!(
            b.estimate_top_of_book_crossing_cost(Side::Sell, Decimal::ZERO),
            None
        );
        b.best_bid.as_mut().unwrap().price = dec!(1);
        b.best_ask.as_mut().unwrap().price = dec!(2);
        assert_eq!(
            b.estimate_top_of_book_crossing_cost(Side::Buy, Decimal::new(1, 28)),
            None
        );
        b.best_ask.as_mut().unwrap().price = Decimal::MAX;
        b.best_ask.as_mut().unwrap().quantity = Decimal::MAX;
        assert_eq!(
            b.estimate_top_of_book_crossing_cost(Side::Buy, Decimal::MAX),
            None
        );
    }

    #[test]
    fn invalid_snapshots_do_not_publish_spread_but_empty_depth_is_valid() {
        let mut b = book();
        assert!(b.is_fresh_and_valid());
        assert_eq!(b.spread(), Some(dec!(2)));
        b.best_ask = None;
        assert!(b.is_fresh_and_valid());
        assert_eq!(b.spread(), None);
        b.best_bid = None;
        assert!(b.is_fresh_and_valid());
        b = book();
        b.best_ask.as_mut().unwrap().price = dec!(98);
        assert!(!b.is_fresh_and_valid());
        assert_eq!(b.spread(), None);
        assert_eq!(
            b.estimate_top_of_book_crossing_cost(Side::Buy, Decimal::ONE),
            None
        );
        b = book();
        b.best_bid.as_mut().unwrap().quantity = Decimal::ZERO;
        assert!(!b.is_fresh_and_valid());
        b = book();
        b.decision_at += TimeDelta::nanoseconds(1);
        assert!(!b.is_fresh_and_valid());
        assert_eq!(b.spread(), None);
    }

    #[test]
    fn spread_crossing_estimate_requires_full_selected_level() {
        let b = book();
        assert_eq!(
            b.estimate_top_of_book_slippage_bps(Side::Buy, dec!(3)),
            Some(dec!(100))
        );
        assert_eq!(
            b.estimate_top_of_book_slippage_bps(Side::Sell, dec!(2)),
            Some(dec!(100))
        );
        assert_eq!(
            b.estimate_top_of_book_slippage_bps(Side::Buy, dec!(3.001)),
            None
        );
        assert_eq!(
            b.estimate_top_of_book_slippage_bps(Side::Sell, dec!(2.001)),
            None
        );
        assert_eq!(
            b.estimate_top_of_book_slippage_bps(Side::Buy, Decimal::ZERO),
            None
        );
        assert_eq!(
            b.estimate_top_of_book_slippage_bps(Side::Sell, dec!(-1)),
            None
        );
    }

    #[test]
    fn spread_crossing_estimate_refuses_invalid_or_stale_book() {
        let mut b = book();
        b.decision_at += TimeDelta::nanoseconds(1);
        assert_eq!(
            b.estimate_top_of_book_slippage_bps(Side::Buy, Decimal::ONE),
            None
        );
        b = book();
        b.observed_at = b.decision_at + TimeDelta::nanoseconds(1);
        assert_eq!(
            b.estimate_top_of_book_slippage_bps(Side::Buy, Decimal::ONE),
            None
        );
        b = book();
        b.max_age_ms = 0;
        assert_eq!(
            b.estimate_top_of_book_slippage_bps(Side::Buy, Decimal::ONE),
            None
        );
        b = book();
        b.best_ask = None;
        assert_eq!(
            b.estimate_top_of_book_slippage_bps(Side::Buy, Decimal::ONE),
            None
        );
        b = book();
        for price in [dec!(0), dec!(98), dec!(99)] {
            b.best_ask.as_mut().unwrap().price = price;
            assert_eq!(
                b.estimate_top_of_book_slippage_bps(Side::Buy, Decimal::ONE),
                None
            );
        }
        b = book();
        b.best_bid.as_mut().unwrap().quantity = Decimal::ZERO;
        assert_eq!(
            b.estimate_top_of_book_slippage_bps(Side::Buy, Decimal::ONE),
            None
        );
    }
    #[test]
    fn spread_crossing_refuses_collapsed_midpoint_precision() {
        let mut b = book();
        b.best_bid.as_mut().unwrap().price = Decimal::ONE;
        b.best_ask.as_mut().unwrap().price = Decimal::ONE + Decimal::new(1, 28);
        for side in [Side::Buy, Side::Sell] {
            assert_eq!(
                b.estimate_top_of_book_slippage_bps(side, Decimal::ONE),
                None
            );
        }
    }
}
