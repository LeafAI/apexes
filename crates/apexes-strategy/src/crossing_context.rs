//! A detached hypothetical one-fill Spot cost from two existing modeled inputs.
//! It is neither a live quote nor an order admission or total execution cost.
use crate::{BookObservation, BookSource, CostObservation, FeeRole, StrategyContext};
use apexes_core::{AssetClass, MarketEvent, Side, Venue};
use chrono::{DateTime, Utc};
use rust_decimal::Decimal;

#[derive(Debug, Clone, PartialEq)]
pub struct ModeledCrossingContext {
    book: BookObservation,
    costs: CostObservation,
}

/// All monetary values here are in the selected instrument's quote currency.
/// The estimate assumes the entire quantity crosses the selected best level
/// once, with the frozen simulated taker fee. No other costs are inferred.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ModeledCrossingEstimate {
    pub quantity: Decimal,
    pub fill_price: Decimal,
    pub quote_notional: Decimal,
    pub midpoint_crossing_cost: Decimal,
    pub taker_fee: Decimal,
    pub combined_cost: Decimal,
}

impl ModeledCrossingContext {
    /// Validate the event scope, decision instant and both modeled inputs.
    /// Live ticker observations must never inherit simulated fee estimates.
    pub fn for_event(event: &MarketEvent, ctx: &StrategyContext<'_>) -> Option<Self> {
        let market = ctx.market.filter(|m| m.matches(event))?;
        let instrument = market.instrument();
        if instrument.asset_class != AssetClass::Spot || instrument.multiplier != Decimal::ONE {
            return None;
        }
        let book = ctx.book.as_ref()?;
        let costs = ctx.costs.as_ref()?;
        if costs.source() != crate::CostSource::FrozenSimulated
            || book.source != BookSource::SimulatedRemainingDepth
            || !book.matches_at(event, ctx.now)
            || !costs.matches(event, instrument)
            || book.spread().is_none()
        {
            return None;
        }
        Some(Self {
            book: book.clone(),
            costs: costs.clone(),
        })
    }

    pub fn symbol(&self) -> &str {
        self.costs.symbol()
    }
    pub fn venue(&self) -> Venue {
        self.costs.venue()
    }
    pub fn quote_currency(&self) -> &str {
        self.costs.quote_currency()
    }
    pub fn observed_at(&self) -> DateTime<Utc> {
        self.book.observed_at
    }
    pub fn decision_at(&self) -> DateTime<Utc> {
        self.book.decision_at
    }
    pub fn taker_fee_bps(&self) -> Decimal {
        self.costs.taker_fee_bps()
    }

    /// Uses the same capacity and checked half-spread calculation as the
    /// native book estimator. Calculate the fee at the hypothetical fill
    /// price rather than the reference midpoint. Refuse overflow and
    /// nonzero underflow, never fabricate a zero-cost result.
    pub fn estimate(&self, side: Side, quantity: Decimal) -> Option<ModeledCrossingEstimate> {
        let midpoint_crossing_cost = self
            .book
            .estimate_top_of_book_crossing_cost(side, quantity)?;
        let fill_price = match side {
            Side::Buy => self.book.best_ask?.price,
            Side::Sell => self.book.best_bid?.price,
        };
        let quote_notional = fill_price
            .checked_mul(quantity)
            .filter(|v| *v > Decimal::ZERO)?;
        let taker_fee = self.costs.estimate_fee(quote_notional, FeeRole::Taker)?;
        let combined_cost = midpoint_crossing_cost.checked_add(taker_fee)?;
        // A very small positive component may disappear when adding
        // vastly different scales; refuse an omitted positive component.
        if combined_cost < midpoint_crossing_cost
            || combined_cost < taker_fee
            || (taker_fee > Decimal::ZERO && combined_cost == midpoint_crossing_cost)
            || combined_cost == taker_fee
        {
            return None;
        }
        Some(ModeledCrossingEstimate {
            quantity,
            fill_price,
            quote_notional,
            midpoint_crossing_cost,
            taker_fee,
            combined_cost,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{BookIntegrity, InstrumentContext};
    use apexes_core::{Instrument, MarketType, PriceLevel, Tick};
    use chrono::TimeDelta;
    use rust_decimal_macros::dec;
    use std::collections::HashMap;

    fn at() -> DateTime<Utc> {
        DateTime::from_timestamp(1_800_000_000, 0).unwrap()
    }

    fn instrument() -> Instrument {
        Instrument::new(
            "BTCUSDT",
            MarketType::Crypto,
            Venue::Binance,
            AssetClass::Spot,
            Some("BTC".into()),
            Some("USDT".into()),
            dec!(0.01),
            dec!(0.001),
            Decimal::ONE,
        )
        .unwrap()
    }

    fn event() -> MarketEvent {
        MarketEvent::Tick(Tick {
            symbol: "BTCUSDT".into(),
            venue: Venue::Binance,
            timestamp: at(),
            bid_price: dec!(99),
            bid_size: dec!(2),
            ask_price: dec!(101),
            ask_size: dec!(3),
        })
    }

    fn book() -> BookObservation {
        BookObservation {
            symbol: "BTCUSDT".into(),
            venue: Venue::Binance,
            observed_at: at(),
            decision_at: at(),
            max_age_ms: 100,
            integrity: BookIntegrity::VerifiedRanges,
            source: BookSource::SimulatedRemainingDepth,
            sequence: Some(42),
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

    fn snapshot(
        event: &MarketEvent,
        instruments: &[Instrument],
        book: Option<BookObservation>,
        costs: Option<CostObservation>,
        now: DateTime<Utc>,
    ) -> Option<ModeledCrossingContext> {
        let rules = HashMap::new();
        ModeledCrossingContext::for_event(
            event,
            &StrategyContext {
                positions: &HashMap::new(),
                balances: &HashMap::new(),
                open_orders: &HashMap::new(),
                open_parent_orders: &HashMap::new(),
                margin_status: &HashMap::new(),
                now,
                market: InstrumentContext::for_event(event, instruments, &rules),
                book,
                depth_book: None,
                costs,
                capital: None,
                health: None,
            },
        )
    }

    fn modeled(book: BookObservation, fee: Decimal) -> ModeledCrossingContext {
        let i = instrument();
        let costs = CostObservation::from_frozen_rates(&i, dec!(1), fee).unwrap();
        snapshot(&event(), &[i], Some(book), Some(costs), at()).unwrap()
    }

    #[test]
    fn buy_and_sell_fee_use_selected_side_fill_not_midpoint() {
        let ctx = modeled(book(), dec!(10));
        assert_eq!(ctx.symbol(), "BTCUSDT");
        assert_eq!(ctx.venue(), Venue::Binance);
        assert_eq!(ctx.quote_currency(), "USDT");
        assert_eq!(ctx.observed_at(), at());
        assert_eq!(ctx.decision_at(), at());
        assert_eq!(ctx.taker_fee_bps(), dec!(10));
        assert_eq!(
            ctx.estimate(Side::Buy, dec!(3)),
            Some(ModeledCrossingEstimate {
                quantity: dec!(3),
                fill_price: dec!(101),
                quote_notional: dec!(303),
                midpoint_crossing_cost: dec!(3),
                taker_fee: dec!(0.303),
                combined_cost: dec!(3.303),
            })
        );
        assert_eq!(
            ctx.estimate(Side::Sell, dec!(2)),
            Some(ModeledCrossingEstimate {
                quantity: dec!(2),
                fill_price: dec!(99),
                quote_notional: dec!(198),
                midpoint_crossing_cost: dec!(2),
                taker_fee: dec!(0.198),
                combined_cost: dec!(2.198),
            })
        );
    }

    #[test]
    fn side_capacity_and_nonpositive_quantities_are_refused() {
        let ctx = modeled(book(), dec!(10));
        for side in [Side::Buy, Side::Sell] {
            assert_eq!(ctx.estimate(side, Decimal::ZERO), None);
            assert_eq!(ctx.estimate(side, dec!(-1)), None);
        }
        assert!(ctx.estimate(Side::Buy, dec!(2.5)).is_some());
        assert_eq!(ctx.estimate(Side::Sell, dec!(2.5)), None);
        assert_eq!(ctx.estimate(Side::Buy, dec!(3.001)), None);
        let fractional = ctx.estimate(Side::Sell, dec!(0.125)).unwrap();
        assert_eq!(fractional.quote_notional, dec!(12.375));
        assert_eq!(fractional.midpoint_crossing_cost, dec!(0.125));
        assert_eq!(fractional.taker_fee, dec!(0.012375));
        assert_eq!(fractional.combined_cost, dec!(0.137375));
    }

    #[test]
    fn zero_frozen_fee_is_observed_not_missing() {
        let ctx = modeled(book(), Decimal::ZERO);
        let estimate = ctx.estimate(Side::Buy, Decimal::ONE).unwrap();
        assert_eq!(estimate.taker_fee, Decimal::ZERO);
        assert_eq!(estimate.combined_cost, estimate.midpoint_crossing_cost);
        let i = instrument();
        assert!(snapshot(&event(), &[i], Some(book()), None, at()).is_none());
    }

    #[test]
    fn missing_live_one_sided_and_stale_books_do_not_qualify() {
        let i = instrument();
        let costs = CostObservation::from_frozen_rates(&i, dec!(1), dec!(10)).unwrap();
        let event = event();
        let scope = [i];
        let invalid = [
            None,
            BookObservation::from_live_tick(&event, at()),
            Some(BookObservation {
                best_bid: None,
                ..book()
            }),
            Some(BookObservation {
                best_ask: None,
                ..book()
            }),
            Some(BookObservation {
                observed_at: at() - TimeDelta::milliseconds(101),
                ..book()
            }),
            Some(BookObservation {
                observed_at: at() + TimeDelta::nanoseconds(1),
                ..book()
            }),
            Some(BookObservation {
                decision_at: at() - TimeDelta::nanoseconds(1),
                ..book()
            }),
            Some(BookObservation {
                symbol: "ETHUSDT".into(),
                ..book()
            }),
            Some(BookObservation {
                venue: Venue::Okx,
                ..book()
            }),
            Some(BookObservation {
                sequence: None,
                ..book()
            }),
            Some(BookObservation {
                best_ask: Some(PriceLevel {
                    price: dec!(99),
                    quantity: dec!(3),
                }),
                ..book()
            }),
        ];
        for candidate in invalid {
            assert!(snapshot(&event, &scope, candidate, Some(costs.clone()), at()).is_none());
        }
    }

    #[test]
    fn exact_freshness_boundary_and_snapshot_only_source_supported() {
        let b = BookObservation {
            observed_at: at() - TimeDelta::milliseconds(100),
            integrity: BookIntegrity::SnapshotOnly,
            sequence: None,
            ..book()
        };
        let ctx = modeled(b, dec!(10));
        assert_eq!(ctx.observed_at(), at() - TimeDelta::milliseconds(100));
        assert!(ctx.estimate(Side::Buy, Decimal::ONE).is_some());
    }

    #[test]
    fn mismatched_instrument_and_fee_scope_cannot_be_combined() {
        let i = instrument();
        let costs = CostObservation::from_frozen_rates(&i, dec!(1), dec!(10)).unwrap();
        let mut variants = Vec::new();
        let mut wrong = i.clone();
        wrong.symbol = "ETHUSDT".into();
        variants.push(wrong);
        let mut wrong = i.clone();
        wrong.venue = Venue::Okx;
        variants.push(wrong);
        let mut wrong = i.clone();
        wrong.asset_class = AssetClass::Perpetual;
        variants.push(wrong);
        let mut wrong = i.clone();
        wrong.multiplier = dec!(2);
        variants.push(wrong);
        let mut wrong = i.clone();
        wrong.base_currency = Some("ETH".into());
        variants.push(wrong);
        let mut wrong = i.clone();
        wrong.quote_currency = Some("USDC".into());
        variants.push(wrong);
        for wrong in variants {
            assert!(
                snapshot(&event(), &[wrong], Some(book()), Some(costs.clone()), at()).is_none()
            );
        }
        assert!(snapshot(&event(), &[], Some(book()), Some(costs.clone()), at()).is_none());
        assert!(
            snapshot(
                &event(),
                &[i.clone(), i.clone()],
                Some(book()),
                Some(costs.clone()),
                at()
            )
            .is_none()
        );
        let mut wrong = i.clone();
        wrong.quote_currency = Some("USDC".into());
        let other = CostObservation::from_frozen_rates(&wrong, dec!(1), dec!(10)).unwrap();
        assert!(snapshot(&event(), &[i], Some(book()), Some(other), at()).is_none());
    }

    #[test]
    fn arithmetic_overflow_and_underflow_refuse_estimates() {
        let b = BookObservation {
            best_bid: Some(PriceLevel {
                price: dec!(1),
                quantity: Decimal::MAX,
            }),
            best_ask: Some(PriceLevel {
                price: dec!(3),
                quantity: Decimal::MAX,
            }),
            ..book()
        };
        let ctx = modeled(b, dec!(10));
        assert_eq!(ctx.estimate(Side::Buy, Decimal::MAX), None);
        let tiny = dec!(0.0000000000000000000000000001);
        let b = BookObservation {
            best_bid: Some(PriceLevel {
                price: dec!(1),
                quantity: dec!(1),
            }),
            best_ask: Some(PriceLevel {
                price: dec!(3),
                quantity: dec!(1),
            }),
            ..book()
        };
        let ctx = modeled(b.clone(), tiny);
        assert_eq!(ctx.estimate(Side::Buy, tiny), None);
        // With an explicitly zero fee, an exact positive crossing cost is available.
        assert_eq!(
            modeled(b, Decimal::ZERO)
                .estimate(Side::Buy, tiny)
                .unwrap()
                .combined_cost,
            tiny
        );
    }
}
