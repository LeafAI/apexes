//! Read-only hypothetical Spot and linear USD-M execution costs from a validated live depth book
//! and independently fresh authenticated commission evidence. No trading authority.
use crate::depth_arithmetic as exact;
use crate::{CostObservation, CostSource, DepthBookObservation, StrategyContext};
use apexes_core::{AssetClass, MarketEvent, Side, Venue};
use chrono::{DateTime, Utc};
use rust_decimal::Decimal;

/// A detached callback snapshot, never a reservation or executable quote.
#[derive(Debug, Clone, PartialEq)]
pub struct LiveDepthCostContext {
    book: DepthBookObservation,
    costs: CostObservation,
    fee_observed_at: DateTime<Utc>,
}

/// Quote-denominated hypothetical amounts, not actual commission asset amounts.
/// The fee uses the undiscounted Spot or USD-M account taker rate.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LiveDepthCostEstimate {
    pub quantity: Decimal,
    pub vwap: Decimal,
    pub midpoint: Decimal,
    pub quote_notional: Decimal,
    pub midpoint_crossing_cost: Decimal,
    pub slippage_bps: Decimal,
    pub taker_fee_quote_equivalent: Decimal,
    pub combined_quote_equivalent: Decimal,
}

impl LiveDepthCostContext {
    pub fn for_event(event: &MarketEvent, ctx: &StrategyContext<'_>) -> Option<Self> {
        let market = ctx.market.filter(|market| market.matches(event))?;
        let instrument = market.instrument();
        let expected_source = match instrument.asset_class {
            AssetClass::Spot
                if instrument.venue == Venue::Binance && instrument.multiplier == Decimal::ONE =>
            {
                CostSource::LiveBinanceAccountCommission
            }
            AssetClass::Perpetual if apexes_core::FuturesFeeSchedule::supports(instrument) => {
                CostSource::LiveBinanceUsdmCommission
            }
            _ => return None,
        };
        let book = ctx.depth_book.as_ref()?;
        let costs = ctx.costs.as_ref()?;
        if costs.source() != expected_source
            || !costs.matches_at(event, instrument, ctx.now)
            || !book.matches_at(event, ctx.now)
            || !book.matches_instrument(instrument)
            || book.asset_class != Some(instrument.asset_class)
        {
            return None;
        }
        Some(Self {
            book: book.clone(),
            costs: costs.clone(),
            fee_observed_at: costs.observed_at()?,
        })
    }

    pub fn fee_source(&self) -> CostSource {
        self.costs.source()
    }

    pub fn book(&self) -> &DepthBookObservation {
        &self.book
    }

    pub fn quote_currency(&self) -> &str {
        self.costs.quote_currency()
    }

    pub fn fee_observed_at(&self) -> DateTime<Utc> {
        self.fee_observed_at
    }

    pub fn taker_fee_bps(&self) -> Decimal {
        self.costs.taker_fee_bps()
    }

    /// Walk only retained liquidity. Refuse insufficient depth, invalid input,
    /// arithmetic overflow, and a positive component rounded entirely away.
    /// This ignores future market movements, fee rounding per actual fill,
    /// fee-asset conversion, other orders, network latency and market impact.
    pub fn estimate(&self, side: Side, quantity: Decimal) -> Option<LiveDepthCostEstimate> {
        let walk = self.book.walk_inputs(side, quantity)?;
        let taker_fee_quote_equivalent =
            exact::mul_scaled(walk.quote_notional, self.costs.taker_fee_bps(), 4)?;
        let combined_quote_equivalent =
            exact::add(walk.midpoint_crossing_cost, taker_fee_quote_equivalent)?;
        Some(LiveDepthCostEstimate {
            quantity,
            vwap: walk.vwap,
            midpoint: walk.midpoint,
            quote_notional: walk.quote_notional,
            midpoint_crossing_cost: walk.midpoint_crossing_cost,
            slippage_bps: walk.slippage_bps,
            taker_fee_quote_equivalent,
            combined_quote_equivalent,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{DepthBookIntegrity, DepthBookSource, InstrumentContext};
    use apexes_core::{Instrument, MarketType, PriceLevel, SpotFeeSchedule, Tick};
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
            ask_size: dec!(2),
        })
    }

    fn book() -> DepthBookObservation {
        DepthBookObservation {
            asset_class: Some(AssetClass::Spot),
            symbol: "BTCUSDT".into(),
            venue: Venue::Binance,
            observed_at: at() - TimeDelta::milliseconds(25),
            decision_at: at(),
            max_age_ms: crate::depth_book_context::LIVE_DEPTH_MAX_AGE_MS,
            sequence: 17,
            integrity: DepthBookIntegrity::VerifiedRanges,
            source: DepthBookSource::BinanceNativeRangeL2,
            bids: vec![
                PriceLevel {
                    price: dec!(99),
                    quantity: dec!(2),
                },
                PriceLevel {
                    price: dec!(97),
                    quantity: dec!(3),
                },
            ],
            asks: vec![
                PriceLevel {
                    price: dec!(101),
                    quantity: dec!(2),
                },
                PriceLevel {
                    price: dec!(103),
                    quantity: dec!(3),
                },
            ],
        }
    }

    fn schedule(observed_at: DateTime<Utc>, rate: Decimal) -> SpotFeeSchedule {
        SpotFeeSchedule {
            symbol: "BTCUSDT".into(),
            maker_rate: rate,
            taker_rate: rate,
            discounted_maker_rate: rate / dec!(2),
            discounted_taker_rate: rate / dec!(2),
            observed_at,
            discount_asset: Some("BNB".into()),
        }
    }

    fn costs(observed_at: DateTime<Utc>, rate: Decimal) -> CostObservation {
        CostObservation::from_live_spot_fee_schedule(&instrument(), &schedule(observed_at, rate))
            .unwrap()
    }

    fn snapshot(
        event: &MarketEvent,
        instruments: &[Instrument],
        book: Option<DepthBookObservation>,
        costs: Option<CostObservation>,
        now: DateTime<Utc>,
    ) -> Option<LiveDepthCostContext> {
        let rules = HashMap::new();
        LiveDepthCostContext::for_event(
            event,
            &StrategyContext {
                positions: &HashMap::new(),
                balances: &HashMap::new(),
                open_orders: &HashMap::new(),
                open_parent_orders: &HashMap::new(),
                margin_status: &HashMap::new(),
                now,
                market: InstrumentContext::for_event(event, instruments, &rules),
                book: None,
                depth_book: book,
                costs,
                capital: None,
                health: None,
            },
        )
    }

    fn context(book: DepthBookObservation, rate: Decimal) -> LiveDepthCostContext {
        snapshot(
            &event(),
            &[instrument()],
            Some(book),
            Some(costs(at(), rate)),
            at(),
        )
        .unwrap()
    }

    fn futures_instrument() -> Instrument {
        let mut instrument = instrument();
        instrument.asset_class = AssetClass::Perpetual;
        instrument
    }

    fn futures_costs(instrument: &Instrument, at: DateTime<Utc>, rate: Decimal) -> CostObservation {
        CostObservation::from_live_futures_fee_schedule(
            instrument,
            &apexes_core::FuturesFeeSchedule {
                symbol: instrument.symbol.clone(),
                maker_rate: rate,
                taker_rate: rate,
                observed_at: at,
            },
        )
        .unwrap()
    }

    #[test]
    fn linear_usdm_walks_retained_liquidity_with_authenticated_taker_rate() {
        let future = futures_instrument();
        let mut depth = book();
        depth.asset_class = Some(AssetClass::Perpetual);
        depth.source = DepthBookSource::BinanceBarterSynchronizedL2;
        depth.integrity = DepthBookIntegrity::Contiguous;
        let context = snapshot(
            &event(),
            std::slice::from_ref(&future),
            Some(depth),
            Some(futures_costs(&future, at(), dec!(0.0004))),
            at(),
        )
        .unwrap();
        assert_eq!(context.fee_source(), CostSource::LiveBinanceUsdmCommission);
        let buy = context.estimate(Side::Buy, dec!(4)).unwrap();
        assert_eq!(buy.quote_notional, dec!(408));
        assert_eq!(buy.midpoint_crossing_cost, dec!(8));
        assert_eq!(buy.taker_fee_quote_equivalent, dec!(0.1632));
        assert_eq!(buy.combined_quote_equivalent, dec!(8.1632));
        let sell = context.estimate(Side::Sell, dec!(4)).unwrap();
        assert_eq!(sell.quote_notional, dec!(392));
        assert_eq!(sell.taker_fee_quote_equivalent, dec!(0.1568));
        assert!(context.estimate(Side::Buy, dec!(5.001)).is_none());
    }

    #[test]
    fn cost_evidence_never_crosses_product_or_uses_unscoped_depth() {
        let future = futures_instrument();
        let spot = instrument();
        for (instrument, correct, wrong) in [
            (
                &future,
                futures_costs(&future, at(), dec!(0.0004)),
                costs(at(), dec!(0.001)),
            ),
            (
                &spot,
                costs(at(), dec!(0.001)),
                futures_costs(&future, at(), dec!(0.0004)),
            ),
        ] {
            for product in [None, Some(AssetClass::Spot), Some(AssetClass::Perpetual)] {
                let mut depth = book();
                depth.asset_class = product;
                depth.source = DepthBookSource::BinanceBarterSynchronizedL2;
                depth.integrity = DepthBookIntegrity::Contiguous;
                let matches = product == Some(instrument.asset_class);
                assert_eq!(
                    snapshot(
                        &event(),
                        std::slice::from_ref(instrument),
                        Some(depth.clone()),
                        Some(correct.clone()),
                        at()
                    )
                    .is_some(),
                    matches
                );
                assert!(
                    snapshot(
                        &event(),
                        std::slice::from_ref(instrument),
                        Some(depth),
                        Some(wrong.clone()),
                        at()
                    )
                    .is_none()
                );
            }
        }
    }

    #[test]
    fn usdm_requires_fresh_matching_fee_and_unique_linear_instrument() {
        let future = futures_instrument();
        let mut depth = book();
        depth.asset_class = Some(AssetClass::Perpetual);
        depth.source = DepthBookSource::BinanceBarterSynchronizedL2;
        depth.integrity = DepthBookIntegrity::Contiguous;
        for (offset, admitted) in [(-300_001, false), (-300_000, true), (0, true), (1, false)] {
            assert_eq!(
                snapshot(
                    &event(),
                    std::slice::from_ref(&future),
                    Some(depth.clone()),
                    Some(futures_costs(
                        &future,
                        at() + TimeDelta::milliseconds(offset),
                        dec!(0.0004)
                    )),
                    at()
                )
                .is_some(),
                admitted
            );
        }
        let commission = futures_costs(&future, at(), Decimal::ZERO);
        assert!(
            snapshot(
                &event(),
                &[future.clone(), instrument()],
                Some(depth.clone()),
                Some(commission.clone()),
                at()
            )
            .is_none()
        );
        let mut other = future.clone();
        other.multiplier = dec!(10);
        assert!(
            snapshot(
                &event(),
                &[other],
                Some(depth.clone()),
                Some(commission.clone()),
                at()
            )
            .is_none()
        );
        let zero = snapshot(&event(), &[future], Some(depth), Some(commission), at()).unwrap();
        assert_eq!(
            zero.estimate(Side::Buy, Decimal::ONE)
                .unwrap()
                .taker_fee_quote_equivalent,
            Decimal::ZERO
        );
    }

    #[test]
    fn walks_both_sides_and_uses_undiscounted_fees() {
        let ctx = context(book(), dec!(0.001));
        let buy = ctx.estimate(Side::Buy, dec!(4)).unwrap();
        let sell = ctx.estimate(Side::Sell, dec!(4)).unwrap();
        assert_eq!(
            buy,
            LiveDepthCostEstimate {
                quantity: dec!(4),
                vwap: dec!(102),
                midpoint: dec!(100),
                quote_notional: dec!(408),
                midpoint_crossing_cost: dec!(8),
                slippage_bps: dec!(200),
                taker_fee_quote_equivalent: dec!(0.408),
                combined_quote_equivalent: dec!(8.408),
            }
        );
        assert_eq!(
            sell,
            LiveDepthCostEstimate {
                quantity: dec!(4),
                vwap: dec!(98),
                midpoint: dec!(100),
                quote_notional: dec!(392),
                midpoint_crossing_cost: dec!(8),
                slippage_bps: dec!(200),
                taker_fee_quote_equivalent: dec!(0.392),
                combined_quote_equivalent: dec!(8.392),
            }
        );
        assert_eq!(ctx.quote_currency(), "USDT");
        assert_eq!(ctx.book().sequence, 17);
        assert_eq!(ctx.fee_observed_at(), at());
        assert_eq!(ctx.taker_fee_bps(), dec!(10));
    }

    #[test]
    fn side_capacity_and_fractional_quantities() {
        let mut depth = book();
        depth.bids.pop();
        let ctx = context(depth, dec!(0.001));
        for q in [Decimal::ZERO, dec!(-1), dec!(5.001), Decimal::MAX] {
            assert!(ctx.estimate(Side::Buy, q).is_none());
        }
        assert!(ctx.estimate(Side::Sell, dec!(2.001)).is_none());
        assert!(ctx.estimate(Side::Sell, dec!(2)).is_some());
        assert!(ctx.estimate(Side::Buy, dec!(5)).is_some());
        let fractional = ctx.estimate(Side::Buy, dec!(0.125)).unwrap();
        assert_eq!(fractional.quote_notional, dec!(12.625));
        assert_eq!(fractional.midpoint_crossing_cost, dec!(0.125));
        assert_eq!(fractional.taker_fee_quote_equivalent, dec!(0.012625));
    }

    #[test]
    fn exact_zero_fee_is_distinct_from_missing_fee() {
        let ctx = context(book(), Decimal::ZERO);
        let estimate = ctx.estimate(Side::Buy, Decimal::ONE).unwrap();
        assert_eq!(estimate.taker_fee_quote_equivalent, Decimal::ZERO);
        assert_eq!(estimate.combined_quote_equivalent, dec!(1));
        assert!(snapshot(&event(), &[instrument()], Some(book()), None, at()).is_none());
    }

    #[test]
    fn both_evidence_sources_are_required_and_frozen_rates_are_refused() {
        let frozen = CostObservation::from_frozen_rates(&instrument(), dec!(5), dec!(10));
        assert!(snapshot(&event(), &[instrument()], Some(book()), frozen, at()).is_none());
        assert!(
            snapshot(
                &event(),
                &[instrument()],
                None,
                Some(costs(at(), dec!(0.001))),
                at()
            )
            .is_none()
        );
    }

    #[test]
    fn both_freshness_boundaries_are_inclusive_and_future_data_refuses() {
        for (offset, valid) in [(-300_000, true), (-300_001, false), (0, true), (1, false)] {
            assert_eq!(
                snapshot(
                    &event(),
                    &[instrument()],
                    Some(book()),
                    Some(costs(at() + TimeDelta::milliseconds(offset), dec!(0.001))),
                    at()
                )
                .is_some(),
                valid
            );
        }
        for (offset, valid) in [(-1000, true), (-1001, false), (0, true), (1, false)] {
            let mut depth = book();
            depth.observed_at = at() + TimeDelta::milliseconds(offset);
            assert_eq!(
                snapshot(
                    &event(),
                    &[instrument()],
                    Some(depth),
                    Some(costs(at(), dec!(0.001))),
                    at()
                )
                .is_some(),
                valid
            );
        }
        let mut depth = book();
        depth.decision_at -= TimeDelta::milliseconds(1);
        assert!(
            snapshot(
                &event(),
                &[instrument()],
                Some(depth),
                Some(costs(at(), dec!(0.001))),
                at()
            )
            .is_none()
        );
    }

    #[test]
    fn symbol_venue_product_and_currency_mismatch_refuses() {
        let mut wrong = instrument();
        wrong.asset_class = AssetClass::Perpetual;
        assert!(
            snapshot(
                &event(),
                &[wrong],
                Some(book()),
                Some(costs(at(), dec!(0.001))),
                at()
            )
            .is_none()
        );
        let mut wrong = instrument();
        wrong.quote_currency = Some("USDC".into());
        assert!(
            snapshot(
                &event(),
                &[wrong],
                Some(book()),
                Some(costs(at(), dec!(0.001))),
                at()
            )
            .is_none()
        );
        let mut depth = book();
        depth.symbol = "ETHUSDT".into();
        assert!(
            snapshot(
                &event(),
                &[instrument()],
                Some(depth),
                Some(costs(at(), dec!(0.001))),
                at()
            )
            .is_none()
        );
        assert!(
            snapshot(
                &event(),
                &[instrument(), instrument()],
                Some(book()),
                Some(costs(at(), dec!(0.001))),
                at()
            )
            .is_none()
        );
    }

    #[test]
    fn preserves_weaker_synchronized_source_without_claiming_native_ranges() {
        let mut depth = book();
        depth.integrity = DepthBookIntegrity::Contiguous;
        depth.source = DepthBookSource::BinanceBarterSynchronizedL2;
        let ctx = context(depth, dec!(0.001));
        assert_eq!(ctx.book().integrity, DepthBookIntegrity::Contiguous);
        assert_eq!(
            ctx.book().source,
            DepthBookSource::BinanceBarterSynchronizedL2
        );
        assert!(ctx.estimate(Side::Buy, Decimal::ONE).is_some());
    }

    #[test]
    fn malformed_and_crossed_books_are_refused() {
        for depth in [
            DepthBookObservation {
                sequence: 0,
                ..book()
            },
            DepthBookObservation {
                asks: vec![],
                ..book()
            },
            DepthBookObservation {
                asks: vec![PriceLevel {
                    price: dec!(98),
                    quantity: dec!(1),
                }],
                ..book()
            },
            DepthBookObservation {
                integrity: DepthBookIntegrity::Contiguous,
                ..book()
            },
        ] {
            assert!(
                snapshot(
                    &event(),
                    &[instrument()],
                    Some(depth),
                    Some(costs(at(), dec!(0.001))),
                    at()
                )
                .is_none()
            );
        }
    }

    #[test]
    fn extreme_inputs_refuse_instead_of_returning_partial_cost() {
        let mut depth = book();
        depth.asks = vec![PriceLevel {
            price: Decimal::MAX,
            quantity: dec!(3),
        }];
        let ctx = context(depth, dec!(0.001));
        assert!(ctx.estimate(Side::Buy, dec!(2)).is_none());
        let mut depth = book();
        depth.bids = vec![PriceLevel {
            price: dec!(0.0000000000000000000000000001),
            quantity: dec!(1),
        }];
        depth.asks = vec![PriceLevel {
            price: dec!(0.0000000000000000000000000003),
            quantity: dec!(1),
        }];
        let ctx = context(depth, dec!(0.001));
        assert!(
            ctx.estimate(Side::Buy, dec!(0.0000000000000000000000000001))
                .is_none()
        );
    }
    #[test]
    fn combined_walk_reuses_exact_standalone_slippage_and_notional() {
        let ctx = context(book(), dec!(0.001));
        for side in [Side::Buy, Side::Sell] {
            for quantity in [dec!(0.125), dec!(2), dec!(3), dec!(5)] {
                let estimate = ctx.estimate(side, quantity).unwrap();
                assert_eq!(
                    Some(estimate.slippage_bps),
                    ctx.book().estimate_walk_slippage_bps(side, quantity)
                );
                assert_eq!(
                    Some(estimate.quote_notional),
                    ctx.book().estimate_walk_quote_notional(side, quantity)
                );
                assert_eq!(
                    estimate.combined_quote_equivalent,
                    estimate.midpoint_crossing_cost + estimate.taker_fee_quote_equivalent
                );
            }
        }
    }

    #[test]
    fn fee_amount_must_be_exact_and_zero_fee_is_not_inferred() {
        let mut depth = book();
        depth.bids = vec![PriceLevel {
            price: dec!(1),
            quantity: dec!(1),
        }];
        depth.asks = vec![PriceLevel {
            price: dec!(3),
            quantity: dec!(1),
        }];
        let tiny = dec!(0.0000000000000000000000000001);
        let ctx = context(depth.clone(), dec!(0.001));
        assert_eq!(
            ctx.book().estimate_walk_quote_notional(Side::Buy, tiny),
            Some(tiny * dec!(3))
        );
        assert!(ctx.estimate(Side::Buy, tiny).is_none());
        let zero = context(depth, Decimal::ZERO);
        let amount = zero.estimate(Side::Buy, tiny).unwrap();
        assert_eq!(amount.taker_fee_quote_equivalent, Decimal::ZERO);
        assert_eq!(amount.combined_quote_equivalent, tiny);
    }

    #[test]
    fn detached_native_range_perpetual_cannot_supply_live_usdm_cost() {
        let instrument = futures_instrument();
        let mut depth = book();
        depth.asset_class = Some(AssetClass::Perpetual);
        let fees = futures_costs(&instrument, at(), dec!(0.0004));
        assert!(
            snapshot(
                &event(),
                std::slice::from_ref(&instrument),
                Some(depth.clone()),
                Some(fees.clone()),
                at()
            )
            .is_none()
        );
        depth.integrity = DepthBookIntegrity::SnapshotOnly;
        assert!(
            snapshot(
                &event(),
                std::slice::from_ref(&instrument),
                Some(depth.clone()),
                Some(fees.clone()),
                at()
            )
            .is_none()
        );
        depth.source = DepthBookSource::BinanceBarterSynchronizedL2;
        assert!(snapshot(&event(), &[instrument], Some(depth), Some(fees), at()).is_some());
    }
}
