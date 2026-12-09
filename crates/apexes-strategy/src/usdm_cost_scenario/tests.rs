use super::*;
use crate::{
    CostObservation, DepthBookIntegrity, DepthBookObservation, DepthBookSource, InstrumentContext,
    LiveFundingCache,
    next_funding_context::tests::{at, instrument, update},
};
use apexes_core::{AssetClass, FuturesFeeSchedule, Instrument, PriceLevel, Tick, Venue};
use chrono::TimeDelta;
use rust_decimal_macros::dec;
use std::collections::HashMap;

pub(crate) struct Fixture {
    pub(crate) instrument: Instrument,
    pub(crate) event: MarketEvent,
    pub(crate) depth: Option<DepthBookObservation>,
    pub(crate) cost: Option<CostObservation>,
    pub(crate) funding: Option<NextFundingContext>,
    pub(crate) now: DateTime<Utc>,
}

impl Fixture {
    pub(crate) fn new(rate: Decimal) -> Self {
        let now = at();
        let instrument = instrument();
        let mut cache = LiveFundingCache::default();
        let mark = MarketEvent::MarkPrice(update(rate));
        let funding = cache.observe(&mark, &instrument, now);
        assert!(funding.as_ref().unwrap().retained_live());
        let event = MarketEvent::Tick(Tick {
            symbol: instrument.symbol.clone(),
            venue: Venue::Binance,
            timestamp: now,
            bid_price: dec!(99),
            bid_size: dec!(2),
            ask_price: dec!(101),
            ask_size: dec!(2),
        });
        let depth = DepthBookObservation {
            asset_class: Some(AssetClass::Perpetual),
            symbol: instrument.symbol.clone(),
            venue: Venue::Binance,
            observed_at: now - TimeDelta::milliseconds(20),
            decision_at: now,
            max_age_ms: crate::depth_book_context::LIVE_DEPTH_MAX_AGE_MS,
            sequence: 17,
            integrity: DepthBookIntegrity::Contiguous,
            source: DepthBookSource::BinanceBarterSynchronizedL2,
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
        };
        let cost = Self::fees(&instrument, now, dec!(0.001));
        Self {
            instrument,
            event,
            depth: Some(depth),
            cost: Some(cost),
            funding,
            now,
        }
    }

    fn fees(instrument: &Instrument, at: DateTime<Utc>, rate: Decimal) -> CostObservation {
        CostObservation::from_live_futures_fee_schedule(
            instrument,
            &FuturesFeeSchedule {
                symbol: instrument.symbol.clone(),
                observed_at: at,
                maker_rate: rate,
                taker_rate: rate,
            },
        )
        .unwrap()
    }

    pub(crate) fn with_context<T>(&self, f: impl FnOnce(&StrategyContext<'_>) -> T) -> T {
        let rules = HashMap::new();
        let market = InstrumentContext::for_event(
            &self.event,
            std::slice::from_ref(&self.instrument),
            &rules,
        )
        .map(|market| market.with_live_next_funding(self.funding.as_ref(), self.now));
        f(&StrategyContext {
            positions: &HashMap::new(),
            balances: &HashMap::new(),
            open_orders: &HashMap::new(),
            open_parent_orders: &HashMap::new(),
            margin_status: &HashMap::new(),
            now: self.now,
            market,
            book: None,
            depth_book: self.depth.clone(),
            costs: self.cost.clone(),
            capital: None,
            health: None,
        })
    }

    pub(crate) fn scenario(&self) -> Option<UsdmCostScenario> {
        self.with_context(|ctx| UsdmCostScenario::for_event(&self.event, ctx))
    }
}

#[test]
fn order_and_boundary_exposure_are_independent_and_signs_preserved() {
    for (rate, position, payment) in [
        (dec!(0.001), dec!(2), dec!(2)),
        (dec!(0.001), dec!(-2), dec!(-2)),
        (dec!(-0.001), dec!(2), dec!(-2)),
        (dec!(-0.001), dec!(-2), dec!(2)),
        (dec!(0), dec!(2), dec!(0)),
        (dec!(0.001), dec!(0), dec!(0)),
    ] {
        let scenario = Fixture::new(rate).scenario().unwrap();
        for (side, notional, crossing) in [
            (Side::Buy, dec!(305), dec!(5)),
            (Side::Sell, dec!(295), dec!(5)),
        ] {
            let result = scenario.estimate(side, dec!(3), position).unwrap();
            assert_eq!(result.execution.quantity, dec!(3));
            assert_eq!(result.execution.quote_notional, notional);
            assert_eq!(result.execution.midpoint_crossing_cost, crossing);
            assert_eq!(
                result.execution.taker_fee_quote_equivalent,
                notional * dec!(0.001)
            );
            assert_eq!(result.signed_boundary_quantity, position);
            assert_eq!(
                result.indicative_boundary_notional,
                position.abs() * dec!(1000)
            );
            assert_eq!(result.indicative_funding_payment, payment);
            assert_eq!(
                result.net_hypothetical_cost,
                crossing + notional * dec!(0.001) + payment
            );
        }
    }
}

#[test]
fn credit_larger_than_execution_cost_is_negative_not_clamped() {
    let scenario = Fixture::new(dec!(0.01)).scenario().unwrap();
    let result = scenario.estimate(Side::Buy, dec!(1), dec!(-2)).unwrap();
    assert_eq!(result.execution.combined_quote_equivalent, dec!(1.101));
    assert_eq!(result.indicative_funding_payment, dec!(-20));
    assert_eq!(result.net_hypothetical_cost, dec!(-18.899));
    let result = scenario
        .estimate(Side::Sell, dec!(1), dec!(-0.1099))
        .unwrap();
    assert_eq!(result.net_hypothetical_cost, Decimal::ZERO);
}

#[test]
fn all_sources_required_even_for_explicitly_flat_scenario() {
    let mut f = Fixture::new(dec!(0));
    f.funding = None;
    assert!(f.scenario().is_none());
    let mut f = Fixture::new(dec!(0));
    f.depth = None;
    assert!(f.scenario().is_none());
    let mut f = Fixture::new(dec!(0));
    f.cost = None;
    assert!(f.scenario().is_none());
    let mut f = Fixture::new(dec!(0));
    f.event = MarketEvent::MarkPrice(update(dec!(0)));
    // A directly decoded valid mark is not the owned live cache's evidence.
    f.with_context(|ctx| {
        let rules = HashMap::new();
        let mut context = StrategyContext {
            positions: ctx.positions,
            balances: ctx.balances,
            open_orders: ctx.open_orders,
            open_parent_orders: ctx.open_parent_orders,
            margin_status: ctx.margin_status,
            now: ctx.now,
            market: InstrumentContext::for_event(
                &f.event,
                std::slice::from_ref(&f.instrument),
                &rules,
            ),
            book: None,
            depth_book: ctx.depth_book.clone(),
            costs: ctx.costs.clone(),
            capital: None,
            health: None,
        };
        assert!(NextFundingContext::for_event(&f.event, &context).is_some());
        assert!(UsdmCostScenario::for_event(&f.event, &context).is_none());
        context.market = context
            .market
            .map(|m| m.with_live_next_funding(None, f.now));
        assert!(UsdmCostScenario::for_event(&f.event, &context).is_none());
    });
}

#[test]
fn scope_and_freshness_qualify_all_three_sources_at_same_callback() {
    for product in [None, Some(AssetClass::Spot), Some(AssetClass::Future)] {
        let mut f = Fixture::new(dec!(0.001));
        f.depth.as_mut().unwrap().asset_class = product;
        assert!(f.scenario().is_none());
    }
    let mut f = Fixture::new(dec!(0.001));
    f.depth.as_mut().unwrap().source = DepthBookSource::BinanceNativeRangeL2;
    assert!(f.scenario().is_none());
    let mut f = Fixture::new(dec!(0.001));
    f.depth.as_mut().unwrap().decision_at -= TimeDelta::nanoseconds(1);
    assert!(f.scenario().is_none());
    let mut f = Fixture::new(dec!(0.001));
    let depth = f.depth.as_mut().unwrap();
    depth.observed_at =
        f.now - TimeDelta::milliseconds(i64::from(depth.max_age_ms)) - TimeDelta::nanoseconds(1);
    assert!(f.scenario().is_none());
    let mut f = Fixture::new(dec!(0.001));
    f.cost = Some(Fixture::fees(
        &f.instrument,
        f.now - TimeDelta::minutes(5) - TimeDelta::nanoseconds(1),
        dec!(0.001),
    ));
    assert!(f.scenario().is_none());
    let mut f = Fixture::new(dec!(0.001));
    f.cost = Some(Fixture::fees(
        &f.instrument,
        f.now + TimeDelta::nanoseconds(1),
        dec!(0.001),
    ));
    assert!(f.scenario().is_none());
    let mut f = Fixture::new(dec!(0.001));
    f.now += TimeDelta::nanoseconds(1);
    f.depth.as_mut().unwrap().decision_at = f.now;
    assert!(f.scenario().is_none());
    let mut f = Fixture::new(dec!(0.001));
    f.instrument.tick_size = dec!(0.02);
    assert!(f.scenario().is_none());
}

#[test]
fn invalid_execution_or_unrepresentable_amounts_refuse_without_partial_estimate() {
    let scenario = Fixture::new(dec!(0.001)).scenario().unwrap();
    for quantity in [Decimal::ZERO, dec!(-1), dec!(6), Decimal::MAX] {
        assert!(scenario.estimate(Side::Buy, quantity, dec!(1)).is_none());
    }
    assert!(
        scenario
            .estimate(Side::Buy, dec!(1), Decimal::MAX)
            .is_none()
    );
    let scenario = Fixture::new(dec!(0.0000000000000000000000000001))
        .scenario()
        .unwrap();
    assert!(
        scenario
            .estimate(Side::Buy, dec!(1), dec!(0.0000000000000000000000000001))
            .is_none()
    );
}

#[test]
fn cache_invalidation_and_expiry_are_not_overridden_by_remaining_depth_and_fee() {
    let mut f = Fixture::new(dec!(0.001));
    let mut cache = LiveFundingCache::default();
    let mark = MarketEvent::MarkPrice(update(dec!(0.001)));
    f.funding = cache.observe(&mark, &f.instrument, f.now);
    assert!(f.scenario().is_some());
    // Duplicate mark invalidates this slot; a later tick cannot restore it.
    f.funding = cache.observe(&mark, &f.instrument, f.now);
    assert!(f.funding.is_none());
    f.funding = cache.observe(&f.event, &f.instrument, f.now);
    assert!(f.scenario().is_none());
    let mut f = Fixture::new(dec!(0.001));
    let mut cache = LiveFundingCache::default();
    f.funding = cache.observe(&mark, &f.instrument, f.now);
    f.now += TimeDelta::seconds(5);
    f.depth.as_mut().unwrap().decision_at = f.now;
    f.depth.as_mut().unwrap().observed_at = f.now;
    f.funding = cache.observe(&f.event, &f.instrument, f.now);
    assert!(f.scenario().is_none());
}
