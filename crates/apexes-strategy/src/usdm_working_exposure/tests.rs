use super::*;
use crate::{
    InstrumentContext, LiveFundingCache, ParentOrderId, Position,
    next_funding_context::tests::{at, instrument, update},
};
use apexes_core::{AssetClass, Instrument, MarginMode, OrderId, OrderType, Tick, Venue};
use chrono::TimeDelta;
use rust_decimal_macros::dec;
use std::collections::HashMap;
use uuid::Uuid;

pub(crate) struct Fixture {
    pub(crate) instrument: Instrument,
    pub(crate) event: MarketEvent,
    pub(crate) positions: HashMap<String, Position>,
    pub(crate) orders: HashMap<OrderId, Order>,
    pub(crate) parents: HashMap<ParentOrderId, ParentOrderStatus>,
    pub(crate) funding: Option<NextFundingContext>,
    pub(crate) now: DateTime<Utc>,
}

impl Fixture {
    pub(crate) fn new(position: Option<Decimal>) -> Self {
        let now = at();
        let instrument = instrument();
        let event = MarketEvent::Tick(Tick {
            symbol: instrument.symbol.clone(),
            venue: Venue::Binance,
            timestamp: now,
            bid_price: dec!(99),
            bid_size: dec!(2),
            ask_price: dec!(101),
            ask_size: dec!(2),
        });
        let funding = LiveFundingCache::default().observe(
            &MarketEvent::MarkPrice(update(dec!(0.001))),
            &instrument,
            now,
        );
        let positions = position
            .map(|quantity| {
                (
                    instrument.symbol.clone(),
                    Position {
                        symbol: instrument.symbol.clone(),
                        quantity,
                        average_entry_price: dec!(100),
                        leverage: Some(dec!(2)),
                        margin_mode: Some(MarginMode::Isolated),
                        allocated_margin: if quantity.is_zero() {
                            Decimal::ZERO
                        } else {
                            dec!(50)
                        },
                    },
                )
            })
            .into_iter()
            .collect();
        Self {
            instrument,
            event,
            positions,
            orders: HashMap::new(),
            parents: HashMap::new(),
            funding,
            now,
        }
    }

    pub(crate) fn add(
        &mut self,
        n: u128,
        side: Side,
        quantity: Decimal,
        filled: Decimal,
        reduce_only: bool,
    ) {
        let id = OrderId(Uuid::from_u128(n));
        self.orders.insert(
            id,
            Order {
                id,
                exchange_order_id: None,
                symbol: self.instrument.symbol.clone(),
                venue: self.instrument.venue,
                asset_class: self.instrument.asset_class,
                side,
                order_type: OrderType::Limit,
                quantity,
                price: Some(dec!(100)),
                stop_price: None,
                leverage: Some(dec!(2)),
                margin_mode: Some(MarginMode::Isolated),
                filled_quantity: filled,
                reduce_only,
                status: if filled.is_zero() {
                    OrderStatus::New
                } else {
                    OrderStatus::PartiallyFilled
                },
                created_at: self.now - TimeDelta::seconds(1),
                updated_at: self.now,
            },
        );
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
            positions: &self.positions,
            balances: &HashMap::new(),
            open_orders: &self.orders,
            open_parent_orders: &self.parents,
            margin_status: &HashMap::new(),
            now: self.now,
            market,
            book: None,
            depth_book: None,
            costs: None,
            capital: None,
            health: None,
        })
    }

    fn review(&self) -> Option<UsdmWorkingExposure> {
        self.with_context(|ctx| UsdmWorkingExposure::for_event(&self.event, ctx))
    }
}

#[test]
fn long_short_and_flat_envelopes_include_only_remaining_quantity() {
    for (initial, min, max, cond_min, cond_max) in [
        (dec!(3), dec!(-6), dec!(12), dec!(-6), dec!(5)),
        (dec!(-3), dec!(-12), dec!(6), dec!(-10), dec!(2)),
        (dec!(0), dec!(-9), dec!(9), dec!(-7), dec!(2)),
    ] {
        let mut f = Fixture::new(Some(initial));
        f.add(1, Side::Buy, dec!(5), dec!(3), false);
        f.add(2, Side::Sell, dec!(8), dec!(1), false);
        f.add(3, Side::Buy, dec!(7), dec!(0), true);
        f.add(4, Side::Sell, dec!(2), dec!(0), true);
        let r = f.review().unwrap();
        assert_eq!(r.local_signed_quantity, initial);
        assert_eq!(r.working_orders, 4);
        assert_eq!(r.remaining_buy, dec!(9));
        assert_eq!(r.remaining_sell, dec!(9));
        assert_eq!(r.reduce_only_buy, dec!(7));
        assert_eq!(r.reduce_only_sell, dec!(2));
        assert_eq!(
            (r.minimum_signed_quantity, r.maximum_signed_quantity),
            (min, max)
        );
        assert_eq!(
            (
                r.conditional_reduce_only_minimum,
                r.conditional_reduce_only_maximum
            ),
            (cond_min, cond_max)
        );
        let mark = r.mark.unwrap();
        assert_eq!(mark.price, dec!(1000));
        assert_eq!(
            mark.maximum_absolute_quote_notional,
            min.abs().max(max.abs()) * dec!(1000)
        );
        assert_eq!(
            mark.conditional_maximum_absolute_quote_notional,
            cond_min.abs().max(cond_max.abs()) * dec!(1000)
        );
        assert_eq!(mark.payload_sha256, f.funding.unwrap().payload_sha256());
    }
}

#[test]
fn missing_local_position_and_missing_mark_are_distinct_from_venue_flat() {
    let mut f = Fixture::new(None);
    f.funding = None;
    let r = f.review().unwrap();
    assert!(!r.local_position_present);
    assert_eq!(r.local_signed_quantity, Decimal::ZERO);
    assert_eq!(r.working_orders, 0);
    assert!(r.mark.is_none());
    f.add(1, Side::Buy, dec!(1), dec!(0), false);
    assert_eq!(f.review().unwrap().maximum_signed_quantity, dec!(1));
    assert!(f.review().unwrap().mark.is_none());
    let mut f = Fixture::new(Some(dec!(0)));
    assert!(f.review().unwrap().local_position_present);
    f.now += TimeDelta::nanoseconds(1);
    assert!(f.review().unwrap().mark.is_none());
}

#[test]
fn malformed_selected_order_identity_state_and_time_refuse() {
    let changes: [fn(&mut Order); 10] = [
        |o| o.id = OrderId(Uuid::nil()),
        |o| o.venue = Venue::Okx,
        |o| o.asset_class = AssetClass::Spot,
        |o| o.quantity = Decimal::ZERO,
        |o| o.filled_quantity = o.quantity,
        |o| o.filled_quantity = dec!(-1),
        |o| o.filled_quantity = dec!(0.1),
        |o| o.status = OrderStatus::Filled,
        |o| o.created_at = o.updated_at + TimeDelta::nanoseconds(1),
        |o| o.updated_at += TimeDelta::nanoseconds(1),
    ];
    for change in changes {
        let mut f = Fixture::new(None);
        f.add(1, Side::Buy, dec!(2), dec!(0), false);
        change(f.orders.values_mut().next().unwrap());
        assert!(f.review().is_none());
    }
    let mut f = Fixture::new(None);
    f.add(1, Side::Buy, dec!(2), dec!(0), true);
    f.orders.values_mut().next().unwrap().order_type = OrderType::Stop;
    assert!(f.review().is_none());
    let mut f = Fixture::new(None);
    f.add(1, Side::Buy, dec!(2), dec!(0), false);
    let o = f.orders.values_mut().next().unwrap();
    o.status = OrderStatus::PartiallyFilled;
    assert!(f.review().is_none());
}

#[test]
fn unrelated_orders_do_not_leak_and_ambiguous_selected_market_refuses() {
    let mut f = Fixture::new(None);
    f.add(1, Side::Buy, dec!(2), dec!(0), false);
    f.add(2, Side::Sell, dec!(10), dec!(0), false);
    f.orders
        .get_mut(&OrderId(Uuid::from_u128(2)))
        .unwrap()
        .symbol = "ETHUSDT".into();
    let r = f.review().unwrap();
    assert_eq!(r.working_orders, 1);
    assert_eq!(r.remaining_sell, Decimal::ZERO);
    f.with_context(|ctx| {
        let rules = HashMap::new();
        let scope = [f.instrument.clone(), f.instrument.clone()];
        let market = InstrumentContext::for_event(&f.event, &scope, &rules);
        assert!(market.is_none());
        let context = StrategyContext {
            market,
            book: None,
            depth_book: None,
            costs: None,
            capital: None,
            ..*ctx
        };
        assert!(UsdmWorkingExposure::for_event(&f.event, &context).is_none());
    });
}

#[test]
fn active_parent_coverage_is_unknown_even_with_no_children() {
    let mut f = Fixture::new(None);
    let id = ParentOrderId(Uuid::from_u128(1));
    f.parents.insert(id, ParentOrderStatus::Scheduling);
    assert!(f.review().is_none());
    for terminal in [
        ParentOrderStatus::Completed,
        ParentOrderStatus::Cancelled,
        ParentOrderStatus::Failed {
            reason: "fixture".into(),
        },
    ] {
        f.parents.insert(id, terminal);
        assert!(f.review().is_some());
    }
    f.parents
        .insert(ParentOrderId(Uuid::nil()), ParentOrderStatus::Completed);
    assert!(f.review().is_none());
}

#[test]
fn malformed_position_and_unsupported_product_are_not_zero() {
    let changes: [fn(&mut Position); 5] = [
        |p| p.symbol = "other".into(),
        |p| p.leverage = None,
        |p| p.margin_mode = None,
        |p| p.average_entry_price = Decimal::ZERO,
        |p| p.allocated_margin = dec!(-1),
    ];
    for change in changes {
        let mut f = Fixture::new(Some(dec!(1)));
        change(f.positions.values_mut().next().unwrap());
        assert!(f.review().is_none());
    }
    let mut f = Fixture::new(Some(dec!(0)));
    f.positions.values_mut().next().unwrap().allocated_margin = dec!(1);
    assert!(f.review().is_none());
    let mut f = Fixture::new(None);
    f.instrument.asset_class = AssetClass::Spot;
    assert!(f.review().is_none());
}

#[test]
fn exact_arithmetic_refuses_discarded_precision_and_overflow() {
    let tiny = dec!(0.0000000000000000000000000001);
    assert_eq!(signed_add(dec!(-2), dec!(3)), Some(dec!(1)));
    assert_eq!(signed_add(dec!(2), dec!(-3)), Some(dec!(-1)));
    assert_eq!(signed_add(dec!(-2), dec!(-3)), Some(dec!(-5)));
    assert_eq!(signed_add(dec!(-2), dec!(2)), Some(Decimal::ZERO));
    assert_eq!(signed_add(Decimal::MAX, tiny), None);
    let mut f = Fixture::new(Some(Decimal::MAX));
    f.add(1, Side::Buy, tiny, Decimal::ZERO, false);
    assert!(f.review().is_none());
    let mut f = Fixture::new(None);
    f.add(1, Side::Buy, Decimal::MAX, Decimal::ZERO, false);
    let r = f.review().unwrap();
    assert_eq!(r.maximum_signed_quantity, Decimal::MAX);
    assert!(r.mark.is_none()); // mark valuation overflows, quantity remains valid
    f.add(2, Side::Buy, tiny, Decimal::ZERO, false);
    assert!(f.review().is_none());
}

#[test]
fn conditional_bounds_cover_all_permutations_of_small_reducing_orders() {
    // Enumerate all order arrival sequences and all integer partial fills,
    // clipping reducing executions to the available opposing exposure.
    fn explore(initial: i64, orders: &[(i64, bool)], min: &mut i64, max: &mut i64) {
        *min = (*min).min(initial);
        *max = (*max).max(initial);
        for (i, &(signed, reducing)) in orders.iter().enumerate() {
            let remaining: Vec<_> = orders
                .iter()
                .enumerate()
                .filter_map(|(j, o)| (i != j).then_some(*o))
                .collect();
            let allowed = if reducing {
                if signed > 0 {
                    signed.min((-initial).max(0))
                } else {
                    (-signed).min(initial.max(0))
                }
            } else {
                signed.abs()
            };
            for amount in 0..=allowed {
                explore(initial + amount * signed.signum(), &remaining, min, max);
            }
        }
    }
    for initial in -2i64..=2 {
        let mut f = Fixture::new(Some(Decimal::from(initial)));
        let orders: [(i64, bool); 4] = [(2, false), (-2, false), (3, true), (-3, true)];
        for (i, (quantity, reduce)) in orders.into_iter().enumerate() {
            f.add(
                (i + 1) as u128,
                if quantity > 0 { Side::Buy } else { Side::Sell },
                Decimal::from(quantity.abs()),
                Decimal::ZERO,
                reduce,
            );
        }
        let r = f.review().unwrap();
        let mut min = initial;
        let mut max = initial;
        explore(initial, &orders, &mut min, &mut max);
        assert_eq!(r.conditional_reduce_only_minimum, Decimal::from(min));
        assert_eq!(r.conditional_reduce_only_maximum, Decimal::from(max));
    }
}

#[test]
fn bounded_order_inventory_refuses_without_silent_truncation() {
    let mut f = Fixture::new(None);
    for id in 1..=MAX_TRACKED_ORDERS {
        f.add(id as u128, Side::Buy, Decimal::ONE, Decimal::ZERO, false);
    }
    assert_eq!(
        f.review().unwrap().remaining_buy,
        Decimal::from(MAX_TRACKED_ORDERS)
    );
    f.add(
        MAX_TRACKED_ORDERS as u128 + 1,
        Side::Sell,
        Decimal::ONE,
        Decimal::ZERO,
        false,
    );
    assert!(f.review().is_none());
}
