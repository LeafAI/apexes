use super::*;
use crate::{BookIntegrity, InstrumentContext};
use apexes_core::{MarketType, Tick, Venue};
use chrono::TimeDelta;
use rust_decimal_macros::dec;
use std::collections::HashMap;

pub(crate) fn at() -> DateTime<Utc> {
    DateTime::from_timestamp(1_800_000_000, 0).unwrap()
}

pub(crate) fn instrument() -> Instrument {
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

pub(crate) fn event() -> MarketEvent {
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

fn level(price: Decimal, quantity: Decimal) -> PriceLevel {
    PriceLevel { price, quantity }
}

fn bids() -> Vec<PriceLevel> {
    vec![level(dec!(99), dec!(2)), level(dec!(97), dec!(3))]
}

fn asks() -> Vec<PriceLevel> {
    vec![level(dec!(101), dec!(2)), level(dec!(103), dec!(3))]
}

pub(crate) fn book() -> BookObservation {
    BookObservation {
        symbol: "BTCUSDT".into(),
        venue: Venue::Binance,
        observed_at: at() - TimeDelta::milliseconds(50),
        decision_at: at(),
        max_age_ms: 100,
        integrity: BookIntegrity::VerifiedRanges,
        source: BookSource::SimulatedRemainingDepth,
        sequence: Some(42),
        best_bid: bids().first().copied(),
        best_ask: asks().first().copied(),
    }
}

pub(crate) fn costs(rate: Decimal) -> CostObservation {
    CostObservation::from_frozen_rates(&instrument(), dec!(5), rate).unwrap()
}

pub(crate) fn fixture(rate: Decimal) -> ModeledDepthCostContext {
    ModeledDepthCostContext::new(&instrument(), book(), costs(rate), bids(), asks(), &event())
        .unwrap()
}

#[test]
fn multi_level_buy_and_sell_use_exact_remaining_quote_notional() {
    let selected = fixture(dec!(10));
    let buy = selected.estimate(Side::Buy, dec!(4)).unwrap();
    assert_eq!(buy.levels_used, 2);
    assert_eq!(buy.vwap, dec!(102));
    assert_eq!(buy.midpoint, dec!(100));
    assert_eq!(buy.quote_notional, dec!(408));
    assert_eq!(buy.midpoint_crossing_cost, dec!(8));
    assert_eq!(buy.slippage_bps, dec!(200));
    assert_eq!(buy.taker_fee, dec!(0.408));
    assert_eq!(buy.combined_cost, dec!(8.408));
    let sell = selected.estimate(Side::Sell, dec!(4)).unwrap();
    assert_eq!(sell.levels_used, 2);
    assert_eq!(sell.vwap, dec!(98));
    assert_eq!(sell.quote_notional, dec!(392));
    assert_eq!(sell.midpoint_crossing_cost, dec!(8));
    assert_eq!(sell.taker_fee, dec!(0.392));
    assert_eq!(sell.combined_cost, dec!(8.392));
    assert_eq!(selected.estimate(Side::Buy, dec!(4)).unwrap(), buy);
    assert_eq!(selected.bid_levels(), 2);
    assert_eq!(selected.ask_levels(), 2);
}

#[test]
fn exact_capacity_and_top_level_are_distinguished() {
    let selected = fixture(Decimal::ZERO);
    for side in [Side::Buy, Side::Sell] {
        let top = selected.estimate(side, dec!(2)).unwrap();
        assert_eq!(top.levels_used, 1);
        assert_eq!(top.midpoint_crossing_cost, dec!(2));
        assert_eq!(top.taker_fee, Decimal::ZERO);
        assert_eq!(top.combined_cost, dec!(2));
        assert_eq!(selected.estimate(side, dec!(5)).unwrap().levels_used, 2);
        for invalid in [
            Decimal::ZERO,
            dec!(-1),
            dec!(5.0000000000000000000000000001),
        ] {
            assert!(selected.estimate(side, invalid).is_none());
        }
    }
}

#[test]
fn malformed_ordering_duplicate_levels_and_mismatched_best_refuse() {
    for mut malformed in [
        vec![level(dec!(101), dec!(2)), level(dec!(100), dec!(3))],
        vec![level(dec!(101), dec!(2)), level(dec!(101), dec!(3))],
        vec![level(dec!(101), dec!(2)), level(dec!(103), Decimal::ZERO)],
        vec![level(dec!(101), dec!(2)), level(dec!(103), dec!(-1))],
        vec![level(dec!(102), dec!(2))],
        vec![level(dec!(101), dec!(3))],
        vec![],
    ] {
        assert!(
            ModeledDepthCostContext::new(
                &instrument(),
                book(),
                costs(dec!(10)),
                bids(),
                malformed.clone(),
                &event()
            )
            .is_none()
        );
        malformed.reverse();
        assert!(
            ModeledDepthCostContext::new(
                &instrument(),
                book(),
                costs(dec!(10)),
                malformed,
                asks(),
                &event()
            )
            .is_none()
        );
    }
}

#[test]
fn rejects_oversized_depth_instead_of_truncating() {
    let mut selected = vec![asks()[0]];
    selected.extend(
        (1..MAX_MODELED_DEPTH_LEVELS)
            .map(|index| level(dec!(101) + Decimal::from(index), Decimal::ONE)),
    );
    assert!(
        ModeledDepthCostContext::new(
            &instrument(),
            book(),
            costs(dec!(10)),
            bids(),
            selected.clone(),
            &event()
        )
        .is_some()
    );
    selected.push(level(dec!(2000), Decimal::ONE));
    assert!(
        ModeledDepthCostContext::new(
            &instrument(),
            book(),
            costs(dec!(10)),
            bids(),
            selected,
            &event()
        )
        .is_none()
    );
}

#[test]
fn source_product_and_full_instrument_binding() {
    let selected = fixture(dec!(10));
    let mut different = instrument();
    different.tick_size = dec!(0.02);
    assert!(!selected.matches_at(&different, &event(), at()));
    different = instrument();
    different.asset_class = AssetClass::Perpetual;
    assert!(
        ModeledDepthCostContext::new(
            &different,
            book(),
            costs(dec!(10)),
            bids(),
            asks(),
            &event()
        )
        .is_none()
    );
    different = instrument();
    different.multiplier = dec!(2);
    assert!(
        ModeledDepthCostContext::new(
            &different,
            book(),
            costs(dec!(10)),
            bids(),
            asks(),
            &event()
        )
        .is_none()
    );
    let mut live = book();
    live.source = BookSource::LiveTopOfBookTicker;
    live.integrity = BookIntegrity::TopOfBookQuote;
    live.sequence = None;
    live.max_age_ms = BookObservation::LIVE_TICK_MAX_AGE_MS;
    assert!(
        ModeledDepthCostContext::new(
            &instrument(),
            live,
            costs(dec!(10)),
            bids(),
            asks(),
            &event()
        )
        .is_none()
    );
}

#[test]
fn fresh_boundary_and_retained_scope_are_not_retaggable() {
    let selected = fixture(dec!(10));
    assert!(selected.matches_at(&instrument(), &event(), at()));
    assert!(!selected.matches_at(&instrument(), &event(), at() + TimeDelta::nanoseconds(1)));
    let mut expired = book();
    expired.decision_at = expired.observed_at + TimeDelta::milliseconds(100);
    assert!(
        ModeledDepthCostContext::new(
            &instrument(),
            expired.clone(),
            costs(dec!(10)),
            bids(),
            asks(),
            &event()
        )
        .is_some()
    );
    expired.decision_at += TimeDelta::nanoseconds(1);
    assert!(
        ModeledDepthCostContext::new(
            &instrument(),
            expired,
            costs(dec!(10)),
            bids(),
            asks(),
            &event()
        )
        .is_none()
    );
    let mut foreign = event();
    if let MarketEvent::Tick(tick) = &mut foreign {
        tick.symbol = "ETHUSDT".into();
    }
    assert!(!selected.matches_at(&instrument(), &foreign, at()));
}

#[test]
fn overflow_and_erased_nonzero_amount_are_unavailable() {
    let mut book = book();
    book.best_ask = Some(level(Decimal::MAX, dec!(2)));
    let huge = ModeledDepthCostContext::new(
        &instrument(),
        book,
        costs(dec!(10)),
        bids(),
        vec![level(Decimal::MAX, dec!(2))],
        &event(),
    )
    .unwrap();
    assert!(huge.estimate(Side::Buy, dec!(2)).is_none());
    let mut book = super::tests::book();
    let tiny = dec!(0.0000000000000000000000000001);
    let bids = vec![level(tiny, Decimal::ONE)];
    let asks = vec![level(tiny * dec!(3), Decimal::ONE)];
    book.best_bid = bids.first().copied();
    book.best_ask = asks.first().copied();
    let tiny =
        ModeledDepthCostContext::new(&instrument(), book, costs(dec!(10)), bids, asks, &event())
            .unwrap();
    assert!(
        tiny.estimate(Side::Buy, dec!(0.0000000000000000000000000001))
            .is_none()
    );
}

fn admit(
    selected: &ModeledDepthCostContext,
    instruments: &[Instrument],
    book: Option<BookObservation>,
    costs: Option<CostObservation>,
    now: DateTime<Utc>,
) -> bool {
    let event = event();
    let rules = HashMap::new();
    let market = InstrumentContext::for_event(&event, instruments, &rules)
        .map(|market| market.with_modeled_depth_cost(Some(selected), &event, now));
    let ctx = StrategyContext {
        positions: &HashMap::new(),
        balances: &HashMap::new(),
        open_orders: &HashMap::new(),
        open_parent_orders: &HashMap::new(),
        margin_status: &HashMap::new(),
        now,
        market,
        book,
        depth_book: None,
        costs,
        capital: None,
        health: None,
    };
    ModeledDepthCostContext::for_event(&event, &ctx).is_some()
}

#[test]
fn callback_requires_independently_exposed_book_and_fee_and_unique_selection() {
    let selected = fixture(dec!(10));
    let instruments = [instrument()];
    assert!(admit(
        &selected,
        &instruments,
        Some(book()),
        Some(costs(dec!(10))),
        at()
    ));
    assert!(!admit(
        &selected,
        &instruments,
        None,
        Some(costs(dec!(10))),
        at()
    ));
    assert!(!admit(&selected, &instruments, Some(book()), None, at()));
    assert!(!admit(
        &selected,
        &instruments,
        Some(book()),
        Some(costs(dec!(11))),
        at()
    ));
    let mut altered = book();
    altered.sequence = Some(43);
    assert!(!admit(
        &selected,
        &instruments,
        Some(altered),
        Some(costs(dec!(10))),
        at()
    ));
    assert!(!admit(
        &selected,
        &[instrument(), instrument()],
        Some(book()),
        Some(costs(dec!(10))),
        at()
    ));
    assert!(!admit(
        &selected,
        &instruments,
        Some(book()),
        Some(costs(dec!(10))),
        at() + TimeDelta::nanoseconds(1)
    ));
}

fn custom_book(
    bids: Vec<PriceLevel>,
    asks: Vec<PriceLevel>,
    rate: Decimal,
) -> ModeledDepthCostContext {
    let mut top = book();
    top.best_bid = bids.first().copied();
    top.best_ask = asks.first().copied();
    ModeledDepthCostContext::new(&instrument(), top, costs(rate), bids, asks, &event()).unwrap()
}

#[test]
fn modeled_and_live_arithmetic_have_identical_amounts_without_sharing_provenance() {
    let selected = fixture(dec!(17));
    let live = crate::DepthBookObservation {
        symbol: "BTCUSDT".into(),
        asset_class: Some(AssetClass::Spot),
        venue: Venue::Binance,
        observed_at: at() - TimeDelta::milliseconds(50),
        decision_at: at(),
        max_age_ms: crate::depth_book_context::LIVE_DEPTH_MAX_AGE_MS,
        sequence: 42,
        integrity: crate::DepthBookIntegrity::VerifiedRanges,
        source: crate::DepthBookSource::BinanceNativeRangeL2,
        bids: bids(),
        asks: asks(),
    };
    for side in [Side::Buy, Side::Sell] {
        for quantity in [dec!(0.125), dec!(2), dec!(2.25), dec!(3), dec!(5)] {
            let modeled = selected.estimate(side, quantity).unwrap();
            let walked = live.walk_inputs(side, quantity).unwrap();
            assert_eq!(modeled.quote_notional, walked.quote_notional);
            assert_eq!(modeled.midpoint, walked.midpoint);
            assert_eq!(modeled.vwap, walked.vwap);
            assert_eq!(
                modeled.slippage_bps,
                live.estimate_walk_slippage_bps(side, quantity).unwrap()
            );
            assert_eq!(
                modeled.midpoint_crossing_cost,
                walked.midpoint_crossing_cost
            );
            assert_eq!(
                (modeled.taker_fee, modeled.combined_cost),
                walked.with_taker_fee(dec!(17)).unwrap()
            );
            assert_eq!(modeled.levels_used, walked.levels_used);
        }
    }
    assert_eq!(selected.book().source, BookSource::SimulatedRemainingDepth);
    assert_eq!(live.source, crate::DepthBookSource::BinanceNativeRangeL2);
}

#[test]
fn modeled_nonzero_rounded_fee_is_not_a_qualified_quote_cost() {
    let tiny = Decimal::new(1, 28);
    let selected = custom_book(
        vec![level(dec!(1), dec!(1))],
        vec![level(dec!(3), dec!(1))],
        dec!(5000),
    );
    assert!(selected.estimate(Side::Buy, tiny).is_none());
    assert!(selected.estimate(Side::Sell, tiny).is_none());
    let buy = selected.estimate(Side::Buy, tiny * dec!(2)).unwrap();
    assert_eq!(buy.quote_notional, tiny * dec!(6));
    assert_eq!(buy.taker_fee, tiny * dec!(3));
    assert_eq!(buy.combined_cost, tiny * dec!(5));
    let sell = selected.estimate(Side::Sell, tiny * dec!(2)).unwrap();
    assert_eq!(sell.quote_notional, tiny * dec!(2));
    assert_eq!(sell.taker_fee, tiny);
    assert_eq!(sell.combined_cost, tiny * dec!(3));
}

#[test]
fn modeled_midpoint_and_level_amounts_refuse_nonzero_rounded_values() {
    let tiny = Decimal::new(1, 28);
    let selected = custom_book(
        vec![level(dec!(1), dec!(1))],
        vec![level(dec!(2), dec!(1))],
        Decimal::ZERO,
    );
    for side in [Side::Buy, Side::Sell] {
        assert!(selected.estimate(side, tiny).is_none());
        let estimate = selected.estimate(side, tiny * dec!(2)).unwrap();
        assert_eq!(estimate.midpoint_crossing_cost, tiny);
        assert_eq!(estimate.combined_cost, tiny);
    }
    let selected = custom_book(
        vec![level(dec!(0.5), dec!(1))],
        vec![level(dec!(1.5), dec!(1))],
        Decimal::ZERO,
    );
    assert!(selected.estimate(Side::Buy, tiny).is_none());
    assert!(selected.estimate(Side::Sell, tiny).is_none());
}

#[test]
fn modeled_deep_book_keeps_count_and_exact_capacity() {
    let bids: Vec<_> = (1..=1000)
        .rev()
        .map(|p| level(Decimal::from(p), Decimal::ONE))
        .collect();
    let asks: Vec<_> = (1002..=2001)
        .map(|p| level(Decimal::from(p), Decimal::ONE))
        .collect();
    let selected = custom_book(bids, asks, dec!(10));
    for side in [Side::Buy, Side::Sell] {
        let estimate = selected.estimate(side, dec!(1000)).unwrap();
        assert_eq!(estimate.levels_used, 1000);
        assert_eq!(estimate.midpoint_crossing_cost, dec!(500500));
        assert_eq!(estimate.taker_fee, estimate.quote_notional / dec!(1000));
        assert_eq!(selected.estimate(side, dec!(1000)).unwrap(), estimate);
        assert!(selected.estimate(side, dec!(1000.001)).is_none());
    }
}
