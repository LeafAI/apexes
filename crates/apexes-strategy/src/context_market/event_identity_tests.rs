use super::*;
use crate::{CostObservation, ObservedFundingContext, StrategyContext};
use apexes_core::{
    AssetClass, Bar, BarInterval, DepthSource, DepthSourceRange, DepthUpdate, MarkPriceUpdate,
    MarketType, SpotFeeSchedule, Tick, TradeEvent, Venue,
};
use chrono::TimeDelta;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;

fn at() -> DateTime<Utc> {
    DateTime::from_timestamp(1_800_000_000, 0).unwrap()
}

fn instrument(asset_class: AssetClass) -> Instrument {
    Instrument::new(
        "BTCUSDT",
        MarketType::Crypto,
        Venue::Binance,
        asset_class,
        Some("BTC".into()),
        Some("USDT".into()),
        dec!(0.01),
        dec!(0.001),
        Decimal::ONE,
    )
    .unwrap()
}

fn rules() -> SymbolRules {
    SymbolRules {
        quantity_step: dec!(0.001),
        min_quantity: dec!(0.001),
        max_quantity: dec!(100),
        price_tick: dec!(0.01),
        min_notional: dec!(5),
    }
}

fn tick(timestamp: DateTime<Utc>) -> MarketEvent {
    MarketEvent::Tick(Tick {
        symbol: "BTCUSDT".into(),
        venue: Venue::Binance,
        bid_price: dec!(99),
        bid_size: dec!(2),
        ask_price: dec!(100),
        ask_size: dec!(3),
        timestamp,
    })
}

fn trade(timestamp: DateTime<Utc>) -> MarketEvent {
    MarketEvent::Trade(TradeEvent {
        symbol: "BTCUSDT".into(),
        venue: Venue::Binance,
        price: dec!(100),
        quantity: Decimal::ONE,
        side: None,
        trade_id: None,
        timestamp,
    })
}

fn bar(open_time: DateTime<Utc>, close_time: DateTime<Utc>) -> MarketEvent {
    MarketEvent::Bar(Bar {
        symbol: "BTCUSDT".into(),
        venue: Venue::Binance,
        open: dec!(100),
        high: dec!(101),
        low: dec!(99),
        close: dec!(100),
        volume: dec!(2),
        interval: BarInterval::OneMinute,
        open_time,
        close_time,
    })
}

fn mark() -> MarketEvent {
    MarketEvent::MarkPrice(MarkPriceUpdate {
        symbol: "BTCUSDT".into(),
        venue: Venue::Binance,
        mark_price: dec!(100),
        timestamp: at(),
        funding: None,
    })
}

fn depth(asset_class: Option<AssetClass>, source: Option<DepthSource>) -> MarketEvent {
    MarketEvent::Depth(DepthUpdate {
        symbol: "BTCUSDT".into(),
        venue: Venue::Binance,
        bids: Vec::new(),
        asks: Vec::new(),
        sequence: Some(10),
        source_range: None,
        source,
        asset_class,
        is_snapshot: true,
        timestamp: at(),
    })
}

fn evidence(scope: &[Instrument], bound: bool) -> HistoricalRuleContext {
    let mut sorted = scope.to_vec();
    sorted.sort_by(|a, b| a.symbol.cmp(&b.symbol));
    HistoricalRuleContext {
        archive: None,
        instrument_scope: bound.then_some(sorted),
        selected_rules: scope.iter().map(|i| (i.symbol.clone(), rules())).collect(),
        max_reference_age_ms: 1000,
        source_id: "independently selected fixture".into(),
        expected_sha256: "a".repeat(64),
        published_at: at() - TimeDelta::seconds(1),
        effective_from: at(),
        effective_until_exclusive: at() + TimeDelta::seconds(10),
    }
}

#[test]
fn mark_context_requires_derivative_product_even_for_same_symbol() {
    let event = mark();
    let empty = HashMap::new();
    for class in [
        AssetClass::Spot,
        AssetClass::Equity,
        AssetClass::Option,
        AssetClass::Perpetual,
        AssetClass::Future,
    ] {
        let scope = [instrument(class)];
        let matches = matches!(class, AssetClass::Perpetual | AssetClass::Future);
        assert_eq!(event.matches_instrument(&scope[0]), matches);
        assert_eq!(
            InstrumentContext::for_event(&event, &scope, &empty).is_some(),
            matches
        );
        let original = InstrumentContext::for_event(&tick(at()), &scope, &empty).unwrap();
        assert_eq!(original.matches(&event), matches);
        assert_eq!(original.for_callback(&event, at()).is_some(), matches);
    }
}

#[test]
fn explicit_source_and_product_conflicts_are_not_legacy_unscoped_evidence() {
    let empty = HashMap::new();
    for class in [AssetClass::Spot, AssetClass::Perpetual] {
        let scope = [instrument(class)];
        let original = InstrumentContext::for_event(&tick(at()), &scope, &empty).unwrap();
        for (product, source, allowed) in [
            (None, None, true),
            (Some(class), None, true),
            (Some(class), Some(DepthSource::BinanceBarterFullBook), true),
            (
                Some(AssetClass::Spot),
                Some(DepthSource::BinanceNativeSpotRange),
                class == AssetClass::Spot,
            ),
            (None, Some(DepthSource::BinanceNativeSpotRange), false),
            (None, Some(DepthSource::BinanceBarterFullBook), false),
            (
                Some(AssetClass::Perpetual),
                Some(DepthSource::BinanceNativeSpotRange),
                false,
            ),
        ] {
            let event = depth(product, source);
            assert_eq!(event.matches_instrument(&scope[0]), allowed);
            assert_eq!(original.matches(&event), allowed);
            assert_eq!(
                InstrumentContext::for_event(&event, &scope, &empty).is_some(),
                allowed
            );
        }
    }
}

#[test]
fn malformed_retained_source_ranges_do_not_qualify_market_context() {
    let scope = [instrument(AssetClass::Spot)];
    let empty = HashMap::new();
    let mut event = depth(
        Some(AssetClass::Spot),
        Some(DepthSource::BinanceNativeSpotRange),
    );
    let MarketEvent::Depth(update) = &mut event else {
        unreachable!()
    };
    update.is_snapshot = false;
    update.source_range = Some(DepthSourceRange {
        first: 9,
        last: 10,
        previous_final: Some(8),
    });
    assert!(InstrumentContext::for_event(&event, &scope, &empty).is_some());
    for range in [
        DepthSourceRange {
            first: 11,
            last: 10,
            previous_final: Some(8),
        },
        DepthSourceRange {
            first: 9,
            last: 11,
            previous_final: Some(8),
        },
        DepthSourceRange {
            first: 9,
            last: 10,
            previous_final: Some(10),
        },
    ] {
        let mut invalid = event.clone();
        let MarketEvent::Depth(update) = &mut invalid else {
            unreachable!()
        };
        update.source_range = Some(range);
        assert!(InstrumentContext::for_event(&invalid, &scope, &empty).is_none());
    }
    let mut invalid = event.clone();
    let MarketEvent::Depth(update) = &mut invalid else {
        unreachable!()
    };
    update.is_snapshot = true;
    assert!(InstrumentContext::for_event(&invalid, &scope, &empty).is_none());
    let MarketEvent::Depth(update) = &mut invalid else {
        unreachable!()
    };
    update.is_snapshot = false;
    update.source = Some(DepthSource::BinanceBarterFullBook);
    assert!(InstrumentContext::for_event(&invalid, &scope, &empty).is_none());
}

#[test]
fn unique_symbol_is_required_even_when_mark_product_can_disambiguate_feed() {
    let empty = HashMap::new();
    let scope = [
        instrument(AssetClass::Spot),
        instrument(AssetClass::Perpetual),
    ];
    assert!(InstrumentContext::for_event(&mark(), &scope, &empty).is_none());
    assert!(
        InstrumentContext::for_event(
            &depth(
                Some(AssetClass::Spot),
                Some(DepthSource::BinanceBarterFullBook)
            ),
            &scope,
            &empty,
        )
        .is_none()
    );
    let mut other_venue = instrument(AssetClass::Perpetual);
    other_venue.venue = Venue::Okx;
    let scope = [scope[0].clone(), other_venue];
    assert!(InstrumentContext::for_event(&tick(at()), &scope, &empty).is_none());
}

#[test]
fn live_and_frozen_fees_refuse_wrong_product_or_malformed_source() {
    let i = instrument(AssetClass::Spot);
    let live = CostObservation::from_live_spot_fee_schedule(
        &i,
        &SpotFeeSchedule {
            symbol: i.symbol.clone(),
            maker_rate: dec!(0.001),
            taker_rate: dec!(0.001),
            discounted_maker_rate: dec!(0.001),
            discounted_taker_rate: dec!(0.001),
            observed_at: at(),
            discount_asset: None,
        },
    )
    .unwrap();
    let frozen = CostObservation::from_frozen_rates(&i, dec!(10), dec!(10)).unwrap();
    for cost in [live, frozen] {
        assert!(cost.matches_at(&tick(at()), &i, at()));
        assert!(cost.matches_at(&depth(None, None), &i, at()));
        assert!(!cost.matches_at(&mark(), &i, at()));
        assert!(!cost.matches_at(&depth(Some(AssetClass::Perpetual), None), &i, at(),));
        assert!(!cost.matches_at(
            &depth(None, Some(DepthSource::BinanceNativeSpotRange)),
            &i,
            at(),
        ));
    }
}

#[test]
fn copied_historical_selection_rechecks_actual_decision_at_nanosecond_boundaries() {
    let scope = [instrument(AssetClass::Spot)];
    let baseline = rules();
    let empty = HashMap::new();
    let event = tick(at());
    for bound in [false, true] {
        let selected = evidence(&scope, bound);
        let attached = InstrumentContext::for_event(&event, &scope, &empty)
            .unwrap()
            .with_simulated_ioc_rules(&baseline)
            .with_historical_ioc_evidence(&selected, at());
        for (now, allowed) in [
            (at() - TimeDelta::nanoseconds(1), false),
            (at(), true),
            (
                selected.effective_until_exclusive - TimeDelta::nanoseconds(1),
                true,
            ),
            (selected.effective_until_exclusive, false),
            (
                selected.effective_until_exclusive + TimeDelta::nanoseconds(1),
                false,
            ),
        ] {
            let read = attached.for_callback(&event, now).unwrap();
            assert_eq!(read.historical_rules(), allowed.then_some(&selected));
            assert_eq!(
                read.rules_source(),
                Some(if allowed {
                    RuleContextSource::SelectedHistoricalSimulatedIoc
                } else {
                    RuleContextSource::SimulatedBoundedSpotIoc
                })
            );
            assert_eq!(read.rules(), Some(&baseline));
        }
    }
}

#[test]
fn changed_observation_does_not_inherit_previously_selected_provenance() {
    let scope = [instrument(AssetClass::Spot)];
    let baseline = rules();
    let empty = HashMap::new();
    let event = tick(at());
    let selected = evidence(&scope, true);
    let attached = InstrumentContext::for_event(&event, &scope, &empty)
        .unwrap()
        .with_simulated_ioc_rules(&baseline)
        .with_historical_ioc_evidence(&selected, at());
    for changed in [
        tick(at() + TimeDelta::nanoseconds(1)),
        trade(at() - TimeDelta::nanoseconds(1)),
        bar(at(), at() + TimeDelta::seconds(1)),
        bar(at() + TimeDelta::seconds(1), at()),
    ] {
        let read = attached
            .for_callback(&changed, at() + TimeDelta::seconds(2))
            .unwrap();
        assert!(read.historical_rules().is_none());
        assert_eq!(
            read.rules_source(),
            Some(RuleContextSource::SimulatedBoundedSpotIoc)
        );
        assert_eq!(read.rules(), Some(&baseline));
    }
    // Rules cover the observation time, not the tick versus trade payload.
    // This does not claim the second observation was retained in the dataset.
    assert_eq!(
        attached
            .for_callback(&trade(at()), at())
            .unwrap()
            .historical_rules(),
        Some(&selected)
    );
    let refused = attached
        .for_callback(&tick(at() + TimeDelta::seconds(1)), at())
        .unwrap();
    assert!(
        refused
            .for_callback(&event, at())
            .unwrap()
            .historical_rules()
            .is_none()
    );
}

#[test]
fn bar_observation_uses_close_and_refuses_reversed_interval_on_readback() {
    let scope = [instrument(AssetClass::Spot)];
    let baseline = rules();
    let empty = HashMap::new();
    let selected = evidence(&scope, false);
    let event = bar(at() - TimeDelta::seconds(1), at());
    let attached = InstrumentContext::for_event(&event, &scope, &empty)
        .unwrap()
        .with_simulated_ioc_rules(&baseline)
        .with_historical_ioc_evidence(&selected, at());
    assert!(
        attached
            .for_callback(&event, at())
            .unwrap()
            .historical_rules()
            .is_some()
    );
    assert!(
        attached
            .for_callback(&bar(at() + TimeDelta::seconds(1), at()), at())
            .unwrap()
            .historical_rules()
            .is_none()
    );
}

#[test]
fn session_supplied_rules_survive_readback_and_retain_precedence() {
    let scope = [instrument(AssetClass::Spot)];
    let supplied = HashMap::from([(scope[0].symbol.clone(), rules())]);
    let modeled = rules();
    let selected = evidence(&scope, true);
    let event = tick(at());
    let attached = InstrumentContext::for_event(&event, &scope, &supplied)
        .unwrap()
        .with_simulated_ioc_rules(&modeled)
        .with_historical_ioc_evidence(&selected, at());
    let read = attached
        .for_callback(
            &tick(at() + TimeDelta::seconds(60)),
            at() + TimeDelta::seconds(60),
        )
        .unwrap();
    assert_eq!(
        read.rules_source(),
        Some(RuleContextSource::SessionSupplied)
    );
    assert_eq!(read.rules(), supplied.get("BTCUSDT"));
    assert!(read.historical_rules().is_none());
}

#[test]
fn final_funding_readback_requires_original_exact_boundary() {
    let scope = [instrument(AssetClass::Perpetual)];
    let boundary = DateTime::from_timestamp(1_800_000_000 / 28800 * 28800, 0).unwrap();
    let event = tick(boundary);
    let empty = HashMap::new();
    let funding = ObservedFundingContext {
        source_id: "synthetic final funding".into(),
        symbol: scope[0].symbol.clone(),
        venue: scope[0].venue,
        quote_currency: "USDT".into(),
        boundary,
        published_at: boundary,
        rate_bps: dec!(10),
        settlement_price: dec!(100),
    };
    let attached = InstrumentContext::for_event(&event, &scope, &empty)
        .unwrap()
        .with_observed_funding(Some(&funding), boundary);
    assert_eq!(
        attached
            .for_callback(&event, boundary)
            .unwrap()
            .observed_funding(),
        Some(&funding)
    );
    for now in [
        boundary - TimeDelta::nanoseconds(1),
        boundary + TimeDelta::nanoseconds(1),
    ] {
        assert!(
            attached
                .for_callback(&event, now)
                .unwrap()
                .observed_funding()
                .is_none()
        );
    }
}

#[test]
fn native_strategy_context_exposes_requalified_market_not_original_snapshot() {
    let scope = [instrument(AssetClass::Spot)];
    let baseline = rules();
    let empty = HashMap::new();
    let selected = evidence(&scope, true);
    let event = tick(at());
    let attached = InstrumentContext::for_event(&event, &scope, &empty)
        .unwrap()
        .with_simulated_ioc_rules(&baseline)
        .with_historical_ioc_evidence(&selected, at());
    let mut context = StrategyContext {
        positions: &HashMap::new(),
        balances: &HashMap::new(),
        open_orders: &HashMap::new(),
        open_parent_orders: &HashMap::new(),
        margin_status: &HashMap::new(),
        now: at(),
        market: Some(attached),
        book: None,
        depth_book: None,
        costs: None,
        capital: None,
        health: None,
    };
    assert_eq!(
        context.market_for_event(&event).unwrap().historical_rules(),
        Some(&selected)
    );
    assert!(context.market_for_event(&mark()).is_none());
    context.now = selected.effective_until_exclusive;
    assert!(
        context
            .market_for_event(&event)
            .unwrap()
            .historical_rules()
            .is_none()
    );
    assert_eq!(
        context.market_for_event(&event).unwrap().rules(),
        Some(&baseline)
    );
    assert_eq!(attached.historical_rules(), Some(&selected));
}
