use super::*;
use rust_decimal_macros::dec;

fn at() -> DateTime<Utc> {
    DateTime::from_timestamp(1_800_000_000, 0).unwrap()
}

fn level(price: Decimal, quantity: Decimal) -> PriceLevel {
    PriceLevel { price, quantity }
}

fn book() -> DepthBookObservation {
    DepthBookObservation {
        asset_class: Some(AssetClass::Spot),
        symbol: "BTCUSDT".into(),
        venue: Venue::Binance,
        observed_at: at(),
        decision_at: at(),
        max_age_ms: LIVE_DEPTH_MAX_AGE_MS,
        sequence: 12,
        integrity: DepthBookIntegrity::VerifiedRanges,
        source: DepthBookSource::BinanceNativeRangeL2,
        bids: vec![level(dec!(99), dec!(2)), level(dec!(98), dec!(3))],
        asks: vec![level(dec!(101), dec!(2)), level(dec!(102), dec!(3))],
    }
}

#[test]
fn shared_walk_uses_quote_crossing_ratio_not_rounded_vwap() {
    let book = book();
    for (side, notional, crossing) in [
        (Side::Buy, dec!(304), dec!(4)),
        (Side::Sell, dec!(296), dec!(4)),
    ] {
        let walk = book.walk_inputs(side, dec!(3)).unwrap();
        assert_eq!(walk.quote_notional, notional);
        assert_eq!(walk.midpoint, dec!(100));
        assert_eq!(walk.midpoint_crossing_cost, crossing);
        assert_eq!(walk.vwap, notional / dec!(3));
        let expected = (crossing / dec!(300)) * dec!(10000);
        assert_eq!(walk.slippage_bps, expected);
        assert_eq!(
            book.estimate_walk_slippage_bps(side, dec!(3)),
            Some(expected)
        );
        assert_eq!(
            book.estimate_walk_quote_notional(side, dec!(3)),
            Some(notional)
        );
    }
}

#[test]
fn fractional_partial_levels_and_exact_capacity_on_both_sides() {
    let book = book();
    for (side, notional, full) in [
        (Side::Buy, dec!(253), dec!(508)),
        (Side::Sell, dec!(247), dec!(492)),
    ] {
        assert_eq!(
            book.estimate_walk_quote_notional(side, dec!(2.5)),
            Some(notional)
        );
        assert_eq!(book.estimate_walk_quote_notional(side, dec!(5)), Some(full));
        for invalid in [dec!(0), dec!(-1), dec!(5.0000000000000000000000000001)] {
            assert!(book.estimate_walk_quote_notional(side, invalid).is_none());
            assert!(book.estimate_walk_slippage_bps(side, invalid).is_none());
        }
    }
}

#[test]
fn nonzero_rounded_level_product_is_not_a_qualified_notional() {
    let mut book = book();
    let tiny = dec!(0.0000000000000000000000000001);
    book.bids = vec![level(dec!(1.5), dec!(1))];
    book.asks = vec![level(dec!(2.5), dec!(1))];
    for side in [Side::Buy, Side::Sell] {
        assert!(book.walk_inputs(side, tiny).is_none());
        assert!(book.estimate_walk_quote_notional(side, tiny).is_none());
        assert!(book.estimate_walk_slippage_bps(side, tiny).is_none());
    }
    assert!(book.walk_inputs(Side::Buy, tiny * dec!(2)).is_some());
}

#[test]
fn partially_lost_level_notional_and_quantity_are_refused() {
    let mut book = book();
    let tiny = dec!(0.0000000000000000000000000001);
    book.bids = vec![level(dec!(1), dec!(1))];
    book.asks = vec![level(dec!(2), dec!(1)), level(dec!(3), tiny)];
    assert!(book.walk_inputs(Side::Buy, dec!(1)).is_some());
    // All amounts and the requested sum are individually representable,
    // but the sum of quote amounts exceeds the decimal mantissa.
    book.bids = vec![level(dec!(9), dec!(1))];
    book.asks = vec![level(dec!(10), dec!(1)), level(dec!(11), tiny)];
    assert!(book.walk_inputs(Side::Buy, dec!(1) + tiny).is_none());
    book.bids = vec![level(dec!(2), tiny)];
    book.asks = vec![level(dec!(4), tiny), level(dec!(5), Decimal::MAX)];
    assert!(book.walk_inputs(Side::Buy, Decimal::MAX).is_none());
}

#[test]
fn midpoint_must_be_exact_even_when_rounded_price_would_remain_inside_spread() {
    let mut book = book();
    book.bids = vec![level(dec!(0.0000000000000000000000000001), dec!(10))];
    book.asks = vec![level(dec!(0.0000000000000000000000000004), dec!(10))];
    assert!(book.is_fresh_and_valid());
    assert!(book.walk_inputs(Side::Buy, dec!(2)).is_none());
    assert!(book.walk_inputs(Side::Sell, dec!(2)).is_none());
}

#[test]
fn midpoint_can_avoid_overflowing_sum_when_exact_average_fits() {
    let mut book = book();
    book.bids = vec![level(Decimal::MAX - dec!(2), dec!(1))];
    book.asks = vec![level(Decimal::MAX, dec!(1))];
    for side in [Side::Buy, Side::Sell] {
        let walk = book.walk_inputs(side, dec!(1));
        // Ratio may be below decimal resolution; never invent a positive
        // slippage value from a rounded midpoint.
        assert!(walk.is_none() || walk.unwrap().midpoint == Decimal::MAX - dec!(1));
    }
}

#[test]
fn source_and_product_contract_applies_to_detached_books_and_estimators() {
    for (source, integrity) in [
        (
            DepthBookSource::BinanceNativeRangeL2,
            DepthBookIntegrity::VerifiedRanges,
        ),
        (
            DepthBookSource::BinanceNativeRangeL2,
            DepthBookIntegrity::SnapshotOnly,
        ),
        (
            DepthBookSource::BinanceBarterSynchronizedL2,
            DepthBookIntegrity::Contiguous,
        ),
        (
            DepthBookSource::BinanceBarterSynchronizedL2,
            DepthBookIntegrity::SnapshotOnly,
        ),
    ] {
        for asset in [
            None,
            Some(AssetClass::Spot),
            Some(AssetClass::Perpetual),
            Some(AssetClass::Future),
        ] {
            let mut book = book();
            book.source = source;
            book.integrity = integrity;
            book.asset_class = asset;
            let accepted = match asset {
                None | Some(AssetClass::Spot) => true,
                Some(AssetClass::Perpetual) => {
                    source == DepthBookSource::BinanceBarterSynchronizedL2
                }
                _ => false,
            };
            assert_eq!(book.is_fresh_and_valid(), accepted);
            assert_eq!(book.best_bid().is_some(), accepted);
            assert_eq!(book.best_ask().is_some(), accepted);
            assert_eq!(
                book.estimate_walk_slippage_bps(Side::Buy, dec!(1))
                    .is_some(),
                accepted
            );
            assert_eq!(
                book.estimate_walk_quote_notional(Side::Sell, dec!(1))
                    .is_some(),
                accepted
            );
        }
    }
}

#[test]
fn bounded_book_walk_consumes_every_level_and_refuses_one_more_unit() {
    let mut book = book();
    book.asks = (0..LIVE_DEPTH_MAX_LEVELS)
        .map(|index| level(dec!(101) + Decimal::from(index), dec!(1)))
        .collect();
    book.bids = vec![level(dec!(99), dec!(1000))];
    assert_eq!(
        book.estimate_walk_quote_notional(Side::Buy, dec!(1000)),
        Some(dec!(600500))
    );
    assert!(
        book.estimate_walk_quote_notional(Side::Buy, dec!(1001))
            .is_none()
    );
    book.asks.push(level(dec!(1101), dec!(1)));
    assert!(!book.is_fresh_and_valid());
    assert!(
        book.estimate_walk_quote_notional(Side::Buy, dec!(1))
            .is_none()
    );
}

#[test]
fn no_estimate_from_wrong_integrity_stale_future_or_crossed_book() {
    let original = book();
    for invalid in [
        DepthBookObservation {
            integrity: DepthBookIntegrity::Contiguous,
            ..original.clone()
        },
        DepthBookObservation {
            decision_at: at() + TimeDelta::milliseconds(1000) + TimeDelta::nanoseconds(1),
            ..original.clone()
        },
        DepthBookObservation {
            observed_at: at() + TimeDelta::nanoseconds(1),
            ..original.clone()
        },
        DepthBookObservation {
            asks: vec![level(dec!(98), dec!(1))],
            ..original.clone()
        },
        DepthBookObservation {
            asks: vec![level(dec!(101), dec!(1)), level(dec!(101), dec!(1))],
            ..original.clone()
        },
        DepthBookObservation {
            sequence: 0,
            ..original.clone()
        },
    ] {
        assert!(invalid.walk_inputs(Side::Buy, dec!(1)).is_none());
        assert!(invalid.walk_inputs(Side::Sell, dec!(1)).is_none());
    }
}
