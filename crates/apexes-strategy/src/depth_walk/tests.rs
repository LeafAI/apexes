use super::*;
use rust_decimal_macros::dec;

fn level(price: Decimal, quantity: Decimal) -> PriceLevel {
    PriceLevel { price, quantity }
}

#[test]
fn exact_walk_and_fee_match_integer_reference_for_many_books() {
    // Independent integer oracle: prices, quantities and fee rates are
    // integral, midpoint chosen integral, fee represented in 1e-4 units.
    for base in [10i64, 100, 10000] {
        for spread in [1i64, 2, 3] {
            let bids = [
                level(Decimal::from(base - spread), dec!(2)),
                level(Decimal::from(base - spread - 1), dec!(3)),
                level(Decimal::from(base - spread - 2), dec!(4)),
            ];
            let asks = [
                level(Decimal::from(base + spread), dec!(2)),
                level(Decimal::from(base + spread + 1), dec!(3)),
                level(Decimal::from(base + spread + 2), dec!(4)),
            ];
            for q in 1..=9i64 {
                let first = q.min(2);
                let second = (q - first).min(3);
                let third = q - first - second;
                let used = if third > 0 {
                    3
                } else if second > 0 {
                    2
                } else {
                    1
                };
                for side in [Side::Buy, Side::Sell] {
                    let sign = if side == Side::Buy { 1 } else { -1 };
                    let expected = first * (base + sign * spread)
                        + second * (base + sign * (spread + 1))
                        + third * (base + sign * (spread + 2));
                    let crossing = (expected - base * q).abs();
                    let estimate = walk(&bids, &asks, side, Decimal::from(q)).unwrap();
                    assert_eq!(estimate.levels_used, used);
                    assert_eq!(estimate.quote_notional, Decimal::from(expected));
                    assert_eq!(estimate.midpoint, Decimal::from(base));
                    assert_eq!(estimate.midpoint_crossing_cost, Decimal::from(crossing));
                    assert_eq!(estimate.vwap, Decimal::from(expected) / Decimal::from(q));
                    for rate in [0, 1, 7, 100, 10000] {
                        let (fee, total) = estimate.with_taker_fee(Decimal::from(rate)).unwrap();
                        assert_eq!(fee, Decimal::new(expected * rate, 4));
                        assert_eq!(total, Decimal::new(crossing * 10000 + expected * rate, 4));
                    }
                }
            }
        }
    }
}

#[test]
fn partial_last_level_is_exact_and_excess_never_extrapolates() {
    let bids = [level(dec!(9), dec!(0.125)), level(dec!(8), dec!(0.25))];
    let asks = [level(dec!(11), dec!(0.125)), level(dec!(12), dec!(0.25))];
    let buy = walk(&bids, &asks, Side::Buy, dec!(0.25)).unwrap();
    let sell = walk(&bids, &asks, Side::Sell, dec!(0.25)).unwrap();
    assert_eq!(buy.quote_notional, dec!(2.875));
    assert_eq!(sell.quote_notional, dec!(2.125));
    assert_eq!(buy.midpoint_crossing_cost, dec!(0.375));
    assert_eq!(sell.midpoint_crossing_cost, dec!(0.375));
    for side in [Side::Buy, Side::Sell] {
        assert_eq!(
            walk(&bids, &asks, side, dec!(0.375)).unwrap().levels_used,
            2
        );
        for bad in [
            Decimal::ZERO,
            dec!(-1),
            dec!(0.3750000000000000000000000001),
        ] {
            assert!(walk(&bids, &asks, side, bad).is_none());
        }
    }
}

#[test]
fn nonzero_rounding_in_level_product_and_midpoint_is_refused() {
    let tiny = Decimal::new(1, 28);
    let bids = [level(dec!(0.5), dec!(1))];
    let asks = [level(dec!(1.5), dec!(1))];
    assert!(walk(&bids, &asks, Side::Buy, tiny).is_none());
    assert!(walk(&bids, &asks, Side::Sell, tiny).is_none());
    let bids = [level(tiny, dec!(1))];
    let asks = [level(tiny * dec!(4), dec!(1))];
    for side in [Side::Buy, Side::Sell] {
        assert!(walk(&bids, &asks, side, Decimal::ONE).is_none());
    }
    let asks = [level(tiny * dec!(3), dec!(1))];
    let buy = walk(&bids, &asks, Side::Buy, Decimal::ONE).unwrap();
    assert_eq!(buy.midpoint, tiny * dec!(2));
    assert_eq!(buy.midpoint_crossing_cost, tiny);
}

#[test]
fn midpoint_notional_cannot_round_even_when_level_product_is_exact() {
    let bids = [level(dec!(1), dec!(1))];
    let asks = [level(dec!(2), dec!(1))];
    let tiny = Decimal::new(1, 28);
    for side in [Side::Buy, Side::Sell] {
        assert!(walk(&bids, &asks, side, tiny).is_none());
        let estimate = walk(&bids, &asks, side, tiny * dec!(2)).unwrap();
        assert_eq!(estimate.midpoint_crossing_cost, tiny);
    }
}

#[test]
fn exact_sum_and_remaining_quantity_do_not_erase_low_order_digits() {
    let tiny = Decimal::new(1, 28);
    let bids = [level(dec!(1), tiny), level(dec!(0.5), Decimal::MAX)];
    let asks = [level(dec!(3), tiny), level(dec!(4), Decimal::MAX)];
    for side in [Side::Buy, Side::Sell] {
        assert!(walk(&bids, &asks, side, dec!(10)).is_none());
    }
    let bids = [level(dec!(1), dec!(1)), level(dec!(0.5), dec!(1))];
    let asks = [level(dec!(3), dec!(1)), level(dec!(4), dec!(1))];
    let quantity = dec!(1.0000000000000000000000000001);
    assert_eq!(
        walk(&bids, &asks, Side::Buy, quantity)
            .unwrap()
            .quote_notional,
        dec!(3.0000000000000000000000000004)
    );
    let bids = [level(dec!(5), dec!(1)), level(dec!(4), dec!(1))];
    let asks = [level(dec!(9), dec!(1)), level(dec!(11), dec!(1))];
    // The individual products and midpoint notional fit, but their
    // exact sum exceeds the 96-bit decimal mantissa at scale 28.
    assert!(walk(&bids, &asks, Side::Buy, quantity).is_none());
}

#[test]
fn fee_precision_and_total_overflow_are_independent_of_walk_validity() {
    let tiny = Decimal::new(1, 28);
    let estimate = Walk {
        levels_used: 1,
        quote_notional: tiny * dec!(3),
        vwap: dec!(3),
        midpoint: dec!(2),
        midpoint_crossing_cost: tiny,
        slippage_bps: dec!(5000),
    };
    assert_eq!(
        estimate.with_taker_fee(dec!(0)),
        Some((Decimal::ZERO, tiny))
    );
    assert_eq!(estimate.with_taker_fee(dec!(5000)), None);
    assert_eq!(estimate.with_taker_fee(dec!(-1)), None);
    assert_eq!(
        estimate.with_taker_fee(dec!(10000)),
        Some((tiny * dec!(3), tiny * dec!(4)))
    );
    let large = Walk {
        quote_notional: Decimal::MAX,
        midpoint_crossing_cost: Decimal::ONE,
        ..estimate
    };
    assert_eq!(large.with_taker_fee(dec!(10000)), None);
    let large = Walk {
        midpoint_crossing_cost: Decimal::ZERO,
        ..large
    };
    assert_eq!(
        large.with_taker_fee(dec!(10000)),
        Some((Decimal::MAX, Decimal::MAX))
    );
    let large = Walk {
        quote_notional: tiny,
        midpoint_crossing_cost: Decimal::MAX,
        ..estimate
    };
    assert_eq!(large.with_taker_fee(dec!(10000)), None);
}

#[test]
fn exactly_one_thousand_levels_are_consumed_without_mutation() {
    let bids: Vec<_> = (1..=1000)
        .rev()
        .map(|p| level(Decimal::from(p), Decimal::ONE))
        .collect();
    let asks: Vec<_> = (1002..=2001)
        .map(|p| level(Decimal::from(p), Decimal::ONE))
        .collect();
    for side in [Side::Buy, Side::Sell] {
        let first = walk(&bids, &asks, side, dec!(1000)).unwrap();
        assert_eq!(first.levels_used, 1000);
        assert_eq!(
            first.quote_notional,
            if side == Side::Buy {
                dec!(1501500)
            } else {
                dec!(500500)
            }
        );
        assert_eq!(first.midpoint_crossing_cost, dec!(500500));
        assert_eq!(
            walk(&bids, &asks, side, dec!(1000)).unwrap().quote_notional,
            first.quote_notional
        );
        assert!(walk(&bids, &asks, side, dec!(1000.0001)).is_none());
    }
}
