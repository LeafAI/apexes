use super::*;
use crate::{DepthBookIntegrity, DepthBookObservation, DepthBookSource};
use apexes_core::AssetClass;

fn prices(bid: Decimal, ask: Decimal, bid_qty: Decimal, ask_qty: Decimal) -> BookObservation {
    BookObservation {
        best_bid: Some(PriceLevel {
            price: bid,
            quantity: bid_qty,
        }),
        best_ask: Some(PriceLevel {
            price: ask,
            quantity: ask_qty,
        }),
        ..book()
    }
}

#[test]
fn exact_single_level_amounts_match_independent_integer_oracle() {
    for midpoint in [10i64, 100, 10000] {
        for half in [1i64, 2, 5] {
            let b = prices(
                Decimal::from(midpoint - half),
                Decimal::from(midpoint + half),
                dec!(3),
                dec!(4),
            );
            assert_eq!(b.spread(), Some(Decimal::from(half * 2)));
            for side in [Side::Buy, Side::Sell] {
                for units in 1..=12i64 {
                    let quantity = Decimal::new(units * 25, 2);
                    let expected = Decimal::new(half * units * 25, 2);
                    let w = b.walk_top(side, quantity).unwrap();
                    assert_eq!(w.midpoint, Decimal::from(midpoint));
                    assert_eq!(w.levels_used, 1);
                    assert_eq!(w.midpoint_crossing_cost, expected);
                    assert_eq!(
                        b.estimate_top_of_book_crossing_cost(side, quantity),
                        Some(expected)
                    );
                    assert_eq!(
                        b.estimate_top_of_book_slippage_bps(side, quantity),
                        Some(Decimal::from(half) / Decimal::from(midpoint) * dec!(10000))
                    );
                }
            }
        }
    }
}

#[test]
fn single_level_and_live_depth_ratio_agree_at_fractional_quantities() {
    let b = prices(dec!(99.99), dec!(100.03), dec!(0.75), dec!(0.5));
    let live = DepthBookObservation {
        symbol: b.symbol.clone(),
        venue: b.venue,
        asset_class: Some(AssetClass::Spot),
        observed_at: b.observed_at,
        decision_at: b.decision_at,
        max_age_ms: crate::depth_book_context::LIVE_DEPTH_MAX_AGE_MS,
        sequence: 10,
        integrity: DepthBookIntegrity::VerifiedRanges,
        source: DepthBookSource::BinanceNativeRangeL2,
        bids: vec![b.best_bid.unwrap()],
        asks: vec![b.best_ask.unwrap()],
    };
    for side in [Side::Buy, Side::Sell] {
        for q in [dec!(0.001), dec!(0.125), dec!(0.25), dec!(0.5)] {
            let walk = live.walk_inputs(side, q).unwrap();
            assert_eq!(
                b.estimate_top_of_book_crossing_cost(side, q),
                Some(walk.midpoint_crossing_cost)
            );
            assert_eq!(
                b.estimate_top_of_book_slippage_bps(side, q),
                Some(walk.slippage_bps)
            );
        }
    }
    assert_eq!(
        b.estimate_top_of_book_crossing_cost(Side::Buy, dec!(0.5001)),
        None
    );
    assert!(
        b.estimate_top_of_book_crossing_cost(Side::Sell, dec!(0.5001))
            .is_some()
    );
}

#[test]
fn no_rounded_nonzero_quote_amount_or_midpoint_is_reported() {
    let tiny = Decimal::new(1, 28);
    // A nonzero rounded midpoint would otherwise look valid.
    let b = prices(tiny, tiny * dec!(4), Decimal::ONE, Decimal::ONE);
    assert_eq!(b.spread(), Some(tiny * dec!(3)));
    for side in [Side::Buy, Side::Sell] {
        assert!(
            b.estimate_top_of_book_crossing_cost(side, Decimal::ONE)
                .is_none()
        );
        assert!(
            b.estimate_top_of_book_slippage_bps(side, Decimal::ONE)
                .is_none()
        );
    }
    // Exact individual products but an unrepresentable midpoint notional.
    let b = prices(dec!(1), dec!(2), Decimal::ONE, Decimal::ONE);
    for side in [Side::Buy, Side::Sell] {
        assert!(b.estimate_top_of_book_crossing_cost(side, tiny).is_none());
        assert!(b.estimate_top_of_book_slippage_bps(side, tiny).is_none());
        assert_eq!(
            b.estimate_top_of_book_crossing_cost(side, tiny * dec!(2)),
            Some(tiny)
        );
    }
    let b = prices(dec!(0.5), dec!(1.5), Decimal::ONE, Decimal::ONE);
    for side in [Side::Buy, Side::Sell] {
        assert!(b.estimate_top_of_book_crossing_cost(side, tiny).is_none());
    }
}

#[test]
fn exact_spread_requires_every_digit_and_extreme_notional_is_bounded() {
    let tiny = Decimal::new(1, 28);
    let b = prices(tiny, dec!(10), Decimal::ONE, Decimal::ONE);
    assert!(b.is_fresh_and_valid());
    assert!(b.spread().is_none());
    assert!(
        b.estimate_top_of_book_crossing_cost(Side::Buy, Decimal::ONE)
            .is_none()
    );
    let b = prices(dec!(1), Decimal::MAX, Decimal::MAX, Decimal::MAX);
    assert_eq!(b.spread(), Some(Decimal::MAX - Decimal::ONE));
    assert!(
        b.estimate_top_of_book_crossing_cost(Side::Buy, Decimal::MAX)
            .is_none()
    );
}

#[test]
fn exact_top_of_book_never_accepts_invalid_or_stale_detached_inputs() {
    let original = book();
    for invalid in [
        BookObservation {
            best_bid: None,
            ..original.clone()
        },
        BookObservation {
            best_ask: None,
            ..original.clone()
        },
        BookObservation {
            observed_at: original.decision_at - TimeDelta::milliseconds(101),
            ..original.clone()
        },
        BookObservation {
            observed_at: original.decision_at + TimeDelta::nanoseconds(1),
            ..original.clone()
        },
        BookObservation {
            sequence: None,
            ..original.clone()
        },
        BookObservation {
            best_ask: original.best_bid,
            ..original.clone()
        },
    ] {
        for side in [Side::Buy, Side::Sell] {
            assert!(
                invalid
                    .estimate_top_of_book_crossing_cost(side, Decimal::ONE)
                    .is_none()
            );
            assert!(
                invalid
                    .estimate_top_of_book_slippage_bps(side, Decimal::ONE)
                    .is_none()
            );
        }
    }
    let b = prices(dec!(99), dec!(101), dec!(2), dec!(3));
    for side in [Side::Buy, Side::Sell] {
        assert!(
            b.estimate_top_of_book_crossing_cost(side, Decimal::ZERO)
                .is_none()
        );
        assert!(
            b.estimate_top_of_book_slippage_bps(side, dec!(-1))
                .is_none()
        );
    }
}
