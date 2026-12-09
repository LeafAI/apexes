use super::*;
use crate::{FeeRole, ModeledDepthCostContext};

fn custom(bid: Decimal, ask: Decimal, quantity: Decimal) -> BookObservation {
    BookObservation {
        best_bid: Some(PriceLevel {
            price: bid,
            quantity,
        }),
        best_ask: Some(PriceLevel {
            price: ask,
            quantity,
        }),
        ..book()
    }
}

#[test]
fn one_fill_and_one_level_depth_estimate_agree_for_both_sides_and_fee_rates() {
    let i = instrument();
    let e = event();
    for fee in [dec!(0), dec!(1), dec!(7.5), dec!(10), dec!(9999)] {
        let b = custom(dec!(99.99), dec!(100.03), dec!(2));
        let c = CostObservation::from_frozen_rates(&i, dec!(1), fee).unwrap();
        let depth = ModeledDepthCostContext::new(
            &i,
            b.clone(),
            c.clone(),
            vec![b.best_bid.unwrap()],
            vec![b.best_ask.unwrap()],
            &e,
        )
        .unwrap();
        let one = modeled(b.clone(), fee);
        for side in [Side::Buy, Side::Sell] {
            for q in [dec!(0.001), dec!(0.125), dec!(1), dec!(2)] {
                let single = one.estimate(side, q).unwrap();
                let multi = depth.estimate(side, q).unwrap();
                assert_eq!(multi.levels_used, 1);
                assert_eq!(single.quantity, multi.quantity);
                assert_eq!(
                    single.fill_price,
                    match side {
                        Side::Buy => b.best_ask.unwrap().price,
                        Side::Sell => b.best_bid.unwrap().price,
                    }
                );
                assert_eq!(single.quote_notional, multi.quote_notional);
                assert_eq!(single.midpoint_crossing_cost, multi.midpoint_crossing_cost);
                assert_eq!(single.taker_fee, multi.taker_fee);
                assert_eq!(single.combined_cost, multi.combined_cost);
                assert_eq!(
                    c.estimate_fee(single.quote_notional, FeeRole::Taker),
                    Some(single.taker_fee)
                );
                assert_eq!(
                    b.estimate_top_of_book_crossing_cost(side, q),
                    Some(single.midpoint_crossing_cost)
                );
            }
            assert!(one.estimate(side, dec!(2.0001)).is_none());
            assert!(depth.estimate(side, dec!(2.0001)).is_none());
        }
    }
}

#[test]
fn nonzero_rounded_fee_is_unavailable_even_with_exact_walk() {
    let tiny = Decimal::new(1, 28);
    let b = custom(dec!(1), dec!(3), Decimal::ONE);
    let one = modeled(b.clone(), dec!(5000));
    for side in [Side::Buy, Side::Sell] {
        assert_eq!(b.estimate_top_of_book_crossing_cost(side, tiny), Some(tiny));
        assert!(one.estimate(side, tiny).is_none());
        let exact = one.estimate(side, tiny * dec!(2)).unwrap();
        assert_eq!(exact.midpoint_crossing_cost, tiny * dec!(2));
        assert_eq!(
            exact.taker_fee,
            if side == Side::Buy {
                tiny * dec!(3)
            } else {
                tiny
            }
        );
        assert_eq!(
            exact.combined_cost,
            if side == Side::Buy {
                tiny * dec!(5)
            } else {
                tiny * dec!(3)
            }
        );
    }
    let zero = modeled(b, Decimal::ZERO);
    assert_eq!(zero.estimate(Side::Buy, tiny).unwrap().combined_cost, tiny);
}

#[test]
fn one_fill_refuses_rounded_quote_notional_even_with_exact_half_spread() {
    let b = custom(dec!(0.5), dec!(2.5), Decimal::ONE);
    let one = modeled(b, Decimal::ZERO);
    let tiny = Decimal::new(1, 28);
    for side in [Side::Buy, Side::Sell] {
        assert!(one.estimate(side, tiny).is_none());
        let qualified = one.estimate(side, tiny * dec!(2)).unwrap();
        assert_eq!(qualified.midpoint_crossing_cost, tiny * dec!(2));
        assert_eq!(
            qualified.quote_notional,
            if side == Side::Buy {
                tiny * dec!(5)
            } else {
                tiny
            }
        );
    }
}

#[test]
fn combined_quote_cost_rejects_nonzero_digit_loss_not_merely_zeroed_component() {
    let b = custom(dec!(1), dec!(3), Decimal::ONE);
    // crossing = 1, fee = 3e-28, total fits; a wider spread creates
    // a positive fee smaller than the exact available mantissa scale.
    let tiny = Decimal::new(1, 28);
    let one = modeled(b, dec!(0.000000000000000000000001));
    let result = one.estimate(Side::Buy, Decimal::ONE).unwrap();
    assert_eq!(result.taker_fee, tiny * dec!(3));
    assert_eq!(result.combined_cost, dec!(1.0000000000000000000000000003));
    let b = custom(dec!(5), dec!(25), Decimal::ONE);
    let one = modeled(b, dec!(0.000000000000000000000001));
    assert!(one.estimate(Side::Buy, Decimal::ONE).is_none());
    assert!(one.estimate(Side::Sell, Decimal::ONE).is_none());
}
