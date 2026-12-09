use super::*;

#[test]
fn scaled_fee_matches_independent_integer_reference_across_both_roles() {
    let i = instrument();
    for maker in [0i64, 1, 7, 50, 9999] {
        for taker in [0i64, 2, 13, 100, 9999] {
            let c =
                CostObservation::from_frozen_rates(&i, Decimal::from(maker), Decimal::from(taker))
                    .unwrap();
            for amount in [1i64, 7, 123, 500, 1000001] {
                let notional = Decimal::new(amount, 3);
                assert_eq!(
                    c.estimate_fee(notional, FeeRole::Maker),
                    Some(Decimal::new(amount * maker, 7))
                );
                assert_eq!(
                    c.estimate_fee(notional, FeeRole::Taker),
                    Some(Decimal::new(amount * taker, 7))
                );
            }
        }
    }
}

#[test]
fn nonzero_fee_rounding_and_unknown_notional_never_become_known_zero() {
    let i = instrument();
    let c = CostObservation::from_frozen_rates(&i, dec!(5000), dec!(2500)).unwrap();
    let tiny = Decimal::new(1, 28);
    assert_eq!(c.estimate_fee(tiny * dec!(3), FeeRole::Maker), None);
    assert_eq!(c.estimate_fee(tiny * dec!(5), FeeRole::Taker), None);
    assert_eq!(c.estimate_fee(tiny * dec!(2), FeeRole::Maker), Some(tiny));
    assert_eq!(c.estimate_fee(tiny * dec!(4), FeeRole::Taker), Some(tiny));
    let zero = CostObservation::from_frozen_rates(&i, Decimal::ZERO, Decimal::ZERO).unwrap();
    for role in [FeeRole::Maker, FeeRole::Taker] {
        assert_eq!(zero.estimate_fee(tiny, role), Some(Decimal::ZERO));
        assert_eq!(zero.estimate_fee(Decimal::ZERO, role), None);
        assert_eq!(zero.estimate_fee(-tiny, role), None);
    }
}

#[test]
fn exact_final_fee_can_fit_when_intermediate_multiplication_overflows() {
    let i = instrument();
    let c = CostObservation::from_frozen_rates(&i, dec!(1000), dec!(5000)).unwrap();
    assert_eq!(
        c.estimate_fee(Decimal::MAX, FeeRole::Maker),
        Some(dec!(7922816251426433759354395033.5))
    );
    // Half of MAX is not representable: the 96-bit mantissa cannot
    // retain the fractional digit, even though the magnitude is smaller.
    assert_eq!(c.estimate_fee(Decimal::MAX, FeeRole::Taker), None);
    let even = Decimal::MAX - Decimal::ONE;
    assert_eq!(
        c.estimate_fee(even, FeeRole::Taker),
        Some(dec!(39614081257132168796771975167))
    );
}

#[test]
fn live_spot_estimate_uses_exact_undiscounted_role_and_retains_discount_metadata() {
    let i = instrument();
    let at = DateTime::from_timestamp(1_800_000_000, 0).unwrap();
    let c = CostObservation::from_live_spot_fee_schedule(&i, &live_schedule(at)).unwrap();
    assert_eq!(
        c.estimate_fee(dec!(123.45), FeeRole::Maker),
        Some(dec!(0.12345))
    );
    assert_eq!(
        c.estimate_fee(dec!(123.45), FeeRole::Taker),
        Some(dec!(0.14814))
    );
    assert_eq!(c.discounted_maker_fee_bps(), Some(dec!(7.5)));
    assert_eq!(c.discounted_taker_fee_bps(), Some(dec!(9)));
    let tiny = Decimal::new(1, 28);
    assert_eq!(c.estimate_fee(tiny * dec!(1500), FeeRole::Maker), None);
    assert_eq!(
        c.estimate_fee(tiny * dec!(1000), FeeRole::Maker),
        Some(tiny)
    );
    assert_eq!(c.observed_at(), Some(at));
    assert!(c.is_fresh_at(at + CostObservation::LIVE_FEE_MAX_AGE));
    assert!(!c.is_fresh_at(at + CostObservation::LIVE_FEE_MAX_AGE + TimeDelta::nanoseconds(1)));
}

#[test]
fn exact_live_usdm_rates_and_amounts_are_product_scoped() {
    let mut i = instrument();
    i.asset_class = AssetClass::Perpetual;
    let at = DateTime::from_timestamp(1_800_000_000, 0).unwrap();
    let s = FuturesFeeSchedule {
        symbol: i.symbol.clone(),
        maker_rate: dec!(0.0002),
        taker_rate: dec!(0.0005),
        observed_at: at,
    };
    let c = CostObservation::from_live_futures_fee_schedule(&i, &s).unwrap();
    assert_eq!(c.maker_fee_bps(), dec!(2));
    assert_eq!(c.taker_fee_bps(), dec!(5));
    assert_eq!(c.estimate_fee(dec!(2000), FeeRole::Maker), Some(dec!(0.4)));
    assert_eq!(
        c.estimate_fee(dec!(2000), FeeRole::Taker),
        Some(Decimal::ONE)
    );
    assert_eq!(c.discounted_maker_fee_bps(), None);
    assert!(c.matches_instrument(&i));
    i.asset_class = AssetClass::Spot;
    assert!(!c.matches_instrument(&i));
    assert!(CostObservation::from_live_futures_fee_schedule(&i, &s).is_none());
}
