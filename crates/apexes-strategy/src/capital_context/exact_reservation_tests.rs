use super::*;
use rust_decimal_macros::dec;

#[test]
fn exact_reservations_reject_lost_low_order_digits() {
    let tiny = Decimal::new(1, 28);
    assert!(CapitalObservation::from_reservations(dec!(100), [dec!(10), tiny]).is_none());
    assert!(CapitalObservation::from_reservations(Decimal::MAX, [Decimal::MAX, tiny]).is_none());
    assert!(
        CapitalObservation::from_reservations(Decimal::MAX, [Decimal::MAX, Decimal::ONE]).is_none()
    );
    assert!(CapitalObservation::from_reservations(dec!(10), [dec!(10), dec!(-1)]).is_none());
    assert!(CapitalObservation::from_reservations(dec!(-1), []).is_none());
}

#[test]
fn final_normalization_recovers_representable_sum_after_unrepresentable_partial() {
    let first = dec!(7922816251426433759354395033.5);
    let a = dec!(0.1);
    let b = dec!(0.4);
    let expected = dec!(7922816251426433759354395034);
    assert!(CapitalObservation::from_reservations(Decimal::ZERO, [first, a]).is_none());
    for order in [
        [first, a, b],
        [first, b, a],
        [a, first, b],
        [a, b, first],
        [b, first, a],
        [b, a, first],
    ] {
        let result = CapitalObservation::from_reservations(expected, order).unwrap();
        assert_eq!(result.reserved, expected);
        assert_eq!(result.unreserved, Decimal::ZERO);
        assert_eq!(result.reservation_shortfall(), Some(Decimal::ZERO));
    }
}

#[test]
fn independent_integer_oracle_for_fractional_holds_and_deficit() {
    for x in [0, 1, 7, 99, 1001] {
        for y in [0, 3, 19, 254] {
            for z in [0, 2, 88, 999] {
                for balance in [0, 1, 123, 10000] {
                    // All integer oracle amounts are thousandths of one asset.
                    let expected = x + y + z;
                    let row = CapitalObservation::from_reservations(
                        Decimal::new(balance, 3),
                        [Decimal::new(x, 3), Decimal::new(y, 3), Decimal::new(z, 3)],
                    )
                    .unwrap();
                    assert_eq!(row.reserved, Decimal::new(expected, 3));
                    assert_eq!(row.unreserved, Decimal::new((balance - expected).max(0), 3));
                    assert_eq!(
                        row.reservation_shortfall(),
                        Some(Decimal::new((expected - balance).max(0), 3))
                    );
                }
            }
        }
    }
}

#[test]
fn empty_zero_and_coverage_shortfall_are_not_unknown() {
    let empty = CapitalObservation::from_reservations(dec!(5), []).unwrap();
    assert_eq!(empty.reserved, Decimal::ZERO);
    assert_eq!(empty.unreserved, dec!(5));
    let zero = CapitalObservation::from_reservations(Decimal::ZERO, [Decimal::ZERO, Decimal::ZERO])
        .unwrap();
    assert_eq!(zero.reservation_shortfall(), Some(Decimal::ZERO));
    let deficit = CapitalObservation::from_reservations(dec!(1), [dec!(0.4), dec!(0.8)]).unwrap();
    assert_eq!(deficit.reserved, dec!(1.2));
    assert_eq!(deficit.unreserved, Decimal::ZERO);
    assert_eq!(deficit.reservation_shortfall(), Some(dec!(0.2)));
}

#[test]
fn exact_finite_accumulator_is_bounded_and_refuses_overflow() {
    assert!(
        CapitalObservation::from_reservations(
            Decimal::ZERO,
            std::iter::repeat_n(Decimal::MAX, 100)
        )
        .is_none()
    );
    let row =
        CapitalObservation::from_reservations(dec!(10000), std::iter::repeat_n(dec!(0.001), 10000))
            .unwrap();
    assert_eq!(row.reserved, dec!(10));
    assert_eq!(row.unreserved, dec!(9990));
    // A bounded alignment refusal is not an available zero.
    assert!(
        CapitalObservation::from_reservations(Decimal::MAX, [Decimal::MAX, Decimal::new(1, 28)])
            .is_none()
    );
}
