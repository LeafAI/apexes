//! Exact hypothetical funding amounts. Settlement and admission logic
//! are intentionally not changed by these read-only estimates.
use crate::depth_arithmetic as exact;
use rust_decimal::Decimal;

/// Signed multiplication with a decimal power-of-ten denominator.
/// Work on magnitudes because the underlying exact amount operations
/// are nonnegative; restore the economic sign only after validation.
pub(crate) fn signed_mul_scaled(
    left: Decimal,
    right: Decimal,
    denominator_scale: u32,
) -> Option<Decimal> {
    let magnitude = exact::mul_scaled(left.abs(), right.abs(), denominator_scale)?;
    Some(
        if !magnitude.is_zero() && left.is_sign_negative() != right.is_sign_negative() {
            -magnitude
        } else {
            magnitude
        },
    )
}

pub(crate) fn payment(
    quantity: Decimal,
    price: Decimal,
    rate: Decimal,
    denominator_scale: u32,
) -> Option<Decimal> {
    if quantity.is_zero() || price <= Decimal::ZERO {
        return None;
    }
    let notional = signed_mul_scaled(quantity, price, 0)?;
    if notional.is_zero() {
        return None;
    }
    signed_mul_scaled(notional, rate, denominator_scale)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    #[test]
    fn funding_sign_matrix_matches_long_short_and_positive_negative_rate() {
        for (qty, rate, expected) in [
            (dec!(2), dec!(0.001), dec!(2)),
            (dec!(-2), dec!(0.001), dec!(-2)),
            (dec!(2), dec!(-0.001), dec!(-2)),
            (dec!(-2), dec!(-0.001), dec!(2)),
            (dec!(2), dec!(0), dec!(0)),
            (dec!(-2), dec!(0), dec!(0)),
        ] {
            assert_eq!(payment(qty, dec!(1000), rate, 0), Some(expected));
            assert_eq!(
                payment(qty, dec!(1000), rate * dec!(10000), 4),
                Some(expected)
            );
        }
    }

    #[test]
    fn exact_intermediate_and_final_amount_are_required_even_if_rounding_is_nonzero() {
        let tiny = Decimal::new(1, 28);
        for sign in [dec!(1), dec!(-1)] {
            let qty = sign * tiny;
            assert_eq!(payment(qty, dec!(1.5), dec!(1), 0), None);
            assert_eq!(payment(qty, dec!(1.5), dec!(0), 0), None);
            assert_eq!(payment(qty, dec!(3), dec!(0.5), 0), None);
            assert_eq!(payment(qty, dec!(3), dec!(5000), 4), None);
            assert_eq!(payment(qty, dec!(2), dec!(0.5), 0), Some(qty));
            assert_eq!(payment(qty, dec!(2), dec!(5000), 4), Some(qty));
        }
    }

    #[test]
    fn funding_scale_cancellation_does_not_overflow_valid_final_rate_amount() {
        for qty in [Decimal::MAX, Decimal::MIN] {
            assert_eq!(payment(qty, Decimal::ONE, dec!(10000), 4), Some(qty));
            assert_eq!(payment(qty, Decimal::ONE, dec!(-10000), 4), Some(-qty));
            assert_eq!(payment(qty, dec!(2), dec!(0), 4), None);
            assert_eq!(payment(qty, dec!(2), dec!(1), 4), None);
            assert_eq!(payment(qty, Decimal::ONE, dec!(10001), 4), None);
        }
        assert_eq!(
            payment(dec!(0.125), dec!(80), dec!(25), 4),
            Some(dec!(0.025))
        );
        assert_eq!(
            payment(dec!(0.125), dec!(80), dec!(0.0025), 0),
            Some(dec!(0.025))
        );
    }

    #[test]
    fn zero_quantity_and_nonpositive_price_are_unavailable_not_zero() {
        for rate in [dec!(-1), dec!(0), dec!(1)] {
            assert_eq!(payment(dec!(0), dec!(1), rate, 0), None);
            assert_eq!(payment(dec!(1), dec!(0), rate, 0), None);
            assert_eq!(payment(dec!(-1), dec!(-1), rate, 0), None);
        }
    }
}
