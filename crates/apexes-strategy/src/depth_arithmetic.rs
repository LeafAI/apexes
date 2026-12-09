//! Nonnegative decimal arithmetic for hypothetical depth costs. Unlike
//! Decimal's checked operations, these helpers refuse any discarded digits.
//! Ratios (VWAP and bps) may round; quantities and quote amounts must not.
use rust_decimal::Decimal;

const MAX_MANTISSA: u128 = (1u128 << 96) - 1;
const MAX_SCALE: u32 = 28;

fn parts(value: Decimal) -> Option<(u128, u32)> {
    let value = value.normalize();
    Some((u128::try_from(value.mantissa()).ok()?, value.scale()))
}

fn decimal(mut mantissa: u128, mut scale: u32) -> Option<Decimal> {
    if mantissa == 0 {
        return Some(Decimal::ZERO);
    }
    while scale > 0 && mantissa.is_multiple_of(10) {
        mantissa /= 10;
        scale -= 1;
    }
    if mantissa > MAX_MANTISSA || scale > MAX_SCALE {
        return None;
    }
    Some(Decimal::from_parts(
        mantissa as u32,
        (mantissa >> 32) as u32,
        (mantissa >> 64) as u32,
        false,
        scale,
    ))
}

fn aligned(a: Decimal, b: Decimal) -> Option<(u128, u128, u32)> {
    let (a, sa) = parts(a)?;
    let (b, sb) = parts(b)?;
    let scale = sa.max(sb);
    Some((
        a.checked_mul(10u128.checked_pow(scale - sa)?)?,
        b.checked_mul(10u128.checked_pow(scale - sb)?)?,
        scale,
    ))
}

pub(crate) fn add(a: Decimal, b: Decimal) -> Option<Decimal> {
    let (a, b, scale) = aligned(a, b)?;
    decimal(a.checked_add(b)?, scale)
}

pub(crate) fn sub(a: Decimal, b: Decimal) -> Option<Decimal> {
    let (a, b, scale) = aligned(a, b)?;
    decimal(a.checked_sub(b)?, scale)
}

/// A bounded exact sum of nonnegative amounts. Accumulate at the maximum
/// normalized input scale and normalize only at the end. This is independent
/// of input order, even if a partial sum cannot itself fit Decimal. The
/// u128 bound can conservatively refuse a representable final sum.
#[derive(Debug, Default)]
pub(crate) struct NonnegativeSum {
    mantissa: u128,
    scale: u32,
}

impl NonnegativeSum {
    pub(crate) fn push(&mut self, value: Decimal) -> Option<()> {
        let (mantissa, scale) = parts(value)?;
        let common = self.scale.max(scale);
        let prior = self
            .mantissa
            .checked_mul(10u128.checked_pow(common - self.scale)?)?;
        let next = mantissa.checked_mul(10u128.checked_pow(common - scale)?)?;
        self.mantissa = prior.checked_add(next)?;
        self.scale = common;
        Some(())
    }

    pub(crate) fn finish(self) -> Option<Decimal> {
        decimal(self.mantissa, self.scale)
    }
}

/// Exact, nonnegative complementary surplus and deficit. Do not subtract
/// in the impossible direction or round a low-order reservation digit away.
pub(crate) fn surplus_deficit(balance: Decimal, reserved: Decimal) -> Option<(Decimal, Decimal)> {
    if balance < Decimal::ZERO || reserved < Decimal::ZERO {
        return None;
    }
    if balance >= reserved {
        Some((sub(balance, reserved)?, Decimal::ZERO))
    } else {
        Some((Decimal::ZERO, sub(reserved, balance)?))
    }
}

/// a*b/10^extra_scale, without a rounded intermediate product. Cancel
/// cross-operand factors of ten before multiplying; the remaining
/// mantissa must fit the bounded exact representation.
pub(crate) fn mul_scaled(a: Decimal, b: Decimal, extra_scale: u32) -> Option<Decimal> {
    let (mut a, sa) = parts(a)?;
    let (mut b, sb) = parts(b)?;
    if a == 0 || b == 0 {
        return Some(Decimal::ZERO);
    }
    let mut scale = sa.checked_add(sb)?.checked_add(extra_scale)?;
    while scale > 0 {
        if a.is_multiple_of(10) {
            a /= 10;
        } else if b.is_multiple_of(10) {
            b /= 10;
        } else if a.is_multiple_of(2) && b.is_multiple_of(5) {
            a /= 2;
            b /= 5;
        } else if a.is_multiple_of(5) && b.is_multiple_of(2) {
            a /= 5;
            b /= 2;
        } else {
            break;
        }
        scale -= 1;
    }
    decimal(a.checked_mul(b)?, scale)
}

pub(crate) fn mul(a: Decimal, b: Decimal) -> Option<Decimal> {
    mul_scaled(a, b, 0)
}

/// Average without overflowing an intermediate sum when both halves are
/// representable. The exact midpoint is required, not a rounded price.
pub(crate) fn midpoint(bid: Decimal, ask: Decimal) -> Option<Decimal> {
    let (a, b, mut scale) = aligned(bid, ask)?;
    let mut sum = a.checked_add(b)?;
    if sum.is_multiple_of(2) {
        sum /= 2;
    } else {
        sum = sum.checked_mul(5)?;
        scale = scale.checked_add(1)?;
    }
    decimal(sum, scale)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    #[test]
    fn exact_decimal_operations_reject_nonzero_rounding_and_overflow() {
        let tiny = dec!(0.0000000000000000000000000001);
        assert_eq!(mul(tiny, dec!(1.5)), None);
        assert_eq!(mul(tiny, dec!(0.5)), None);
        assert_eq!(mul(tiny, dec!(2)), Some(tiny * dec!(2)));
        assert_eq!(add(Decimal::MAX, tiny), None);
        assert_eq!(sub(Decimal::MAX, tiny), None);
        assert_eq!(
            add(dec!(1), tiny),
            Some(dec!(1.0000000000000000000000000001))
        );
        assert_eq!(
            sub(dec!(1), tiny),
            Some(dec!(0.9999999999999999999999999999))
        );
        assert_eq!(sub(dec!(0), dec!(1)), None);
        assert_eq!(mul(dec!(-1), dec!(0)), None);
        assert_eq!(mul(Decimal::MAX, dec!(2)), None);
        assert_eq!(add(Decimal::MAX, dec!(1)), None);
    }

    #[test]
    fn cross_operand_scale_cancellation_preserves_exact_values() {
        assert_eq!(mul(dec!(0.2), dec!(0.5)), Some(dec!(0.1)));
        assert_eq!(mul(dec!(0.125), dec!(0.08)), Some(dec!(0.01)));
        assert_eq!(mul(dec!(0.08), dec!(0.125)), Some(dec!(0.01)));
        assert_eq!(mul_scaled(Decimal::MAX, dec!(10000), 4), Some(Decimal::MAX));
        assert_eq!(mul_scaled(dec!(408), dec!(10), 4), Some(dec!(0.408)));
        assert_eq!(mul_scaled(dec!(392), dec!(4), 4), Some(dec!(0.1568)));
        assert_eq!(
            mul_scaled(dec!(0.0000000000000000000000000001), dec!(1), 4),
            None
        );
        assert_eq!(
            mul_scaled(Decimal::MAX, Decimal::ZERO, 4),
            Some(Decimal::ZERO)
        );
    }

    #[test]
    fn midpoint_is_exact_at_both_ends_of_representable_range() {
        assert_eq!(midpoint(dec!(100), dec!(101)), Some(dec!(100.5)));
        assert_eq!(
            midpoint(Decimal::MAX - dec!(2), Decimal::MAX),
            Some(Decimal::MAX - dec!(1))
        );
        assert_eq!(midpoint(Decimal::MAX - dec!(1), Decimal::MAX), None);
        assert_eq!(
            midpoint(
                dec!(0.0000000000000000000000000001),
                dec!(0.0000000000000000000000000003)
            ),
            Some(dec!(0.0000000000000000000000000002))
        );
        assert_eq!(
            midpoint(
                dec!(0.0000000000000000000000000001),
                dec!(0.0000000000000000000000000002)
            ),
            None
        );
    }

    #[test]
    fn common_scale_alignment_refuses_fractional_loss_but_preserves_exact_carry() {
        assert_eq!(add(dec!(0.25), dec!(1.75)), Some(dec!(2)));
        assert_eq!(sub(dec!(10.00), dec!(0.125)), Some(dec!(9.875)));
        assert_eq!(
            add(dec!(7922816251426433759354395033.5), dec!(0.5)),
            Some(dec!(7922816251426433759354395034))
        );
        assert_eq!(add(dec!(7922816251426433759354395033.5), dec!(0.1)), None);
        assert_eq!(
            sub(dec!(7922816251426433759354395033.5), dec!(0.5)),
            Some(dec!(7922816251426433759354395033))
        );
    }
}
