//! F04.05: bounded independent decimal reference for an isolated base-fee
//! purchase and full close. Cash-flow arithmetic remains exact.
use crate::recovery_ledger::{LedgerContinuityError as E, exact_add, exact_mul};
use rust_decimal::Decimal;

const MAX_MANTISSA: i128 = (1_i128 << 96) - 1;

fn pow10(scale: u32) -> Result<i128, E> {
    10_i128.checked_pow(scale).ok_or(E::Arithmetic)
}

fn scaled(n: i128, scale: u32) -> Result<i128, E> {
    n.checked_mul(pow10(scale)?).ok_or(E::Arithmetic)
}

/// Integer long division, at the greatest representable decimal scale,
/// with nearest-even rounding. Never use Decimal division or multiplication
/// to establish the reference. Refuse intermediate overflow or underflow.
fn rounded_ratio(n: i128, d: i128) -> Result<Decimal, E> {
    if d <= 0 {
        return Err(E::Arithmetic);
    }
    let magnitude = n.checked_abs().ok_or(E::Arithmetic)?;
    let mut q = magnitude / d;
    let mut r = magnitude % d;
    let mut scale = 0;
    if q > MAX_MANTISSA {
        return Err(E::Arithmetic);
    }
    while r != 0 && scale < 28 {
        let next_r = r.checked_mul(10).ok_or(E::Arithmetic)?;
        let next_q = q * 10 + next_r / d;
        if next_q > MAX_MANTISSA {
            break;
        }
        q = next_q;
        r = next_r % d;
        scale += 1;
    }
    // Compare remainder with its complement to avoid doubling overflow.
    if r > d - r || (r == d - r && q % 2 != 0) {
        q += 1;
    }
    if q > MAX_MANTISSA || (magnitude != 0 && q == 0) {
        return Err(E::Arithmetic);
    }
    Decimal::try_from_i128_with_scale(if n < 0 { -q } else { q }, scale).map_err(|_| E::Arithmetic)
}

pub(crate) fn rounded_basis(cost: Decimal, quantity: Decimal) -> Result<Decimal, E> {
    let (cost, quantity) = (cost.normalize(), quantity.normalize());
    if cost <= Decimal::ZERO || quantity <= Decimal::ZERO {
        return Err(E::Arithmetic);
    }
    rounded_ratio(
        scaled(cost.mantissa(), quantity.scale())?,
        scaled(quantity.mantissa(), cost.scale())?,
    )
}

/// Compare the reference realized value with the exact economic proceeds
/// less cost. The maximum discrepancy is derived from the two rounding
/// operations, not an epsilon: half a basis ULP times quantity, plus half
/// a realized-value ULP. Integer scaling keeps the bound exact.
pub(crate) fn rounded_full_close(
    cost: Decimal,
    basis: Decimal,
    quantity: Decimal,
    price: Decimal,
) -> Result<Decimal, E> {
    let difference = exact_add(price, -basis)?.normalize();
    let quantity = quantity.normalize();
    let product = difference
        .mantissa()
        .checked_mul(quantity.mantissa())
        .ok_or(E::Arithmetic)?;
    let realized = rounded_ratio(product, pow10(difference.scale() + quantity.scale())?)?;
    let economic = exact_add(exact_mul(price, quantity)?, -cost)?;
    let residual = exact_add(realized, -economic)?.abs().normalize();
    let basis_error_scale = basis.scale() + quantity.scale();
    let scale = residual
        .scale()
        .max(basis_error_scale)
        .max(realized.scale());
    let bound = scaled(quantity.mantissa(), scale - basis_error_scale)?
        .checked_add(pow10(scale - realized.scale())?)
        .ok_or(E::Arithmetic)?;
    let error = scaled(residual.mantissa(), scale - residual.scale())?
        .checked_mul(2)
        .ok_or(E::Arithmetic)?;
    if error > bound {
        return Err(E::Arithmetic);
    }
    Ok(realized)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    #[test]
    fn repeating_basis_and_full_close_match_integer_reference() {
        let basis = rounded_basis(dec!(100), dec!(0.999)).unwrap();
        assert_eq!(basis, dec!(100.10010010010010010010010010));
        let pnl = rounded_full_close(dec!(100), basis, dec!(0.999), dec!(110)).unwrap();
        assert_eq!(pnl, dec!(9.89));
        assert_eq!(basis, dec!(100) / dec!(0.999));
        assert_eq!(pnl, (dec!(110) - basis) * dec!(0.999));
    }

    #[test]
    fn nearest_even_at_decimal_precision_and_bounded_failure() {
        assert_eq!(rounded_ratio(25, 10).unwrap(), dec!(2.5));
        let d = 2 * 10_i128.pow(28);
        assert_eq!(
            rounded_ratio(3, d).unwrap(),
            dec!(0.0000000000000000000000000002)
        );
        assert_eq!(
            rounded_ratio(5, d).unwrap(),
            dec!(0.0000000000000000000000000002)
        );
        assert_eq!(
            rounded_ratio(-3, d).unwrap(),
            dec!(-0.0000000000000000000000000002)
        );
        assert_eq!(rounded_ratio(1, d), Err(E::Arithmetic));
        assert_eq!(rounded_ratio(i128::MAX, 1), Err(E::Arithmetic));
        assert_eq!(rounded_basis(Decimal::MAX, dec!(0.1)), Err(E::Arithmetic));
    }
}
