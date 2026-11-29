//! F04.05: bounded independent decimal reference for base-fee inventory
//! cycles at read-only boundaries. Cash-flow arithmetic remains exact.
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

/// Wider, exact intermediate arithmetic for the rounding reference and
/// residual accounting. The envelope deliberately refuses i128 overflow.
#[derive(Clone, Copy, Default)]
struct Wide {
    n: i128,
    scale: u32,
}

impl Wide {
    fn new(mut n: i128, mut scale: u32) -> Self {
        while scale > 0 && n % 10 == 0 {
            n /= 10;
            scale -= 1;
        }
        Self { n, scale }
    }

    fn decimal(value: Decimal) -> Self {
        Self::new(value.mantissa(), value.scale())
    }

    fn add(self, other: Self) -> Result<Self, E> {
        let scale = self.scale.max(other.scale);
        let n = scaled(self.n, scale - self.scale)?
            .checked_add(scaled(other.n, scale - other.scale)?)
            .ok_or(E::Arithmetic)?;
        Ok(Self::new(n, scale))
    }

    fn sub(self, other: Self) -> Result<Self, E> {
        self.add(Self {
            n: other.n.checked_neg().ok_or(E::Arithmetic)?,
            ..other
        })
    }

    fn product(a: Decimal, b: Decimal) -> Result<Self, E> {
        let (a, b) = (Self::decimal(a), Self::decimal(b));
        Ok(Self::new(
            a.n.checked_mul(b.n).ok_or(E::Arithmetic)?,
            a.scale + b.scale,
        ))
    }

    fn abs(self) -> Result<Self, E> {
        Ok(Self {
            n: self.n.checked_abs().ok_or(E::Arithmetic)?,
            ..self
        })
    }

    fn round(self) -> Result<Decimal, E> {
        rounded_ratio(self.n, pow10(self.scale)?)
    }
}

/// For a cycle beginning with the first base-fee acquisition, independently
/// replay each runtime operation. The exact book-cost change at a buy and
/// the exact realized change at a sale telescope at a flat boundary. The
/// sum of their absolute residuals bounds the accumulated economic error.
/// This is not an acceptance tolerance for the captured state.
#[derive(Default)]
pub(crate) struct RoundedInventory {
    pub(crate) quantity: Decimal,
    pub(crate) entry: Decimal,
    pub(crate) realized: Option<Decimal>,
    economic: Decimal,
    error_budget: Wide,
}

impl RoundedInventory {
    pub(crate) fn buy(&mut self, received: Decimal, cost: Decimal) -> Result<(), E> {
        if received <= Decimal::ZERO || cost <= Decimal::ZERO {
            return Err(E::Execution);
        }
        let old_book = Wide::product(self.quantity, self.entry)?;
        let ideal_book = old_book.add(Wide::decimal(cost))?;
        let runtime_book = Wide::decimal(old_book.round()?)
            .add(Wide::decimal(cost))?
            .round()?;
        let quantity = exact_add(self.quantity, received)?;
        let entry = rounded_basis(runtime_book, quantity)?;
        let residual = Wide::product(quantity, entry)?.sub(ideal_book)?.abs()?;
        self.error_budget = self.error_budget.add(residual)?;
        self.economic = exact_add(self.economic, -cost)?;
        self.quantity = quantity;
        self.entry = entry;
        Ok(())
    }

    pub(crate) fn sell(
        &mut self,
        quantity: Decimal,
        price: Decimal,
        base_fee: Decimal,
    ) -> Result<(), E> {
        if quantity <= Decimal::ZERO || price <= Decimal::ZERO || base_fee < Decimal::ZERO {
            return Err(E::Execution);
        }
        let spent = exact_add(quantity, base_fee)?;
        if spent > self.quantity {
            return Err(E::Execution);
        }
        let proceeds = exact_mul(price, quantity)?;
        // Fee inventory leaves without proceeds; its book cost belongs
        // in the same telescoping economic residual as the sold inventory.
        let ideal_gain = Wide::decimal(proceeds).sub(Wide::product(spent, self.entry)?)?;
        let difference = Wide::decimal(price)
            .sub(Wide::decimal(self.entry))?
            .round()?;
        let gain = Wide::product(difference, quantity)?.round()?;
        let before = Wide::decimal(self.realized.unwrap_or_default());
        let after_sale = before.add(Wide::decimal(gain))?.round()?;
        // PortfolioLedger books the sale gain first, then separately
        // subtracts the rounded cost of the native fee. Do not combine
        // those operations: intermediate rounding may change the result.
        let realized = if base_fee.is_zero() {
            after_sale
        } else {
            let loss = Wide::product(self.entry, base_fee)?.round()?;
            Wide::decimal(after_sale)
                .sub(Wide::decimal(loss))?
                .round()?
        };
        let residual = Wide::decimal(realized)
            .sub(before)?
            .sub(ideal_gain)?
            .abs()?;
        self.error_budget = self.error_budget.add(residual)?;
        self.economic = exact_add(self.economic, proceeds)?;
        self.quantity = exact_add(self.quantity, -spent)?;
        self.realized = Some(realized);
        Ok(())
    }

    /// Independently reconcile the retained rounded book value and
    /// accumulated realized change against exact economic cash flows.
    /// At any prefix, R - B - cash telescopes to signed local residuals.
    /// This is an inspection check, not permission to restore inventory.
    pub(crate) fn qualify_boundary(&self) -> Result<(), E> {
        if self.quantity < Decimal::ZERO || self.entry <= Decimal::ZERO {
            return Err(E::Arithmetic);
        }
        let book = Wide::product(self.quantity, self.entry)?;
        let residual = Wide::decimal(self.realized.unwrap_or_default())
            .sub(book)?
            .sub(Wide::decimal(self.economic))?
            .abs()?;
        if self.error_budget.sub(residual)?.n < 0 {
            return Err(E::Arithmetic);
        }
        Ok(())
    }

    pub(crate) fn qualify_flat(&self) -> Result<(), E> {
        if !self.quantity.is_zero() || self.realized.is_none() {
            return Err(E::Arithmetic);
        }
        self.qualify_boundary()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    #[test]
    fn repeating_basis_and_full_close_match_integer_reference() {
        let basis = rounded_basis(dec!(100), dec!(0.999)).unwrap();
        assert_eq!(basis, dec!(100.10010010010010010010010010));
        let mut inventory = RoundedInventory::default();
        inventory.buy(dec!(0.999), dec!(100)).unwrap();
        inventory
            .sell(dec!(0.999), dec!(110), Decimal::ZERO)
            .unwrap();
        inventory.qualify_flat().unwrap();
        let pnl = inventory.realized.unwrap();
        assert_eq!(pnl, dec!(9.89));
        assert_eq!(basis, dec!(100) / dec!(0.999));
        assert_eq!(pnl, (dec!(110) - basis) * dec!(0.999));
    }

    #[test]
    fn accumulated_residual_checks_exact_economics_at_flat_boundary() {
        let mut inventory = RoundedInventory::default();
        inventory.buy(dec!(0.999), dec!(100)).unwrap();
        assert!(inventory.error_budget.n > 0);
        inventory.qualify_boundary().unwrap();
        assert_eq!(inventory.realized, None);
        inventory.buy(dec!(0.999), dec!(102)).unwrap();
        inventory.qualify_boundary().unwrap();
        inventory.sell(dec!(0.5), dec!(110), Decimal::ZERO).unwrap();
        inventory.qualify_boundary().unwrap();
        assert_eq!(inventory.qualify_flat(), Err(E::Arithmetic));
        inventory
            .sell(dec!(1.498), dec!(90), Decimal::ZERO)
            .unwrap();
        assert_eq!(inventory.economic, dec!(-12.18));
        inventory.qualify_flat().unwrap();
        // The independently tracked economic residual cannot be bypassed
        // even if an unrelated caller were to alter the rounded P&L.
        inventory.realized = Some(dec!(-12.17));
        assert_eq!(inventory.qualify_flat(), Err(E::Arithmetic));
    }

    #[test]
    fn interleaved_reacquisition_preserves_prior_realized_and_residual_budget() {
        let mut inventory = RoundedInventory::default();
        inventory.buy(dec!(0.999), dec!(100)).unwrap();
        let first_entry = inventory.entry;
        inventory.sell(dec!(0.5), dec!(110), Decimal::ZERO).unwrap();
        let partial = inventory.realized.unwrap();
        assert_eq!(partial, (dec!(110) - first_entry) * dec!(0.5));
        assert_eq!(inventory.quantity, dec!(0.499));
        let partial_budget = inventory.error_budget;
        inventory.buy(dec!(0.999), dec!(103)).unwrap();
        assert_eq!(inventory.quantity, dec!(1.498));
        assert_eq!(inventory.realized, Some(partial));
        assert_eq!(
            inventory.entry,
            (dec!(0.499) * first_entry + dec!(103)) / dec!(1.498)
        );
        assert!(inventory.error_budget.sub(partial_budget).unwrap().n >= 0);
        assert_eq!(inventory.qualify_flat(), Err(E::Arithmetic));
        inventory
            .sell(dec!(1.498), dec!(90), Decimal::ZERO)
            .unwrap();
        assert_eq!(inventory.economic, dec!(-13.18));
        assert_eq!(
            inventory.realized,
            Some(partial + (dec!(90) - inventory.entry) * dec!(1.498))
        );
        inventory.qualify_flat().unwrap();
        assert!(inventory.error_budget.n > 0);
        inventory.realized = Some(dec!(-13.17));
        assert_eq!(inventory.qualify_flat(), Err(E::Arithmetic));
    }

    #[test]
    fn base_sell_commission_debits_inventory_and_books_separate_rounded_loss() {
        let mut inventory = RoundedInventory::default();
        inventory.buy(dec!(0.999), dec!(100)).unwrap();
        let basis = inventory.entry;
        let initial_budget = inventory.error_budget;
        // Refuse a fee that cannot be paid from the owned position,
        // even when the gross sale quantity itself fits.
        assert_eq!(
            inventory.sell(dec!(0.999), dec!(110), dec!(0.0001)),
            Err(E::Execution)
        );
        assert_eq!(
            inventory.sell(dec!(0.5), dec!(110), dec!(-0.0001)),
            Err(E::Execution)
        );
        assert_eq!(inventory.quantity, dec!(0.999));
        assert_eq!(inventory.realized, None);
        assert_eq!(inventory.error_budget.sub(initial_budget).unwrap().n, 0);

        inventory.sell(dec!(0.5), dec!(110), dec!(0.0005)).unwrap();
        let partial = (dec!(110) - basis) * dec!(0.5) - basis * dec!(0.0005);
        assert_eq!(inventory.realized, Some(partial));
        assert_eq!(inventory.quantity, dec!(0.4985));
        assert_eq!(inventory.qualify_flat(), Err(E::Arithmetic));
        // The final commission removes the last 0.0005 BTC.
        inventory.sell(dec!(0.498), dec!(90), dec!(0.0005)).unwrap();
        let mut realized = partial;
        realized += (dec!(90) - basis) * dec!(0.498);
        realized -= basis * dec!(0.0005);
        assert_eq!(inventory.realized, Some(realized));
        assert_eq!(inventory.quantity, Decimal::ZERO);
        assert_eq!(inventory.economic, dec!(-0.18));
        inventory.qualify_flat().unwrap();
        inventory.realized = Some(realized + dec!(0.0001));
        assert_eq!(inventory.qualify_flat(), Err(E::Arithmetic));
    }

    #[test]
    fn open_book_value_and_realized_reconcile_at_every_interleaved_prefix() {
        let mut inventory = RoundedInventory::default();
        inventory.buy(dec!(0.998998), dec!(100)).unwrap();
        assert_eq!(inventory.realized, None);
        inventory.qualify_boundary().unwrap();
        inventory.sell(dec!(0.5), dec!(110), dec!(0.0005)).unwrap();
        assert_eq!(inventory.quantity, dec!(0.498498));
        assert_eq!(inventory.economic, dec!(-45));
        inventory.qualify_boundary().unwrap();
        let realized = inventory.realized;
        inventory.buy(dec!(0.999), dec!(103)).unwrap();
        assert_eq!(inventory.realized, realized);
        assert_eq!(inventory.quantity, dec!(1.497498));
        assert_eq!(inventory.economic, dec!(-148));
        inventory.qualify_boundary().unwrap();
        assert_eq!(inventory.qualify_flat(), Err(E::Arithmetic));
        let entry = inventory.entry;
        inventory.entry += dec!(0.0001);
        assert_eq!(inventory.qualify_boundary(), Err(E::Arithmetic));
        inventory.entry = entry;
        inventory.realized = Some(realized.unwrap() + dec!(0.0001));
        assert_eq!(inventory.qualify_boundary(), Err(E::Arithmetic));
        inventory.realized = realized;
        inventory.quantity += dec!(0.0001);
        assert_eq!(inventory.qualify_boundary(), Err(E::Arithmetic));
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
