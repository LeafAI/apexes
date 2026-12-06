//! A session-local position projection of committed terminal fills. The
//! entry average and allocated entry margin use the same per-fill convention
//! as the SDK portfolio ledger; they are NOT exchange collateral, liquidation
//! inputs, current initial margin, or an authenticated position entry price.
use apexes_core::{Fill, MarginMode, Side, Venue};
use apexes_strategy::Position;
use rust_decimal::Decimal;

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub(crate) enum PositionError {
    #[error("demo fill is outside the local position scope")]
    Scope,
    #[error("demo local position direction or quantity is inconsistent")]
    Direction,
    #[error("demo local entry basis or allocated margin cannot be represented")]
    Arithmetic,
}

fn add(a: Decimal, b: Decimal) -> Result<Decimal, PositionError> {
    a.checked_add(b)
        .filter(|v| v.checked_sub(a) == Some(b) && v.checked_sub(b) == Some(a))
        .ok_or(PositionError::Arithmetic)
}
fn mul(a: Decimal, b: Decimal) -> Result<Decimal, PositionError> {
    a.checked_mul(b).ok_or(PositionError::Arithmetic)
}
fn div(a: Decimal, b: Decimal) -> Result<Decimal, PositionError> {
    a.checked_div(b).ok_or(PositionError::Arithmetic)
}

/// Keep the local entry basis and margin independent of the authenticated
/// wallet projection. No balance is debited by this model; actual realized
/// PnL and fees are accounted separately from durable exchange evidence.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(crate) struct PositionBasis {
    quantity: Decimal,
    average: Decimal,
    allocated: Decimal,
}

impl PositionBasis {
    pub(crate) fn quantity(self) -> Decimal {
        self.quantity
    }

    /// Calculate the entire next state before publishing anything. Use checked
    /// Decimal arithmetic (division may round to Decimal precision as in the
    /// portfolio ledger). No reversal or synthetic residual after full close.
    pub(crate) fn after_fill(
        self,
        fill: &Fill,
        symbol: &str,
        leverage: Decimal,
        mode: MarginMode,
        reduce_only: bool,
    ) -> Result<Self, PositionError> {
        if fill.symbol != symbol
            || fill.venue != Venue::Binance
            || fill.leverage != Some(leverage)
            || fill.margin_mode != Some(mode)
            || !(Decimal::ONE..=Decimal::from(5)).contains(&leverage)
            || !leverage.fract().is_zero()
            || fill.quantity <= Decimal::ZERO
            || fill.price <= Decimal::ZERO
        {
            return Err(PositionError::Scope);
        }
        let signed = match fill.side {
            Side::Buy => fill.quantity,
            Side::Sell => -fill.quantity,
        };
        let opposite = (self.quantity > Decimal::ZERO && signed < Decimal::ZERO)
            || (self.quantity < Decimal::ZERO && signed > Decimal::ZERO);
        if (reduce_only && (!opposite || fill.quantity > self.quantity.abs()))
            || (!reduce_only && opposite)
        {
            return Err(PositionError::Direction);
        }
        let quantity = add(self.quantity, signed)?;
        if reduce_only && quantity.is_zero() {
            return Ok(Self::default());
        }
        let (average, allocated) = if reduce_only {
            let released = mul(self.allocated, div(fill.quantity, self.quantity.abs())?)?;
            if released <= Decimal::ZERO || released >= self.allocated {
                return Err(PositionError::Arithmetic);
            }
            (self.average, add(self.allocated, -released)?)
        } else {
            let value = mul(fill.quantity, fill.price)?;
            let prior = mul(self.quantity.abs(), self.average)?;
            let added_margin = div(value, leverage)?;
            if value <= Decimal::ZERO
                || added_margin <= Decimal::ZERO
                || (!self.quantity.is_zero() && prior <= Decimal::ZERO)
            {
                return Err(PositionError::Arithmetic);
            }
            (
                div(add(prior, value)?, quantity.abs())?,
                add(self.allocated, added_margin)?,
            )
        };
        if average <= Decimal::ZERO || allocated <= Decimal::ZERO || quantity.is_zero() {
            return Err(PositionError::Arithmetic);
        }
        Ok(Self {
            quantity,
            average,
            allocated,
        })
    }

    /// The shared SDK position describes the local entry model, not an
    /// exchange margin status. Flat positions have no map entry.
    pub(crate) fn sdk(self, symbol: &str, leverage: Decimal, mode: MarginMode) -> Option<Position> {
        (!self.quantity.is_zero()).then(|| Position {
            symbol: symbol.to_owned(),
            quantity: self.quantity,
            average_entry_price: self.average,
            leverage: Some(leverage),
            margin_mode: Some(mode),
            allocated_margin: self.allocated,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use apexes_core::{FillId, OrderId};
    use chrono::Utc;
    use rust_decimal_macros::dec;
    use uuid::Uuid;

    fn fill(
        side: Side,
        quantity: Decimal,
        price: Decimal,
        leverage: Decimal,
        mode: MarginMode,
    ) -> Fill {
        Fill {
            id: FillId(Uuid::new_v4()),
            order_id: OrderId(Uuid::new_v4()),
            symbol: "BTCUSDT".into(),
            venue: Venue::Binance,
            side,
            price,
            quantity,
            fee: dec!(0.1),
            fee_currency: Some("USDT".into()),
            filled_at: Utc::now(),
            leverage: Some(leverage),
            margin_mode: Some(mode),
        }
    }
    fn apply(
        basis: PositionBasis,
        side: Side,
        quantity: Decimal,
        price: Decimal,
        reduce: bool,
    ) -> PositionBasis {
        basis
            .after_fill(
                &fill(side, quantity, price, dec!(2), MarginMode::Isolated),
                "BTCUSDT",
                dec!(2),
                MarginMode::Isolated,
                reduce,
            )
            .unwrap()
    }

    #[test]
    fn incremental_average_and_margin_long() {
        let basis = apply(
            PositionBasis::default(),
            Side::Buy,
            dec!(2),
            dec!(10),
            false,
        );
        let basis = apply(basis, Side::Buy, dec!(2), dec!(20), false);
        assert_eq!(basis.quantity(), dec!(4));
        let position = basis.sdk("BTCUSDT", dec!(2), MarginMode::Isolated).unwrap();
        assert_eq!(position.average_entry_price, dec!(15));
        assert_eq!(position.allocated_margin, dec!(30));
        assert_eq!(position.margin_mode, Some(MarginMode::Isolated));
    }
    #[test]
    fn partial_short_close_keeps_entry_price_and_releases_proportion() {
        let basis = apply(
            PositionBasis::default(),
            Side::Sell,
            dec!(4),
            dec!(20),
            false,
        );
        let basis = apply(basis, Side::Buy, dec!(1), dec!(15), true);
        let position = basis.sdk("BTCUSDT", dec!(2), MarginMode::Isolated).unwrap();
        assert_eq!(position.quantity, dec!(-3));
        assert_eq!(position.average_entry_price, dec!(20));
        assert_eq!(position.allocated_margin, dec!(30));
        let closed = apply(basis, Side::Buy, dec!(3), dec!(30), true);
        assert_eq!(closed, PositionBasis::default());
        assert!(
            closed
                .sdk("BTCUSDT", dec!(2), MarginMode::Isolated)
                .is_none()
        );
        let reopened = apply(closed, Side::Buy, dec!(1), dec!(50), false);
        assert_eq!(reopened.average, dec!(50));
        assert_eq!(reopened.allocated, dec!(25));
    }
    #[test]
    fn cross_mode_uses_same_local_model_not_isolated_collateral() {
        let basis = PositionBasis::default()
            .after_fill(
                &fill(Side::Sell, dec!(3), dec!(7), dec!(3), MarginMode::Cross),
                "BTCUSDT",
                dec!(3),
                MarginMode::Cross,
                false,
            )
            .unwrap();
        let position = basis.sdk("BTCUSDT", dec!(3), MarginMode::Cross).unwrap();
        assert_eq!(position.quantity, dec!(-3));
        assert_eq!(position.allocated_margin, dec!(7));
        assert_eq!(position.margin_mode, Some(MarginMode::Cross));
    }
    #[test]
    fn bad_scope_or_invalid_numbers_never_publish() {
        let basis = apply(
            PositionBasis::default(),
            Side::Buy,
            dec!(1),
            dec!(10),
            false,
        );
        let good = fill(Side::Buy, dec!(1), dec!(10), dec!(2), MarginMode::Isolated);
        let mut cases = vec![];
        let mut f = good.clone();
        f.symbol = "ETHUSDT".into();
        cases.push(f);
        let mut f = good.clone();
        f.leverage = Some(dec!(3));
        cases.push(f);
        let mut f = good.clone();
        f.margin_mode = Some(MarginMode::Cross);
        cases.push(f);
        let mut f = good.clone();
        f.quantity = Decimal::ZERO;
        cases.push(f);
        let mut f = good.clone();
        f.price = dec!(-1);
        cases.push(f);
        for f in cases {
            assert_eq!(
                basis.after_fill(&f, "BTCUSDT", dec!(2), MarginMode::Isolated, false),
                Err(PositionError::Scope)
            );
        }
        assert_eq!(basis.quantity, dec!(1));
    }
    #[test]
    fn never_flip_or_infer_reduction() {
        let basis = apply(
            PositionBasis::default(),
            Side::Buy,
            dec!(2),
            dec!(10),
            false,
        );
        for (side, quantity, reduce) in [
            (Side::Sell, dec!(1), false),
            (Side::Sell, dec!(3), true),
            (Side::Buy, dec!(1), true),
        ] {
            assert_eq!(
                basis.after_fill(
                    &fill(side, quantity, dec!(10), dec!(2), MarginMode::Isolated),
                    "BTCUSDT",
                    dec!(2),
                    MarginMode::Isolated,
                    reduce
                ),
                Err(PositionError::Direction)
            );
        }
        assert_eq!(
            PositionBasis::default().after_fill(
                &fill(Side::Sell, dec!(1), dec!(10), dec!(2), MarginMode::Isolated),
                "BTCUSDT",
                dec!(2),
                MarginMode::Isolated,
                true
            ),
            Err(PositionError::Direction)
        );
    }
    #[test]
    fn decimal_overflow_and_underflow_fail_closed() {
        let basis = PositionBasis::default();
        assert_eq!(
            basis.after_fill(
                &fill(
                    Side::Buy,
                    Decimal::MAX,
                    dec!(2),
                    dec!(2),
                    MarginMode::Isolated
                ),
                "BTCUSDT",
                dec!(2),
                MarginMode::Isolated,
                false
            ),
            Err(PositionError::Arithmetic)
        );
        let tiny = dec!(0.0000000000000000000000000001);
        assert_eq!(
            basis.after_fill(
                &fill(Side::Buy, tiny, tiny, dec!(2), MarginMode::Isolated),
                "BTCUSDT",
                dec!(2),
                MarginMode::Isolated,
                false
            ),
            Err(PositionError::Arithmetic)
        );
        assert_eq!(basis, PositionBasis::default());
    }
    #[test]
    fn full_close_clears_decimal_rounding_residue() {
        let basis = apply(PositionBasis::default(), Side::Buy, dec!(3), dec!(1), false);
        let basis = apply(basis, Side::Buy, dec!(1), dec!(2), false);
        let basis = apply(basis, Side::Sell, dec!(1), dec!(3), true);
        let basis = apply(basis, Side::Sell, dec!(3), dec!(3), true);
        assert_eq!(basis, PositionBasis::default());
    }
}
