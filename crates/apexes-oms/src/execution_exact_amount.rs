//! Exact bounded native-unit arithmetic for read-only execution reports.
//! Keep all 28 fractional digits until the entire group has been summed.
use super::{
    MAX_EXECUTION_REPORT_FILLS, OmsError, WindowExecutionQuantity, WindowInstrumentSide, invalid,
};
use num_bigint::BigInt;
use rust_decimal::Decimal;
use std::collections::BTreeMap;

const SCALE: u32 = 28;

fn scaled(value: Decimal) -> BigInt {
    BigInt::from(value.mantissa()) * BigInt::from(10u8).pow(SCALE - value.scale())
}

/// At most 50,000 96-bit Decimal mantissas, aligned to 28 fractional
/// digits, need fewer than 208 magnitude bits. BigInt never grows beyond
/// this input-derived bound. Signed corrupt journal quantities remain
/// signed so the existing structural exceptions can still be reported.
pub(super) struct ExactReportAmount {
    units: BigInt,
    count: u32,
    // Preserve the prior serialized decimal scale when its result is
    // exact. This is not the authoritative accumulator.
    legacy: Option<Decimal>,
}

impl Default for ExactReportAmount {
    fn default() -> Self {
        Self {
            units: BigInt::from(0u8),
            count: 0,
            legacy: Some(Decimal::ZERO),
        }
    }
}

impl ExactReportAmount {
    pub(super) fn add(&mut self, value: Decimal) -> Result<(), OmsError> {
        if u64::from(self.count) >= MAX_EXECUTION_REPORT_FILLS as u64 {
            return Err(invalid(
                "post-trade execution report amount count exceeds bound",
            ));
        }
        self.units += scaled(value);
        self.count += 1;
        self.legacy = self.legacy.and_then(|current| current.checked_add(value));
        Ok(())
    }

    pub(super) fn finish(self) -> Result<Decimal, OmsError> {
        if let Some(legacy) = self.legacy
            && scaled(legacy) == self.units
        {
            return Ok(legacy);
        }
        let mut units = self.units;
        let mut scale = SCALE;
        let ten = BigInt::from(10u8);
        while scale > 0 && &units % &ten == BigInt::from(0u8) {
            units /= &ten;
            scale -= 1;
        }
        let mantissa = i128::try_from(units).map_err(|_| {
            invalid("post-trade execution report amount is not exactly representable")
        })?;
        Decimal::try_from_i128_with_scale(mantissa, scale)
            .map_err(|_| invalid("post-trade execution report amount is not exactly representable"))
    }
}

pub(super) fn finish_amounts<K: Ord>(
    groups: BTreeMap<K, ExactReportAmount>,
) -> Result<BTreeMap<K, Decimal>, OmsError> {
    groups
        .into_iter()
        .map(|(key, value)| Ok((key, value.finish()?)))
        .collect()
}

pub(super) fn finish_quantities(
    groups: BTreeMap<WindowInstrumentSide, (u64, ExactReportAmount)>,
) -> Result<Vec<WindowExecutionQuantity>, OmsError> {
    groups
        .into_iter()
        .map(|(instrument, (fill_count, quantity))| {
            Ok(WindowExecutionQuantity {
                instrument,
                fill_count,
                quantity: quantity.finish()?,
            })
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    fn sum(values: impl IntoIterator<Item = Decimal>) -> Result<Decimal, OmsError> {
        let mut amount = ExactReportAmount::default();
        for value in values {
            amount.add(value)?;
        }
        amount.finish()
    }

    #[test]
    fn refuses_nonrepresentable_totals_without_dropping_nonzero_digits() {
        let tiny = Decimal::new(1, 28);
        for values in [
            [Decimal::MAX, tiny],
            [dec!(10), tiny],
            [Decimal::MAX, Decimal::ONE],
            [Decimal::MIN, -tiny],
            [dec!(-10), -tiny],
        ] {
            assert!(sum(values).is_err());
            assert!(sum(values.into_iter().rev()).is_err());
        }
    }

    #[test]
    fn exact_final_sum_can_recover_after_nonrepresentable_intermediate() {
        let tiny = Decimal::new(1, 28);
        for values in [
            [Decimal::MAX, tiny, -tiny],
            [tiny, Decimal::MAX, -tiny],
            [Decimal::MAX, Decimal::ONE, -Decimal::ONE],
        ] {
            assert_eq!(sum(values).unwrap(), Decimal::MAX);
        }
        // All positive amounts, exact final normalization.
        let a = dec!(7922816251426433759354395033.5);
        assert_eq!(
            sum([a, dec!(0.1), dec!(0.4)]).unwrap(),
            dec!(7922816251426433759354395034)
        );
        assert_eq!(
            sum([a, dec!(0.4), dec!(0.1)]).unwrap(),
            dec!(7922816251426433759354395034)
        );
    }

    #[test]
    fn ordinary_serialized_decimal_scale_remains_legacy_compatible() {
        for values in [
            [dec!(0.000), dec!(1.20), dec!(2.345)],
            [dec!(12.000), dec!(1.2), dec!(0)],
            [dec!(0.01), dec!(-0.010), dec!(0.0000)],
            [dec!(2.000), dec!(3.000), dec!(4.00)],
        ] {
            let legacy = values
                .into_iter()
                .fold(Decimal::ZERO, |a, b| a.checked_add(b).unwrap());
            let actual = sum(values).unwrap();
            assert_eq!(actual, legacy);
            assert_eq!(actual.scale(), legacy.scale());
            assert_eq!(
                serde_json::to_string(&actual).unwrap(),
                serde_json::to_string(&legacy).unwrap()
            );
        }
    }

    #[test]
    fn independent_integer_oracle_for_signed_mixed_scales() {
        for a in [-999, -19, -1, 0, 7, 12345] {
            for b in [-98765, -10, 0, 3, 999] {
                for sa in 0..=6 {
                    for sb in 0..=6 {
                        let scale = sa.max(sb);
                        let expected = Decimal::new(
                            a * 10i64.pow(scale - sa) + b * 10i64.pow(scale - sb),
                            scale,
                        );
                        let lhs = Decimal::new(a, sa);
                        let rhs = Decimal::new(b, sb);
                        assert_eq!(sum([lhs, rhs]).unwrap(), expected);
                        assert_eq!(sum([rhs, lhs]).unwrap(), expected);
                    }
                }
            }
        }
    }

    #[test]
    fn bounded_maximum_group_and_failed_add_preserve_existing_sum() {
        let mut group = ExactReportAmount::default();
        let tiny = Decimal::new(1, 28);
        for _ in 0..MAX_EXECUTION_REPORT_FILLS {
            group.add(tiny).unwrap();
        }
        assert!(group.add(Decimal::MAX).is_err());
        assert_eq!(
            group.finish().unwrap(),
            Decimal::new(MAX_EXECUTION_REPORT_FILLS, 28)
        );
        assert_eq!(sum([]).unwrap(), Decimal::ZERO);
    }

    #[test]
    fn maps_finalize_atomically_and_preserve_distinct_native_keys() {
        let mut groups = BTreeMap::new();
        let mut a = ExactReportAmount::default();
        a.add(Decimal::MAX).unwrap();
        let mut b = ExactReportAmount::default();
        b.add(Decimal::MAX).unwrap();
        groups.insert("BTC", a);
        groups.insert("USDT", b);
        let result = finish_amounts(groups).unwrap();
        assert_eq!(result["BTC"], Decimal::MAX);
        assert_eq!(result["USDT"], Decimal::MAX);
        let mut a = ExactReportAmount::default();
        a.add(dec!(10)).unwrap();
        a.add(Decimal::new(1, 28)).unwrap();
        assert!(finish_amounts(BTreeMap::from([("BTC", a)])).is_err());
    }
}
