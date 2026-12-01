//! Conservative Spot account exposure at pinned risk valuation weights.
//! No netting of pending receipts against pending spends.

use std::collections::BTreeMap;

use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AssetExposureLimit {
    pub max_quantity: Decimal,
    /// Fixed reference valuation in a common risk unit. Zero is permitted
    /// only as an explicit operator decision (e.g. settlement currency).
    pub weight: Decimal,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PortfolioLimits {
    pub assets: BTreeMap<String, AssetExposureLimit>,
    pub max_weighted_exposure: Decimal,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PortfolioExposure {
    pub worst_case: BTreeMap<String, Decimal>,
    pub weighted_exposure: Decimal,
}

impl PortfolioLimits {
    pub fn validate(&self) -> Result<(), String> {
        if self.assets.is_empty()
            || self.assets.len() > 64
            || self.max_weighted_exposure < Decimal::ZERO
            || self.assets.iter().any(|(asset, limit)| {
                asset.is_empty()
                    || asset.len() > 256
                    || asset.chars().any(char::is_control)
                    || limit.max_quantity < Decimal::ZERO
                    || limit.weight < Decimal::ZERO
            })
            || !self
                .assets
                .values()
                .any(|limit| limit.weight > Decimal::ZERO)
        {
            return Err("invalid portfolio limits".into());
        }
        Ok(())
    }

    /// All positive filled balances and maximum gross pending receipts
    /// count towards each native cap and the common-unit weighted cap.
    pub fn check(
        &self,
        filled: &BTreeMap<String, Decimal>,
        pending: &BTreeMap<String, Decimal>,
    ) -> Result<PortfolioExposure, String> {
        self.validate()?;
        let mut worst_case = BTreeMap::new();
        let mut weighted_exposure = Decimal::ZERO;
        for (asset, quantity) in filled.iter().chain(pending) {
            if *quantity < Decimal::ZERO || !self.assets.contains_key(asset) {
                return Err("unknown asset or negative exposure".into());
            }
            let total = worst_case.entry(asset.clone()).or_insert(Decimal::ZERO);
            *total = total
                .checked_add(*quantity)
                .ok_or("native exposure overflow")?;
        }
        for (asset, quantity) in &worst_case {
            let limit = &self.assets[asset];
            if *quantity > limit.max_quantity {
                return Err(format!("native exposure limit exceeded: {asset}"));
            }
            weighted_exposure = weighted_exposure
                .checked_add(
                    quantity
                        .checked_mul(limit.weight)
                        .ok_or("weighted exposure overflow")?,
                )
                .ok_or("weighted exposure overflow")?;
        }
        if weighted_exposure > self.max_weighted_exposure {
            return Err("weighted portfolio exposure limit exceeded".into());
        }
        Ok(PortfolioExposure {
            worst_case,
            weighted_exposure,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    #[test]
    fn aggregate_limits_include_pending_without_spend_netting() {
        let limits = PortfolioLimits {
            assets: BTreeMap::from([
                (
                    "BTC".into(),
                    AssetExposureLimit {
                        max_quantity: dec!(3),
                        weight: dec!(100),
                    },
                ),
                (
                    "ETH".into(),
                    AssetExposureLimit {
                        max_quantity: dec!(10),
                        weight: dec!(20),
                    },
                ),
            ]),
            max_weighted_exposure: dec!(300),
        };
        let filled = BTreeMap::from([("BTC".into(), dec!(1)), ("ETH".into(), dec!(5))]);
        let pending = BTreeMap::from([("BTC".into(), dec!(1))]);
        assert_eq!(
            limits.check(&filled, &pending).unwrap().weighted_exposure,
            dec!(300)
        );
        assert!(
            limits
                .check(&filled, &BTreeMap::from([("BTC".into(), dec!(1.1))]))
                .is_err()
        );
        assert!(
            limits
                .check(&filled, &BTreeMap::from([("ETH".into(), dec!(6))]))
                .is_err()
        );
        assert!(
            limits
                .check(&filled, &BTreeMap::from([("UNKNOWN".into(), dec!(1))]))
                .is_err()
        );
        assert!(
            limits
                .check(&filled, &BTreeMap::from([("BTC".into(), dec!(-1))]))
                .is_err()
        );
    }
}
