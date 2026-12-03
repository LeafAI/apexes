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

/// Descriptive review of one supplied exposure snapshot. No authorization
/// or evidence of external completeness, freshness, or executable headroom.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AssetExposureReview {
    pub filled: Decimal,
    pub pending_receipts: Decimal,
    pub worst_case: Decimal,
    pub native_limit: Decimal,
    pub weight: Decimal,
    pub weighted_exposure: Decimal,
    pub native_exceeded: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PortfolioExposureReview {
    pub assets: BTreeMap<String, AssetExposureReview>,
    pub weighted_exposure: Decimal,
    pub weighted_limit: Decimal,
    pub weighted_exceeded: bool,
}

impl PortfolioLimits {
    /// Report every configured asset and all exceeded limits, including
    /// when admission would refuse. Unknown assets, negative quantities
    /// and arithmetic overflow fail instead of producing partial evidence.
    /// This review does not replace `check` or change its admission policy.
    pub fn review(
        &self,
        filled: &BTreeMap<String, Decimal>,
        pending: &BTreeMap<String, Decimal>,
    ) -> Result<PortfolioExposureReview, String> {
        self.validate()?;
        if filled
            .iter()
            .chain(pending)
            .any(|(asset, quantity)| *quantity < Decimal::ZERO || !self.assets.contains_key(asset))
        {
            return Err("unknown asset or negative exposure".into());
        }
        let mut assets = BTreeMap::new();
        let mut weighted_exposure = Decimal::ZERO;
        for (asset, policy) in &self.assets {
            let filled = filled.get(asset).copied().unwrap_or(Decimal::ZERO);
            let pending_receipts = pending.get(asset).copied().unwrap_or(Decimal::ZERO);
            let worst_case = filled
                .checked_add(pending_receipts)
                .ok_or("native exposure overflow")?;
            let weighted = worst_case
                .checked_mul(policy.weight)
                .ok_or("weighted exposure overflow")?;
            weighted_exposure = weighted_exposure
                .checked_add(weighted)
                .ok_or("weighted exposure overflow")?;
            assets.insert(
                asset.clone(),
                AssetExposureReview {
                    filled,
                    pending_receipts,
                    worst_case,
                    native_limit: policy.max_quantity,
                    weight: policy.weight,
                    weighted_exposure: weighted,
                    native_exceeded: worst_case > policy.max_quantity,
                },
            );
        }
        Ok(PortfolioExposureReview {
            assets,
            weighted_exposure,
            weighted_limit: self.max_weighted_exposure,
            weighted_exceeded: weighted_exposure > self.max_weighted_exposure,
        })
    }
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

#[cfg(test)]
mod review_tests {
    use super::*;
    use rust_decimal_macros::dec;
    fn policy() -> PortfolioLimits {
        PortfolioLimits {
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
                (
                    "USDT".into(),
                    AssetExposureLimit {
                        max_quantity: dec!(1000),
                        weight: Decimal::ZERO,
                    },
                ),
            ]),
            max_weighted_exposure: dec!(300),
        }
    }
    #[test]
    fn review_retains_filled_pending_and_all_simultaneous_breaches() {
        let policy = policy();
        let filled = BTreeMap::from([
            ("BTC".into(), dec!(2)),
            ("ETH".into(), dec!(10)),
            ("USDT".into(), dec!(1001)),
        ]);
        let pending = BTreeMap::from([("BTC".into(), dec!(2)), ("ETH".into(), dec!(1))]);
        let review = policy.review(&filled, &pending).unwrap();
        assert_eq!(review.assets["BTC"].filled, dec!(2));
        assert_eq!(review.assets["BTC"].pending_receipts, dec!(2));
        assert_eq!(review.assets["BTC"].worst_case, dec!(4));
        assert_eq!(review.assets["ETH"].weighted_exposure, dec!(220));
        assert_eq!(review.assets["USDT"].weighted_exposure, Decimal::ZERO);
        assert!(review.assets.values().all(|a| a.native_exceeded));
        assert_eq!(review.weighted_exposure, dec!(620));
        assert!(review.weighted_exceeded);
        assert!(policy.check(&filled, &pending).is_err());
    }
    #[test]
    fn review_agrees_with_existing_check_at_exact_boundaries_and_empty_assets() {
        let policy = policy();
        for btc in 0..=4 {
            for eth in 0..=11 {
                let filled = BTreeMap::from([("BTC".into(), Decimal::from(btc))]);
                let pending = BTreeMap::from([("ETH".into(), Decimal::from(eth))]);
                let review = policy.review(&filled, &pending).unwrap();
                let check = policy.check(&filled, &pending);
                assert_eq!(
                    check.is_ok(),
                    !review.weighted_exceeded && !review.assets.values().any(|a| a.native_exceeded)
                );
                if let Ok(check) = check {
                    assert_eq!(review.weighted_exposure, check.weighted_exposure);
                    for (asset, quantity) in check.worst_case {
                        assert_eq!(review.assets[&asset].worst_case, quantity);
                    }
                }
                assert_eq!(review.assets["USDT"].worst_case, Decimal::ZERO);
            }
        }
    }
    #[test]
    fn review_refuses_unqualified_inputs_and_overflow() {
        let policy = policy();
        for invalid in [
            BTreeMap::from([("unknown".into(), Decimal::ZERO)]),
            BTreeMap::from([("BTC".into(), dec!(-1))]),
            BTreeMap::from([("BTC".into(), Decimal::MAX)]),
        ] {
            assert!(policy.review(&invalid, &BTreeMap::new()).is_err());
        }
        assert!(
            policy
                .review(
                    &BTreeMap::from([("USDT".into(), Decimal::MAX)]),
                    &BTreeMap::from([("USDT".into(), Decimal::ONE)])
                )
                .is_err()
        );
    }
}
