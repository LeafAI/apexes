//! Native capital encumbrance evidence from one account ledger state.
use super::{AccountCapitalState, AccountCapitalStore, Amounts};
use crate::OmsError;
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AssetCapitalReview {
    pub balance: Decimal,
    pub reserved: Decimal,
    pub cancel_pending_reserved: Decimal,
    /// Descriptive arithmetic only; absent when the account is frozen.
    pub unencumbered: Option<Decimal>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AccountCapitalReview {
    pub frozen: bool,
    pub assets: BTreeMap<String, AssetCapitalReview>,
    pub reserved_by_strategy: BTreeMap<String, Amounts>,
    pub cancel_pending_by_strategy: BTreeMap<String, Amounts>,
    pub working_orders: usize,
    pub cancel_pending_orders: usize,
}

impl AccountCapitalState {
    /// The ledger's remaining budgets, not inferred exchange reservations.
    /// Cancellation requests continue to encumber funds until terminal evidence.
    pub fn capital_review(&self) -> Result<AccountCapitalReview, String> {
        let mut reserved = Amounts::new();
        let mut cancel_pending = Amounts::new();
        let mut by_strategy = BTreeMap::<String, Amounts>::new();
        let mut cancel_by_strategy = BTreeMap::<String, Amounts>::new();
        let mut working_orders = 0;
        let mut cancel_pending_orders = 0;
        for reservation in self.reservations().values() {
            if reservation.terminal {
                if !reservation.remaining.is_empty() {
                    return Err("terminal reservation retains capital".into());
                }
                continue;
            }
            working_orders += 1;
            if reservation.cancel_requested {
                cancel_pending_orders += 1;
            }
            for (asset, amount) in &reservation.remaining {
                if *amount <= Decimal::ZERO {
                    return Err("invalid retained budget".into());
                }
                super::ledger::add(&mut reserved, asset, *amount)
                    .ok_or("reserved amount overflow")?;
                super::ledger::add(
                    by_strategy.entry(reservation.strategy.clone()).or_default(),
                    asset,
                    *amount,
                )
                .ok_or("strategy reservation overflow")?;
                if reservation.cancel_requested {
                    super::ledger::add(&mut cancel_pending, asset, *amount)
                        .ok_or("cancel pending amount overflow")?;
                    super::ledger::add(
                        cancel_by_strategy
                            .entry(reservation.strategy.clone())
                            .or_default(),
                        asset,
                        *amount,
                    )
                    .ok_or("strategy cancel pending overflow")?;
                }
            }
        }
        let mut assets = BTreeMap::new();
        for asset in self.balances().keys().chain(reserved.keys()) {
            let balance = self.balances().get(asset).copied().unwrap_or_default();
            let held = reserved.get(asset).copied().unwrap_or_default();
            let pending = cancel_pending.get(asset).copied().unwrap_or_default();
            let free = balance
                .checked_sub(held)
                .filter(|n| *n >= Decimal::ZERO)
                .ok_or("reserved capital exceeds balance")?;
            if pending > held {
                return Err("cancel pending exceeds reserved capital".into());
            }
            assets.insert(
                asset.clone(),
                AssetCapitalReview {
                    balance,
                    reserved: held,
                    cancel_pending_reserved: pending,
                    unencumbered: (!self.frozen()).then_some(free),
                },
            );
        }
        Ok(AccountCapitalReview {
            frozen: self.frozen(),
            assets,
            reserved_by_strategy: by_strategy,
            cancel_pending_by_strategy: cancel_by_strategy,
            working_orders,
            cancel_pending_orders,
        })
    }
}

impl AccountCapitalStore {
    /// Replay-verified historical snapshot. No dispatch or capital authority.
    pub async fn capital_review(&self, account: &str) -> Result<AccountCapitalReview, OmsError> {
        self.verify(account)
            .await?
            .capital_review()
            .map_err(|reason| OmsError::InvalidRow { reason })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::account_capital::{CapitalCommand, CapitalOutcome, ExecutionDebit};
    use rust_decimal_macros::dec;
    use uuid::Uuid;
    #[test]
    fn review_distinguishes_cancel_pending_and_frozen_capital() {
        let mut state = AccountCapitalState::new(Amounts::from([
            ("USDT".into(), dec!(100)),
            ("BNB".into(), dec!(2)),
        ]))
        .unwrap();
        let order = Uuid::from_u128(1);
        assert_eq!(
            state.apply(&CapitalCommand::Reserve {
                order,
                strategy: "alpha".into(),
                spend_asset: "USDT".into(),
                receive_asset: "BTC".into(),
                budget: Amounts::from([("USDT".into(), dec!(80)), ("BNB".into(), dec!(1))])
            }),
            CapitalOutcome::Applied
        );
        assert_eq!(
            state.apply(&CapitalCommand::RequestCancel {
                order,
                strategy: "alpha".into()
            }),
            CapitalOutcome::Applied
        );
        let report = state.capital_review().unwrap();
        assert_eq!(report.assets["USDT"].unencumbered, Some(dec!(20)));
        assert_eq!(report.assets["BNB"].cancel_pending_reserved, dec!(1));
        assert_eq!(report.cancel_pending_by_strategy["alpha"]["USDT"], dec!(80));
        assert_eq!(report.working_orders, 1);
        assert_eq!(report.cancel_pending_orders, 1);
        let bad = CapitalCommand::Fill {
            order,
            strategy: "alpha".into(),
            execution: ExecutionDebit {
                fill_id: "invalid-budget".into(),
                spent: dec!(81),
                received: dec!(1),
                fees: Amounts::new(),
            },
        };
        assert_eq!(state.apply(&bad), CapitalOutcome::Frozen);
        let frozen = state.capital_review().unwrap();
        assert!(frozen.frozen);
        assert_eq!(frozen.assets["USDT"].reserved, dec!(80));
        assert_eq!(frozen.assets["USDT"].unencumbered, None);
        assert_eq!(frozen.reserved_by_strategy, report.reserved_by_strategy);
    }
}
