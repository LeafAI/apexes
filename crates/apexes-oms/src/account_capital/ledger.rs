use std::collections::{BTreeMap, BTreeSet};

use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

pub type Amounts = BTreeMap<String, Decimal>;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Reservation {
    pub strategy: String,
    pub spend_asset: String,
    pub receive_asset: String,
    /// Includes the maximum spend and every possible non-receipt fee.
    pub remaining: Amounts,
    pub fills: BTreeSet<String>,
    pub cancel_requested: bool,
    pub terminal: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExecutionDebit {
    /// Stable account-wide venue execution identity, not a local random ID.
    pub fill_id: String,
    pub spent: Decimal,
    pub received: Decimal,
    pub fees: Amounts,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum CapitalCommand {
    Reserve {
        order: Uuid,
        strategy: String,
        spend_asset: String,
        receive_asset: String,
        budget: Amounts,
    },
    Fill {
        order: Uuid,
        strategy: String,
        execution: ExecutionDebit,
    },
    RequestCancel {
        order: Uuid,
        strategy: String,
    },
    /// Authoritative terminal evidence must include the complete fill set.
    /// Cancellation request or ambiguous submit/cancel never releases funds.
    Terminal {
        order: Uuid,
        strategy: String,
        expected_fills: BTreeSet<String>,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CapitalOutcome {
    Applied,
    Refused,
    /// Authoritative execution exceeded the admitted budget or conflicted
    /// with known evidence. No further spending until audited recovery.
    Frozen,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AccountCapitalState {
    balances: Amounts,
    reservations: BTreeMap<Uuid, Reservation>,
    fills: BTreeMap<String, (Uuid, ExecutionDebit)>,
    frozen: bool,
}

fn valid_label(value: &str) -> bool {
    !value.is_empty() && value.len() <= 256 && !value.chars().any(char::is_control)
}

fn positive_amounts(values: &Amounts) -> bool {
    values.len() <= 64
        && values
            .iter()
            .all(|(asset, amount)| valid_label(asset) && *amount > Decimal::ZERO)
}

fn add(values: &mut Amounts, asset: &str, delta: Decimal) -> Option<()> {
    let next = values
        .get(asset)
        .copied()
        .unwrap_or_default()
        .checked_add(delta)?;
    if next < Decimal::ZERO {
        return None;
    }
    if next.is_zero() {
        values.remove(asset);
    } else {
        values.insert(asset.into(), next);
    }
    Some(())
}

impl AccountCapitalState {
    pub fn new(balances: Amounts) -> Result<Self, String> {
        if !positive_amounts(&balances) {
            return Err("invalid initial balances".into());
        }
        Ok(Self {
            balances,
            reservations: BTreeMap::new(),
            fills: BTreeMap::new(),
            frozen: false,
        })
    }

    pub fn balances(&self) -> &Amounts {
        &self.balances
    }

    pub fn reservations(&self) -> &BTreeMap<Uuid, Reservation> {
        &self.reservations
    }

    pub fn frozen(&self) -> bool {
        self.frozen
    }

    pub fn available(&self, asset: &str) -> Option<Decimal> {
        if self.frozen {
            return None;
        }
        let mut free = self.balances.get(asset).copied().unwrap_or_default();
        for reservation in self.reservations.values().filter(|r| !r.terminal) {
            free = free.checked_sub(
                reservation
                    .remaining
                    .get(asset)
                    .copied()
                    .unwrap_or_default(),
            )?;
        }
        (free >= Decimal::ZERO).then_some(free)
    }

    /// Mutate only after the complete transition succeeds. A malformed
    /// or over-budget authoritative fill freezes admission atomically.
    pub(crate) fn apply(&mut self, command: &CapitalCommand) -> CapitalOutcome {
        if self.frozen {
            return CapitalOutcome::Frozen;
        }
        let mut next = self.clone();
        let outcome = next.transition(command);
        match outcome {
            CapitalOutcome::Applied => *self = next,
            CapitalOutcome::Frozen => self.frozen = true,
            CapitalOutcome::Refused => {}
        }
        outcome
    }

    fn transition(&mut self, command: &CapitalCommand) -> CapitalOutcome {
        match command {
            CapitalCommand::Reserve {
                order,
                strategy,
                spend_asset,
                receive_asset,
                budget,
            } => {
                if order.is_nil()
                    || !valid_label(strategy)
                    || !valid_label(spend_asset)
                    || !valid_label(receive_asset)
                    || spend_asset == receive_asset
                    || !positive_amounts(budget)
                    || !budget.contains_key(spend_asset)
                    || self.reservations.contains_key(order)
                    || budget.iter().any(|(asset, amount)| {
                        self.available(asset).is_none_or(|free| free < *amount)
                    })
                {
                    return CapitalOutcome::Refused;
                }
                self.reservations.insert(
                    *order,
                    Reservation {
                        strategy: strategy.clone(),
                        spend_asset: spend_asset.clone(),
                        receive_asset: receive_asset.clone(),
                        remaining: budget.clone(),
                        fills: BTreeSet::new(),
                        cancel_requested: false,
                        terminal: false,
                    },
                );
            }
            CapitalCommand::Fill {
                order,
                strategy,
                execution,
            } => {
                if let Some((prior_order, prior)) = self.fills.get(&execution.fill_id) {
                    return if prior_order == order
                        && prior == execution
                        && self
                            .reservations
                            .get(order)
                            .is_some_and(|r| r.strategy == *strategy)
                    {
                        CapitalOutcome::Applied
                    } else {
                        CapitalOutcome::Frozen
                    };
                }
                let Some(reservation) = self.reservations.get_mut(order) else {
                    return CapitalOutcome::Frozen;
                };
                if reservation.strategy != *strategy
                    || reservation.terminal
                    || !valid_label(&execution.fill_id)
                    || execution.spent <= Decimal::ZERO
                    || execution.received <= Decimal::ZERO
                    || !positive_amounts(&execution.fees)
                {
                    return CapitalOutcome::Frozen;
                }
                let mut debits =
                    Amounts::from([(reservation.spend_asset.clone(), execution.spent)]);
                let mut credit = execution.received;
                for (asset, fee) in &execution.fees {
                    if asset == &reservation.receive_asset {
                        let from_receipt = credit.min(*fee);
                        credit -= from_receipt;
                        if *fee > from_receipt
                            && add(&mut debits, asset, *fee - from_receipt).is_none()
                        {
                            return CapitalOutcome::Frozen;
                        }
                    } else if add(&mut debits, asset, *fee).is_none() {
                        return CapitalOutcome::Frozen;
                    }
                }
                for (asset, amount) in debits {
                    if add(&mut reservation.remaining, &asset, -amount).is_none()
                        || add(&mut self.balances, &asset, -amount).is_none()
                    {
                        return CapitalOutcome::Frozen;
                    }
                }
                if add(&mut self.balances, &reservation.receive_asset, credit).is_none() {
                    return CapitalOutcome::Frozen;
                }
                reservation.fills.insert(execution.fill_id.clone());
                self.fills
                    .insert(execution.fill_id.clone(), (*order, execution.clone()));
            }
            CapitalCommand::RequestCancel { order, strategy } => {
                let Some(r) = self.reservations.get_mut(order) else {
                    return CapitalOutcome::Refused;
                };
                if r.strategy != *strategy || r.terminal {
                    return CapitalOutcome::Refused;
                }
                r.cancel_requested = true;
            }
            CapitalCommand::Terminal {
                order,
                strategy,
                expected_fills,
            } => {
                let Some(r) = self.reservations.get_mut(order) else {
                    return CapitalOutcome::Refused;
                };
                if r.strategy != *strategy || &r.fills != expected_fills {
                    return CapitalOutcome::Refused;
                }
                r.terminal = true;
                r.remaining.clear();
            }
        }
        CapitalOutcome::Applied
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    fn reserve(order: Uuid, strategy: &str, amount: Decimal) -> CapitalCommand {
        CapitalCommand::Reserve {
            order,
            strategy: strategy.into(),
            spend_asset: "USDT".into(),
            receive_asset: "BTC".into(),
            budget: Amounts::from([("USDT".into(), amount), ("BNB".into(), dec!(1))]),
        }
    }

    fn fill(order: Uuid, spent: Decimal) -> CapitalCommand {
        CapitalCommand::Fill {
            order,
            strategy: "alpha".into(),
            execution: ExecutionDebit {
                fill_id: "binance/BTCUSDT/123".into(),
                spent,
                received: dec!(2),
                fees: Amounts::from([
                    ("USDT".into(), dec!(1)),
                    ("BTC".into(), dec!(0.1)),
                    ("BNB".into(), dec!(0.2)),
                ]),
            },
        }
    }

    #[test]
    fn shared_reservations_hold_until_complete_authoritative_terminal() {
        let mut state = AccountCapitalState::new(Amounts::from([
            ("USDT".into(), dec!(100)),
            ("BNB".into(), dec!(2)),
        ]))
        .unwrap();
        let order = Uuid::from_u128(1);
        let other = Uuid::from_u128(2);
        assert_eq!(
            state.apply(&reserve(order, "alpha", dec!(80))),
            CapitalOutcome::Applied
        );
        assert_eq!(state.available("USDT"), Some(dec!(20)));
        assert_eq!(
            state.apply(&reserve(other, "beta", dec!(21))),
            CapitalOutcome::Refused
        );
        let execution = fill(order, dec!(40));
        assert_eq!(state.apply(&execution), CapitalOutcome::Applied);
        assert_eq!(state.balances()["USDT"], dec!(59));
        assert_eq!(state.balances()["BTC"], dec!(1.9));
        assert_eq!(state.balances()["BNB"], dec!(1.8));
        assert_eq!(state.available("USDT"), Some(dec!(20)));
        assert_eq!(state.available("BNB"), Some(dec!(1)));
        let prior = state.clone();
        assert_eq!(state.apply(&execution), CapitalOutcome::Applied);
        assert_eq!(state, prior);
        assert_eq!(
            state.apply(&CapitalCommand::RequestCancel {
                order,
                strategy: "alpha".into(),
            }),
            CapitalOutcome::Applied
        );
        assert_eq!(state.available("USDT"), Some(dec!(20)));
        let mut terminal = CapitalCommand::Terminal {
            order,
            strategy: "alpha".into(),
            expected_fills: BTreeSet::new(),
        };
        assert_eq!(state.apply(&terminal), CapitalOutcome::Refused);
        assert_eq!(state.available("USDT"), Some(dec!(20)));
        if let CapitalCommand::Terminal { expected_fills, .. } = &mut terminal {
            expected_fills.insert("binance/BTCUSDT/123".into());
        }
        assert_eq!(state.apply(&terminal), CapitalOutcome::Applied);
        assert_eq!(state.available("USDT"), Some(dec!(59)));
        assert_eq!(state.available("BNB"), Some(dec!(1.8)));
        assert_eq!(
            state.apply(&reserve(other, "beta", dec!(59))),
            CapitalOutcome::Applied
        );
        assert_eq!(state.available("USDT"), Some(Decimal::ZERO));
    }

    #[test]
    fn over_budget_authoritative_fill_freezes_without_partial_debits() {
        let mut state = AccountCapitalState::new(Amounts::from([
            ("USDT".into(), dec!(100)),
            ("BNB".into(), dec!(2)),
        ]))
        .unwrap();
        let order = Uuid::from_u128(1);
        assert_eq!(
            state.apply(&reserve(order, "alpha", dec!(80))),
            CapitalOutcome::Applied
        );
        let prior = state.clone();
        assert_eq!(state.apply(&fill(order, dec!(80))), CapitalOutcome::Frozen);
        assert_eq!(state.balances(), prior.balances());
        assert_eq!(state.reservations(), prior.reservations());
        assert!(state.frozen());
        assert_eq!(state.available("USDT"), None);
        assert_eq!(
            state.apply(&reserve(Uuid::from_u128(2), "beta", dec!(1))),
            CapitalOutcome::Frozen
        );
    }

    #[test]
    fn conflicting_fill_identity_and_late_fill_after_terminal_fail_closed() {
        let mut state = AccountCapitalState::new(Amounts::from([
            ("USDT".into(), dec!(100)),
            ("BNB".into(), dec!(2)),
        ]))
        .unwrap();
        let order = Uuid::from_u128(1);
        assert_eq!(
            state.apply(&reserve(order, "alpha", dec!(80))),
            CapitalOutcome::Applied
        );
        let mut terminal_state = state.clone();
        assert_eq!(
            terminal_state.apply(&CapitalCommand::Terminal {
                order,
                strategy: "alpha".into(),
                expected_fills: BTreeSet::new(),
            }),
            CapitalOutcome::Applied
        );
        assert_eq!(
            terminal_state.apply(&fill(order, dec!(10))),
            CapitalOutcome::Frozen
        );
        assert_eq!(state.apply(&fill(order, dec!(10))), CapitalOutcome::Applied);
        assert_eq!(state.apply(&fill(order, dec!(11))), CapitalOutcome::Frozen);
        assert!(state.frozen());
    }

    #[test]
    fn fee_asset_is_reserved_account_wide_even_with_disjoint_spend_assets() {
        let mut state = AccountCapitalState::new(Amounts::from([
            ("USDT".into(), dec!(100)),
            ("EURC".into(), dec!(100)),
            ("BNB".into(), dec!(1)),
        ]))
        .unwrap();
        assert_eq!(
            state.apply(&reserve(Uuid::from_u128(1), "alpha", dec!(50))),
            CapitalOutcome::Applied
        );
        assert_eq!(
            state.apply(&CapitalCommand::Reserve {
                order: Uuid::from_u128(2),
                strategy: "beta".into(),
                spend_asset: "EURC".into(),
                receive_asset: "ETH".into(),
                budget: Amounts::from([("EURC".into(), dec!(50)), ("BNB".into(), dec!(0.1))]),
            }),
            CapitalOutcome::Refused
        );
    }
}
