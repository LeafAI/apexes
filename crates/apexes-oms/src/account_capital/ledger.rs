use std::collections::{BTreeMap, BTreeSet};

use apexes_risk::portfolio::{PortfolioExposure, PortfolioExposureReview, PortfolioLimits};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::attribution::{
    AccountAttributionReview, AttributionState, StrategyAllocations, StrategyAttribution, total,
    value,
};

pub type Amounts = BTreeMap<String, Decimal>;

/// Bound on executions carried by one atomic account journal command.
pub const MAX_FILL_BATCH_SIZE: usize = 512;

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
    /// Required for an account initialized with portfolio limits.
    ReserveExposed {
        order: Uuid,
        strategy: String,
        spend_asset: String,
        receive_asset: String,
        budget: Amounts,
        max_received: Decimal,
    },
    /// Independently reconciled, complete account evidence at a quiescent
    /// boundary (all executions since genesis, all possibly working orders).
    Reconcile {
        balances: Amounts,
        working_orders: BTreeSet<Uuid>,
        fill_ids: BTreeSet<String>,
    },
    Fill {
        order: Uuid,
        strategy: String,
        execution: ExecutionDebit,
    },
    /// One authoritative order snapshot containing multiple executions.
    /// The batch is applied atomically: any conflicting or over-budget fill
    /// freezes admission without committing a partial balance update.
    FillBatch {
        order: Uuid,
        strategy: String,
        executions: Vec<ExecutionDebit>,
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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    risk: Option<ExposureState>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    attribution: Option<AttributionState>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct ExposureState {
    limits: PortfolioLimits,
    remaining_receipts: BTreeMap<Uuid, Decimal>,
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

pub(super) fn add(values: &mut Amounts, asset: &str, delta: Decimal) -> Option<()> {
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
            risk: None,
            attribution: None,
        })
    }

    pub fn new_with_limits(balances: Amounts, limits: PortfolioLimits) -> Result<Self, String> {
        let mut state = Self::new(balances)?;
        limits.check(&state.balances, &Amounts::new())?;
        state.risk = Some(ExposureState {
            limits,
            remaining_receipts: BTreeMap::new(),
        });
        Ok(state)
    }

    /// Fixed ownership partitions and common positive reference marks.
    /// All opening balances must be assigned exactly once.
    pub fn new_orchestrated(
        balances: Amounts,
        limits: PortfolioLimits,
        allocations: StrategyAllocations,
        marks: Amounts,
    ) -> Result<Self, String> {
        let mut state = Self::new_with_limits(balances, limits)?;
        if allocations.is_empty()
            || allocations.len() > 64
            || allocations
                .iter()
                .any(|(name, amounts)| !valid_label(name) || !positive_amounts(amounts))
            || total(&allocations).as_ref() != Some(&state.balances)
            || !positive_amounts(&marks)
            || marks.keys().ne(state.limits().unwrap().assets.keys())
        {
            return Err("invalid strategy allocations or reference marks".into());
        }
        state.attribution = Some(AttributionState {
            opening: allocations.clone(),
            balances: allocations,
            marks,
        });
        state.validate_attribution()?;
        Ok(state)
    }

    pub(super) fn attribution_genesis(&self) -> Option<(&StrategyAllocations, &Amounts)> {
        self.attribution.as_ref().map(|a| (&a.opening, &a.marks))
    }

    pub fn strategy_attribution(&self, strategy: &str) -> Result<StrategyAttribution, String> {
        let attribution = self
            .attribution
            .as_ref()
            .ok_or("account has no strategy partition")?;
        let orders: BTreeMap<_, _> = self
            .reservations
            .iter()
            .filter(|(_, r)| r.strategy == strategy)
            .map(|(id, r)| (*id, r.clone()))
            .collect();
        let fills = self
            .fills
            .iter()
            .filter(|(_, (order, _))| orders.contains_key(order))
            .map(|(id, fill)| (id.clone(), fill.clone()))
            .collect();
        attribution.report(strategy, orders, fills, self.frozen)
    }

    /// All strategy reports are derived from this same state, not separate
    /// database reads. Reject incomplete ownership or valuation evidence.
    pub fn attribution_review(&self) -> Result<AccountAttributionReview, String> {
        let attribution = self
            .attribution
            .as_ref()
            .ok_or("account has no strategy partition")?;
        self.validate_attribution()?;
        let opening = total(&attribution.opening).ok_or("opening sum overflow")?;
        let mut strategies = BTreeMap::new();
        let mut native_fees = Amounts::new();
        let mut reference_pnl = Decimal::ZERO;
        let mut order_count = 0usize;
        let mut fill_count = 0usize;
        for strategy in attribution.balances.keys() {
            let report = self.strategy_attribution(strategy)?;
            order_count = order_count
                .checked_add(report.orders.len())
                .ok_or("order count overflow")?;
            fill_count = fill_count
                .checked_add(report.fills.len())
                .ok_or("fill count overflow")?;
            for (asset, fee) in &report.fees {
                add(&mut native_fees, asset, *fee).ok_or("fee sum overflow")?;
            }
            reference_pnl = reference_pnl
                .checked_add(report.reference_pnl)
                .ok_or("reference P&L sum overflow")?;
            strategies.insert(strategy.clone(), report);
        }
        if order_count != self.reservations.len() || fill_count != self.fills.len() {
            return Err("incomplete order or fill attribution".into());
        }
        let account_pnl = value(&self.balances, &attribution.marks)
            .and_then(|closing| closing.checked_sub(value(&opening, &attribution.marks)?))
            .ok_or("account reference valuation unavailable")?;
        if account_pnl != reference_pnl {
            return Err("strategy reference value does not reconcile to account".into());
        }
        Ok(AccountAttributionReview {
            frozen: self.frozen,
            reference_marks: attribution.marks.clone(),
            opening,
            balances: self.balances.clone(),
            native_fees,
            reference_pnl,
            strategies,
        })
    }

    fn validate_attribution(&self) -> Result<(), String> {
        let Some(a) = &self.attribution else {
            return Ok(());
        };
        if a.opening.keys().ne(a.balances.keys())
            || total(&a.balances).as_ref() != Some(&self.balances)
            || self
                .reservations
                .values()
                .any(|r| !a.balances.contains_key(&r.strategy))
        {
            return Err("strategy balances do not reconcile to account".into());
        }
        for strategy in a.balances.keys() {
            self.strategy_attribution(strategy)?;
        }
        Ok(())
    }

    pub fn limits(&self) -> Option<&PortfolioLimits> {
        self.risk.as_ref().map(|risk| &risk.limits)
    }

    pub fn exposure(&self) -> Result<Option<PortfolioExposure>, String> {
        let Some(risk) = &self.risk else {
            return Ok(None);
        };
        let pending = self.pending_receipts(risk)?;
        risk.limits.check(&self.balances, &pending).map(Some)
    }

    /// Descriptive evidence from the existing ledger, including a frozen
    /// account. Does not grant admission or establish external completeness.
    pub fn exposure_review(&self) -> Result<Option<PortfolioExposureReview>, String> {
        let Some(risk) = &self.risk else {
            return Ok(None);
        };
        let pending = self.pending_receipts(risk)?;
        risk.limits.review(&self.balances, &pending).map(Some)
    }

    fn pending_receipts(&self, risk: &ExposureState) -> Result<Amounts, String> {
        let mut pending = Amounts::new();
        for (order, reservation) in &self.reservations {
            if reservation.terminal {
                if risk.remaining_receipts.contains_key(order) {
                    return Err("terminal order retains pending exposure".into());
                }
                continue;
            }
            let amount = risk
                .remaining_receipts
                .get(order)
                .ok_or("working order lacks pending exposure")?;
            if *amount < Decimal::ZERO
                || add(&mut pending, &reservation.receive_asset, *amount).is_none()
            {
                return Err("invalid pending exposure".into());
            }
        }
        if risk.remaining_receipts.len()
            != self.reservations.values().filter(|r| !r.terminal).count()
        {
            return Err("orphaned pending exposure".into());
        }
        Ok(pending)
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
        if self.risk.is_some() && matches!(command, CapitalCommand::Reserve { .. }) {
            return CapitalOutcome::Refused;
        }
        let mut next = self.clone();
        let mut outcome = next.transition(command);
        if outcome == CapitalOutcome::Applied
            && (next.exposure().is_err() || next.validate_attribution().is_err())
        {
            outcome = if matches!(command, CapitalCommand::ReserveExposed { .. }) {
                CapitalOutcome::Refused
            } else {
                CapitalOutcome::Frozen
            };
        }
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
                if self.attribution.is_some() {
                    let Ok(report) = self.strategy_attribution(strategy) else {
                        return CapitalOutcome::Refused;
                    };
                    if budget.iter().any(|(asset, amount)| {
                        report.available.get(asset).copied().unwrap_or_default() < *amount
                    }) {
                        return CapitalOutcome::Refused;
                    }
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
            CapitalCommand::ReserveExposed {
                order,
                strategy,
                spend_asset,
                receive_asset,
                budget,
                max_received,
            } => {
                let Some(risk) = &self.risk else {
                    return CapitalOutcome::Refused;
                };
                if *max_received <= Decimal::ZERO || !risk.limits.assets.contains_key(receive_asset)
                {
                    return CapitalOutcome::Refused;
                }
                let outcome = self.transition(&CapitalCommand::Reserve {
                    order: *order,
                    strategy: strategy.clone(),
                    spend_asset: spend_asset.clone(),
                    receive_asset: receive_asset.clone(),
                    budget: budget.clone(),
                });
                if outcome != CapitalOutcome::Applied {
                    return outcome;
                }
                self.risk
                    .as_mut()
                    .expect("risk mode is unchanged by reservation")
                    .remaining_receipts
                    .insert(*order, *max_received);
            }
            CapitalCommand::Reconcile {
                balances,
                working_orders,
                fill_ids,
            } => {
                if self.risk.is_none() {
                    return CapitalOutcome::Refused;
                }
                if balances != &self.balances
                    || working_orders
                        != &self
                            .reservations
                            .iter()
                            .filter(|(_, r)| !r.terminal)
                            .map(|(id, _)| *id)
                            .collect::<BTreeSet<_>>()
                    || fill_ids != &self.fills.keys().cloned().collect::<BTreeSet<_>>()
                {
                    return CapitalOutcome::Frozen;
                }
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
                if let Some(risk) = &mut self.risk {
                    let Some(remaining) = risk.remaining_receipts.get_mut(order) else {
                        return CapitalOutcome::Frozen;
                    };
                    let Some(next) = remaining.checked_sub(execution.received) else {
                        return CapitalOutcome::Frozen;
                    };
                    if next < Decimal::ZERO {
                        return CapitalOutcome::Frozen;
                    }
                    *remaining = next;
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
                let mut strategy_balances = match &mut self.attribution {
                    Some(a) => match a.balances.get_mut(strategy) {
                        Some(balances) => Some(balances),
                        None => return CapitalOutcome::Frozen,
                    },
                    None => None,
                };
                for (asset, amount) in debits {
                    if strategy_balances
                        .as_mut()
                        .is_some_and(|balances| add(balances, &asset, -amount).is_none())
                        || add(&mut reservation.remaining, &asset, -amount).is_none()
                        || add(&mut self.balances, &asset, -amount).is_none()
                    {
                        return CapitalOutcome::Frozen;
                    }
                }
                if strategy_balances.as_mut().is_some_and(|balances| {
                    add(balances, &reservation.receive_asset, credit).is_none()
                }) || add(&mut self.balances, &reservation.receive_asset, credit).is_none()
                {
                    return CapitalOutcome::Frozen;
                }
                reservation.fills.insert(execution.fill_id.clone());
                self.fills
                    .insert(execution.fill_id.clone(), (*order, execution.clone()));
            }
            CapitalCommand::FillBatch {
                order,
                strategy,
                executions,
            } => {
                if executions.is_empty() || executions.len() > MAX_FILL_BATCH_SIZE {
                    return CapitalOutcome::Refused;
                }
                for execution in executions {
                    let outcome = self.transition(&CapitalCommand::Fill {
                        order: *order,
                        strategy: strategy.clone(),
                        execution: execution.clone(),
                    });
                    if outcome != CapitalOutcome::Applied {
                        return outcome;
                    }
                }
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
                if let Some(risk) = &mut self.risk {
                    risk.remaining_receipts.remove(order);
                }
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
    #[test]
    fn fill_batch_commits_all_native_fees_and_deduplicates_exact_retries() {
        let mut state = AccountCapitalState::new(Amounts::from([
            ("USDT".into(), dec!(100)),
            ("BNB".into(), dec!(2)),
        ]))
        .unwrap();
        let order = Uuid::from_u128(31);
        assert_eq!(
            state.apply(&reserve(order, "alpha", dec!(80))),
            CapitalOutcome::Applied
        );
        let executions = vec![
            ExecutionDebit {
                fill_id: "venue/BTCUSDT/31".into(),
                spent: dec!(20),
                received: dec!(1),
                fees: Amounts::from([("USDT".into(), dec!(1)), ("BNB".into(), dec!(0.1))]),
            },
            ExecutionDebit {
                fill_id: "venue/BTCUSDT/32".into(),
                spent: dec!(20),
                received: dec!(1),
                fees: Amounts::from([("USDT".into(), dec!(1)), ("BNB".into(), dec!(0.1))]),
            },
        ];
        let batch = CapitalCommand::FillBatch {
            order,
            strategy: "alpha".into(),
            executions: executions.clone(),
        };
        assert_eq!(state.apply(&batch), CapitalOutcome::Applied);
        let after = state.clone();
        assert_eq!(state.apply(&batch), CapitalOutcome::Applied);
        assert_eq!(state, after);
        assert_eq!(state.balances()["USDT"], dec!(58));
        assert_eq!(state.balances()["BTC"], dec!(2));
        assert_eq!(state.balances()["BNB"], dec!(1.8));
        assert_eq!(state.reservations()[&order].fills.len(), 2);
        assert_eq!(state.available("USDT"), Some(dec!(20)));
    }

    #[test]
    fn over_budget_later_fill_freezes_batch_without_partial_debits() {
        let opening = Amounts::from([("USDT".into(), dec!(100)), ("BNB".into(), dec!(2))]);
        let mut state = AccountCapitalState::new(opening.clone()).unwrap();
        let order = Uuid::from_u128(32);
        assert_eq!(
            state.apply(&reserve(order, "alpha", dec!(50))),
            CapitalOutcome::Applied
        );
        let batch = CapitalCommand::FillBatch {
            order,
            strategy: "alpha".into(),
            executions: vec![
                ExecutionDebit {
                    fill_id: "venue/BTCUSDT/33".into(),
                    spent: dec!(10),
                    received: dec!(1),
                    fees: Amounts::new(),
                },
                ExecutionDebit {
                    fill_id: "venue/BTCUSDT/34".into(),
                    spent: dec!(45),
                    received: dec!(1),
                    fees: Amounts::new(),
                },
            ],
        };
        assert_eq!(state.apply(&batch), CapitalOutcome::Frozen);
        assert!(state.frozen());
        assert_eq!(state.balances(), &opening);
        assert!(state.reservations()[&order].fills.is_empty());
        assert_eq!(state.reservations()[&order].remaining["USDT"], dec!(50));
    }

    #[test]
    fn conflicting_fill_identity_in_batch_freezes_without_partial_debits() {
        let opening = Amounts::from([("USDT".into(), dec!(100)), ("BNB".into(), dec!(2))]);
        let mut state = AccountCapitalState::new(opening.clone()).unwrap();
        let order = Uuid::from_u128(34);
        assert_eq!(
            state.apply(&reserve(order, "alpha", dec!(50))),
            CapitalOutcome::Applied
        );
        let command = CapitalCommand::FillBatch {
            order,
            strategy: "alpha".into(),
            executions: vec![
                ExecutionDebit {
                    fill_id: "venue/BTCUSDT/conflict".into(),
                    spent: dec!(10),
                    received: dec!(1),
                    fees: Amounts::new(),
                },
                ExecutionDebit {
                    fill_id: "venue/BTCUSDT/conflict".into(),
                    spent: dec!(11),
                    received: dec!(1),
                    fees: Amounts::new(),
                },
            ],
        };
        assert_eq!(state.apply(&command), CapitalOutcome::Frozen);
        assert!(state.frozen());
        assert_eq!(state.balances(), &opening);
        assert!(state.reservations()[&order].fills.is_empty());
    }

    #[test]
    fn invalid_batch_size_is_refused_without_freezing_account() {
        let mut state = AccountCapitalState::new(Amounts::from([
            ("USDT".into(), dec!(100)),
            ("BNB".into(), dec!(2)),
        ]))
        .unwrap();
        let order = Uuid::from_u128(33);
        assert_eq!(
            state.apply(&reserve(order, "alpha", dec!(50))),
            CapitalOutcome::Applied
        );
        let command = CapitalCommand::FillBatch {
            order,
            strategy: "alpha".into(),
            executions: Vec::new(),
        };
        assert_eq!(state.apply(&command), CapitalOutcome::Refused);
        let oversized = CapitalCommand::FillBatch {
            order,
            strategy: "alpha".into(),
            executions: (0..=MAX_FILL_BATCH_SIZE)
                .map(|index| ExecutionDebit {
                    fill_id: format!("venue/BTCUSDT/{index}"),
                    spent: dec!(1),
                    received: dec!(1),
                    fees: Amounts::new(),
                })
                .collect(),
        };
        assert_eq!(state.apply(&oversized), CapitalOutcome::Refused);
        assert!(!state.frozen());
        assert_eq!(state.balances()["USDT"], dec!(100));
    }
}

#[cfg(test)]
mod portfolio_tests {
    use super::*;
    use apexes_risk::portfolio::AssetExposureLimit;
    use rust_decimal_macros::dec;

    fn state() -> AccountCapitalState {
        AccountCapitalState::new_with_limits(
            Amounts::from([("USDT".into(), dec!(100)), ("BTC".into(), dec!(1))]),
            PortfolioLimits {
                assets: BTreeMap::from([
                    (
                        "USDT".into(),
                        AssetExposureLimit {
                            max_quantity: dec!(200),
                            weight: Decimal::ZERO,
                        },
                    ),
                    (
                        "BTC".into(),
                        AssetExposureLimit {
                            max_quantity: dec!(3),
                            weight: dec!(10),
                        },
                    ),
                    (
                        "ETH".into(),
                        AssetExposureLimit {
                            max_quantity: dec!(10),
                            weight: dec!(2),
                        },
                    ),
                ]),
                max_weighted_exposure: dec!(30),
            },
        )
        .unwrap()
    }

    fn reserve(order: u128, asset: &str, received: Decimal) -> CapitalCommand {
        CapitalCommand::ReserveExposed {
            order: Uuid::from_u128(order),
            strategy: format!("strategy-{order}"),
            spend_asset: "USDT".into(),
            receive_asset: asset.into(),
            budget: Amounts::from([("USDT".into(), dec!(20))]),
            max_received: received,
        }
    }

    fn fill(received: Decimal) -> CapitalCommand {
        CapitalCommand::Fill {
            order: Uuid::from_u128(1),
            strategy: "strategy-1".into(),
            execution: ExecutionDebit {
                fill_id: "venue/BTCUSDT/1".into(),
                spent: dec!(10),
                received,
                fees: Amounts::from([("BTC".into(), dec!(0.1))]),
            },
        }
    }

    #[test]
    fn gross_pending_receipts_and_filled_balances_share_account_limits() {
        let mut state = state();
        assert_eq!(
            state.apply(&CapitalCommand::Reserve {
                order: Uuid::from_u128(99),
                strategy: "legacy".into(),
                spend_asset: "USDT".into(),
                receive_asset: "BTC".into(),
                budget: Amounts::from([("USDT".into(), dec!(1))]),
            }),
            CapitalOutcome::Refused
        );
        assert_eq!(
            state.apply(&reserve(1, "BTC", dec!(2))),
            CapitalOutcome::Applied
        );
        assert_eq!(
            state.apply(&reserve(2, "ETH", dec!(1))),
            CapitalOutcome::Refused
        );
        assert_eq!(
            state.apply(&reserve(2, "BTC", dec!(0.1))),
            CapitalOutcome::Refused
        );
        let debit = fill(dec!(1));
        assert_eq!(state.apply(&debit), CapitalOutcome::Applied);
        assert_eq!(state.apply(&debit), CapitalOutcome::Applied);
        assert_eq!(state.balances()["BTC"], dec!(1.9));
        let review = state.exposure_review().unwrap().unwrap();
        assert_eq!(review.assets["BTC"].filled, dec!(1.9));
        assert_eq!(review.assets["BTC"].pending_receipts, dec!(1));
        assert_eq!(review.assets["BTC"].worst_case, dec!(2.9));
        assert_eq!(
            review.weighted_exposure,
            state.exposure().unwrap().unwrap().weighted_exposure
        );

        assert_eq!(
            state.exposure().unwrap().unwrap().worst_case["BTC"],
            dec!(2.9)
        );
        assert_eq!(
            state.apply(&CapitalCommand::RequestCancel {
                order: Uuid::from_u128(1),
                strategy: "strategy-1".into(),
            }),
            CapitalOutcome::Applied
        );
        assert_eq!(
            state.apply(&reserve(2, "ETH", dec!(1))),
            CapitalOutcome::Refused
        );
        assert_eq!(
            state.apply(&CapitalCommand::Terminal {
                order: Uuid::from_u128(1),
                strategy: "strategy-1".into(),
                expected_fills: BTreeSet::from(["venue/BTCUSDT/1".into()]),
            }),
            CapitalOutcome::Applied
        );
        assert_eq!(
            state.apply(&reserve(2, "ETH", dec!(5))),
            CapitalOutcome::Applied
        );
        assert_eq!(
            state.exposure().unwrap().unwrap().weighted_exposure,
            dec!(29)
        );
    }

    #[test]
    fn reconciliation_disagreement_and_excess_execution_freeze() {
        let mut state = state();
        assert_eq!(
            state.apply(&reserve(1, "BTC", dec!(1))),
            CapitalOutcome::Applied
        );
        let mut excess = state.clone();
        assert_eq!(excess.apply(&fill(dec!(2))), CapitalOutcome::Frozen);
        assert_eq!(excess.balances(), state.balances());
        let evidence = CapitalCommand::Reconcile {
            balances: state.balances().clone(),
            working_orders: BTreeSet::from([Uuid::from_u128(1)]),
            fill_ids: BTreeSet::new(),
        };
        assert_eq!(state.apply(&evidence), CapitalOutcome::Applied);
        let CapitalCommand::Reconcile {
            balances, fill_ids, ..
        } = evidence
        else {
            unreachable!()
        };
        assert_eq!(
            state.apply(&CapitalCommand::Reconcile {
                balances,
                working_orders: BTreeSet::new(),
                fill_ids,
            }),
            CapitalOutcome::Frozen
        );
        assert_eq!(
            state.apply(&reserve(2, "ETH", dec!(1))),
            CapitalOutcome::Frozen
        );
    }
}
