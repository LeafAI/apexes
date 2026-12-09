use std::collections::{BTreeMap, BTreeSet};

use apexes_risk::portfolio::{PortfolioExposure, PortfolioExposureReview, PortfolioLimits};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::attribution::{
    AccountAttributionReview, AttributionState, StrategyAllocations, StrategyAttribution, total,
    value,
};
use super::refusal::CapitalRefusalReason;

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
    #[serde(skip)]
    last_refusal_reason: Option<CapitalRefusalReason>,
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
            last_refusal_reason: None,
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

    pub(super) fn retained_fills(&self) -> &BTreeMap<String, (Uuid, ExecutionDebit)> {
        &self.fills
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
        self.apply_detailed(command).0
    }

    pub(super) fn apply_detailed(
        &mut self,
        command: &CapitalCommand,
    ) -> (CapitalOutcome, Option<CapitalRefusalReason>) {
        if self.frozen {
            return (CapitalOutcome::Frozen, None);
        }
        if self.risk.is_some() && matches!(command, CapitalCommand::Reserve { .. }) {
            return (
                CapitalOutcome::Refused,
                Some(CapitalRefusalReason::PortfolioPolicyRequiresExposedReservation),
            );
        }
        let mut next = self.clone();
        next.last_refusal_reason = None;
        let mut outcome = next.transition(command);
        if outcome == CapitalOutcome::Applied
            && (next.exposure().is_err() || next.validate_attribution().is_err())
        {
            outcome = if matches!(command, CapitalCommand::ReserveExposed { .. }) {
                next.last_refusal_reason = Some(if next.exposure().is_err() {
                    CapitalRefusalReason::ExposureLimitExceeded
                } else {
                    CapitalRefusalReason::AttributionInvariantViolation
                });
                CapitalOutcome::Refused
            } else {
                CapitalOutcome::Frozen
            };
        }
        let refusal = next.last_refusal_reason;
        match outcome {
            CapitalOutcome::Applied => *self = next,
            CapitalOutcome::Frozen => self.frozen = true,
            CapitalOutcome::Refused => {}
        }
        (outcome, refusal)
    }

    fn refuse(&mut self, reason: CapitalRefusalReason) -> CapitalOutcome {
        self.last_refusal_reason = Some(reason);
        CapitalOutcome::Refused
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
                {
                    return self.refuse(CapitalRefusalReason::InvalidReservation);
                }
                if budget
                    .iter()
                    .any(|(asset, amount)| self.available(asset).is_none_or(|free| free < *amount))
                {
                    return self.refuse(CapitalRefusalReason::InsufficientAvailableBalance);
                }
                if self.attribution.is_some() {
                    let Ok(report) = self.strategy_attribution(strategy) else {
                        return self.refuse(CapitalRefusalReason::StrategyAllocationUnavailable);
                    };
                    if budget.iter().any(|(asset, amount)| {
                        report.available.get(asset).copied().unwrap_or_default() < *amount
                    }) {
                        return self.refuse(CapitalRefusalReason::StrategyBudgetExceeded);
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
                    return self.refuse(CapitalRefusalReason::MissingPortfolioPolicy);
                };
                if *max_received <= Decimal::ZERO || !risk.limits.assets.contains_key(receive_asset)
                {
                    return self.refuse(CapitalRefusalReason::InvalidExposureLimit);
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
                    return self
                        .refuse(CapitalRefusalReason::ReconciliationRequiresPortfolioPolicy);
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
                    return self.refuse(CapitalRefusalReason::EmptyOrOversizedFillBatch);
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
                    return self.refuse(CapitalRefusalReason::UnknownOrder);
                };
                if r.strategy != *strategy || r.terminal {
                    return self.refuse(CapitalRefusalReason::CancelNotAllowed);
                }
                r.cancel_requested = true;
            }
            CapitalCommand::Terminal {
                order,
                strategy,
                expected_fills,
            } => {
                let Some(r) = self.reservations.get_mut(order) else {
                    return self.refuse(CapitalRefusalReason::UnknownOrder);
                };
                if r.strategy != *strategy || &r.fills != expected_fills {
                    return self.refuse(CapitalRefusalReason::TerminalEvidenceMismatch);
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
#[path = "ledger/tests.rs"]
mod tests;
