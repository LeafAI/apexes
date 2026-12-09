//! Read-only, genesis-to-head reporting for the opt-in capital journal.
//! Amounts remain in native assets; no inferred exchange activity.

use std::collections::BTreeSet;

use apexes_risk::portfolio::{PortfolioExposure, PortfolioLimits};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use super::{AccountCapitalState, Amounts, CapitalCommand, CapitalOutcome, CapitalRefusalReason};

/// Bounded full-prefix report; never silently truncate a journal.
pub const MAX_REPORT_OPERATIONS: i64 = 10_000;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReportException {
    pub sequence: i64,
    pub operation: Uuid,
    pub command: String,
    pub outcome: CapitalOutcome,
    /// Deterministic local replay classification; never an exchange reason.
    pub refusal_reason: Option<CapitalRefusalReason>,
    /// True only for the first transition into the frozen state.
    pub newly_frozen: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExposureReport {
    pub policy: PortfolioLimits,
    pub closing: PortfolioExposure,
    /// Independent maxima per asset, not one simultaneous portfolio.
    pub peak_native: Amounts,
    pub peak_weighted: Decimal,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PostTradeReport {
    pub schema_version: u32,
    pub account: String,
    pub sequence: i64,
    /// Digest of exact persisted genesis and ordered operation evidence.
    pub journal_sha256: String,
    pub opening: Amounts,
    pub closing: Amounts,
    pub gross_spent: Amounts,
    pub gross_received: Amounts,
    pub fees: Amounts,
    pub unique_fills: u64,
    pub repeated_fills: u64,
    pub applied: u64,
    pub refused: u64,
    pub frozen_operations: u64,
    pub last_applied_reconciliation: Option<i64>,
    pub working_orders: u64,
    pub frozen: bool,
    pub exposure: Option<ExposureReport>,
    pub exceptions: Vec<ReportException>,
}

pub(super) struct ReportBuilder {
    report: PostTradeReport,
    digest: Sha256,
    fills: BTreeSet<String>,
    was_frozen: bool,
}

fn accumulate(amounts: &mut Amounts, asset: &str, amount: Decimal) -> Result<(), String> {
    let entry = amounts.entry(asset.into()).or_default();
    *entry = entry.checked_add(amount).ok_or("report amount overflow")?;
    Ok(())
}

fn command_name(command: &CapitalCommand) -> &'static str {
    match command {
        CapitalCommand::Reserve { .. } => "reserve",
        CapitalCommand::ReserveExposed { .. } => "reserve_exposed",
        CapitalCommand::Reconcile { .. } => "reconcile",
        CapitalCommand::Fill { .. } => "fill",
        CapitalCommand::FillBatch { .. } => "fill_batch",
        CapitalCommand::RequestCancel { .. } => "request_cancel",
        CapitalCommand::Terminal { .. } => "terminal",
    }
}

impl ReportBuilder {
    pub(super) fn new(
        account: &str,
        genesis: &str,
        initial: &AccountCapitalState,
    ) -> Result<Self, String> {
        let exposure = match (initial.limits(), initial.exposure()?) {
            (Some(policy), Some(closing)) => Some(ExposureReport {
                policy: policy.clone(),
                peak_native: closing.worst_case.clone(),
                peak_weighted: closing.weighted_exposure,
                closing,
            }),
            (None, None) => None,
            _ => return Err("missing exposure policy".into()),
        };
        let mut builder = Self {
            report: PostTradeReport {
                schema_version: 2,
                account: account.into(),
                sequence: 0,
                journal_sha256: String::new(),
                opening: initial.balances().clone(),
                closing: Amounts::new(),
                gross_spent: Amounts::new(),
                gross_received: Amounts::new(),
                fees: Amounts::new(),
                unique_fills: 0,
                repeated_fills: 0,
                applied: 0,
                refused: 0,
                frozen_operations: 0,
                last_applied_reconciliation: None,
                working_orders: 0,
                frozen: false,
                exposure,
                exceptions: Vec::new(),
            },
            digest: Sha256::new(),
            fills: BTreeSet::new(),
            was_frozen: false,
        };
        builder.hash(b"apexes-post-trade-report-v1");
        builder.hash(account.as_bytes());
        builder.hash(genesis.as_bytes());
        Ok(builder)
    }

    /// The start state is independently reconstructed from the selected
    /// prior prefix. Seed already-applied fill IDs, not their gross flows.
    /// The internal suffix digest is never exported as a full journal pin.
    pub(super) fn interval(
        account: &str,
        sequence: i64,
        initial: &AccountCapitalState,
    ) -> Result<Self, String> {
        let mut builder = Self::new(account, "", initial)?;
        builder.report.sequence = sequence;
        builder.was_frozen = initial.frozen();
        builder.fills = initial
            .reservations()
            .values()
            .flat_map(|reservation| reservation.fills.iter().cloned())
            .collect();
        Ok(builder)
    }

    fn hash(&mut self, bytes: &[u8]) {
        self.digest.update((bytes.len() as u64).to_be_bytes());
        self.digest.update(bytes);
    }

    fn record_execution(
        &mut self,
        order: Uuid,
        execution: &super::ExecutionDebit,
        state: &AccountCapitalState,
    ) -> Result<(), String> {
        if self.fills.insert(execution.fill_id.clone()) {
            let reservation = state
                .reservations()
                .get(&order)
                .ok_or("applied fill lacks reservation")?;
            accumulate(
                &mut self.report.gross_spent,
                &reservation.spend_asset,
                execution.spent,
            )?;
            accumulate(
                &mut self.report.gross_received,
                &reservation.receive_asset,
                execution.received,
            )?;
            for (asset, fee) in &execution.fees {
                accumulate(&mut self.report.fees, asset, *fee)?;
            }
            self.report.unique_fills += 1;
        } else {
            self.report.repeated_fills += 1;
        }
        Ok(())
    }

    pub(super) fn record(
        &mut self,
        row: &(i64, Uuid, String, String),
        command: &CapitalCommand,
        outcome: CapitalOutcome,
        refusal_reason: Option<CapitalRefusalReason>,
        state: &AccountCapitalState,
    ) -> Result<(), String> {
        let (sequence, operation, raw_command, raw_outcome) = row;
        self.hash(&sequence.to_be_bytes());
        self.hash(operation.as_bytes());
        self.hash(raw_command.as_bytes());
        self.hash(raw_outcome.as_bytes());
        self.report.sequence = *sequence;
        match outcome {
            CapitalOutcome::Applied => {
                self.report.applied += 1;
                match command {
                    CapitalCommand::Fill {
                        order, execution, ..
                    } => self.record_execution(*order, execution, state)?,
                    CapitalCommand::FillBatch {
                        order, executions, ..
                    } => {
                        for execution in executions {
                            self.record_execution(*order, execution, state)?;
                        }
                    }
                    CapitalCommand::Reconcile { .. } => {
                        self.report.last_applied_reconciliation = Some(*sequence);
                    }
                    _ => {}
                }
            }
            CapitalOutcome::Refused => self.report.refused += 1,
            CapitalOutcome::Frozen => self.report.frozen_operations += 1,
        }
        if outcome != CapitalOutcome::Applied {
            self.report.exceptions.push(ReportException {
                sequence: *sequence,
                operation: *operation,
                command: command_name(command).into(),
                outcome,
                refusal_reason,
                newly_frozen: state.frozen() && !self.was_frozen,
            });
        }
        self.was_frozen = state.frozen();
        if let Some(exposure) = &mut self.report.exposure {
            let current = state.exposure()?.ok_or("missing replay exposure")?;
            for (asset, amount) in &current.worst_case {
                let peak = exposure.peak_native.entry(asset.clone()).or_default();
                *peak = (*peak).max(*amount);
            }
            exposure.peak_weighted = exposure.peak_weighted.max(current.weighted_exposure);
            exposure.closing = current;
        }
        Ok(())
    }

    pub(super) fn finish(mut self, state: &AccountCapitalState) -> Result<PostTradeReport, String> {
        let report = &mut self.report;
        let assets: BTreeSet<_> = report
            .opening
            .keys()
            .chain(report.gross_received.keys())
            .chain(report.gross_spent.keys())
            .chain(report.fees.keys())
            .chain(state.balances().keys())
            .collect();
        for asset in assets {
            let amount = |values: &Amounts| values.get(asset).copied().unwrap_or_default();
            let closing = amount(&report.opening)
                .checked_add(amount(&report.gross_received))
                .and_then(|n| n.checked_sub(amount(&report.gross_spent)))
                .and_then(|n| n.checked_sub(amount(&report.fees)))
                .ok_or("report balance overflow")?;
            if closing != amount(state.balances()) {
                return Err("execution totals do not reconcile to closing balances".into());
            }
        }
        let linked_fills: BTreeSet<_> = state
            .reservations()
            .values()
            .flat_map(|r| r.fills.iter().cloned())
            .collect();
        if linked_fills != self.fills {
            return Err("report fill identities do not reconcile".into());
        }
        report.closing = state.balances().clone();
        report.working_orders = state
            .reservations()
            .values()
            .filter(|r| !r.terminal)
            .count() as u64;
        report.frozen = state.frozen();
        report.journal_sha256 = format!("{:x}", self.digest.finalize());
        Ok(self.report)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::account_capital::ExecutionDebit;
    use rust_decimal_macros::dec;

    fn apply_and_record(
        builder: &mut ReportBuilder,
        state: &mut AccountCapitalState,
        sequence: i64,
        command: &CapitalCommand,
    ) {
        let (outcome, refusal_reason) = state.apply_detailed(command);
        let row = (
            sequence,
            Uuid::from_u128(sequence as u128),
            serde_json::to_string(command).unwrap(),
            serde_json::to_string(&outcome).unwrap(),
        );
        builder
            .record(&row, command, outcome, refusal_reason, state)
            .unwrap();
    }

    #[test]
    fn report_exposes_deterministic_refusal_reasons_without_claiming_exchange_causes() {
        let initial = AccountCapitalState::new(Amounts::from([
            ("USDT".into(), dec!(100)),
            ("BNB".into(), dec!(2)),
        ]))
        .unwrap();
        let genesis = serde_json::to_string(&initial).unwrap();
        let mut state = initial.clone();
        let mut builder = ReportBuilder::new("refusal-report", &genesis, &initial).unwrap();
        let reserve = CapitalCommand::Reserve {
            order: Uuid::from_u128(501),
            strategy: "alpha".into(),
            spend_asset: "USDT".into(),
            receive_asset: "BTC".into(),
            budget: Amounts::from([("USDT".into(), dec!(80))]),
        };
        apply_and_record(&mut builder, &mut state, 1, &reserve);
        let insufficient = CapitalCommand::Reserve {
            order: Uuid::from_u128(502),
            strategy: "beta".into(),
            spend_asset: "USDT".into(),
            receive_asset: "ETH".into(),
            budget: Amounts::from([("USDT".into(), dec!(21))]),
        };
        apply_and_record(&mut builder, &mut state, 2, &insufficient);
        let invalid = CapitalCommand::Reserve {
            order: Uuid::from_u128(503),
            strategy: "beta".into(),
            spend_asset: "USDT".into(),
            receive_asset: "USDT".into(),
            budget: Amounts::from([("USDT".into(), dec!(1))]),
        };
        apply_and_record(&mut builder, &mut state, 3, &invalid);
        let unknown_cancel = CapitalCommand::RequestCancel {
            order: Uuid::from_u128(999),
            strategy: "missing".into(),
        };
        apply_and_record(&mut builder, &mut state, 4, &unknown_cancel);
        let mismatch = CapitalCommand::Terminal {
            order: Uuid::from_u128(501),
            strategy: "alpha".into(),
            expected_fills: BTreeSet::from(["not-recorded".into()]),
        };
        apply_and_record(&mut builder, &mut state, 5, &mismatch);

        let report = builder.finish(&state).unwrap();
        assert_eq!(report.schema_version, 2);
        assert_eq!(report.refused, 4);
        assert_eq!(report.exceptions.len(), 4);
        let wire = serde_json::to_value(&report.exceptions[0]).unwrap();
        assert_eq!(wire["refusal_reason"], "insufficient_available_balance");
        assert_eq!(
            report
                .exceptions
                .iter()
                .map(|e| e.refusal_reason)
                .collect::<Vec<_>>(),
            vec![
                Some(CapitalRefusalReason::InsufficientAvailableBalance),
                Some(CapitalRefusalReason::InvalidReservation),
                Some(CapitalRefusalReason::UnknownOrder),
                Some(CapitalRefusalReason::TerminalEvidenceMismatch),
            ]
        );
        assert!(report.exceptions.iter().all(|exception| {
            exception.outcome == CapitalOutcome::Refused && !exception.newly_frozen
        }));
    }

    #[test]
    fn report_reconciles_atomic_fill_batches_and_exact_retries() {
        let initial = AccountCapitalState::new(Amounts::from([
            ("USDT".into(), dec!(100)),
            ("BNB".into(), dec!(2)),
        ]))
        .unwrap();
        let genesis = serde_json::to_string(&initial).unwrap();
        let mut state = initial.clone();
        let mut builder = ReportBuilder::new("report-account", &genesis, &initial).unwrap();
        let order = Uuid::from_u128(90);
        let reserve = CapitalCommand::Reserve {
            order,
            strategy: "alpha".into(),
            spend_asset: "USDT".into(),
            receive_asset: "BTC".into(),
            budget: Amounts::from([("USDT".into(), dec!(80)), ("BNB".into(), dec!(1))]),
        };
        apply_and_record(&mut builder, &mut state, 1, &reserve);
        let batch = CapitalCommand::FillBatch {
            order,
            strategy: "alpha".into(),
            executions: vec![
                ExecutionDebit {
                    fill_id: "venue/BTCUSDT/90".into(),
                    spent: dec!(20),
                    received: dec!(1),
                    fees: Amounts::from([("USDT".into(), dec!(1)), ("BNB".into(), dec!(0.1))]),
                },
                ExecutionDebit {
                    fill_id: "venue/BTCUSDT/91".into(),
                    spent: dec!(20),
                    received: dec!(1),
                    fees: Amounts::from([("USDT".into(), dec!(1)), ("BNB".into(), dec!(0.1))]),
                },
            ],
        };
        apply_and_record(&mut builder, &mut state, 2, &batch);
        apply_and_record(&mut builder, &mut state, 3, &batch);

        let report = builder.finish(&state).unwrap();
        assert_eq!(report.unique_fills, 2);
        assert_eq!(report.repeated_fills, 2);
        assert_eq!(report.gross_spent["USDT"], dec!(40));
        assert_eq!(report.gross_received["BTC"], dec!(2));
        assert_eq!(report.fees["USDT"], dec!(2));
        assert_eq!(report.fees["BNB"], dec!(0.2));
        assert_eq!(report.closing["USDT"], dec!(58));
        assert_eq!(report.closing["BTC"], dec!(2));
        assert_eq!(report.closing["BNB"], dec!(1.8));
        assert_eq!(report.working_orders, 1);
    }
}
