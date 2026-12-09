//! Independently pinned local journal execution inventory. No inferred
//! exchange timestamps, venue identity, or independently authenticated fills.
use super::{
    Amounts, CapitalCommand, CapitalJournalEvidence, CapitalOutcome, ExecutionDebit,
    JournalSelection, Reservation, persistence::invalid,
};
use crate::OmsError;
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use uuid::Uuid;

/// Bound applied occurrences (including repeats), not just distinct fills.
pub const MAX_EXECUTION_OCCURRENCES: usize = 20_000;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CapitalExecutionOccurrence {
    pub sequence: i64,
    pub operation: Uuid,
    /// Zero-based index within a FillBatch; null for a single Fill.
    pub batch_index: Option<usize>,
    pub fill_id: String,
    pub repeated: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CapitalExecutionRow {
    pub order: Uuid,
    pub strategy: String,
    pub spend_asset: String,
    pub receive_asset: String,
    pub execution: ExecutionDebit,
    pub first_sequence: i64,
    pub first_operation: Uuid,
    pub first_batch_index: Option<usize>,
    pub repeat_count: u64,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CapitalExecutionFlows {
    pub unique_fills: u64,
    pub repeated_fills: u64,
    pub gross_spent: Amounts,
    pub gross_received: Amounts,
    pub fees: Amounts,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CapitalExecutionInventory {
    pub schema_version: u32,
    pub scope: String,
    pub selection: JournalSelection,
    /// First applied occurrence order, not sorted by opaque fill ID.
    pub executions: Vec<CapitalExecutionRow>,
    /// All applied fill occurrences in original journal/batch order.
    pub occurrences: Vec<CapitalExecutionOccurrence>,
    pub total: CapitalExecutionFlows,
    pub by_strategy: BTreeMap<String, CapitalExecutionFlows>,
    pub frozen: bool,
    pub non_applied_operations: u64,
    pub exact_local_flow_totals_match: bool,
    pub external_execution_identity_verified: bool,
    pub external_venue_reconciled: bool,
    pub regulatory_certification: bool,
    pub trading_authorization: bool,
}

// Refuse rounding, even if the existing native aggregate happens to round
// to the same value. A bounded u128 intermediate may conservatively refuse
// an otherwise representable result; never emit a partial amount.
fn exact_add(left: Decimal, right: Decimal) -> Option<Decimal> {
    let a = left.normalize();
    let b = right.normalize();
    let scale = a.scale().max(b.scale());
    let lhs = u128::try_from(a.mantissa())
        .ok()?
        .checked_mul(10u128.checked_pow(scale - a.scale())?)?;
    let rhs = u128::try_from(b.mantissa())
        .ok()?
        .checked_mul(10u128.checked_pow(scale - b.scale())?)?;
    let mut sum = lhs.checked_add(rhs)?;
    let mut scale = scale;
    while scale > 0 && sum.is_multiple_of(10) {
        sum /= 10;
        scale -= 1;
    }
    if sum > (1u128 << 96) - 1 {
        return None;
    }
    Some(Decimal::from_parts(
        sum as u32,
        (sum >> 32) as u32,
        (sum >> 64) as u32,
        false,
        scale,
    ))
}

fn accumulate(amounts: &mut Amounts, asset: &str, amount: Decimal) -> Result<(), OmsError> {
    let entry = amounts.entry(asset.into()).or_default();
    *entry = exact_add(*entry, amount)
        .ok_or_else(|| invalid("execution inventory exact amount exceeds capacity"))?;
    Ok(())
}

impl CapitalExecutionFlows {
    fn record(&mut self, row: &CapitalExecutionRow, repeated: bool) -> Result<(), OmsError> {
        if repeated {
            self.repeated_fills += 1;
        } else {
            self.unique_fills += 1;
            accumulate(&mut self.gross_spent, &row.spend_asset, row.execution.spent)?;
            accumulate(
                &mut self.gross_received,
                &row.receive_asset,
                row.execution.received,
            )?;
            for (asset, fee) in &row.execution.fees {
                accumulate(&mut self.fees, asset, *fee)?;
            }
        }
        Ok(())
    }
}

#[derive(Default)]
struct InventoryBuilder {
    rows: Vec<CapitalExecutionRow>,
    occurrences: Vec<CapitalExecutionOccurrence>,
    by_id: BTreeMap<String, usize>,
    total: CapitalExecutionFlows,
    by_strategy: BTreeMap<String, CapitalExecutionFlows>,
}

impl InventoryBuilder {
    fn record(
        &mut self,
        occurrence: CapitalExecutionOccurrence,
        order: Uuid,
        reservation: &Reservation,
        execution: ExecutionDebit,
    ) -> Result<(), OmsError> {
        if self.occurrences.len() >= MAX_EXECUTION_OCCURRENCES {
            return Err(invalid("execution inventory occurrence capacity exceeded"));
        }
        let mut occurrence = occurrence;
        let index = if let Some(index) = self.by_id.get(&execution.fill_id).copied() {
            let row = &mut self.rows[index];
            if row.order != order
                || row.strategy != reservation.strategy
                || row.execution != execution
            {
                return Err(invalid("applied execution inventory identity conflict"));
            }
            occurrence.repeated = true;
            row.repeat_count += 1;
            index
        } else {
            let index = self.rows.len();
            self.by_id.insert(execution.fill_id.clone(), index);
            self.rows.push(CapitalExecutionRow {
                order,
                strategy: reservation.strategy.clone(),
                spend_asset: reservation.spend_asset.clone(),
                receive_asset: reservation.receive_asset.clone(),
                execution,
                first_sequence: occurrence.sequence,
                first_operation: occurrence.operation,
                first_batch_index: occurrence.batch_index,
                repeat_count: 0,
            });
            index
        };
        let row = &self.rows[index];
        self.total.record(row, occurrence.repeated)?;
        self.by_strategy
            .entry(row.strategy.clone())
            .or_default()
            .record(row, occurrence.repeated)?;
        self.occurrences.push(occurrence);
        Ok(())
    }
}

impl CapitalJournalEvidence {
    /// Verify the complete selected prefix, then independently enumerate only
    /// committed executions. Refused/frozen commands (including entire failed
    /// atomic batches) never contribute an execution or fee. The terminal
    /// state retains immutable order and fill identities, even after release.
    pub fn verify_execution_inventory(
        &self,
        selected: &JournalSelection,
    ) -> Result<CapitalExecutionInventory, OmsError> {
        let (state, report) = self.verified_snapshot(selected)?;
        let mut builder = InventoryBuilder::default();
        for (sequence, operation, command, outcome) in &self.journal {
            let outcome: CapitalOutcome =
                serde_json::from_str(outcome).map_err(|_| invalid("invalid retained outcome"))?;
            if outcome != CapitalOutcome::Applied {
                continue;
            }
            let command: CapitalCommand =
                serde_json::from_str(command).map_err(|_| invalid("invalid retained command"))?;
            let (order, strategy, executions, batch) = match command {
                CapitalCommand::Fill {
                    order,
                    strategy,
                    execution,
                } => (order, strategy, vec![execution], false),
                CapitalCommand::FillBatch {
                    order,
                    strategy,
                    executions,
                } => (order, strategy, executions, true),
                _ => continue,
            };
            let reservation = state
                .reservations()
                .get(&order)
                .ok_or_else(|| invalid("missing retained reservation"))?;
            if reservation.strategy != strategy {
                return Err(invalid("retained reservation strategy mismatch"));
            }
            for (index, execution) in executions.into_iter().enumerate() {
                if state.retained_fills().get(&execution.fill_id)
                    != Some(&(order, execution.clone()))
                    || !reservation.fills.contains(&execution.fill_id)
                {
                    return Err(invalid("retained execution membership mismatch"));
                }
                let occurrence = CapitalExecutionOccurrence {
                    sequence: *sequence,
                    operation: *operation,
                    batch_index: batch.then_some(index),
                    fill_id: execution.fill_id.clone(),
                    repeated: false,
                };
                builder.record(occurrence, order, reservation, execution)?;
            }
        }
        let total = &builder.total;
        if builder.rows.len() != state.retained_fills().len()
            || total.unique_fills != report.unique_fills
            || total.repeated_fills != report.repeated_fills
            || total.gross_spent != report.gross_spent
            || total.gross_received != report.gross_received
            || total.fees != report.fees
        {
            return Err(invalid(
                "execution inventory does not reconcile to native report",
            ));
        }
        Ok(CapitalExecutionInventory {
            schema_version: 1,
            scope: "selected_capital_journal_execution_inventory".into(),
            selection: selected.clone(),
            executions: builder.rows,
            occurrences: builder.occurrences,
            total: builder.total,
            by_strategy: builder.by_strategy,
            frozen: report.frozen,
            non_applied_operations: report.refused + report.frozen_operations,
            exact_local_flow_totals_match: true,
            external_execution_identity_verified: false,
            external_venue_reconciled: false,
            regulatory_certification: false,
            trading_authorization: false,
        })
    }
}

#[cfg(test)]
mod tests;
