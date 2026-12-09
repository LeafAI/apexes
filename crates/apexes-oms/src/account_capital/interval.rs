//! Offline sequence interval for two independently selected capital prefixes.
//! Both prefixes are replayed and exact persisted bytes must agree. No clock,
//! exchange attribution, account mutation, or regulatory conclusion.
use super::{
    Amounts, CapitalCommand, CapitalJournalEvidence, CapitalOutcome, ExposureReport,
    JournalSelection, ReportException, persistence::invalid, report::ReportBuilder,
};
use crate::OmsError;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CapitalJournalIntervalReport {
    pub schema_version: u32,
    pub scope: String,
    /// Activity after this sequence, not including it.
    pub prior: JournalSelection,
    /// Activity through this sequence, including it.
    pub current: JournalSelection,
    pub operation_count: u64,
    pub opening: Amounts,
    pub closing: Amounts,
    pub gross_spent: Amounts,
    pub gross_received: Amounts,
    pub fees: Amounts,
    pub unique_fills: u64,
    /// Includes exact repeats of executions committed before the interval.
    pub repeated_fills: u64,
    pub applied: u64,
    pub refused: u64,
    pub frozen_operations: u64,
    pub last_applied_reconciliation_in_interval: Option<i64>,
    pub opening_working_orders: u64,
    pub closing_working_orders: u64,
    pub opening_frozen: bool,
    pub closing_frozen: bool,
    /// Includes the opening state and each following accepted state.
    /// Independent asset peaks, not a single simultaneous portfolio.
    pub exposure: Option<ExposureReport>,
    pub exceptions: Vec<ReportException>,
    pub exact_prefix_verified: bool,
    pub independent_source_provenance_verified: bool,
    pub external_exchange_reconciled: bool,
    pub regulatory_certification: bool,
    pub trading_authorization: bool,
}

impl CapitalJournalEvidence {
    /// Require separately selected old and new heads, not a prior pin
    /// inferred from the new evidence. Exact raw genesis and journal rows
    /// must extend, not just decode to semantically equivalent values.
    pub fn verify_interval(
        &self,
        current: &JournalSelection,
        prior_evidence: &Self,
        prior: &JournalSelection,
    ) -> Result<CapitalJournalIntervalReport, OmsError> {
        prior.validate()?;
        current.validate()?;
        if prior.account != current.account || prior.sequence > current.sequence {
            return Err(invalid("capital interval selection mismatch"));
        }
        let (mut state, opening_report) = prior_evidence.verified_snapshot(prior)?;
        let (closing_state, closing_report) = self.verified_snapshot(current)?;
        let offset =
            usize::try_from(prior.sequence).map_err(|_| invalid("invalid interval boundary"))?;
        if prior_evidence.genesis != self.genesis
            || self.journal.get(..offset) != Some(prior_evidence.journal.as_slice())
        {
            return Err(invalid("capital journal does not extend selected prefix"));
        }
        let mut builder =
            ReportBuilder::interval(&current.account, prior.sequence, &state).map_err(invalid)?;
        // Direct suffix replay (not subtraction of cumulative rounded flows,
        // not subtraction of cumulative maxima). Carry the prior state and
        // its linked fill identities forward for exact repeats.
        for row in &self.journal[offset..] {
            let command: CapitalCommand =
                serde_json::from_str(&row.2).map_err(|_| invalid("invalid interval command"))?;
            let expected: CapitalOutcome =
                serde_json::from_str(&row.3).map_err(|_| invalid("invalid interval outcome"))?;
            let (actual, reason) = state.apply_detailed(&command);
            if actual != expected {
                return Err(invalid("capital interval outcome mismatch"));
            }
            builder
                .record(row, &command, actual, reason, &state)
                .map_err(invalid)?;
        }
        if state != closing_state {
            return Err(invalid("capital interval closing state mismatch"));
        }
        let report = builder.finish(&state).map_err(invalid)?;
        let operation_count = u64::try_from(current.sequence - prior.sequence)
            .map_err(|_| invalid("invalid interval length"))?;
        if report.sequence != current.sequence
            || report.applied + report.refused + report.frozen_operations != operation_count
            || report.opening != opening_report.closing
            || report.closing != closing_report.closing
            || report.working_orders != closing_report.working_orders
            || report.frozen != closing_report.frozen
            || opening_report.unique_fills.checked_add(report.unique_fills)
                != Some(closing_report.unique_fills)
            || opening_report
                .repeated_fills
                .checked_add(report.repeated_fills)
                != Some(closing_report.repeated_fills)
        {
            return Err(invalid("capital interval counts or state mismatch"));
        }
        let exceptions: Vec<_> = closing_report
            .exceptions
            .iter()
            .filter(|row| row.sequence > prior.sequence)
            .cloned()
            .collect();
        if exceptions != report.exceptions {
            return Err(invalid("capital interval exception mismatch"));
        }
        Ok(CapitalJournalIntervalReport {
            schema_version: 1,
            scope: "selected_capital_journal_sequence_interval".into(),
            prior: prior.clone(),
            current: current.clone(),
            operation_count,
            opening: report.opening,
            closing: report.closing,
            gross_spent: report.gross_spent,
            gross_received: report.gross_received,
            fees: report.fees,
            unique_fills: report.unique_fills,
            repeated_fills: report.repeated_fills,
            applied: report.applied,
            refused: report.refused,
            frozen_operations: report.frozen_operations,
            last_applied_reconciliation_in_interval: report.last_applied_reconciliation,
            opening_working_orders: opening_report.working_orders,
            closing_working_orders: report.working_orders,
            opening_frozen: opening_report.frozen,
            closing_frozen: report.frozen,
            exposure: report.exposure,
            exceptions: report.exceptions,
            exact_prefix_verified: true,
            independent_source_provenance_verified: false,
            external_exchange_reconciled: false,
            regulatory_certification: false,
            trading_authorization: false,
        })
    }
}

#[cfg(test)]
mod tests;
