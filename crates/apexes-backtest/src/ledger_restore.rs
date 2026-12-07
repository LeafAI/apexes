//! F04.05: explicit, bounded Spot-ledger restore snapshots.
//!
//! `LedgerEvidence` remains read-only observation evidence. This separate
//! envelope can be built only when the complete retained fee-attribution
//! decision sequence is present and valid. It is intended for isolated
//! recovery reconstruction and comparison, not startup authorization.
use crate::{fee_evidence::FeeValuationEvidence, ledger_evidence::LedgerEvidence};
use apexes_core::Venue;
use apexes_strategy::Position;
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

use crate::observation_receipt::ObservationError;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LedgerRestoreSnapshot {
    pub version: u32,
    pub scope: Vec<(Venue, String)>,
    pub balances: Vec<(String, Decimal)>,
    pub positions: Vec<Position>,
    pub realized_pnl: Vec<(String, Decimal)>,
    /// Mandatory complete bounded attribution state, including every fee
    /// decision and retained conversion-price window.
    pub fee_valuation: FeeValuationEvidence,
}

impl LedgerRestoreSnapshot {
    /// Promote read-only evidence only when its bounded attribution history is
    /// complete. Legacy evidence and captures with an omitted decision journal
    /// are deliberately not restorable.
    pub fn from_evidence(evidence: &LedgerEvidence) -> Result<Self, ObservationError> {
        evidence.validate(&evidence.scope)?;
        let fee_valuation = evidence
            .fee_valuation
            .clone()
            .filter(|fees| fees.decisions.is_some())
            .ok_or(ObservationError::Mismatch)?;
        let snapshot = Self {
            version: 1,
            scope: evidence.scope.clone(),
            balances: evidence.balances.clone(),
            positions: evidence.positions.clone(),
            realized_pnl: evidence.realized_pnl.clone(),
            fee_valuation,
        };
        snapshot.validate(&snapshot.scope)?;
        Ok(snapshot)
    }

    /// Promote the closing ledger from a complete retained observation capture.
    /// Validate the entire capture first so a detached ledger map cannot be
    /// promoted while its cursor, records, opening ledger, or other retained
    /// fields are malformed. This still does not authenticate the capture's
    /// external source or establish account completeness.
    pub fn from_captured_observations(
        capture: &crate::observation_receipt::CapturedObservations,
    ) -> Result<Self, ObservationError> {
        capture.validate_for_recovery()?;
        let evidence = capture.ledger.as_ref().ok_or(ObservationError::Mismatch)?;
        Self::from_evidence(evidence)
    }

    pub fn validate(&self, scope: &[(Venue, String)]) -> Result<(), ObservationError> {
        if self.version != 1 || self.fee_valuation.decisions.is_none() {
            return Err(ObservationError::Mismatch);
        }
        let evidence = LedgerEvidence {
            version: self.version,
            scope: self.scope.clone(),
            balances: self.balances.clone(),
            positions: self.positions.clone(),
            realized_pnl: self.realized_pnl.clone(),
            fee_valuation: Some(self.fee_valuation.clone()),
        };
        evidence.validate(scope)
    }
}
