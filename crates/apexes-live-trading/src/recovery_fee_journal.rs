//! Read-only selected journal qualification. No recovery admission or mutation.
use crate::{
    ClosingFeeMarkEvidence, CoherentInspectionError, CoherentRecoverySelection,
    FeeOwnershipSelection, LedgerContinuityError, ObservationEvidenceError,
    recovery_fee_reference::{FeeReferenceReceipt, FeeReferenceSelection},
};
use apexes_backtest::observation_receipt::CapturedObservations;
use apexes_core::{Fill, Instrument};
use apexes_oms::{CoherentRecoverySnapshot, OrderStore};

/// Independently selected reference and wallet inputs; the actual journal
/// and ledger are loaded from the previously selected committed boundary.
pub struct SelectedFeeJournalEvidence<'a> {
    pub reference: &'a FeeReferenceReceipt,
    pub selection: FeeReferenceSelection<'a>,
    pub source_bytes: &'a [u8],
    pub ownership: FeeOwnershipSelection<'a>,
    pub conversion_scope: &'a crate::ConversionScopeEvidence,
    pub observations: &'a crate::ObservationBoundaryEvidence,
}

struct FeeJournal {
    snapshot: CoherentRecoverySnapshot,
    capture: CapturedObservations,
    fills: Vec<Fill>,
}

impl CoherentRecoverySelection {
    async fn load_fee_journal(
        &self,
        store: &mut OrderStore,
        ems_postgres_url: &str,
    ) -> Result<FeeJournal, CoherentInspectionError> {
        self.encode()?;
        let mut snapshot = store
            .inspect_coherent_recovery(
                self.predecessor.receipt(),
                self.receipt(),
                self.predecessor.owner_fingerprint(),
                ems_postgres_url,
            )
            .await?;
        let bytes = snapshot
            .capture
            .take()
            .ok_or(ObservationEvidenceError::Encoding)?;
        let capture = CapturedObservations::decode_durable(
            &bytes,
            self.predecessor.receipt().cursor,
            self.receipt().checkpoint.cursor,
        )
        .map_err(ObservationEvidenceError::History)?;
        let fills = snapshot
            .fills
            .iter()
            .cloned()
            .map(Fill::try_from)
            .collect::<Result<Vec<_>, _>>()
            .map_err(|_| CoherentInspectionError::Fill)?;
        Ok(FeeJournal {
            snapshot,
            capture,
            fills,
        })
    }

    /// Inspect the exact durable journal and ledger using source-bound
    /// historical fee, allocation and wallet evidence. No journal supplied
    /// by the caller is substituted for the committed database snapshot.
    pub async fn inspect_source_bound_fee_journal(
        &self,
        store: &mut OrderStore,
        ems_postgres_url: &str,
        instruments: &[Instrument],
        evidence: &SelectedFeeJournalEvidence<'_>,
    ) -> Result<ClosingFeeMarkEvidence, CoherentInspectionError> {
        use LedgerContinuityError as E;
        if evidence.selection.boundary != self.receipt()
            || evidence.selection.owner_sha256 != self.predecessor.owner_fingerprint()
            || evidence.ownership.predecessor != self.predecessor.receipt()
        {
            return Err(E::Identity.into());
        }
        evidence
            .reference
            .verify_source_bytes(&evidence.selection, evidence.source_bytes)?;
        let journal = self.load_fee_journal(store, ems_postgres_url).await?;
        if journal.snapshot.orders.iter().any(|o| {
            o.created_at < evidence.ownership.opening.wallet.window.finished_at
                || o.created_at > self.receipt().checkpoint.cursor.observed_at
        }) {
            return Err(E::Interval.into());
        }
        let ledger = journal
            .capture
            .ledger
            .as_ref()
            .ok_or(E::CapturedLedgerMismatch)?;
        // Qualify the exact same snapshot's independent observation receipt,
        // complete conversion scope, final retained price windows and actual
        // fill-application prefix. No inferred fill/market interleaving.
        evidence.conversion_scope.compare(
            self.receipt(),
            self.predecessor.owner_fingerprint(),
            ledger,
            instruments,
            (&journal.snapshot.orders, &journal.fills),
        )?;
        evidence.observations.compare(
            self.predecessor.owner_fingerprint(),
            self.predecessor.receipt(),
            self.receipt(),
            &journal.capture.scope,
            &journal.capture.records,
        )?;
        evidence
            .conversion_scope
            .compare_prices(ledger, &journal.capture.records)?;
        let witness = crate::FillObservationAvailability {
            version: 1,
            boundary: self.receipt().clone(),
            owner_fingerprint: self.predecessor.owner_fingerprint().into(),
            prefixes: journal
                .capture
                .fill_observation_prefixes
                .clone()
                .ok_or(E::FeeMismatch)?,
        };
        witness.compare(
            self.receipt(),
            self.predecessor.owner_fingerprint(),
            evidence.conversion_scope,
            ledger,
            &journal.capture.records,
            &journal.fills,
        )?;
        let result = evidence
            .reference
            .compare_source_with_ownership_and_closing(
                &evidence.selection,
                evidence.source_bytes,
                ledger,
                instruments,
                &journal.fills,
                &evidence.ownership,
            )?;
        drop(journal);
        // Recheck the exact same selected committed boundary, not a new head.
        store
            .inspect_coherent_recovery(
                self.predecessor.receipt(),
                self.receipt(),
                self.predecessor.owner_fingerprint(),
                ems_postgres_url,
            )
            .await?;
        Ok(result)
    }
}
