//! Read-only selected journal qualification. No recovery admission or mutation.
use crate::{
    ClosingFeeMarkEvidence, CoherentInspectionError, CoherentRecoverySelection,
    FeeOwnershipSelection, LedgerContinuityError, ObservationEvidenceError,
    recovery_fee_reference::{
        FeeReferenceReceipt, FeeReferenceSelection,
        trade_source::{FeeTradeSource, FeeTradeSourceSelection},
    },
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
    /// Independently collected terminal and account-wide open-order evidence.
    pub window: &'a crate::RecoveryEvidenceWindow,
    /// Historical inspection time selected independently of supplied windows.
    pub inspected_at: chrono::DateTime<chrono::Utc>,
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
        Box::pin(self.inspect_fee_journal(store, ems_postgres_url, instruments, evidence, None))
            .await
    }

    /// Additionally verify independently retained normalized trade payloads,
    /// including native IDs, quantities and source timestamps. This compares
    /// the same committed capture, not a second caller-provided history.
    /// It does not authenticate the upstream producer or authorize recovery.
    pub async fn inspect_full_trade_source_fee_journal(
        &self,
        store: &mut OrderStore,
        ems_postgres_url: &str,
        instruments: &[Instrument],
        evidence: &SelectedFeeJournalEvidence<'_>,
        source: FeeTradeSourceSelection<'_>,
    ) -> Result<ClosingFeeMarkEvidence, CoherentInspectionError> {
        let source = source.decode()?;
        Box::pin(self.inspect_fee_journal(
            store,
            ems_postgres_url,
            instruments,
            evidence,
            Some(&source),
        ))
        .await
    }

    async fn inspect_fee_journal(
        &self,
        store: &mut OrderStore,
        ems_postgres_url: &str,
        instruments: &[Instrument],
        evidence: &SelectedFeeJournalEvidence<'_>,
        source: Option<&FeeTradeSource>,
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
        if journal.capture.receipt.clock
            != apexes_backtest::observation_receipt::ObservationClock::ConsumerUtc
        {
            return Err(E::Interval.into());
        }
        crate::recovery_evidence_window::validate_evidence_window(
            evidence.window,
            &journal.snapshot,
            self.receipt().checkpoint.cursor.observed_at,
            self.predecessor.owner_fingerprint(),
            evidence.inspected_at,
        )?;
        apexes_oms::compare_terminal_evidence(&journal.snapshot, &evidence.window.terminal_orders)?;
        crate::recovery_wallet::validate_wallet_evidence(
            evidence.ownership.closing,
            evidence.window,
            self.predecessor.owner_fingerprint(),
            evidence.inspected_at,
            instruments,
            &journal.fills,
        )?;
        // Include durable order creation and the terminal query start in the
        // opening interval, rather than relying on fill timestamps alone.
        crate::recovery_ledger::validate_ledger_continuity(
            evidence.ownership.opening,
            evidence.ownership.closing,
            (
                self.predecessor.receipt(),
                self.predecessor.owner_fingerprint(),
            ),
            evidence.window,
            &journal.snapshot,
            instruments,
            &journal.fills,
        )?;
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
        if let Some(source) = source {
            source.compare_capture(
                self.predecessor.owner_fingerprint(),
                self.predecessor.receipt(),
                self.receipt(),
                &journal.capture.records,
            )?;
        }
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
        let result = evidence.reference.compare_consumer_journal(
            evidence,
            &journal.capture,
            instruments,
            &journal.fills,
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

impl CoherentRecoverySelection {
    /// Require the independently selected raw interval and normalized source
    /// together, then inspect the exact durable journal without mutation.
    /// Structural sequence consistency is not exchange authentication.
    pub async fn inspect_sequence_qualified_fee_journal(
        &self,
        store: &mut OrderStore,
        connection: &str,
        instruments: &[Instrument],
        evidence: &SelectedFeeJournalEvidence<'_>,
        trades: crate::recovery_fee_reference::trade_source::sequence::SequenceQualifiedTradeSelection<'_>,
    ) -> Result<ClosingFeeMarkEvidence, CoherentInspectionError> {
        trades.verify(instruments, evidence.inspected_at)?;
        Box::pin(self.inspect_full_trade_source_fee_journal(
            store,
            connection,
            instruments,
            evidence,
            trades.source,
        ))
        .await
    }
}

impl CoherentRecoverySelection {
    /// Read-only inspection requiring selected individual trade messages,
    /// normalized source, interval coverage and the exact durable journal.
    /// The supplied wire bytes do not attest the exchange or acquisition.
    #[allow(clippy::too_many_arguments)]
    pub async fn inspect_wire_qualified_fee_journal(
        &self,
        store: &mut OrderStore,
        connection: &str,
        instruments: &[Instrument],
        evidence: &SelectedFeeJournalEvidence<'_>,
        trades: crate::recovery_fee_reference::trade_source::sequence::SequenceQualifiedTradeSelection<'_>,
        wire: crate::recovery_fee_reference::trade_source::wire::RawSpotWireSelection<'_>,
    ) -> Result<ClosingFeeMarkEvidence, CoherentInspectionError> {
        trades.verify_wire(wire, instruments, evidence.inspected_at)?;
        Box::pin(self.inspect_full_trade_source_fee_journal(
            store,
            connection,
            instruments,
            evidence,
            trades.source,
        ))
        .await
    }
}

impl CoherentRecoverySelection {
    /// Require independently verified collector receipts for the entire
    /// selected instrument scope on one explicit network, then inspect the
    /// exact committed fee journal. No startup authority or attestation.
    #[allow(clippy::too_many_arguments)]
    pub async fn inspect_collector_qualified_fee_journal(
        &self,
        store: &mut OrderStore,
        connection: &str,
        instruments: &[Instrument],
        evidence: &SelectedFeeJournalEvidence<'_>,
        trades: crate::recovery_fee_reference::trade_source::sequence::SequenceQualifiedTradeSelection<'_>,
        network: apexes_core::binance_network::BinanceNetwork,
        outputs: &[&crate::recovery_fee_reference::trade_source::collector::VerifiedCollectorOutput],
    ) -> Result<ClosingFeeMarkEvidence, CoherentInspectionError> {
        crate::recovery_fee_reference::trade_source::collector::verify_collector_set(
            outputs,
            network,
            trades,
            instruments,
            evidence.inspected_at,
        )?;
        Box::pin(self.inspect_full_trade_source_fee_journal(
            store,
            connection,
            instruments,
            evidence,
            trades.source,
        ))
        .await
    }
}

impl CoherentRecoverySelection {
    /// Require a selected terminal manifest and every retained child capture
    /// before inspecting the same committed journal. Never discover a newer
    /// manifest or substitute an incomplete set. No acquisition attestation.
    #[allow(clippy::too_many_arguments)]
    pub async fn inspect_manifest_qualified_fee_journal(
        &self,
        store: &mut OrderStore,
        connection: &str,
        instruments: &[Instrument],
        evidence: &SelectedFeeJournalEvidence<'_>,
        trades: crate::recovery_fee_reference::trade_source::sequence::SequenceQualifiedTradeSelection<'_>,
        manifest: &crate::recovery_fee_reference::trade_source::collector::manifest::CollectorManifestSelection<'_>,
        directory: &std::path::Path,
    ) -> Result<ClosingFeeMarkEvidence, CoherentInspectionError> {
        if manifest.inspected_at != evidence.inspected_at {
            return Err(LedgerContinuityError::Identity.into());
        }
        let outputs = manifest.read(directory)?;
        let refs: Vec<_> = outputs.iter().collect();
        Box::pin(self.inspect_collector_qualified_fee_journal(
            store,
            connection,
            instruments,
            evidence,
            trades,
            manifest.network,
            &refs,
        ))
        .await
    }
}
