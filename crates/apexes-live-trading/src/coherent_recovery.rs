//! F04.05: independent receipt selection and read-only recovery inspection.
//! Does not authorize trading or consume/reset the durable startup claim.
use crate::spot_recovery::{SpotRecoveryError, SpotWalletBalance, recover_spot_positions};
use crate::strategy_recovery::{
    MAX_RECEIPT_FILE_BYTES, RecoverySelection, StrategyRecoveryError, digest_valid,
    read_receipt_file, write_receipt_file,
};
use apexes_core::{Fill, Instrument};
use apexes_oms::{CoherentCheckpointReceipt, OrderStore};
use apexes_strategy::checkpoint::{StateCursor, restore};
use apexes_strategy::{Position, Strategy};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::path::Path;

#[derive(Clone, Copy)]
enum FeeComparison {
    Aggregates,
    Decisions,
    RealizedPnl,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CoherentRecoverySelection {
    version: u32,
    pub(crate) predecessor: RecoverySelection,
    boundary: CoherentCheckpointReceipt,
}

impl CoherentRecoverySelection {
    /// Derive only from the original independent selection and the
    /// acknowledged coherent publication, never by discovering a DB head.
    pub fn new(
        predecessor: RecoverySelection,
        boundary: CoherentCheckpointReceipt,
    ) -> Result<Self, StrategyRecoveryError> {
        let selection = Self {
            version: 1,
            predecessor,
            boundary,
        };
        selection.encode()?;
        Ok(selection)
    }

    pub(crate) fn encode(&self) -> Result<Vec<u8>, StrategyRecoveryError> {
        self.predecessor.validate()?;
        let previous = self.predecessor.receipt();
        let b = &self.boundary;
        let ems_valid = match (b.version, b.ems.as_ref()) {
            (1, None) => true,
            (2, Some(ems)) => {
                let mut intents = HashSet::with_capacity(ems.parent_callbacks.len());
                ems.parent_count > 0
                    && ems.parent_count <= 2048
                    && ems.child_count >= 0
                    && ems.child_count <= 100_000
                    && ems.child_count <= b.order_count
                    && ems.allocation_count == ems.parent_count
                    && ems.parent_callbacks.len() as i64 == ems.parent_count
                    && digest_valid(&ems.journal_sha256)
                    && ems.parent_callbacks.iter().all(|callback| {
                        !callback.parent_id.is_nil()
                            && callback.intent_ordinal > 0
                            && callback.intent_ordinal <= b.last_intent
                            && matches!(
                                callback.phase.as_str(),
                                "completed" | "cancelled" | "failed"
                            )
                            && intents.insert(callback.intent_ordinal)
                    })
                    && ems
                        .parent_callbacks
                        .windows(2)
                        .all(|pair| pair[0].parent_id < pair[1].parent_id)
            }
            _ => false,
        };
        if self.version != 1
            || !ems_valid
            || b.run_scope.is_nil()
            || b.checkpoint.identity != previous.identity
            || b.checkpoint.cursor.ordinal <= previous.cursor.ordinal
            || b.checkpoint.cursor.observed_at < previous.cursor.observed_at
            || !digest_valid(&b.checkpoint.envelope_sha256)
            || !digest_valid(&b.journal_sha256)
            || b.capture_sha256.as_ref().is_some_and(|d| !digest_valid(d))
            || !(0..=2048).contains(&b.order_count)
            || !(0..=8192).contains(&b.fill_count)
            || b.fill_sequence < 0
            || b.terminal_sequence < 0
            || (b.fill_count == 0) != (b.fill_sequence == 0)
            || (b.order_count == 0 && (b.terminal_sequence != 0 || b.fill_count != 0))
            || u64::try_from(b.order_count).map_or(true, |count| count > b.last_intent)
        {
            return Err(StrategyRecoveryError::InvalidReceipt);
        }
        let bytes = serde_json::to_vec(self).map_err(|_| StrategyRecoveryError::InvalidReceipt)?;
        if bytes.len() > MAX_RECEIPT_FILE_BYTES {
            return Err(StrategyRecoveryError::InvalidReceipt);
        }
        Ok(bytes)
    }

    /// Write to a new independently selected file and sync it and its
    /// directory. The caller is responsible for a trusted directory.
    pub fn write_new(&self, path: &Path) -> Result<(), StrategyRecoveryError> {
        write_receipt_file(path, &self.encode()?)
    }

    pub fn read(path: &Path) -> Result<Self, StrategyRecoveryError> {
        let bytes = read_receipt_file(path)?;
        let selected: Self =
            serde_json::from_slice(&bytes).map_err(|_| StrategyRecoveryError::InvalidReceipt)?;
        if selected.encode()? != bytes {
            return Err(StrategyRecoveryError::InvalidReceipt);
        }
        Ok(selected)
    }

    pub fn receipt(&self) -> &CoherentCheckpointReceipt {
        &self.boundary
    }

    pub(crate) fn predecessor(&self) -> &RecoverySelection {
        &self.predecessor
    }

    pub fn initial_params(&self) -> HashMap<String, Decimal> {
        self.predecessor.initial_params()
    }
}

#[derive(Debug, thiserror::Error)]
pub enum CoherentInspectionError {
    #[error("coherent receipt selection refused: {0}")]
    Selection(#[from] StrategyRecoveryError),
    #[error("coherent journal inspection refused: {0}")]
    Store(#[from] apexes_oms::CheckpointStoreError),
    #[error("strategy state inspection refused: {0}")]
    Restore(#[from] apexes_strategy::checkpoint::CheckpointError),
    #[error("stored order does not match the selected Spot instrument scope")]
    InstrumentScope,
    #[error("invalid persisted fill row")]
    Fill,
    #[error("offline observation evidence refused: {0}")]
    Observation(#[from] crate::ObservationEvidenceError),
    #[error("offline risk evidence refused: {0}")]
    Risk(#[from] crate::RiskEvidenceError),
    #[error("offline ledger continuity refused: {0}")]
    Ledger(#[from] crate::LedgerContinuityError),
    #[error("supplied wallet evidence refused: {0}")]
    Wallet(#[from] crate::WalletEvidenceError),
    #[error("supplied recovery evidence window refused: {0}")]
    EvidenceWindow(#[from] crate::EvidenceWindowError),
    #[error("terminal execution evidence comparison refused: {0}")]
    Terminal(#[from] apexes_oms::TerminalAuditError),
    #[error("Spot inventory preview refused: {0}")]
    Inventory(#[from] SpotRecoveryError),
}

/// An offline preview, not a startup token. The restored strategy is
/// discarded, no historical callbacks are replayed, and neither OMS
/// delivery watermarks nor the startup claim are changed.
pub struct CoherentRecoveryPreview {
    pub cursor: StateCursor,
    pub owned_positions: HashMap<String, Position>,
    pub wallet_balances: HashMap<String, SpotWalletBalance>,
    pub historical_fill_count: usize,
    pub historical_order_count: usize,
    /// Verified EMS lifecycle evidence from a v2 boundary. This is an
    /// inspection projection only; live startup still requires a separate
    /// exchange reconciliation and does not replay historical callbacks.
    pub ems_lifecycle: Option<apexes_oms::EmsLifecycleSnapshot>,
    /// Child execution facts joined to the verified OMS journal, in parent
    /// sequence order. Empty for direct-only v1 checkpoints.
    pub ems_children: Vec<apexes_oms::EmsChildExecutionSnapshot>,
}

impl CoherentRecoverySelection {
    /// Compare caller-supplied, independently collected terminal evidence
    /// against this exact selected journal. This is an offline inspection,
    /// not proof of freshness or an authoritative exchange query. No
    /// callback receipts, startup claims, or order state are changed.
    pub async fn inspect_terminal_evidence(
        &self,
        store: &mut OrderStore,
        ems_postgres_url: &str,
        evidence: &[apexes_oms::TerminalOrderEvidence],
    ) -> Result<(), CoherentInspectionError> {
        self.encode()?;
        let snapshot = store
            .inspect_coherent_recovery(
                self.predecessor.receipt(),
                &self.boundary,
                self.predecessor.owner_fingerprint(),
                ems_postgres_url,
            )
            .await?;
        apexes_oms::compare_terminal_evidence(&snapshot, evidence)?;
        store
            .inspect_coherent_recovery(
                self.predecessor.receipt(),
                &self.boundary,
                self.predecessor.owner_fingerprint(),
                ems_postgres_url,
            )
            .await?;
        Ok(())
    }

    /// Offline comparison of complete supplied terminal/account evidence
    /// within a single bounded observation window. The independently
    /// supplied inspection time is not derived from the evidence itself.
    /// This does not fetch exchange evidence or authorize startup.
    pub async fn inspect_evidence_window(
        &self,
        store: &mut OrderStore,
        ems_postgres_url: &str,
        evidence: &crate::RecoveryEvidenceWindow,
        inspected_at: chrono::DateTime<chrono::Utc>,
    ) -> Result<(), CoherentInspectionError> {
        self.encode()?;
        let snapshot = store
            .inspect_coherent_recovery(
                self.predecessor.receipt(),
                &self.boundary,
                self.predecessor.owner_fingerprint(),
                ems_postgres_url,
            )
            .await?;
        crate::recovery_evidence_window::validate_evidence_window(
            evidence,
            &snapshot,
            self.boundary.checkpoint.cursor.observed_at,
            self.predecessor.owner_fingerprint(),
            inspected_at,
        )?;
        apexes_oms::compare_terminal_evidence(&snapshot, &evidence.terminal_orders)?;
        store
            .inspect_coherent_recovery(
                self.predecessor.receipt(),
                &self.boundary,
                self.predecessor.owner_fingerprint(),
                ems_postgres_url,
            )
            .await?;
        Ok(())
    }

    /// Inspect a complete supplied terminal/open-order/wallet sequence
    /// against the exact journal and restore an isolated strategy.
    /// No trading authority is conferred by this offline preview.
    pub async fn inspect_wallet_continuity<S: Strategy>(
        &self,
        store: &mut OrderStore,
        ems_postgres_url: &str,
        strategies: (S, S),
        instruments: &[Instrument],
        observations: (
            &crate::RecoveryEvidenceWindow,
            &crate::WalletEvidence,
            chrono::DateTime<chrono::Utc>,
        ),
    ) -> Result<CoherentRecoveryPreview, CoherentInspectionError> {
        let (evidence, wallet, inspected_at) = observations;
        self.encode()?;
        let snapshot = store
            .inspect_coherent_recovery(
                self.predecessor.receipt(),
                &self.boundary,
                self.predecessor.owner_fingerprint(),
                ems_postgres_url,
            )
            .await?;
        crate::recovery_evidence_window::validate_evidence_window(
            evidence,
            &snapshot,
            self.boundary.checkpoint.cursor.observed_at,
            self.predecessor.owner_fingerprint(),
            inspected_at,
        )?;
        apexes_oms::compare_terminal_evidence(&snapshot, &evidence.terminal_orders)?;
        let fills = snapshot
            .fills
            .into_iter()
            .map(Fill::try_from)
            .collect::<Result<Vec<_>, _>>()
            .map_err(|_| CoherentInspectionError::Fill)?;
        crate::recovery_wallet::validate_wallet_evidence(
            wallet,
            evidence,
            self.predecessor.owner_fingerprint(),
            inspected_at,
            instruments,
            &fills,
        )?;
        self.inspect(
            store,
            ems_postgres_url,
            strategies.0,
            strategies.1,
            instruments,
            &wallet.balances,
        )
        .await
    }

    /// Offline closed-account accounting check. The opening balance is
    /// independently supplied and tied to the original claim receipt.
    /// This is not proof of an exchange snapshot or startup permission.
    pub async fn inspect_ledger_continuity<S: Strategy>(
        &self,
        store: &mut OrderStore,
        ems_postgres_url: &str,
        strategies: (S, S),
        instruments: &[Instrument],
        observations: (
            &crate::OpeningWalletEvidence,
            &crate::RecoveryEvidenceWindow,
            &crate::WalletEvidence,
            chrono::DateTime<chrono::Utc>,
        ),
    ) -> Result<CoherentRecoveryPreview, CoherentInspectionError> {
        let (opening, evidence, wallet, inspected_at) = observations;
        self.encode()?;
        let snapshot = store
            .inspect_coherent_recovery(
                self.predecessor.receipt(),
                &self.boundary,
                self.predecessor.owner_fingerprint(),
                ems_postgres_url,
            )
            .await?;
        let fills = snapshot
            .fills
            .iter()
            .cloned()
            .map(Fill::try_from)
            .collect::<Result<Vec<_>, _>>()
            .map_err(|_| CoherentInspectionError::Fill)?;
        crate::recovery_ledger::validate_ledger_continuity(
            opening,
            wallet,
            (
                self.predecessor.receipt(),
                self.predecessor.owner_fingerprint(),
            ),
            evidence,
            &snapshot,
            instruments,
            &fills,
        )?;
        self.inspect_wallet_continuity(
            store,
            ems_postgres_url,
            strategies,
            instruments,
            (evidence, wallet, inspected_at),
        )
        .await
    }

    /// Compare independent closing strategy-owned positions and cost basis
    /// with the exact selected journal and cash-flow continuity preview.
    /// No ledger mutation, callback replay or startup permission.
    pub async fn inspect_closing_position_evidence<S: Strategy>(
        &self,
        store: &mut OrderStore,
        ems_postgres_url: &str,
        strategies: (S, S),
        instruments: &[Instrument],
        observations: (
            &crate::OpeningWalletEvidence,
            &crate::RecoveryEvidenceWindow,
            &crate::WalletEvidence,
            chrono::DateTime<chrono::Utc>,
        ),
        retained: &crate::ClosingPositionEvidence,
    ) -> Result<(), CoherentInspectionError> {
        let preview = self
            .inspect_ledger_continuity(
                store,
                ems_postgres_url,
                strategies,
                instruments,
                observations,
            )
            .await?;
        retained.compare(
            &self.boundary,
            self.predecessor.owner_fingerprint(),
            instruments,
            observations.2,
            &preview,
        )?;
        Ok(())
    }

    /// Compare actual basic captured ledger maps with independently
    /// supplied closing positions, wallet and exact selected journal.
    /// Does not qualify realized P&L, fee history or state application.
    pub async fn inspect_captured_ledger_reconciliation<S: Strategy>(
        &self,
        store: &mut OrderStore,
        ems_postgres_url: &str,
        strategies: (S, S),
        instruments: &[Instrument],
        observations: (
            &crate::OpeningWalletEvidence,
            &crate::RecoveryEvidenceWindow,
            &crate::WalletEvidence,
            chrono::DateTime<chrono::Utc>,
        ),
        retained: &crate::ClosingPositionEvidence,
    ) -> Result<(), CoherentInspectionError> {
        let preview = self
            .inspect_ledger_continuity(
                store,
                ems_postgres_url,
                strategies,
                instruments,
                observations,
            )
            .await?;
        retained.compare(
            &self.boundary,
            self.predecessor.owner_fingerprint(),
            instruments,
            observations.2,
            &preview,
        )?;
        let capture = self
            .inspect_durable_capture(store, ems_postgres_url)
            .await?;
        let ledger = capture
            .ledger
            .as_ref()
            .ok_or(crate::LedgerContinuityError::CapturedLedgerMismatch)?;
        crate::recovery_ledger::compare_captured_ledger(ledger, instruments, &preview)?;
        Ok(())
    }

    /// Independently verify gross realized P&L for an unambiguous
    /// fee-free journal after the existing captured-ledger comparison.
    /// No accounting state is applied and no execution authority is granted.
    pub async fn inspect_captured_realized_pnl<S: Strategy>(
        &self,
        store: &mut OrderStore,
        ems_postgres_url: &str,
        strategies: (S, S),
        instruments: &[Instrument],
        observations: (
            &crate::OpeningWalletEvidence,
            &crate::RecoveryEvidenceWindow,
            &crate::WalletEvidence,
            chrono::DateTime<chrono::Utc>,
        ),
        retained: &crate::ClosingPositionEvidence,
    ) -> Result<(), CoherentInspectionError> {
        self.inspect_captured_ledger_reconciliation(
            store,
            ems_postgres_url,
            strategies,
            instruments,
            observations,
            retained,
        )
        .await?;
        let snapshot = store
            .inspect_coherent_recovery(
                self.predecessor.receipt(),
                &self.boundary,
                self.predecessor.owner_fingerprint(),
                ems_postgres_url,
            )
            .await?;
        let fills = snapshot
            .fills
            .into_iter()
            .map(Fill::try_from)
            .collect::<Result<Vec<_>, _>>()
            .map_err(|_| CoherentInspectionError::Fill)?;
        let bytes = snapshot
            .capture
            .ok_or(crate::ObservationEvidenceError::Encoding)?;
        let capture = apexes_backtest::observation_receipt::CapturedObservations::decode_durable(
            &bytes,
            self.predecessor.receipt().cursor,
            self.boundary.checkpoint.cursor,
        )
        .map_err(crate::ObservationEvidenceError::History)?;
        let ledger = capture
            .ledger
            .as_ref()
            .ok_or(crate::LedgerContinuityError::CapturedLedgerMismatch)?;
        crate::recovery_ledger::compare_realized_pnl(ledger, instruments, &fills)?;
        Ok(())
    }

    /// Independently compare direct base/quote fee amounts and historical
    /// valuations with the exact selected journal. No third-asset rates,
    /// mark valuation, state application or restart authority is inferred.
    pub async fn inspect_captured_direct_fees<S: Strategy>(
        &self,
        store: &mut OrderStore,
        ems_postgres_url: &str,
        strategies: (S, S),
        instruments: &[Instrument],
        observations: (
            &crate::OpeningWalletEvidence,
            &crate::RecoveryEvidenceWindow,
            &crate::WalletEvidence,
            chrono::DateTime<chrono::Utc>,
        ),
        retained: &crate::ClosingPositionEvidence,
    ) -> Result<(), CoherentInspectionError> {
        self.inspect_captured_ledger_reconciliation(
            store,
            ems_postgres_url,
            strategies,
            instruments,
            observations,
            retained,
        )
        .await?;
        let snapshot = store
            .inspect_coherent_recovery(
                self.predecessor.receipt(),
                &self.boundary,
                self.predecessor.owner_fingerprint(),
                ems_postgres_url,
            )
            .await?;
        let fills = snapshot
            .fills
            .into_iter()
            .map(Fill::try_from)
            .collect::<Result<Vec<_>, _>>()
            .map_err(|_| CoherentInspectionError::Fill)?;
        let bytes = snapshot
            .capture
            .ok_or(crate::ObservationEvidenceError::Encoding)?;
        let capture = apexes_backtest::observation_receipt::CapturedObservations::decode_durable(
            &bytes,
            self.predecessor.receipt().cursor,
            self.boundary.checkpoint.cursor,
        )
        .map_err(crate::ObservationEvidenceError::History)?;
        let ledger = capture
            .ledger
            .as_ref()
            .ok_or(crate::LedgerContinuityError::CapturedLedgerMismatch)?;
        crate::recovery_fee::compare_direct_fees(ledger, instruments, &fills)?;
        Ok(())
    }

    /// Compare exact fee quantities and valuation subtotals using independent
    /// per-fill third-asset rate evidence. Does not authenticate rate provenance
    /// or establish which rate the runtime actually used for each fill.
    pub async fn inspect_captured_third_asset_fees<S: Strategy>(
        &self,
        store: &mut OrderStore,
        ems_postgres_url: &str,
        strategies: (S, S),
        instruments: &[Instrument],
        observations: (
            &crate::OpeningWalletEvidence,
            &crate::RecoveryEvidenceWindow,
            &crate::WalletEvidence,
            chrono::DateTime<chrono::Utc>,
        ),
        evidence: (
            &crate::ClosingPositionEvidence,
            &crate::ThirdAssetFeeEvidence,
        ),
    ) -> Result<(), CoherentInspectionError> {
        self.inspect_fee_comparison(
            store,
            ems_postgres_url,
            strategies,
            instruments,
            observations,
            (evidence, FeeComparison::Aggregates),
        )
        .await
    }

    /// Require exact actual retained decisions as well as fee aggregates.
    /// Does not establish historical provenance or execution authorization.
    pub async fn inspect_captured_fee_decisions<S: Strategy>(
        &self,
        store: &mut OrderStore,
        ems_postgres_url: &str,
        strategies: (S, S),
        instruments: &[Instrument],
        observations: (
            &crate::OpeningWalletEvidence,
            &crate::RecoveryEvidenceWindow,
            &crate::WalletEvidence,
            chrono::DateTime<chrono::Utc>,
        ),
        evidence: (
            &crate::ClosingPositionEvidence,
            &crate::ThirdAssetFeeEvidence,
        ),
    ) -> Result<(), CoherentInspectionError> {
        self.inspect_fee_comparison(
            store,
            ems_postgres_url,
            strategies,
            instruments,
            observations,
            (evidence, FeeComparison::Decisions),
        )
        .await
    }

    /// Require independent fee-bearing realized P&L, remaining rounded book
    /// cost and exact valuation decisions. Open inventory can qualify only
    /// for inspection; successor admission separately requires flat positions.
    /// Does not establish historical provenance or execution authorization.
    pub async fn inspect_captured_fee_bearing_pnl<S: Strategy>(
        &self,
        store: &mut OrderStore,
        ems_postgres_url: &str,
        strategies: (S, S),
        instruments: &[Instrument],
        observations: (
            &crate::OpeningWalletEvidence,
            &crate::RecoveryEvidenceWindow,
            &crate::WalletEvidence,
            chrono::DateTime<chrono::Utc>,
        ),
        evidence: (
            &crate::ClosingPositionEvidence,
            &crate::ThirdAssetFeeEvidence,
        ),
    ) -> Result<(), CoherentInspectionError> {
        self.inspect_fee_comparison(
            store,
            ems_postgres_url,
            strategies,
            instruments,
            observations,
            (evidence, FeeComparison::RealizedPnl),
        )
        .await
    }

    async fn inspect_fee_comparison<S: Strategy>(
        &self,
        store: &mut OrderStore,
        ems_postgres_url: &str,
        strategies: (S, S),
        instruments: &[Instrument],
        observations: (
            &crate::OpeningWalletEvidence,
            &crate::RecoveryEvidenceWindow,
            &crate::WalletEvidence,
            chrono::DateTime<chrono::Utc>,
        ),
        comparison: (
            (
                &crate::ClosingPositionEvidence,
                &crate::ThirdAssetFeeEvidence,
            ),
            FeeComparison,
        ),
    ) -> Result<(), CoherentInspectionError> {
        let ((retained, rates), mode) = comparison;
        self.inspect_captured_ledger_reconciliation(
            store,
            ems_postgres_url,
            strategies,
            instruments,
            observations,
            retained,
        )
        .await?;
        let snapshot = store
            .inspect_coherent_recovery(
                self.predecessor.receipt(),
                &self.boundary,
                self.predecessor.owner_fingerprint(),
                ems_postgres_url,
            )
            .await?;
        let fills = snapshot
            .fills
            .into_iter()
            .map(Fill::try_from)
            .collect::<Result<Vec<_>, _>>()
            .map_err(|_| CoherentInspectionError::Fill)?;
        let bytes = snapshot
            .capture
            .ok_or(crate::ObservationEvidenceError::Encoding)?;
        let capture = apexes_backtest::observation_receipt::CapturedObservations::decode_durable(
            &bytes,
            self.predecessor.receipt().cursor,
            self.boundary.checkpoint.cursor,
        )
        .map_err(crate::ObservationEvidenceError::History)?;
        let ledger = capture
            .ledger
            .as_ref()
            .ok_or(crate::LedgerContinuityError::CapturedLedgerMismatch)?;
        if !matches!(mode, FeeComparison::Aggregates) {
            rates.compare_decisions(
                &self.boundary,
                self.predecessor.owner_fingerprint(),
                ledger,
                instruments,
                &fills,
            )?;
        } else {
            rates.compare(
                &self.boundary,
                self.predecessor.owner_fingerprint(),
                ledger,
                instruments,
                &fills,
            )?;
        }
        if matches!(mode, FeeComparison::RealizedPnl) {
            crate::recovery_pnl::compare_fee_bearing_pnl(ledger, instruments, &fills)?;
        }
        Ok(())
    }

    /// Compare local fee classification and tracked balances against a
    /// separately retained opening allocation and the exact account journal.
    /// No fee conversion or external funding provenance is authenticated.
    pub async fn inspect_external_fee_ownership<S: Strategy>(
        &self,
        store: &mut OrderStore,
        ems_postgres_url: &str,
        strategies: (S, S),
        instruments: &[Instrument],
        observations: (
            &crate::OpeningWalletEvidence,
            &crate::RecoveryEvidenceWindow,
            &crate::WalletEvidence,
            chrono::DateTime<chrono::Utc>,
        ),
        retained: (
            &crate::ClosingPositionEvidence,
            &crate::OpeningTrackedAssetEvidence,
        ),
    ) -> Result<(), CoherentInspectionError> {
        self.inspect_closing_position_evidence(
            store,
            ems_postgres_url,
            strategies,
            instruments,
            observations,
            retained.0,
        )
        .await?;
        let snapshot = store
            .inspect_coherent_recovery(
                self.predecessor.receipt(),
                &self.boundary,
                self.predecessor.owner_fingerprint(),
                ems_postgres_url,
            )
            .await?;
        let fills = snapshot
            .fills
            .into_iter()
            .map(Fill::try_from)
            .collect::<Result<Vec<_>, _>>()
            .map_err(|_| CoherentInspectionError::Fill)?;
        let bytes = snapshot
            .capture
            .ok_or(crate::ObservationEvidenceError::Encoding)?;
        let capture = apexes_backtest::observation_receipt::CapturedObservations::decode_durable(
            &bytes,
            self.predecessor.receipt().cursor,
            self.boundary.checkpoint.cursor,
        )
        .map_err(crate::ObservationEvidenceError::History)?;
        let ledger = capture
            .ledger
            .as_ref()
            .ok_or(crate::LedgerContinuityError::CapturedLedgerMismatch)?;
        crate::recovery_fee_ownership::compare_external_fee_ownership(
            retained.1,
            observations.0,
            observations.2,
            ledger,
            instruments,
            &fills,
        )?;
        Ok(())
    }

    /// Qualify independent closing fee marks after exact historical fee and
    /// P&L reconciliation. Marks are bounded by the market cursor, not wall
    /// clock time; no current price acquisition or state application.
    pub async fn inspect_captured_fee_revaluation<S: Strategy>(
        &self,
        store: &mut OrderStore,
        ems_postgres_url: &str,
        strategies: (S, S),
        instruments: &[Instrument],
        observations: (
            &crate::OpeningWalletEvidence,
            &crate::RecoveryEvidenceWindow,
            &crate::WalletEvidence,
            chrono::DateTime<chrono::Utc>,
        ),
        evidence: (
            &crate::ClosingPositionEvidence,
            &crate::ThirdAssetFeeEvidence,
            &crate::ClosingFeeMarkEvidence,
        ),
    ) -> Result<(), CoherentInspectionError> {
        self.inspect_captured_fee_bearing_pnl(
            store,
            ems_postgres_url,
            strategies,
            instruments,
            observations,
            (evidence.0, evidence.1),
        )
        .await?;
        let capture = self
            .inspect_durable_capture(store, ems_postgres_url)
            .await?;
        let ledger = capture
            .ledger
            .as_ref()
            .ok_or(crate::LedgerContinuityError::CapturedLedgerMismatch)?;
        evidence.2.compare(
            &self.boundary,
            self.predecessor.owner_fingerprint(),
            ledger,
            instruments,
        )?;
        Ok(())
    }

    /// Combine the local fee classification, historical fee decisions,
    /// realized attribution and closing fee marks. The existing account
    /// and owned-position restrictions remain mandatory.
    pub async fn inspect_combined_fee_evidence<S: Strategy>(
        &self,
        store: &mut OrderStore,
        ems_postgres_url: &str,
        strategies: (S, S),
        instruments: &[Instrument],
        observations: (
            &crate::OpeningWalletEvidence,
            &crate::RecoveryEvidenceWindow,
            &crate::WalletEvidence,
            chrono::DateTime<chrono::Utc>,
        ),
        evidence: (
            &crate::ClosingPositionEvidence,
            &crate::OpeningTrackedAssetEvidence,
            &crate::ThirdAssetFeeEvidence,
            &crate::ClosingFeeMarkEvidence,
        ),
    ) -> Result<(), CoherentInspectionError> {
        self.inspect_closing_position_evidence(
            store,
            ems_postgres_url,
            strategies,
            instruments,
            observations,
            evidence.0,
        )
        .await?;
        let snapshot = store
            .inspect_coherent_recovery(
                self.predecessor.receipt(),
                &self.boundary,
                self.predecessor.owner_fingerprint(),
                ems_postgres_url,
            )
            .await?;
        let fills = snapshot
            .fills
            .into_iter()
            .map(Fill::try_from)
            .collect::<Result<Vec<_>, _>>()
            .map_err(|_| CoherentInspectionError::Fill)?;
        let bytes = snapshot
            .capture
            .ok_or(crate::ObservationEvidenceError::Encoding)?;
        let capture = apexes_backtest::observation_receipt::CapturedObservations::decode_durable(
            &bytes,
            self.predecessor.receipt().cursor,
            self.boundary.checkpoint.cursor,
        )
        .map_err(crate::ObservationEvidenceError::History)?;
        let ledger = capture
            .ledger
            .as_ref()
            .ok_or(crate::LedgerContinuityError::CapturedLedgerMismatch)?;
        evidence.2.compare_with_ownership(
            &self.boundary,
            self.predecessor.owner_fingerprint(),
            ledger,
            instruments,
            &fills,
            (evidence.1, observations.0, observations.2),
        )?;
        crate::recovery_pnl::compare_fee_bearing_pnl(ledger, instruments, &fills)?;
        evidence.3.compare(
            &self.boundary,
            self.predecessor.owner_fingerprint(),
            ledger,
            instruments,
        )?;
        Ok(())
    }

    /// Apply the exact journal to a fresh offline ledger only after
    /// independent wallet, position, fee and retained observation evidence
    /// qualification. Compare every captured map and attribution record;
    /// never return a runnable ledger or advance a startup claim.
    pub async fn inspect_isolated_ledger_application<S: Strategy>(
        &self,
        store: &mut OrderStore,
        ems_postgres_url: &str,
        strategies: (S, S),
        instruments: &[Instrument],
        observations: (
            &crate::OpeningWalletEvidence,
            &crate::RecoveryEvidenceWindow,
            &crate::WalletEvidence,
            chrono::DateTime<chrono::Utc>,
        ),
        evidence: (
            (
                &crate::ClosingPositionEvidence,
                &crate::OpeningTrackedAssetEvidence,
                &crate::ThirdAssetFeeEvidence,
                &crate::ClosingFeeMarkEvidence,
            ),
            (
                &crate::ConversionScopeEvidence,
                &crate::ObservationBoundaryEvidence,
            ),
        ),
    ) -> Result<(), CoherentInspectionError> {
        let (evidence, history) = evidence;
        self.inspect_combined_fee_evidence(
            store,
            ems_postgres_url,
            strategies,
            instruments,
            observations,
            evidence,
        )
        .await?;
        self.inspect_retained_fill_observation_availability(
            store,
            ems_postgres_url,
            instruments,
            history,
        )
        .await?;
        let snapshot = store
            .inspect_coherent_recovery(
                self.predecessor.receipt(),
                &self.boundary,
                self.predecessor.owner_fingerprint(),
                ems_postgres_url,
            )
            .await?;
        let fills = snapshot
            .fills
            .into_iter()
            .map(Fill::try_from)
            .collect::<Result<Vec<_>, _>>()
            .map_err(|_| CoherentInspectionError::Fill)?;
        let capture = apexes_backtest::observation_receipt::CapturedObservations::decode_durable(
            &snapshot
                .capture
                .ok_or(crate::ObservationEvidenceError::Encoding)?,
            self.predecessor.receipt().cursor,
            self.boundary.checkpoint.cursor,
        )
        .map_err(crate::ObservationEvidenceError::History)?;
        crate::recovery_ledger_application::compare_applied_ledger(
            &capture,
            instruments,
            observations.0,
            evidence.1,
            &fills,
        )?;
        Ok(())
    }

    /// Issue only after isolated ledger and risk checks pass against the
    /// same exact durable boundary. Never transition the startup claim.
    pub async fn inspect_offline_transition<S: Strategy>(
        &self,
        store: &mut OrderStore,
        ems_postgres_url: &str,
        strategies: (S, S),
        evidence: &crate::TransitionEvidence<'_>,
    ) -> Result<crate::OfflineTransitionWitness, CoherentInspectionError> {
        self.inspect_isolated_ledger_application(
            store,
            ems_postgres_url,
            strategies,
            evidence.instruments,
            (
                evidence.opening,
                evidence.window,
                evidence.closing,
                evidence.inspected_at,
            ),
            (
                (
                    evidence.positions,
                    evidence.allocation,
                    evidence.fees,
                    evidence.marks,
                ),
                (evidence.conversion, evidence.observations),
            ),
        )
        .await?;
        let capture = self
            .inspect_durable_capture(store, ems_postgres_url)
            .await?;
        let scope = evidence
            .instruments
            .iter()
            .map(|i| (i.venue, i.symbol.clone()))
            .collect::<Vec<_>>();
        capture
            .qualify_isolated_risk_restoration(
                &scope,
                evidence.registered_risk,
                evidence.market_monitor,
                evidence.margin_tiers,
            )
            .map_err(crate::ObservationEvidenceError::History)?;
        Ok(crate::OfflineTransitionWitness::issue(
            self.predecessor.owner_fingerprint(),
            self.predecessor.receipt(),
            &self.boundary,
            self,
            evidence,
        )?)
    }

    /// Stronger read-only historical qualification: require exact
    /// independently replayed local equity samples in addition to the
    /// complete offline transition. No live authority is returned.
    pub async fn inspect_independent_equity_replay<S: Strategy>(
        &self,
        store: &mut OrderStore,
        ems_postgres_url: &str,
        strategies: (S, S),
        evidence: &crate::TransitionEvidence<'_>,
    ) -> Result<(), CoherentInspectionError> {
        self.inspect_offline_transition(store, ems_postgres_url, strategies, evidence)
            .await?;
        self.inspect_replayed_equity_capture(
            store,
            ems_postgres_url,
            evidence.instruments,
            evidence.opening,
            evidence.allocation,
        )
        .await?;
        Ok(())
    }

    async fn inspect_replayed_equity_capture(
        &self,
        store: &mut OrderStore,
        ems_postgres_url: &str,
        instruments: &[Instrument],
        opening: &crate::OpeningWalletEvidence,
        allocation: &crate::OpeningTrackedAssetEvidence,
    ) -> Result<apexes_backtest::observation_receipt::CapturedObservations, CoherentInspectionError>
    {
        let snapshot = store
            .inspect_coherent_recovery(
                self.predecessor.receipt(),
                &self.boundary,
                self.predecessor.owner_fingerprint(),
                ems_postgres_url,
            )
            .await?;
        let fills = snapshot
            .fills
            .into_iter()
            .map(Fill::try_from)
            .collect::<Result<Vec<_>, _>>()
            .map_err(|_| CoherentInspectionError::Fill)?;
        let capture = apexes_backtest::observation_receipt::CapturedObservations::decode_durable(
            &snapshot
                .capture
                .ok_or(crate::ObservationEvidenceError::Encoding)?,
            self.predecessor.receipt().cursor,
            self.boundary.checkpoint.cursor,
        )
        .map_err(crate::ObservationEvidenceError::History)?;
        crate::recovery_ledger_application::compare_replayed_equity(
            &capture,
            instruments,
            opening,
            allocation,
            &fills,
        )?;
        Ok(capture)
    }

    /// Requalify both independent wallet collections, the full offline
    /// transition and causal equity inputs. Use only the selected actual
    /// opening risk handoff to replay the market-monitor slots.
    pub async fn inspect_independent_market_replay<S: Strategy>(
        &self,
        store: &mut OrderStore,
        ems_postgres_url: &str,
        strategies: (S, S),
        evidence: &crate::ReceiptTransitionEvidence<'_>,
        opening_risk: crate::OpeningRiskReceiptSelection<'_>,
    ) -> Result<(), CoherentInspectionError> {
        let (_, opening, _) = self
            .qualify_receipt_bound_transition(store, ems_postgres_url, strategies, evidence)
            .await?;
        let independent = self
            .inspect_opening_risk_receipt(
                store,
                ems_postgres_url,
                opening_risk.receipt,
                opening_risk.sha256,
            )
            .await?;
        let capture = self
            .inspect_replayed_equity_capture(
                store,
                ems_postgres_url,
                evidence.instruments,
                &opening.opening,
                &opening.allocation,
            )
            .await?;
        use crate::ObservationEvidenceError::History;
        use apexes_backtest::observation_receipt::ObservationError::Mismatch;
        if capture.opening_risk.as_ref() != Some(&independent) {
            return Err(History(Mismatch).into());
        }
        Self::compare_market_progression(
            &capture,
            &independent,
            evidence.registered_risk,
            evidence.market_monitor,
        )
    }

    fn compare_market_progression(
        capture: &apexes_backtest::observation_receipt::CapturedObservations,
        independent: &apexes_backtest::observation_receipt::OpeningRiskSnapshot,
        registered_risk: Option<&apexes_risk::RegisteredRiskSnapshot>,
        market_monitor: Option<&apexes_risk::MarketConditionSnapshot>,
    ) -> Result<(), CoherentInspectionError> {
        use crate::ObservationEvidenceError::History;
        use apexes_backtest::observation_receipt::ObservationError::Mismatch;
        let samples = capture
            .equity_observations
            .as_deref()
            .ok_or(History(Mismatch))?;
        if samples.len() != capture.records.len() {
            return Err(History(Mismatch).into());
        }
        let events = capture
            .records
            .iter()
            .zip(samples)
            .map(|(r, s)| (&r.event, s.dispatched))
            .collect::<Vec<_>>();
        match (
            &independent.registered_risk,
            &capture.registered_risk,
            registered_risk,
        ) {
            (Some(a), Some(b), Some(p)) => a
                .qualify_market_replay(b, p, &events)
                .map_err(|_| History(Mismatch))?,
            (None, None, None) => (),
            _ => return Err(History(Mismatch).into()),
        }
        match (
            &independent.market_monitor,
            &capture.market_monitor,
            market_monitor,
        ) {
            (Some(a), Some(b), Some(p)) => a
                .qualify_market_replay(b, p, &events)
                .map_err(|_| History(Mismatch))?,
            (None, None, None) => (),
            _ => return Err(History(Mismatch).into()),
        }
        Ok(())
    }

    /// Qualify actual registered acceptance callbacks against exact
    /// accepted OMS identities and independently replay the daily limit
    /// counters. Requires the full historical equity inspection and a
    /// selected actual opening risk handoff; no live authority.
    pub async fn inspect_independent_limit_replay<S: Strategy>(
        &self,
        store: &mut OrderStore,
        ems_postgres_url: &str,
        strategies: (S, S),
        evidence: &crate::TransitionEvidence<'_>,
        opening_risk: crate::OpeningRiskReceiptSelection<'_>,
    ) -> Result<(), CoherentInspectionError> {
        self.inspect_independent_equity_replay(store, ems_postgres_url, strategies, evidence)
            .await?;
        let opening = self
            .inspect_opening_risk_receipt(
                store,
                ems_postgres_url,
                opening_risk.receipt,
                opening_risk.sha256,
            )
            .await?;
        let journal = store
            .inspect_coherent_recovery(
                self.predecessor.receipt(),
                &self.boundary,
                self.predecessor.owner_fingerprint(),
                ems_postgres_url,
            )
            .await?;
        use crate::ObservationEvidenceError::History;
        use apexes_backtest::observation_receipt::{
            CapturedObservations, ObservationError::Mismatch,
        };
        let capture = CapturedObservations::decode_durable(
            journal.capture.as_deref().ok_or(History(Mismatch))?,
            self.predecessor.receipt().cursor,
            self.boundary.checkpoint.cursor,
        )
        .map_err(History)?;
        if capture.opening_risk.as_ref() != Some(&opening) {
            return Err(History(Mismatch).into());
        }
        crate::recovery_limit_replay::compare_limit_callbacks(
            &capture,
            &journal,
            opening.registered_risk.as_ref().ok_or(History(Mismatch))?,
            evidence.registered_risk.ok_or(History(Mismatch))?,
        )
        .map_err(History)?;
        Ok(())
    }

    /// Independently qualify the actual registered risk fill callbacks,
    /// then compare exact circuit-breaker progression from the selected
    /// opening risk handoff. No live checker or submission authority.
    pub async fn inspect_independent_circuit_replay<S: Strategy>(
        &self,
        store: &mut OrderStore,
        ems_postgres_url: &str,
        strategies: (S, S),
        evidence: &crate::TransitionEvidence<'_>,
        opening_risk: crate::OpeningRiskReceiptSelection<'_>,
    ) -> Result<(), CoherentInspectionError> {
        self.inspect_independent_limit_replay(
            store,
            ems_postgres_url,
            strategies,
            evidence,
            crate::OpeningRiskReceiptSelection {
                receipt: opening_risk.receipt,
                sha256: opening_risk.sha256,
            },
        )
        .await?;
        let opening = self
            .inspect_opening_risk_receipt(
                store,
                ems_postgres_url,
                opening_risk.receipt,
                opening_risk.sha256,
            )
            .await?;
        let journal = store
            .inspect_coherent_recovery(
                self.predecessor.receipt(),
                &self.boundary,
                self.predecessor.owner_fingerprint(),
                ems_postgres_url,
            )
            .await?;
        use crate::ObservationEvidenceError::History;
        use apexes_backtest::observation_receipt::{
            CapturedObservations, ObservationError::Mismatch,
        };
        let capture = CapturedObservations::decode_durable(
            journal.capture.as_deref().ok_or(History(Mismatch))?,
            self.predecessor.receipt().cursor,
            self.boundary.checkpoint.cursor,
        )
        .map_err(History)?;
        if capture.opening_risk.as_ref() != Some(&opening) {
            return Err(History(Mismatch).into());
        }
        let fills = journal
            .fills
            .into_iter()
            .map(Fill::try_from)
            .collect::<Result<Vec<_>, _>>()
            .map_err(|_| CoherentInspectionError::Fill)?;
        crate::recovery_ledger_application::compare_replayed_risk_fills(
            &capture,
            evidence.instruments,
            evidence.opening,
            evidence.allocation,
            &fills,
        )?;
        Self::compare_circuit_progression(
            &capture,
            &opening,
            evidence.registered_risk.ok_or(History(Mismatch))?,
            &fills,
        )
    }

    fn compare_circuit_progression(
        capture: &apexes_backtest::observation_receipt::CapturedObservations,
        opening: &apexes_backtest::observation_receipt::OpeningRiskSnapshot,
        pristine: &apexes_risk::RegisteredRiskSnapshot,
        fills: &[Fill],
    ) -> Result<(), CoherentInspectionError> {
        use crate::ObservationEvidenceError::History;
        use apexes_backtest::observation_receipt::ObservationError::Mismatch;
        let by_id: std::collections::HashMap<_, _> = fills.iter().map(|f| (f.id, f)).collect();
        let inputs = capture
            .risk_fill_observations
            .as_deref()
            .ok_or(History(Mismatch))?
            .iter()
            .map(|c| {
                let fill = by_id.get(&c.fill_id).ok_or(History(Mismatch))?;
                let quantity = c
                    .positions
                    .iter()
                    .find(|(s, _)| s == &fill.symbol)
                    .map_or(rust_decimal::Decimal::ZERO, |(_, q)| *q);
                let total_balance = c
                    .balances
                    .iter()
                    .try_fold(rust_decimal::Decimal::ZERO, |total, (_, v)| {
                        total.checked_add(*v)
                    })
                    .ok_or(History(Mismatch))?;
                Ok::<_, crate::ObservationEvidenceError>(apexes_risk::CircuitFillInput {
                    symbol: fill.symbol.clone(),
                    quantity,
                    total_balance,
                })
            })
            .collect::<Result<Vec<_>, _>>()?;
        opening
            .registered_risk
            .as_ref()
            .ok_or(History(Mismatch))?
            .qualify_circuit_replay(
                capture.registered_risk.as_ref().ok_or(History(Mismatch))?,
                pristine,
                &inputs,
            )
            .map_err(|_| History(Mismatch))?;
        Ok(())
    }

    /// Qualify actual registered position-monitor ticks against the
    /// isolated Spot ledger and the exact selected opening risk state.
    /// Leveraged recovery is outside the coherent boundary's scope.
    pub async fn inspect_independent_margin_replay<S: Strategy>(
        &self,
        store: &mut OrderStore,
        ems_postgres_url: &str,
        strategies: (S, S),
        evidence: &crate::TransitionEvidence<'_>,
        opening_risk: crate::OpeningRiskReceiptSelection<'_>,
    ) -> Result<(), CoherentInspectionError> {
        self.inspect_independent_circuit_replay(
            store,
            ems_postgres_url,
            strategies,
            evidence,
            crate::OpeningRiskReceiptSelection {
                receipt: opening_risk.receipt,
                sha256: opening_risk.sha256,
            },
        )
        .await?;
        let opening = self
            .inspect_opening_risk_receipt(
                store,
                ems_postgres_url,
                opening_risk.receipt,
                opening_risk.sha256,
            )
            .await?;
        let journal = store
            .inspect_coherent_recovery(
                self.predecessor.receipt(),
                &self.boundary,
                self.predecessor.owner_fingerprint(),
                ems_postgres_url,
            )
            .await?;
        use crate::ObservationEvidenceError::History;
        use apexes_backtest::observation_receipt::{
            CapturedObservations, ObservationError::Mismatch,
        };
        let capture = CapturedObservations::decode_durable(
            journal.capture.as_deref().ok_or(History(Mismatch))?,
            self.predecessor.receipt().cursor,
            self.boundary.checkpoint.cursor,
        )
        .map_err(History)?;
        if capture.opening_risk.as_ref() != Some(&opening) {
            return Err(History(Mismatch).into());
        }
        let fills = journal
            .fills
            .into_iter()
            .map(Fill::try_from)
            .collect::<Result<Vec<_>, _>>()
            .map_err(|_| CoherentInspectionError::Fill)?;
        crate::recovery_ledger_application::compare_replayed_margin_ticks(
            &capture,
            evidence.instruments,
            evidence.opening,
            evidence.allocation,
            &fills,
        )?;
        Self::compare_margin_progression(
            &capture,
            &opening,
            evidence.registered_risk.ok_or(History(Mismatch))?,
        )
    }

    fn compare_margin_progression(
        capture: &apexes_backtest::observation_receipt::CapturedObservations,
        opening: &apexes_backtest::observation_receipt::OpeningRiskSnapshot,
        pristine: &apexes_risk::RegisteredRiskSnapshot,
    ) -> Result<(), CoherentInspectionError> {
        use crate::ObservationEvidenceError::History;
        use apexes_backtest::observation_receipt::ObservationError::Mismatch;
        let ticks = capture
            .margin_ticks
            .as_deref()
            .ok_or(History(Mismatch))?
            .iter()
            .map(|t| t.statuses.clone())
            .collect::<Vec<_>>();
        opening
            .registered_risk
            .as_ref()
            .ok_or(History(Mismatch))?
            .qualify_margin_replay(
                capture.registered_risk.as_ref().ok_or(History(Mismatch))?,
                pristine,
                &ticks,
            )
            .map_err(|_| History(Mismatch))?;
        Ok(())
    }

    /// One historical qualification covering all supported registered
    /// risk slot kinds, the separate market monitor, and both selected
    /// wallet and risk handoff pairs. No live authority is returned.
    pub async fn inspect_receipt_bound_risk_progression<S: Strategy>(
        &self,
        store: &mut OrderStore,
        ems_postgres_url: &str,
        strategies: (S, S),
        evidence: &crate::ReceiptTransitionEvidence<'_>,
        handoffs: crate::RiskProgressionHandoffSelection<'_>,
    ) -> Result<crate::RiskProgressionWitness, CoherentInspectionError> {
        use crate::ObservationEvidenceError::History;
        use apexes_backtest::observation_receipt::{
            CapturedObservations, ObservationError::Mismatch,
        };
        let (transition, opening_wallet, closing_wallet) = self
            .qualify_receipt_bound_transition(store, ems_postgres_url, strategies, evidence)
            .await?;
        let opening = self
            .inspect_opening_risk_receipt(
                store,
                ems_postgres_url,
                handoffs.opening.receipt,
                handoffs.opening.sha256,
            )
            .await?;
        let closing = self
            .inspect_closing_risk_receipt(
                store,
                ems_postgres_url,
                handoffs.closing.receipt,
                handoffs.closing.sha256,
            )
            .await?;
        let retained_at = handoffs.closing.receipt.retained_at();
        if closing.market_monitor_unqualified
            || closing.margin_monitor_unqualified
            || opening.captured_at < opening_wallet.inspected_at
            || opening.captured_at > closing.captured_at
            || closing.captured_at > retained_at
            || retained_at > closing_wallet.window.terminal_window.started_at
        {
            return Err(History(Mismatch).into());
        }
        let journal = store
            .inspect_coherent_recovery(
                self.predecessor.receipt(),
                &self.boundary,
                self.predecessor.owner_fingerprint(),
                ems_postgres_url,
            )
            .await?;
        let capture = CapturedObservations::decode_durable(
            journal.capture.as_deref().ok_or(History(Mismatch))?,
            self.predecessor.receipt().cursor,
            self.boundary.checkpoint.cursor,
        )
        .map_err(History)?;
        if capture.opening_risk.as_ref() != Some(&opening)
            || capture.closing_risk_captured_at != Some(closing.captured_at)
            || capture.registered_risk != closing.registered_risk
            || capture.market_monitor != closing.market_monitor
            || capture.margin_tiers != closing.margin_tiers
            || capture.market_monitor_unqualified
            || capture.margin_monitor_unqualified
        {
            return Err(History(Mismatch).into());
        }
        // Narrow scope: require an actual registered checker and complete
        // independently configured supported slot topology.
        let registered = opening.registered_risk.as_ref().ok_or(History(Mismatch))?;
        let pristine = evidence.registered_risk.ok_or(History(Mismatch))?;
        registered
            .qualify_isolated_restoration(pristine)
            .map_err(|_| History(Mismatch))?;
        let fills = journal
            .fills
            .iter()
            .cloned()
            .map(Fill::try_from)
            .collect::<Result<Vec<_>, _>>()
            .map_err(|_| CoherentInspectionError::Fill)?;
        let allocation = &opening_wallet.allocation;
        let wallet = &opening_wallet.opening;
        let instruments = evidence.instruments;
        crate::recovery_ledger_application::compare_replayed_equity(
            &capture,
            instruments,
            wallet,
            allocation,
            &fills,
        )?;
        Self::compare_market_progression(
            &capture,
            &opening,
            Some(pristine),
            evidence.market_monitor,
        )?;
        crate::recovery_limit_replay::compare_limit_callbacks(
            &capture, &journal, registered, pristine,
        )
        .map_err(History)?;
        crate::recovery_ledger_application::compare_replayed_risk_fills(
            &capture,
            instruments,
            wallet,
            allocation,
            &fills,
        )?;
        Self::compare_circuit_progression(&capture, &opening, pristine, &fills)?;
        crate::recovery_ledger_application::compare_replayed_margin_ticks(
            &capture,
            instruments,
            wallet,
            allocation,
            &fills,
        )?;
        Self::compare_margin_progression(&capture, &opening, pristine)?;
        Ok(crate::RiskProgressionWitness::issue(
            transition,
            handoffs.opening.sha256,
            handoffs.closing.sha256,
            opening.captured_at,
            closing.captured_at,
            retained_at,
        )?)
    }

    /// Compare independently retained conversion-only scope to the exact
    /// selected journal and capture. Never filters a recovery allowlist
    /// or establishes ownership, market provenance, or startup authority.
    pub async fn inspect_conversion_scope_evidence(
        &self,
        store: &mut OrderStore,
        ems_postgres_url: &str,
        instruments: &[Instrument],
        retained: &crate::ConversionScopeEvidence,
    ) -> Result<(), CoherentInspectionError> {
        self.encode()?;
        let snapshot = store
            .inspect_coherent_recovery(
                self.predecessor.receipt(),
                &self.boundary,
                self.predecessor.owner_fingerprint(),
                ems_postgres_url,
            )
            .await?;
        let fills = snapshot
            .fills
            .into_iter()
            .map(Fill::try_from)
            .collect::<Result<Vec<_>, _>>()
            .map_err(|_| CoherentInspectionError::Fill)?;
        let bytes = snapshot
            .capture
            .ok_or(crate::ObservationEvidenceError::Encoding)?;
        let capture = apexes_backtest::observation_receipt::CapturedObservations::decode_durable(
            &bytes,
            self.predecessor.receipt().cursor,
            self.boundary.checkpoint.cursor,
        )
        .map_err(crate::ObservationEvidenceError::History)?;
        let ledger = capture
            .ledger
            .as_ref()
            .ok_or(crate::LedgerContinuityError::CapturedLedgerMismatch)?;
        retained.compare(
            &self.boundary,
            self.predecessor.owner_fingerprint(),
            ledger,
            instruments,
            (&snapshot.orders, &fills),
        )?;
        Ok(())
    }

    /// Compare final conversion price windows with independently receipt-
    /// bound completed observations. No replay, fill-time provenance or
    /// authoritative market-source completeness is established.
    pub async fn inspect_conversion_price_provenance(
        &self,
        store: &mut OrderStore,
        ems_postgres_url: &str,
        instruments: &[Instrument],
        evidence: (
            &crate::ConversionScopeEvidence,
            &crate::ObservationBoundaryEvidence,
        ),
    ) -> Result<(), CoherentInspectionError> {
        self.inspect_conversion_scope_evidence(store, ems_postgres_url, instruments, evidence.0)
            .await?;
        let capture = self
            .inspect_durable_capture(store, ems_postgres_url)
            .await?;
        evidence.1.compare(
            self.predecessor.owner_fingerprint(),
            self.predecessor.receipt(),
            &self.boundary,
            &capture.scope,
            &capture.records,
        )?;
        let ledger = capture
            .ledger
            .as_ref()
            .ok_or(crate::LedgerContinuityError::CapturedLedgerMismatch)?;
        evidence.0.compare_prices(ledger, &capture.records)?;
        Ok(())
    }

    /// Check independently supplied fill-time observation prefixes against
    /// the exact selected journal and captured valuation decisions.
    /// A successful comparison does not authenticate the interleaving.
    pub async fn inspect_fill_observation_availability(
        &self,
        store: &mut OrderStore,
        ems_postgres_url: &str,
        instruments: &[Instrument],
        evidence: (
            &crate::ConversionScopeEvidence,
            &crate::ObservationBoundaryEvidence,
            &crate::FillObservationAvailability,
        ),
    ) -> Result<(), CoherentInspectionError> {
        self.compare_fill_observation_availability(
            store,
            ems_postgres_url,
            instruments,
            (evidence.0, evidence.1),
            Some(evidence.2),
        )
        .await
    }

    /// Qualify the actual retained loop-local prefix against the selected
    /// journal and independently selected scope and observation receipt.
    /// Legacy captures are unqualified. This is not a callback receipt.
    pub async fn inspect_retained_fill_observation_availability(
        &self,
        store: &mut OrderStore,
        ems_postgres_url: &str,
        instruments: &[Instrument],
        evidence: (
            &crate::ConversionScopeEvidence,
            &crate::ObservationBoundaryEvidence,
        ),
    ) -> Result<(), CoherentInspectionError> {
        self.compare_fill_observation_availability(
            store,
            ems_postgres_url,
            instruments,
            evidence,
            None,
        )
        .await
    }

    /// Compare the actual retained cold-start valuation decisions to a
    /// counterfactual opening history, without invoking strategy or ledger
    /// mutation. A matching result does not prove source completeness.
    pub async fn inspect_opening_valuation_preview(
        &self,
        store: &mut OrderStore,
        ems_postgres_url: &str,
        instruments: &[Instrument],
        evidence: (
            &crate::ConversionScopeEvidence,
            &crate::ObservationBoundaryEvidence,
            &crate::OpeningObservationEvidence,
            &[apexes_backtest::observation_receipt::CompletedObservation],
        ),
    ) -> Result<crate::OpeningValuationPreview, CoherentInspectionError> {
        self.inspect_retained_fill_observation_availability(
            store,
            ems_postgres_url,
            instruments,
            (evidence.0, evidence.1),
        )
        .await?;
        let snapshot = store
            .inspect_coherent_recovery(
                self.predecessor.receipt(),
                &self.boundary,
                self.predecessor.owner_fingerprint(),
                ems_postgres_url,
            )
            .await?;
        let fills = snapshot
            .fills
            .into_iter()
            .map(Fill::try_from)
            .collect::<Result<Vec<_>, _>>()
            .map_err(|_| CoherentInspectionError::Fill)?;
        let bytes = snapshot
            .capture
            .ok_or(crate::ObservationEvidenceError::Encoding)?;
        let capture = apexes_backtest::observation_receipt::CapturedObservations::decode_durable(
            &bytes,
            self.predecessor.receipt().cursor,
            self.boundary.checkpoint.cursor,
        )
        .map_err(crate::ObservationEvidenceError::History)?;
        evidence.2.compare(
            self.predecessor.owner_fingerprint(),
            self.predecessor.receipt(),
            &capture.scope,
            evidence.3,
            fills.iter().map(|f| f.filled_at).min(),
        )?;
        let ledger = capture
            .ledger
            .as_ref()
            .ok_or(crate::LedgerContinuityError::CapturedLedgerMismatch)?;
        let witness = crate::FillObservationAvailability {
            version: 1,
            boundary: self.boundary.clone(),
            owner_fingerprint: self.predecessor.owner_fingerprint().into(),
            prefixes: capture
                .fill_observation_prefixes
                .ok_or(crate::LedgerContinuityError::FeeMismatch)?,
        };
        Ok(witness.compare_with_opening(
            &self.boundary,
            self.predecessor.owner_fingerprint(),
            evidence.0,
            ledger,
            &capture.records,
            &fills,
            evidence.3,
        )?)
    }

    async fn compare_fill_observation_availability(
        &self,
        store: &mut OrderStore,
        ems_postgres_url: &str,
        instruments: &[Instrument],
        evidence: (
            &crate::ConversionScopeEvidence,
            &crate::ObservationBoundaryEvidence,
        ),
        supplied: Option<&crate::FillObservationAvailability>,
    ) -> Result<(), CoherentInspectionError> {
        self.inspect_conversion_price_provenance(
            store,
            ems_postgres_url,
            instruments,
            (evidence.0, evidence.1),
        )
        .await?;
        let snapshot = store
            .inspect_coherent_recovery(
                self.predecessor.receipt(),
                &self.boundary,
                self.predecessor.owner_fingerprint(),
                ems_postgres_url,
            )
            .await?;
        let fills = snapshot
            .fills
            .into_iter()
            .map(Fill::try_from)
            .collect::<Result<Vec<_>, _>>()
            .map_err(|_| CoherentInspectionError::Fill)?;
        let bytes = snapshot
            .capture
            .ok_or(crate::ObservationEvidenceError::Encoding)?;
        let capture = apexes_backtest::observation_receipt::CapturedObservations::decode_durable(
            &bytes,
            self.predecessor.receipt().cursor,
            self.boundary.checkpoint.cursor,
        )
        .map_err(crate::ObservationEvidenceError::History)?;
        let ledger = capture
            .ledger
            .as_ref()
            .ok_or(crate::LedgerContinuityError::CapturedLedgerMismatch)?;
        let actual;
        let witness = match supplied {
            Some(witness) => witness,
            None => {
                actual = crate::FillObservationAvailability {
                    version: 1,
                    boundary: self.boundary.clone(),
                    owner_fingerprint: self.predecessor.owner_fingerprint().into(),
                    prefixes: capture
                        .fill_observation_prefixes
                        .ok_or(crate::LedgerContinuityError::FeeMismatch)?,
                };
                &actual
            }
        };
        witness.compare(
            &self.boundary,
            self.predecessor.owner_fingerprint(),
            evidence.0,
            ledger,
            &capture.records,
            &fills,
        )?;
        Ok(())
    }

    /// Read-only comparison with independently retained risk evidence.
    /// Snapshot equality cannot prove atomic capture or restore a checker.
    pub async fn inspect_risk_evidence(
        &self,
        store: &mut OrderStore,
        ems_postgres_url: &str,
        retained: &crate::RiskBoundaryEvidence,
        inspected_at: chrono::DateTime<chrono::Utc>,
        observed: (
            &apexes_risk::LimitStateSnapshot,
            Option<&apexes_risk::CircuitStateSnapshot>,
        ),
    ) -> Result<(), CoherentInspectionError> {
        self.encode()?;
        let snapshot = store
            .inspect_coherent_recovery(
                self.predecessor.receipt(),
                &self.boundary,
                self.predecessor.owner_fingerprint(),
                ems_postgres_url,
            )
            .await?;
        retained.compare(
            &snapshot,
            self.predecessor.owner_fingerprint(),
            &self.boundary,
            inspected_at,
            observed,
        )?;
        store
            .inspect_coherent_recovery(
                self.predecessor.receipt(),
                &self.boundary,
                self.predecessor.owner_fingerprint(),
                ems_postgres_url,
            )
            .await?;
        Ok(())
    }

    /// Load the exact checkpoint-bound durable capture and its ordered fills
    /// from one coherent store snapshot. This is read-only; fills are parsed
    /// through the same strict conversion used by isolated ledger replay.
    pub async fn inspect_durable_capture_with_fills(
        &self,
        store: &mut OrderStore,
        ems_postgres_url: &str,
    ) -> Result<
        (
            apexes_backtest::observation_receipt::CapturedObservations,
            Vec<Fill>,
        ),
        CoherentInspectionError,
    > {
        self.encode()?;
        let snapshot = store
            .inspect_coherent_recovery(
                self.predecessor.receipt(),
                &self.boundary,
                self.predecessor.owner_fingerprint(),
                ems_postgres_url,
            )
            .await?;
        let fills = snapshot
            .fills
            .into_iter()
            .map(Fill::try_from)
            .collect::<Result<Vec<_>, _>>()
            .map_err(|_| CoherentInspectionError::Fill)?;
        let bytes = snapshot
            .capture
            .ok_or(crate::ObservationEvidenceError::Encoding)?;
        let capture = apexes_backtest::observation_receipt::CapturedObservations::decode_durable(
            &bytes,
            self.predecessor.receipt().cursor,
            self.boundary.checkpoint.cursor,
        )
        .map_err(crate::ObservationEvidenceError::History)?;
        Ok((capture, fills))
    }

    /// Load the exact checkpoint-bound durable capture. This is read-only
    /// and may describe unsupported risk slots; no restoration is performed.
    pub async fn inspect_durable_capture(
        &self,
        store: &mut OrderStore,
        ems_postgres_url: &str,
    ) -> Result<apexes_backtest::observation_receipt::CapturedObservations, CoherentInspectionError>
    {
        self.encode()?;
        let snapshot = store
            .inspect_coherent_recovery(
                self.predecessor.receipt(),
                &self.boundary,
                self.predecessor.owner_fingerprint(),
                ems_postgres_url,
            )
            .await?;
        let bytes = snapshot
            .capture
            .ok_or(crate::ObservationEvidenceError::Encoding)?;
        let capture = apexes_backtest::observation_receipt::CapturedObservations::decode_durable(
            &bytes,
            self.predecessor.receipt().cursor,
            self.boundary.checkpoint.cursor,
        )
        .map_err(crate::ObservationEvidenceError::History)?;
        Ok(capture)
    }

    /// Compare independent completed observation records to the retained
    /// receipt and exact selected durable journal. No replay or source
    /// completeness claim is made.
    pub async fn inspect_observation_evidence(
        &self,
        store: &mut OrderStore,
        ems_postgres_url: &str,
        retained: &crate::ObservationBoundaryEvidence,
        scope: &[(apexes_core::Venue, String)],
        records: &[apexes_backtest::observation_receipt::CompletedObservation],
    ) -> Result<(), CoherentInspectionError> {
        self.encode()?;
        store
            .inspect_coherent_recovery(
                self.predecessor.receipt(),
                &self.boundary,
                self.predecessor.owner_fingerprint(),
                ems_postgres_url,
            )
            .await?;
        retained.compare(
            self.predecessor.owner_fingerprint(),
            self.predecessor.receipt(),
            &self.boundary,
            scope,
            records,
        )?;
        store
            .inspect_coherent_recovery(
                self.predecessor.receipt(),
                &self.boundary,
                self.predecessor.owner_fingerprint(),
                ems_postgres_url,
            )
            .await?;
        Ok(())
    }

    /// Reconstruct owned inventory from the exact locked journal using
    /// caller-supplied wallet evidence and verify isolated strategy
    /// restoration. The supplied wallet is not fetched or authenticated
    /// here; authoritative exchange verification is a separate stage.
    pub async fn inspect<S: Strategy>(
        &self,
        store: &mut OrderStore,
        ems_postgres_url: &str,
        mut active: S,
        candidate: S,
        instruments: &[Instrument],
        wallet: &HashMap<String, SpotWalletBalance>,
    ) -> Result<CoherentRecoveryPreview, CoherentInspectionError> {
        self.encode()?;
        let snapshot = store
            .inspect_coherent_recovery(
                self.predecessor.receipt(),
                &self.boundary,
                self.predecessor.owner_fingerprint(),
                ems_postgres_url,
            )
            .await?;
        let scope: HashSet<_> = instruments
            .iter()
            .map(|i| (i.venue, i.symbol.as_str(), i.asset_class))
            .collect();
        if scope.len() != instruments.len()
            || scope.is_empty()
            || instruments.iter().any(|i| {
                i.venue != apexes_core::Venue::Binance
                    || i.asset_class != apexes_core::AssetClass::Spot
            })
            || snapshot
                .orders
                .iter()
                .any(|o| !scope.contains(&(o.venue, o.symbol.as_str(), o.asset_class)))
        {
            return Err(CoherentInspectionError::InstrumentScope);
        }
        let count = snapshot.orders.len();
        let ems_lifecycle = snapshot
            .ems
            .as_ref()
            .map(apexes_oms::EmsRecoverySnapshot::lifecycle)
            .transpose()?;
        let ems_children = ems_lifecycle
            .as_ref()
            .map(|ems| ems.child_execution_views(&snapshot.orders, &snapshot.fills))
            .transpose()?
            .unwrap_or_default();
        let fills = snapshot
            .fills
            .into_iter()
            .map(Fill::try_from)
            .collect::<Result<Vec<_>, _>>()
            .map_err(|_| CoherentInspectionError::Fill)?;
        let owned_positions = recover_spot_positions(instruments, &fills, wallet, false)?;
        let receipt = &self.boundary.checkpoint;
        restore(
            &mut active,
            candidate,
            &snapshot.envelope,
            &receipt.identity,
            receipt.cursor,
        )?;
        // Reverify the independently selected evidence after semantic
        // inspection. The result is point-in-time, not an execution lease.
        store
            .inspect_coherent_recovery(
                self.predecessor.receipt(),
                &self.boundary,
                self.predecessor.owner_fingerprint(),
                ems_postgres_url,
            )
            .await?;
        Ok(CoherentRecoveryPreview {
            cursor: receipt.cursor,
            owned_positions,
            wallet_balances: wallet.clone(),
            historical_fill_count: fills.len(),
            historical_order_count: count,
            ems_lifecycle,
            ems_children,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use apexes_strategy::checkpoint::{CheckpointReceipt, StateIdentity};
    use chrono::DateTime;
    use uuid::Uuid;

    fn pair() -> (RecoverySelection, CoherentCheckpointReceipt) {
        let previous = CheckpointReceipt {
            identity: StateIdentity {
                strategy: "counter".into(),
                revision: "1".into(),
                config_sha256: "a".repeat(64),
                scope: "live:owner:BTCUSDT".into(),
                payload_version: 1,
            },
            cursor: StateCursor {
                ordinal: 100,
                observed_at: DateTime::from_timestamp(1_800_000_000, 123).unwrap(),
            },
            envelope_sha256: "b".repeat(64),
        };
        let mut next = previous.clone();
        next.cursor.ordinal += 1;
        next.envelope_sha256 = "c".repeat(64);
        let selection = RecoverySelection::new(
            "d".repeat(64),
            previous,
            HashMap::from([("period".into(), Decimal::from(7))]),
        )
        .unwrap();
        let boundary = CoherentCheckpointReceipt {
            version: 1,
            checkpoint: next,
            run_scope: Uuid::new_v4(),
            last_intent: 1,
            fill_sequence: 2,
            terminal_sequence: 3,
            order_count: 1,
            fill_count: 1,
            journal_sha256: "e".repeat(64),
            capture_sha256: None,
            ems: None,
        };
        (selection, boundary)
    }

    #[test]
    fn coherent_receipt_file_preserves_exact_selection_and_never_overwrites() {
        let (previous, boundary) = pair();
        let selection = CoherentRecoverySelection::new(previous, boundary.clone()).unwrap();
        let dir = std::env::temp_dir().join(format!("apexes-coherent-receipt-{}", Uuid::new_v4()));
        std::fs::create_dir(&dir).unwrap();
        let path = dir.join("selected.json");
        selection.write_new(&path).unwrap();
        let loaded = CoherentRecoverySelection::read(&path).unwrap();
        assert_eq!(loaded.receipt(), &boundary);
        assert_eq!(loaded.initial_params()["period"], Decimal::from(7));
        let bytes = std::fs::read(&path).unwrap();
        assert!(selection.write_new(&path).is_err());
        assert_eq!(std::fs::read(&path).unwrap(), bytes);
        assert!(RecoverySelection::read(&path).is_err());
        for bad in [
            bytes[..bytes.len() - 1].to_vec(),
            [bytes, b" ".to_vec()].concat(),
            vec![b'x'; MAX_RECEIPT_FILE_BYTES + 1],
        ] {
            std::fs::write(&path, bad).unwrap();
            assert!(CoherentRecoverySelection::read(&path).is_err());
        }
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn incoherent_selection_rejects_invalid_identity_cursor_and_prefix() {
        let (previous, boundary) = pair();
        for invalid in [
            CoherentCheckpointReceipt {
                version: 2,
                ..boundary.clone()
            },
            CoherentCheckpointReceipt {
                run_scope: Uuid::nil(),
                ..boundary.clone()
            },
            CoherentCheckpointReceipt {
                last_intent: 0,
                ..boundary.clone()
            },
            CoherentCheckpointReceipt {
                order_count: 2049,
                ..boundary.clone()
            },
            CoherentCheckpointReceipt {
                fill_count: 8193,
                ..boundary.clone()
            },
            CoherentCheckpointReceipt {
                fill_sequence: 0,
                ..boundary.clone()
            },
            CoherentCheckpointReceipt {
                journal_sha256: "broken".into(),
                ..boundary.clone()
            },
        ] {
            assert!(CoherentRecoverySelection::new(previous.clone(), invalid).is_err());
        }
        let mut invalid = boundary.clone();
        invalid.checkpoint.cursor = previous.receipt().cursor;
        assert!(CoherentRecoverySelection::new(previous.clone(), invalid).is_err());
        let mut invalid = boundary;
        invalid.checkpoint.identity.revision = "other".into();
        assert!(CoherentRecoverySelection::new(previous, invalid).is_err());
    }
}
