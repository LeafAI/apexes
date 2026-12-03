//! Independent offline observation evidence; no live capture or replay.
use crate::strategy_recovery::{
    MAX_RECEIPT_FILE_BYTES, StrategyRecoveryError, digest_valid, read_bounded_receipt_file,
    read_receipt_file, write_receipt_file,
};
use apexes_backtest::observation_receipt::{
    CompletedObservation, ObservationError, ObservationReceipt, ObservationTimingExport,
};
use apexes_core::Venue;
use apexes_oms::CoherentCheckpointReceipt;
use apexes_strategy::checkpoint::CheckpointReceipt;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::path::Path;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ObservationBoundaryEvidence {
    version: u32,
    owner_fingerprint: String,
    predecessor: CheckpointReceipt,
    boundary: CoherentCheckpointReceipt,
    history: ObservationReceipt,
}

#[derive(Debug, thiserror::Error)]
pub enum ObservationEvidenceError {
    #[error("invalid observation evidence encoding")]
    Encoding,
    #[error("observation evidence belongs to a different boundary or owner")]
    Identity,
    #[error("observation evidence comparison refused: {0}")]
    History(#[from] ObservationError),
}

impl ObservationBoundaryEvidence {
    /// Independently retain the digest of supplied completed observations.
    /// The constructor cannot establish actual capture or completeness.
    pub fn new(
        owner_fingerprint: String,
        predecessor: CheckpointReceipt,
        boundary: CoherentCheckpointReceipt,
        history: ObservationReceipt,
    ) -> Result<Self, StrategyRecoveryError> {
        let evidence = Self {
            version: 1,
            owner_fingerprint,
            predecessor,
            boundary,
            history,
        };
        evidence.encode()?;
        Ok(evidence)
    }

    fn encode(&self) -> Result<Vec<u8>, StrategyRecoveryError> {
        if self.version != 1
            || self.boundary.version != 1
            || self.boundary.run_scope.is_nil()
            || !digest_valid(&self.owner_fingerprint)
            || self.predecessor.validate_metadata().is_err()
            || self.boundary.checkpoint.validate_metadata().is_err()
            || !digest_valid(&self.boundary.journal_sha256)
            || self
                .boundary
                .capture_sha256
                .as_ref()
                .is_some_and(|d| !digest_valid(d))
            || self.predecessor.identity != self.boundary.checkpoint.identity
            || self.history.predecessor != self.predecessor.cursor
            || self.history.through != self.boundary.checkpoint.cursor
            || self.history.validate().is_err()
        {
            return Err(StrategyRecoveryError::InvalidReceipt);
        }
        let bytes = serde_json::to_vec(self).map_err(|_| StrategyRecoveryError::InvalidReceipt)?;
        if bytes.len() > MAX_RECEIPT_FILE_BYTES {
            return Err(StrategyRecoveryError::InvalidReceipt);
        }
        Ok(bytes)
    }

    pub fn write_new(&self, path: &Path) -> Result<(), StrategyRecoveryError> {
        write_receipt_file(path, &self.encode()?)
    }
    pub fn read(path: &Path) -> Result<Self, StrategyRecoveryError> {
        let bytes = read_receipt_file(path)?;
        let evidence: Self =
            serde_json::from_slice(&bytes).map_err(|_| StrategyRecoveryError::InvalidReceipt)?;
        if evidence.encode()? != bytes {
            return Err(StrategyRecoveryError::InvalidReceipt);
        }
        Ok(evidence)
    }

    /// Exclusively retain the canonical boundary envelope and return its
    /// digest for independent selection. No live capture is attested.
    pub fn retain_selected_envelope(&self, path: &Path) -> Result<String, StrategyRecoveryError> {
        let bytes = self.encode()?;
        let digest = format!("{:x}", Sha256::digest(&bytes));
        write_receipt_file(path, &bytes)?;
        Ok(digest)
    }

    /// Read the exact independently selected boundary envelope.
    pub fn read_selected_envelope(
        path: &Path,
        sha256: &str,
    ) -> Result<Self, StrategyRecoveryError> {
        if !digest_valid(sha256) {
            return Err(StrategyRecoveryError::InvalidReceipt);
        }
        let bytes = read_receipt_file(path)?;
        if format!("{:x}", Sha256::digest(&bytes)) != sha256 {
            return Err(StrategyRecoveryError::InvalidReceipt);
        }
        let evidence: Self =
            serde_json::from_slice(&bytes).map_err(|_| StrategyRecoveryError::InvalidReceipt)?;
        if evidence.encode()? != bytes {
            return Err(StrategyRecoveryError::InvalidReceipt);
        }
        Ok(evidence)
    }

    /// Retain the exact supplied completed boundary observations as a
    /// timing-only export. No upstream completeness or live state is attested.
    pub fn retain_selected_timing_export(
        &self,
        path: &Path,
        owner: &str,
        predecessor: &CheckpointReceipt,
        boundary: &CoherentCheckpointReceipt,
        scope: &[(Venue, String)],
        records: &[CompletedObservation],
    ) -> Result<String, ObservationEvidenceError> {
        self.compare(owner, predecessor, boundary, scope, records)?;
        let export = ObservationTimingExport::from_selected_records(&self.history, scope, records)?;
        let bytes = export.encode(scope)?;
        let digest = format!("{:x}", Sha256::digest(&bytes));
        write_receipt_file(path, &bytes).map_err(|_| ObservationEvidenceError::Encoding)?;
        Ok(digest)
    }

    /// Read timing-only boundary evidence against independently selected
    /// identity, history and file digest. Does not restore executable state.
    pub fn read_selected_timing_export(
        &self,
        path: &Path,
        sha256: &str,
        owner: &str,
        predecessor: &CheckpointReceipt,
        boundary: &CoherentCheckpointReceipt,
        scope: &[(Venue, String)],
    ) -> Result<ObservationTimingExport, ObservationEvidenceError> {
        self.encode()
            .map_err(|_| ObservationEvidenceError::Encoding)?;
        if self.owner_fingerprint != owner
            || &self.predecessor != predecessor
            || &self.boundary != boundary
        {
            return Err(ObservationEvidenceError::Identity);
        }
        if !digest_valid(sha256) {
            return Err(ObservationEvidenceError::Encoding);
        }
        ObservationReceipt::validate_scope(scope)?;
        let bytes = read_bounded_receipt_file(path, ObservationTimingExport::MAX_BYTES)
            .map_err(|_| ObservationEvidenceError::Encoding)?;
        if format!("{:x}", Sha256::digest(&bytes)) != sha256 {
            return Err(ObservationEvidenceError::Encoding);
        }
        Ok(ObservationTimingExport::decode_verified(
            &bytes,
            &self.history,
            scope,
        )?)
    }

    pub(crate) fn compare(
        &self,
        owner: &str,
        predecessor: &CheckpointReceipt,
        boundary: &CoherentCheckpointReceipt,
        scope: &[(Venue, String)],
        records: &[CompletedObservation],
    ) -> Result<(), ObservationEvidenceError> {
        self.encode()
            .map_err(|_| ObservationEvidenceError::Encoding)?;
        if self.owner_fingerprint != owner
            || &self.predecessor != predecessor
            || &self.boundary != boundary
        {
            return Err(ObservationEvidenceError::Identity);
        }
        self.history.verify(scope, records)?;
        Ok(())
    }
}

/// Independently selected completed history ending at the original startup
/// checkpoint. This supplies a counterfactual opening price window, not
/// evidence that the running ledger consumed it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OpeningObservationEvidence {
    version: u32,
    owner_fingerprint: String,
    checkpoint: CheckpointReceipt,
    history: ObservationReceipt,
}

impl OpeningObservationEvidence {
    pub fn new(
        owner_fingerprint: String,
        checkpoint: CheckpointReceipt,
        history: ObservationReceipt,
    ) -> Result<Self, StrategyRecoveryError> {
        let evidence = Self {
            version: 1,
            owner_fingerprint,
            checkpoint,
            history,
        };
        evidence.encode()?;
        Ok(evidence)
    }

    fn encode(&self) -> Result<Vec<u8>, StrategyRecoveryError> {
        if self.version != 1
            || !digest_valid(&self.owner_fingerprint)
            || self.checkpoint.validate_metadata().is_err()
            || self.history.through != self.checkpoint.cursor
            || self.history.validate().is_err()
        {
            return Err(StrategyRecoveryError::InvalidReceipt);
        }
        let bytes = serde_json::to_vec(self).map_err(|_| StrategyRecoveryError::InvalidReceipt)?;
        if bytes.len() > MAX_RECEIPT_FILE_BYTES {
            return Err(StrategyRecoveryError::InvalidReceipt);
        }
        Ok(bytes)
    }

    pub fn write_new(&self, path: &Path) -> Result<(), StrategyRecoveryError> {
        write_receipt_file(path, &self.encode()?)
    }

    pub fn read(path: &Path) -> Result<Self, StrategyRecoveryError> {
        let bytes = read_receipt_file(path)?;
        let evidence: Self =
            serde_json::from_slice(&bytes).map_err(|_| StrategyRecoveryError::InvalidReceipt)?;
        if evidence.encode()? != bytes {
            return Err(StrategyRecoveryError::InvalidReceipt);
        }
        Ok(evidence)
    }

    /// Retain the canonical opening envelope exclusively and return its
    /// digest for independent selection. Does not attest source completeness.
    pub fn retain_selected_envelope(&self, path: &Path) -> Result<String, StrategyRecoveryError> {
        let bytes = self.encode()?;
        let digest = format!("{:x}", Sha256::digest(&bytes));
        write_receipt_file(path, &bytes)?;
        Ok(digest)
    }

    /// Require the independently selected exact envelope, not just an
    /// internally consistent history ending at the same checkpoint.
    pub fn read_selected_envelope(
        path: &Path,
        sha256: &str,
    ) -> Result<Self, StrategyRecoveryError> {
        if !digest_valid(sha256) {
            return Err(StrategyRecoveryError::InvalidReceipt);
        }
        let bytes = read_receipt_file(path)?;
        if format!("{:x}", Sha256::digest(&bytes)) != sha256 {
            return Err(StrategyRecoveryError::InvalidReceipt);
        }
        let evidence: Self =
            serde_json::from_slice(&bytes).map_err(|_| StrategyRecoveryError::InvalidReceipt)?;
        if evidence.encode()? != bytes {
            return Err(StrategyRecoveryError::InvalidReceipt);
        }
        Ok(evidence)
    }

    pub(crate) fn compare(
        &self,
        owner: &str,
        checkpoint: &CheckpointReceipt,
        scope: &[(Venue, String)],
        records: &[CompletedObservation],
        earliest_fill: Option<chrono::DateTime<chrono::Utc>>,
    ) -> Result<(), ObservationEvidenceError> {
        self.verify_history(owner, checkpoint, scope, records)?;
        // The receipt excludes observations at its opening timestamp.
        // Start strictly before every potentially relevant five-minute horizon.
        let earliest = earliest_fill.map_or(checkpoint.cursor.observed_at, |at| {
            at.min(checkpoint.cursor.observed_at)
        });
        let horizon = earliest
            .checked_sub_signed(chrono::TimeDelta::minutes(5))
            .ok_or(ObservationError::Time)?;
        if self.history.predecessor.observed_at >= horizon {
            return Err(ObservationError::Time.into());
        }
        Ok(())
    }

    /// Exclusively retain records matching the independently selected opening
    /// evidence. Preserve the returned file digest independently. No claim of
    /// actual source completeness or executable recovery state is made.
    pub fn retain_selected_timing_export(
        &self,
        path: &Path,
        owner: &str,
        checkpoint: &CheckpointReceipt,
        scope: &[(Venue, String)],
        records: &[CompletedObservation],
    ) -> Result<String, ObservationEvidenceError> {
        self.verify_history(owner, checkpoint, scope, records)?;
        let export = ObservationTimingExport::from_selected_records(&self.history, scope, records)?;
        let bytes = export.encode(scope)?;
        let digest = format!("{:x}", Sha256::digest(&bytes));
        write_receipt_file(path, &bytes).map_err(|_| ObservationEvidenceError::Encoding)?;
        Ok(digest)
    }

    /// Load timing-only evidence using an independently selected digest,
    /// owner, checkpoint and scope. Does not instantiate a strategy or
    /// establish upstream completeness or recovery authority.
    pub fn read_selected_timing_export(
        &self,
        path: &Path,
        sha256: &str,
        owner: &str,
        checkpoint: &CheckpointReceipt,
        scope: &[(Venue, String)],
    ) -> Result<ObservationTimingExport, ObservationEvidenceError> {
        self.encode()
            .map_err(|_| ObservationEvidenceError::Encoding)?;
        if self.owner_fingerprint != owner || &self.checkpoint != checkpoint {
            return Err(ObservationEvidenceError::Identity);
        }
        if !digest_valid(sha256) {
            return Err(ObservationEvidenceError::Encoding);
        }
        ObservationReceipt::validate_scope(scope)?;
        let bytes = read_bounded_receipt_file(path, ObservationTimingExport::MAX_BYTES)
            .map_err(|_| ObservationEvidenceError::Encoding)?;
        if format!("{:x}", Sha256::digest(&bytes)) != sha256 {
            return Err(ObservationEvidenceError::Encoding);
        }
        let export = ObservationTimingExport::decode_verified(&bytes, &self.history, scope)?;
        Ok(export)
    }

    pub(crate) fn history_receipt(&self) -> &ObservationReceipt {
        &self.history
    }

    /// Warm-up has a strategy-specific horizon, not a fee lookback.
    pub(crate) fn verify_history(
        &self,
        owner: &str,
        checkpoint: &CheckpointReceipt,
        scope: &[(Venue, String)],
        records: &[CompletedObservation],
    ) -> Result<(), ObservationEvidenceError> {
        self.encode()
            .map_err(|_| ObservationEvidenceError::Encoding)?;
        if self.owner_fingerprint != owner || &self.checkpoint != checkpoint {
            return Err(ObservationEvidenceError::Identity);
        }
        self.history.verify(scope, records)?;
        Ok(())
    }
}

#[cfg(test)]
mod opening_tests {
    use super::*;
    use apexes_backtest::observation_receipt::ObservationClock;
    use apexes_core::{MarketEvent, TradeEvent};
    use apexes_strategy::checkpoint::{StateCursor, StateIdentity};
    use chrono::{TimeDelta, Utc};
    use rust_decimal_macros::dec;

    #[test]
    fn boundary_timing_scope_preflight_precedes_candidate_file_access() {
        let at = chrono::DateTime::<Utc>::from_timestamp(1_800_000_000, 0).unwrap();
        let predecessor = CheckpointReceipt {
            identity: StateIdentity {
                strategy: "test".into(),
                revision: "1".into(),
                config_sha256: "a".repeat(64),
                scope: "scope".into(),
                payload_version: 1,
            },
            cursor: StateCursor {
                ordinal: 1,
                observed_at: at,
            },
            envelope_sha256: "b".repeat(64),
        };
        let checkpoint = CheckpointReceipt {
            cursor: StateCursor {
                ordinal: 2,
                observed_at: at + TimeDelta::seconds(1),
            },
            ..predecessor.clone()
        };
        let boundary = CoherentCheckpointReceipt {
            version: 1,
            checkpoint: checkpoint.clone(),
            run_scope: uuid::Uuid::new_v4(),
            last_intent: 0,
            fill_sequence: 0,
            terminal_sequence: 0,
            order_count: 0,
            fill_count: 0,
            journal_sha256: "d".repeat(64),
            capture_sha256: None,
            ems: None,
        };
        let scope = vec![(Venue::Binance, "BTCUSDT".into())];
        let records = [CompletedObservation {
            cursor: checkpoint.cursor,
            event: MarketEvent::Trade(TradeEvent {
                symbol: "BTCUSDT".into(),
                venue: Venue::Binance,
                price: dec!(100),
                quantity: dec!(1),
                side: None,
                trade_id: None,
                timestamp: checkpoint.cursor.observed_at,
            }),
        }];
        let history = ObservationReceipt::build(
            predecessor.cursor,
            checkpoint.cursor,
            ObservationClock::SourceAvailability,
            &scope,
            &records,
        )
        .unwrap();
        let owner = "c".repeat(64);
        let evidence = ObservationBoundaryEvidence::new(
            owner.clone(),
            predecessor.clone(),
            boundary.clone(),
            history,
        )
        .unwrap();
        let path = std::env::temp_dir().join(format!("apexes-absent-{}", uuid::Uuid::new_v4()));
        let digest = "e".repeat(64);
        assert!(matches!(
            evidence.read_selected_timing_export(
                &path,
                &digest,
                &owner,
                &predecessor,
                &boundary,
                &[]
            ),
            Err(ObservationEvidenceError::History(ObservationError::Scope))
        ));
        assert!(matches!(
            evidence.read_selected_timing_export(
                &path,
                &digest,
                &owner,
                &predecessor,
                &boundary,
                &scope
            ),
            Err(ObservationEvidenceError::Encoding)
        ));
    }

    #[test]
    fn opening_receipt_requires_exact_checkpoint_owner_scope_and_lookback() {
        let end = chrono::DateTime::<Utc>::from_timestamp(1_800_000_000, 0).unwrap();
        let checkpoint = CheckpointReceipt {
            identity: StateIdentity {
                strategy: "test".into(),
                revision: "1".into(),
                config_sha256: "a".repeat(64),
                scope: "scope".into(),
                payload_version: 1,
            },
            cursor: StateCursor {
                ordinal: 2,
                observed_at: end,
            },
            envelope_sha256: "b".repeat(64),
        };
        let owner = "c".repeat(64);
        let scope = [(Venue::Binance, "BNBUSDT".into())];
        let records = [CompletedObservation {
            cursor: checkpoint.cursor,
            event: MarketEvent::Trade(TradeEvent {
                symbol: "BNBUSDT".into(),
                venue: Venue::Binance,
                price: dec!(300),
                quantity: dec!(1),
                side: None,
                trade_id: None,
                timestamp: end,
            }),
        }];
        let make = |seconds| {
            let start = StateCursor {
                ordinal: 1,
                observed_at: end - TimeDelta::seconds(seconds),
            };
            let receipt = ObservationReceipt::build(
                start,
                checkpoint.cursor,
                ObservationClock::SourceAvailability,
                &scope,
                &records,
            )
            .unwrap();
            OpeningObservationEvidence::new(owner.clone(), checkpoint.clone(), receipt).unwrap()
        };
        let evidence = make(301);
        let directory =
            std::env::temp_dir().join(format!("apexes-opening-envelope-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir(&directory).unwrap();
        let path = directory.join("opening.json");
        let digest = evidence.retain_selected_envelope(&path).unwrap();
        assert_eq!(
            OpeningObservationEvidence::read_selected_envelope(&path, &digest).unwrap(),
            evidence
        );
        assert!(evidence.retain_selected_envelope(&path).is_err());
        let alternative = directory.join("alternative.json");
        let other = make(302);
        let other_digest = other.retain_selected_envelope(&alternative).unwrap();
        assert_ne!(digest, other_digest);
        assert_eq!(
            OpeningObservationEvidence::read_selected_envelope(&alternative, &other_digest)
                .unwrap(),
            other
        );
        assert!(OpeningObservationEvidence::read_selected_envelope(&alternative, &digest).is_err());
        let mut bytes = std::fs::read(&path).unwrap();
        bytes.push(b' ');
        let noncanonical = directory.join("noncanonical.json");
        std::fs::write(&noncanonical, &bytes).unwrap();
        let changed_digest = format!("{:x}", Sha256::digest(&bytes));
        assert!(
            OpeningObservationEvidence::read_selected_envelope(&noncanonical, &changed_digest)
                .is_err()
        );
        assert!(
            OpeningObservationEvidence::read_selected_envelope(&path, &digest.to_uppercase())
                .is_err()
        );
        std::fs::remove_dir_all(directory).unwrap();

        evidence
            .compare(&owner, &checkpoint, &scope, &records, None)
            .unwrap();
        assert!(
            evidence
                .compare(&"d".repeat(64), &checkpoint, &scope, &records, None)
                .is_err()
        );
        let mut other = checkpoint.clone();
        other.envelope_sha256 = "e".repeat(64);
        assert!(
            evidence
                .compare(&owner, &other, &scope, &records, None)
                .is_err()
        );
        assert!(
            evidence
                .compare(
                    &owner,
                    &checkpoint,
                    &[(Venue::Binance, "BTCUSDT".into())],
                    &records,
                    None
                )
                .is_err()
        );
        assert!(
            evidence
                .compare(&owner, &checkpoint, &scope, &[], None)
                .is_err()
        );
        assert!(
            make(300)
                .compare(&owner, &checkpoint, &scope, &records, None)
                .is_err()
        );
        assert!(
            evidence
                .compare(
                    &owner,
                    &checkpoint,
                    &scope,
                    &records,
                    Some(end - TimeDelta::seconds(2))
                )
                .is_err()
        );
    }
}
