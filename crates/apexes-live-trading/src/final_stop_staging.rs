//! Explicit controlled-database diagnostic before ordinary terminal publication.
use crate::periodic_batch::{
    PeriodicBatchError, PeriodicBatchProposal, expected_batch_terminal, inspect_periodic_batch,
    publish_periodic_batch, stage_periodic_batch_rollback,
};
use crate::periodic_candidate_receipt::{
    PeriodicCandidateReceipt, PeriodicCandidateReceiptSelection,
};
use apexes_backtest::periodic_capture::{
    FinalStopDiagnostic, PeriodicAttempt, PeriodicCandidate, PeriodicRefusal,
};
use apexes_backtest::periodic_commitment::PeriodicCandidateSelection;
use apexes_oms::OrderManager;
use std::{
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FinalStopRefusal {
    NotExplicitStop,
    Candidate(PeriodicRefusal),
    MissingEarlierCandidate,
    Persistence,
    Batch(PeriodicBatchError),
    ManagerBusy,
    Publication(apexes_oms::BatchPublicationError),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RetainedStopReceipt {
    pub path: PathBuf,
    pub sha256: String,
}

/// Single-run output. The caller supplies an existing private directory
/// and retains the selected digests independently from the receipt files.
/// A failed diagnostic never authorizes recovery or replaces publication.
#[derive(Debug)]
pub struct FinalStopStaging {
    directory: PathBuf,
    retained: Vec<RetainedStopReceipt>,
    retained_bytes: usize,
    outcome: Option<Result<PeriodicBatchProposal, FinalStopRefusal>>,
    atomic_selection: Option<PathBuf>,
    attempt: Option<BatchPublicationIntent>,
    intent_sha256: Option<String>,
}

impl FinalStopStaging {
    pub fn new(directory: PathBuf) -> Self {
        Self {
            directory,
            retained: vec![],
            retained_bytes: 0,
            outcome: None,
            atomic_selection: None,
            attempt: None,
            intent_sha256: None,
        }
    }
    /// Explicit opt-in: a batch refusal aborts the stop without ordinary
    /// single-boundary fallback. Intended for controlled qualification.
    pub fn new_atomic_publication(directory: PathBuf, independent_selection_path: PathBuf) -> Self {
        Self {
            atomic_selection: Some(independent_selection_path),
            ..Self::new(directory)
        }
    }
    pub fn attempt(&self) -> Option<&BatchPublicationIntent> {
        self.attempt.as_ref()
    }
    pub fn intent_sha256(&self) -> Option<&str> {
        self.intent_sha256.as_deref()
    }
    pub fn retained(&self) -> &[RetainedStopReceipt] {
        &self.retained
    }
    pub fn outcome(&self) -> Option<&Result<PeriodicBatchProposal, FinalStopRefusal>> {
        self.outcome.as_ref()
    }
    pub(crate) fn fresh(&self) -> bool {
        self.retained.is_empty() && self.outcome.is_none() && self.attempt.is_none()
    }

    fn persist(
        &mut self,
        candidate: &PeriodicCandidate,
        name: &str,
    ) -> Result<PeriodicCandidateReceipt, FinalStopRefusal> {
        let fail = |_| FinalStopRefusal::Persistence;
        let digest = candidate
            .commitment_sha256()
            .map_err(|_| FinalStopRefusal::Persistence)?;
        let receipt = PeriodicCandidateReceipt::seal(PeriodicCandidateSelection {
            candidate,
            sha256: &digest,
        })
        .map_err(fail)?;
        let bytes = receipt.encode().map_err(fail)?.len();
        let total = self
            .retained_bytes
            .checked_add(bytes)
            .filter(|n| *n <= 32 * 1024 * 1024)
            .ok_or(FinalStopRefusal::Batch(PeriodicBatchError::Capacity))?;
        let path = self.directory.join(Path::new(name));
        receipt.write_new(&path).map_err(fail)?;
        self.retained_bytes = total;
        self.retained.push(RetainedStopReceipt {
            path: path.clone(),
            sha256: digest.clone(),
        });
        PeriodicCandidateReceipt::read(&path, &digest).map_err(fail)
    }
}

/// Selection intent is persisted before the write attempt. Its digest
/// must be retained separately if it is to be used after process loss.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BatchPublicationIntent {
    version: u32,
    pub batch_sha256: String,
    pub terminal: apexes_oms::CoherentCheckpointReceipt,
    pub candidate_sha256: Vec<String>,
}

impl BatchPublicationIntent {
    pub fn read(path: &Path, selected_sha256: &str) -> Result<Self, crate::StrategyRecoveryError> {
        use crate::StrategyRecoveryError::InvalidReceipt;
        use sha2::{Digest, Sha256};
        let bytes = crate::strategy_recovery::read_bounded_receipt_file(path, 32 * 1024)?;
        if format!("{:x}", Sha256::digest(&bytes)) != selected_sha256 {
            return Err(InvalidReceipt);
        }
        let value: Self = serde_json::from_slice(&bytes).map_err(|_| InvalidReceipt)?;
        if value.version != 1
            || !(2..=17).contains(&value.candidate_sha256.len())
            || serde_json::to_vec(&value).map_err(|_| InvalidReceipt)? != bytes
        {
            return Err(InvalidReceipt);
        }
        Ok(value)
    }
}

pub(crate) struct ManagedFinalStopDiagnostic<'a> {
    pub output: &'a mut FinalStopStaging,
    pub manager: Arc<tokio::sync::Mutex<OrderManager>>,
    pub explicit_stop: Arc<AtomicBool>,
    pub request: Arc<crate::order_executor_adapter::StopCheckpoint>,
}

// Classification is independent of persistence. A terminal inspection can
// legitimately refuse before an earlier-candidate check (for example when
// its bounded database inspection times out).
fn select_final_candidates(
    explicit: bool,
    attempts: &[PeriodicAttempt],
    final_candidate: Result<PeriodicCandidate, PeriodicRefusal>,
) -> Result<(Vec<&PeriodicCandidate>, PeriodicCandidate), FinalStopRefusal> {
    if !explicit {
        return Err(FinalStopRefusal::NotExplicitStop);
    }
    let terminal = final_candidate.map_err(FinalStopRefusal::Candidate)?;
    let earlier = attempts
        .iter()
        .filter_map(|a| a.result.as_ref().ok())
        .filter(|c| c.cursor.ordinal < terminal.cursor.ordinal)
        .collect::<Vec<_>>();
    if earlier.is_empty() {
        return Err(FinalStopRefusal::MissingEarlierCandidate);
    }
    Ok((earlier, terminal))
}

impl ManagedFinalStopDiagnostic<'_> {
    async fn stage(
        &mut self,
        attempts: &[PeriodicAttempt],
        final_candidate: Result<PeriodicCandidate, PeriodicRefusal>,
    ) -> Result<PeriodicBatchProposal, FinalStopRefusal> {
        let (earlier, terminal) = select_final_candidates(
            self.explicit_stop.load(Ordering::Acquire),
            attempts,
            final_candidate,
        )?;
        let mut receipts = Vec::with_capacity(earlier.len());
        for c in earlier {
            receipts.push(
                self.output
                    .persist(c, &format!("periodic-{}.receipt", c.cursor.ordinal))?,
            );
        }
        let final_receipt = self.output.persist(&terminal, "final.receipt")?;
        let selected = receipts
            .iter()
            .zip(&self.output.retained)
            .map(|(r, s)| PeriodicCandidateReceiptSelection {
                receipt: r,
                sha256: &s.sha256,
            })
            .collect::<Vec<_>>();
        let final_selected = PeriodicCandidateReceiptSelection {
            receipt: &final_receipt,
            sha256: &self
                .output
                .retained
                .last()
                .expect("persisted terminal")
                .sha256,
        };
        let proposal =
            inspect_periodic_batch(&selected, final_selected).map_err(FinalStopRefusal::Batch)?;
        if let Some(selection_path) = &self.output.atomic_selection {
            use sha2::{Digest, Sha256};
            let intent = BatchPublicationIntent {
                version: 1,
                batch_sha256: proposal.sha256().to_owned(),
                terminal: expected_batch_terminal(&proposal),
                candidate_sha256: self
                    .output
                    .retained
                    .iter()
                    .map(|r| r.sha256.clone())
                    .collect(),
            };
            let bytes = serde_json::to_vec(&intent).map_err(|_| FinalStopRefusal::Persistence)?;
            let digest = format!("{:x}", Sha256::digest(&bytes));
            let path = self.output.directory.join("batch-intent.json");
            crate::strategy_recovery::write_receipt_file(&path, &bytes)
                .map_err(|_| FinalStopRefusal::Persistence)?;
            // Persist the separately selected intent digest before any
            // database write. Caller controls the independent destination.
            crate::strategy_recovery::write_receipt_file(selection_path, digest.as_bytes())
                .map_err(|_| FinalStopRefusal::Persistence)?;
            self.output.intent_sha256 = Some(digest.clone());
            self.output.attempt = Some(
                BatchPublicationIntent::read(&path, &digest)
                    .map_err(|_| FinalStopRefusal::Persistence)?,
            );
            let mut manager = self
                .manager
                .try_lock()
                .map_err(|_| FinalStopRefusal::ManagerBusy)?;
            let receipt =
                publish_periodic_batch(&mut manager, &selected, final_selected, proposal.sha256())
                    .await
                    .map_err(FinalStopRefusal::Publication)?;
            if receipt != expected_batch_terminal(&proposal) {
                return Err(FinalStopRefusal::Publication(
                    apexes_oms::BatchPublicationError::Unknown,
                ));
            }
            *self.request.published.lock().map_err(|_| {
                FinalStopRefusal::Publication(apexes_oms::BatchPublicationError::Unknown)
            })? = Some(receipt);
            Ok(proposal)
        } else {
            let mut manager = self
                .manager
                .try_lock()
                .map_err(|_| FinalStopRefusal::ManagerBusy)?;
            stage_periodic_batch_rollback(&mut manager, &selected, final_selected)
                .await
                .map_err(FinalStopRefusal::Batch)
        }
    }
}

#[async_trait::async_trait]
impl FinalStopDiagnostic for ManagedFinalStopDiagnostic<'_> {
    async fn inspect(
        &mut self,
        attempts: &[PeriodicAttempt],
        final_candidate: Result<PeriodicCandidate, PeriodicRefusal>,
    ) -> Result<bool, apexes_core::ApexesError> {
        let result = self.stage(attempts, final_candidate).await;
        let refusal = result.as_ref().err().map(|e| format!("{e:?}"));
        self.output.outcome = Some(result);
        if self.output.atomic_selection.is_some() {
            if let Some(reason) = refusal {
                return Err(apexes_core::ApexesError::InvalidBacktestConfig {
                    reason: format!("atomic periodic batch publication refused: {reason}"),
                });
            }
            Ok(true)
        } else {
            Ok(false)
        }
    }
}

#[cfg(test)]
mod classification_tests {
    use super::*;
    use apexes_strategy::{
        PeriodicExecutionPrefix,
        checkpoint::{CheckpointReceipt, StateCursor, StateIdentity},
        periodic_journal::PeriodicJournalRows,
    };

    // These are detached synthetic candidates. Only the selection rule is
    // tested here; later receipt validation must still verify their bytes.
    fn candidate(ordinal: u64) -> PeriodicCandidate {
        let at = chrono::DateTime::from_timestamp(1_700_000_000, 0).unwrap();
        let rows = PeriodicJournalRows {
            orders: vec![],
            fills: vec![],
        };
        PeriodicCandidate {
            predecessor: CheckpointReceipt {
                identity: StateIdentity {
                    strategy: "fixture".into(),
                    revision: "fixture".into(),
                    config_sha256: "0".repeat(64),
                    scope: "fixture".into(),
                    payload_version: 1,
                },
                cursor: StateCursor {
                    ordinal: 1,
                    observed_at: at,
                },
                envelope_sha256: "0".repeat(64),
            },
            cursor: StateCursor {
                ordinal,
                observed_at: at,
            },
            envelope: vec![],
            observation_bytes: vec![],
            execution: PeriodicExecutionPrefix {
                owner_sha256: "0".repeat(64),
                journal_sha256: rows.journal_sha256(),
                rows,
                run_scope: uuid::Uuid::nil(),
                last_intent: 0,
                fill_sequence: 0,
                terminal_sequence: 0,
                order_count: 0,
                fill_count: 0,
                ems: None,
            },
        }
    }

    fn attempt(ordinal: u64, ok: bool) -> PeriodicAttempt {
        let value = candidate(ordinal);
        PeriodicAttempt {
            cursor: value.cursor,
            result: if ok {
                Ok(value)
            } else {
                Err(PeriodicRefusal::ExecutionPrefixUnavailable)
            },
        }
    }

    #[test]
    fn nonexplicit_stop_precedes_every_candidate_outcome() {
        let attempts = [attempt(2, true)];
        for result in [
            Ok(candidate(3)),
            Err(PeriodicRefusal::ExecutionPrefixUnavailable),
            Err(PeriodicRefusal::InvalidBoundary),
            Err(PeriodicRefusal::Capacity),
            Err(PeriodicRefusal::CaptureFailed),
        ] {
            assert_eq!(
                select_final_candidates(false, &attempts, result).unwrap_err(),
                FinalStopRefusal::NotExplicitStop
            );
        }
    }

    #[test]
    fn terminal_refusal_precedes_missing_earlier_candidate() {
        let attempts = [attempt(2, false)];
        for reason in [
            PeriodicRefusal::ExecutionPrefixUnavailable,
            PeriodicRefusal::InvalidBoundary,
            PeriodicRefusal::Capacity,
            PeriodicRefusal::CaptureFailed,
        ] {
            for earlier in [&[][..], &attempts[..]] {
                assert_eq!(
                    select_final_candidates(true, earlier, Err(reason)).unwrap_err(),
                    FinalStopRefusal::Candidate(reason)
                );
            }
        }
    }

    #[test]
    fn successful_terminal_requires_strictly_earlier_successful_candidate() {
        for attempts in [
            vec![],
            vec![attempt(2, false)],
            vec![attempt(3, true)],
            vec![attempt(4, true)],
            vec![attempt(2, false), attempt(3, true), attempt(4, true)],
        ] {
            assert_eq!(
                select_final_candidates(true, &attempts, Ok(candidate(3))).unwrap_err(),
                FinalStopRefusal::MissingEarlierCandidate
            );
        }
    }

    #[test]
    fn selection_preserves_only_earlier_successes_and_exact_terminal() {
        let attempts = [
            attempt(2, true),
            attempt(3, false),
            attempt(4, true),
            attempt(5, true),
            attempt(6, true),
        ];
        let (earlier, terminal) =
            select_final_candidates(true, &attempts, Ok(candidate(5))).unwrap();
        assert_eq!(
            earlier.iter().map(|c| c.cursor.ordinal).collect::<Vec<_>>(),
            vec![2, 4]
        );
        assert_eq!(terminal.cursor.ordinal, 5);
        assert!(std::ptr::eq(
            earlier[0],
            attempts[0].result.as_ref().unwrap()
        ));
    }
}
