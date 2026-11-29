//! Explicit controlled-database diagnostic before ordinary terminal publication.
use crate::periodic_batch::{
    PeriodicBatchError, PeriodicBatchProposal, stage_periodic_batch_rollback,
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
}

impl FinalStopStaging {
    pub fn new(directory: PathBuf) -> Self {
        Self {
            directory,
            retained: vec![],
            retained_bytes: 0,
            outcome: None,
        }
    }
    pub fn retained(&self) -> &[RetainedStopReceipt] {
        &self.retained
    }
    pub fn outcome(&self) -> Option<&Result<PeriodicBatchProposal, FinalStopRefusal>> {
        self.outcome.as_ref()
    }
    pub(crate) fn fresh(&self) -> bool {
        self.retained.is_empty() && self.outcome.is_none()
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

pub(crate) struct ManagedFinalStopDiagnostic<'a> {
    pub output: &'a mut FinalStopStaging,
    pub manager: Arc<tokio::sync::Mutex<OrderManager>>,
    pub explicit_stop: Arc<AtomicBool>,
}

impl ManagedFinalStopDiagnostic<'_> {
    async fn stage(
        &mut self,
        attempts: &[PeriodicAttempt],
        final_candidate: Result<PeriodicCandidate, PeriodicRefusal>,
    ) -> Result<PeriodicBatchProposal, FinalStopRefusal> {
        if !self.explicit_stop.load(Ordering::Acquire) {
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
            .zip(self.output.retained())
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
        let mut manager = self
            .manager
            .try_lock()
            .map_err(|_| FinalStopRefusal::ManagerBusy)?;
        stage_periodic_batch_rollback(&mut manager, &selected, final_selected)
            .await
            .map_err(FinalStopRefusal::Batch)
    }
}

#[async_trait::async_trait]
impl FinalStopDiagnostic for ManagedFinalStopDiagnostic<'_> {
    async fn inspect(
        &mut self,
        attempts: &[PeriodicAttempt],
        final_candidate: Result<PeriodicCandidate, PeriodicRefusal>,
    ) {
        self.output.outcome = Some(self.stage(attempts, final_candidate).await);
    }
}
