//! F04.05 detached periodic candidates; not committed recovery boundaries.
use crate::observation_receipt::CapturedObservations;
use apexes_strategy::{
    OrderExecutor, PeriodicExecutionPrefix, Strategy,
    checkpoint::{CheckpointReceipt, StateCursor, capture},
};

const MAX_ATTEMPTS: usize = 16;
pub(crate) const MAX_RETAINED_BYTES: usize = 32 * 1024 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PeriodicRefusal {
    InvalidBoundary,
    CaptureFailed,
    ExecutionPrefixUnavailable,
    Capacity,
}

/// Detached bytes are deliberately not a coherent checkpoint receipt.
/// The original predecessor remains the only eligible head/claim.
#[derive(Debug, Clone)]
pub struct PeriodicCandidate {
    pub predecessor: CheckpointReceipt,
    pub cursor: StateCursor,
    pub envelope: Vec<u8>,
    pub observation_bytes: Vec<u8>,
    pub execution: PeriodicExecutionPrefix,
}
#[derive(Debug)]
pub struct PeriodicAttempt {
    pub cursor: StateCursor,
    pub result: Result<PeriodicCandidate, PeriodicRefusal>,
}

/// Fixed completed-observation cadence and bounded retained attempts.
/// A refusal is recorded without changing trading or stop publication.
#[derive(Debug)]
pub struct PeriodicCapture {
    every: u64,
    limit: usize,
    bytes: usize,
    attempts: Vec<PeriodicAttempt>,
}
impl PeriodicCapture {
    pub fn new(every: u64, limit: usize) -> Result<Self, apexes_core::ApexesError> {
        if every == 0 || !(1..=MAX_ATTEMPTS).contains(&limit) {
            return Err(apexes_core::ApexesError::InvalidBacktestConfig {
                reason: "invalid periodic candidate cadence or attempt bound".into(),
            });
        }
        Ok(Self {
            every,
            limit,
            bytes: 0,
            attempts: vec![],
        })
    }
    pub fn attempts(&self) -> &[PeriodicAttempt] {
        &self.attempts
    }
    pub(crate) fn due(&self, previous: StateCursor, cursor: StateCursor) -> bool {
        self.attempts.len() < self.limit
            && cursor
                .ordinal
                .checked_sub(previous.ordinal)
                .is_some_and(|n| n > 0 && n.is_multiple_of(self.every))
    }
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn inspect(
        &mut self,
        previous: &CheckpointReceipt,
        cursor: StateCursor,
        last_intent: u64,
        parent_callbacks: &[apexes_strategy::ParentCallbackCheckpoint],
        strategy: &dyn Strategy,
        executor: &dyn OrderExecutor,
        snapshot: Result<CapturedObservations, PeriodicRefusal>,
    ) {
        let result = async {
            let snapshot = snapshot?;
            let envelope = capture(strategy, previous.identity.clone(), cursor)
                .map_err(|_| PeriodicRefusal::CaptureFailed)?;
            let observation_bytes = snapshot
                .encode_durable()
                .map_err(|_| PeriodicRefusal::CaptureFailed)?;
            let bytes = self
                .bytes
                .checked_add(envelope.len())
                .and_then(|n| n.checked_add(observation_bytes.len()))
                .filter(|n| *n <= MAX_RETAINED_BYTES)
                .ok_or(PeriodicRefusal::Capacity)?;
            let execution = executor
                .inspect_periodic_candidate_prefix_with_parent_callbacks(
                    previous,
                    cursor,
                    last_intent,
                    &envelope,
                    parent_callbacks,
                )
                .await
                .ok_or(PeriodicRefusal::ExecutionPrefixUnavailable)?;
            if !execution.valid_rows()
                || execution.last_intent != last_intent
                || usize::try_from(execution.fill_count).ok()
                    != Some(
                        snapshot
                            .fill_observation_prefixes
                            .as_ref()
                            .map_or(0, Vec::len),
                    )
            {
                return Err(PeriodicRefusal::ExecutionPrefixUnavailable);
            }
            let candidate = PeriodicCandidate {
                predecessor: previous.clone(),
                cursor,
                envelope,
                observation_bytes,
                execution,
            };
            let (_, commitment_bytes) = candidate
                .commitment()
                .map_err(|_| PeriodicRefusal::CaptureFailed)?;
            let bytes = bytes
                .checked_add(commitment_bytes)
                .filter(|n| *n <= MAX_RETAINED_BYTES)
                .ok_or(PeriodicRefusal::Capacity)?;
            self.bytes = bytes;
            Ok(candidate)
        }
        .await;
        self.attempts.push(PeriodicAttempt { cursor, result });
    }
}

/// Opt-in diagnostic at the real completed stop boundary, after the
/// supplemental source has quiesced and before ordinary publication.
/// Implementations cannot replace the final envelope or capture bytes.
#[async_trait::async_trait]
pub trait FinalStopDiagnostic: Send {
    /// Return true only when the exact final bytes were acknowledged by
    /// an alternate explicit terminal publisher. Errors forbid fallback.
    async fn inspect(
        &mut self,
        attempts: &[PeriodicAttempt],
        final_candidate: Result<PeriodicCandidate, PeriodicRefusal>,
    ) -> Result<bool, apexes_core::ApexesError>;
}

/// Capture from the exact bytes that will be passed to the terminal
/// publisher. Do not call the strategy checkpoint hook a second time.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn inspect_final_candidate(
    previous: &CheckpointReceipt,
    cursor: StateCursor,
    last_intent: u64,
    envelope: &[u8],
    observation_bytes: &[u8],
    executor: &dyn OrderExecutor,
    parent_callbacks: &[apexes_strategy::ParentCallbackCheckpoint],
    invalid: bool,
) -> Result<PeriodicCandidate, PeriodicRefusal> {
    if invalid {
        return Err(PeriodicRefusal::InvalidBoundary);
    }
    if envelope.len().saturating_add(observation_bytes.len()) > MAX_RETAINED_BYTES {
        return Err(PeriodicRefusal::Capacity);
    }
    let execution = executor
        .inspect_periodic_candidate_prefix_with_parent_callbacks(
            previous,
            cursor,
            last_intent,
            envelope,
            parent_callbacks,
        )
        .await
        .ok_or(PeriodicRefusal::ExecutionPrefixUnavailable)?;
    if execution.last_intent != last_intent {
        return Err(PeriodicRefusal::ExecutionPrefixUnavailable);
    }
    let candidate = PeriodicCandidate {
        predecessor: previous.clone(),
        cursor,
        envelope: envelope.to_vec(),
        observation_bytes: observation_bytes.to_vec(),
        execution,
    };
    candidate
        .commitment_sha256()
        .map_err(|_| PeriodicRefusal::CaptureFailed)?;
    Ok(candidate)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn cadence_is_relative_to_original_ordinal_and_refusals_consume_attempts() {
        assert!(PeriodicCapture::new(0, 1).is_err());
        assert!(PeriodicCapture::new(1, 0).is_err());
        assert!(PeriodicCapture::new(1, 17).is_err());
        let at = chrono::DateTime::from_timestamp(1_800_000_000, 0).unwrap();
        let cursor = |ordinal| StateCursor {
            ordinal,
            observed_at: at,
        };
        let mut capture = PeriodicCapture::new(2, 2).unwrap();
        assert!(!capture.due(cursor(11), cursor(10)));
        assert!(!capture.due(cursor(11), cursor(11)));
        assert!(!capture.due(cursor(11), cursor(12)));
        assert!(capture.due(cursor(11), cursor(13)));
        capture.attempts.push(PeriodicAttempt {
            cursor: cursor(13),
            result: Err(PeriodicRefusal::CaptureFailed),
        });
        assert!(!capture.due(cursor(11), cursor(14)));
        assert!(capture.due(cursor(11), cursor(15)));
        capture.attempts.push(PeriodicAttempt {
            cursor: cursor(15),
            result: Err(PeriodicRefusal::ExecutionPrefixUnavailable),
        });
        assert!(!capture.due(cursor(11), cursor(17)));
    }
}
