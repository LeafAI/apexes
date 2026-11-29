//! F04.05 fresh periodic journal qualification; no publication authority.
use apexes_backtest::periodic_commitment::{
    PeriodicCandidateSelection, PeriodicCommitmentError, compare_periodic_extension,
};
use apexes_oms::OrderManager;

/// Check independently retained candidate digests and exact history
/// extension, then independently inspect the later execution prefix in
/// the still-running original manager. The observation bytes are selected
/// historical evidence; this does not replay the strategy or certify
/// external market provenance. Refuse if the run has already advanced
/// its durable execution beyond the selected later prefix or stopped.
pub async fn qualify_periodic_extension(
    manager: &mut OrderManager,
    earlier: PeriodicCandidateSelection<'_>,
    later: PeriodicCandidateSelection<'_>,
) -> Result<(), PeriodicCommitmentError> {
    compare_periodic_extension(earlier, later)?;
    let candidate = later.candidate;
    let inspected = tokio::time::timeout(
        std::time::Duration::from_millis(250),
        manager.inspect_periodic_candidate_prefix(
            &candidate.predecessor,
            candidate.cursor,
            candidate.execution.run_scope,
            candidate.execution.last_intent,
            &candidate.envelope,
        ),
    )
    .await
    .map_err(|_| PeriodicCommitmentError::FreshInspection)?
    .map_err(|_| PeriodicCommitmentError::FreshInspection)?;
    if inspected != candidate.execution {
        return Err(PeriodicCommitmentError::FreshInspection);
    }
    Ok(())
}
