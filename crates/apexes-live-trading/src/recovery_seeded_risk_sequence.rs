//! F04.05: bounded multi-run flat Spot continuity inspection.
//! Independently requalify each link; never apply projected risk state.
use crate::{
    CoherentRecoverySelection, CombinedSeededRiskProjection, RemainingSeededRiskReceiptSelection,
    RemainingSeededRiskSelection, SeededMarketRiskEvidence, SeededRiskSuccessorReceiptSelection,
    SeededRiskSuccessorRun, StrategyRecoveryError, SuccessorContinuityError,
    SuccessorInspectionError, recovery_seeded_risk_successor_receipt::validate_sequence_links,
    recovery_successor::compare_execution_identities, requalify_seeded_risk_successor_receipt,
};
use apexes_oms::OrderStore;
use apexes_strategy::Strategy;
use std::collections::HashSet;

const MAX_RUNS: usize = 16;
const MAX_RECORDS_PER_RUN: i64 = 8192;

/// One independently preserved run, selected once for the whole sequence.
/// The middle run is borrowed twice, with fresh isolated strategy candidates.
pub struct SeededRiskSequenceRun<'a> {
    pub selection: &'a CoherentRecoverySelection,
    pub store: &'a mut OrderStore,
    pub ems_postgres_url: &'a str,
    pub evidence: SeededMarketRiskEvidence<'a>,
    pub selected: RemainingSeededRiskSelection<'a>,
    pub remaining: RemainingSeededRiskReceiptSelection<'a>,
}

impl SeededRiskSequenceRun<'_> {
    fn for_link<S>(&mut self, strategies: ((S, S), (S, S))) -> SeededRiskSuccessorRun<'_, S> {
        SeededRiskSuccessorRun {
            selection: self.selection,
            store: &mut *self.store,
            ems_postgres_url: self.ems_postgres_url,
            strategies,
            evidence: self.evidence,
            selected: self.selected,
            remaining: self.remaining,
        }
    }
}

/// Detached historical inspection. One projection per run, not a
/// counterfactual risk trajectory or a runtime state restoration.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SeededRiskSequenceQualification {
    pub remaining_sha256s: Vec<String>,
    pub successor_sha256s: Vec<String>,
    pub runs: Vec<CombinedSeededRiskProjection>,
}

/// Qualify 3..=16 ordered flat executed runs, with exactly one independently
/// selected successor receipt per adjacent pair. The factory must supply
/// fresh isolated candidates on every call (including repeated middle runs).
pub async fn inspect_seeded_risk_sequence<S: Strategy>(
    runs: &mut [SeededRiskSequenceRun<'_>],
    links: &[SeededRiskSuccessorReceiptSelection<'_>],
    mut strategies: impl FnMut(usize) -> ((S, S), (S, S)),
) -> Result<SeededRiskSequenceQualification, SuccessorInspectionError> {
    if !(3..=MAX_RUNS).contains(&runs.len())
        || links.len() != runs.len() - 1
        || runs.iter().any(|r| {
            let b = r.selection.receipt();
            !(1..=MAX_RECORDS_PER_RUN).contains(&b.order_count)
                || !(1..=MAX_RECORDS_PER_RUN).contains(&b.fill_count)
        })
    {
        return Err(StrategyRecoveryError::InvalidReceipt.into());
    }
    validate_sequence_links(links)?;
    for (i, link) in links.iter().enumerate() {
        let (left, right) = runs.split_at_mut(i + 1);
        let a = &mut left[i];
        let b = &mut right[0];
        Box::pin(requalify_seeded_risk_successor_receipt(
            a.for_link(strategies(i)),
            b.for_link(strategies(i + 1)),
            *link,
        ))
        .await?;
    }
    // Adjacent qualification cannot detect a reused execution from a
    // nonadjacent run. Inspect each original closing collection exactly
    // once and compare the union; never count a middle run twice.
    let mut terminals = Vec::new();
    let mut fills = HashSet::new();
    for run in runs.iter_mut() {
        let e = run.evidence.transition;
        let closing = run
            .selection
            .inspect_spot_collection_receipt(
                run.store,
                run.ems_postgres_url,
                e.instruments,
                e.collections.closing,
                e.collections.closing_sha256,
            )
            .await?;
        terminals.extend(closing.window.terminal_orders);
        if run
            .evidence
            .execution
            .receipt
            .fill_prefixes()
            .iter()
            .any(|f| !fills.insert(f.fill_id))
        {
            return Err(SuccessorContinuityError::ExecutionOverlap.into());
        }
    }
    compare_execution_identities(terminals.iter())?;
    Ok(SeededRiskSequenceQualification {
        remaining_sha256s: runs.iter().map(|r| r.remaining.sha256.into()).collect(),
        successor_sha256s: links.iter().map(|l| l.sha256.into()).collect(),
        runs: runs
            .iter()
            .map(|r| r.selected.combined.receipt.projection())
            .collect(),
    })
}
