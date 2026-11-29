//! F04.05: bounded multi-run flat Spot continuity inspection.
//! Independently requalify each link; never apply projected risk state.
use crate::{
    CoherentRecoverySelection, CombinedSeededRiskProjection, RemainingSeededRiskReceiptSelection,
    RemainingSeededRiskSelection, SeededMarketRiskEvidence, SeededRiskSuccessorReceiptSelection,
    SeededRiskSuccessorRun, StrategyRecoveryError, SuccessorContinuityError,
    SuccessorInspectionError, recovery_seeded_risk_successor_receipt::validate_sequence_links,
    recovery_successor::compare_execution_identities, requalify_seeded_risk_successor_receipt,
};
use apexes_backtest::observation_receipt::FillObservationPrefix;
use apexes_oms::{OrderStore, RemoteTerminalEvidence, TerminalOrderEvidence};
use apexes_strategy::Strategy;
use serde::{Deserialize, Serialize};
use std::collections::HashSet;

pub(crate) const MAX_RUNS: usize = 16;
pub(crate) const MAX_RECORDS_PER_RUN: i64 = 8192;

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

/// Canonical identity-set commitment from independently inspected terminal
/// evidence and freshly qualified local execution fill prefixes.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SeededRunExecutionIdentity {
    pub order_count: usize,
    pub exchange_order_count: usize,
    pub trade_count: usize,
    pub fill_count: usize,
    pub sha256: String,
}

fn execution_identity(
    terminals: &[TerminalOrderEvidence],
    fills: &[FillObservationPrefix],
) -> Result<SeededRunExecutionIdentity, StrategyRecoveryError> {
    // Sort by client identity and sort trades within each order. Preserve
    // the venue/symbol namespace and the exchange order/trade association.
    let mut orders = Vec::with_capacity(terminals.len());
    let mut exchange_order_count = 0;
    let mut trade_count = 0;
    for order in terminals {
        let remote = match &order.remote {
            RemoteTerminalEvidence::NotFound => None,
            RemoteTerminalEvidence::Found {
                exchange_order_id,
                trades,
                ..
            } => {
                let mut ids = trades
                    .iter()
                    .map(|t| t.exchange_trade_id.as_str())
                    .collect::<Vec<_>>();
                ids.sort_unstable();
                exchange_order_count += 1;
                trade_count += ids.len();
                Some((exchange_order_id.as_str(), ids))
            }
        };
        orders.push((
            order.client_order_id.0,
            order.venue,
            order.symbol.as_str(),
            remote,
        ));
    }
    orders.sort_unstable_by_key(|o| o.0);
    let mut fill_ids = fills.iter().map(|f| f.fill_id.0).collect::<Vec<_>>();
    fill_ids.sort_unstable();
    let sha256 = crate::recovery_collection_receipt::digest(
        b"apexes-seeded-risk-sequence-execution-identities-v1:",
        &(orders, fill_ids),
    )?;
    Ok(SeededRunExecutionIdentity {
        order_count: terminals.len(),
        exchange_order_count,
        trade_count,
        fill_count: fills.len(),
        sha256,
    })
}

/// Detached historical inspection. One projection per run, not a
/// counterfactual risk trajectory or a runtime state restoration.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SeededRiskSequenceQualification {
    pub remaining_sha256s: Vec<String>,
    pub successor_sha256s: Vec<String>,
    pub runs: Vec<CombinedSeededRiskProjection>,
    pub execution_identities: Vec<SeededRunExecutionIdentity>,
    pub opening_history_overlaps: Vec<crate::OpeningHistoryOverlap>,
    pub opening_history_agreements: Vec<crate::OpeningHistoryAgreement>,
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
    let mut execution_identities = Vec::with_capacity(runs.len());
    let mut opening_history_overlaps = Vec::new();
    let mut opening_history_agreements = Vec::new();
    for i in 0..runs.len() {
        let (left, right) = runs.split_at_mut(i + 1);
        let run = &mut left[i];
        if !right.is_empty() {
            let capture = run
                .selection
                .inspect_durable_capture(run.store, run.ems_postgres_url)
                .await?;
            for later in right {
                if let Some(agreement) =
                    crate::recovery_opening_history_overlap::compare_opening_histories(
                        run.evidence.seed,
                        run.evidence.execution.sha256,
                        later.evidence.seed,
                        later.evidence.execution.sha256,
                    )?
                {
                    opening_history_agreements.push(agreement);
                }
                if let Some(overlap) =
                    crate::recovery_opening_history_overlap::compare_history_overlap(
                        &capture,
                        run.selection.receipt(),
                        later.evidence.seed,
                        later.evidence.execution.sha256,
                    )?
                {
                    opening_history_overlaps.push(overlap);
                }
            }
        }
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
        let prefixes = run.evidence.execution.receipt.fill_prefixes();
        execution_identities.push(execution_identity(
            &closing.window.terminal_orders,
            prefixes,
        )?);
        terminals.extend(closing.window.terminal_orders);
        if prefixes.iter().any(|f| !fills.insert(f.fill_id)) {
            return Err(SuccessorContinuityError::ExecutionOverlap.into());
        }
    }
    compare_execution_identities(terminals.iter())?;
    Ok(SeededRiskSequenceQualification {
        remaining_sha256s: runs.iter().map(|r| r.remaining.sha256.into()).collect(),
        successor_sha256s: links.iter().map(|l| l.sha256.into()).collect(),
        execution_identities,
        opening_history_overlaps,
        opening_history_agreements,
        runs: runs
            .iter()
            .map(|r| r.selected.combined.receipt.projection())
            .collect(),
    })
}
