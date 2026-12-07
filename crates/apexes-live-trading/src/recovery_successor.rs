//! Offline consecutive-run qualification. Existing singleton startup
//! claims remain unchanged; two independently preserved stores are needed.
use crate::{
    CoherentInspectionError, CoherentRecoverySelection, OfflineTransitionWitness,
    TransitionEvidence, WalletEvidence,
};
use apexes_oms::{OrderStore, RemoteTerminalEvidence, TerminalOrderEvidence};
use apexes_strategy::Strategy;
use std::collections::HashSet;

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum SuccessorContinuityError {
    #[error(
        "successor does not select the exact prior checkpoint, owner, configuration and a distinct run"
    )]
    Identity,
    #[error("successor opening wallet does not follow the prior inspection interval")]
    Interval,
    #[error("successor wallet differs from the prior closing wallet")]
    Wallet,
    #[error("cold successor cannot carry nonflat strategy positions or change tracked allocation")]
    Inventory,
    #[error("successor opening history disagrees with retained observations")]
    OpeningHistory,
    #[error("selected market source evidence does not qualify against the reference")]
    SourceEvidence,
    #[error("execution identities overlap between runs")]
    ExecutionOverlap,
    #[error(
        "successor opening risk state is missing, differs from independent evidence or prior closing state"
    )]
    RiskState,
}

#[derive(Debug, thiserror::Error)]
pub enum SuccessorInspectionError {
    #[error("offline boundary inspection failed: {0}")]
    Inspection(#[from] CoherentInspectionError),
    #[error("independently selected historical witness differs: {0}")]
    Witness(#[from] crate::StrategyRecoveryError),
    #[error("successor continuity refused: {0}")]
    Link(#[from] SuccessorContinuityError),
}

/// One independently preserved historical boundary and its selected evidence.
pub struct SuccessorRun<'a, S> {
    pub selection: &'a CoherentRecoverySelection,
    pub store: &'a mut OrderStore,
    pub ems_postgres_url: &'a str,
    pub strategies: (S, S),
    pub evidence: &'a TransitionEvidence<'a>,
    pub witness: &'a OfflineTransitionWitness,
}

fn compare_selection(
    prior: &CoherentRecoverySelection,
    next: &CoherentRecoverySelection,
) -> Result<(), SuccessorContinuityError> {
    use SuccessorContinuityError as E;
    if prior.receipt().checkpoint != *next.predecessor.receipt()
        || prior.predecessor.owner_fingerprint() != next.predecessor.owner_fingerprint()
        || prior.initial_params() != next.initial_params()
        || prior.receipt().run_scope == next.receipt().run_scope
        || prior.receipt().checkpoint.cursor.ordinal >= next.receipt().checkpoint.cursor.ordinal
        || prior.receipt().checkpoint.cursor.observed_at
            > next.receipt().checkpoint.cursor.observed_at
    {
        return Err(E::Identity);
    }
    Ok(())
}

fn compare_wallets(
    prior: &WalletEvidence,
    next: &WalletEvidence,
    inspected_at: chrono::DateTime<chrono::Utc>,
) -> Result<(), SuccessorContinuityError> {
    use SuccessorContinuityError as E;
    if prior.window.finished_at > inspected_at
        || inspected_at > next.window.started_at
        || next.window.finished_at < next.window.started_at
    {
        return Err(E::Interval);
    }
    if prior.owner_fingerprint != next.owner_fingerprint
        || prior.venue != next.venue
        || prior.asset_class != next.asset_class
        || !prior.account_wide_complete
        || !next.account_wide_complete
        || prior.balances != next.balances
    {
        return Err(E::Wallet);
    }
    Ok(())
}

fn compare_execution(
    prior: &[TerminalOrderEvidence],
    next: &[TerminalOrderEvidence],
) -> Result<(), SuccessorContinuityError> {
    compare_execution_identities(prior.iter().chain(next))
}

pub(crate) fn compare_execution_identities<'a>(
    evidence: impl IntoIterator<Item = &'a TerminalOrderEvidence>,
) -> Result<(), SuccessorContinuityError> {
    let mut clients = HashSet::new();
    let mut orders = HashSet::new();
    let mut trades = HashSet::new();
    for order in evidence {
        if !clients.insert(order.client_order_id) {
            return Err(SuccessorContinuityError::ExecutionOverlap);
        }
        if let RemoteTerminalEvidence::Found {
            exchange_order_id,
            trades: fills,
            ..
        } = &order.remote
        {
            if !orders.insert((
                order.venue,
                order.symbol.as_str(),
                exchange_order_id.as_str(),
            )) {
                return Err(SuccessorContinuityError::ExecutionOverlap);
            }
            for fill in fills {
                if !trades.insert((
                    order.venue,
                    order.symbol.as_str(),
                    fill.exchange_trade_id.as_str(),
                )) {
                    return Err(SuccessorContinuityError::ExecutionOverlap);
                }
            }
        }
    }
    Ok(())
}

fn compare_inventory(
    ledger: &apexes_backtest::ledger_evidence::LedgerEvidence,
    positions: &crate::ClosingPositionEvidence,
    allocation: &crate::OpeningTrackedAssetEvidence,
) -> Result<(), SuccessorContinuityError> {
    if !positions.positions.is_empty()
        || ledger.positions.iter().any(|p| !p.quantity.is_zero())
        || ledger.balances != allocation.balances
    {
        return Err(SuccessorContinuityError::Inventory);
    }
    Ok(())
}

/// Requalify both independent historical witnesses against their exact
/// durable stores, then check cold flat-boundary continuity. No state or
/// authority is returned. This does not prove absence of unseen activity
/// between wallet observations, carry risk state, or permit a new claim.
pub async fn inspect_offline_successor<S: Strategy, T: Strategy>(
    prior: SuccessorRun<'_, S>,
    next: SuccessorRun<'_, T>,
) -> Result<(), SuccessorInspectionError> {
    use SuccessorContinuityError as E;
    compare_selection(prior.selection, next.selection)?;
    let a = prior.evidence;
    let b = next.evidence;
    let qualified_prior = prior
        .selection
        .inspect_offline_transition(prior.store, prior.ems_postgres_url, prior.strategies, a)
        .await?;
    prior.witness.compare(&qualified_prior)?;
    let qualified_next = next
        .selection
        .inspect_offline_transition(next.store, next.ems_postgres_url, next.strategies, b)
        .await?;
    next.witness.compare(&qualified_next)?;
    if a.instruments != b.instruments
        || a.conversion.instruments != b.conversion.instruments
        || a.registered_risk != b.registered_risk
        || a.market_monitor != b.market_monitor
        || a.margin_tiers != b.margin_tiers
    {
        return Err(E::Identity.into());
    }
    compare_wallets(a.closing, &b.opening.wallet, a.inspected_at)?;
    compare_execution(&a.window.terminal_orders, &b.window.terminal_orders)?;
    let capture = prior
        .selection
        .inspect_durable_capture(prior.store, prior.ems_postgres_url)
        .await?;
    let ledger = capture.ledger.as_ref().ok_or(E::Inventory)?;
    compare_inventory(ledger, a.positions, b.allocation)?;
    let next_capture = next
        .selection
        .inspect_durable_capture(next.store, next.ems_postgres_url)
        .await?;
    if next_capture
        .records
        .first()
        .is_none_or(|record| record.cursor.observed_at <= b.opening.wallet.window.finished_at)
    {
        return Err(E::Interval.into());
    }
    Ok(())
}

/// Requalify two adjacent historical runs and require exact restored-ledger
/// continuity between their captures. Unlike `inspect_offline_successor`, this
/// path supports nonflat Spot positions when both captures retain complete
/// opening ledger snapshots and fee-attribution history. No state or authority
/// is returned.
pub async fn inspect_offline_successor_with_restored_ledger<S: Strategy, T: Strategy>(
    prior: SuccessorRun<'_, S>,
    next: SuccessorRun<'_, T>,
) -> Result<(), SuccessorInspectionError> {
    use SuccessorContinuityError as E;
    compare_selection(prior.selection, next.selection)?;
    let a = prior.evidence;
    let b = next.evidence;
    let qualified_prior = prior
        .selection
        .inspect_offline_transition(prior.store, prior.ems_postgres_url, prior.strategies, a)
        .await?;
    prior.witness.compare(&qualified_prior)?;
    let qualified_next = next
        .selection
        .inspect_offline_transition(next.store, next.ems_postgres_url, next.strategies, b)
        .await?;
    next.witness.compare(&qualified_next)?;
    if a.instruments != b.instruments
        || a.conversion.instruments != b.conversion.instruments
        || a.registered_risk != b.registered_risk
        || a.market_monitor != b.market_monitor
        || a.margin_tiers != b.margin_tiers
    {
        return Err(E::Identity.into());
    }
    compare_wallets(a.closing, &b.opening.wallet, a.inspected_at)?;
    compare_execution(&a.window.terminal_orders, &b.window.terminal_orders)?;
    let prior_capture = prior
        .selection
        .inspect_durable_capture(prior.store, prior.ems_postgres_url)
        .await?;
    let (next_capture, next_fills) = next
        .selection
        .inspect_durable_capture_with_fills(next.store, next.ems_postgres_url)
        .await?;
    let next_fills = crate::recovery_ledger::select_capture_fills(&next_capture, &next_fills)
        .map_err(CoherentInspectionError::Ledger)?;
    crate::recovery_ledger::compare_restored_ledger_handoff(
        &prior_capture,
        &next_capture,
        a.instruments,
        &next_fills,
    )
    .map_err(CoherentInspectionError::Ledger)?;
    if next_capture
        .records
        .first()
        .is_none_or(|record| record.cursor.observed_at <= b.opening.wallet.window.finished_at)
    {
        return Err(E::Interval.into());
    }
    Ok(())
}

/// One historical run with independently selected opening and closing
/// collection receipts, and a separately retained receipt-bound witness.
pub struct ReceiptBoundSuccessorRun<'a, S> {
    pub selection: &'a CoherentRecoverySelection,
    pub store: &'a mut OrderStore,
    pub ems_postgres_url: &'a str,
    pub strategies: (S, S),
    pub evidence: &'a crate::ReceiptTransitionEvidence<'a>,
    pub witness: &'a crate::ReceiptBoundTransitionWitness,
    pub witness_sha256: &'a str,
}

/// Requalify both receipt-bound runs and compare the exact historical
/// linkage. In addition to wallet equality, require the entire next
/// opening collection to follow the prior closing inspection. No live
/// state, risk carryover, funding proof or startup authority is issued.
pub async fn inspect_receipt_bound_successor<S: Strategy, T: Strategy>(
    prior: ReceiptBoundSuccessorRun<'_, S>,
    next: ReceiptBoundSuccessorRun<'_, T>,
) -> Result<(), SuccessorInspectionError> {
    inspect_receipt_bound_successor_inner(prior, next, None).await
}

/// additionally require the independently retained actual opening risk
/// snapshot, not just an equivalent pristine configuration. Legacy
/// captures without an opening snapshot cannot qualify.
pub async fn inspect_receipt_bound_risk_successor<S: Strategy, T: Strategy>(
    prior: ReceiptBoundSuccessorRun<'_, S>,
    next: ReceiptBoundSuccessorRun<'_, T>,
    independently_selected_opening: &apexes_backtest::observation_receipt::OpeningRiskSnapshot,
) -> Result<(), SuccessorInspectionError> {
    inspect_receipt_bound_successor_inner(prior, next, Some(independently_selected_opening)).await
}

async fn inspect_receipt_bound_successor_inner<S: Strategy, T: Strategy>(
    prior: ReceiptBoundSuccessorRun<'_, S>,
    next: ReceiptBoundSuccessorRun<'_, T>,
    independent_risk: Option<&apexes_backtest::observation_receipt::OpeningRiskSnapshot>,
) -> Result<(), SuccessorInspectionError> {
    use SuccessorContinuityError as E;
    compare_selection(prior.selection, next.selection)?;
    if prior.witness.sha256() != prior.witness_sha256
        || next.witness.sha256() != next.witness_sha256
        || prior.witness_sha256 == next.witness_sha256
    {
        return Err(crate::StrategyRecoveryError::InvalidReceipt.into());
    }
    let a = prior.evidence;
    let b = next.evidence;
    if a.instruments != b.instruments
        || a.conversion.instruments != b.conversion.instruments
        || a.registered_risk != b.registered_risk
        || a.market_monitor != b.market_monitor
        || a.margin_tiers != b.margin_tiers
    {
        return Err(E::Identity.into());
    }
    let (qualified_prior, _, prior_closing) = prior
        .selection
        .qualify_receipt_bound_transition(prior.store, prior.ems_postgres_url, prior.strategies, a)
        .await?;
    prior.witness.compare(&qualified_prior)?;
    let (qualified_next, next_opening, next_closing) = next
        .selection
        .qualify_receipt_bound_transition(next.store, next.ems_postgres_url, next.strategies, b)
        .await?;
    next.witness.compare(&qualified_next)?;
    if prior_closing.inspected_at > next_opening.open_before.started_at {
        return Err(E::Interval.into());
    }
    compare_wallets(
        &prior_closing.wallet,
        &next_opening.opening.wallet,
        prior_closing.inspected_at,
    )?;
    compare_execution(
        &prior_closing.window.terminal_orders,
        &next_closing.window.terminal_orders,
    )?;
    let capture = prior
        .selection
        .inspect_durable_capture(prior.store, prior.ems_postgres_url)
        .await?;
    let ledger = capture.ledger.as_ref().ok_or(E::Inventory)?;
    compare_inventory(ledger, a.positions, &next_opening.allocation)?;
    let next_capture = next
        .selection
        .inspect_durable_capture(next.store, next.ems_postgres_url)
        .await?;
    if next_capture
        .records
        .first()
        .is_none_or(|record| record.cursor.observed_at <= next_opening.inspected_at)
    {
        return Err(E::Interval.into());
    }
    if let Some(independent) = independent_risk {
        compare_opening_risk(
            &capture,
            &next_capture,
            independent,
            next_opening.inspected_at,
            next_closing.window.terminal_window.started_at,
        )?;
    }
    Ok(())
}

/// One independently preserved executed run, with all original seeded
/// evidence and independent selections of its complete risk witness.
pub struct SeededRiskSuccessorRun<'a, S> {
    pub selection: &'a CoherentRecoverySelection,
    pub store: &'a mut OrderStore,
    pub ems_postgres_url: &'a str,
    pub strategies: ((S, S), (S, S)),
    pub evidence: crate::SeededMarketRiskEvidence<'a>,
    pub selected: crate::RemainingSeededRiskSelection<'a>,
    pub remaining: crate::RemainingSeededRiskReceiptSelection<'a>,
}

/// Historical linkage only. Counterfactual states remain separate per run.
#[derive(Debug, Clone, PartialEq)]
pub struct SeededRiskSuccessorQualification {
    pub prior_remaining_sha256: String,
    pub next_remaining_sha256: String,
    pub prior: crate::CombinedSeededRiskProjection,
    pub next: crate::CombinedSeededRiskProjection,
    pub prior_closing: crate::ClosingRiskSnapshot,
    pub prior_closing_retained_at: chrono::DateTime<chrono::Utc>,
    pub next_opening: apexes_backtest::observation_receipt::OpeningRiskSnapshot,
    pub opening_history_overlap: crate::OpeningHistoryOverlap,
    pub opening_history_agreement: Option<crate::OpeningHistoryAgreement>,
}

/// Fully requalify both complete seeded-risk witnesses. Link only the
/// independently selected *actual* closing/opening risk handoffs, never
/// the projected states. Neither a successful link nor flat inventory is
/// a live startup permit, and unseen activity is not ruled out.
pub async fn inspect_seeded_risk_successor<S: Strategy, T: Strategy>(
    prior: SeededRiskSuccessorRun<'_, S>,
    next: SeededRiskSuccessorRun<'_, T>,
) -> Result<SeededRiskSuccessorQualification, SuccessorInspectionError> {
    use SuccessorContinuityError as E;
    compare_selection(prior.selection, next.selection)?;
    let a = prior.evidence.transition;
    let b = next.evidence.transition;
    if a.instruments != b.instruments
        || a.conversion.instruments != b.conversion.instruments
        || a.registered_risk != b.registered_risk
        || a.market_monitor != b.market_monitor
        || a.margin_tiers != b.margin_tiers
    {
        return Err(E::Identity.into());
    }
    if prior.remaining.sha256 == next.remaining.sha256 {
        return Err(crate::StrategyRecoveryError::InvalidReceipt.into());
    }
    let (_, prior_wallet) = prior
        .selection
        .inspect_opening_closing_pair(
            prior.store,
            prior.ems_postgres_url,
            a.instruments,
            a.collections,
        )
        .await?;
    let (next_wallet, next_closing_wallet) = next
        .selection
        .inspect_opening_closing_pair(
            next.store,
            next.ems_postgres_url,
            b.instruments,
            b.collections,
        )
        .await?;
    let prior_closing = prior
        .selection
        .inspect_closing_risk_receipt(
            prior.store,
            prior.ems_postgres_url,
            prior.evidence.handoffs.closing.receipt,
            prior.evidence.handoffs.closing.sha256,
        )
        .await?;
    let next_opening = next
        .selection
        .inspect_opening_risk_receipt(
            next.store,
            next.ems_postgres_url,
            next.evidence.handoffs.opening.receipt,
            next.evidence.handoffs.opening.sha256,
        )
        .await?;
    let retained_at = prior.evidence.handoffs.closing.receipt.retained_at();
    if prior_wallet.inspected_at > next_wallet.open_before.started_at
        || retained_at > next_wallet.open_before.started_at
        || prior_closing.captured_at > retained_at
        || retained_at > next_opening.captured_at
    {
        return Err(E::Interval.into());
    }
    compare_wallets(
        &prior_wallet.wallet,
        &next_wallet.opening.wallet,
        prior_wallet.inspected_at,
    )?;
    compare_execution(
        &prior_wallet.window.terminal_orders,
        &next_closing_wallet.window.terminal_orders,
    )?;
    let prior_fills = prior.evidence.execution.receipt.fill_prefixes();
    let next_fills = next.evidence.execution.receipt.fill_prefixes();
    let mut ids = HashSet::new();
    if prior_fills
        .iter()
        .chain(next_fills)
        .any(|f| !ids.insert(f.fill_id))
    {
        return Err(E::ExecutionOverlap.into());
    }
    // Read-only independent selection and fresh qualification of both
    // complete witnesses; the selected receipts cannot grant authority.
    Box::pin(prior.selection.requalify_remaining_seeded_risk_receipt(
        prior.store,
        prior.ems_postgres_url,
        prior.strategies,
        prior.evidence,
        prior.selected,
        prior.remaining,
    ))
    .await?;
    Box::pin(next.selection.requalify_remaining_seeded_risk_receipt(
        next.store,
        next.ems_postgres_url,
        next.strategies,
        next.evidence,
        next.selected,
        next.remaining,
    ))
    .await?;
    let capture = prior
        .selection
        .inspect_durable_capture(prior.store, prior.ems_postgres_url)
        .await?;
    let next_capture = next
        .selection
        .inspect_durable_capture(next.store, next.ems_postgres_url)
        .await?;
    compare_inventory(
        capture.ledger.as_ref().ok_or(E::Inventory)?,
        a.positions,
        &next_wallet.allocation,
    )?;
    if !b.positions.positions.is_empty()
        || next_capture
            .ledger
            .as_ref()
            .ok_or(E::Inventory)?
            .positions
            .iter()
            .any(|p| !p.quantity.is_zero())
    {
        return Err(E::Inventory.into());
    }
    if next_capture
        .records
        .first()
        .is_none_or(|r| r.cursor.observed_at <= next_wallet.inspected_at)
    {
        return Err(E::Interval.into());
    }
    let opening_history_overlap = crate::recovery_opening_history_overlap::compare_history_overlap(
        &capture,
        prior.selection.receipt(),
        next.evidence.seed,
        next.evidence.execution.sha256,
    )?
    .ok_or(E::OpeningHistory)?;
    let opening_history_agreement =
        crate::recovery_opening_history_overlap::compare_opening_histories(
            prior.evidence.seed,
            prior.evidence.execution.sha256,
            next.evidence.seed,
            next.evidence.execution.sha256,
        )?;
    compare_closing_capture(&prior_closing, &capture)?;
    compare_seeded_handoffs(&prior_closing, &next_opening)?;
    compare_opening_risk(
        &capture,
        &next_capture,
        &next_opening,
        next_wallet.inspected_at,
        next_closing_wallet.window.terminal_window.started_at,
    )?;
    Ok(SeededRiskSuccessorQualification {
        prior_remaining_sha256: prior.remaining.sha256.into(),
        next_remaining_sha256: next.remaining.sha256.into(),
        prior: prior.selected.combined.receipt.projection(),
        next: next.selected.combined.receipt.projection(),
        prior_closing,
        prior_closing_retained_at: retained_at,
        next_opening,
        opening_history_overlap,
        opening_history_agreement,
    })
}

// The separately retained closing receipt is selected independently from
// the durable capture. Bind every risk field and the capture timestamp before
// using it as the predecessor state for a successor handoff.
fn compare_closing_capture(
    closing: &crate::ClosingRiskSnapshot,
    capture: &apexes_backtest::observation_receipt::CapturedObservations,
) -> Result<(), SuccessorContinuityError> {
    use SuccessorContinuityError as E;
    if capture.closing_risk_captured_at != Some(closing.captured_at)
        || capture.registered_risk != closing.registered_risk
        || capture.market_monitor != closing.market_monitor
        || capture.margin_tiers != closing.margin_tiers
        || capture.market_monitor_unqualified != closing.market_monitor_unqualified
        || capture.margin_monitor_unqualified != closing.margin_monitor_unqualified
        || closing.market_monitor_unqualified
        || closing.margin_monitor_unqualified
    {
        return Err(E::RiskState);
    }
    Ok(())
}

fn compare_seeded_handoffs(
    closing: &crate::ClosingRiskSnapshot,
    opening: &apexes_backtest::observation_receipt::OpeningRiskSnapshot,
) -> Result<(), SuccessorContinuityError> {
    if closing.market_monitor_unqualified
        || closing.margin_monitor_unqualified
        || closing.registered_risk.is_none()
        || closing.registered_risk != opening.registered_risk
        || closing.market_monitor != opening.market_monitor
    {
        return Err(SuccessorContinuityError::RiskState);
    }
    Ok(())
}

// Both captures have already undergone complete independent isolated
// risk qualification. The actual pre-event state must equal the prior
// closing state, not merely its configuration; no reset is assumed.
fn compare_opening_risk(
    prior: &apexes_backtest::observation_receipt::CapturedObservations,
    next: &apexes_backtest::observation_receipt::CapturedObservations,
    independent: &apexes_backtest::observation_receipt::OpeningRiskSnapshot,
    opening_finished: chrono::DateTime<chrono::Utc>,
    closing_started: chrono::DateTime<chrono::Utc>,
) -> Result<(), SuccessorContinuityError> {
    use SuccessorContinuityError as E;
    let actual = next.opening_risk.as_ref().ok_or(E::RiskState)?;
    if actual != independent
        || actual.registered_risk != prior.registered_risk
        || actual.market_monitor != prior.market_monitor
        || next.margin_tiers != prior.margin_tiers
    {
        return Err(E::RiskState);
    }
    if actual.captured_at < opening_finished || actual.captured_at > closing_started {
        return Err(E::Interval);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{EvidenceWindow, RecoverySelection, SpotWalletBalance};
    use apexes_core::{AssetClass, OrderId, OrderStatus, Side, Venue};
    use apexes_oms::{CoherentCheckpointReceipt, ExchangeFill, OrderExecutionSnapshot};
    use apexes_strategy::checkpoint::{CheckpointReceipt, StateCursor, StateIdentity};
    use chrono::{DateTime, Utc};
    use rust_decimal_macros::dec;
    use std::collections::HashMap;
    use uuid::Uuid;

    fn at(n: i64) -> DateTime<Utc> {
        DateTime::from_timestamp(1_800_000_000 + n, 0).unwrap()
    }

    fn checkpoint(n: u64) -> CheckpointReceipt {
        CheckpointReceipt {
            identity: StateIdentity {
                strategy: "test".into(),
                revision: "1".into(),
                config_sha256: "a".repeat(64),
                scope: "scope".into(),
                payload_version: 1,
            },
            cursor: StateCursor {
                ordinal: n,
                observed_at: at(n as i64),
            },
            envelope_sha256: format!("{n:064x}"),
        }
    }

    fn selection(
        previous: CheckpointReceipt,
        next: CheckpointReceipt,
        owner: &str,
        parameter: i64,
        run: Uuid,
    ) -> CoherentRecoverySelection {
        CoherentRecoverySelection::new(
            RecoverySelection::new(
                owner.repeat(64),
                previous,
                HashMap::from([("factor".into(), parameter.into())]),
            )
            .unwrap(),
            CoherentCheckpointReceipt {
                version: 1,
                checkpoint: next,
                run_scope: run,
                last_intent: 0,
                fill_sequence: 0,
                terminal_sequence: 0,
                order_count: 0,
                fill_count: 0,
                journal_sha256: "b".repeat(64),
                capture_sha256: Some("c".repeat(64)),
                ems: None,
            },
        )
        .unwrap()
    }

    #[test]
    fn exact_link_requires_predecessor_owner_config_and_distinct_scope() {
        let run = Uuid::new_v4();
        let a = selection(checkpoint(1), checkpoint(2), "a", 1, run);
        let next_run = Uuid::new_v4();
        let b = selection(checkpoint(2), checkpoint(3), "a", 1, next_run);
        compare_selection(&a, &b).unwrap();
        let mut different = checkpoint(2);
        different.envelope_sha256 = "f".repeat(64);
        for wrong in [
            selection(different, checkpoint(3), "a", 1, next_run),
            selection(checkpoint(2), checkpoint(3), "d", 1, next_run),
            selection(checkpoint(2), checkpoint(3), "a", 2, next_run),
            selection(checkpoint(2), checkpoint(3), "a", 1, run),
        ] {
            assert_eq!(
                compare_selection(&a, &wrong),
                Err(SuccessorContinuityError::Identity)
            );
        }
        assert_eq!(
            compare_selection(&b, &a),
            Err(SuccessorContinuityError::Identity)
        );
    }

    fn wallet(n: i64) -> WalletEvidence {
        WalletEvidence {
            window: EvidenceWindow {
                started_at: at(n),
                finished_at: at(n),
            },
            owner_fingerprint: "a".repeat(64),
            venue: Venue::Binance,
            asset_class: AssetClass::Spot,
            account_wide_complete: true,
            balances: HashMap::from([
                (
                    "BTC".into(),
                    SpotWalletBalance {
                        free: dec!(0),
                        locked: dec!(0),
                    },
                ),
                (
                    "USDT".into(),
                    SpotWalletBalance {
                        free: dec!(100),
                        locked: dec!(0),
                    },
                ),
            ]),
        }
    }

    #[test]
    fn wallet_link_requires_complete_equal_assets_and_ordered_intervals() {
        let a = wallet(3);
        let b = wallet(5);
        compare_wallets(&a, &b, at(4)).unwrap();
        assert_eq!(
            compare_wallets(&a, &b, at(6)),
            Err(SuccessorContinuityError::Interval)
        );
        let mut changed = b.clone();
        changed.balances.remove("BTC");
        assert_eq!(
            compare_wallets(&a, &changed, at(4)),
            Err(SuccessorContinuityError::Wallet)
        );
        let mut changed = b.clone();
        changed.balances.get_mut("USDT").unwrap().free = dec!(99);
        assert_eq!(
            compare_wallets(&a, &changed, at(4)),
            Err(SuccessorContinuityError::Wallet)
        );
        let mut changed = b.clone();
        changed.owner_fingerprint = "b".repeat(64);
        assert_eq!(
            compare_wallets(&a, &changed, at(4)),
            Err(SuccessorContinuityError::Wallet)
        );
        let mut changed = b.clone();
        changed.venue = Venue::Coinbase;
        assert_eq!(
            compare_wallets(&a, &changed, at(4)),
            Err(SuccessorContinuityError::Wallet)
        );
        let mut changed = b.clone();
        changed.asset_class = AssetClass::Perpetual;
        assert_eq!(
            compare_wallets(&a, &changed, at(4)),
            Err(SuccessorContinuityError::Wallet)
        );
        let mut changed = b;
        changed.account_wide_complete = false;
        assert_eq!(
            compare_wallets(&a, &changed, at(4)),
            Err(SuccessorContinuityError::Wallet)
        );
    }

    fn terminal(id: &str, trade: &str) -> TerminalOrderEvidence {
        TerminalOrderEvidence {
            client_order_id: OrderId(Uuid::new_v4()),
            venue: Venue::Binance,
            asset_class: AssetClass::Spot,
            symbol: "BTCUSDT".into(),
            side: Side::Buy,
            remote: RemoteTerminalEvidence::Found {
                exchange_order_id: id.into(),
                execution: OrderExecutionSnapshot {
                    status: OrderStatus::Filled,
                    executed_quantity: dec!(1),
                },
                trades: vec![ExchangeFill {
                    exchange_trade_id: trade.into(),
                    price: dec!(100),
                    quantity: dec!(1),
                    fee: dec!(0),
                    fee_currency: None,
                    filled_at: at(1),
                }],
            },
        }
    }

    #[test]
    fn duplicate_client_exchange_order_and_trade_identities_refused() {
        let a = terminal("1", "1");
        let b = terminal("2", "2");
        compare_execution(std::slice::from_ref(&a), std::slice::from_ref(&b)).unwrap();
        let mut duplicate_client = b;
        duplicate_client.client_order_id = a.client_order_id;
        for duplicate in [duplicate_client, terminal("1", "3"), terminal("3", "1")] {
            assert_eq!(
                compare_execution(std::slice::from_ref(&a), &[duplicate]),
                Err(SuccessorContinuityError::ExecutionOverlap)
            );
        }
    }

    #[test]
    fn exchange_identity_reuse_is_scoped_by_venue_and_symbol() {
        let a = terminal("shared-order", "shared-trade");
        let mut another_symbol = terminal("shared-order", "shared-trade");
        another_symbol.symbol = "ETHUSDT".into();
        compare_execution_identities([&a, &another_symbol]).unwrap();

        let mut another_venue = terminal("shared-order", "shared-trade");
        another_venue.venue = Venue::Coinbase;
        compare_execution_identities([&a, &another_venue]).unwrap();

        let mut duplicate_client = another_symbol;
        duplicate_client.client_order_id = a.client_order_id;
        assert_eq!(
            compare_execution_identities([&a, &duplicate_client]),
            Err(SuccessorContinuityError::ExecutionOverlap)
        );
    }

    #[test]
    fn execution_union_refuses_nonadjacent_identity_reuse() {
        let a = terminal("1", "1");
        let b = terminal("2", "2");
        let c = terminal("3", "3");
        compare_execution_identities([&a, &b, &c]).unwrap();
        let mut duplicate_client = c;
        duplicate_client.client_order_id = a.client_order_id;
        for duplicate in [duplicate_client, terminal("1", "3"), terminal("3", "1")] {
            // Every adjacent pair can qualify despite the nonadjacent reuse.
            compare_execution(std::slice::from_ref(&a), std::slice::from_ref(&b)).unwrap();
            compare_execution(std::slice::from_ref(&b), std::slice::from_ref(&duplicate)).unwrap();
            assert_eq!(
                compare_execution_identities([&a, &b, &duplicate]),
                Err(SuccessorContinuityError::ExecutionOverlap)
            );
        }
    }

    #[test]
    fn inventory_requires_flat_and_exact_tracked_balances() {
        let a = selection(checkpoint(1), checkpoint(2), "a", 1, Uuid::new_v4());
        let mut positions = crate::ClosingPositionEvidence {
            version: 1,
            owner_fingerprint: "a".repeat(64),
            boundary: a.receipt().clone(),
            captured_at: at(3),
            symbols: vec!["BTCUSDT".into()],
            positions: vec![],
        };
        let balances = vec![("BTC".into(), dec!(0)), ("USDT".into(), dec!(100))];
        let ledger = apexes_backtest::ledger_evidence::LedgerEvidence {
            version: 1,
            scope: vec![(Venue::Binance, "BTCUSDT".into())],
            balances: balances.clone(),
            positions: vec![],
            realized_pnl: vec![],
            fee_valuation: None,
        };
        let mut allocation = crate::OpeningTrackedAssetEvidence {
            version: 1,
            predecessor: a.receipt().checkpoint.clone(),
            owner_fingerprint: "a".repeat(64),
            captured_at: at(5),
            balances,
        };
        compare_inventory(&ledger, &positions, &allocation).unwrap();
        allocation.balances.remove(0);
        assert_eq!(
            compare_inventory(&ledger, &positions, &allocation),
            Err(SuccessorContinuityError::Inventory)
        );
        allocation.balances = ledger.balances.clone();
        positions.positions.push(crate::ClosingSpotPosition {
            symbol: "BTCUSDT".into(),
            quantity: dec!(1),
            average_entry_price: dec!(100),
        });
        assert_eq!(
            compare_inventory(&ledger, &positions, &allocation),
            Err(SuccessorContinuityError::Inventory)
        );
    }
    #[test]
    fn rounded_open_inventory_cannot_cross_flat_successor_gate() {
        let a = selection(checkpoint(1), checkpoint(2), "a", 1, Uuid::new_v4());
        let rounded = dec!(100.10010010010010010010010010);
        let mut positions = crate::ClosingPositionEvidence {
            version: 1,
            owner_fingerprint: "a".repeat(64),
            boundary: a.receipt().clone(),
            captured_at: at(3),
            symbols: vec!["BTCUSDT".into()],
            positions: vec![crate::ClosingSpotPosition {
                symbol: "BTCUSDT".into(),
                quantity: dec!(0.999),
                average_entry_price: rounded,
            }],
        };
        let balances = vec![("BTC".into(), dec!(0.999)), ("USDT".into(), dec!(900))];
        let ledger = apexes_backtest::ledger_evidence::LedgerEvidence {
            version: 1,
            scope: vec![(Venue::Binance, "BTCUSDT".into())],
            balances: balances.clone(),
            positions: vec![apexes_strategy::Position {
                symbol: "BTCUSDT".into(),
                quantity: dec!(0.999),
                average_entry_price: rounded,
                leverage: None,
                margin_mode: None,
                allocated_margin: dec!(0),
            }],
            realized_pnl: vec![],
            fee_valuation: None,
        };
        let allocation = crate::OpeningTrackedAssetEvidence {
            version: 1,
            predecessor: a.receipt().checkpoint.clone(),
            owner_fingerprint: "a".repeat(64),
            captured_at: at(5),
            balances,
        };
        // Equal cash allocation cannot make an owned open position flat.
        assert_eq!(
            compare_inventory(&ledger, &positions, &allocation),
            Err(SuccessorContinuityError::Inventory)
        );
        positions.positions.clear();
        // Omitting the independent position row cannot bypass the
        // separate actual retained-ledger nonflat check.
        assert_eq!(
            compare_inventory(&ledger, &positions, &allocation),
            Err(SuccessorContinuityError::Inventory)
        );
    }

    #[test]
    fn risk_boundary_refuses_missing_snapshot_reset_and_clock_regression() {
        use apexes_backtest::observation_receipt::{
            CapturedObservations, ObservationClock, ObservationReceipt, OpeningRiskSnapshot,
        };
        use apexes_risk::{CompositeRiskChecker, LimitChecker, RegisteredRiskState, RiskLimits};
        let checker = CompositeRiskChecker::new().with_pre_trade_check(Box::new(
            LimitChecker::new(RiskLimits {
                max_daily_trade_count: Some(2),
                ..Default::default()
            }),
        ));
        let pristine = checker.inspect_registered_state().unwrap();
        let mut retained = pristine.clone();
        let RegisteredRiskState::Limits(limits) = &mut retained.pre_trade[0] else {
            panic!("limit slot")
        };
        limits.day = Some(at(1).date_naive());
        limits.trade_count = 1;
        limits.traded_volume = dec!(1);
        retained.validate().unwrap();
        let snapshot = OpeningRiskSnapshot {
            captured_at: at(4),
            registered_risk: Some(retained.clone()),
            market_monitor: None,
        };
        let prior = CapturedObservations {
            receipt: ObservationReceipt {
                version: 1,
                predecessor: checkpoint(1).cursor,
                through: checkpoint(2).cursor,
                clock: ObservationClock::SourceAvailability,
                count: 1,
                sha256: "a".repeat(64),
            },
            scope: vec![],
            records: vec![],
            registered_risk: Some(retained),
            market_monitor_unqualified: false,
            margin_monitor_unqualified: false,
            market_monitor: None,
            margin_tiers: None,
            funding_settlements: None,
            ledger: None,
            opening_ledger: None,
            fill_observation_prefixes: None,
            opening_risk: None,
            closing_risk_captured_at: None,
            order_acceptances: None,
            risk_fill_observations: None,
            margin_ticks: None,
            equity_observations: None,
        };
        // The retained closing receipt must be the exact risk state and
        // capture instant carried by the durable boundary, not merely a
        // state that happens to agree with the next opening snapshot.
        let market_monitor =
            apexes_risk::MarketConditionMonitor::new(apexes_risk::MarketConditionConfig {
                volatility_threshold: dec!(100),
                jump_threshold_pct: dec!(0.05),
                sensitivity: dec!(2),
                volatility_window: 20,
                price_source: apexes_risk::PriceSource::Trade,
                account_equity_volatility_threshold: None,
                include_spot: false,
            })
            .inspect_checkpoint()
            .unwrap();
        let margin_tiers = vec![(
            "BTCUSDT".into(),
            apexes_strategy::MarginTierTable {
                tiers: vec![apexes_strategy::MarginTier {
                    notional_floor: dec!(0),
                    max_leverage: dec!(20),
                    maintenance_margin_rate: dec!(0.005),
                    maintenance_amount: dec!(0),
                }],
            },
        )];
        let capture = CapturedObservations {
            closing_risk_captured_at: Some(at(3)),
            market_monitor: Some(market_monitor),
            margin_tiers: Some(margin_tiers),
            ..prior.clone()
        };
        let closing = crate::ClosingRiskSnapshot {
            captured_at: at(3),
            registered_risk: capture.registered_risk.clone(),
            market_monitor: capture.market_monitor.clone(),
            margin_tiers: capture.margin_tiers.clone(),
            market_monitor_unqualified: false,
            margin_monitor_unqualified: false,
        };
        compare_closing_capture(&closing, &capture).unwrap();

        // The independently retained closing snapshot must bind every
        // persisted field, not just the risk checker state. Exercise each
        // field independently so a future additive field cannot silently
        // become an untested continuity gap.
        let mut changed = closing.clone();
        changed.captured_at = at(4);
        assert_eq!(
            compare_closing_capture(&changed, &capture),
            Err(SuccessorContinuityError::RiskState)
        );

        let mut changed = closing.clone();
        changed.registered_risk = None;
        assert_eq!(
            compare_closing_capture(&changed, &capture),
            Err(SuccessorContinuityError::RiskState)
        );

        let mut changed = closing.clone();
        changed.market_monitor = Some(
            apexes_risk::MarketConditionMonitor::new(apexes_risk::MarketConditionConfig {
                volatility_threshold: dec!(100),
                jump_threshold_pct: dec!(0.05),
                sensitivity: dec!(3),
                volatility_window: 20,
                price_source: apexes_risk::PriceSource::Trade,
                account_equity_volatility_threshold: None,
                include_spot: false,
            })
            .inspect_checkpoint()
            .unwrap(),
        );
        assert_eq!(
            compare_closing_capture(&changed, &capture),
            Err(SuccessorContinuityError::RiskState)
        );

        let mut changed = closing.clone();
        changed.margin_tiers = Some(vec![(
            "BTCUSDT".into(),
            apexes_strategy::MarginTierTable {
                tiers: vec![apexes_strategy::MarginTier {
                    notional_floor: dec!(0),
                    max_leverage: dec!(25),
                    maintenance_margin_rate: dec!(0.005),
                    maintenance_amount: dec!(0),
                }],
            },
        )]);
        assert_eq!(
            compare_closing_capture(&changed, &capture),
            Err(SuccessorContinuityError::RiskState)
        );

        for (mut changed, field) in [
            (
                {
                    let mut value = closing.clone();
                    value.market_monitor_unqualified = true;
                    value
                },
                "market",
            ),
            (
                {
                    let mut value = closing.clone();
                    value.margin_monitor_unqualified = true;
                    value
                },
                "margin",
            ),
        ] {
            assert_eq!(
                compare_closing_capture(&changed, &capture),
                Err(SuccessorContinuityError::RiskState),
                "{field}"
            );
            changed.market_monitor_unqualified = false;
            changed.margin_monitor_unqualified = false;
        }

        let mut changed_capture = capture.clone();
        changed_capture.registered_risk = None;
        assert_eq!(
            compare_closing_capture(&closing, &changed_capture),
            Err(SuccessorContinuityError::RiskState)
        );
        let mut changed_capture = capture.clone();
        changed_capture.market_monitor = None;
        assert_eq!(
            compare_closing_capture(&closing, &changed_capture),
            Err(SuccessorContinuityError::RiskState)
        );
        let mut changed_capture = capture.clone();
        changed_capture.margin_tiers = None;
        assert_eq!(
            compare_closing_capture(&closing, &changed_capture),
            Err(SuccessorContinuityError::RiskState)
        );
        let mut unqualified_pair = closing.clone();
        unqualified_pair.market_monitor_unqualified = true;
        let mut unqualified_capture = capture.clone();
        unqualified_capture.market_monitor_unqualified = true;
        assert_eq!(
            compare_closing_capture(&unqualified_pair, &unqualified_capture),
            Err(SuccessorContinuityError::RiskState)
        );
        let mut unqualified_pair = closing.clone();
        unqualified_pair.margin_monitor_unqualified = true;
        let mut unqualified_capture = capture.clone();
        unqualified_capture.margin_monitor_unqualified = true;
        assert_eq!(
            compare_closing_capture(&unqualified_pair, &unqualified_capture),
            Err(SuccessorContinuityError::RiskState)
        );

        let mut changed_capture = capture.clone();
        changed_capture.closing_risk_captured_at = None;
        assert_eq!(
            compare_closing_capture(&closing, &changed_capture),
            Err(SuccessorContinuityError::RiskState)
        );
        let mut changed_capture = capture.clone();
        changed_capture.closing_risk_captured_at = Some(at(4));
        assert_eq!(
            compare_closing_capture(&closing, &changed_capture),
            Err(SuccessorContinuityError::RiskState)
        );
        let mut changed_capture = capture.clone();
        changed_capture.market_monitor_unqualified = true;
        assert_eq!(
            compare_closing_capture(&closing, &changed_capture),
            Err(SuccessorContinuityError::RiskState)
        );
        let mut changed_capture = capture.clone();
        changed_capture.margin_monitor_unqualified = true;
        assert_eq!(
            compare_closing_capture(&closing, &changed_capture),
            Err(SuccessorContinuityError::RiskState)
        );

        // The same exact retained state must hand off to the successor's
        // independently selected opening snapshot; missing or reset state
        // cannot be treated as a fresh, equivalent configuration.
        let opening = OpeningRiskSnapshot {
            captured_at: at(4),
            registered_risk: closing.registered_risk.clone(),
            market_monitor: closing.market_monitor.clone(),
        };
        compare_seeded_handoffs(&closing, &opening).unwrap();
        let mut changed_opening = opening.clone();
        changed_opening.registered_risk = None;
        assert_eq!(
            compare_seeded_handoffs(&closing, &changed_opening),
            Err(SuccessorContinuityError::RiskState)
        );
        let mut changed_opening = opening.clone();
        changed_opening.market_monitor = Some(
            apexes_risk::MarketConditionMonitor::new(apexes_risk::MarketConditionConfig {
                volatility_threshold: dec!(100),
                jump_threshold_pct: dec!(0.05),
                sensitivity: dec!(3),
                volatility_window: 20,
                price_source: apexes_risk::PriceSource::Trade,
                account_equity_volatility_threshold: None,
                include_spot: false,
            })
            .inspect_checkpoint()
            .unwrap(),
        );
        assert_eq!(
            compare_seeded_handoffs(&closing, &changed_opening),
            Err(SuccessorContinuityError::RiskState)
        );

        // Opening capture and the independent opening receipt are both
        // selected separately. Neither can be substituted or reset, and
        // the captured instant must remain within the observed boundary.
        let mut prior_with_risk = prior.clone();
        prior_with_risk.registered_risk = closing.registered_risk.clone();
        prior_with_risk.market_monitor = closing.market_monitor.clone();
        prior_with_risk.margin_tiers = closing.margin_tiers.clone();
        let mut next_with_risk = prior_with_risk.clone();
        next_with_risk.opening_risk = Some(opening.clone());
        compare_opening_risk(&prior_with_risk, &next_with_risk, &opening, at(3), at(5)).unwrap();
        let mut changed_next = next_with_risk.clone();
        changed_next.margin_tiers = None;
        assert_eq!(
            compare_opening_risk(&prior_with_risk, &changed_next, &opening, at(3), at(5)),
            Err(SuccessorContinuityError::RiskState)
        );
        let mut changed_independent = opening.clone();
        changed_independent.captured_at = at(5);
        assert_eq!(
            compare_opening_risk(
                &prior_with_risk,
                &next_with_risk,
                &changed_independent,
                at(3),
                at(5)
            ),
            Err(SuccessorContinuityError::RiskState)
        );
        let mut changed_next = next_with_risk.clone();
        changed_next.opening_risk.as_mut().unwrap().registered_risk = None;
        assert_eq!(
            compare_opening_risk(&prior_with_risk, &changed_next, &opening, at(3), at(5)),
            Err(SuccessorContinuityError::RiskState)
        );
        let mut changed_next = next_with_risk.clone();
        changed_next.opening_risk.as_mut().unwrap().market_monitor = None;
        assert_eq!(
            compare_opening_risk(&prior_with_risk, &changed_next, &opening, at(3), at(5)),
            Err(SuccessorContinuityError::RiskState)
        );
        let mut changed_next = next_with_risk.clone();
        changed_next.opening_risk.as_mut().unwrap().captured_at = at(2);
        assert_eq!(
            compare_opening_risk(&prior_with_risk, &changed_next, &opening, at(3), at(5)),
            Err(SuccessorContinuityError::RiskState)
        );
        let mut changed_closing = closing.clone();
        changed_closing.registered_risk = None;
        assert_eq!(
            compare_seeded_handoffs(&changed_closing, &opening),
            Err(SuccessorContinuityError::RiskState)
        );
        let mut changed_closing = closing.clone();
        changed_closing.margin_monitor_unqualified = true;
        assert_eq!(
            compare_seeded_handoffs(&changed_closing, &opening),
            Err(SuccessorContinuityError::RiskState)
        );

        // Unit-only DTOs: complete receipt/journal qualification is exercised
        // separately by the two-store PostgreSQL fixture.
        let mut next = prior.clone();
        next.opening_risk = Some(snapshot.clone());
        compare_opening_risk(&prior, &next, &snapshot, at(3), at(5)).unwrap();
        assert_eq!(
            compare_opening_risk(&prior, &next, &snapshot, at(5), at(6)),
            Err(SuccessorContinuityError::Interval)
        );
        next.opening_risk = None;
        assert_eq!(
            compare_opening_risk(&prior, &next, &snapshot, at(3), at(5)),
            Err(SuccessorContinuityError::RiskState)
        );
        let reset = OpeningRiskSnapshot {
            registered_risk: Some(pristine),
            ..snapshot.clone()
        };
        next.opening_risk = Some(reset.clone());
        assert_eq!(
            compare_opening_risk(&prior, &next, &reset, at(3), at(5)),
            Err(SuccessorContinuityError::RiskState)
        );
    }
}
