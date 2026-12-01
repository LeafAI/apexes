//! F04.02: read-only qualification of an independently retained
//! execution-free recovery proposal. No startup or publication authority.
use crate::{
    recovery_lineage_retention::RetainedRecoveryLineage,
    timer_attachment_retention::RetainedTimerAttachment,
    timer_checkpoint_attachment::{
        attachment_sha256, decode_attachment, replay_verified_attachment,
    },
};
use apexes_backtest::{
    continued_timer_capture::ContinuedTimerOpening, observation_receipt::CapturedObservations,
    timer_continuation::qualify_continued_timer_replay,
};
use apexes_core::{ApexesError, MarketEvent};
use apexes_oms::OrderStore;
use apexes_strategy::Strategy;
use chrono::{DateTime, Utc};

fn refused(error: impl std::fmt::Display) -> ApexesError {
    ApexesError::InvalidBacktestConfig {
        reason: format!("recovery lineage inspection: {error}"),
    }
}

/// This deliberately admits only the retained basic flat ledger, with
/// actual empty fee attribution and no registered or separate risk state.
/// Market conversion prices may advance without an execution.
pub(crate) fn basic_ledger(
    market: &CapturedObservations,
) -> Result<&apexes_backtest::ledger_evidence::LedgerEvidence, ApexesError> {
    let ledger = market
        .ledger
        .as_ref()
        .ok_or_else(|| refused("missing ledger"))?;
    let fees = ledger
        .fee_valuation
        .as_ref()
        .ok_or_else(|| refused("missing fee evidence"))?;
    if !ledger.positions.is_empty()
        || !ledger.realized_pnl.is_empty()
        || fees.decisions.as_deref() != Some(&[])
        || fees.accounts.iter().any(|a| {
            !a.gross_quantity.is_zero()
                || !a.entry.is_zero()
                || !a.gross_realized.is_zero()
                || !a.fees.is_empty()
                || !a.external_fees.is_empty()
                || !a.historical_fee.is_zero()
                || a.missing_execution_valuations != 0
        })
        || market.fill_observation_prefixes.as_deref() != Some(&[])
        || market.registered_risk.is_some()
        || market.market_monitor.is_some()
        || market.margin_tiers.is_some()
        || market.market_monitor_unqualified
        || market.margin_monitor_unqualified
        || market
            .opening_risk
            .as_ref()
            .is_none_or(|r| r.registered_risk.is_some() || r.market_monitor.is_some())
    {
        return Err(refused("unsupported execution, ledger or risk state"));
    }
    Ok(ledger)
}

/// Verify the selected exact original database boundary, replay the
/// original and continued segments into an isolated candidate, compare
/// the next envelope and pending schedule, and recheck the original
/// boundary. All database operations are existing read-only inspections.
/// This does not qualify exchange inventory or authorize a new session.
pub async fn inspect_recovery_lineage<S: Strategy>(
    store: &mut OrderStore,
    ems_postgres_url: &str,
    original: &RetainedTimerAttachment,
    retained: &RetainedRecoveryLineage,
    candidate: S,
    mut market_path: impl FnMut(&mut S, &MarketEvent, DateTime<Utc>) -> Result<(), ApexesError>,
) -> Result<(), ApexesError> {
    let selected = original.selection();
    let expected = original.proposed();
    let receipt = retained.receipt();
    receipt.verify().map_err(refused)?;
    if receipt.owner_sha256 != selected.execution.owner_sha256
        || &receipt.original_claim != selected.predecessor
        || &receipt.previous != expected
    {
        return Err(refused("original selection mismatch"));
    }
    let digest = expected
        .capture_sha256
        .as_deref()
        .ok_or_else(|| refused("missing original digest"))?;
    let (market, previous) =
        decode_attachment(original.attachment(), digest, &selected).map_err(refused)?;
    let next = retained.continuation();
    let opening = ContinuedTimerOpening {
        checkpoint: selected.closing,
        expected: selected.timer,
        previous: &previous,
        scope: selected.scope,
    };
    let attachment = next.encode_durable(&opening)?;
    if next.closing != receipt.next.checkpoint
        || receipt.next.capture_sha256.as_deref() != Some(attachment_sha256(&attachment).as_str())
        || !previous.rows.is_empty()
    {
        return Err(refused("selected continuation mismatch"));
    }
    let old_ledger = basic_ledger(&market)?;
    let new_ledger = basic_ledger(&next.market)?;
    if old_ledger.scope != new_ledger.scope || old_ledger.balances != new_ledger.balances {
        return Err(refused("basic ledger changed across continuation"));
    }
    let (mut candidate, actual) = replay_verified_attachment(
        store,
        ems_postgres_url,
        &selected,
        expected,
        candidate,
        &mut market_path,
    )
    .await
    .map_err(refused)?;
    qualify_continued_timer_replay(
        &next.link,
        &actual,
        &next.timers,
        selected.scope,
        &mut candidate,
        market_path,
    )
    .map_err(refused)?;
    let envelope = apexes_strategy::checkpoint::capture(
        &candidate,
        next.closing.identity.clone(),
        next.closing.cursor,
    )
    .map_err(refused)?;
    if envelope != next.envelope {
        return Err(refused("closing strategy envelope mismatch"));
    }
    store
        .inspect_coherent_recovery(
            selected.predecessor,
            expected,
            &selected.execution.owner_sha256,
            ems_postgres_url,
        )
        .await
        .map_err(refused)?;
    Ok(())
}
