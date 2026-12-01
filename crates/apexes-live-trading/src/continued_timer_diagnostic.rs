//! F04.02: read-only continuation diagnostics selected from committed
//! execution-free timer evidence. No new durable claim or trading authority.
use crate::{
    timer_attachment_retention::RetainedTimerAttachment,
    timer_checkpoint_attachment::{decode_attachment, replay_verified_attachment},
};
use apexes_backtest::{
    continued_timer_capture::{
        ContinuedTimerCapture, ContinuedTimerOpening, capture_continued_timer_diagnostic,
        validate_continued_timer_config,
    },
    unified_loop::UnifiedLoopConfig,
};
use apexes_core::{ApexesError, MarketEvent};
use apexes_oms::OrderStore;
use apexes_strategy::Strategy;
use chrono::{DateTime, Utc};
use futures::Stream;

fn refused(error: impl std::fmt::Display) -> ApexesError {
    ApexesError::InvalidBacktestConfig {
        reason: format!("continued timer inspection: {error}"),
    }
}

/// Read the selected committed boundary, reconstruct an isolated strategy,
/// observe a continuation with execution disabled, and recheck the
/// original boundary. The returned capture is detached evidence only.
#[allow(clippy::too_many_arguments)]
pub async fn capture_committed_timer_diagnostic<S: Strategy>(
    store: &mut OrderStore,
    ems_postgres_url: &str,
    retained: &RetainedTimerAttachment,
    candidate: S,
    market_path: impl FnMut(&mut S, &MarketEvent, DateTime<Utc>) -> Result<(), ApexesError>,
    config: UnifiedLoopConfig,
    market_events: impl Stream<Item = MarketEvent> + Unpin,
    stop_signal: tokio::sync::oneshot::Receiver<()>,
) -> Result<ContinuedTimerCapture, ApexesError> {
    let selected = retained.selection();
    validate_continued_timer_config(&config, selected.scope)?;
    let expected = retained.proposed();
    let digest = expected
        .capture_sha256
        .as_deref()
        .ok_or_else(|| refused("missing selected digest"))?;
    let (market, timers) =
        decode_attachment(retained.attachment(), digest, &selected).map_err(refused)?;
    let ledger = crate::recovery_lineage_inspection::basic_ledger(&market)?;
    let mut balances = config
        .initial_balances
        .iter()
        .map(|(k, v)| (k.clone(), *v))
        .collect::<Vec<_>>();
    balances.sort_by(|a, b| a.0.cmp(&b.0));
    if !timers.rows.is_empty() || selected.execution.last_intent != 0 || ledger.balances != balances
    {
        return Err(refused("unsupported execution, ledger or risk state"));
    }
    let (candidate, actual) = replay_verified_attachment(
        store,
        ems_postgres_url,
        &selected,
        expected,
        candidate,
        market_path,
    )
    .await
    .map_err(refused)?;
    let capture = capture_continued_timer_diagnostic(
        config,
        market_events,
        candidate,
        ContinuedTimerOpening {
            checkpoint: selected.closing,
            expected: selected.timer,
            previous: &actual,
            scope: selected.scope,
        },
        stop_signal,
    )
    .await?;
    let closing_ledger = crate::recovery_lineage_inspection::basic_ledger(&capture.market)?;
    if closing_ledger.balances != balances || closing_ledger.scope != ledger.scope {
        return Err(refused("basic ledger changed during continuation"));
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
    Ok(capture)
}

/// Verify a bounded historical chain before replaying the original
/// committed boundary, then compare every intermediate checkpoint.
/// This remains an isolated read-only inspection.
pub async fn inspect_committed_timer_history<S: Strategy>(
    store: &mut OrderStore,
    ems_postgres_url: &str,
    retained: &RetainedTimerAttachment,
    history: &apexes_backtest::timer_history::TimerHistoryReceipt,
    segments: &[apexes_backtest::timer_history::TimerHistorySegment<'_>],
    candidate: S,
    mut market_path: impl FnMut(&mut S, &MarketEvent, DateTime<Utc>) -> Result<(), ApexesError>,
) -> Result<(), ApexesError> {
    let selected = retained.selection();
    let expected = retained.proposed();
    let digest = expected
        .capture_sha256
        .as_deref()
        .ok_or_else(|| refused("missing selected digest"))?;
    let (_, previous) =
        decode_attachment(retained.attachment(), digest, &selected).map_err(refused)?;
    history
        .verify(selected.closing, &previous, selected.scope, segments)
        .map_err(refused)?;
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
    apexes_backtest::timer_history::qualify_timer_history(
        history,
        selected.closing,
        &actual,
        selected.scope,
        segments,
        &mut candidate,
        market_path,
    )
    .map_err(refused)?;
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
