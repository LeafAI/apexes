//! Explicit library-only fresh timer session. No recovered schedule or
//! automatic live-launch integration. Retain independent selection before
//! any write and replay a caller-isolated candidate without side effects.
use crate::timer_checkpoint_attachment::{
    TimerAttachmentSelection, attachment_sha256, encode_attachment, proposed_boundary,
    publish_verified_attachment,
};
use apexes_backtest::unified_loop::ManagedTimerStopCapture;
use apexes_core::{ApexesError, MarketEvent, registry::Registry};
use apexes_oms::{CoherentCheckpointReceipt, ExchangeUpdate, OrderManager};
use apexes_strategy::Strategy;
use chrono::{DateTime, Utc};
use futures::Stream;
use std::{
    path::{Path, PathBuf},
    sync::Arc,
};
use tokio::sync::oneshot;

/// Returned only after the actual selected atomic write acknowledges.
pub struct ManagedTimerStopResult {
    pub capture: ManagedTimerStopCapture,
    pub receipt: CoherentCheckpointReceipt,
    pub attachment: Vec<u8>,
    pub proposal_sha256: String,
}

pub(crate) trait TimerStopHandler: Send {
    fn selection(&self) -> &crate::RecoverySelection;
    fn verify_candidate(&self, active_capacity: Option<usize>) -> Result<(), ApexesError>;
    fn publish<'a>(
        &'a mut self,
        manager: &'a mut OrderManager,
        capture: ManagedTimerStopCapture,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), ApexesError>> + Send + 'a>>;
}

struct Handler<S, F, H> {
    selection: crate::RecoverySelection,
    candidate: Option<S>,
    market_path: Option<F>,
    proposal_path: PathBuf,
    retain: Option<H>,
    output: Option<ManagedTimerStopResult>,
}

fn refused(error: impl std::fmt::Display) -> ApexesError {
    ApexesError::InvalidBacktestConfig {
        reason: format!("managed fresh timer stop: {error}"),
    }
}

impl<S, F, H> TimerStopHandler for Handler<S, F, H>
where
    S: Strategy + Send,
    F: FnMut(&mut S, &MarketEvent, DateTime<Utc>) -> Result<(), ApexesError> + Send,
    H: FnOnce(&str, &CoherentCheckpointReceipt) -> Result<(), ApexesError> + Send,
{
    fn selection(&self) -> &crate::RecoverySelection {
        &self.selection
    }

    fn verify_candidate(&self, active_capacity: Option<usize>) -> Result<(), ApexesError> {
        let candidate = self
            .candidate
            .as_ref()
            .ok_or_else(|| refused("missing isolated replay candidate"))?;
        let receipt = self.selection.receipt();
        if !active_capacity
            .is_some_and(|n| (1..=apexes_strategy::timer::MAX_EVIDENCE_TIMERS).contains(&n))
            || candidate.timer_capacity() != active_capacity
            || self
                .selection
                .source_sha256()
                .is_some_and(|expected| candidate.checkpoint_source_sha256() != Some(expected))
        {
            return Err(refused("replay candidate capability/source mismatch"));
        }
        let bytes = apexes_strategy::checkpoint::capture(
            candidate,
            receipt.identity.clone(),
            receipt.cursor,
        )
        .map_err(refused)?;
        if &apexes_strategy::checkpoint::verify_checkpoint(
            &bytes,
            &receipt.identity,
            receipt.cursor,
        )
        .map_err(refused)?
            != receipt
        {
            return Err(refused("replay candidate opening checkpoint mismatch"));
        }
        Ok(())
    }

    fn publish<'a>(
        &'a mut self,
        manager: &'a mut OrderManager,
        capture: ManagedTimerStopCapture,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), ApexesError>> + Send + 'a>>
    {
        Box::pin(async move {
            if &capture.predecessor != self.selection.receipt()
                || capture.execution.owner_sha256 != self.selection.owner_fingerprint()
            {
                return Err(refused("actual runtime selection mismatch"));
            }
            let selected = TimerAttachmentSelection {
                predecessor: &capture.predecessor,
                closing: &capture.closing,
                execution: &capture.execution,
                timer: &capture.timers.receipt,
                scope: &capture.market.scope,
            };
            let attachment =
                encode_attachment(&selected, &capture.market, &capture.timers).map_err(refused)?;
            let digest = attachment_sha256(&attachment);
            let proposed = proposed_boundary(&selected, &digest).map_err(refused)?;
            let retain = self
                .retain
                .take()
                .ok_or_else(|| refused("missing independent retention handler"))?;
            let proposal_sha256 =
                crate::timer_attachment_retention::retain_proposed_timer_attachment(
                    &self.proposal_path,
                    &selected,
                    &attachment,
                    &proposed,
                )
                .map_err(refused)?;
            retain(&proposal_sha256, &proposed)?;
            let candidate = self
                .candidate
                .take()
                .ok_or_else(|| refused("missing replay candidate"))?;
            let market_path = self
                .market_path
                .take()
                .ok_or_else(|| refused("missing replay market path"))?;
            let receipt = publish_verified_attachment(
                manager,
                &selected,
                &capture.envelope,
                &attachment,
                &digest,
                candidate,
                market_path,
            )
            .await
            .map_err(refused)?;
            self.output = Some(ManagedTimerStopResult {
                capture,
                receipt,
                attachment,
                proposal_sha256,
            });
            Ok(())
        })
    }
}

/// Fresh initialization only, from an independently retained seed matching
/// both already-constructed strategies. The existing DB claim must be
/// unused, with no execution history or committed coherent boundary.
/// The caller provides isolated deterministic market-path replay. The
/// runtime exclusively creates and syncs `proposal_path` before attempting
/// publication; the caller independently retains the file digest and
/// proposed receipt through `retain`. No recovery authority is returned.
/// A dropped/failed session latches the managed gate.
#[allow(clippy::too_many_arguments)]
pub async fn run_live_trading_with_fresh_timer_checkpoint_on_stop<S, F, H>(
    config: crate::LiveTradingConfig,
    registry: &Registry,
    active: S,
    selection: crate::RecoverySelection,
    candidate: S,
    order_manager: OrderManager,
    exchange_updates: impl Stream<Item = ExchangeUpdate> + Unpin + Send,
    stop_signal: oneshot::Receiver<()>,
    market_path: F,
    proposal_path: &Path,
    retain: H,
) -> Result<(crate::LiveTradingReport, ManagedTimerStopResult), ApexesError>
where
    S: Strategy + Send,
    F: FnMut(&mut S, &MarketEvent, DateTime<Utc>) -> Result<(), ApexesError> + Send,
    H: FnOnce(&str, &CoherentCheckpointReceipt) -> Result<(), ApexesError> + Send,
{
    struct Guard {
        gates: [Option<Arc<apexes_oms::KillSwitch>>; 2],
        acknowledged: bool,
    }
    impl Drop for Guard {
        fn drop(&mut self) {
            if !self.acknowledged {
                for gate in self.gates.iter().flatten() {
                    gate.fault("fresh timer session failed or cancelled");
                }
            }
        }
    }
    let mut guard = Guard {
        gates: [config.kill_switch.clone(), order_manager.submission_gate()],
        acknowledged: false,
    };
    let mut handler = Handler {
        selection,
        candidate: Some(candidate),
        market_path: Some(market_path),
        proposal_path: proposal_path.to_path_buf(),
        retain: Some(retain),
        output: None,
    };
    let report = Box::pin(crate::runner::run_fresh_timer_inner(
        config,
        registry,
        active,
        order_manager,
        exchange_updates,
        stop_signal,
        &mut handler,
    ))
    .await?;
    let output = handler
        .output
        .take()
        .ok_or_else(|| refused("missing acknowledged timer attachment"))?;
    guard.acknowledged = true;
    Ok((report, output))
}
