//! F04.02: explicitly selected post-stop retention, not a recovery selector.
use crate::{
    LiveTradingConfig, LiveTradingReport, StrategyStartup,
    run_live_trading_with_observation_capture_on_stop,
};
use apexes_backtest::observation_receipt::{
    CapturedObservations, ObservationReceipt, ObservationTimingExport,
};
use apexes_core::{ApexesError, Venue, registry::Registry};
use apexes_oms::{CoherentCheckpointReceipt, ExchangeUpdate, OrderManager};
use apexes_strategy::Strategy;
use futures::Stream;
use sha2::{Digest, Sha256};
use std::{io, path::Path};
use tokio::sync::oneshot;

/// Acknowledged stop and capture remain available even if retention fails.
/// The retention receipt identifies the local timing file only, not independent
/// exchange evidence or authorization to restart.
pub struct TimingRetentionRun {
    pub report: LiveTradingReport,
    pub boundary: CoherentCheckpointReceipt,
    pub capture: CapturedObservations,
    pub retention: io::Result<ObservationReceipt>,
}

/// Retain timing from an acknowledged capture after checking its exact digest
/// and cursor against the supplied boundary and the caller's selected scope.
/// Does not authenticate the boundary or query the database; callers must
/// independently retain/verify the boundary when using it as evidence.
pub fn retain_acknowledged_timing(
    path: &Path,
    boundary: &CoherentCheckpointReceipt,
    capture: &CapturedObservations,
    scope: &[(Venue, String)],
) -> io::Result<ObservationReceipt> {
    let bytes = capture.encode_durable().map_err(io::Error::other)?;
    let digest = format!("{:x}", Sha256::digest(&bytes));
    if boundary.version != 1
        || boundary.capture_sha256.as_deref() != Some(digest.as_str())
        || boundary.checkpoint.cursor != capture.receipt.through
    {
        return Err(io::Error::other(
            "timing capture does not match acknowledged boundary",
        ));
    }
    let export = ObservationTimingExport::from_capture(capture).map_err(io::Error::other)?;
    export.retain_verified_new(path, &capture.receipt, scope)?;
    Ok(capture.receipt.clone())
}

/// Library-only opt-in. Retain a new timing file only after the existing stop
/// checkpoint acknowledges success. A retention error does not roll back that
/// checkpoint. Filesystem sync runs after the trading loop has stopped.
pub async fn run_live_trading_with_timing_retention_on_stop<S: Strategy>(
    config: LiveTradingConfig,
    registry: &Registry,
    startup: StrategyStartup<S>,
    order_manager: OrderManager,
    exchange_updates: impl Stream<Item = ExchangeUpdate> + Unpin + Send,
    stop_signal: oneshot::Receiver<()>,
    path: &Path,
) -> Result<TimingRetentionRun, ApexesError> {
    let scope = config
        .instruments
        .iter()
        .map(|i| (i.venue, i.symbol.clone()))
        .collect::<Vec<_>>();
    let (report, boundary, capture) = run_live_trading_with_observation_capture_on_stop(
        config,
        registry,
        startup,
        order_manager,
        exchange_updates,
        stop_signal,
    )
    .await?;
    let retention = retain_acknowledged_timing(path, &boundary, &capture, &scope);
    Ok(TimingRetentionRun {
        report,
        boundary,
        capture,
        retention,
    })
}
