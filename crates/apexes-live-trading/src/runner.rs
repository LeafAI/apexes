//! [`run_live_trading`]: drives `Strategy` -> `OrderManager` against
//! live market data, exchange push updates, and a periodic
//! `reconcile()` poll -- see this crate's `lib.rs` docs for the overall
//! design and its relationship to `apexes-paper::run_paper_trading`.
//!
//! Delegates to the shared `apexes_backtest::unified_loop::run_unified_event_loop`
//! core (see that module's docs) -- this function's job is to resolve
//! this crate's own registry lookups, construct the live-flavored
//! execution backend (`OrderManagerExecutor`/`LiveLiquidationPolicy`/
//! `LiveSupplementalFillSource`, `crate::order_executor_adapter`) plus a
//! `PostgresEms` sharing the same `OrderManager`, and adapt
//! `UnifiedLoopReport` (a `BacktestReport` alias) back to this crate's
//! own `LiveTradingReport` shape.

use std::collections::HashMap;
use std::time::Duration;

use std::sync::Arc;

use apexes_backtest::clock::BacktestClock;
use apexes_backtest::observation_receipt::CapturedObservations;
use apexes_backtest::periodic_capture::PeriodicCapture;
use apexes_backtest::unified_loop::{
    UnifiedLoopConfig, run_unified_event_loop_with_final_stop_diagnostic,
};
use apexes_backtest::{CostModel, PerformanceSummary, ReplaySpeed};
use apexes_core::registry::Registry;
use apexes_core::{ApexesError, Fill, Instrument, MarketEvent, Venue};
use apexes_ems::Ems;
use apexes_ems::postgres::{OrderManagerChildOrderSink, PostgresEms};
use apexes_message_bus::MarketEventBus;
use apexes_oms::{ExchangeUpdate, OrderManager};
use apexes_risk::CompositeRiskChecker;
use apexes_strategy::{MarginTierTable, OrderExecutor, Strategy, VenueScorer};
use futures::{Stream, StreamExt};
use rust_decimal::Decimal;
use tokio::sync::oneshot;

use crate::order_executor_adapter::{
    LiveLiquidationPolicy, LiveSupplementalFillSource, OrderManagerExecutor, StopCheckpoint,
};
use crate::strategy_recovery::{StrategyStartup, event_after_checkpoint};

pub struct LiveTradingConfig {
    pub instruments: Vec<Instrument>,
    pub initial_balances: HashMap<String, Decimal>,
    /// Pre-existing exchange positions recovered at startup (see
    /// `crate::startup_recovery`). Empty if the account is flat.
    pub initial_positions: HashMap<String, apexes_strategy::Position>,
    /// Live trading does not simulate fills/fees itself (real fills
    /// arrive via the exchange push/reconcile paths); this field exists
    /// purely for its `funding_rate_bps`, which the local ledger's
    /// periodic `apply_funding_payments` pass needs to keep its equity
    /// curve consistent with the funding the exchange actually charged
    /// (matching backtest/paper's accounting convention). Set
    /// `funding_rate_bps: None` to disable funding settlement.
    pub cost_model: CostModel,
    /// Per-symbol tiered maintenance-margin tables, used by the local
    /// ledger's `margin_status`/`check_liquidations` monitor-only
    /// passes (live trading NEVER auto-liquidates -- see
    /// `LiveLiquidationPolicy::should_auto_execute`'s
    /// `LiquidationReason::MarginBreach` arm).
    pub margin_tiers: HashMap<String, MarginTierTable>,
    /// Extreme-market circuit breaker configuration. `None` (default)
    /// disables it entirely.
    pub market_condition_config: Option<apexes_risk::MarketConditionConfig>,
    /// Whether `run_live_trading` is allowed to automatically submit
    /// de-risking (partial-close) orders when `market_condition_config`
    /// detects extreme conditions. Defaults to `false` at every
    /// existing call site (added by this task): monitor-only, matching
    /// row 6.4's live-trading-never-auto-liquidates precedent. Set to
    /// `true` to explicitly opt into live automatic partial closes --
    /// this is a deliberate choice this plan's design spec calls out
    /// as a real behavioral difference from margin-based liquidation
    /// (row 6.4), which NEVER auto-executes in live trading regardless
    /// of configuration.
    pub auto_derisk_live: bool,
    /// A last price per symbol fetched from the exchange before the first
    /// event, so held assets are valued from the start. See
    /// `UnifiedLoopConfig::initial_prices`.
    pub initial_prices: HashMap<String, Decimal>,
    /// The exchange's rules per symbol, applied to every order before it is
    /// sent. See `UnifiedLoopConfig::symbol_rules`.
    pub symbol_rules: HashMap<String, apexes_core::SymbolRules>,
    pub risk_free_return: Decimal,
    /// Fallback polling interval for `OrderManager::reconcile()`,
    /// running alongside (not instead of) the push-based
    /// `exchange_updates` stream -- catches anything a WS disconnect
    /// window might have missed.
    pub reconcile_interval: Duration,
    /// PostgreSQL connection URL for `PostgresEms`'s own `parent_orders`/
    /// `parent_order_children` tables -- typically the SAME database
    /// `OrderManager`'s own `OrderStore` uses, but passed independently
    /// since `run_live_trading` only receives an already-constructed
    /// `OrderManager`, not a reusable connection pool.
    pub ems_postgres_url: String,
    /// Live-tuning/monitoring control channel, threaded straight
    /// through to `UnifiedLoopConfig.control`. `None` (the default for
    /// every pre-existing caller) is a silent no-op -- identical to
    /// this crate's behavior before this field existed.
    pub control: Option<apexes_backtest::ControlHandle>,
    /// Kill switch shared with the engine's control endpoint. When
    /// engaged it blocks new orders (attach the SAME `Arc` to the
    /// `OrderManager` via `with_kill_switch`) and this runner cancels
    /// every open order. `None` disables the halt machinery.
    pub kill_switch: Option<Arc<apexes_oms::KillSwitch>>,
    /// Engage `kill_switch` automatically if no market event arrives
    /// for this long. Requires `kill_switch`; `None` disables.
    pub stale_data_timeout: Option<Duration>,
    /// Policy applied when `stale_data_timeout` engages `kill_switch`.
    pub stale_data_halt_policy: crate::halt::StaleDataHaltPolicy,
    /// Notified when the exchange push stream (re)connects; triggers an
    /// immediate `reconcile()`. `None` relies on `reconcile_interval` only.
    pub resync: Option<Arc<tokio::sync::Notify>>,
    /// Where open exchange positions are read from when a halt asks to
    /// flatten. `None`: a flatten request is logged as unfulfillable.
    pub position_source: Option<Arc<dyn crate::flatten::PositionSource>>,
}

// JoinHandle's Drop detaches the task. A detached cancellation task
// would retain the manager/lease after runner shutdown indefinitely.
#[derive(Default)]
struct HaltTasks(Vec<tokio::task::JoinHandle<()>>);

impl HaltTasks {
    fn push(&mut self, task: tokio::task::JoinHandle<()>) {
        self.0.push(task);
    }

    async fn shutdown(&mut self) {
        for task in &self.0 {
            task.abort();
        }
        for task in self.0.drain(..) {
            let _ = task.await;
        }
    }
}

impl Drop for HaltTasks {
    fn drop(&mut self) {
        for task in &self.0 {
            task.abort();
        }
    }
}

/// A natural stream end or legacy Stop must not be reported as a
/// successful cancel-and-stop if the independently requested sweep never
/// qualified. The explicit legacy stop still exits, without a clean receipt.
fn verify_requested_shutdown(gate: Option<&apexes_oms::KillSwitch>) -> Result<(), ApexesError> {
    if gate.is_some_and(|gate| gate.shutdown_cancel_requested() && !gate.shutdown_cancel_ready()) {
        return Err(ApexesError::InvalidBacktestConfig {
            reason: "cancel-and-stop interrupted before scoped order readback completed".into(),
        });
    }
    Ok(())
}

pub struct LiveTradingReport {
    pub overall: PerformanceSummary,
    pub trades: Vec<Fill>,
}

/// Runs the live-trading event loop until `stop_signal` fires or its
/// sender is dropped, then returns whatever `LiveTradingReport` has
/// accumulated so far (not an error -- graceful shutdown, matching
/// `run_backtest`/`run_paper_trading`'s stop-signal semantics).
///
/// Delegates to `apexes_backtest::unified_loop::run_unified_event_loop`
/// (the same core `run_backtest`/`run_paper_trading` drive) with:
/// - `executor`: `OrderManagerExecutor` wrapping the SAME
///   `Arc<tokio::sync::Mutex<OrderManager>>` shared with
///   `OrderManagerChildOrderSink`'s `PostgresEms` -- direct-strategy and
///   EMS-driven child orders both go through the one real order
///   manager.
/// - `liquidation_policy`: `LiveLiquidationPolicy` -- margin-breach
///   liquidations NEVER auto-execute regardless of configuration (real
///   liquidation is the exchange's own responsibility); extreme-market
///   de-risking follows `config.auto_derisk_live`.
/// - `supplemental_fills`: `LiveSupplementalFillSource`, merging the
///   push-based `exchange_updates` stream with a
///   `config.reconcile_interval` polling timer into the one fill
///   source independent of the primary market-event stream that the
///   unified loop's second `tokio::select!` arm consumes.
/// - `clock`: `BacktestClock::new(ReplaySpeed::AsFastAsPossible)` --
///   live events already arrive at real-time pace and need no
///   additional artificial pacing.
/// - `latency_model`: `None` -- live trading has no artificial
///   submission-delay concept (unlike paper trading's simulated
///   network latency).
/// - `stop_signal`: `None` -- `stop_signal` is instead used to gate
///   `market_events` itself via `take_until`, exactly the same
///   workaround `run_paper_trading` uses and documents at its own
///   call site: `run_unified_event_loop` only observes its own
///   `stop_signal` parameter at the top of each loop iteration
///   (BEFORE entering that iteration's `tokio::select!`), so a signal
///   arriving while both `select!` arms are still pending would
///   otherwise never be observed until one of them happened to
///   resolve on its own -- a real hang risk here, since a live
///   `MarketEventBus` never ends its stream on its own and
///   `LiveSupplementalFillSource`'s merged stream may also sit
///   pending for a long `reconcile_interval`.
pub async fn run_live_trading(
    config: LiveTradingConfig,
    registry: &Registry,
    strategy: impl Strategy,
    order_manager: OrderManager,
    exchange_updates: impl Stream<Item = ExchangeUpdate> + Unpin + Send,
    stop_signal: oneshot::Receiver<()>,
) -> Result<LiveTradingReport, ApexesError> {
    run_live_trading_with_startup(
        config,
        registry,
        StrategyStartup::Legacy(strategy),
        order_manager,
        exchange_updates,
        stop_signal,
    )
    .await
}

/// Explicit recovery startup drives the same live runner. Validate and
/// claim the selected checkpoint before constructing EMS, subscribing to
/// market data, starting halt tasks, or invoking a strategy callback.
/// As with the legacy live runner, the caller owns exchange reconciliation
/// and must supply the recovered wallet/positions. The engine does so with
/// recover_live_state and spot_inventory_fills before reaching this entry.
pub async fn run_live_trading_with_startup<S: Strategy>(
    config: LiveTradingConfig,
    registry: &Registry,
    startup: StrategyStartup<S>,
    order_manager: OrderManager,
    exchange_updates: impl Stream<Item = ExchangeUpdate> + Unpin + Send,
    stop_signal: oneshot::Receiver<()>,
) -> Result<LiveTradingReport, ApexesError> {
    Box::pin(run_live_trading_inner(
        config,
        registry,
        startup,
        order_manager,
        exchange_updates,
        stop_signal,
        None,
        None,
        None,
        None,
        None,
    ))
    .await
}

/// Explicit library-only opt-in to one coherent stop checkpoint after
/// the existing single-use restoration. Refuses legacy startup and
/// nonquiescent execution; no automatic repeatable recovery is enabled.
/// Retain the returned receipt independently of the database.
pub async fn run_live_trading_with_checkpoint_on_stop<S: Strategy>(
    config: LiveTradingConfig,
    registry: &Registry,
    startup: StrategyStartup<S>,
    order_manager: OrderManager,
    exchange_updates: impl Stream<Item = ExchangeUpdate> + Unpin + Send,
    stop_signal: oneshot::Receiver<()>,
) -> Result<(LiveTradingReport, apexes_oms::CoherentCheckpointReceipt), ApexesError> {
    run_checkpoint_on_stop(
        config,
        registry,
        startup,
        order_manager,
        exchange_updates,
        stop_signal,
        None,
        None,
        None,
        None,
    )
    .await
}

/// Like the existing single-use stop checkpoint path, with actual
/// completed observation and partial risk evidence persisted in the
/// existing PostgreSQL boundary transaction before acknowledgement.
pub async fn run_live_trading_with_observation_capture_on_stop<S: Strategy>(
    config: LiveTradingConfig,
    registry: &Registry,
    startup: StrategyStartup<S>,
    order_manager: OrderManager,
    exchange_updates: impl Stream<Item = ExchangeUpdate> + Unpin + Send,
    stop_signal: oneshot::Receiver<()>,
) -> Result<
    (
        LiveTradingReport,
        apexes_oms::CoherentCheckpointReceipt,
        CapturedObservations,
    ),
    ApexesError,
> {
    run_observation_capture(
        config,
        registry,
        startup,
        order_manager,
        exchange_updates,
        stop_signal,
        None,
    )
    .await
}

/// Explicit library-only detached periodic candidates alongside the
/// unchanged terminal coherent checkpoint. Output survives terminal refusal
/// for inspection only; no candidate can be selected as a committed head.
pub async fn run_live_trading_with_periodic_candidates_on_stop<S: Strategy>(
    config: LiveTradingConfig,
    registry: &Registry,
    startup: StrategyStartup<S>,
    order_manager: OrderManager,
    exchange_updates: impl Stream<Item = ExchangeUpdate> + Unpin + Send,
    stop_signal: oneshot::Receiver<()>,
    periodic: &mut PeriodicCapture,
) -> Result<
    (
        LiveTradingReport,
        apexes_oms::CoherentCheckpointReceipt,
        CapturedObservations,
    ),
    ApexesError,
> {
    let mut observations = None;
    let (report, receipt) = run_checkpoint_on_stop(
        config,
        registry,
        startup,
        order_manager,
        exchange_updates,
        stop_signal,
        Some(&mut observations),
        None,
        Some(periodic),
        None,
    )
    .await?;
    let observations = observations.ok_or_else(|| ApexesError::InvalidBacktestConfig {
        reason: "no acknowledged completed observation capture".into(),
    })?;
    Ok((report, receipt, observations))
}

/// Controlled-database opt-in diagnostic at the real stop boundary.
/// Rollback mode keeps ordinary publication. Explicit atomic mode
/// replaces it with a single batch attempt and never falls back.
#[allow(clippy::too_many_arguments)]
pub async fn run_live_trading_with_final_stop_staging<S: Strategy>(
    config: LiveTradingConfig,
    registry: &Registry,
    startup: StrategyStartup<S>,
    order_manager: OrderManager,
    exchange_updates: impl Stream<Item = ExchangeUpdate> + Unpin + Send,
    stop_signal: oneshot::Receiver<()>,
    periodic: &mut PeriodicCapture,
    staging: &mut crate::final_stop_staging::FinalStopStaging,
) -> Result<
    (
        LiveTradingReport,
        apexes_oms::CoherentCheckpointReceipt,
        CapturedObservations,
    ),
    ApexesError,
> {
    let mut observations = None;
    let (report, receipt) = run_checkpoint_on_stop(
        config,
        registry,
        startup,
        order_manager,
        exchange_updates,
        stop_signal,
        Some(&mut observations),
        None,
        Some(periodic),
        Some(staging),
    )
    .await?;
    let observations = observations.ok_or_else(|| ApexesError::InvalidBacktestConfig {
        reason: "no acknowledged completed observation capture".into(),
    })?;
    Ok((report, receipt, observations))
}

/// Opt-in to durable pre-event opening risk handoff. The caller must
/// retain the delivered digest independently of the database and file.
pub async fn run_live_trading_with_opening_risk_handoff_on_stop<S: Strategy>(
    config: LiveTradingConfig,
    registry: &Registry,
    startup: StrategyStartup<S>,
    order_manager: OrderManager,
    exchange_updates: impl Stream<Item = ExchangeUpdate> + Unpin + Send,
    stop_signal: oneshot::Receiver<()>,
    handoff: crate::OpeningRiskHandoff,
) -> Result<
    (
        LiveTradingReport,
        apexes_oms::CoherentCheckpointReceipt,
        CapturedObservations,
    ),
    ApexesError,
> {
    run_observation_capture(
        config,
        registry,
        startup,
        order_manager,
        exchange_updates,
        stop_signal,
        Some(handoff),
    )
    .await
}

/// Explicit paired handoff path. A closing handoff failure occurs after
/// the acknowledged checkpoint commit; it cannot undo that commit or
/// permit another startup claim. The existing gate is faulted.
pub async fn run_live_trading_with_risk_boundary_handoffs_on_stop<S: Strategy>(
    config: LiveTradingConfig,
    registry: &Registry,
    startup: StrategyStartup<S>,
    order_manager: OrderManager,
    exchange_updates: impl Stream<Item = ExchangeUpdate> + Unpin + Send,
    stop_signal: oneshot::Receiver<()>,
    handoffs: crate::RiskBoundaryHandoffs,
) -> Result<
    (
        LiveTradingReport,
        apexes_oms::CoherentCheckpointReceipt,
        CapturedObservations,
    ),
    ApexesError,
> {
    let (StrategyStartup::Restore { selection, .. }
    | StrategyStartup::RestoreWithWarmupReview { selection, .. }) = &startup
    else {
        return Err(ApexesError::InvalidBacktestConfig {
            reason: "risk handoffs require explicit restored startup".into(),
        });
    };
    let selection = selection.as_ref().clone();
    let gate = config.kill_switch.clone();
    let result = run_live_trading_with_opening_risk_handoff_on_stop(
        config,
        registry,
        startup,
        order_manager,
        exchange_updates,
        stop_signal,
        handoffs.opening,
    )
    .await?;
    if let Err(error) =
        crate::ClosingRiskReceipt::retain(&selection, &result.1, &result.2, handoffs.closing)
    {
        if let Some(gate) = gate {
            gate.fault("closing risk handoff failed after checkpoint commit");
        }
        return Err(ApexesError::InvalidBacktestConfig {
            reason: format!(
                "closing risk handoff refused after acknowledged checkpoint commit: {error}"
            ),
        });
    }
    Ok(result)
}

async fn run_observation_capture<S: Strategy>(
    config: LiveTradingConfig,
    registry: &Registry,
    startup: StrategyStartup<S>,
    order_manager: OrderManager,
    exchange_updates: impl Stream<Item = ExchangeUpdate> + Unpin + Send,
    stop_signal: oneshot::Receiver<()>,
    handoff: Option<crate::OpeningRiskHandoff>,
) -> Result<
    (
        LiveTradingReport,
        apexes_oms::CoherentCheckpointReceipt,
        CapturedObservations,
    ),
    ApexesError,
> {
    let mut observations = None;
    let (report, receipt) = run_checkpoint_on_stop(
        config,
        registry,
        startup,
        order_manager,
        exchange_updates,
        stop_signal,
        Some(&mut observations),
        handoff,
        None,
        None,
    )
    .await?;
    let observations = observations.ok_or_else(|| ApexesError::InvalidBacktestConfig {
        reason: "no acknowledged completed observation capture".into(),
    })?;
    Ok((report, receipt, observations))
}

#[allow(clippy::too_many_arguments)]
async fn run_checkpoint_on_stop<S: Strategy>(
    config: LiveTradingConfig,
    registry: &Registry,
    startup: StrategyStartup<S>,
    order_manager: OrderManager,
    exchange_updates: impl Stream<Item = ExchangeUpdate> + Unpin + Send,
    stop_signal: oneshot::Receiver<()>,
    observations: Option<&mut Option<CapturedObservations>>,
    handoff: Option<crate::OpeningRiskHandoff>,
    periodic: Option<&mut PeriodicCapture>,
    staging: Option<&mut crate::final_stop_staging::FinalStopStaging>,
) -> Result<(LiveTradingReport, apexes_oms::CoherentCheckpointReceipt), ApexesError> {
    if staging
        .as_ref()
        .is_some_and(|s| !s.fresh() || periodic.is_none())
    {
        return Err(ApexesError::InvalidBacktestConfig {
            reason: "final stop staging requires fresh output and periodic capture".into(),
        });
    }
    if periodic
        .as_ref()
        .is_some_and(|p| !p.attempts().is_empty() || observations.is_none())
    {
        return Err(ApexesError::InvalidBacktestConfig {
            reason: "periodic capture requires fresh output and stop observation capture".into(),
        });
    }
    let (previous, previous_boundary, opening_risk_handoff) = match &startup {
        StrategyStartup::Restore { selection, .. }
        | StrategyStartup::RestoreWithWarmupReview { selection, .. } => (
            selection.receipt().clone(),
            None,
            handoff.map(|handoff| (selection.as_ref().clone(), handoff)),
        ),
        StrategyStartup::RestoreCoherent { selection, .. }
        | StrategyStartup::RestoreCoherentWithWarmupReview { selection, .. } => {
            if handoff.is_some() {
                return Err(ApexesError::InvalidBacktestConfig {
                    reason: "opening risk handoff is not supported on coherent recovery startup"
                        .into(),
                });
            }
            (
                selection.receipt().checkpoint.clone(),
                Some(selection.receipt().clone()),
                None,
            )
        }
        StrategyStartup::Legacy(_) => {
            return Err(ApexesError::InvalidBacktestConfig {
                reason: "coherent checkpoint requires explicit restored startup".into(),
            });
        }
    };
    let request = Arc::new(StopCheckpoint {
        previous,
        previous_boundary,
        published: Default::default(),
        opening_risk_handoff: std::sync::Mutex::new(opening_risk_handoff),
    });
    let gate = config.kill_switch.clone();
    // Keep the large runner future out of the nested checkpoint wrapper.
    let result = Box::pin(run_live_trading_inner(
        config,
        registry,
        startup,
        order_manager,
        exchange_updates,
        stop_signal,
        Some(request.clone()),
        observations,
        periodic,
        staging,
        None,
    ))
    .await;
    if result.is_err()
        && let Some(gate) = gate
    {
        gate.fault("coherent strategy checkpoint stop failed");
    }
    let report = result?;
    let receipt = request
        .published
        .lock()
        .map_err(|_| ApexesError::InvalidBacktestConfig {
            reason: "coherent checkpoint receipt lock poisoned".into(),
        })?
        .take()
        .ok_or_else(|| ApexesError::InvalidBacktestConfig {
            reason: "no acknowledged coherent checkpoint".into(),
        })?;
    Ok((report, receipt))
}

// Once startup has prepared its strategy (and possibly consumed a durable
// claim), failed or cancelled EMS construction must latch managed readiness.
struct EmsStartupGuard<'a> {
    gate: Option<&'a apexes_oms::KillSwitch>,
    acknowledged: bool,
}

impl Drop for EmsStartupGuard<'_> {
    fn drop(&mut self) {
        if !self.acknowledged
            && let Some(gate) = self.gate
        {
            gate.fault("EMS initialization failed or was cancelled");
        }
    }
}

// Protect cancellation before readiness, including an unacknowledged
// durable claim and subscription setup. Exiting before readiness, even
// after an explicit stop, cannot leave a gate eligible to become Running.
struct ManagedStartupGuard {
    manager_gate: Option<Arc<apexes_oms::KillSwitch>>,
    config_gate: Option<Arc<apexes_oms::KillSwitch>>,
}

impl Drop for ManagedStartupGuard {
    fn drop(&mut self) {
        for gate in [&self.manager_gate, &self.config_gate]
            .into_iter()
            .flatten()
        {
            if matches!(
                gate.phase(),
                Some(
                    apexes_oms::SessionPhase::Initializing | apexes_oms::SessionPhase::Reconciling
                )
            ) {
                gate.fault("managed startup exited before readiness");
            }
        }
    }
}

pub(crate) async fn run_fresh_timer_inner<S: Strategy>(
    config: LiveTradingConfig,
    registry: &Registry,
    active: S,
    order_manager: OrderManager,
    exchange_updates: impl Stream<Item = ExchangeUpdate> + Unpin + Send,
    stop_signal: oneshot::Receiver<()>,
    handler: &mut dyn crate::managed_timer_stop::TimerStopHandler,
) -> Result<LiveTradingReport, ApexesError> {
    let request = Arc::new(StopCheckpoint {
        previous: handler.selection().receipt().clone(),
        previous_boundary: None,
        published: Default::default(),
        opening_risk_handoff: Default::default(),
    });
    Box::pin(run_live_trading_inner(
        config,
        registry,
        StrategyStartup::Legacy(active),
        order_manager,
        exchange_updates,
        stop_signal,
        Some(request),
        None,
        None,
        None,
        Some(handler),
    ))
    .await
}

#[allow(clippy::too_many_arguments)]
async fn run_live_trading_inner<S: Strategy>(
    config: LiveTradingConfig,
    registry: &Registry,
    startup: StrategyStartup<S>,
    mut order_manager: OrderManager,
    exchange_updates: impl Stream<Item = ExchangeUpdate> + Unpin + Send,
    stop_signal: oneshot::Receiver<()>,
    stop_checkpoint: Option<Arc<StopCheckpoint>>,
    observations: Option<&mut Option<CapturedObservations>>,
    periodic: Option<&mut PeriodicCapture>,
    staging: Option<&mut crate::final_stop_staging::FinalStopStaging>,
    timer_handler: Option<&mut dyn crate::managed_timer_stop::TimerStopHandler>,
) -> Result<LiveTradingReport, ApexesError> {
    let _managed_startup = ManagedStartupGuard {
        manager_gate: order_manager.submission_gate(),
        config_gate: config.kill_switch.clone(),
    };
    if config.reconcile_interval.is_zero() {
        return Err(ApexesError::InvalidBacktestConfig {
            reason: "reconcile_interval must be non-zero".to_string(),
        });
    }

    let risk_checker = registry
        .try_one::<Arc<CompositeRiskChecker>>()
        .map_err(|error| ApexesError::InvalidBacktestConfig {
            reason: format!("registry lookup for CompositeRiskChecker failed: {error}"),
        })?;
    let venue_scorer = registry
        .try_one::<Arc<dyn VenueScorer>>()
        .map_err(|error| ApexesError::InvalidBacktestConfig {
            reason: format!("registry lookup for VenueScorer failed: {error}"),
        })?
        .unwrap_or_else(|| Arc::new(apexes_strategy::PriceAndFeeScorer));
    let volume_curve_provider = registry
        .try_one::<Arc<dyn apexes_ems::VolumeCurveProvider>>()
        .map_err(|error| ApexesError::InvalidBacktestConfig {
            reason: format!("registry lookup for VolumeCurveProvider failed: {error}"),
        })?;

    let startup_error = |error: crate::StrategyRecoveryError| ApexesError::InvalidBacktestConfig {
        reason: format!("strategy checkpoint startup: {error}"),
    };
    let (strategy, restored_through, expected_database, mut recovered_lifecycle) =
        if let Some(handler) = timer_handler.as_ref() {
            let StrategyStartup::Legacy(active) = startup else {
                return Err(ApexesError::InvalidBacktestConfig {
                    reason: "fresh timer startup cannot restore a strategy".into(),
                });
            };
            handler.verify_candidate(active.timer_capacity())?;
            if registry
                .try_one::<apexes_backtest::clock::LiveObservationPolicy>()
                .map_err(|error| ApexesError::InvalidBacktestConfig {
                    reason: format!("registry lookup for LiveObservationPolicy failed: {error}"),
                })?
                .is_none()
            {
                return Err(ApexesError::InvalidBacktestConfig {
                    reason: "fresh timer startup requires consumer UTC observation policy".into(),
                });
            }
            let selection = handler.selection();
            let database = selection.fresh_timer_database().map_err(startup_error)?;
            selection
                .prepare_fresh_timer(&active, &mut order_manager, &config, registry)
                .await
                .map_err(startup_error)?;
            (
                active,
                Some(selection.receipt().cursor.observed_at),
                database,
                None,
            )
        } else {
            let expected_database = startup.expected_database().map_err(startup_error)?;
            let (strategy, restored_through, recovered_lifecycle) = startup
                .prepare(&mut order_manager, &config, registry)
                .await
                .map_err(startup_error)?;
            (
                strategy,
                restored_through,
                expected_database,
                recovered_lifecycle,
            )
        };

    if let Some(candidate) = recovered_lifecycle
        .as_mut()
        .and_then(|lifecycle| lifecycle.risk_candidate.take())
    {
        let checker = risk_checker
            .as_ref()
            .ok_or_else(|| ApexesError::InvalidBacktestConfig {
                reason: "retained risk candidate has no configured live checker".into(),
            })?;
        checker.replace_from_candidate(candidate).map_err(|error| {
            ApexesError::InvalidBacktestConfig {
                reason: format!("restored risk checker application refused: {error}"),
            }
        })?;
    }

    // `tokio::sync::Mutex` (matching `OrderManagerChildOrderSink`'s
    // expected type): every critical section the executor/sink runs
    // awaits `OrderManager`'s async methods while holding the guard, so
    // a `std::sync::Mutex` would be wrong here.
    let submission_gate = order_manager.submission_gate();
    let terminal_wakeup = order_manager.terminal_wakeup();
    let order_manager = Arc::new(tokio::sync::Mutex::new(order_manager));
    let child_order_sink: Arc<dyn apexes_ems::ChildOrderSink> =
        Arc::new(OrderManagerChildOrderSink::new(Arc::clone(&order_manager)));
    let mut ems_startup = EmsStartupGuard {
        gate: config.kill_switch.as_deref(),
        acknowledged: false,
    };
    let runtime_role_required = apexes_oms::postgres_runtime_role_required().map_err(|reason| {
        ApexesError::InvalidBacktestConfig {
            reason: reason.into(),
        }
    })?;
    let ems_result = if runtime_role_required {
        let expected_database = match expected_database {
            Some(identity) => identity,
            None => apexes_oms::OrderStore::inspect_connected_database(&config.ems_postgres_url)
                .await
                .map_err(|error| ApexesError::InvalidBacktestConfig {
                    reason: format!("restricted PostgreSQL identity preflight: {error}"),
                })?,
        };
        PostgresEms::new_runtime_with_database_identity(
            &config.ems_postgres_url,
            child_order_sink,
            venue_scorer,
            HashMap::new(),
            volume_curve_provider,
            config.kill_switch.clone(),
            expected_database,
        )
        .await
    } else {
        PostgresEms::new_with_database_identity(
            &config.ems_postgres_url,
            child_order_sink,
            venue_scorer,
            HashMap::new(),
            volume_curve_provider,
            config.kill_switch.clone(),
            expected_database,
        )
        .await
    };
    let ems: Arc<dyn Ems> = ems_result.map_err(|error| ApexesError::InvalidBacktestConfig {
        reason: format!("failed to construct PostgresEms: {error}"),
    })?;
    ems_startup.acknowledged = true;
    drop(ems_startup);

    // `run_unified_event_loop` polls its own `stop_signal` parameter
    // only at the very top of each iteration -- BEFORE entering that
    // iteration's `tokio::select!` -- so a signal arriving while the
    // loop is already blocked inside `select!` (both the market-event
    // and supplemental-fill arms genuinely never-ending in live
    // trading: a live `MarketEventBus` holds its broadcast sender open
    // for its whole connected lifetime, and `LiveSupplementalFillSource`
    // merges a real exchange push stream with a `reconcile_interval`
    // timer, neither of which resolves on a fixed short cadence) would
    // never be observed until one of those arms happens to resolve on
    // its own. `run_paper_trading` hit this same hazard and works
    // around it by gating its own event stream with `take_until`
    // instead of passing `stop_signal` through to the loop directly --
    // mirrored here exactly: `market_events` (this loop's `select!`
    // arm most likely to be the one actually driving forward progress)
    // is gated with `take_until(stop_signal)`, and `None` is passed as
    // `run_unified_event_loop`'s own `stop_signal` parameter.
    let activity_clock = Arc::new(crate::halt::ActivityClock::for_instruments(
        &config.instruments,
    ));
    let mut halt_tasks = HaltTasks::default();
    if let Some(kill_switch) = &config.kill_switch {
        let flatten = config
            .position_source
            .as_ref()
            .map(|source| crate::flatten::FlattenSetup {
                source: Arc::clone(source),
                instruments: Arc::new(
                    config
                        .instruments
                        .iter()
                        .map(|i| (i.symbol.clone(), i.clone()))
                        .collect(),
                ),
                config: crate::flatten::FlattenConfig::default(),
            });
        let spot_unwind = config
            .instruments
            .iter()
            .any(|i| i.asset_class == apexes_core::AssetClass::Spot)
            .then(|| crate::flatten::SpotUnwindSetup {
                instruments: Arc::new(
                    config
                        .instruments
                        .iter()
                        .map(|i| (i.symbol.clone(), i.clone()))
                        .collect(),
                ),
                config: crate::flatten::FlattenConfig::default(),
            });
        halt_tasks.push(crate::halt::spawn_cancel_all_task(
            Arc::clone(kill_switch),
            Arc::clone(&order_manager),
            flatten,
        ));
        halt_tasks.push(crate::halt::spawn_spot_unwind_task(
            Arc::clone(kill_switch),
            Arc::clone(&order_manager),
            spot_unwind,
        ));
        halt_tasks.push(crate::halt::spawn_shutdown_cancel_task(
            Arc::clone(kill_switch),
            Arc::clone(&order_manager),
            config.instruments.iter().map(|i| i.asset_class).collect(),
        ));
        if let Some(stale_after) = config.stale_data_timeout {
            halt_tasks.push(crate::halt::spawn_staleness_watchdog_with_policy(
                Arc::clone(kill_switch),
                Arc::clone(&activity_clock),
                stale_after,
                config.stale_data_halt_policy,
            ));
        }
    } else if config.stale_data_timeout.is_some() {
        return Err(ApexesError::InvalidBacktestConfig {
            reason: "stale_data_timeout requires a kill_switch".to_string(),
        });
    }

    let explicit_stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let stop_observed = explicit_stop.clone();
    let shutdown_gate = config.kill_switch.clone();
    let shutdown_completion_gate = shutdown_gate.clone();
    let market_events =
        subscribe_all_venues(registry, &config.instruments, config.kill_switch.clone())
            .await?
            .filter({
                let kill_switch = config.kill_switch.clone();
                move |event| {
                    let after = restored_through
                        .is_none_or(|through| event_after_checkpoint(event, through));
                    // Even a pre-boundary depth invalidation is a safety
                    // signal; never hide it from the managed health gate.
                    if !after
                        && matches!(event, MarketEvent::Depth(depth) if depth.is_invalidation())
                        && let Some(gate) = &kill_switch
                    {
                        gate.engage("market data order book invalidated");
                    }
                    futures::future::ready(after)
                }
            })
            .inspect({
                let activity_clock = Arc::clone(&activity_clock);
                let kill_switch = config.kill_switch.clone();
                let stale_after = config.stale_data_timeout;
                let stale_policy = config.stale_data_halt_policy;
                move |event| {
                    // Check before refreshing, so the first event after a long
                    // stall cannot conceal the outage before the strategy runs.
                    if let (Some(ks), Some(limit)) = (&kill_switch, stale_after) {
                        activity_clock.enforce_with_policy(ks, limit, stale_policy);
                    }
                    if let Some(ks) = &kill_switch
                        && matches!(event, MarketEvent::Depth(depth) if depth.is_invalidation())
                    {
                        ks.engage("market data order book invalidated");
                    }
                    activity_clock.observe(event);
                    if let Some(ks) = &kill_switch
                        && ks.phase() == Some(apexes_oms::SessionPhase::Reconciling)
                        && activity_clock.all_observed()
                    {
                        ks.startup_ready();
                    }
                }
            })
            .take_until(Box::pin(async move {
                let explicit = tokio::select! {
                    result = stop_signal => result.is_ok(),
                    () = async {
                        if let Some(gate) = shutdown_gate {
                            gate.wait_shutdown_cancel_ready().await;
                        } else {
                            futures::future::pending::<()>().await;
                        }
                    } => true,
                };
                if explicit {
                    stop_observed.store(true, std::sync::atomic::Ordering::Release);
                }
            }));

    // Once `exchange_updates` ends (returns `None`), chain in a
    // `pending()` stream that never resolves, so `LiveSupplementalFillSource`'s
    // merged-stream loop stops being re-polled every iteration --
    // treating "the stream permanently ended" as "this branch is now
    // permanently inert" rather than "nothing ready yet, try again
    // immediately", which would otherwise busy-loop for as long as
    // `market_events` keeps the outer loop alive afterward. The real
    // Binance User Data Stream never ends on its own (its socket task
    // retries forever), so this only matters for a finite/synthetic
    // stream (e.g. a test's `futures::stream::empty()`), but the fix
    // costs nothing in the common case.
    let exchange_updates = exchange_updates.chain(futures::stream::pending());

    let (
        recovered_parent_callbacks,
        recovered_last_intent,
        recovered_run_scope,
        initial_ledger,
        initial_market_condition_monitor,
    ) = recovered_lifecycle
        .map(|state| {
            (
                state.parent_callbacks,
                state.last_intent,
                Some(state.run_scope),
                state.initial_ledger,
                state.market_condition_monitor,
            )
        })
        .unwrap_or_default();
    let live_executor = Arc::new(
        OrderManagerExecutor::with_submission_gate(Arc::clone(&order_manager), submission_gate)
            .with_usdm_wallet_scope(&config.instruments)
            .with_usdm_position_risk_scope(&config.instruments)
            .with_stop_checkpoint(stop_checkpoint.clone())
            .with_recovered_lifecycle(
                recovered_parent_callbacks,
                recovered_last_intent,
                recovered_run_scope,
            ),
    );
    tracing::info!(intent_scope = %live_executor.intent_scope(), "live strategy intent correlation scope");
    if config.instruments.iter().any(|instrument| {
        instrument.venue == Venue::Binance
            && instrument.asset_class == apexes_core::AssetClass::Spot
            || apexes_core::FuturesFeeSchedule::supports(instrument)
    }) {
        let fee_executor = Arc::clone(&live_executor);
        let fee_instruments = config.instruments.clone();
        halt_tasks.push(tokio::spawn(async move {
            let mut interval = tokio::time::interval(Duration::from_secs(60));
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                interval.tick().await;
                fee_executor
                    .refresh_live_cost_observations(&fee_instruments)
                    .await;
            }
        }));
    }
    if !config.instruments.is_empty()
        && config.instruments.len() <= 32
        && config
            .instruments
            .iter()
            .all(|instrument| apexes_core::spot_wallet::wallet_pair(instrument).is_some())
    {
        let wallet_executor = Arc::clone(&live_executor);
        let wallet_instruments = config.instruments.clone();
        halt_tasks.push(tokio::spawn(async move {
            let mut interval = tokio::time::interval(Duration::from_secs(10));
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                interval.tick().await;
                wallet_executor
                    .refresh_spot_wallet(&wallet_instruments)
                    .await;
            }
        }));
    }
    if crate::live_usdm_wallet::supported_scope(&config.instruments) {
        let wallet_executor = Arc::clone(&live_executor);
        halt_tasks.push(tokio::spawn(async move {
            let mut interval = tokio::time::interval(Duration::from_secs(10));
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                interval.tick().await;
                wallet_executor.refresh_usdm_wallet().await;
            }
        }));
    }
    if crate::live_usdm_wallet::supported_scope(&config.instruments) {
        let risk_executor = Arc::clone(&live_executor);
        halt_tasks.push(tokio::spawn(async move {
            let mut interval = tokio::time::interval(Duration::from_secs(10));
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                interval.tick().await;
                risk_executor.refresh_usdm_position_risk().await;
            }
        }));
    }
    let executor: Arc<dyn OrderExecutor> = live_executor;
    let liquidation_policy = Arc::new(LiveLiquidationPolicy::new(config.auto_derisk_live));
    let mut supplemental_fills = LiveSupplementalFillSource::new(
        Arc::clone(&order_manager),
        exchange_updates,
        config.reconcile_interval,
    )
    .with_terminal_wakeup(terminal_wakeup);
    if let Some(resync) = config.resync.clone() {
        supplemental_fills = supplemental_fills.with_resync(resync);
    }

    // `funding_rate_bps` is read off the `CostModel` BEFORE the config
    // struct is otherwise consumed: the unified loop needs the rate for
    // its own funding-settlement pass (see
    // `UnifiedLoopConfig::funding_rate_bps`'s doc comment), while the
    // full `CostModel` -- fee schedule included -- has no live-trading
    // use (live trading never simulates fees itself; real fees arrive
    // embedded in the exchange's own fill data).
    let funding_rate_bps = config.cost_model.funding_rate_bps;
    let clock = match registry
        .try_one::<apexes_backtest::clock::LiveObservationPolicy>()
        .map_err(|error| ApexesError::InvalidBacktestConfig {
            reason: format!("registry lookup for LiveObservationPolicy failed: {error}"),
        })? {
        Some(policy) => BacktestClock::live_observations(policy),
        None => BacktestClock::new(ReplaySpeed::AsFastAsPossible),
    };

    let unified_loop_config = UnifiedLoopConfig {
        instruments: config.instruments,
        initial_balances: config.initial_balances,
        initial_positions: config.initial_positions,
        initial_ledger,
        initial_market_condition_monitor,
        funding_rate_bps,
        risk_free_return: config.risk_free_return,
        risk_checker,
        margin_tiers: config.margin_tiers,
        market_condition_config: config.market_condition_config,
        control: config.control,
        initial_prices: config.initial_prices,
        symbol_rules: config.symbol_rules,
    };

    let mut diagnostic =
        staging.map(
            |output| crate::final_stop_staging::ManagedFinalStopDiagnostic {
                output,
                manager: order_manager.clone(),
                explicit_stop: explicit_stop.clone(),
                request: stop_checkpoint.expect("validated restored stop request"),
            },
        );
    let report = if let Some(handler) = timer_handler {
        let mut output = None;
        let result = Box::pin(
            apexes_backtest::unified_loop::run_unified_event_loop_with_managed_timer_stop(
                unified_loop_config,
                market_events,
                clock,
                executor,
                liquidation_policy,
                supplemental_fills,
                ems,
                strategy,
                &explicit_stop,
                &mut output,
            ),
        )
        .await;
        halt_tasks.shutdown().await;
        let report = result?;
        verify_requested_shutdown(shutdown_completion_gate.as_deref())?;
        let capture = output.ok_or_else(|| ApexesError::InvalidBacktestConfig {
            reason: "missing quiesced timer capture".into(),
        })?;
        let mut manager = tokio::time::timeout(Duration::from_secs(2), order_manager.lock())
            .await
            .map_err(|_| ApexesError::InvalidBacktestConfig {
                reason: "timer stop manager lock timeout".into(),
            })?;
        handler.publish(&mut manager, capture).await?;
        Ok(report)
    } else {
        let result = Box::pin(run_unified_event_loop_with_final_stop_diagnostic(
            unified_loop_config,
            market_events,
            clock,
            executor,
            liquidation_policy,
            supplemental_fills,
            ems,
            strategy,
            None,
            None,
            observations,
            periodic,
            diagnostic
                .as_mut()
                .map(|d| d as &mut dyn apexes_backtest::periodic_capture::FinalStopDiagnostic),
        ))
        .await;
        halt_tasks.shutdown().await;
        let report = result?;
        verify_requested_shutdown(shutdown_completion_gate.as_deref())?;
        Ok::<_, ApexesError>(report)
    }?;

    // `UnifiedLoopReport` (a `BacktestReport` alias) carries
    // `overall: SerializablePerformanceSummary` (a serde-derived
    // mirror of `PerformanceSummary`, per that type's own doc comment
    // in `apexes-backtest`'s `report.rs`) plus `per_symbol`/`per_venue`/
    // `equity_curve` breakdowns `LiveTradingReport` has never exposed.
    // Mapped back to this crate's own pre-existing `LiveTradingReport`
    // shape field-by-field (no `From` impl exists in either direction,
    // and adding one to `apexes-backtest` would be out of this task's
    // file scope) -- `LiveTradingReport`'s public shape is UNCHANGED by
    // this refactor.
    Ok(LiveTradingReport {
        overall: PerformanceSummary {
            total_pnl: report.overall.total_pnl,
            sharpe: report.overall.sharpe,
            sortino: report.overall.sortino,
            calmar: report.overall.calmar,
            max_drawdown: report.overall.max_drawdown,
            win_rate: report.overall.win_rate,
            profit_factor: report.overall.profit_factor,
            turnover: report.overall.turnover,
            trade_count: report.overall.trade_count,
        },
        trades: report.trades,
    })
}

/// Groups `instruments` by `Venue`, looks up the one registered
/// `Arc<MarketEventBus>` for each distinct venue involved
/// (`registry.get::<Arc<MarketEventBus>, Venue>()`), subscribes each
/// bus to its own subset of `instruments`, adapts each resulting
/// `broadcast::Receiver` back into a `Stream<Item = MarketEvent>`
/// via `receiver_into_stream`, and merges all the resulting streams
/// into one via `futures::stream::select_all` -- so the rest of
/// `run_live_trading` sees a single unified `MarketEvent` stream
/// regardless of how many distinct venues `config.instruments`
/// actually spans. Returns `Err(ApexesError::SubscriptionFailed)` if
/// any involved venue has no registered bus.
async fn subscribe_all_venues(
    registry: &Registry,
    instruments: &[Instrument],
    kill_switch: Option<Arc<apexes_oms::KillSwitch>>,
) -> Result<futures::stream::SelectAll<futures::stream::BoxStream<'static, MarketEvent>>, ApexesError>
{
    let buses = registry.get::<Arc<MarketEventBus>, Venue>();

    let mut instruments_by_venue: HashMap<Venue, Vec<Instrument>> = HashMap::new();
    for instrument in instruments {
        instruments_by_venue
            .entry(instrument.venue)
            .or_default()
            .push(instrument.clone());
    }

    let mut streams = Vec::new();
    for (venue, venue_instruments) in instruments_by_venue {
        let bus = buses
            .get(&venue)
            .ok_or_else(|| ApexesError::SubscriptionFailed {
                symbol: venue_instruments
                    .first()
                    .map(|i| i.symbol.clone())
                    .unwrap_or_default(),
                venue,
                reason: "no MarketEventBus registered for this venue".to_string(),
                source_detail: None,
            })?;
        let receiver = bus.subscribe(&venue_instruments).await?;
        let symbols: std::collections::HashSet<String> = venue_instruments
            .into_iter()
            .map(|instrument| instrument.symbol)
            .collect();
        let kill_switch = kill_switch.clone();
        let stream = futures::stream::unfold(
            (receiver, kill_switch, symbols),
            move |(mut receiver, kill_switch, symbols)| async move {
                loop {
                    match receiver.recv().await {
                        Ok(event) => {
                            // Keep subscription provenance until validation; a
                            // mislabeled event cannot count as another feed's coverage.
                            if event.venue() != venue || !symbols.contains(event.symbol()) {
                                tracing::error!(?venue, event_venue = ?event.venue(), symbol = event.symbol(), "live market data source mismatch");
                                if let Some(ks) = &kill_switch {
                                    ks.engage(format!("market data source mismatch: {venue:?}"));
                                }
                                continue;
                            }
                            return Some((event, (receiver, kill_switch, symbols)));
                        }
                        Err(tokio::sync::broadcast::error::RecvError::Lagged(skipped)) => {
                            tracing::error!(
                                ?venue,
                                skipped,
                                "live market data consumer lost events"
                            );
                            if let Some(ks) = &kill_switch {
                                ks.engage(format!(
                                    "market data gap: {venue:?}, {skipped} events lost"
                                ));
                            }
                        }
                        Err(tokio::sync::broadcast::error::RecvError::Closed) => {
                            if let Some(ks) = &kill_switch {
                                ks.engage(format!("market data stream closed: {venue:?}"));
                            }
                            return None;
                        }
                    }
                }
            },
        );
        streams.push(Box::pin(stream) as futures::stream::BoxStream<'static, MarketEvent>);
    }

    Ok(futures::stream::select_all(streams))
}

#[cfg(test)]
mod tests {
    use super::*;
    use apexes_core::{AssetClass, MarketType};
    use rust_decimal_macros::dec;

    #[test]
    fn incomplete_requested_cancel_and_stop_cannot_report_success() {
        assert!(verify_requested_shutdown(None).is_ok());
        let gate = apexes_oms::KillSwitch::managed();
        gate.begin_reconciliation();
        gate.startup_ready();
        assert!(verify_requested_shutdown(Some(&gate)).is_ok());
        gate.request_shutdown_cancel().unwrap();
        assert!(verify_requested_shutdown(Some(&gate)).is_err());
        gate.cancel_sweep_complete();
        assert!(verify_requested_shutdown(Some(&gate)).is_err());
        gate.shutdown_cancel_complete();
        assert!(verify_requested_shutdown(Some(&gate)).is_ok());
    }

    fn btc_usdt_instrument(asset_class: AssetClass) -> Instrument {
        Instrument::new(
            "BTCUSDT",
            MarketType::Crypto,
            Venue::Binance,
            asset_class,
            Some("BTC".to_string()),
            Some("USDT".to_string()),
            dec!(0.01),
            dec!(0.0001),
            dec!(1),
        )
        .unwrap()
    }

    #[test]
    fn btc_usdt_instrument_helper_builds_a_valid_instrument() {
        // A minimal smoke test that this module's own test-support
        // helper (reused by `run_live_trading`'s config construction
        // in doc examples/integration tests) still produces a valid
        // `Instrument` -- the substantive per-tick logic this file used
        // to own directly (funding boundaries, price-map maintenance,
        // fill application) now lives in and is tested by
        // `apexes_backtest::unified_loop`, which every caller
        // (including this one) shares.
        let instrument = btc_usdt_instrument(AssetClass::Perpetual);
        assert_eq!(instrument.symbol, "BTCUSDT");
        assert_eq!(instrument.venue, Venue::Binance);
    }
}
