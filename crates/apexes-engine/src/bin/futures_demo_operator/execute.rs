//! The execute command is distinct from plan/provision/observe. It is
//! deliberately not selected implicitly by a configuration or env var.
use std::time::Duration;

use apexes_engine::{
    futures_demo_market::DemoMarketFeed,
    futures_demo_plan::FuturesDemoPlan,
    futures_demo_run::{
        DemoCancelResult, DemoDrainPolicy, DemoDrainResult, DemoRunLimits, DemoRunReport,
        DemoStopReason, run_demo_strategy, run_v7_strategy,
    },
};
use apexes_gateway_binance::futures_demo_account::{
    BinanceFuturesDemoAccount,
    dispatch::{DemoDispatchSession, DemoOperatorState},
};
use apexes_market_data::futures_demo_relay::BinanceFuturesDemoRelayProvider;
use apexes_oms::futures_demo_ownership::{
    FuturesDemoOwnershipLease, preflight_futures_demo_runtime,
};
use clap::{Args, ValueEnum};
use serde_json::{Value, json};
use tokio::{sync::watch, task::JoinHandle};

#[cfg(test)]
use super::PRODUCT;
use super::{PlanConfirmation, kill_switch_triggered, print, required};

const RELAY_TOKEN: &str = "APEXES_FUTURES_DEMO_RELAY_TOKEN";
const RECOVERY_REQUIRED: u8 = 3;
const REPORT_VERSION: &str = "apexes-futures-demo-operator-v1";

#[derive(Clone, Copy, PartialEq, Eq, ValueEnum)]
enum MarketSource {
    Direct,
    LoopbackRelay,
}

#[derive(Clone, Copy, ValueEnum)]
enum DrainPolicy {
    ObserveOnly,
    CancelOwnedOrder,
}

#[derive(Args)]
pub(super) struct ExecuteArgs {
    #[command(flatten)]
    selected: PlanConfirmation,
    /// Explicit active run deadline, in seconds (1..=3600).
    #[arg(long)]
    duration_seconds: u64,
    /// Explicit drain budget, in seconds (1..=120).
    #[arg(long)]
    drain_seconds: u64,
    /// Maximum attempts, including uncertain acknowledgements (1..=100).
    #[arg(long)]
    max_orders: u64,
    /// Maximum admitted market observations (1..=100000).
    #[arg(long)]
    max_market_events: u64,
    /// Exact direct demo stream or explicit authenticated loopback relay.
    #[arg(long, value_enum)]
    market_source: MarketSource,
    /// Required for loopback-relay only; token is read from environment.
    #[arg(long)]
    relay_port: Option<u16>,
    /// Explicit shutdown behavior. Never sends a compensating order.
    #[arg(long, value_enum)]
    drain_policy: DrainPolicy,
    /// Explicit native V7 runtime checkpoint directory; must be empty and private.
    #[arg(long)]
    checkpoint_directory: Option<std::path::PathBuf>,
    /// Required when --confirm-product is binance-usdm-mainnet to acknowledge real capital.
    #[arg(long)]
    confirm_real_funds: bool,
    /// Daily realized wallet-loss limit in USDT (> 0); required for binance-usdm-mainnet.
    #[arg(long)]
    max_daily_loss_usdt: Option<rust_decimal::Decimal>,
}

#[derive(Args)]
pub(super) struct ResumeArgs {
    #[command(flatten)]
    execute: ExecuteArgs,
    #[arg(long)]
    confirm_epoch: i64,
    #[arg(long)]
    confirm_session_id: uuid::Uuid,
    #[arg(long)]
    checkpoint_sequence: u64,
    #[arg(long)]
    checkpoint_sha256: String,
    /// Independently confirm that no other system uses this demo account.
    #[arg(long)]
    confirm_dedicated_account: bool,
    /// Exact signed BTCUSDT position; non-flat restart requires this explicit pin.
    #[arg(long, default_value = "0", allow_hyphen_values = true)]
    confirm_position: rust_decimal::Decimal,
}

impl ExecuteArgs {
    /// Validate every execution-only option before reading credentials or
    /// acquiring ownership. No defaults and no source fallback.
    fn limits(&self) -> Result<DemoRunLimits, String> {
        self.selected.validate()?;
        if self.selected.confirm_product == "binance-usdm-mainnet" {
            if !self.confirm_real_funds {
                return Err("mainnet execution requires explicit --confirm-real-funds".into());
            }
            if self
                .max_daily_loss_usdt
                .is_none_or(|d| d <= rust_decimal::Decimal::ZERO)
            {
                return Err("mainnet execution requires positive --max-daily-loss-usdt".into());
            }
        }
        match (self.market_source, self.relay_port) {
            (MarketSource::Direct, None) => {}
            (MarketSource::LoopbackRelay, Some(port)) if port != 0 => {}
            _ => return Err("relay port is required only for the explicit loopback relay".into()),
        }
        let policy = match self.drain_policy {
            DrainPolicy::ObserveOnly => DemoDrainPolicy::ObserveOnly,
            DrainPolicy::CancelOwnedOrder => DemoDrainPolicy::CancelOwnedOrder,
        };
        let new_limits = if self.checkpoint_directory.is_some() {
            if self.market_source != MarketSource::Direct {
                return Err("native V7 requires direct demo feed".into());
            }
            DemoRunLimits::new_v7
        } else {
            DemoRunLimits::new
        };
        let mut limits = new_limits(
            Duration::from_secs(self.duration_seconds),
            Duration::from_secs(self.drain_seconds),
            self.max_orders,
            self.max_market_events,
            policy,
        )
        .map_err(|e| e.to_string())?;
        if let Some(loss_limit) = self.max_daily_loss_usdt {
            limits = limits
                .with_max_daily_loss_usdt(loss_limit)
                .map_err(|e| e.to_string())?;
        }
        Ok(limits)
    }

    fn market_label(&self) -> &'static str {
        match self.market_source {
            MarketSource::Direct => "direct",
            MarketSource::LoopbackRelay => "loopback-relay",
        }
    }
}

enum FeedChoice {
    Direct,
    Relay { port: u16, token: String },
}
impl FeedChoice {
    fn read(args: &ExecuteArgs) -> Result<Self, String> {
        match (args.market_source, args.relay_port) {
            (MarketSource::Direct, None) => Ok(Self::Direct),
            (MarketSource::LoopbackRelay, Some(port)) => {
                let token = required(RELAY_TOKEN)?;
                // Reuse the exact provider's syntax validation offline.
                BinanceFuturesDemoRelayProvider::new(port, token.clone())
                    .map_err(|_| "invalid loopback relay configuration")?;
                Ok(Self::Relay { port, token })
            }
            _ => Err("invalid explicit market source".into()),
        }
    }
    async fn connect(self, session: &DemoDispatchSession) -> Result<DemoMarketFeed, String> {
        match self {
            Self::Direct => DemoMarketFeed::connect_direct(session).await,
            Self::Relay { port, token } => {
                DemoMarketFeed::connect_relay(session, port, token).await
            }
        }
        .map_err(|e| e.to_string())
    }
}

/// Register both Unix termination signals before claiming the durable lease.
/// The task only latches stop; it does not abort the in-flight gateway work.
struct StopSignals {
    receiver: watch::Receiver<bool>,
    task: JoinHandle<()>,
}
impl StopSignals {
    #[cfg(unix)]
    fn install(environment: apexes_core::UsdmEnvironment) -> Result<Self, String> {
        use tokio::signal::unix::{SignalKind, signal};
        let mut interrupt =
            signal(SignalKind::interrupt()).map_err(|_| "SIGINT registration failed")?;
        let mut terminate =
            signal(SignalKind::terminate()).map_err(|_| "SIGTERM registration failed")?;
        let (sender, receiver) = watch::channel(false);
        let kill_var = environment.env_vars().kill_switch_path;
        let kill_path = std::env::var_os(kill_var)
            .filter(|p| !p.is_empty())
            .map(std::path::PathBuf::from);
        let task = tokio::spawn(async move {
            let mut ticker = tokio::time::interval(Duration::from_secs(1));
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                tokio::select! {
                    _ = interrupt.recv() => break,
                    _ = terminate.recv() => break,
                    _ = ticker.tick() => {
                        if let Some(ref path) = kill_path && path.exists() {
                            break;
                        }
                    }
                }
            }
            let _ = sender.send(true);
        });
        Ok(Self { receiver, task })
    }
    #[cfg(not(unix))]
    fn install(_environment: apexes_core::UsdmEnvironment) -> Result<Self, String> {
        Err("execution requires Unix SIGINT/SIGTERM handling".into())
    }
    fn requested(&self) -> bool {
        *self.receiver.borrow() || self.receiver.has_changed().is_err()
    }
}
impl Drop for StopSignals {
    fn drop(&mut self) {
        self.task.abort();
    }
}

#[derive(serde::Serialize)]
struct ExecutionContract {
    duration_seconds: u64,
    drain_seconds: u64,
    max_orders: u64,
    max_market_events: u64,
    drain_policy: &'static str,
    relay_port: Option<u16>,
    #[serde(skip_serializing_if = "Option::is_none")]
    checkpoint_directory: Option<std::path::PathBuf>,
}
impl ExecutionContract {
    fn from_args(args: &ExecuteArgs) -> Self {
        Self {
            duration_seconds: args.duration_seconds,
            drain_seconds: args.drain_seconds,
            max_orders: args.max_orders,
            max_market_events: args.max_market_events,
            drain_policy: match args.drain_policy {
                DrainPolicy::ObserveOnly => "observe-only",
                DrainPolicy::CancelOwnedOrder => "cancel-owned-order",
            },
            relay_port: args.relay_port,
            checkpoint_directory: args.checkpoint_directory.clone(),
        }
    }
}

struct Identity {
    product: &'static str,
    schema: String,
    owner_sha256: String,
    runtime_db_sha256: String,
    strategy_sha256: String,
    plan_sha256: String,
    market_source: &'static str,
    contract: ExecutionContract,
}
impl Identity {
    fn from_plan(plan: &FuturesDemoPlan, args: &ExecuteArgs, verified_plan_sha256: String) -> Self {
        Self {
            product: plan.summary.product,
            schema: plan.summary.schema.clone(),
            owner_sha256: plan.summary.owner_sha256.clone(),
            runtime_db_sha256: plan.summary.runtime_database_sha256.clone(),
            strategy_sha256: plan.summary.strategy_sha256.clone(),
            plan_sha256: verified_plan_sha256,
            market_source: args.market_label(),
            contract: ExecutionContract::from_args(args),
        }
    }
    fn json(&self) -> Value {
        json!({"product":self.product,"schema":self.schema,"owner_sha256":self.owner_sha256,
            "runtime_database_sha256":self.runtime_db_sha256,"strategy_sha256":self.strategy_sha256,
            "plan_sha256":self.plan_sha256,"market_source":self.market_source,
            "execution_contract":self.contract})
    }
}

fn reason_code(reason: DemoStopReason) -> &'static str {
    match reason {
        DemoStopReason::Requested => "requested",
        DemoStopReason::Duration => "duration",
        DemoStopReason::OrderLimit => "order_limit",
        DemoStopReason::MarketLimit => "market_limit",
        DemoStopReason::PrivateLimit => "private_limit",
        DemoStopReason::DailyLossLimit => "daily_loss_limit",
        DemoStopReason::Market(_) => "market_failure",
        DemoStopReason::Dispatch(_) => "dispatch_failure",
        DemoStopReason::Lifecycle(_) => "lifecycle_failure",
        DemoStopReason::CallbackDeadline => "callback_deadline",
    }
}
fn reason_detail(reason: DemoStopReason) -> Option<String> {
    match reason {
        DemoStopReason::Market(error) => Some(error.to_string()),
        DemoStopReason::Dispatch(error) => Some(error.to_string()),
        DemoStopReason::Lifecycle(error) => Some(error.to_string()),
        _ => None,
    }
}
fn drain_code(drain: DemoDrainResult) -> &'static str {
    match drain {
        DemoDrainResult::ReadOnlyReleased => "read_only_released",
        DemoDrainResult::ArmedRetained => "armed_retained",
        DemoDrainResult::Unresolved => "unresolved",
        DemoDrainResult::Failed(_) => "failed",
    }
}
fn cancel_code(result: DemoCancelResult) -> &'static str {
    match result {
        DemoCancelResult::NotAttempted => "not_attempted",
        DemoCancelResult::AlreadySettled => "already_settled",
        DemoCancelResult::Acknowledged => "acknowledged",
        DemoCancelResult::Uncertain => "uncertain",
    }
}
fn phase_code(phase: DemoOperatorState) -> &'static str {
    match phase {
        DemoOperatorState::Observing => "observing",
        DemoOperatorState::Ready => "ready",
        DemoOperatorState::Working => "working",
        DemoOperatorState::Draining => "draining",
        DemoOperatorState::Stopped => "stopped",
    }
}

fn exit_status(report: &DemoRunReport) -> u8 {
    let normal = matches!(
        report.reason,
        DemoStopReason::Requested
            | DemoStopReason::Duration
            | DemoStopReason::OrderLimit
            | DemoStopReason::MarketLimit
    );
    if !normal || report.callback_error.is_some() || report.last_snapshot.pending_order.is_some() {
        return 1;
    }
    match report.drain {
        DemoDrainResult::ReadOnlyReleased if !report.last_snapshot.durable_unresolved => 0,
        DemoDrainResult::ArmedRetained if report.last_snapshot.durable_unresolved => {
            RECOVERY_REQUIRED
        }
        _ => 1,
    }
}

fn report_json(identity: &Identity, report: &DemoRunReport) -> Value {
    let c = &report.counts;
    let snapshot = &report.last_snapshot;
    let released =
        report.drain == DemoDrainResult::ReadOnlyReleased && !snapshot.durable_unresolved;
    json!({"report_version":REPORT_VERSION,"identity":identity.json(),"strategy_execution_enabled":true,
        "stop_reason":reason_code(report.reason),"stop_detail":reason_detail(report.reason),
        "drain":drain_code(report.drain),"drain_detail":match report.drain { DemoDrainResult::Failed(e) => Some(e.to_string()), _ => None },
        "cancellation":cancel_code(report.cancellation),
        "callback_error":report.callback_error.map(reason_code),"callback_detail":report.callback_error.and_then(reason_detail),
        "counts":{"market_observations":c.market_observations,"market_callbacks":c.market_callbacks,
            "suppressed_market_observations":c.suppressed_market_observations,"dispatch_attempts":c.dispatch_attempts,
            "abandoned_decisions":c.abandoned_decisions,"uncertain_acknowledgments":c.uncertain_acknowledgments,
            "private_updates":c.private_updates,"terminal_receipts":c.terminal_receipts,"terminal_notifications":c.terminal_notifications},
        "last_local_snapshot":{"state":phase_code(snapshot.state),"pending_order":snapshot.pending_order,
            "verified_exchange_id":snapshot.verified_exchange_id,"cancel_attempted":snapshot.cancel_attempted,
            "position_quantity":snapshot.position_quantity.to_string(),"durable_unresolved":snapshot.durable_unresolved},
        "read_only_lease_released":released,"operator_recovery_required":!released,
        "automatic_restart_allowed":false,"authenticated_demo_qualification_claimed":false,
        "exit_code":exit_status(report)})
}

/// A startup report describes only the local process boundary. A refused
/// claim may have committed the observing marker before its acknowledgement
/// was lost, or the original owner may already require recovery. Never
/// turn a claim error into a positive absence or release assertion.
#[derive(Debug)]
enum StartupOutcome {
    RequestedBeforeClaim,
    ClaimRefused(String),
    RequestedAfterClaim { released: bool },
    SessionRefused(String),
    RequestedAfterStartup { released: bool },
    MarketRefused { detail: String, released: bool },
    ExecutionRefused(String),
}

struct StartupStatus<'a> {
    reason: &'static str,
    detail: Option<&'a str>,
    claimed: Option<bool>,
    released: bool,
    exit_code: u8,
}

impl StartupOutcome {
    fn status(&self) -> StartupStatus<'_> {
        let (reason, detail, claimed, released, exit_code) = match self {
            Self::RequestedBeforeClaim => ("requested_before_claim", None, Some(false), false, 0),
            Self::ClaimRefused(detail) => (
                "ownership_claim_refused",
                Some(detail.as_str()),
                None,
                false,
                1,
            ),
            Self::RequestedAfterClaim { released } => (
                "requested_after_claim",
                None,
                Some(true),
                *released,
                u8::from(!released),
            ),
            Self::SessionRefused(detail) => (
                "session_startup_refused",
                Some(detail.as_str()),
                Some(true),
                false,
                1,
            ),
            Self::RequestedAfterStartup { released } => (
                "requested_after_startup",
                None,
                Some(true),
                *released,
                u8::from(!released),
            ),
            Self::MarketRefused { detail, released } => (
                "market_startup_failed",
                Some(detail.as_str()),
                Some(true),
                *released,
                1,
            ),
            Self::ExecutionRefused(detail) => (
                "execution_startup_refused",
                Some(detail.as_str()),
                Some(true),
                false,
                1,
            ),
        };
        StartupStatus {
            reason,
            detail,
            claimed,
            released,
            exit_code,
        }
    }
}

fn startup_report(identity: &Identity, outcome: &StartupOutcome) -> (Value, u8) {
    let status = outcome.status();
    let inspect_original_owner = status.claimed != Some(false) && !status.released;
    let report = json!({
        "report_version": REPORT_VERSION,
        "identity": identity.json(),
        "strategy_execution_enabled": false,
        "stop_reason": status.reason,
        "stop_detail": status.detail,
        "ownership_claimed": status.claimed,
        "read_only_lease_released": status.released,
        "operator_recovery_required": inspect_original_owner,
        "automatic_restart_allowed": false,
        "authenticated_demo_qualification_claimed": false,
    });
    (report, status.exit_code)
}

fn emit_startup(identity: &Identity, outcome: StartupOutcome) -> Result<u8, String> {
    let (report, code) = startup_report(identity, &outcome);
    print(report)?;
    if code != 0 {
        // Keep a human-readable stderr diagnostic while stdout contains a
        // single machine-readable report. Details come from bounded typed
        // errors, not a URL, SQL error payload, or exchange response body.
        let status = outcome.status();
        if let Some(detail) = status.detail {
            eprintln!("Futures demo operator refused: {}: {detail}", status.reason);
        } else {
            eprintln!("Futures demo operator refused: {}", status.reason);
        }
        if status.claimed != Some(false) && !status.released {
            eprintln!("Inspect original owner marker; automatic restart is not allowed.");
        }
    }
    Ok(code)
}

async fn finish_unarmed(
    session: DemoDispatchSession,
    identity: &Identity,
    market_error: Option<String>,
) -> Result<u8, String> {
    let released = session.finish_read_only().await.is_ok();
    let outcome = match market_error {
        Some(detail) => StartupOutcome::MarketRefused { detail, released },
        None => StartupOutcome::RequestedAfterStartup { released },
    };
    emit_startup(identity, outcome)
}

/// Both entrypoints run the same admission before consulting credentials,
/// connecting to a relay, or acquiring any durable ownership.
async fn admission(
    args: &ExecuteArgs,
) -> Result<(DemoRunLimits, FuturesDemoPlan, Identity), String> {
    let limits = args.limits()?;
    let (selected, verified_plan_sha256) = args.selected.admit().await?;
    if selected.summary.native_v7 != args.checkpoint_directory.is_some() {
        return Err(
            "native V7 plan requires its explicit checkpoint directory, and legacy plan forbids it"
                .into(),
        );
    }
    if let Some(dir) = &args.checkpoint_directory {
        apexes_engine::futures_demo_v7_runtime::admit_checkpoint_directory(dir)
            .map_err(|e| e.to_string())?;
    }
    let identity = Identity::from_plan(&selected, args, verified_plan_sha256);
    Ok((limits, selected, identity))
}

pub(super) async fn prepare(args: ExecuteArgs) -> Result<u8, String> {
    let (_, _, identity) = admission(&args).await?;
    print(json!({
        "preparation_version": REPORT_VERSION,
        "identity": identity.json(),
        "offline_preparation_only": true,
        "strategy_execution_enabled": false,
        "authenticated_demo_qualification_claimed": false,
        "ownership_release_authorized": false,
        "automatic_restart_allowed": false,
    }))?;
    Ok(0)
}

fn runtime_preflight_report(identity: &Identity, observed_idle_epoch: i64) -> Value {
    json!({
        "runtime_preflight_version": REPORT_VERSION,
        "identity": identity.json(),
        "observed_idle_epoch": observed_idle_epoch,
        "runtime_claim_prerequisites_observed": true,
        "read_only_database_inspection": true,
        "ownership_reserved": false,
        "strategy_execution_enabled": false,
        "exchange_state_verified": false,
        "authenticated_demo_qualification_claimed": false,
        "ownership_release_authorized": false,
        "automatic_restart_allowed": false,
    })
}

pub(super) async fn check_runtime(args: ExecuteArgs) -> Result<u8, String> {
    let (_, selected, identity) = admission(&args).await?;
    // No migration URL, exchange credential or relay token is consulted.
    let url = required(selected.environment().env_vars().runtime_db_url)?;
    let evidence =
        preflight_futures_demo_runtime(&url, &selected.runtime_database, &selected.owner)
            .await
            .map_err(|e| e.to_string())?;
    print(runtime_preflight_report(
        &identity,
        evidence.observed_idle_epoch,
    ))?;
    Ok(0)
}

pub(super) async fn run(args: ExecuteArgs) -> Result<u8, String> {
    let (limits, selected, identity) = admission(&args).await?;
    let choice = FeedChoice::read(&args)?;
    let env = selected.environment();
    let vars = env.env_vars();
    if kill_switch_triggered(env)? {
        return Err(format!("kill switch active for {}", env.product()));
    }
    let url = required(vars.runtime_db_url)?;
    let account = BinanceFuturesDemoAccount::new_for_environment(
        env,
        required(vars.api_key)?,
        required(vars.api_secret)?,
    )
    .map_err(|e| e.to_string())?;
    selected
        .verify_account(&account)
        .map_err(|e| e.to_string())?;
    let signals = StopSignals::install(env)?;
    if signals.requested() {
        return emit_startup(&identity, StartupOutcome::RequestedBeforeClaim);
    }
    let lease = match FuturesDemoOwnershipLease::claim_with_oms_baseline_writer(
        &url,
        &selected.runtime_database,
        &selected.owner,
    )
    .await
    {
        Ok(lease) => lease,
        Err(error) => {
            return emit_startup(&identity, StartupOutcome::ClaimRefused(error.to_string()));
        }
    };
    if signals.requested() {
        let released = lease.finish_read_only().await.is_ok();
        return emit_startup(&identity, StartupOutcome::RequestedAfterClaim { released });
    }
    let session = match DemoDispatchSession::start(
        account,
        selected.policy.clone(),
        selected.summary.strategy_sha256.clone(),
        selected.limits,
        lease,
    )
    .await
    {
        Ok(session) => session,
        Err(error) => {
            return emit_startup(&identity, StartupOutcome::SessionRefused(error.to_string()));
        }
    };
    if signals.requested() {
        return finish_unarmed(session, &identity, None).await;
    }
    let outcome = if let Some(directory) = args.checkpoint_directory {
        run_v7_strategy(session, directory, limits, signals.receiver.clone()).await
    } else {
        let feed = match choice.connect(&session).await {
            Ok(feed) => feed,
            Err(error) => return finish_unarmed(session, &identity, Some(error)).await,
        };
        run_demo_strategy(
            session,
            feed,
            selected.into_strategy(),
            limits,
            signals.receiver.clone(),
        )
        .await
    };
    let report = match outcome {
        Ok(report) => report,
        Err(error) => {
            return emit_startup(
                &identity,
                StartupOutcome::ExecutionRefused(error.to_string()),
            );
        }
    };
    print(report_json(&identity, &report))?;
    Ok(exit_status(&report))
}

/// Explicit original-owner continuation, never selected by execute or
/// by a prior audit receipt. Preserve the original marker on every error.
pub(super) async fn resume(args: ResumeArgs) -> Result<u8, String> {
    use apexes_engine::{
        futures_demo_run::resume_v7_strategy,
        futures_demo_v7_checkpoint::{CheckpointIdentity, load_latest},
    };
    use apexes_oms::futures_demo_ownership::recovery::RecoveryAuditLock;
    use sha2::{Digest, Sha256};
    if !args.confirm_dedicated_account
        || args.confirm_epoch <= 0
        || args.confirm_session_id.is_nil()
    {
        return Err(
            "explicit original epoch/session and dedicated demo account confirmation required"
                .into(),
        );
    }
    let limits = args.execute.limits()?;
    let (selected, confirmed) = args.execute.selected.admit().await?;
    let directory = args
        .execute
        .checkpoint_directory
        .as_ref()
        .ok_or("original checkpoint directory required")?
        .clone();
    if !selected.summary.native_v7 || args.execute.market_source != MarketSource::Direct {
        return Err("restart requires explicit native V7 direct demo plan".into());
    }
    let identity = Identity::from_plan(&selected, &args.execute, confirmed);
    let checkpoint_identity = CheckpointIdentity::new(
        selected.summary.owner_sha256.clone(),
        args.confirm_epoch,
        args.confirm_session_id,
        format!("{:x}", Sha256::digest(b"apexes-v7-runtime-policy-v1")),
    )
    .map_err(|e| e.to_string())?;
    let checkpoint = load_latest(
        &directory,
        args.checkpoint_sequence,
        &args.checkpoint_sha256,
        &checkpoint_identity,
    )
    .map_err(|e| e.to_string())?;
    let env = selected.environment();
    let signals = StopSignals::install(env)?;
    let url = required(env.env_vars().runtime_db_url)?;
    let guard = RecoveryAuditLock::acquire(&url, &selected.runtime_database, &selected.owner)
        .await
        .map_err(|e| e.to_string())?;
    let recovered = checkpoint
        .record()
        .verify_reconciled_resume(guard.evidence(), chrono::Utc::now().timestamp_millis())
        .map_err(|e| e.to_string())?;
    if recovered.current_position != args.confirm_position {
        return Err("confirmed signed position differs from original durable checkpoint".into());
    }
    if signals.requested() {
        return Err("restart stopped before account audit; original owner retained".into());
    }
    let env = selected.environment();
    let vars = env.env_vars();
    if kill_switch_triggered(env)? {
        return Err(format!("kill switch active for {}", env.product()));
    }
    let account = BinanceFuturesDemoAccount::new_for_environment(
        env,
        required(vars.api_key)?,
        required(vars.api_secret)?,
    )
    .map_err(|e| e.to_string())?;
    selected
        .verify_account(&account)
        .map_err(|e| e.to_string())?;
    let session = DemoDispatchSession::resume_v7_reconciled(
        account,
        selected.policy.clone(),
        selected.summary.strategy_sha256.clone(),
        selected.limits,
        guard,
        args.confirm_dedicated_account,
        args.confirm_position,
    )
    .await
    .map_err(|e| e.to_string())?;
    let report = resume_v7_strategy(
        session,
        directory,
        checkpoint,
        limits,
        signals.receiver.clone(),
    )
    .await
    .map_err(|e| e.to_string())?;
    let mut output = report_json(&identity, &report);
    output["action"] = json!("resume-v7");
    output["confirmed_signed_position"] = json!(args.confirm_position.to_string());
    output["resumed_original_epoch"] = json!(args.confirm_epoch);
    output["resumed_original_session"] = json!(args.confirm_session_id);
    output["selected_checkpoint_sha256"] = json!(args.checkpoint_sha256);
    output["selected_checkpoint_sequence"] = json!(args.checkpoint_sequence);
    print(output)?;
    Ok(exit_status(&report))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Action, Cli, plan, plan_digest, report_text};
    use apexes_engine::futures_demo_run::DemoRunCounts;
    use apexes_gateway_binance::futures_demo_account::dispatch::{
        DemoDispatchError, DemoOperatorSnapshot,
    };
    use clap::Parser;
    use rust_decimal::Decimal;

    fn arguments() -> Vec<String> {
        [
            "futures-demo-operator",
            "execute",
            "plan.json",
            "--confirm-product",
            PRODUCT,
            "--confirm-owner-sha256",
            &"a".repeat(64),
            "--confirm-runtime-db-sha256",
            &"b".repeat(64),
            "--confirm-plan-sha256",
            &"d".repeat(64),
            "--duration-seconds",
            "60",
            "--drain-seconds",
            "20",
            "--max-orders",
            "2",
            "--max-market-events",
            "100",
            "--market-source",
            "direct",
            "--drain-policy",
            "observe-only",
        ]
        .into_iter()
        .map(str::to_owned)
        .collect()
    }
    fn parse(args: Vec<String>) -> ExecuteArgs {
        match Cli::try_parse_from(args).unwrap().action {
            Action::Execute(args) => args,
            _ => panic!("unexpected action"),
        }
    }
    fn change(args: &mut [String], flag: &str, value: &str) {
        let index = args.iter().position(|a| a == flag).unwrap();
        args[index + 1] = value.into();
    }

    #[test]
    fn every_execution_confirmation_and_bound_is_required() {
        let args = arguments();
        assert!(parse(args.clone()).limits().is_ok());
        for flag in [
            "--confirm-product",
            "--confirm-owner-sha256",
            "--confirm-runtime-db-sha256",
            "--confirm-plan-sha256",
            "--duration-seconds",
            "--drain-seconds",
            "--max-orders",
            "--max-market-events",
            "--market-source",
            "--drain-policy",
        ] {
            let mut missing = args.clone();
            let index = missing.iter().position(|a| a == flag).unwrap();
            missing.drain(index..index + 2);
            assert!(Cli::try_parse_from(missing).is_err(), "missing {flag}");
        }
    }

    #[test]
    fn mainnet_requires_explicit_confirm_real_funds_and_daily_loss_limit() {
        let mut args = arguments();
        change(&mut args, "--confirm-product", "binance-usdm-mainnet");
        assert!(parse(args.clone()).limits().is_err());
        args.push("--confirm-real-funds".into());
        assert!(parse(args.clone()).limits().is_err());
        args.extend(["--max-daily-loss-usdt".into(), "0".into()]);
        assert!(parse(args.clone()).limits().is_err());
        change(&mut args, "--max-daily-loss-usdt", "50");
        let limits = parse(args).limits().unwrap();
        assert_eq!(
            limits.max_daily_loss_usdt(),
            Some(rust_decimal::Decimal::from(50))
        );
    }

    #[test]
    fn refuses_wrong_product_digests_or_out_of_range_execution() {
        for (flag, value) in [
            ("--confirm-product", "binance-spot-testnet"),
            ("--confirm-owner-sha256", "abc"),
            ("--confirm-runtime-db-sha256", &"A".repeat(64)),
            ("--confirm-plan-sha256", &"G".repeat(64)),
            ("--duration-seconds", "3601"),
            ("--drain-seconds", "121"),
            ("--max-orders", "0"),
            ("--max-market-events", "100001"),
        ] {
            let mut args = arguments();
            change(&mut args, flag, value);
            assert!(parse(args).limits().is_err(), "invalid {flag}");
        }
        for (flag, value) in [
            ("--market-source", "mainnet"),
            ("--market-source", "spot"),
            ("--drain-policy", "flatten"),
        ] {
            let mut args = arguments();
            change(&mut args, flag, value);
            assert!(Cli::try_parse_from(args).is_err());
        }
    }

    #[test]
    fn relay_is_explicit_no_port_for_direct_or_fallback() {
        let mut args = arguments();
        assert!(matches!(
            FeedChoice::read(&parse(args.clone())),
            Ok(FeedChoice::Direct)
        ));
        args.extend(["--relay-port".into(), "1234".into()]);
        assert!(parse(args.clone()).limits().is_err());
        change(&mut args, "--market-source", "loopback-relay");
        assert!(parse(args.clone()).limits().is_ok());
        change(&mut args, "--relay-port", "0");
        assert!(parse(args).limits().is_err());
        let mut args = arguments();
        change(&mut args, "--market-source", "loopback-relay");
        assert!(parse(args).limits().is_err());
    }

    fn report(reason: DemoStopReason, drain: DemoDrainResult, armed: bool) -> DemoRunReport {
        DemoRunReport {
            reason,
            drain,
            cancellation: DemoCancelResult::NotAttempted,
            counts: DemoRunCounts::default(),
            last_snapshot: DemoOperatorSnapshot {
                state: DemoOperatorState::Draining,
                pending_order: None,
                verified_exchange_id: None,
                cancel_attempted: false,
                position_quantity: Decimal::ZERO,
                durable_unresolved: armed,
            },
            callback_error: None,
        }
    }
    fn identity() -> Identity {
        Identity {
            product: PRODUCT,
            schema: "demo_schema".into(),
            owner_sha256: "a".repeat(64),
            runtime_db_sha256: "b".repeat(64),
            strategy_sha256: "c".repeat(64),
            plan_sha256: "d".repeat(64),
            market_source: "direct",
            contract: ExecutionContract::from_args(&parse(arguments())),
        }
    }

    #[test]
    fn runtime_preflight_receipt_is_not_an_execution_or_recovery_authorization() {
        let identity = identity();
        for epoch in [0, 1, i64::MAX - 1] {
            let receipt = runtime_preflight_report(&identity, epoch);
            assert_eq!(receipt["runtime_preflight_version"], REPORT_VERSION);
            assert_eq!(receipt["identity"], identity.json());
            assert_eq!(receipt["observed_idle_epoch"], epoch);
            assert_eq!(receipt["runtime_claim_prerequisites_observed"], true);
            assert_eq!(receipt["read_only_database_inspection"], true);
            for field in [
                "ownership_reserved",
                "strategy_execution_enabled",
                "exchange_state_verified",
                "authenticated_demo_qualification_claimed",
                "ownership_release_authorized",
                "automatic_restart_allowed",
            ] {
                assert_eq!(receipt[field], false, "{field}");
            }
            for field in [
                "session_id",
                "ownership_claimed",
                "stop_reason",
                "counts",
                "exit_code",
                "last_local_snapshot",
                "read_only_lease_released",
            ] {
                assert!(receipt.get(field).is_none(), "{field}");
            }
            assert_eq!(receipt.as_object().unwrap().len(), 11);
        }
    }

    #[test]
    fn normal_armed_flat_run_is_not_clean_restart_success() {
        let report = report(
            DemoStopReason::OrderLimit,
            DemoDrainResult::ArmedRetained,
            true,
        );
        assert_eq!(exit_status(&report), RECOVERY_REQUIRED);
        let json = report_json(&identity(), &report);
        assert_eq!(json["read_only_lease_released"], false);
        assert_eq!(json["operator_recovery_required"], true);
        assert_eq!(json["automatic_restart_allowed"], false);
        assert_eq!(json["authenticated_demo_qualification_claimed"], false);
        assert_eq!(json["last_local_snapshot"]["position_quantity"], "0");
        assert_eq!(json["exit_code"], RECOVERY_REQUIRED);
    }
    #[test]
    fn only_positive_unarmed_release_is_success_and_callback_failure_is_not_hidden() {
        let mut report = report(
            DemoStopReason::Requested,
            DemoDrainResult::ReadOnlyReleased,
            false,
        );
        assert_eq!(exit_status(&report), 0);
        assert_eq!(
            report_json(&identity(), &report)["operator_recovery_required"],
            false
        );
        report.callback_error = Some(DemoStopReason::CallbackDeadline);
        assert_eq!(exit_status(&report), 1);
        report.callback_error = None;
        report.last_snapshot.durable_unresolved = true;
        assert_eq!(exit_status(&report), 1);
        assert_eq!(
            report_json(&identity(), &report)["operator_recovery_required"],
            true
        );
    }
    #[test]
    fn failures_and_uncertain_drain_have_nonzero_exit_and_no_recovery_claim() {
        let mut report = report(
            DemoStopReason::Dispatch(DemoDispatchError::Durable),
            DemoDrainResult::Unresolved,
            true,
        );
        report.cancellation = DemoCancelResult::Uncertain;
        report.counts.terminal_receipts = 1;
        let json = report_json(&identity(), &report);
        assert_eq!(json["stop_reason"], "dispatch_failure");
        assert_eq!(json["drain"], "unresolved");
        assert_eq!(json["cancellation"], "uncertain");
        assert_eq!(json["counts"]["terminal_receipts"], 1);
        assert_eq!(json["counts"]["terminal_notifications"], 0);
        assert_eq!(json["operator_recovery_required"], true);
        assert_eq!(json["exit_code"], 1);
    }
    #[test]
    fn startup_report_is_exhaustive_and_distinguishes_unknown_ownership() {
        let cases = [
            (
                StartupOutcome::RequestedBeforeClaim,
                "requested_before_claim",
                None,
                Some(false),
                false,
                0,
            ),
            (
                StartupOutcome::ClaimRefused("claim outcome unknown".into()),
                "ownership_claim_refused",
                Some("claim outcome unknown"),
                None,
                false,
                1,
            ),
            (
                StartupOutcome::RequestedAfterClaim { released: true },
                "requested_after_claim",
                None,
                Some(true),
                true,
                0,
            ),
            (
                StartupOutcome::RequestedAfterClaim { released: false },
                "requested_after_claim",
                None,
                Some(true),
                false,
                1,
            ),
            (
                StartupOutcome::SessionRefused("session refused".into()),
                "session_startup_refused",
                Some("session refused"),
                Some(true),
                false,
                1,
            ),
            (
                StartupOutcome::RequestedAfterStartup { released: true },
                "requested_after_startup",
                None,
                Some(true),
                true,
                0,
            ),
            (
                StartupOutcome::RequestedAfterStartup { released: false },
                "requested_after_startup",
                None,
                Some(true),
                false,
                1,
            ),
            (
                StartupOutcome::MarketRefused {
                    detail: "feed refused".into(),
                    released: false,
                },
                "market_startup_failed",
                Some("feed refused"),
                Some(true),
                false,
                1,
            ),
            (
                StartupOutcome::MarketRefused {
                    detail: "feed refused".into(),
                    released: true,
                },
                "market_startup_failed",
                Some("feed refused"),
                Some(true),
                true,
                1,
            ),
            (
                StartupOutcome::ExecutionRefused("runner refused".into()),
                "execution_startup_refused",
                Some("runner refused"),
                Some(true),
                false,
                1,
            ),
        ];
        for (outcome, reason, detail, claimed, released, expected_code) in cases {
            let (value, code) = startup_report(&identity(), &outcome);
            assert_eq!(code, expected_code, "{outcome:?}");
            assert_eq!(value["stop_reason"], reason);
            assert_eq!(value["stop_detail"], json!(detail));
            assert_eq!(value["ownership_claimed"], json!(claimed));
            assert_eq!(value["read_only_lease_released"], released);
            assert_eq!(
                value["operator_recovery_required"],
                claimed != Some(false) && !released
            );
            assert_eq!(value["strategy_execution_enabled"], false);
            assert_eq!(value["automatic_restart_allowed"], false);
            assert_eq!(value["authenticated_demo_qualification_claimed"], false);
            assert_eq!(value["report_version"], REPORT_VERSION);
            assert_eq!(value["identity"], identity().json());
            assert!(value.get("counts").is_none());
            assert!(value.get("last_local_snapshot").is_none());
        }
    }

    #[tokio::test]
    async fn execution_confirmation_pins_actual_plan_owner_and_runtime_database() {
        use sha2::{Digest, Sha256};
        let d = tempfile::tempdir().unwrap();
        let source = "function on_market_event(event, ctx) { return []; }";
        std::fs::write(d.path().join("safe.drift"), source).unwrap();
        let config = d.path().join("plan.json");
        let raw = json!({
            "product":PRODUCT,"strategy_path":"safe.drift",
            "source_sha256":format!("{:x}", Sha256::digest(source.as_bytes())),
            "parameters":{},"symbol":"BTCUSDT","leverage":2,"margin_mode":"isolated",
            "minimum_available_usdt":"100","max_order_notional_usdt":"50","max_position_notional_usdt":"100",
            "fee_reserve_rate":"0.01","credential_sha256":"a".repeat(64),
            "migration_database_sha256":"b".repeat(64),"runtime_database_sha256":"c".repeat(64)
        });
        std::fs::write(&config, serde_json::to_vec(&raw).unwrap()).unwrap();
        let selected = plan(&config).await.unwrap();
        let mut args = parse(arguments());
        assert!(args.selected.verify(&selected).is_err());
        args.selected.confirm_owner_sha256 = selected.summary.owner_sha256.clone();
        assert!(args.selected.verify(&selected).is_err());
        args.selected.confirm_runtime_db_sha256 = selected.summary.runtime_database_sha256.clone();
        assert!(args.selected.verify(&selected).is_err());
        args.selected.confirm_plan_sha256 = plan_digest(&selected).unwrap();
        let digest = args.selected.verify(&selected).unwrap();
        let report_identity = Identity::from_plan(&selected, &args, digest);
        let value = serde_json::to_value(&selected.summary).unwrap();
        let output = report_text(&value).unwrap();
        assert!(output.ends_with('\n'));
        assert_eq!(
            report_identity.plan_sha256,
            format!("{:x}", Sha256::digest(output.as_bytes()))
        );
        let identity_json = report_identity.json();
        assert_eq!(identity_json["execution_contract"]["duration_seconds"], 60);
        assert_eq!(identity_json["execution_contract"]["max_orders"], 2);
        assert_eq!(
            identity_json["execution_contract"]["drain_policy"],
            "observe-only"
        );
        assert!(identity_json["execution_contract"]["relay_port"].is_null());
        assert_eq!(identity_json["market_source"], "direct");
        // A changed source-pinned risk configuration with the same
        // credential/schema/runtime identity must require new confirmation.
        let mut changed = raw;
        changed["max_order_notional_usdt"] = json!("51");
        std::fs::write(&config, serde_json::to_vec(&changed).unwrap()).unwrap();
        let changed = plan(&config).await.unwrap();
        assert_eq!(selected.summary.schema, changed.summary.schema);
        assert!(args.selected.verify(&changed).is_err());
        assert_ne!(report_identity.plan_sha256, plan_digest(&changed).unwrap());
    }
}
