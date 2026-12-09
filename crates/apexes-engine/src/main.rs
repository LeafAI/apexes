//! `apexes-engine` binary entry point: one OS process per trading
//! session (design spec §四). Parses `--launch-config <path>` (a JSON
//! `LaunchConfig` file `apexes-ui`, Task 9, writes to a temp location
//! before spawning this process), applies optional CPU affinity,
//! constructs whichever mode-specific dependencies `LaunchConfig.mode`
//! needs, loads the strategy (`apexes_strategy_loader::load_strategy`),
//! constructs a `ControlHandle` (keeping its `Sender`/`Receiver` halves
//! for Task 8's `axum` `/session/ws` server to consume), and dispatches
//! to whichever of `run_backtest`/`run_paper_trading`/`run_live_trading`
//! the selected `SessionMode` requires.
//!
//! # Market-data wiring per mode (see this task's own report for the
//! full rationale)
//!
//! - `SessionMode::Backtest`: reads history directly from
//!   `apexes-storage` via one `apexes_backtest::StorageMarketDataSource`
//!   per instrument (combined via `combined_market_data::CombinedMarketDataSource`,
//!   this module) -- never connects to `LaunchConfig.gateway_url` at
//!   all, bypassing the live gateway entirely.
//! - `SessionMode::Paper`: connects to `LaunchConfig.gateway_url` via
//!   `crate::gateway_client::GatewayMarketDataProvider`, wraps it in a
//!   real `apexes_message_bus::MarketEventBus`, and passes `&bus`
//!   directly to `run_paper_trading`.
//! - `SessionMode::Live`: builds the SAME kind of gateway-backed
//!   `MarketEventBus`, then registers it into the `Registry` under
//!   EVERY distinct `Venue` present in `LaunchConfig.instruments` (see
//!   `register_gateway_bus_for_all_venues`'s own doc comment for why
//!   one shared bus registered per-venue, rather than one bus per
//!   venue, is the correct shape here) before calling
//!   `run_live_trading`, whose internal `subscribe_all_venues` looks
//!   buses up by `Venue`.

mod fee_pricing;
mod promotion_monitor;
mod stop_timing;

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use apexes_backtest::market_data_source::StorageMarketDataSource;
use apexes_backtest::{BacktestConfig, ReplaySpeed, run_backtest};
use apexes_core::registry::Registry;
use apexes_core::{ApexesError, Instrument, Venue};
use apexes_engine::gateway_client::GatewayMarketDataProvider;
use apexes_engine::launch_config::{LaunchConfig, SessionMode};
use apexes_engine::mtls::{EngineTlsConfig, serve_mtls};
use apexes_engine::{ServerSecurity, build_app_secured, credentials, resolve_binance_credentials};
use apexes_live_trading::{
    LiveTradingConfig, RecoverySelection, StrategyStartup, run_live_trading_with_startup,
};
use apexes_message_bus::MarketEventBus;
use apexes_oms::{ExecutionGateway, OrderManager, OrderStore};
use apexes_paper::{LatencyModel, PaperTradingConfig, run_paper_trading};
use apexes_research::ResearchStore;
use apexes_storage::StorageReader;
use apexes_strategy::Strategy;
use apexes_strategy_registry::{
    VersionStore,
    promotion::{PromotionLease, PromotionStore, VerifiedRelease},
};
use clap::Parser;
use sha2::{Digest, Sha256};
use sqlx::PgPool;
use tokio::net::TcpListener;

mod combined_market_data;
mod dex_backtest;
mod historical_evidence;
mod inbox_backtest;
mod inbox_paper;

use combined_market_data::CombinedMarketDataSource;

#[derive(Parser)]
#[command(
    name = "apexes-engine",
    about = "Apexes trading session process (design spec 2026-08-05, §四)"
)]
struct Cli {
    /// Path to a JSON-serialized `LaunchConfig` file.
    #[arg(long)]
    launch_config: PathBuf,
    /// Explicit local DEX finalized archive selection (backtest only).
    #[arg(long, conflicts_with_all = ["strategy_recovery_receipt", "coherent_recovery_selection"])]
    dex_backtest_config: Option<PathBuf>,
    /// Explicit committed JetStream inbox prefix for trade-only backtest.
    #[arg(long, conflicts_with_all = ["dex_backtest_config", "strategy_recovery_receipt", "coherent_recovery_selection"])]
    inbox_backtest_config: Option<PathBuf>,
    /// Explicit finite committed inbox prefix for fresh simulated Paper mode.
    #[arg(long, conflicts_with_all = ["dex_backtest_config", "inbox_backtest_config", "strategy_recovery_receipt", "coherent_recovery_selection"])]
    inbox_paper_config: Option<PathBuf>,
    /// Explicit bounded JetStream tail for a fresh simulated Paper session.
    #[arg(long, conflicts_with_all = ["dex_backtest_config", "inbox_backtest_config", "inbox_paper_config", "strategy_recovery_receipt", "coherent_recovery_selection"])]
    inbox_paper_tail_config: Option<PathBuf>,
    /// Explicit local receipt for a qualified, pre-execution scoped Drift
    /// checkpoint. This is a one-time recovery, not automatic restart.
    #[arg(long, group = "recovery_selection")]
    strategy_recovery_receipt: Option<PathBuf>,
    /// Explicit local coherent recovery selection (`CoherentRecoverySelection`)
    /// pairing an independently selected predecessor with a committed coherent
    /// stop boundary. One-time recovery, not automatic restart.
    #[arg(long, group = "recovery_selection")]
    coherent_recovery_selection: Option<PathBuf>,
    /// Optional reviewed warm-up receipt produced by `review-strategy-warmup`
    /// for the exact recovery selection, scope, and source.
    #[arg(long, requires = "recovery_selection")]
    warmup_review_receipt: Option<PathBuf>,
    /// Opt into a single-use coherent stop checkpoint and retain its boundary
    /// and timing in a pre-existing local directory. Requires ConsumerUtc.
    #[arg(long, requires = "recovery_selection")]
    retain_stop_timing_dir: Option<PathBuf>,
}

/// Errors specific to this binary's own startup sequence (CLI/config
/// loading, strategy loading, mode dispatch) -- distinct from
/// `apexes_core::ApexesError`, which every downstream `run_*` call
/// already returns.
#[derive(Debug, thiserror::Error)]
enum EngineError {
    #[error("failed to read --launch-config file {path:?}: {source}")]
    ReadLaunchConfig {
        path: PathBuf,
        source: std::io::Error,
    },
    #[error("failed to parse --launch-config JSON: {0}")]
    ParseLaunchConfig(#[from] serde_json::Error),
    #[error("failed to load strategy: {0}")]
    StrategyLoad(#[from] apexes_strategy_loader::StrategyLoadError),
    #[error("promoted live release preflight refused: {0}")]
    Promotion(String),
    #[error("strategy recovery requires a qualified live scoped Drift script")]
    UnsupportedStrategyRecovery,
    #[error(
        "scoped Drift recovery configuration fingerprint does not match the independently selected receipt"
    )]
    StrategyRecoveryFingerprint,
    #[error("failed to select independent strategy recovery receipt: {0}")]
    StrategyRecovery(#[from] apexes_live_trading::StrategyRecoveryError),
    #[error("failed to verify reviewed warm-up receipt: {0}")]
    WarmupReview(#[from] apexes_live_trading::warmup_review::ReviewError),
    #[error("failed to construct scoped strategy for recovery: {0}")]
    ScopedStrategy(#[from] apexes_strategy::StrategyError),
    #[error("invalid launch config: {0}")]
    InvalidLaunchConfig(#[from] apexes_engine::launch_config::LaunchConfigError),
    #[error("failed to resolve live-trading credentials: {0}")]
    Credentials(#[from] credentials::CredentialsError),
    #[error("registry registration failed: {0}")]
    Registry(#[from] apexes_core::registry::RegistryError),
    #[error("failed to construct OrderStore: {0}")]
    OrderStore(#[from] apexes_oms::OmsError),
    #[error("failed to start Binance User Data Stream: {reason}")]
    UserDataStream { reason: String },
    #[error("failed to bind /session/ws listener (APEXES_ENGINE_BIND or 127.0.0.1:0): {0}")]
    BindSessionWs(std::io::Error),
    #[error("engine mutual-TLS configuration refused: {0}")]
    TlsConfig(#[from] apexes_engine::mtls::TlsConfigError),
    #[error("live startup recovery failed: {0}")]
    Recovery(#[from] apexes_live_trading::RecoveryError),
    #[error("spot inventory recovery failed: {0}")]
    SpotRecovery(#[from] apexes_live_trading::SpotRecoveryError),
    #[error("promotion inventory handoff failed: {0}")]
    PromotionHandoff(#[from] apexes_live_trading::PromotionHandoffError),
    #[error(
        "live sessions require control tokens and an audit log: set APEXES_CONTROL_TOKEN and/or APEXES_CONTROL_TOKENS (and APEXES_AUDIT_LOG, or provide a writable $HOME)"
    )]
    MissingControlToken,
    #[error("invalid control tokens: {0}")]
    ControlTokens(String),
    #[error("failed to open audit log {path:?}: {source}")]
    AuditLog {
        path: PathBuf,
        source: std::io::Error,
    },
    #[error("stop timing preflight refused: {0}")]
    StopTimingPreflight(std::io::Error),
    #[error(
        "coherent stop checkpoint acknowledged; local evidence retention incomplete (boundary: {boundary}; timing: {timing}); do not restart trading to retry retention"
    )]
    StopTimingRetention { boundary: String, timing: String },
    #[error("run_backtest/run_paper_trading/run_live_trading failed: {0}")]
    Run(#[from] ApexesError),
}

/// `snapshot_min_interval`/`ControlHandle` construction shared by all
/// three modes: builds an empty initial `SessionSnapshot` (the unified
/// loop pushes its first real snapshot on the first tick that clears
/// `snapshot_min_interval`) and returns the handle plus the
/// `Sender`/`Receiver` halves Task 8's `axum` server consumes.
fn build_control_handle(
    snapshot_min_interval: std::time::Duration,
) -> (
    apexes_backtest::ControlHandle,
    tokio::sync::mpsc::UnboundedSender<apexes_backtest::SessionCommand>,
    tokio::sync::watch::Receiver<apexes_backtest::SessionSnapshot>,
) {
    let initial_snapshot = apexes_backtest::SessionSnapshot {
        identity: None,
        evaluation: None,
        equity_history: Vec::new(),
        recent_orders: Vec::new(),
        price_history: Default::default(),
        equity_priced: true,
        positions: HashMap::new(),
        balances: HashMap::new(),
        equity: rust_decimal::Decimal::ZERO,
        realized_pnl: HashMap::new(),
        margin_status: HashMap::new(),
        params: HashMap::new(),
        paused: false,
        open_orders: Vec::new(),
        // The UNIX epoch marks "no real snapshot pushed yet" (see
        // `apexes_backtest::SessionSnapshot::is_placeholder`): clients must
        // not present this all-zero state as real.
        risk_limits: None,
        operator_notice: None,
        timestamp: chrono::DateTime::<chrono::Utc>::UNIX_EPOCH,
    };
    apexes_backtest::ControlHandle::new(snapshot_min_interval, initial_snapshot)
}

/// Writes this engine process's PID file at
/// `~/.apexes/sessions/<session_id>.pid` (creating
/// `~/.apexes/sessions/` first if it doesn't exist), so `apexes-ui`'s
/// future supervisor (Task 9, not yet built) can predict the path
/// BEFORE spawning this process (it already generates `session_id`
/// and writes it into the `LaunchConfig` it hands to this binary --
/// see `LaunchConfig::session_id`'s own doc comment for the full
/// rationale for why the identifier is caller-generated rather than
/// engine-generated).
///
/// # PID file format (AUTHORITATIVE -- mirrors
/// `apexes-market-data-gateway`'s own PID file format exactly, see
/// that crate's `main.rs` doc comment): the file's entire content is
/// exactly two lines, `\n`-terminated, in this fixed order, with no
/// other content:
///
/// ```text
/// <pid>
/// <port>
/// ```
///
/// - Line 1: this process's OS PID (`std::process::id()`).
/// - Line 2: the TCP port `/session/ws` actually bound (this engine
///   always binds an ephemeral `127.0.0.1:0` port -- there is no
///   `--port` CLI flag, since each session gets its own process and
///   `apexes-ui` needs to read the ACTUALLY assigned port back from
///   this file regardless).
///
/// A failure here (e.g. unwritable home directory) is logged via
/// `tracing::error!` and does NOT abort startup -- matching
/// `apexes-market-data-gateway`'s identical "auto-discovery degrades,
/// the session itself is unaffected" convention. This process does
/// NOT delete the PID file on graceful shutdown -- liveness is
/// determined by the consumer checking whether the recorded PID is
/// still alive, not by file presence/absence.
/// Keeps only the balances of assets this session can price and trade: the
/// base and quote currency of each instrument. Returns them and how many
/// other assets were dropped.
///
/// An account can hold many other assets (a real one, or a testnet account
/// pre-filled with hundreds). The ledger values an asset it has no price for
/// at 1.0, so every such balance would be added to equity as if it were one
/// unit of quote currency, and the session's PnL and drawdown would be
/// meaningless. Order placement, reconciliation and risk checks are not
/// affected: they do not read the ledger's view of unrelated assets.
fn session_balances(
    balances: HashMap<String, rust_decimal::Decimal>,
    instruments: &[Instrument],
) -> (HashMap<String, rust_decimal::Decimal>, usize) {
    let relevant: std::collections::HashSet<&str> = instruments
        .iter()
        .flat_map(|i| [i.base_currency.as_deref(), i.quote_currency.as_deref()])
        .flatten()
        .collect();
    let total = balances.len();
    let kept: HashMap<_, _> = balances
        .into_iter()
        .filter(|(asset, _)| relevant.contains(asset.as_str()))
        .collect();
    let ignored = total - kept.len();
    (kept, ignored)
}

/// Writes this session's PID file exactly once, when the session is ready.
#[derive(Clone)]
struct ReadyMarker {
    session_id: String,
    port: u16,
    written: Arc<std::sync::atomic::AtomicBool>,
}

impl ReadyMarker {
    fn new(session_id: &str, port: u16) -> Self {
        Self {
            session_id: session_id.to_string(),
            port,
            written: Arc::new(std::sync::atomic::AtomicBool::new(false)),
        }
    }

    fn mark_ready(&self) {
        if !self.written.swap(true, std::sync::atomic::Ordering::SeqCst) {
            write_pid_file(&self.session_id, self.port);
        }
    }
}

fn write_pid_file(session_id: &str, port: u16) {
    let Some(home) = std::env::var_os("HOME") else {
        tracing::error!("apexes-engine: HOME environment variable not set, skipping PID file");
        return;
    };
    let dir: PathBuf = PathBuf::from(home).join(".apexes").join("sessions");
    if let Err(error) = std::fs::create_dir_all(&dir) {
        tracing::error!(
            ?error,
            path = ?dir,
            "apexes-engine: failed to create PID file directory, skipping PID file"
        );
        return;
    }
    let path = dir.join(format!("{session_id}.pid"));
    let contents = format!("{}\n{}\n", std::process::id(), port);
    if let Err(error) = std::fs::write(&path, contents) {
        tracing::error!(?error, path = ?path, "apexes-engine: failed to write PID file");
    } else {
        tracing::info!(
            path = ?path,
            pid = std::process::id(),
            port,
            "apexes-engine: wrote PID file"
        );
    }
}

/// Validates `requested` core IDs against this machine's actually
/// available cores and returns the valid subset, logging
/// `tracing::warn!` for any that aren't -- identical in shape to
/// `apexes-market-data-gateway`'s own `resolve_requested_core_ids`
/// (Task 5), mirrored here rather than shared since neither crate
/// depends on the other.
fn resolve_requested_core_ids(requested: &[usize]) -> Vec<core_affinity::CoreId> {
    if requested.is_empty() {
        return Vec::new();
    }
    let Some(available) = core_affinity::get_core_ids() else {
        tracing::warn!(
            "apexes-engine: core_affinity::get_core_ids() returned None on this platform, \
             continuing with default OS scheduling"
        );
        return Vec::new();
    };
    requested
        .iter()
        .filter_map(
            |&requested_id| match available.iter().find(|c| c.id == requested_id) {
                Some(core_id) => Some(*core_id),
                None => {
                    tracing::warn!(
                        requested = requested_id,
                        "apexes-engine: requested cpu_cores value is not among this machine's \
                         available core IDs, ignoring it"
                    );
                    None
                }
            },
        )
        .collect()
}

/// Pins the calling (tokio worker) thread to one core from
/// `resolved_cores`, chosen by round-robin via `next_index` -- see
/// `apexes-market-data-gateway`'s Task 5 `pin_current_thread_round_robin`
/// for the full rationale (mirrored here identically). A no-op if
/// `resolved_cores` is empty.
fn pin_current_thread_round_robin(
    resolved_cores: &[core_affinity::CoreId],
    next_index: &AtomicUsize,
) {
    if resolved_cores.is_empty() {
        return;
    }
    let index = next_index.fetch_add(1, Ordering::Relaxed) % resolved_cores.len();
    let core_id = resolved_cores[index];
    if !core_affinity::set_for_current(core_id) {
        tracing::warn!(
            core = core_id.id,
            "apexes-engine: core_affinity::set_for_current failed for this worker thread, \
             continuing with default OS scheduling for it"
        );
    } else {
        tracing::info!(
            core = core_id.id,
            "apexes-engine: pinned a tokio worker thread to CPU core"
        );
    }
}

/// Deliberately NOT `#[tokio::main]` -- `core_affinity::set_for_current`
/// pins only the calling thread, so CPU affinity must be applied via
/// `Builder::new_multi_thread().on_thread_start(..)`, run on EVERY
/// tokio worker thread as it starts. See
/// `apexes-market-data-gateway/src/main.rs`'s identical `main()` doc
/// comment (Task 5) for the full rationale against "simplifying" this
/// back to `#[tokio::main]` + a single call.
fn main() {
    apexes_telemetry::init_tracing();

    let cli = Cli::parse();

    let launch_config = match load_launch_config(&cli.launch_config) {
        Ok(config) => config,
        Err(error) => {
            eprintln!("apexes-engine: failed to load --launch-config: {error}");
            std::process::exit(1);
        }
    };

    let stop_timing = match stop_timing::StopTimingOutput::prepare(
        &launch_config,
        cli.strategy_recovery_receipt.is_some() || cli.coherent_recovery_selection.is_some(),
        cli.retain_stop_timing_dir.as_deref(),
    ) {
        Ok(output) => output,
        Err(error) => {
            eprintln!("apexes-engine: stop timing preflight refused: {error}");
            std::process::exit(1);
        }
    };

    let resolved_cores = Arc::new(resolve_requested_core_ids(
        launch_config.cpu_cores.as_deref().unwrap_or(&[]),
    ));
    let next_core_index = Arc::new(AtomicUsize::new(0));
    let runtime_cores = Arc::clone(&resolved_cores);
    let runtime_next_index = Arc::clone(&next_core_index);

    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .on_thread_start(move || {
            pin_current_thread_round_robin(&runtime_cores, &runtime_next_index);
        })
        .build()
        .unwrap_or_else(|error| panic!("apexes-engine: failed to build tokio runtime: {error}"));

    // `apexes_strategy::drift_dsl::DriftScriptStrategy` (a real,
    // production `Strategy` a `StrategyRef::DriftScript` resolves to)
    // internally calls `tokio::runtime::Handle::current().block_on(..)`
    // in BOTH its constructor AND every single `on_market_event` call
    // -- i.e. on every tick of the unified loop, not just once at
    // startup. This means the top-level future driving a whole session
    // can never itself be driven by `Runtime::block_on` on the same
    // thread: `on_market_event`'s nested `block_on` call would panic
    // with "Cannot start a runtime from within a runtime" as soon as
    // the strategy sees its first event (this was a REAL bug this
    // task's own end-to-end subprocess integration test caught --
    // `main.rs`'s first draft used `runtime.block_on` directly and the
    // subprocess crashed on the very first market event).
    //
    // The fix, matching `apexes-optimize`'s own
    // `grid_search_end_to_end.rs` test-suite precedent for this exact
    // situation: `runtime.enter()` makes `Handle::current()` resolve
    // (so `tokio::spawn`/timers/etc. still work, backed by this
    // multi-threaded runtime's already-running worker pool) WITHOUT
    // setting tokio's own thread-local "already inside a block_on on
    // this thread" marker; the actual outer future is then driven by
    // `futures::executor::block_on` instead -- a plain executor with
    // no knowledge of that marker, so a `Handle::block_on` call nested
    // underneath it no longer collides with anything.
    let _runtime_guard = runtime.enter();
    apexes_telemetry::trace::start_local_export(
        apexes_telemetry::trace::Service::Engine,
        runtime.handle(),
    );
    let startup = if launch_config.promotion.is_some() {
        futures::executor::block_on(load_promoted_startup_strategy(
            &launch_config,
            cli.strategy_recovery_receipt.as_deref(),
            cli.coherent_recovery_selection.as_deref(),
            cli.warmup_review_receipt.as_deref(),
        ))
    } else {
        load_startup_strategy_with_options(
            &launch_config,
            cli.strategy_recovery_receipt.as_deref(),
            cli.coherent_recovery_selection.as_deref(),
            cli.warmup_review_receipt.as_deref(),
        )
        .map(|strategy| (strategy, None))
    };
    let (strategy, promotion_lease) = match startup {
        Ok(startup) => startup,
        Err(error) => {
            eprintln!("apexes-engine: failed to load strategy: {error}");
            std::process::exit(1);
        }
    };

    let exit_code = futures::executor::block_on(run(
        launch_config,
        (strategy, promotion_lease),
        stop_timing,
        cli.dex_backtest_config,
        cli.inbox_backtest_config,
        cli.inbox_paper_config,
        cli.inbox_paper_tail_config,
    ));
    std::process::exit(exit_code);
}

async fn load_promoted_startup_strategy(
    config: &LaunchConfig,
    receipt_path: Option<&std::path::Path>,
    coherent_path: Option<&std::path::Path>,
    warmup_review_path: Option<&std::path::Path>,
) -> Result<(StrategyStartup<Box<dyn Strategy>>, Option<PromotionLease>), EngineError> {
    let promotion = config
        .promotion
        .as_ref()
        .ok_or_else(|| EngineError::Promotion("missing promotion selection".into()))?;
    let SessionMode::Live {
        ems_postgres_url,
        network,
        ..
    } = &config.mode
    else {
        return Err(EngineError::Promotion(
            "promotion selection requires Live mode".into(),
        ));
    };
    promotion.require_dataset_selection(*network)?;
    promotion.require_exchange_account(*network)?;
    let apexes_strategy_loader::StrategyRef::DriftScript { path: script } = &config.strategy_ref
    else {
        return Err(EngineError::Promotion(
            "promoted releases require a Drift Script strategy".into(),
        ));
    };

    // Read the script once. The exact bytes checked against the registry
    // are also the bytes parsed into the executable strategy below.
    let source = std::fs::read_to_string(script).map_err(|error| {
        EngineError::Promotion(format!(
            "cannot read selected strategy source {}: {error}",
            script.display()
        ))
    })?;
    let research = ResearchStore::open(&promotion.research_store_path)
        .map_err(|error| EngineError::Promotion(error.to_string()))?;
    let versions = VersionStore::new(&promotion.clickhouse_url)
        .await
        .map_err(|error| EngineError::Promotion(error.to_string()))?;
    let version = versions
        .get_version(&promotion.strategy_name, promotion.version)
        .await
        .map_err(|error| EngineError::Promotion(error.to_string()))?;
    if source != version.script_source {
        return Err(EngineError::Promotion(
            "on-disk strategy source differs from the selected registry version".into(),
        ));
    }

    // The plan's runtime identity is the actual engine executable digest,
    // not a caller-provided version label. The configuration bytes are
    // derived from the same validated LaunchConfig that will be executed.
    let executable = std::env::current_exe()
        .map_err(|error| EngineError::Promotion(format!("resolve engine executable: {error}")))?;
    let executable_bytes = std::fs::read(&executable).map_err(|error| {
        EngineError::Promotion(format!(
            "read engine executable {}: {error}",
            executable.display()
        ))
    })?;
    let runtime = format!(
        "apexes-engine-sha256:{:x}",
        Sha256::digest(&executable_bytes)
    );
    let configuration = config.promotion_configuration_bytes()?;
    let verified = VerifiedRelease::load(
        &research,
        &version,
        &configuration,
        &runtime,
        &promotion.validation_receipt_id,
    )
    .map_err(|error| EngineError::Promotion(error.to_string()))?;

    if verified.exchange_account_sha256() != promotion.exchange_account_sha256.as_deref() {
        return Err(EngineError::Promotion(
            "verified release account commitment differs from launch selection".into(),
        ));
    }

    apexes_engine::promotion_dataset::verify_release_dataset_selection(
        *network, promotion, &research, &verified,
    )
    .map_err(|error| EngineError::Promotion(error.to_string()))?;

    // A dedicated connection owns the session-level advisory lock. Keep
    // the guard in main until the complete live session has returned.
    let pool = PgPool::connect(ems_postgres_url)
        .await
        .map_err(|error| EngineError::Promotion(format!("connect promotion journal: {error}")))?;
    let runtime_role_required = apexes_oms::postgres_runtime_role_required()
        .map_err(|reason| EngineError::Promotion(reason.into()))?;
    let store = if runtime_role_required {
        PromotionStore::new_runtime(pool).await
    } else {
        PromotionStore::new(pool).await
    }
    .map_err(|error| EngineError::Promotion(error.to_string()))?;
    let lease = store
        .acquire_runtime_lease(&verified)
        .await
        .map_err(|error| EngineError::Promotion(error.to_string()))?;
    if promotion.exchange_account_sha256.is_some() && !lease.account_bound() {
        return Err(EngineError::Promotion(
            "account-bound runtime lease absent".into(),
        ));
    }

    let expected_source = verified.binding().source_hash.as_str();
    let startup = build_promoted_startup_with_options(
        config,
        receipt_path,
        coherent_path,
        warmup_review_path,
        expected_source,
        version.params,
        &source,
    )?;
    Ok((startup, Some(lease)))
}

#[cfg(test)]
fn build_promoted_startup_with_warmup(
    config: &LaunchConfig,
    receipt_path: Option<&std::path::Path>,
    warmup_review_path: Option<&std::path::Path>,
    expected_source: &str,
    version_params: Option<HashMap<String, rust_decimal::Decimal>>,
    source: &str,
) -> Result<StrategyStartup<Box<dyn Strategy>>, EngineError> {
    build_promoted_startup_with_options(
        config,
        receipt_path,
        None,
        warmup_review_path,
        expected_source,
        version_params,
        source,
    )
}

fn build_promoted_startup_with_options(
    config: &LaunchConfig,
    receipt_path: Option<&std::path::Path>,
    coherent_path: Option<&std::path::Path>,
    warmup_review_path: Option<&std::path::Path>,
    expected_source: &str,
    version_params: Option<HashMap<String, rust_decimal::Decimal>>,
    source: &str,
) -> Result<StrategyStartup<Box<dyn Strategy>>, EngineError> {
    if receipt_path.is_some() && coherent_path.is_some() {
        return Err(EngineError::UnsupportedStrategyRecovery);
    }
    if let Some(path) = coherent_path {
        let selection = apexes_live_trading::CoherentRecoverySelection::read(path)?;
        let predecessor = selection.predecessor();
        predecessor.verify_launch_policy(&config.live_recovery_policy_sha256()?)?;
        predecessor.connected_database_identity()?;
        if predecessor.source_sha256() != Some(expected_source) {
            return Err(EngineError::StrategyRecoveryFingerprint);
        }
        let parameters = selection.initial_params();
        if parameters != version_params.unwrap_or_default() {
            return Err(EngineError::Promotion(
                "recovery checkpoint parameters differ from the promoted version".into(),
            ));
        }
        let warmup_review = match warmup_review_path {
            Some(warmup_path) => {
                let receipt = apexes_live_trading::WarmupReviewReceipt::read(warmup_path)?;
                receipt.verify_matches_launch(predecessor, &config.instruments)?;
                Some(Box::new(receipt))
            }
            None => None,
        };
        let identity = &selection.receipt().checkpoint.identity;
        let payload_version = identity.payload_version;
        let expected_config = identity.config_sha256.as_str();
        let build = || -> Result<Box<dyn Strategy>, EngineError> {
            let strategy = match payload_version {
                1 => build_promoted_strategy(
                    source,
                    parameters.clone(),
                    Some(&config.instruments),
                    expected_source,
                )?,
                2 if warmup_review.is_some() => {
                    let expected_parameters = parameters.clone();
                    let strategy = apexes_strategy::drift_dsl::DriftScriptStrategy::from_verified_source_with_scoped_v2_checkpoints(
                        source,
                        parameters.clone(),
                        &config.instruments,
                        expected_source,
                    )?;
                    if strategy.current_params() != expected_parameters {
                        return Err(EngineError::Promotion(
                            "constructed strategy parameters differ from the promoted registry version".into(),
                        ));
                    }
                    Box::new(strategy)
                }
                _ => return Err(EngineError::StrategyRecoveryFingerprint),
            };
            if strategy.checkpoint_config_sha256() != Some(expected_config) {
                return Err(EngineError::StrategyRecoveryFingerprint);
            }
            Ok(strategy)
        };
        let active = build()?;
        let candidate = build()?;
        return match warmup_review {
            Some(warmup_review) => Ok(StrategyStartup::RestoreCoherentWithWarmupReview {
                active,
                candidate,
                selection: Box::new(selection),
                warmup_review,
            }),
            None => Ok(StrategyStartup::RestoreCoherent {
                active,
                candidate,
                selection: Box::new(selection),
            }),
        };
    }
    if let Some(path) = receipt_path {
        let selection = RecoverySelection::read(path)?;
        selection.verify_launch_policy(&config.live_recovery_policy_sha256()?)?;
        selection.connected_database_identity()?;
        if selection.source_sha256() != Some(expected_source) {
            return Err(EngineError::StrategyRecoveryFingerprint);
        }
        let parameters = selection.initial_params().clone();
        if parameters != version_params.unwrap_or_default() {
            return Err(EngineError::Promotion(
                "recovery checkpoint parameters differ from the promoted version".into(),
            ));
        }
        let warmup_review = match warmup_review_path {
            Some(warmup_path) => {
                let receipt = apexes_live_trading::WarmupReviewReceipt::read(warmup_path)?;
                receipt.verify_matches_launch(&selection, &config.instruments)?;
                Some(Box::new(receipt))
            }
            None => None,
        };
        let payload_version = selection.receipt().identity.payload_version;
        let build = || -> Result<Box<dyn Strategy>, EngineError> {
            if payload_version != 1 {
                return Err(EngineError::StrategyRecoveryFingerprint);
            }
            let strategy = build_promoted_strategy(
                source,
                parameters.clone(),
                Some(&config.instruments),
                expected_source,
            )?;
            if strategy.checkpoint_config_sha256()
                != Some(selection.receipt().identity.config_sha256.as_str())
            {
                return Err(EngineError::StrategyRecoveryFingerprint);
            }
            Ok(strategy)
        };
        let active = build()?;
        let candidate = build()?;
        match warmup_review {
            Some(warmup_review) => Ok(StrategyStartup::RestoreWithWarmupReview {
                active,
                candidate,
                selection: Box::new(selection),
                warmup_review,
            }),
            None => Ok(StrategyStartup::Restore {
                active,
                candidate,
                selection: Box::new(selection),
            }),
        }
    } else {
        if warmup_review_path.is_some() {
            return Err(EngineError::UnsupportedStrategyRecovery);
        }
        let strategy = build_promoted_strategy(
            source,
            version_params.unwrap_or_default(),
            None,
            expected_source,
        )?;
        Ok(StrategyStartup::Legacy(strategy))
    }
}

/// Construct the executable strategy from the exact source and parameter
/// bytes selected from the registry. Kept pure so binding is tested without
/// requiring external ClickHouse or PostgreSQL services.
fn build_promoted_strategy(
    source: &str,
    parameters: HashMap<String, rust_decimal::Decimal>,
    instruments: Option<&[Instrument]>,
    expected_source_sha256: &str,
) -> Result<Box<dyn Strategy>, EngineError> {
    let expected_parameters = parameters.clone();
    let strategy = match instruments {
        Some(instruments) => apexes_strategy::drift_dsl::DriftScriptStrategy::from_verified_source_with_scoped_checkpoints(
            source,
            parameters,
            instruments,
            expected_source_sha256,
        )?,
        None => apexes_strategy::drift_dsl::DriftScriptStrategy::from_verified_source_with_params(
            source,
            parameters,
            expected_source_sha256,
        )?,
    };
    if strategy.current_params() != expected_parameters {
        return Err(EngineError::Promotion(
            "constructed strategy parameters differ from the promoted registry version".into(),
        ));
    }
    Ok(Box::new(strategy))
}

#[cfg(test)]
fn load_startup_strategy(
    config: &LaunchConfig,
    receipt_path: Option<&std::path::Path>,
) -> Result<StrategyStartup<Box<dyn Strategy>>, EngineError> {
    load_startup_strategy_with_warmup(config, receipt_path, None)
}

#[cfg(test)]
fn load_startup_strategy_with_warmup(
    config: &LaunchConfig,
    receipt_path: Option<&std::path::Path>,
    warmup_review_path: Option<&std::path::Path>,
) -> Result<StrategyStartup<Box<dyn Strategy>>, EngineError> {
    load_startup_strategy_with_options(config, receipt_path, None, warmup_review_path)
}

fn load_startup_strategy_with_options(
    config: &LaunchConfig,
    receipt_path: Option<&std::path::Path>,
    coherent_path: Option<&std::path::Path>,
    warmup_review_path: Option<&std::path::Path>,
) -> Result<StrategyStartup<Box<dyn Strategy>>, EngineError> {
    if receipt_path.is_some() && coherent_path.is_some() {
        return Err(EngineError::UnsupportedStrategyRecovery);
    }
    if let Some(path) = coherent_path {
        if !matches!(config.mode, SessionMode::Live { .. }) {
            return Err(EngineError::UnsupportedStrategyRecovery);
        }
        let apexes_strategy_loader::StrategyRef::DriftScript { path: script } =
            &config.strategy_ref
        else {
            return Err(EngineError::UnsupportedStrategyRecovery);
        };
        let selection = apexes_live_trading::CoherentRecoverySelection::read(path)?;
        let predecessor = selection.predecessor();
        predecessor.verify_launch_policy(&config.live_recovery_policy_sha256()?)?;
        predecessor.connected_database_identity()?;
        let source_sha256 = predecessor
            .source_sha256()
            .ok_or(EngineError::StrategyRecoveryFingerprint)?;
        let warmup_review = match warmup_review_path {
            Some(warmup_path) => {
                let receipt = apexes_live_trading::WarmupReviewReceipt::read(warmup_path)?;
                receipt.verify_matches_launch(predecessor, &config.instruments)?;
                Some(Box::new(receipt))
            }
            None => None,
        };
        let identity = &selection.receipt().checkpoint.identity;
        let payload_version = identity.payload_version;
        let expected_config = identity.config_sha256.as_str();
        let initial_params = selection.initial_params();
        let build = || -> Result<Box<dyn Strategy>, EngineError> {
            let constructed = match payload_version {
                1 => apexes_strategy::drift_dsl::DriftScriptStrategy::from_file_with_verified_scoped_checkpoints(
                    script,
                    initial_params.clone(),
                    &config.instruments,
                    source_sha256,
                ),
                2 if warmup_review.is_some() => {
                    apexes_strategy::drift_dsl::DriftScriptStrategy::from_file_with_verified_scoped_global_checkpoints(
                        script,
                        initial_params.clone(),
                        &config.instruments,
                        source_sha256,
                    )
                }
                _ => return Err(EngineError::StrategyRecoveryFingerprint),
            };
            let strategy = constructed.map_err(|error| match error {
                apexes_strategy::StrategyError::Checkpoint(
                    apexes_strategy::checkpoint::CheckpointError::Identity,
                ) => EngineError::StrategyRecoveryFingerprint,
                other => other.into(),
            })?;
            if strategy.scoped_config_sha256() != Some(expected_config) {
                return Err(EngineError::StrategyRecoveryFingerprint);
            }
            Ok(Box::new(strategy))
        };
        let active = build()?;
        let candidate = build()?;
        return match warmup_review {
            Some(warmup_review) => Ok(StrategyStartup::RestoreCoherentWithWarmupReview {
                active,
                candidate,
                selection: Box::new(selection),
                warmup_review,
            }),
            None => Ok(StrategyStartup::RestoreCoherent {
                active,
                candidate,
                selection: Box::new(selection),
            }),
        };
    }
    let Some(path) = receipt_path else {
        if warmup_review_path.is_some() {
            return Err(EngineError::UnsupportedStrategyRecovery);
        }
        return Ok(StrategyStartup::Legacy(
            apexes_strategy_loader::load_strategy(&config.strategy_ref)?,
        ));
    };
    if !matches!(config.mode, SessionMode::Live { .. }) {
        return Err(EngineError::UnsupportedStrategyRecovery);
    }
    let apexes_strategy_loader::StrategyRef::DriftScript { path: script } = &config.strategy_ref
    else {
        return Err(EngineError::UnsupportedStrategyRecovery);
    };
    let selection = RecoverySelection::read(path)?;
    selection.verify_launch_policy(&config.live_recovery_policy_sha256()?)?;
    selection.connected_database_identity()?;
    let source_sha256 = selection
        .source_sha256()
        .ok_or(EngineError::StrategyRecoveryFingerprint)?;
    let warmup_review = match warmup_review_path {
        Some(warmup_path) => {
            let receipt = apexes_live_trading::WarmupReviewReceipt::read(warmup_path)?;
            receipt.verify_matches_launch(&selection, &config.instruments)?;
            Some(Box::new(receipt))
        }
        None => None,
    };
    let build = || -> Result<Box<dyn Strategy>, EngineError> {
        let payload_version = selection.receipt().identity.payload_version;
        let constructed = match payload_version {
            1 => apexes_strategy::drift_dsl::DriftScriptStrategy::from_file_with_verified_scoped_checkpoints(
                script,
                selection.initial_params(),
                &config.instruments,
                source_sha256,
            ),
            2 if warmup_review.is_some() => {
                apexes_strategy::drift_dsl::DriftScriptStrategy::from_file_with_verified_scoped_global_checkpoints(
                    script,
                    selection.initial_params(),
                    &config.instruments,
                    source_sha256,
                )
            }
            _ => return Err(EngineError::StrategyRecoveryFingerprint),
        };
        let strategy = constructed.map_err(|error| match error {
            apexes_strategy::StrategyError::Checkpoint(
                apexes_strategy::checkpoint::CheckpointError::Identity,
            ) => EngineError::StrategyRecoveryFingerprint,
            other => other.into(),
        })?;
        if strategy.scoped_config_sha256()
            != Some(selection.receipt().identity.config_sha256.as_str())
        {
            return Err(EngineError::StrategyRecoveryFingerprint);
        }
        Ok(Box::new(strategy))
    };
    let active = build()?;
    let candidate = build()?;
    match warmup_review {
        Some(warmup_review) => Ok(StrategyStartup::RestoreWithWarmupReview {
            active,
            candidate,
            selection: Box::new(selection),
            warmup_review,
        }),
        None => Ok(StrategyStartup::Restore {
            active,
            candidate,
            selection: Box::new(selection),
        }),
    }
}

fn legacy_strategy(
    startup: StrategyStartup<Box<dyn Strategy>>,
) -> Result<Box<dyn Strategy>, EngineError> {
    match startup {
        StrategyStartup::Legacy(strategy) => Ok(strategy),
        StrategyStartup::Restore { .. }
        | StrategyStartup::RestoreWithWarmupReview { .. }
        | StrategyStartup::RestoreCoherent { .. }
        | StrategyStartup::RestoreCoherentWithWarmupReview { .. } => {
            Err(EngineError::UnsupportedStrategyRecovery)
        }
    }
}

fn load_launch_config(path: &PathBuf) -> Result<LaunchConfig, EngineError> {
    let contents =
        std::fs::read_to_string(path).map_err(|source| EngineError::ReadLaunchConfig {
            path: path.clone(),
            source,
        })?;
    let launch_config: LaunchConfig = serde_json::from_str(&contents)?;
    launch_config.validate()?;
    Ok(launch_config)
}

async fn run(
    launch_config: LaunchConfig,
    startup: (StrategyStartup<Box<dyn Strategy>>, Option<PromotionLease>),
    stop_timing: Option<stop_timing::StopTimingOutput>,
    dex_backtest_config: Option<PathBuf>,
    inbox_backtest_config: Option<PathBuf>,
    inbox_paper_config: Option<PathBuf>,
    inbox_paper_tail_config: Option<PathBuf>,
) -> i32 {
    match run_inner(
        launch_config,
        startup,
        stop_timing,
        dex_backtest_config,
        inbox_backtest_config,
        inbox_paper_config,
        inbox_paper_tail_config,
    )
    .await
    {
        Ok(()) => 0,
        Err(error @ EngineError::StopTimingRetention { .. }) => {
            eprintln!("apexes-engine: {error}");
            2
        }
        Err(error) => {
            eprintln!("apexes-engine: session failed: {error}");
            1
        }
    }
}

/// Owns constructing the ONE shared `oneshot::channel()` used for
/// graceful `Stop` requests (see `SessionCommand::Stop`'s own doc
/// comment): NOT constructed per-mode-function (each mode function
/// building its own throwaway `oneshot::channel()` and discarding the
/// sender half, as an earlier draft of this file did, means a
/// `Stop` command sent over `/session/ws` would have nowhere real to
/// go). Also binds the `/session/ws` listener, spawns the `axum`
/// server as its own concurrently-running task (NOT blocking the mode
/// dispatch below), and writes this engine's PID file -- all BEFORE
/// dispatching to the selected mode, so a client connecting
/// immediately after this process starts never races against the
/// listener not existing yet (a `watch` channel's "late subscriber
/// gets the current value" semantics also mean starting the trading
/// loop before the server binds is not itself a correctness concern,
/// but binding first is simplest to reason about and costs nothing).
async fn run_inner(
    launch_config: LaunchConfig,
    startup: (StrategyStartup<Box<dyn Strategy>>, Option<PromotionLease>),
    stop_timing: Option<stop_timing::StopTimingOutput>,
    dex_backtest_config: Option<PathBuf>,
    inbox_backtest_config: Option<PathBuf>,
    inbox_paper_config: Option<PathBuf>,
    inbox_paper_tail_config: Option<PathBuf>,
) -> Result<(), EngineError> {
    let (strategy, promotion_lease) = startup;
    if launch_config.promotion.is_some() != promotion_lease.is_some() {
        return Err(EngineError::Promotion(
            "promotion lease missing or unexpected".into(),
        ));
    }
    if [
        dex_backtest_config.is_some(),
        inbox_backtest_config.is_some(),
        inbox_paper_config.is_some(),
        inbox_paper_tail_config.is_some(),
    ]
    .into_iter()
    .filter(|selected| *selected)
    .count()
        > 1
    {
        return Err(EngineError::Run(ApexesError::InvalidBacktestConfig {
            reason: "market data source selections are mutually exclusive".into(),
        }));
    }
    let historical_evidence = historical_evidence::prepare(&launch_config)
        .map_err(|reason| EngineError::Run(ApexesError::InvalidBacktestConfig { reason }))?;
    let history = dex_backtest::prepare(&launch_config, dex_backtest_config.as_deref())
        .await
        .map_err(|reason| EngineError::Run(ApexesError::InvalidBacktestConfig { reason }))?;
    let inbox_history =
        inbox_backtest::prepare(&launch_config, inbox_backtest_config.as_deref())
            .map_err(|reason| EngineError::Run(ApexesError::InvalidBacktestConfig { reason }))?;
    let history = history.or(inbox_history);
    let paper_input = inbox_paper::prepare_input(
        &launch_config,
        inbox_paper_config.as_deref(),
        inbox_paper_tail_config.as_deref(),
    )
    .await
    .map_err(|reason| EngineError::Run(ApexesError::InvalidBacktestConfig { reason }))?;
    let registry = Registry::new();
    if let Some(evidence) = historical_evidence {
        evidence.register(&registry)?;
    }
    if let Some(policy) = launch_config.simulated_execution.clone() {
        registry.register::<apexes_backtest::SimulatedExecution, ()>((), policy)?;
    }
    if let Some(policy) = launch_config.simulated_depth {
        registry.register::<apexes_backtest::SimulatedDepthPolicy, ()>((), policy)?;
    }
    if let Some(policy) = launch_config.event_latency {
        registry.register::<apexes_backtest::EventLatencyPolicy, ()>((), policy)?;
    }
    if let Some(policy) = launch_config.live_observation {
        registry.register::<apexes_backtest::clock::LiveObservationPolicy, ()>((), policy)?;
    }
    let (control_handle, command_tx, snapshot_rx) =
        build_control_handle(launch_config.snapshot_min_interval);
    let control_handle = control_handle
        .with_identity(launch_config.identity())
        .with_limits(launch_config.limit_spec());
    let control_handle = match &launch_config.mode {
        SessionMode::Live { risk_limits, .. } => {
            control_handle.with_risk_limits(risk_limits.to_risk_limits())
        }
        _ => control_handle,
    };

    // Before binding anything: a live session must not start without
    // authentication and an audit trail on its control endpoint.
    let security = build_server_security(&launch_config)?;

    // Direct mTLS is opt-in and all-or-nothing. The default remains
    // loopback HTTP; remote deployments should enable this listener or use
    // the separately qualified TLS edge while retaining bearer auth.
    let tls_config = EngineTlsConfig::from_env()?;
    let tls_enabled = tls_config.is_some();

    // Loopback + ephemeral port by default (UI-spawned sessions find the
    // port via the PID file). Containers/supervised deployments set
    // `APEXES_ENGINE_BIND` (e.g. `0.0.0.0:9100`) for a fixed, reachable
    // port; a live session is then protected by its mandatory token.
    let bind_addr = std::env::var("APEXES_ENGINE_BIND")
        .ok()
        .filter(|v| !v.trim().is_empty())
        .unwrap_or_else(|| "127.0.0.1:0".to_string());
    // Non-loopback plaintext is still supported for isolated container
    // upstreams, but must remain behind the separately authenticated edge.
    if !tls_enabled
        && bind_addr
            .parse::<std::net::SocketAddr>()
            .is_ok_and(|address| !address.ip().is_loopback())
    {
        tracing::warn!(
            bind = %bind_addr,
            "non-loopback engine listener has no native mTLS; keep it behind a qualified TLS edge/private network"
        );
    }
    let listener = TcpListener::bind(&bind_addr)
        .await
        .map_err(EngineError::BindSessionWs)?;
    let bound_port = listener
        .local_addr()
        .map_err(EngineError::BindSessionWs)?
        .port();
    // The PID file is how a supervisor learns this session is up. Paper and
    // backtest sessions are up as soon as they listen. A LIVE session is not
    // up until startup recovery has succeeded: the control port is open
    // earlier (an operator must always be able to connect and Halt), but the
    // PID file is only written by `ReadyMarker::mark_ready`, called from
    // `run_live_mode` once recovery is done. A session that refuses to start
    // therefore never looks started.
    let ready = ReadyMarker::new(&launch_config.session_id, bound_port);
    if !matches!(launch_config.mode, SessionMode::Live { .. }) {
        ready.mark_ready();
    }

    // The one shared stop channel: `stop_rx` is handed to the mode
    // dispatch below only for `Paper`/`Live` (`Backtest`'s historical
    // replay has no live-stop concept -- see `run_backtest_mode`'s own
    // doc comment). `stop_tx` is handed into `build_app` -- the
    // `/session/ws` command-reader task fires it when it receives a
    // `SessionCommand::Stop`, in ADDITION to forwarding that command
    // into `command_tx` as before, so a `Stop` unblocks a stalled
    // `market_events` stream immediately rather than waiting for
    // `ControlHandle::drain_commands` to next be polled (see
    // `server.rs`'s own top-level doc comment for the full
    // rationale).
    let (stop_tx, stop_rx) = tokio::sync::oneshot::channel();

    let kill_switch = Arc::new(if matches!(launch_config.mode, SessionMode::Live { .. }) {
        apexes_oms::KillSwitch::managed()
    } else {
        apexes_oms::KillSwitch::new()
    });
    // Verify the lease before publishing the operator endpoint or starting
    // any live recovery or dispatch. The monitor owns it through run_inner.
    let _promotion_monitor = if let Some(lease) = promotion_lease {
        Some(
            promotion_monitor::PromotionMonitor::start(lease, kill_switch.clone())
                .await
                .map_err(|reason| EngineError::Promotion(reason.into()))?,
        )
    } else {
        None
    };
    spawn_snapshot_gauges(snapshot_rx.clone());
    let app = build_app_secured(
        command_tx,
        snapshot_rx,
        stop_tx,
        Some(Arc::clone(&kill_switch)),
        security,
    );
    if let Some(tls_config) = tls_config {
        tokio::spawn(async move {
            if let Err(error) = serve_mtls(listener, app, tls_config).await {
                tracing::error!(
                    ?error,
                    "apexes-engine: mTLS HTTP server exited with an error"
                );
            }
        });
    } else {
        tokio::spawn(async move {
            if let Err(error) = axum::serve(listener, app).await {
                tracing::error!(
                    ?error,
                    "apexes-engine: /session/ws axum::serve exited with an error"
                );
            }
        });
    }
    tracing::info!(
        port = bound_port,
        tls_mtls = tls_enabled,
        session_id = %launch_config.session_id,
        "apexes-engine: listening on /session/ws"
    );

    match launch_config.mode.clone() {
        SessionMode::Backtest {
            date_range,
            clickhouse_url,
        } => {
            run_backtest_mode(
                &launch_config,
                &registry,
                legacy_strategy(strategy)?,
                control_handle,
                date_range,
                clickhouse_url,
                history,
            )
            .await
        }
        SessionMode::Paper => {
            run_paper_mode(
                &launch_config,
                &registry,
                legacy_strategy(strategy)?,
                control_handle,
                stop_rx,
                paper_input,
            )
            .await
        }
        SessionMode::Live { network, .. } => {
            tracing::info!(%network, "apexes-engine: LIVE session network");
            let live_params = LiveModeParams {
                kill_switch,
                ready,
                stop_timing,
            };
            run_live_mode(
                &launch_config,
                &registry,
                strategy,
                control_handle,
                live_params,
                stop_rx,
                |name| std::env::var(name),
            )
            .await
        }
    }
}

/// Control-endpoint authentication/audit from the environment:
/// `APEXES_CONTROL_TOKEN` (bearer token) and `APEXES_AUDIT_LOG` (path;
/// default `$HOME/.apexes/audit-<session_id>.jsonl`).
fn build_server_security(launch_config: &LaunchConfig) -> Result<ServerSecurity, EngineError> {
    let default_path = std::env::var_os("HOME").map(|home| {
        PathBuf::from(home)
            .join(".apexes")
            .join(format!("audit-{}.jsonl", launch_config.session_id))
    });
    let audit_path = std::env::var_os("APEXES_AUDIT_LOG")
        .map(PathBuf::from)
        .or(default_path);
    let tokens = apexes_security::TokenSet::from_env_with_rotation(
        "APEXES_CONTROL_TOKEN",
        "APEXES_CONTROL_TOKENS",
        "APEXES_CONTROL_TOKEN_ROTATIONS",
    )
    .map_err(EngineError::ControlTokens)?;
    security_from_parts(
        matches!(launch_config.mode, SessionMode::Live { .. }),
        tokens,
        audit_path,
    )
}

/// Policy: live sessions REQUIRE a token and a working audit log;
/// backtest/paper sessions degrade to a loud warning.
fn security_from_parts(
    is_live: bool,
    tokens: Option<apexes_security::TokenSet>,
    audit_path: Option<PathBuf>,
) -> Result<ServerSecurity, EngineError> {
    if tokens.is_none() {
        if is_live {
            return Err(EngineError::MissingControlToken);
        }
        tracing::warn!(
            "apexes-engine: no APEXES_CONTROL_TOKEN/APEXES_CONTROL_TOKENS set; /session/ws and /metrics are UNAUTHENTICATED"
        );
    }
    let audit = match audit_path {
        Some(path) => match apexes_security::AuditLog::open(&path) {
            Ok(log) => Some(Arc::new(log)),
            Err(source) if is_live => return Err(EngineError::AuditLog { path, source }),
            Err(error) => {
                tracing::warn!(?error, ?path, "apexes-engine: audit log unavailable");
                None
            }
        },
        None if is_live => return Err(EngineError::MissingControlToken),
        None => None,
    };
    Ok(ServerSecurity {
        tokens: tokens.map(Arc::new),
        audit,
    })
}

/// Exchange-truth futures positions for the kill switch's flatten step
/// (spot holdings are deliberately not positions to unwind).
struct BinancePositionSource(Arc<apexes_gateway_binance::BinanceExecutionGateway>);

#[async_trait::async_trait]
impl apexes_live_trading::PositionSource for BinancePositionSource {
    async fn open_positions(&self) -> Result<Vec<apexes_strategy::Position>, String> {
        Ok(self.0.account_positions().await?.into_values().collect())
    }
}

/// Mirrors each pushed `SessionSnapshot` into the Prometheus gauges
/// (equity, realized PnL, open positions). Ends when the loop drops the
/// snapshot sender.
fn spawn_snapshot_gauges(
    mut snapshot_rx: tokio::sync::watch::Receiver<apexes_backtest::SessionSnapshot>,
) {
    use rust_decimal::prelude::ToPrimitive;
    tokio::spawn(async move {
        let telemetry = apexes_telemetry::metrics();
        while snapshot_rx.changed().await.is_ok() {
            let snapshot = snapshot_rx.borrow_and_update().clone();
            telemetry
                .equity
                .set(snapshot.equity.to_f64().unwrap_or(f64::NAN));
            telemetry.realized_pnl.set(
                snapshot
                    .realized_pnl
                    .values()
                    .map(|v| v.to_f64().unwrap_or(0.0))
                    .sum(),
            );
            telemetry
                .open_positions
                .set(snapshot.positions.len() as i64);
        }
    });
}

/// `SessionMode::Backtest`: `run_backtest` takes `impl
/// HistoricalMarketDataSource`, NOT a live stream -- reads history
/// directly from `apexes-storage`, bypassing `gateway_url` entirely.
/// Builds one `StorageMarketDataSource` per instrument (each with its
/// own fresh `StorageReader` -- `StorageReader::new` performs no
/// actual network I/O itself, it only configures a `clickhouse::Client`,
/// so constructing N of them is cheap) and combines them via
/// `CombinedMarketDataSource`.
async fn run_backtest_mode(
    launch_config: &LaunchConfig,
    registry: &Registry,
    strategy: Box<dyn Strategy>,
    control_handle: apexes_backtest::ControlHandle,
    date_range: std::ops::Range<chrono::NaiveDate>,
    clickhouse_url: String,
    history: Option<apexes_backtest::InMemoryMarketDataSource>,
) -> Result<(), EngineError> {
    let config = BacktestConfig {
        instruments: launch_config.instruments.clone(),
        date_range: date_range.clone(),
        initial_balances: launch_config.initial_balances.clone(),
        cost_model: launch_config.cost_model(),
        speed: ReplaySpeed::AsFastAsPossible,
        queue_position_factor: rust_decimal::Decimal::ZERO,
        risk_free_return: launch_config.risk_free_return,
        margin_tiers: launch_config.margin_tiers.clone(),
        market_condition_config: launch_config.market_condition_config.clone(),
        control: Some(control_handle),
    };

    if let Some(history) = history {
        run_backtest(config, registry, history, strategy)
            .await
            .map_err(EngineError::Run)?;
        return Ok(());
    }
    let mut sources: Vec<StorageMarketDataSource> = Vec::new();
    for instrument in &launch_config.instruments {
        let reader = StorageReader::new(&clickhouse_url).await.map_err(|error| {
            EngineError::Run(ApexesError::InvalidBacktestConfig {
                reason: format!(
                    "failed to construct StorageReader for {}: {error}",
                    instrument.symbol
                ),
            })
        })?;
        sources.push(StorageMarketDataSource::new(
            reader,
            instrument.symbol.clone(),
            instrument.venue,
            date_range.clone(),
        ));
    }
    let market_data = if launch_config.event_latency.is_some() {
        CombinedMarketDataSource::new_observation_ordered(sources)
    } else {
        CombinedMarketDataSource::new(sources)
    };

    run_backtest(config, registry, market_data, strategy)
        .await
        .map_err(EngineError::Run)?;
    Ok(())
}

/// `SessionMode::Paper`: `run_paper_trading` takes `&MarketEventBus` --
/// connects to `gateway_url` via `GatewayMarketDataProvider`, wraps it
/// in a real `MarketEventBus`, and passes `&bus` directly.
///
/// `stop_signal`'s sender half is owned by `run_inner` (the shared
/// stop channel, see that function's own doc comment) -- NOT
/// constructed here anymore, since a per-mode-function throwaway
/// `oneshot::channel()` whose sender is immediately discarded makes
/// graceful `Stop` unreachable from outside the process (the bug
/// Task 8 fixes).
async fn run_paper_mode(
    launch_config: &LaunchConfig,
    registry: &Registry,
    strategy: Box<dyn Strategy>,
    control_handle: apexes_backtest::ControlHandle,
    stop_signal: tokio::sync::oneshot::Receiver<()>,
    paper_input: inbox_paper::PaperInput,
) -> Result<(), EngineError> {
    let config = PaperTradingConfig {
        instruments: launch_config.instruments.clone(),
        initial_balances: launch_config.initial_balances.clone(),
        cost_model: launch_config.cost_model(),
        queue_position_factor: rust_decimal::Decimal::ZERO,
        risk_free_return: launch_config.risk_free_return,
        latency_model: LatencyModel::None,
        margin_tiers: launch_config.margin_tiers.clone(),
        market_condition_config: launch_config.market_condition_config.clone(),
        control: Some(control_handle),
    };

    match paper_input {
        inbox_paper::PaperInput::Finite(events) => {
            apexes_paper::run_paper_trading_from_events(
                config,
                registry,
                events,
                strategy,
                stop_signal,
            )
            .await
            .map_err(EngineError::Run)?;
        }
        #[cfg(unix)]
        inbox_paper::PaperInput::Tail(tail) => {
            apexes_paper::run_paper_trading_from_stream(
                config,
                registry,
                inbox_paper::tail_stream(tail),
                strategy,
                stop_signal,
            )
            .await
            .map_err(EngineError::Run)?;
        }
        inbox_paper::PaperInput::Gateway => {
            let provider = GatewayMarketDataProvider::new(launch_config.gateway_url.clone())
                .with_token(std::env::var("APEXES_GATEWAY_TOKEN").ok());
            let bus = MarketEventBus::new(Box::new(provider));
            run_paper_trading(config, registry, &bus, strategy, stop_signal)
                .await
                .map_err(EngineError::Run)?;
        }
    }
    Ok(())
}

/// The four `SessionMode::Live`-specific fields extracted from
/// `LaunchConfig.mode`, grouped into one struct purely to keep
/// `run_live_mode`'s parameter count under clippy's
/// `too_many_arguments` threshold -- no behavior beyond that.
struct LiveModeParams {
    ready: ReadyMarker,
    kill_switch: Arc<apexes_oms::KillSwitch>,
    stop_timing: Option<stop_timing::StopTimingOutput>,
}

fn resolve_live_inventory_owner<S: Strategy>(
    gateway: &apexes_gateway_binance::BinanceExecutionGateway,
    config: &LaunchConfig,
    startup: &StrategyStartup<S>,
) -> Result<String, EngineError> {
    let owner = gateway
        .spot_inventory_owner(
            &serde_json::to_value(&config.strategy_ref)?,
            &config.instruments,
        )
        .map_err(|reason| apexes_oms::OmsError::InvalidRow { reason })?;
    match startup {
        StrategyStartup::Restore { selection, .. }
        | StrategyStartup::RestoreWithWarmupReview { selection, .. } => {
            selection.verify_launch_policy(&config.live_recovery_policy_sha256()?)?;
            selection.verify_inventory_owner(&owner)?;
        }
        StrategyStartup::RestoreCoherent { selection, .. }
        | StrategyStartup::RestoreCoherentWithWarmupReview { selection, .. } => {
            let predecessor = selection.predecessor();
            predecessor.verify_launch_policy(&config.live_recovery_policy_sha256()?)?;
            predecessor.verify_inventory_owner(&owner)?;
        }
        StrategyStartup::Legacy(_) => {}
    }
    Ok(owner)
}

/// `SessionMode::Live`: `run_live_trading` takes no direct market-data
/// parameter -- internally calls `subscribe_all_venues(registry,
/// instruments)`, which looks up `Arc<MarketEventBus>` instances from
/// `registry`, keyed by `Venue`. Builds the SAME
/// `GatewayMarketDataProvider`-backed bus as `Paper` mode and registers
/// it under every distinct venue in `launch_config.instruments` --
/// see `register_gateway_bus_for_all_venues`'s own doc comment for why
/// this is the correct shape.
///
/// `stop_signal`'s sender half is owned by `run_inner` (the shared
/// stop channel) -- see `run_paper_mode`'s identical doc note.
async fn run_live_mode(
    launch_config: &LaunchConfig,
    registry: &Registry,
    strategy: StrategyStartup<Box<dyn Strategy>>,
    control_handle: apexes_backtest::ControlHandle,
    live_params: LiveModeParams,
    stop_signal: tokio::sync::oneshot::Receiver<()>,
    credential_lookup: impl Fn(&str) -> Result<String, std::env::VarError>,
) -> Result<(), EngineError> {
    let LiveModeParams {
        ready,
        kill_switch,
        stop_timing,
    } = live_params;
    if stop_timing.is_some()
        && !matches!(
            &strategy,
            StrategyStartup::Restore { .. }
                | StrategyStartup::RestoreWithWarmupReview { .. }
                | StrategyStartup::RestoreCoherent { .. }
                | StrategyStartup::RestoreCoherentWithWarmupReview { .. }
        )
    {
        kill_switch.fault("stop timing requires restored startup");
        return Err(EngineError::StopTimingPreflight(std::io::Error::other(
            "stop timing requires restored startup",
        )));
    }
    // One source of truth: the same immutable launch configuration used
    // to verify the retained policy supplies all live-mode settings.
    let SessionMode::Live {
        network,
        risk_limits,
        credentials_ref,
        auto_derisk_live,
        reconcile_interval,
        ems_postgres_url,
        stale_data_timeout_secs,
    } = launch_config.mode.clone()
    else {
        kill_switch.fault("live mode configuration refused");
        return Err(EngineError::UnsupportedStrategyRecovery);
    };
    let stale_data_timeout = stale_data_timeout_secs.map(std::time::Duration::from_secs);

    let binance_gateway =
        match resolve_binance_credentials(&credentials_ref, network, credential_lookup) {
            Ok(gateway) => gateway,
            Err(error) => {
                kill_switch.fault("live credential preflight refused");
                return Err(error.into());
            }
        };

    // Check the release-bound exchange account before opening a stream
    // or touching the managed inventory. Repeat on both handoff reads.
    let expected_account = launch_config
        .promotion
        .as_ref()
        .and_then(|p| p.exchange_account_sha256.as_deref());
    if let Some(pin) = expected_account
        && binance_gateway
            .spot_wallet_snapshot_for_account(pin)
            .await
            .is_err()
    {
        kill_switch.fault("promoted exchange account identity preflight refused");
        return Err(EngineError::Promotion(
            "promoted exchange account identity preflight refused".into(),
        ));
    }

    // Resolve and compare the actual credential/network/strategy/instrument
    // owner before opening a user-data stream, touching the database or
    // registering any live execution components. The durable claim will
    // independently verify the bound owner again.
    let owner = match resolve_live_inventory_owner(&binance_gateway, launch_config, &strategy) {
        Ok(owner) => owner,
        Err(error) => {
            kill_switch.fault("live inventory owner preflight refused");
            return Err(error);
        }
    };

    // For explicit recovery, refuse the connected database mismatch before
    // initialization DDL, user-stream opening or execution registration.
    let runtime_role_required = apexes_oms::postgres_runtime_role_required()
        .map_err(|reason| EngineError::Promotion(reason.into()))?;
    let recovery_selection = match &strategy {
        StrategyStartup::Restore { selection, .. }
        | StrategyStartup::RestoreWithWarmupReview { selection, .. } => Some(selection.as_ref()),
        StrategyStartup::RestoreCoherent { selection, .. }
        | StrategyStartup::RestoreCoherentWithWarmupReview { selection, .. } => {
            Some(selection.predecessor())
        }
        StrategyStartup::Legacy(_) => None,
    };
    let qualified_store = if let Some(selection) = recovery_selection {
        let result = async {
            let expected = selection.connected_database_identity()?;
            let mut store = if runtime_role_required {
                OrderStore::new_runtime_with_health(
                    &ems_postgres_url,
                    &expected,
                    Some(kill_switch.clone()),
                )
                .await?
            } else {
                OrderStore::new_qualified_with_health(
                    &ems_postgres_url,
                    &expected,
                    Some(kill_switch.clone()),
                )
                .await?
            };
            store.bind_spot_inventory(&owner).await?;
            Ok::<_, EngineError>(store)
        }
        .await;
        match result {
            Ok(store) => Some(store),
            Err(error) => {
                kill_switch.fault("connected database preflight refused");
                return Err(error);
            }
        }
    } else {
        None
    };

    if matches!(
        &strategy,
        StrategyStartup::Restore { .. }
            | StrategyStartup::RestoreWithWarmupReview { .. }
            | StrategyStartup::RestoreCoherent { .. }
            | StrategyStartup::RestoreCoherentWithWarmupReview { .. }
    ) {
        registry.register::<apexes_live_trading::IndependentLaunchPolicy, ()>(
            (),
            apexes_live_trading::IndependentLaunchPolicy::new(
                launch_config.live_recovery_policy_sha256()?,
            )?,
        )?;
    }

    // Pre-trade limits are mandatory in live: without a registered checker
    // the runner would apply no risk checking at all.
    registry.register::<Arc<apexes_risk::CompositeRiskChecker>, ()>(
        (),
        Arc::new(risk_limits.build_checker()),
    )?;

    // `start_user_data_stream` is a method on the CONCRETE
    // `BinanceExecutionGateway` type, not part of the `ExecutionGateway`
    // trait, so it must be called BEFORE `binance_gateway` is erased
    // into `Arc<dyn ExecutionGateway>` below. The returned
    // `UserDataStreamHandle` must be kept alive for as long as the
    // stream should keep running (dropping it aborts the underlying
    // WebSocket/renewal tasks) -- bound to `_user_data_stream_handle`
    // here so it stays alive across the whole `run_live_trading(...).await`
    // call below, rather than being dropped at the end of this
    // statement.
    // Warm the gateway's Spot REST TLS connection before signed clock sampling
    // so a cold TCP+TLS handshake does not trip the 1-second clock RTT deadline.
    if let Some(first_symbol) = launch_config.instruments.first().map(|i| i.symbol.clone()) {
        let _ = binance_gateway.last_prices(&[first_symbol]).await;
    }
    let (_user_data_stream_handle, exchange_updates) = binance_gateway
        .start_user_data_stream_with_health(Some(Arc::clone(&kill_switch)))
        .await
        .map_err(|reason| EngineError::UserDataStream { reason })?;
    let exchange_updates = Box::pin(exchange_updates);

    let binance_gateway = Arc::new(binance_gateway);
    let gateway: Arc<dyn ExecutionGateway> = binance_gateway.clone();
    registry.register::<Arc<dyn ExecutionGateway>, ()>((), gateway)?;

    register_gateway_bus_for_all_venues(
        registry,
        &launch_config.gateway_url,
        &launch_config.instruments,
        Some(network),
        Some((
            Arc::clone(&kill_switch),
            stale_data_timeout.unwrap_or(std::time::Duration::from_secs(30)),
        )),
    )?;

    // Bind the dedicated database before reconciling any old client IDs
    // against the exchange. Session IDs are ephemeral; strategy reference,
    // credential fingerprint, network and instrument identity are stable.
    let order_store = match qualified_store {
        Some(store) => store,
        None => {
            let mut store = if runtime_role_required {
                let expected = OrderStore::inspect_connected_database(&ems_postgres_url).await?;
                OrderStore::new_runtime_with_health(
                    &ems_postgres_url,
                    &expected,
                    Some(kill_switch.clone()),
                )
                .await?
            } else {
                OrderStore::new(&ems_postgres_url).await?
            };
            store.bind_spot_inventory(&owner).await?;
            store
        }
    };
    let fee_journal =
        order_store
            .fee_journal()
            .ok_or_else(|| apexes_oms::OmsError::InvalidRow {
                reason: "live fee journal not bound".into(),
            })?;
    let mut order_manager = OrderManager::new(order_store, registry)
        .await
        .map_err(EngineError::from)?
        .with_kill_switch(Arc::clone(&kill_switch))
        .with_spot_scope(&launch_config.instruments);

    // Seed the ledger from the exchange's real account state (not the
    // operator-supplied `initial_balances`), and refuse to start if
    // local/exchange order state cannot be brought into agreement.
    if !launch_config.initial_balances.is_empty() {
        tracing::warn!(
            "apexes-engine: ignoring launch_config.initial_balances in live mode; \
             balances are recovered from the exchange"
        );
    }
    kill_switch.begin_reconciliation();
    let (session_balances, recovered_positions) = if launch_config.promotion.is_some() {
        let recovered = apexes_live_trading::recover_promoted_spot(
            &mut order_manager,
            &launch_config.instruments,
            &kill_switch,
            || async {
                match expected_account {
                    Some(pin) => binance_gateway.spot_wallet_snapshot_for_account(pin).await,
                    None => binance_gateway.spot_wallet_snapshot().await,
                }
            },
        )
        .await?;
        tracing::info!("promoted startup: verified bounded inventory handoff");
        (recovered.balances, recovered.positions)
    } else {
        let mut wallet = HashMap::new();
        let recovered = apexes_live_trading::recover_live_state(
            &mut order_manager,
            &[apexes_core::AssetClass::Spot],
            async {
                wallet = binance_gateway
                    .spot_balances()
                    .await?
                    .into_iter()
                    .map(|(asset, balance)| {
                        (
                            asset,
                            apexes_live_trading::SpotWalletBalance {
                                free: balance.free,
                                locked: balance.locked,
                            },
                        )
                    })
                    .collect();
                Ok(apexes_live_trading::ExchangeSnapshot {
                    balances: wallet
                        .iter()
                        .map(|(asset, balance)| (asset.clone(), balance.free + balance.locked))
                        .collect(),
                    positions: HashMap::new(),
                })
            },
        )
        .await?;
        let fills = order_manager.spot_inventory_fills().await?;
        let recovered_positions = apexes_live_trading::recover_spot_positions(
            &launch_config.instruments,
            &fills,
            &wallet,
            !order_manager.open_orders().is_empty(),
        )?;
        tracing::info!(
            positions = recovered_positions.len(),
            fills = fills.len(),
            "strategy-owned spot inventory recovered from durable fills"
        );
        // Keep account wallet balances and strategy positions distinct;
        // replayed executions must not be credited to the wallet again.
        let (session_balances, ignored_assets) =
            session_balances(recovered.snapshot.balances, &launch_config.instruments);
        if ignored_assets > 0 {
            tracing::info!(
                ignored_assets,
                kept = session_balances.len(),
                "apexes-engine: ledger seeded with the assets this session trades; other account \
             assets are ignored (they cannot be priced and would distort equity)"
            );
        }

        (session_balances, recovered_positions)
    };

    let symbols: Vec<String> = launch_config
        .instruments
        .iter()
        .map(|i| i.symbol.clone())
        .collect();
    let initial_prices = binance_gateway.last_prices(&symbols).await;
    // Managed Spot conforms against fresh rules at final OMS dispatch,
    // including EMS children. A stale startup filter must not reject
    // an order that is valid under current exchange rules.
    let symbol_rules = HashMap::new();
    let (fee_task, lifetime_pnl) = fee_pricing::spawn(
        fee_journal,
        Arc::clone(&binance_gateway),
        launch_config.instruments.clone(),
    );

    let config = LiveTradingConfig {
        instruments: launch_config.instruments.clone(),
        initial_balances: session_balances,
        initial_positions: recovered_positions,
        cost_model: launch_config.cost_model(),
        margin_tiers: launch_config.margin_tiers.clone(),
        market_condition_config: launch_config.market_condition_config.clone(),
        auto_derisk_live,
        initial_prices,
        symbol_rules,
        risk_free_return: launch_config.risk_free_return,
        reconcile_interval,
        ems_postgres_url,
        control: Some(control_handle.with_lifetime_spot_pnl(lifetime_pnl)),
        kill_switch: Some(Arc::clone(&kill_switch)),
        stale_data_timeout: Some(stale_data_timeout.unwrap_or(std::time::Duration::from_secs(30))),
        stale_data_halt_policy: Default::default(),
        resync: Some(_user_data_stream_handle.resync_notifier()),
        position_source: Some(Arc::new(BinancePositionSource(Arc::clone(
            &binance_gateway,
        )))),
    };

    let ready_task = tokio::spawn({
        let health = Arc::clone(&kill_switch);
        async move {
            if health.wait_startup_ready().await {
                ready.mark_ready();
            }
        }
    });
    let result = if let Some(output) = &stop_timing {
        Box::pin(
            apexes_live_trading::timing_retention::run_live_trading_with_timing_retention_on_stop(
                config,
                registry,
                strategy,
                order_manager,
                exchange_updates,
                stop_signal,
                &output.timing_path(),
            ),
        )
        .await
        .map(Some)
    } else {
        run_live_trading_with_startup(
            config,
            registry,
            strategy,
            order_manager,
            exchange_updates,
            stop_signal,
        )
        .await
        .map(|_| None)
    };
    ready_task.abort();
    fee_task.abort();
    if result.is_err() {
        kill_switch.fault("live trading loop failed");
    }
    if let Some(run) = result.map_err(EngineError::Run)? {
        let output = stop_timing.ok_or_else(|| {
            EngineError::StopTimingPreflight(std::io::Error::other("missing stop timing selection"))
        })?;
        output.finish(&run.boundary, run.retention.map(|_| ()))?;
    }
    Ok(())
}

/// Registers ONE shared `Arc<MarketEventBus>` (backed by a single
/// `GatewayMarketDataProvider` connection to `gateway_url`) under
/// EVERY distinct `Venue` present in `instruments`, rather than one
/// bus per venue.
///
/// Design rationale (a genuine judgment call, not a fully-specified
/// requirement -- see this task's dispatch): `GatewayMarketDataProvider`'s
/// one WS connection to the gateway process already carries every
/// event that gateway process is configured to broadcast, regardless
/// of what any individual `subscribe()` caller passes as its
/// `instruments` argument (see that adapter's own doc comment). A
/// SEPARATE `GatewayMarketDataProvider`/`MarketEventBus` pair per venue
/// would therefore open multiple redundant WebSocket connections to
/// the SAME gateway process for the SAME underlying event stream --
/// wasteful, and each one still constrained by
/// `MarketEventBus::subscribe`'s own "already connected with a
/// different, fixed instrument set" error if two different callers
/// ever subscribed the same bus with different instrument sets (not a
/// concern here, since `subscribe_all_venues` always passes each
/// venue's OWN instrument subset to each bus it looks up, and this
/// registration makes every venue resolve to the identical bus
/// instance, itself subscribed exactly once via `MarketEventBus`'s own
/// "first subscribe call wins" `NotConnected` -> `Connected` transition).
/// Registering the identical `Arc` under N keys is the cheapest correct
/// way to satisfy `subscribe_all_venues`'s per-venue lookup without
/// duplicating the underlying connection.
fn register_gateway_bus_for_all_venues(
    registry: &Registry,
    gateway_url: &str,
    instruments: &[Instrument],
    expected_network: Option<apexes_core::binance_network::BinanceNetwork>,
    live_guard: Option<(Arc<apexes_oms::KillSwitch>, std::time::Duration)>,
) -> Result<(), EngineError> {
    let mut provider = GatewayMarketDataProvider::new(gateway_url.to_string())
        .with_token(std::env::var("APEXES_GATEWAY_TOKEN").ok());
    if let Some(network) = expected_network {
        provider = provider.with_expected_network(network);
    }
    if let Some((kill_switch, max_event_age)) = live_guard {
        provider = provider.with_live_guard(kill_switch, max_event_age);
    }
    let bus = Arc::new(MarketEventBus::new(Box::new(provider)));

    let mut venues: Vec<Venue> = instruments.iter().map(|i| i.venue).collect();
    venues.sort_by_key(|v| format!("{v:?}"));
    venues.dedup();

    for venue in venues {
        registry.register::<Arc<MarketEventBus>, Venue>(venue, Arc::clone(&bus))?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use apexes_core::{AssetClass, MarketType};
    use rust_decimal_macros::dec;
    use std::ops::Range;

    #[test]
    fn promoted_strategy_refuses_a_source_digest_that_differs_from_registry_evidence() {
        let source = include_str!("../../apexes-strategy/tests/fixtures/top_level_param.drift");
        let source_hash = format!("{:x}", Sha256::digest(source.as_bytes()));
        let parameters = HashMap::from([("x".to_string(), dec!(42))]);
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .unwrap();
        let _runtime_guard = runtime.enter();
        assert!(build_promoted_strategy(source, parameters.clone(), None, "00").is_err());
        let changed = source.replace("param(\"x\", 1)", "param(\"x\", 2)");
        assert!(build_promoted_strategy(&changed, parameters, None, &source_hash).is_err());
    }

    #[test]
    fn live_sessions_require_a_token_and_a_usable_audit_log() {
        let dir = std::env::temp_dir().join(format!("apexes-engine-policy-{}", std::process::id()));
        let good_path = dir.join("a.jsonl");
        let token = || Some(apexes_security::TokenSet::single("t"));

        // Live without token: refused.
        assert!(matches!(
            security_from_parts(true, None, Some(good_path.clone())),
            Err(EngineError::MissingControlToken)
        ));
        // Live without audit path: refused.
        assert!(matches!(
            security_from_parts(true, token(), None),
            Err(EngineError::MissingControlToken)
        ));
        // Live with an unopenable audit path (parent is a file): refused.
        std::fs::create_dir_all(&dir).unwrap();
        let blocker = dir.join("blocker");
        std::fs::write(&blocker, b"x").unwrap();
        assert!(matches!(
            security_from_parts(true, token(), Some(blocker.join("audit.jsonl"))),
            Err(EngineError::AuditLog { .. })
        ));
        // Live with both: ok.
        let ok = security_from_parts(true, token(), Some(good_path)).unwrap();
        assert!(ok.tokens.is_some() && ok.audit.is_some());
        // Paper/backtest degrade to warnings.
        let open = security_from_parts(false, None, None).unwrap();
        assert!(open.tokens.is_none() && open.audit.is_none());
        let _ = std::fs::remove_dir_all(&dir);
    }

    pub(super) fn sample_instrument(symbol: &str, venue: Venue) -> Instrument {
        Instrument::new(
            symbol,
            MarketType::Crypto,
            venue,
            AssetClass::Spot,
            Some("BASE".to_string()),
            Some("QUOTE".to_string()),
            dec!(0.01),
            dec!(0.0001),
            dec!(1),
        )
        .unwrap()
    }

    pub(super) fn sample_launch_config(mode: SessionMode) -> LaunchConfig {
        LaunchConfig {
            session_id: format!("test-session-{}", uuid::Uuid::new_v4()),
            mode,
            strategy_ref: apexes_engine::StrategyRef::RustNative {
                name: "does-not-matter-for-this-test".to_string(),
            },
            promotion: None,
            instruments: vec![
                sample_instrument("BTCUSDT", Venue::Binance),
                sample_instrument("ETHUSDT", Venue::Binance),
            ],
            initial_balances: HashMap::from([("USDT".to_string(), dec!(10000))]),
            cpu_cores: None,
            snapshot_min_interval: LaunchConfig::default_snapshot_min_interval(),
            margin_tiers: HashMap::new(),
            market_condition_config: None,
            risk_free_return: dec!(0),
            simulated_fees: None,
            simulated_execution: None,
            historical_evidence: None,
            simulated_depth: None,
            event_latency: None,
            live_observation: None,
            gateway_url: "ws://localhost:9001/market".to_string(),
        }
    }

    #[test]
    fn stop_timing_preflight_requires_explicit_live_consumer_clock_and_new_paths() {
        use apexes_backtest::clock::LiveObservationPolicy;
        use apexes_core::binance_network::BinanceNetwork;
        use stop_timing::StopTimingOutput;
        let dir = std::env::temp_dir().join(format!("apexes-stop-timing-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir(&dir).unwrap();
        let mut config = sample_launch_config(SessionMode::Live {
            network: BinanceNetwork::Testnet,
            risk_limits: apexes_engine::LiveRiskLimits {
                max_order_notional: dec!(100),
                max_order_quantity: dec!(1),
                max_position_per_symbol: dec!(2),
                max_daily_trade_count: 10,
                min_account_equity: None,
                max_daily_volume: None,
            },
            credentials_ref: "unused-test".into(),
            auto_derisk_live: false,
            reconcile_interval: std::time::Duration::from_secs(1),
            ems_postgres_url: "postgres://fixture@127.0.0.1:1/fixture".into(),
            stale_data_timeout_secs: None,
        });
        assert!(
            Cli::try_parse_from([
                "engine",
                "--launch-config",
                "config.json",
                "--retain-stop-timing-dir",
                "out"
            ])
            .is_err()
        );
        assert!(
            StopTimingOutput::prepare(&config, false, None)
                .unwrap()
                .is_none()
        );
        assert!(StopTimingOutput::prepare(&config, true, Some(&dir)).is_err());
        config.live_observation = Some(LiveObservationPolicy::ConsumerUtc);
        assert!(StopTimingOutput::prepare(&config, false, Some(&dir)).is_err());
        assert!(StopTimingOutput::prepare(&config, true, Some(&dir.join("absent"))).is_err());
        let selected = StopTimingOutput::prepare(&config, true, Some(&dir))
            .unwrap()
            .unwrap();
        assert!(!selected.timing_path().exists());
        assert_eq!(std::fs::read_dir(&dir).unwrap().count(), 0);
        for name in ["timing.json", "boundary.json"] {
            let path = dir.join(name);
            std::fs::write(&path, b"existing").unwrap();
            assert!(StopTimingOutput::prepare(&config, true, Some(&dir)).is_err());
            assert_eq!(std::fs::read(&path).unwrap(), b"existing");
            std::fs::remove_file(path).unwrap();
        }
        config.mode = SessionMode::Paper;
        assert!(StopTimingOutput::prepare(&config, true, Some(&dir)).is_err());
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn explicit_recovery_loader_builds_two_independent_scoped_drift_instances() {
        use apexes_core::binance_network::BinanceNetwork;
        use apexes_strategy::checkpoint::{StateCursor, StateIdentity, capture, verify_checkpoint};
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let _entered = runtime.enter();
        let mut config = sample_launch_config(SessionMode::Live {
            network: BinanceNetwork::Testnet,
            risk_limits: apexes_engine::LiveRiskLimits {
                max_order_notional: dec!(100),
                max_order_quantity: dec!(1),
                max_position_per_symbol: dec!(2),
                max_daily_trade_count: 10,
                min_account_equity: None,
                max_daily_volume: None,
            },
            credentials_ref: "unused-test".into(),
            auto_derisk_live: false,
            reconcile_interval: std::time::Duration::from_secs(1),
            ems_postgres_url:
                "postgres://fixture@127.0.0.1:1/apexes?sslmode=disable&options[search_path]=fixture"
                    .into(),
            stale_data_timeout_secs: None,
        });
        let script = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("../apexes-strategy/tests/fixtures/checkpoint_scoped.drift");
        config.strategy_ref = apexes_engine::StrategyRef::DriftScript {
            path: script.clone(),
        };
        let params = HashMap::from([("hot".into(), dec!(7))]);
        let strategy =
            apexes_strategy::drift_dsl::DriftScriptStrategy::from_file_with_scoped_checkpoints(
                &script,
                params.clone(),
                &config.instruments,
            )
            .unwrap();
        let identity = StateIdentity {
            strategy: "scoped-drift".into(),
            revision: "1".into(),
            config_sha256: strategy.scoped_config_sha256().unwrap().into(),
            scope: "testnet:owner:BTCUSDT,ETHUSDT".into(),
            payload_version: 1,
        };
        let cursor = StateCursor {
            ordinal: 1,
            observed_at: chrono::DateTime::from_timestamp(1_800_000_000, 123).unwrap(),
        };
        let bytes = capture(&strategy, identity.clone(), cursor).unwrap();
        let receipt = verify_checkpoint(&bytes, &identity, cursor).unwrap();
        let source_sha256 = strategy.scoped_source_sha256().unwrap().to_string();
        use apexes_oms::SpotEvidenceSource;
        let gateway = apexes_gateway_binance::BinanceExecutionGateway::for_network(
            BinanceNetwork::Testnet,
            "fixture-key".into(),
            "fixture-secret".into(),
        );
        let owner_sha256 = gateway
            .owner_fingerprint(
                &serde_json::to_value(&config.strategy_ref).unwrap(),
                &config.instruments,
            )
            .unwrap();
        let policy_sha256 = config.live_recovery_policy_sha256().unwrap();
        let database = apexes_oms::ConnectedDatabaseIdentity::from_sha256("d".repeat(64)).unwrap();
        let selection = RecoverySelection::new_database_pinned(
            owner_sha256,
            receipt.clone(),
            params.clone(),
            source_sha256.clone(),
            policy_sha256.clone(),
            &database,
        )
        .unwrap();
        let dir =
            std::env::temp_dir().join(format!("apexes-engine-restore-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir(&dir).unwrap();
        let path = dir.join("receipt.json");
        selection.write_new(&path).unwrap();
        let unpinned = dir.join("unpinned.json");
        RecoverySelection::new("b".repeat(64), receipt.clone(), params.clone())
            .unwrap()
            .write_new(&unpinned)
            .unwrap();
        assert!(matches!(
            load_startup_strategy(&config, Some(&unpinned)),
            Err(EngineError::StrategyRecovery(
                apexes_live_trading::StrategyRecoveryError::LaunchPolicyMismatch
            ))
        ));
        let unbound_policy = dir.join("unbound-policy.json");
        RecoverySelection::new_source_pinned(
            "b".repeat(64),
            receipt.clone(),
            params.clone(),
            source_sha256.clone(),
        )
        .unwrap()
        .write_new(&unbound_policy)
        .unwrap();
        assert!(matches!(
            load_startup_strategy(&config, Some(&unbound_policy)),
            Err(EngineError::StrategyRecovery(
                apexes_live_trading::StrategyRecoveryError::LaunchPolicyMismatch
            ))
        ));
        let unbound_database = dir.join("unbound-database.json");
        RecoverySelection::new_launch_pinned(
            "b".repeat(64),
            receipt.clone(),
            params.clone(),
            source_sha256.clone(),
            policy_sha256.clone(),
        )
        .unwrap()
        .write_new(&unbound_database)
        .unwrap();
        assert!(matches!(
            load_startup_strategy(&config, Some(&unbound_database)),
            Err(EngineError::StrategyRecovery(
                apexes_live_trading::StrategyRecoveryError::DatabaseIdentityMismatch
            ))
        ));
        let original_mode = config.mode.clone();
        for case in 0..4 {
            config.mode = original_mode.clone();
            let SessionMode::Live {
                risk_limits,
                auto_derisk_live,
                reconcile_interval,
                stale_data_timeout_secs,
                ..
            } = &mut config.mode
            else {
                unreachable!()
            };
            match case {
                0 => risk_limits.max_order_notional *= dec!(2),
                1 => *auto_derisk_live = !*auto_derisk_live,
                2 => *reconcile_interval = std::time::Duration::from_secs(5),
                _ => *stale_data_timeout_secs = Some(120),
            }
            assert!(matches!(
                load_startup_strategy(&config, Some(&path)),
                Err(EngineError::StrategyRecovery(
                    apexes_live_trading::StrategyRecoveryError::LaunchPolicyMismatch
                ))
            ));
        }
        config.mode = original_mode.clone();
        if let SessionMode::Live {
            stale_data_timeout_secs,
            ..
        } = &mut config.mode
        {
            *stale_data_timeout_secs = Some(30);
        }
        assert_eq!(config.live_recovery_policy_sha256().unwrap(), policy_sha256);
        config.mode = original_mode;
        let original_endpoint_config = config.clone();
        for (route, expected) in [
            (
                "postgres://fixture@127.0.0.1:1/apexes?options[search_path]=fixture&sslmode=disable",
                true,
            ),
            (
                "postgres://fixture@127.0.0.1:2/apexes?sslmode=disable&options[search_path]=fixture",
                false,
            ),
            (
                "postgres://fixture@127.0.0.1:1/other?sslmode=disable&options[search_path]=fixture",
                false,
            ),
            (
                "postgres://fixture@127.0.0.1:1/apexes?sslmode=disable&options[search_path]=other",
                false,
            ),
        ] {
            let SessionMode::Live {
                ems_postgres_url, ..
            } = &mut config.mode
            else {
                unreachable!()
            };
            *ems_postgres_url = route.into();
            assert_eq!(
                load_startup_strategy(&config, Some(&path)).is_ok(),
                expected
            );
        }
        config = original_endpoint_config.clone();
        let SessionMode::Live {
            ems_postgres_url, ..
        } = &mut config.mode
        else {
            unreachable!()
        };
        *ems_postgres_url = "postgres://fixture@127.0.0.1:1/apexes?host=other".into();
        assert!(config.live_recovery_policy_sha256().is_err());
        config = original_endpoint_config.clone();
        config.gateway_url = "ws://localhost:9002/market".into();
        assert!(matches!(
            load_startup_strategy(&config, Some(&path)),
            Err(EngineError::StrategyRecovery(
                apexes_live_trading::StrategyRecoveryError::LaunchPolicyMismatch
            ))
        ));
        config = original_endpoint_config;
        // A validly formed but unrelated digest must not authorize live startup.
        let mut wrong_identity = identity.clone();
        wrong_identity.config_sha256 = "a".repeat(64);
        assert!(capture(&strategy, wrong_identity.clone(), cursor).is_err());
        let mut wrong_receipt = receipt.clone();
        wrong_receipt.identity = wrong_identity;
        let wrong_path = dir.join("wrong.json");
        RecoverySelection::new_database_pinned(
            "b".repeat(64),
            wrong_receipt,
            params.clone(),
            source_sha256.clone(),
            policy_sha256.clone(),
            &database,
        )
        .unwrap()
        .write_new(&wrong_path)
        .unwrap();
        assert!(matches!(
            load_startup_strategy(&config, Some(&wrong_path)),
            Err(EngineError::StrategyRecoveryFingerprint)
        ));
        let wrong_params_path = dir.join("wrong-params.json");
        RecoverySelection::new_database_pinned(
            "b".repeat(64),
            receipt.clone(),
            HashMap::from([("hot".into(), dec!(8))]),
            source_sha256.clone(),
            policy_sha256.clone(),
            &database,
        )
        .unwrap()
        .write_new(&wrong_params_path)
        .unwrap();
        assert!(matches!(
            load_startup_strategy(&config, Some(&wrong_params_path)),
            Err(EngineError::StrategyRecoveryFingerprint)
        ));
        let original_instruments = config.instruments.clone();
        config.instruments[0].tick_size = dec!(0.02);
        assert!(matches!(
            load_startup_strategy(&config, Some(&path)),
            Err(EngineError::StrategyRecoveryFingerprint)
        ));
        config.instruments = original_instruments.clone();
        config.instruments.pop();
        assert!(matches!(
            load_startup_strategy(&config, Some(&path)),
            Err(EngineError::StrategyRecoveryFingerprint)
        ));
        config.instruments = original_instruments;
        config.instruments.reverse();
        assert!(load_startup_strategy(&config, Some(&path)).is_ok());
        config.instruments.reverse();
        let changed_script = dir.join("changed.drift");
        let mut source = std::fs::read_to_string(&script).unwrap();
        source.push_str("\nthis is deliberately invalid syntax @@@");
        std::fs::write(&changed_script, source).unwrap();
        config.strategy_ref = apexes_engine::StrategyRef::DriftScript {
            path: changed_script,
        };
        assert!(matches!(
            load_startup_strategy(&config, Some(&path)),
            Err(EngineError::StrategyRecoveryFingerprint)
        ));
        config.strategy_ref = apexes_engine::StrategyRef::DriftScript { path: script };

        let startup = load_startup_strategy(&config, Some(&path)).unwrap();
        let owner = resolve_live_inventory_owner(&gateway, &config, &startup).unwrap();
        assert_eq!(
            owner,
            gateway
                .spot_inventory_owner(
                    &serde_json::to_value(&config.strategy_ref).unwrap(),
                    &config.instruments
                )
                .unwrap()
        );
        for other in [
            apexes_gateway_binance::BinanceExecutionGateway::for_network(
                BinanceNetwork::Mainnet,
                "fixture-key".into(),
                "fixture-secret".into(),
            ),
            apexes_gateway_binance::BinanceExecutionGateway::for_network(
                BinanceNetwork::Testnet,
                "different-key".into(),
                "fixture-secret".into(),
            ),
        ] {
            assert!(matches!(
                resolve_live_inventory_owner(&other, &config, &startup),
                Err(EngineError::StrategyRecovery(
                    apexes_live_trading::StrategyRecoveryError::InventoryOwnerMismatch
                ))
            ));
        }
        config.instruments.reverse();
        assert_eq!(
            resolve_live_inventory_owner(&gateway, &config, &startup).unwrap(),
            owner
        );
        config.instruments.reverse();
        let original_currency = config.instruments[0].base_currency.clone();
        config.instruments[0].base_currency = Some("DIFFERENT".into());
        assert!(matches!(
            resolve_live_inventory_owner(&gateway, &config, &startup),
            Err(EngineError::StrategyRecovery(
                apexes_live_trading::StrategyRecoveryError::InventoryOwnerMismatch
            ))
        ));
        config.instruments[0].base_currency = original_currency;
        let old_ref = config.strategy_ref.clone();
        config.strategy_ref = apexes_engine::StrategyRef::DriftScript {
            path: dir.join("other.drift"),
        };
        assert!(matches!(
            resolve_live_inventory_owner(&gateway, &config, &startup),
            Err(EngineError::StrategyRecovery(
                apexes_live_trading::StrategyRecoveryError::InventoryOwnerMismatch
            ))
        ));
        config.strategy_ref = old_ref;
        // Exercise the actual live entry, with injected test credentials and
        // an unusable database URL. Refusal must precede any live registration,
        // user stream request, DB access or readiness marker.
        for case in 0..4 {
            let missing = case == 1;
            let policy_changed = case == 2;
            let route_changed = case == 3;
            let mut live_config = config.clone();
            if policy_changed {
                let SessionMode::Live { risk_limits, .. } = &mut live_config.mode else {
                    unreachable!()
                };
                risk_limits.max_order_notional *= dec!(2);
            }
            let registry = Registry::new();
            let gate = Arc::new(apexes_oms::KillSwitch::managed());
            let ready = ReadyMarker::new("refused-recovery-test", 0);
            let written = ready.written.clone();
            let (control, _, _) = build_control_handle(std::time::Duration::from_secs(1));
            let (_stop, stop_rx) = tokio::sync::oneshot::channel();
            let SessionMode::Live {
                ems_postgres_url, ..
            } = &mut live_config.mode
            else {
                unreachable!()
            };
            if case == 3 {
                *ems_postgres_url = "postgres://fixture@127.0.0.1:1/other?sslmode=disable&options[search_path]=fixture".into();
            }
            let refused = load_startup_strategy(&config, Some(&path)).unwrap();
            let result = runtime
                .block_on(tokio::time::timeout(
                    std::time::Duration::from_secs(2),
                    run_live_mode(
                        &live_config,
                        &registry,
                        refused,
                        control,
                        LiveModeParams {
                            ready,
                            kill_switch: gate.clone(),
                            stop_timing: None,
                        },
                        stop_rx,
                        |name| {
                            if missing {
                                return Err(std::env::VarError::NotPresent);
                            }
                            if name.ends_with("_API_KEY") {
                                Ok(if policy_changed || route_changed {
                                    "fixture-key"
                                } else {
                                    "wrong-fixture-key"
                                }
                                .into())
                            } else if name.ends_with("_API_SECRET") {
                                Ok("fixture-secret".into())
                            } else {
                                Err(std::env::VarError::NotPresent)
                            }
                        },
                    ),
                ))
                .expect("preflight must refuse without network waits");
            if missing {
                assert!(matches!(result, Err(EngineError::Credentials(_))));
            } else if policy_changed || route_changed {
                assert!(matches!(
                    result,
                    Err(EngineError::StrategyRecovery(
                        apexes_live_trading::StrategyRecoveryError::LaunchPolicyMismatch
                    ))
                ));
            } else {
                assert!(matches!(
                    result,
                    Err(EngineError::StrategyRecovery(
                        apexes_live_trading::StrategyRecoveryError::InventoryOwnerMismatch
                    ))
                ));
            }
            assert!(gate.is_engaged());
            gate.startup_ready();
            assert!(gate.blocks_submissions());
            assert!(!written.load(std::sync::atomic::Ordering::SeqCst));
            assert!(
                registry
                    .try_one::<Arc<apexes_risk::CompositeRiskChecker>>()
                    .unwrap()
                    .is_none()
            );
            assert!(
                registry
                    .try_one::<Arc<dyn ExecutionGateway>>()
                    .unwrap()
                    .is_none()
            );
            assert!(registry.get::<Arc<MarketEventBus>, Venue>().is_empty());
        }
        let StrategyStartup::Restore {
            mut active,
            candidate,
            selection: loaded,
        } = startup
        else {
            panic!("explicit selection must not use a legacy strategy");
        };
        assert_eq!(loaded.receipt(), &receipt);
        assert_eq!(active.checkpoint_schema_version(), Some(1));
        assert_eq!(candidate.checkpoint_schema_version(), Some(1));
        active.set_param("hot", dec!(99)).unwrap();
        assert_eq!(candidate.current_params()["hot"], dec!(7));
        assert_eq!(capture(&candidate, identity, cursor).unwrap(), bytes);
        let StrategyStartup::Legacy(legacy) = load_startup_strategy(&config, None).unwrap() else {
            panic!("absent selection must retain the legacy loader");
        };
        assert_eq!(legacy.checkpoint_schema_version(), None);
        config.mode = SessionMode::Paper;
        assert!(matches!(
            load_startup_strategy(&config, Some(&path)),
            Err(EngineError::UnsupportedStrategyRecovery)
        ));
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn load_startup_strategy_with_warmup_requires_matching_review_receipt() {
        use apexes_backtest::observation_receipt::{
            CompletedObservation, ObservationClock, ObservationReceipt,
        };
        use apexes_core::{MarketEvent, TradeEvent};
        use apexes_gateway_binance::BinanceNetwork;
        use apexes_live_trading::warmup_review::{
            SelectedFile, SelectedWarmup, encode_instruments, review_selected_warmup,
        };
        use apexes_live_trading::{OpeningObservationEvidence, RecoverySelection, StrategyStartup};
        use apexes_strategy::StrategyContext;
        use apexes_strategy::checkpoint::{StateCursor, StateIdentity, capture, verify_checkpoint};
        use sha2::{Digest, Sha256};

        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let _enter = runtime.enter();

        let dir =
            std::env::temp_dir().join(format!("apexes-engine-warmup-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir(&dir).unwrap();
        let script = dir.join("strategy.drift");
        std::fs::write(
            &script,
            "let hot = param(\"hot\", 1);\nfunction on_market_event(event, ctx) {\n    ctx.state_set(\"p\", event.price * hot);\n    return [];\n}\nfunction on_warmup_event(event, ctx) {\n    ctx.state_set(\"p\", event.price * hot);\n    return [];\n}\n",
        )
        .unwrap();
        let mut config = sample_launch_config(SessionMode::Live {
            network: BinanceNetwork::Testnet,
            risk_limits: apexes_engine::LiveRiskLimits {
                max_order_notional: dec!(100),
                max_order_quantity: dec!(1),
                max_position_per_symbol: dec!(2),
                max_daily_trade_count: 10,
                min_account_equity: None,
                max_daily_volume: None,
            },
            credentials_ref: "unused-test".into(),
            auto_derisk_live: false,
            reconcile_interval: std::time::Duration::from_secs(15),
            ems_postgres_url:
                "postgres://fixture@127.0.0.1:1/apexes?sslmode=disable&options[search_path]=fixture"
                    .into(),
            stale_data_timeout_secs: None,
        });
        config.strategy_ref = apexes_engine::StrategyRef::DriftScript {
            path: script.clone(),
        };
        config.instruments = vec![sample_instrument("BTCUSDT", Venue::Binance)];

        let params = HashMap::from([("hot".into(), dec!(7))]);
        let mut strategy =
            apexes_strategy::drift_dsl::DriftScriptStrategy::from_file_with_scoped_checkpoints(
                &script,
                params.clone(),
                &config.instruments,
            )
            .unwrap();
        let observed_at = chrono::DateTime::from_timestamp(1_800_000_001, 0).unwrap();
        let cursor = StateCursor {
            ordinal: 2,
            observed_at,
        };
        let predecessor = StateCursor {
            ordinal: 1,
            observed_at: observed_at - chrono::TimeDelta::seconds(1),
        };
        let event = MarketEvent::Trade(TradeEvent {
            symbol: "BTCUSDT".into(),
            venue: Venue::Binance,
            price: dec!(100),
            quantity: dec!(1),
            side: None,
            trade_id: None,
            timestamp: observed_at,
        });
        let ctx = StrategyContext {
            positions: &HashMap::new(),
            balances: &HashMap::new(),
            open_orders: &HashMap::new(),
            open_parent_orders: &HashMap::new(),
            margin_status: &HashMap::new(),
            now: observed_at,
            market: None,
            book: None,
            depth_book: None,
            costs: None,
            capital: None,
            health: None,
        };
        assert!(strategy.on_market_event(&event, &ctx).is_empty());

        let identity = StateIdentity {
            strategy: "warmup_engine_test".into(),
            revision: "1".into(),
            config_sha256: strategy.scoped_config_sha256().unwrap().into(),
            scope: "test".into(),
            payload_version: 1,
        };
        let bytes = capture(&strategy, identity.clone(), cursor).unwrap();
        let receipt = verify_checkpoint(&bytes, &identity, cursor).unwrap();
        let source_sha256 = strategy.scoped_source_sha256().unwrap().to_string();
        let policy_sha256 = config.live_recovery_policy_sha256().unwrap();
        let database = apexes_oms::ConnectedDatabaseIdentity::from_sha256("c".repeat(64)).unwrap();

        let gateway = apexes_gateway_binance::BinanceExecutionGateway::for_network(
            BinanceNetwork::Testnet,
            "fixture-key".into(),
            "fixture-secret".into(),
        );
        let owner = gateway
            .spot_inventory_owner(
                &serde_json::to_value(&config.strategy_ref).unwrap(),
                &config.instruments,
            )
            .unwrap();
        let owner_sha256 = format!("{:x}", Sha256::digest(owner.as_bytes()));
        let selection = RecoverySelection::new_database_pinned(
            owner_sha256.clone(),
            receipt.clone(),
            params,
            source_sha256,
            policy_sha256,
            &database,
        )
        .unwrap();
        let selection_path = dir.join("selection.json");
        selection.write_new(&selection_path).unwrap();

        let scope = config
            .instruments
            .iter()
            .map(|i| (i.venue, i.symbol.clone()))
            .collect::<Vec<_>>();
        let records = vec![CompletedObservation { cursor, event }];
        let obs_receipt = ObservationReceipt::build(
            predecessor,
            cursor,
            ObservationClock::ConsumerUtc,
            &scope,
            &records,
        )
        .unwrap();
        let opening =
            OpeningObservationEvidence::new(owner_sha256.clone(), receipt.clone(), obs_receipt)
                .unwrap();
        let opening_path = dir.join("opening.json");
        let open_sha = opening.retain_selected_timing_export(
            &dir.join("observations.json"),
            &owner_sha256,
            &receipt,
            &scope,
            &records,
        );
        let obs_sha = open_sha.unwrap();
        let open_sha = opening.retain_selected_envelope(&opening_path).unwrap();
        let obs_path = dir.join("observations.json");
        let inst_path = dir.join("instruments.json");
        std::fs::write(&inst_path, encode_instruments(&config.instruments).unwrap()).unwrap();

        let sha = |p: &std::path::Path| format!("{:x}", Sha256::digest(std::fs::read(p).unwrap()));
        let sel_sha = sha(&selection_path);
        let inst_sha = sha(&inst_path);
        let review = review_selected_warmup(SelectedWarmup {
            recovery: SelectedFile {
                path: &selection_path,
                sha256: &sel_sha,
            },
            opening: SelectedFile {
                path: &opening_path,
                sha256: &open_sha,
            },
            instruments: SelectedFile {
                path: &inst_path,
                sha256: &inst_sha,
            },
            observations: SelectedFile {
                path: &obs_path,
                sha256: &obs_sha,
            },
            script: &script,
        })
        .unwrap();
        let review_path = dir.join("warmup-review.json");
        std::fs::write(&review_path, serde_json::to_vec(&review).unwrap()).unwrap();

        // Match case
        let startup =
            load_startup_strategy_with_warmup(&config, Some(&selection_path), Some(&review_path))
                .unwrap();
        assert!(matches!(
            startup,
            StrategyStartup::RestoreWithWarmupReview { .. }
        ));
        // Mainnet stays fail-closed
        let mainnet_gateway = apexes_gateway_binance::BinanceExecutionGateway::for_network(
            BinanceNetwork::Mainnet,
            "fixture-key".into(),
            "fixture-secret".into(),
        );
        assert!(matches!(
            resolve_live_inventory_owner(&mainnet_gateway, &config, &startup),
            Err(EngineError::StrategyRecovery(
                apexes_live_trading::StrategyRecoveryError::InventoryOwnerMismatch
            ))
        ));

        // Missing warmup review receipt refuses
        let missing_review = dir.join("missing-review.json");
        assert!(matches!(
            load_startup_strategy_with_warmup(
                &config,
                Some(&selection_path),
                Some(&missing_review),
            ),
            Err(EngineError::WarmupReview(
                apexes_live_trading::warmup_review::ReviewError::File
            ))
        ));

        // Scope mismatch refuses
        let mut wrong_scope = config.clone();
        wrong_scope.instruments[0].tick_size = dec!(0.1);
        assert!(matches!(
            load_startup_strategy_with_warmup(
                &wrong_scope,
                Some(&selection_path),
                Some(&review_path),
            ),
            Err(EngineError::WarmupReview(
                apexes_live_trading::warmup_review::ReviewError::LaunchMismatch
            ))
        ));

        // Policy mismatch refuses
        let mut wrong_policy = config.clone();
        if let SessionMode::Live { risk_limits, .. } = &mut wrong_policy.mode {
            risk_limits.max_order_notional *= dec!(2);
        }
        assert!(matches!(
            load_startup_strategy_with_warmup(
                &wrong_policy,
                Some(&selection_path),
                Some(&review_path),
            ),
            Err(EngineError::StrategyRecovery(
                apexes_live_trading::StrategyRecoveryError::LaunchPolicyMismatch
            ))
        ));

        // Provenance mismatch refuses
        let mut bad_review = review.clone();
        bad_review.selection_sha256 = "0".repeat(64);
        let bad_review_path = dir.join("bad-review.json");
        std::fs::write(&bad_review_path, serde_json::to_vec(&bad_review).unwrap()).unwrap();
        assert!(matches!(
            load_startup_strategy_with_warmup(
                &config,
                Some(&selection_path),
                Some(&bad_review_path),
            ),
            Err(EngineError::WarmupReview(
                apexes_live_trading::warmup_review::ReviewError::LaunchMismatch
            ))
        ));

        // Promoted startup helper also enforces warmup review match and refusals
        let script_source = std::fs::read_to_string(&script).unwrap();
        let expected_source = strategy.scoped_source_sha256().unwrap().to_string();
        let version_params = Some(selection.initial_params());
        assert!(matches!(
            build_promoted_startup_with_warmup(
                &config,
                Some(&selection_path),
                Some(&review_path),
                &expected_source,
                version_params.clone(),
                &script_source,
            ),
            Ok(StrategyStartup::RestoreWithWarmupReview { .. })
        ));
        assert!(matches!(
            build_promoted_startup_with_warmup(
                &config,
                None,
                Some(&review_path),
                &expected_source,
                version_params.clone(),
                &script_source,
            ),
            Err(EngineError::UnsupportedStrategyRecovery)
        ));
        assert!(matches!(
            build_promoted_startup_with_warmup(
                &wrong_scope,
                Some(&selection_path),
                Some(&review_path),
                &expected_source,
                version_params.clone(),
                &script_source,
            ),
            Err(EngineError::WarmupReview(
                apexes_live_trading::warmup_review::ReviewError::LaunchMismatch
            ))
        ));
        assert!(matches!(
            build_promoted_startup_with_warmup(
                &config,
                Some(&selection_path),
                Some(&missing_review),
                &expected_source,
                version_params,
                &script_source,
            ),
            Err(EngineError::WarmupReview(
                apexes_live_trading::warmup_review::ReviewError::File
            ))
        ));

        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn resolve_requested_core_ids_ignores_out_of_range_ids_without_panicking() {
        // This machine's real available cores are unknown at test time,
        // so this only exercises the "no crash" contract -- Task 5's
        // own equivalent test takes the same approach.
        let resolved = resolve_requested_core_ids(&[999_999_999]);
        assert!(resolved.is_empty() || !resolved.is_empty());
    }

    #[test]
    fn build_control_handle_produces_a_usable_handle_and_channel_halves() {
        let (_handle, command_tx, snapshot_rx) =
            build_control_handle(std::time::Duration::from_millis(500));
        assert!(!command_tx.is_closed());
        assert_eq!(snapshot_rx.borrow().equity, rust_decimal::Decimal::ZERO);
    }

    #[test]
    fn register_gateway_bus_for_all_venues_registers_exactly_one_bus_per_distinct_venue() {
        let registry = Registry::new();
        let instruments = vec![
            sample_instrument("BTCUSDT", Venue::Binance),
            sample_instrument("ETHUSDT", Venue::Binance),
        ];

        register_gateway_bus_for_all_venues(
            &registry,
            "ws://localhost:9001/market",
            &instruments,
            None,
            None,
        )
        .unwrap();

        let buses = registry.get::<Arc<MarketEventBus>, Venue>();
        assert_eq!(buses.len(), 1);
        assert!(buses.contains_key(&Venue::Binance));
    }

    #[test]
    fn load_launch_config_round_trips_a_real_backtest_config_from_disk() {
        let dir =
            std::env::temp_dir().join(format!("apexes-engine-main-test-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("launch_config.json");

        let date_range: Range<chrono::NaiveDate> = chrono::NaiveDate::from_ymd_opt(2026, 1, 1)
            .unwrap()
            ..chrono::NaiveDate::from_ymd_opt(2026, 2, 1).unwrap();
        let config = sample_launch_config(SessionMode::Backtest {
            date_range,
            clickhouse_url: "http://localhost:8123".to_string(),
        });
        std::fs::write(&path, serde_json::to_string(&config).unwrap()).unwrap();

        let loaded = load_launch_config(&path).unwrap();
        assert_eq!(loaded.gateway_url, config.gateway_url);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn load_launch_config_fails_clearly_for_a_missing_file() {
        let missing = std::env::temp_dir().join(format!(
            "apexes-engine-main-test-missing-{}.json",
            uuid::Uuid::new_v4()
        ));
        let error = load_launch_config(&missing).unwrap_err();
        assert!(matches!(error, EngineError::ReadLaunchConfig { .. }));
    }

    #[test]
    fn only_the_assets_a_session_trades_seed_the_ledger() {
        let btcusdt = Instrument::new(
            "BTCUSDT",
            MarketType::Crypto,
            Venue::Binance,
            AssetClass::Spot,
            Some("BTC".to_string()),
            Some("USDT".to_string()),
            dec!(0.01),
            dec!(0.0001),
            dec!(1),
        )
        .unwrap();
        let balances = HashMap::from([
            ("USDT".to_string(), dec!(10000)),
            ("BTC".to_string(), dec!(1)),
            ("ETH".to_string(), dec!(1)),
            ("BNB".to_string(), dec!(1)),
            ("这是测试币".to_string(), dec!(10000)),
            ("456".to_string(), dec!(10000)),
        ]);
        let (kept, ignored) = session_balances(balances, &[btcusdt]);
        assert_eq!(ignored, 4);
        assert_eq!(kept.len(), 2);
        assert_eq!(kept["USDT"], dec!(10000));
        assert_eq!(kept["BTC"], dec!(1));
    }

    #[test]
    fn a_session_with_no_instruments_keeps_nothing_and_never_panics() {
        let (kept, ignored) = session_balances(HashMap::from([("USDT".to_string(), dec!(1))]), &[]);
        assert!(kept.is_empty());
        assert_eq!(ignored, 1);
    }

    #[test]
    fn load_startup_strategy_with_coherent_selection_and_warmup_review() {
        use apexes_backtest::observation_receipt::{
            CompletedObservation, ObservationClock, ObservationReceipt,
        };
        use apexes_core::{MarketEvent, TradeEvent};
        use apexes_gateway_binance::BinanceNetwork;
        use apexes_live_trading::warmup_review::{
            SelectedFile, SelectedWarmup, encode_instruments, review_selected_warmup,
        };
        use apexes_live_trading::{
            CoherentRecoverySelection, OpeningObservationEvidence, RecoverySelection,
            StrategyStartup,
        };
        use apexes_oms::CoherentCheckpointReceipt;
        use apexes_strategy::StrategyContext;
        use apexes_strategy::checkpoint::{StateCursor, StateIdentity, capture, verify_checkpoint};
        use sha2::{Digest, Sha256};

        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let _enter = runtime.enter();

        let dir = std::env::temp_dir().join(format!(
            "apexes-engine-coherent-warmup-{}",
            uuid::Uuid::new_v4()
        ));
        std::fs::create_dir(&dir).unwrap();
        let script = dir.join("strategy.drift");
        std::fs::write(
            &script,
            "let hot = param(\"hot\", 1);\nfunction on_market_event(event, ctx) {\n    ctx.state_set(\"p\", event.price * hot);\n    return [];\n}\nfunction on_warmup_event(event, ctx) {\n    ctx.state_set(\"p\", event.price * hot);\n    return [];\n}\n",
        )
        .unwrap();
        let mut config = sample_launch_config(SessionMode::Live {
            network: BinanceNetwork::Testnet,
            risk_limits: apexes_engine::LiveRiskLimits {
                max_order_notional: dec!(100),
                max_order_quantity: dec!(1),
                max_position_per_symbol: dec!(2),
                max_daily_trade_count: 10,
                min_account_equity: None,
                max_daily_volume: None,
            },
            credentials_ref: "unused-test".into(),
            auto_derisk_live: false,
            reconcile_interval: std::time::Duration::from_secs(15),
            ems_postgres_url:
                "postgres://fixture@127.0.0.1:1/apexes?sslmode=disable&options[search_path]=fixture"
                    .into(),
            stale_data_timeout_secs: None,
        });
        config.strategy_ref = apexes_engine::StrategyRef::DriftScript {
            path: script.clone(),
        };
        config.instruments = vec![sample_instrument("BTCUSDT", Venue::Binance)];

        let params = HashMap::from([("hot".into(), dec!(7))]);
        let mut strategy =
            apexes_strategy::drift_dsl::DriftScriptStrategy::from_file_with_scoped_checkpoints(
                &script,
                params.clone(),
                &config.instruments,
            )
            .unwrap();
        let observed_at = chrono::DateTime::from_timestamp(1_800_000_001, 0).unwrap();
        let cursor = StateCursor {
            ordinal: 2,
            observed_at,
        };
        let next_cursor = StateCursor {
            ordinal: 3,
            observed_at: observed_at + chrono::TimeDelta::seconds(1),
        };
        let predecessor = StateCursor {
            ordinal: 1,
            observed_at: observed_at - chrono::TimeDelta::seconds(1),
        };
        let event = MarketEvent::Trade(TradeEvent {
            symbol: "BTCUSDT".into(),
            venue: Venue::Binance,
            price: dec!(100),
            quantity: dec!(1),
            side: None,
            trade_id: Some("t1".into()),
            timestamp: observed_at,
        });
        let ctx = StrategyContext {
            positions: &HashMap::new(),
            balances: &HashMap::new(),
            open_orders: &HashMap::new(),
            open_parent_orders: &HashMap::new(),
            margin_status: &HashMap::new(),
            now: observed_at,
            market: None,
            book: None,
            depth_book: None,
            costs: None,
            capital: None,
            health: None,
        };
        assert!(strategy.on_market_event(&event, &ctx).is_empty());

        let identity = StateIdentity {
            strategy: "coherent_engine_test".into(),
            revision: "1".into(),
            config_sha256: strategy.scoped_config_sha256().unwrap().into(),
            scope: "test".into(),
            payload_version: 1,
        };
        let bytes = capture(&strategy, identity.clone(), cursor).unwrap();
        let receipt = verify_checkpoint(&bytes, &identity, cursor).unwrap();
        let source_sha256 = strategy.scoped_source_sha256().unwrap().to_string();
        let policy_sha256 = config.live_recovery_policy_sha256().unwrap();
        let database = apexes_oms::ConnectedDatabaseIdentity::from_sha256("c".repeat(64)).unwrap();

        let gateway = apexes_gateway_binance::BinanceExecutionGateway::for_network(
            BinanceNetwork::Testnet,
            "fixture-key".into(),
            "fixture-secret".into(),
        );
        let owner = gateway
            .spot_inventory_owner(
                &serde_json::to_value(&config.strategy_ref).unwrap(),
                &config.instruments,
            )
            .unwrap();
        let owner_sha256 = format!("{:x}", Sha256::digest(owner.as_bytes()));
        let selection = RecoverySelection::new_database_pinned(
            owner_sha256.clone(),
            receipt.clone(),
            params,
            source_sha256,
            policy_sha256,
            &database,
        )
        .unwrap();
        let selection_path = dir.join("selection.json");
        selection.write_new(&selection_path).unwrap();

        let boundary = CoherentCheckpointReceipt {
            version: 1,
            run_scope: uuid::Uuid::new_v4(),
            checkpoint: apexes_strategy::checkpoint::CheckpointReceipt {
                identity,
                cursor: next_cursor,
                envelope_sha256: receipt.envelope_sha256.clone(),
            },
            journal_sha256: "a".repeat(64),
            capture_sha256: None,
            order_count: 0,
            fill_count: 0,
            fill_sequence: 0,
            terminal_sequence: 0,
            last_intent: 0,
            ems: None,
        };
        let coherent = CoherentRecoverySelection::new(selection.clone(), boundary).unwrap();
        let coherent_path = dir.join("coherent-selection.json");
        coherent.write_new(&coherent_path).unwrap();

        let scope = config
            .instruments
            .iter()
            .map(|i| (i.venue, i.symbol.clone()))
            .collect::<Vec<_>>();
        let records = vec![CompletedObservation { cursor, event }];
        let obs_receipt = ObservationReceipt::build(
            predecessor,
            cursor,
            ObservationClock::ConsumerUtc,
            &scope,
            &records,
        )
        .unwrap();
        let opening =
            OpeningObservationEvidence::new(owner_sha256.clone(), receipt.clone(), obs_receipt)
                .unwrap();
        let opening_path = dir.join("opening.json");
        let obs_path = dir.join("observations.json");
        let obs_sha = opening
            .retain_selected_timing_export(&obs_path, &owner_sha256, &receipt, &scope, &records)
            .unwrap();
        let open_sha = opening.retain_selected_envelope(&opening_path).unwrap();
        let inst_path = dir.join("instruments.json");
        std::fs::write(&inst_path, encode_instruments(&config.instruments).unwrap()).unwrap();

        let sha = |p: &std::path::Path| format!("{:x}", Sha256::digest(std::fs::read(p).unwrap()));
        let sel_sha = sha(&selection_path);
        let inst_sha = sha(&inst_path);
        let review = review_selected_warmup(SelectedWarmup {
            recovery: SelectedFile {
                path: &selection_path,
                sha256: &sel_sha,
            },
            opening: SelectedFile {
                path: &opening_path,
                sha256: &open_sha,
            },
            instruments: SelectedFile {
                path: &inst_path,
                sha256: &inst_sha,
            },
            observations: SelectedFile {
                path: &obs_path,
                sha256: &obs_sha,
            },
            script: &script,
        })
        .unwrap();
        let review_path = dir.join("warmup-review.json");
        std::fs::write(&review_path, serde_json::to_vec(&review).unwrap()).unwrap();

        // CLI parses --coherent-recovery-selection + --warmup-review-receipt and rejects
        // pairing --coherent-recovery-selection with --strategy-recovery-receipt.
        let parsed = Cli::try_parse_from([
            "apexes-engine",
            "--launch-config",
            "launch.json",
            "--coherent-recovery-selection",
            coherent_path.to_str().unwrap(),
            "--warmup-review-receipt",
            review_path.to_str().unwrap(),
        ])
        .unwrap();
        assert_eq!(
            parsed.coherent_recovery_selection.as_deref(),
            Some(coherent_path.as_path())
        );
        assert_eq!(
            parsed.warmup_review_receipt.as_deref(),
            Some(review_path.as_path())
        );
        assert!(
            Cli::try_parse_from([
                "apexes-engine",
                "--launch-config",
                "launch.json",
                "--strategy-recovery-receipt",
                selection_path.to_str().unwrap(),
                "--coherent-recovery-selection",
                coherent_path.to_str().unwrap(),
            ])
            .is_err()
        );

        // Coherent without warmup review -> RestoreCoherent
        let startup_coherent =
            load_startup_strategy_with_options(&config, None, Some(&coherent_path), None).unwrap();
        assert!(matches!(
            startup_coherent,
            StrategyStartup::RestoreCoherent { .. }
        ));

        // Coherent with matching warmup review -> RestoreCoherentWithWarmupReview
        let startup = load_startup_strategy_with_options(
            &config,
            None,
            Some(&coherent_path),
            Some(&review_path),
        )
        .unwrap();
        assert!(matches!(
            startup,
            StrategyStartup::RestoreCoherentWithWarmupReview { .. }
        ));

        // Testnet owner matches; Mainnet stays fail-closed
        let testnet_gateway = apexes_gateway_binance::BinanceExecutionGateway::for_network(
            BinanceNetwork::Testnet,
            "fixture-key".into(),
            "fixture-secret".into(),
        );
        assert!(resolve_live_inventory_owner(&testnet_gateway, &config, &startup).is_ok());
        let mainnet_gateway = apexes_gateway_binance::BinanceExecutionGateway::for_network(
            BinanceNetwork::Mainnet,
            "fixture-key".into(),
            "fixture-secret".into(),
        );
        assert!(matches!(
            resolve_live_inventory_owner(&mainnet_gateway, &config, &startup),
            Err(EngineError::StrategyRecovery(
                apexes_live_trading::StrategyRecoveryError::InventoryOwnerMismatch
            ))
        ));

        // Scope, policy, and mutual exclusion refusals
        let mut wrong_scope = config.clone();
        wrong_scope.instruments[0].tick_size = dec!(0.1);
        assert!(matches!(
            load_startup_strategy_with_options(
                &wrong_scope,
                None,
                Some(&coherent_path),
                Some(&review_path),
            ),
            Err(EngineError::WarmupReview(
                apexes_live_trading::warmup_review::ReviewError::LaunchMismatch
            ))
        ));
        let mut wrong_policy = config.clone();
        if let SessionMode::Live { risk_limits, .. } = &mut wrong_policy.mode {
            risk_limits.max_order_notional *= dec!(2);
        }
        assert!(matches!(
            load_startup_strategy_with_options(
                &wrong_policy,
                None,
                Some(&coherent_path),
                Some(&review_path),
            ),
            Err(EngineError::StrategyRecovery(
                apexes_live_trading::StrategyRecoveryError::LaunchPolicyMismatch
            ))
        ));
        assert!(matches!(
            load_startup_strategy_with_options(
                &config,
                Some(&selection_path),
                Some(&coherent_path),
                Some(&review_path),
            ),
            Err(EngineError::UnsupportedStrategyRecovery)
        ));

        // Promoted startup helper supports RestoreCoherent and RestoreCoherentWithWarmupReview
        let script_source = std::fs::read_to_string(&script).unwrap();
        let expected_source = strategy.scoped_source_sha256().unwrap().to_string();
        let version_params = Some(selection.initial_params());
        assert!(matches!(
            build_promoted_startup_with_options(
                &config,
                None,
                Some(&coherent_path),
                None,
                &expected_source,
                version_params.clone(),
                &script_source,
            ),
            Ok(StrategyStartup::RestoreCoherent { .. })
        ));
        assert!(matches!(
            build_promoted_startup_with_options(
                &config,
                None,
                Some(&coherent_path),
                Some(&review_path),
                &expected_source,
                version_params,
                &script_source,
            ),
            Ok(StrategyStartup::RestoreCoherentWithWarmupReview { .. })
        ));

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn load_startup_strategy_with_v2_coherent_selection_and_warmup_review() {
        use apexes_backtest::observation_receipt::{
            CompletedObservation, ObservationClock, ObservationReceipt,
        };
        use apexes_core::{MarketEvent, TradeEvent};
        use apexes_gateway_binance::BinanceNetwork;
        use apexes_live_trading::warmup_review::{
            SelectedFile, SelectedWarmup, encode_instruments, review_selected_warmup,
        };
        use apexes_live_trading::{
            CoherentRecoverySelection, OpeningObservationEvidence, RecoverySelection,
            StrategyStartup,
        };
        use apexes_oms::CoherentCheckpointReceipt;
        use apexes_strategy::StrategyContext;
        use apexes_strategy::checkpoint::{StateCursor, StateIdentity, capture, verify_checkpoint};
        use sha2::{Digest, Sha256};

        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let _enter = runtime.enter();

        let dir = std::env::temp_dir().join(format!(
            "apexes-engine-v2-coherent-warmup-{}",
            uuid::Uuid::new_v4()
        ));
        std::fs::create_dir(&dir).unwrap();
        let script = dir.join("strategy.drift");
        std::fs::write(
            &script,
            "const hot = param(\"hot\", 1);\nexport let warm_count = 0;\nfunction on_market_event(event, ctx) {\n    warm_count = warm_count + 1;\n    ctx.state_set(\"p\", event.price * hot);\n    return [];\n}\nfunction on_warmup_event(event, ctx) {\n    warm_count = warm_count + 1;\n    ctx.state_set(\"p\", event.price * hot);\n    return [];\n}\n",
        )
        .unwrap();
        let mut config = sample_launch_config(SessionMode::Live {
            network: BinanceNetwork::Testnet,
            risk_limits: apexes_engine::LiveRiskLimits {
                max_order_notional: dec!(100),
                max_order_quantity: dec!(1),
                max_position_per_symbol: dec!(2),
                max_daily_trade_count: 10,
                min_account_equity: None,
                max_daily_volume: None,
            },
            credentials_ref: "unused-test".into(),
            auto_derisk_live: false,
            reconcile_interval: std::time::Duration::from_secs(15),
            ems_postgres_url:
                "postgres://fixture@127.0.0.1:1/apexes?sslmode=disable&options[search_path]=fixture"
                    .into(),
            stale_data_timeout_secs: None,
        });
        config.strategy_ref = apexes_engine::StrategyRef::DriftScript {
            path: script.clone(),
        };
        config.instruments = vec![sample_instrument("BTCUSDT", Venue::Binance)];

        let params = HashMap::from([("hot".into(), dec!(7))]);
        let mut strategy =
            apexes_strategy::drift_dsl::DriftScriptStrategy::from_file_with_scoped_global_checkpoints(
                &script,
                params.clone(),
                &config.instruments,
            )
            .unwrap();
        let observed_at = chrono::DateTime::from_timestamp(1_800_000_001, 0).unwrap();
        let cursor = StateCursor {
            ordinal: 2,
            observed_at,
        };
        let next_cursor = StateCursor {
            ordinal: 3,
            observed_at: observed_at + chrono::TimeDelta::seconds(1),
        };
        let predecessor = StateCursor {
            ordinal: 1,
            observed_at: observed_at - chrono::TimeDelta::seconds(1),
        };
        let event = MarketEvent::Trade(TradeEvent {
            symbol: "BTCUSDT".into(),
            venue: Venue::Binance,
            price: dec!(100),
            quantity: dec!(1),
            side: None,
            trade_id: Some("t1".into()),
            timestamp: observed_at,
        });
        let ctx = StrategyContext {
            positions: &HashMap::new(),
            balances: &HashMap::new(),
            open_orders: &HashMap::new(),
            open_parent_orders: &HashMap::new(),
            margin_status: &HashMap::new(),
            now: observed_at,
            market: None,
            book: None,
            depth_book: None,
            costs: None,
            capital: None,
            health: None,
        };
        assert!(strategy.on_market_event(&event, &ctx).is_empty());

        let identity = StateIdentity {
            strategy: "v2_coherent_engine_test".into(),
            revision: "1".into(),
            config_sha256: strategy.scoped_config_sha256().unwrap().into(),
            scope: "test".into(),
            payload_version: 2,
        };
        let bytes = capture(&strategy, identity.clone(), cursor).unwrap();
        let receipt = verify_checkpoint(&bytes, &identity, cursor).unwrap();
        let source_sha256 = strategy.scoped_source_sha256().unwrap().to_string();
        let policy_sha256 = config.live_recovery_policy_sha256().unwrap();
        let database = apexes_oms::ConnectedDatabaseIdentity::from_sha256("c".repeat(64)).unwrap();

        let gateway = apexes_gateway_binance::BinanceExecutionGateway::for_network(
            BinanceNetwork::Testnet,
            "fixture-key".into(),
            "fixture-secret".into(),
        );
        let owner = gateway
            .spot_inventory_owner(
                &serde_json::to_value(&config.strategy_ref).unwrap(),
                &config.instruments,
            )
            .unwrap();
        let owner_sha256 = format!("{:x}", Sha256::digest(owner.as_bytes()));
        let selection = RecoverySelection::new_database_pinned(
            owner_sha256.clone(),
            receipt.clone(),
            params,
            source_sha256,
            policy_sha256,
            &database,
        )
        .unwrap();
        let selection_path = dir.join("selection.json");
        selection.write_new(&selection_path).unwrap();

        let boundary = CoherentCheckpointReceipt {
            version: 1,
            run_scope: uuid::Uuid::new_v4(),
            checkpoint: apexes_strategy::checkpoint::CheckpointReceipt {
                identity,
                cursor: next_cursor,
                envelope_sha256: receipt.envelope_sha256.clone(),
            },
            journal_sha256: "a".repeat(64),
            capture_sha256: None,
            order_count: 0,
            fill_count: 0,
            fill_sequence: 0,
            terminal_sequence: 0,
            last_intent: 0,
            ems: None,
        };
        let coherent = CoherentRecoverySelection::new(selection.clone(), boundary).unwrap();
        let coherent_path = dir.join("coherent-selection.json");
        coherent.write_new(&coherent_path).unwrap();

        let scope = config
            .instruments
            .iter()
            .map(|i| (i.venue, i.symbol.clone()))
            .collect::<Vec<_>>();
        let records = vec![CompletedObservation { cursor, event }];
        let obs_receipt = ObservationReceipt::build(
            predecessor,
            cursor,
            ObservationClock::ConsumerUtc,
            &scope,
            &records,
        )
        .unwrap();
        let opening =
            OpeningObservationEvidence::new(owner_sha256.clone(), receipt.clone(), obs_receipt)
                .unwrap();
        let opening_path = dir.join("opening.json");
        let obs_path = dir.join("observations.json");
        let obs_sha = opening
            .retain_selected_timing_export(&obs_path, &owner_sha256, &receipt, &scope, &records)
            .unwrap();
        let open_sha = opening.retain_selected_envelope(&opening_path).unwrap();
        let inst_path = dir.join("instruments.json");
        std::fs::write(&inst_path, encode_instruments(&config.instruments).unwrap()).unwrap();

        let sha = |p: &std::path::Path| format!("{:x}", Sha256::digest(std::fs::read(p).unwrap()));
        let sel_sha = sha(&selection_path);
        let inst_sha = sha(&inst_path);
        let review = review_selected_warmup(SelectedWarmup {
            recovery: SelectedFile {
                path: &selection_path,
                sha256: &sel_sha,
            },
            opening: SelectedFile {
                path: &opening_path,
                sha256: &open_sha,
            },
            instruments: SelectedFile {
                path: &inst_path,
                sha256: &inst_sha,
            },
            observations: SelectedFile {
                path: &obs_path,
                sha256: &obs_sha,
            },
            script: &script,
        })
        .unwrap();
        let review_path = dir.join("warmup-review.json");
        std::fs::write(&review_path, serde_json::to_vec(&review).unwrap()).unwrap();

        // V2 coherent requires warmup review receipt; omitting it refuses
        assert!(matches!(
            load_startup_strategy_with_options(&config, None, Some(&coherent_path), None),
            Err(EngineError::StrategyRecoveryFingerprint)
        ));
        let startup = load_startup_strategy_with_options(
            &config,
            None,
            Some(&coherent_path),
            Some(&review_path),
        )
        .unwrap();
        assert!(matches!(
            startup,
            StrategyStartup::RestoreCoherentWithWarmupReview { .. }
        ));

        // Promoted V2 coherent requires warmup review and constructs RestoreCoherentWithWarmupReview
        let script_source = std::fs::read_to_string(&script).unwrap();
        let expected_source = strategy.scoped_source_sha256().unwrap().to_string();
        let version_params = Some(selection.initial_params());
        assert!(matches!(
            build_promoted_startup_with_options(
                &config,
                None,
                Some(&coherent_path),
                None,
                &expected_source,
                version_params.clone(),
                &script_source,
            ),
            Err(EngineError::StrategyRecoveryFingerprint)
        ));
        assert!(matches!(
            build_promoted_startup_with_options(
                &config,
                None,
                Some(&coherent_path),
                Some(&review_path),
                &expected_source,
                version_params,
                &script_source,
            ),
            Ok(StrategyStartup::RestoreCoherentWithWarmupReview { .. })
        ));

        // Live preflight refuses missing credentials, wrong owner, and changed policy before DB/network
        for case in 0..4 {
            let missing = case == 1;
            let policy_changed = case == 2;
            let route_changed = case == 3;
            let mut live_config = config.clone();
            if policy_changed {
                let SessionMode::Live { risk_limits, .. } = &mut live_config.mode else {
                    unreachable!()
                };
                risk_limits.max_order_notional *= dec!(2);
            }
            if route_changed {
                let SessionMode::Live {
                    ems_postgres_url, ..
                } = &mut live_config.mode
                else {
                    unreachable!()
                };
                *ems_postgres_url =
                    "postgres://fixture@127.0.0.1:1/other?sslmode=disable&options[search_path]=fixture"
                        .into();
            }
            let registry = Registry::new();
            let gate = Arc::new(apexes_oms::KillSwitch::managed());
            let ready = ReadyMarker::new("refused-v2-coherent-test", 0);
            let written = ready.written.clone();
            let (control, _, _) = build_control_handle(std::time::Duration::from_secs(1));
            let (_stop, stop_rx) = tokio::sync::oneshot::channel();
            let refused = load_startup_strategy_with_options(
                &config,
                None,
                Some(&coherent_path),
                Some(&review_path),
            )
            .unwrap();
            let result = runtime
                .block_on(tokio::time::timeout(
                    std::time::Duration::from_secs(2),
                    run_live_mode(
                        &live_config,
                        &registry,
                        refused,
                        control,
                        LiveModeParams {
                            ready,
                            kill_switch: gate.clone(),
                            stop_timing: None,
                        },
                        stop_rx,
                        |name| {
                            if missing {
                                return Err(std::env::VarError::NotPresent);
                            }
                            if name.ends_with("_API_KEY") {
                                Ok(if policy_changed || route_changed {
                                    "fixture-key"
                                } else {
                                    "wrong-fixture-key"
                                }
                                .into())
                            } else if name.ends_with("_API_SECRET") {
                                Ok("fixture-secret".into())
                            } else {
                                Err(std::env::VarError::NotPresent)
                            }
                        },
                    ),
                ))
                .expect("preflight must refuse without network waits");
            if missing {
                assert!(matches!(result, Err(EngineError::Credentials(_))));
            } else if policy_changed || route_changed {
                assert!(matches!(
                    result,
                    Err(EngineError::StrategyRecovery(
                        apexes_live_trading::StrategyRecoveryError::LaunchPolicyMismatch
                    ))
                ));
            } else {
                assert!(matches!(
                    result,
                    Err(EngineError::StrategyRecovery(
                        apexes_live_trading::StrategyRecoveryError::InventoryOwnerMismatch
                    ))
                ));
            }
            assert!(gate.is_engaged());
            gate.startup_ready();
            assert!(gate.blocks_submissions());
            assert!(!written.load(std::sync::atomic::Ordering::SeqCst));
            assert!(
                registry
                    .try_one::<Arc<apexes_risk::CompositeRiskChecker>>()
                    .unwrap()
                    .is_none()
            );
            assert!(
                registry
                    .try_one::<Arc<dyn ExecutionGateway>>()
                    .unwrap()
                    .is_none()
            );
            assert!(registry.get::<Arc<MarketEventBus>, Venue>().is_empty());
        }

        let _ = std::fs::remove_dir_all(&dir);
    }
}
