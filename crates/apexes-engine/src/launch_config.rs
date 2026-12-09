//! [`LaunchConfig`]: the JSON configuration `apexes-ui` hands to a
//! spawned `apexes-engine` process (design spec §四.2) -- one process
//! per trading session. Carries everything Task 7's `main.rs` needs to
//! construct whichever of `apexes_backtest::BacktestConfig`/
//! `apexes_paper::PaperTradingConfig`/
//! `apexes_live_trading::LiveTradingConfig` the selected [`SessionMode`]
//! requires.
//!
//! Field-by-field provenance against the three real config structs
//! (`crates/apexes-backtest/src/runner.rs`,
//! `crates/apexes-paper/src/runner.rs`,
//! `crates/apexes-live-trading/src/runner.rs`), re-verified against
//! their current shape as of this task:
//! - `instruments`/`initial_balances`/`margin_tiers`/
//!   `market_condition_config`/`risk_free_return`: present verbatim on
//!   ALL THREE configs -- carried once here, `main.rs` fans them out.
//! - `SessionMode::Backtest.date_range`: `BacktestConfig.date_range`'s
//!   real type is `std::ops::Range<NaiveDate>` (NOT a `(NaiveDate,
//!   NaiveDate)` tuple) -- matched exactly here.
//! - `SessionMode::Backtest.clickhouse_url`: new, added by Task 7 --
//!   `run_backtest` takes `impl HistoricalMarketDataSource`, not a
//!   live stream, so backtest mode never connects to `gateway_url`;
//!   `main.rs` instead constructs one
//!   `apexes_backtest::StorageMarketDataSource` per instrument
//!   directly from `apexes-storage`, which needs its own ClickHouse
//!   URL. This is a real, additive gap fix to Task 6's original shape
//!   (no ClickHouse URL field existed anywhere on `LaunchConfig`
//!   before this task) -- not a breaking change, since no real caller
//!   ever constructed a `SessionMode::Backtest` value before Task 7.
//! - `SessionMode::Live.credentials_ref`/`auto_derisk_live`/
//!   `reconcile_interval`/`ems_postgres_url`: all four map directly to
//!   `LiveTradingConfig` fields of the same name/purpose (the first
//!   three by direct field match; `credentials_ref` itself is NOT a
//!   `LiveTradingConfig` field -- it is resolved by `apexes-engine`'s
//!   own `main.rs` into gateway credentials read from env/local config,
//!   design spec §4.4 -- included here so `main.rs` knows which
//!   credentials to resolve).
//! - F03.01: simulated fees are configurable; live uses actual exchange
//!   commissions. Replay speed, queue factor and latency are unchanged.
//! - `snapshot_min_interval`: new, not present on any of the three
//!   configs -- consumed by Task 7's `main.rs` to construct the
//!   `ControlHandle` (design spec §五), not passed through to any of
//!   the three configs themselves.
//! - `cpu_cores`/`gateway_url`: new, `apexes-engine`-process-level
//!   concerns (CPU affinity; which `apexes-market-data-gateway`
//!   `/market` WS URL to subscribe to) with no equivalent field on any
//!   of the three configs.

use std::collections::HashMap;
use std::ops::Range;
use std::time::Duration;

use apexes_core::{AssetClass, Instrument, Venue};
use apexes_gateway_binance::BinanceNetwork;
use apexes_risk::MarketConditionConfig;
use apexes_strategy::MarginTierTable;
use apexes_strategy_loader::StrategyRef;
use chrono::NaiveDate;
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

use crate::account_catalog::CatalogRuntimeSelection;
use crate::risk_limits::{LiveRiskLimits, RiskLimitsError};

/// Which of the three trading modes this session runs, plus the
/// mode-specific parameters each one needs.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum SessionMode {
    /// Drives `apexes_backtest::run_backtest`.
    Backtest {
        /// Matches `BacktestConfig.date_range`'s real type exactly
        /// (`std::ops::Range<NaiveDate>`, not a tuple).
        date_range: Range<NaiveDate>,
        /// ClickHouse URL (e.g. `http://localhost:8123`) `main.rs`
        /// connects `apexes_storage::StorageReader` to, to construct
        /// one `apexes_backtest::StorageMarketDataSource` per
        /// instrument in `LaunchConfig.instruments` (design spec §4.2
        /// re-verification against `run_backtest`'s real signature:
        /// `run_backtest` takes `impl HistoricalMarketDataSource`, NOT
        /// a live stream -- backtest mode reads history directly from
        /// `apexes-storage`, bypassing `LaunchConfig.gateway_url`'s
        /// live gateway entirely). Added by Task 7 -- this field was
        /// genuinely missing from Task 6's original `LaunchConfig`
        /// shape (no ClickHouse URL existed anywhere on this struct),
        /// a real gap rather than an intentional omission, since
        /// nothing before this task exercised `SessionMode::Backtest`
        /// against a real caller.
        clickhouse_url: String,
    },
    /// Drives `apexes_paper::run_paper_trading`.
    Paper,
    /// Drives `apexes_live_trading::run_live_trading`.
    Live {
        /// Which Binance Spot system this session trades on. REQUIRED, no
        /// default: a config that omits it fails to parse, so mainnet can
        /// never be selected by omission. The market-data gateway must be
        /// running on the same network (checked at connect time).
        network: BinanceNetwork,
        /// Pre-trade limits. REQUIRED: a live engine used to run with no
        /// risk checker at all.
        risk_limits: LiveRiskLimits,
        /// A reference (e.g. `"binance-main"`), NOT the credentials
        /// themselves -- credentials never cross a process boundary
        /// over the network. `apexes-engine`'s own `main.rs` resolves
        /// this into actual gateway credentials by reading env vars /
        /// a local config file (design spec §4.4).
        credentials_ref: String,
        /// Maps directly to `LiveTradingConfig.auto_derisk_live`.
        auto_derisk_live: bool,
        /// Maps directly to `LiveTradingConfig.reconcile_interval`.
        #[serde(with = "duration_millis")]
        reconcile_interval: Duration,
        /// Maps directly to `LiveTradingConfig.ems_postgres_url`.
        ems_postgres_url: String,
        /// Engage the kill switch automatically if no market event
        /// arrives for this many seconds. `None` (default) disables.
        #[serde(default)]
        stale_data_timeout_secs: Option<u64>,
    },
}

/// Independently retained historical dataset selection. Local paths
/// are transport, not part of the canonical research configuration.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PromotionDatasetSelection {
    pub selection_path: std::path::PathBuf,
    pub selection_sha256: String,
    pub manifest_directory: std::path::PathBuf,
}

impl PromotionDatasetSelection {
    pub fn validate(&self) -> Result<(), LaunchConfigError> {
        if self.selection_path.as_os_str().is_empty()
            || self.manifest_directory.as_os_str().is_empty()
            || self.selection_sha256.len() != 64
            || !self
                .selection_sha256
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        {
            return Err(LaunchConfigError::Promotion(
                "invalid independently pinned dataset selection".into(),
            ));
        }
        Ok(())
    }
}

/// Evidence selectors required to pin a real-funds live session to an
/// independently approved promotion. Database credentials remain in the
/// live EMS connection configuration and never cross the supervisor wire
/// separately from its existing launch config.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PromotionRuntimeConfig {
    pub clickhouse_url: String,
    pub research_store_path: std::path::PathBuf,
    pub strategy_name: String,
    pub version: u32,
    pub validation_receipt_id: String,
    /// Independently selected account/configuration history for real-funds
    /// sessions. The mutable catalog head is never consulted at launch.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub catalog_selection: Option<CatalogRuntimeSelection>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dataset_selection: Option<PromotionDatasetSelection>,
    /// Independently retained, domain-separated Spot UID commitment.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exchange_account_sha256: Option<String>,
}

impl PromotionRuntimeConfig {
    pub fn validate(&self) -> Result<(), LaunchConfigError> {
        let valid_url = self.clickhouse_url.starts_with("http://")
            || self.clickhouse_url.starts_with("https://");
        let valid_label = |value: &str| {
            !value.is_empty() && value.len() <= 256 && !value.chars().any(char::is_control)
        };
        if !valid_url
            || !valid_label(&self.strategy_name)
            || self.version == 0
            || !valid_label(&self.validation_receipt_id)
            || self.research_store_path.as_os_str().is_empty()
        {
            return Err(LaunchConfigError::Promotion(
                "invalid ClickHouse URL, research store, strategy version or validation receipt"
                    .into(),
            ));
        }
        if let Some(pin) = &self.exchange_account_sha256
            && (!valid_exchange_account_pin(pin) || self.catalog_selection.is_none())
        {
            return Err(LaunchConfigError::Promotion(
                "invalid exchange account commitment or missing catalog scope".into(),
            ));
        }
        if let Some(selection) = &self.dataset_selection {
            selection.validate()?;
        }
        Ok(())
    }

    /// The commitment is part of the approved configuration. A local
    /// catalog ID and alias alone do not establish exchange identity.
    pub fn require_exchange_account(
        &self,
        network: BinanceNetwork,
    ) -> Result<(), LaunchConfigError> {
        if network == BinanceNetwork::Mainnet && self.exchange_account_sha256.is_none() {
            return Err(LaunchConfigError::Promotion(
                "mainnet requires independently selected exchange account commitment".into(),
            ));
        }
        if self
            .exchange_account_sha256
            .as_ref()
            .is_some_and(|pin| !valid_exchange_account_pin(pin) || self.catalog_selection.is_none())
        {
            return Err(LaunchConfigError::Promotion(
                "invalid exchange account commitment".into(),
            ));
        }
        Ok(())
    }

    /// Required for actual mainnet approval/activation and launch, but
    /// not when exporting the research configuration before validation.
    pub fn require_dataset_selection(
        &self,
        network: BinanceNetwork,
    ) -> Result<(), LaunchConfigError> {
        if network == BinanceNetwork::Mainnet && self.dataset_selection.is_none() {
            return Err(LaunchConfigError::Promotion(
                "mainnet requires independently pinned historical dataset selection".into(),
            ));
        }
        if let Some(selection) = &self.dataset_selection {
            selection.validate()?;
        }
        Ok(())
    }
}

pub fn valid_exchange_account_pin(pin: &str) -> bool {
    pin.len() == 64
        && pin
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

/// Non-secret, verified account identity and exact selected configuration
/// revision. The receipt digest commits to the credential alias and payload
/// as well as account identity; no credential or connection URI is retained.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PromotionAccountScope {
    pub schema_version: u32,
    pub account_id: uuid::Uuid,
    pub network: BinanceNetwork,
    pub configuration_revision: i64,
    pub configuration_sha256: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exchange_account_sha256: Option<String>,
}

/// Caller-selected local evidence file and independent domain-separated digest.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EvidenceFileSelection {
    pub path: std::path::PathBuf,
    pub expected_sha256: String,
}

/// Offline backtest evidence selection, never live execution authority.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HistoricalEvidenceSelection {
    pub manifest: EvidenceFileSelection,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rules: Option<EvidenceFileSelection>,
    /// Optional additional mandatory preflight, never a fallback to an
    /// unverified rule selection when archive inputs are selected.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rule_archive: Option<HistoricalRuleArchiveSelection>,
}

/// Exact original archive declaration and response byte commitments, in
/// addition to the historical rules' domain-separated commitment.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HistoricalRuleArchiveSelection {
    pub declaration: EvidenceFileSelection,
    pub response: EvidenceFileSelection,
}

/// The JSON configuration `apexes-ui` hands to a spawned
/// `apexes-engine` process (design spec §四.2). See this module's doc
/// comment for the full field-by-field provenance against
/// `BacktestConfig`/`PaperTradingConfig`/`LiveTradingConfig`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LaunchConfig {
    /// A caller-generated (by `apexes-ui`, BEFORE spawning this
    /// process) unique identifier for this session, used ONLY to name
    /// this engine process's PID file: `~/.apexes/sessions/<session_id>.pid`
    /// (Task 8, design spec §6.2/§4). Added by Task 8 -- deliberately
    /// NOT engine-generated (e.g. a UUID minted at startup, or derived
    /// from the ephemeral port `/session/ws` happens to bind): the
    /// whole point of a predictable PID-file path is that
    /// `apexes-ui`'s future supervisor (Task 9) needs to know it
    /// BEFORE spawning the process, so it can poll for the file's
    /// existence/read it back without any out-of-band communication
    /// (stdout scraping, a second file, etc.) from the child. Since
    /// `apexes-ui` already constructs the whole `LaunchConfig` before
    /// spawning, having it mint this identifier (e.g.
    /// `uuid::Uuid::new_v4().to_string()`) and pass it through here is
    /// the simplest mechanism that is genuinely predictable by the
    /// caller.
    pub session_id: String,
    pub mode: SessionMode,
    pub strategy_ref: StrategyRef,
    /// Required for mainnet; optional for testnet qualification sessions.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub promotion: Option<PromotionRuntimeConfig>,
    pub instruments: Vec<Instrument>,
    pub initial_balances: HashMap<String, Decimal>,
    /// CPU cores to pin this process to (design spec §3.3), if any.
    /// `None` leaves CPU affinity unset (today's implicit behavior for
    /// every process in this workspace).
    pub cpu_cores: Option<Vec<usize>>,
    /// Minimum interval between successive `SessionSnapshot` pushes
    /// over `/session/ws` (design spec §五's `ControlHandle`).
    #[serde(with = "duration_millis")]
    pub snapshot_min_interval: Duration,
    pub margin_tiers: HashMap<String, MarginTierTable>,
    pub market_condition_config: Option<MarketConditionConfig>,
    pub risk_free_return: Decimal,
    /// Optional in legacy JSON: zero rates are explicitly labeled.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub simulated_fees: Option<apexes_backtest::SimulatedFees>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub simulated_execution: Option<apexes_backtest::SimulatedExecution>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub historical_evidence: Option<HistoricalEvidenceSelection>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub simulated_depth: Option<apexes_backtest::SimulatedDepthPolicy>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub event_latency: Option<apexes_backtest::EventLatencyPolicy>,
    /// Opt-in consumer-time clock for live execution only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub live_observation: Option<apexes_backtest::clock::LiveObservationPolicy>,
    /// `apexes-market-data-gateway`'s `/market` WS URL this engine
    /// subscribes to for live market data (backtest mode ignores this
    /// -- historical replay reads from `apexes-storage` instead).
    pub gateway_url: String,
}

/// Why a [`LaunchConfig`] was refused before any process work started.
#[derive(Debug, Clone, PartialEq, thiserror::Error)]
pub enum LaunchConfigError {
    #[error(transparent)]
    RiskLimits(#[from] RiskLimitsError),
    #[error("invalid simulated fees: {0}")]
    SimulatedFees(String),
    #[error("invalid simulated execution: {0}")]
    SimulatedExecution(String),
    #[error("invalid historical evidence selection: {0}")]
    HistoricalEvidence(String),
    #[error("invalid simulated depth: {0}")]
    SimulatedDepth(String),
    #[error("invalid event latency: {0}")]
    EventLatency(String),
    #[error("live observation policy is only supported for live sessions")]
    LiveObservation,
    #[error("cannot fingerprint a non-live or unencodable recovery policy")]
    RecoveryPolicy,
    #[error("unsupported or ambiguous live recovery endpoint configuration")]
    RecoveryEndpoint,
    #[error("live sessions need at least one instrument")]
    NoInstruments,
    #[error("mainnet live sessions require an evidence-bound promotion selection")]
    PromotionRequired,
    #[error("invalid promotion runtime configuration: {0}")]
    Promotion(String),
    #[error("independent account catalog selection refused: {0}")]
    CatalogSelection(String),
    #[error(
        "live sessions are Binance Spot only; instrument {symbol} is {venue:?}/{asset_class:?}"
    )]
    NotBinanceSpot {
        symbol: String,
        venue: Venue,
        asset_class: AssetClass,
    },
}

// A bounded configured-route identity, not physical server attestation.
// Reject query overrides rather than inadvertently fingerprinting a different
// destination from the one the PostgreSQL driver will actually use.
fn recovery_database_route(raw: &str) -> Result<impl Serialize, LaunchConfigError> {
    let invalid = || LaunchConfigError::RecoveryEndpoint;
    let parsed = url::Url::parse(raw).map_err(|_| invalid())?;
    let host = parsed
        .host_str()
        .filter(|h| !h.is_empty() && !h.contains('%'))
        .ok_or_else(invalid)?;
    let user = parsed.username();
    let database = parsed.path().strip_prefix('/').ok_or_else(invalid)?;
    let identifier = |value: &str| {
        !value.is_empty()
            && value
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-' || b == b'.')
    };
    if !matches!(parsed.scheme(), "postgres" | "postgresql")
        || !identifier(user)
        || !identifier(database)
        || parsed.fragment().is_some()
    {
        return Err(invalid());
    }
    let mut options = std::collections::BTreeMap::new();
    for (key, value) in parsed.query_pairs() {
        let allowed = match key.as_ref() {
            "sslmode" => matches!(
                value.as_ref(),
                "disable" | "allow" | "prefer" | "require" | "verify-ca" | "verify-full"
            ),
            "options[search_path]" => !value.is_empty() && value.split(',').all(identifier),
            _ => false,
        };
        if !allowed
            || options
                .insert(key.into_owned(), value.into_owned())
                .is_some()
        {
            return Err(invalid());
        }
    }
    Ok((
        host.to_owned(),
        parsed.port().unwrap_or(5432),
        user.to_owned(),
        database.to_owned(),
        options,
    ))
}

fn recovery_gateway_route(raw: &str) -> Result<impl Serialize, LaunchConfigError> {
    let invalid = || LaunchConfigError::RecoveryEndpoint;
    let parsed = url::Url::parse(raw).map_err(|_| invalid())?;
    if !matches!(parsed.scheme(), "ws" | "wss")
        || !parsed.username().is_empty()
        || parsed.password().is_some()
        || parsed.query().is_some()
        || parsed.fragment().is_some()
        || parsed.path() != "/market"
    {
        return Err(invalid());
    }
    let host = parsed.host_str().ok_or_else(invalid)?;
    Ok((
        parsed.scheme().to_owned(),
        host.to_owned(),
        parsed.port_or_known_default().ok_or_else(invalid)?,
        parsed.path().to_owned(),
    ))
}

impl LaunchConfig {
    /// Fingerprint of the effective risk/timing policy and bounded configured
    /// routes. Excludes database authentication secrets, session IDs and
    /// account state. Does not attest DNS, server identity or environment defaults.
    pub fn live_recovery_policy_sha256(&self) -> Result<String, LaunchConfigError> {
        use sha2::{Digest, Sha256};
        self.validate()?;
        let SessionMode::Live {
            network,
            risk_limits,
            auto_derisk_live,
            reconcile_interval,
            stale_data_timeout_secs,
            ems_postgres_url,
            ..
        } = &self.mode
        else {
            return Err(LaunchConfigError::RecoveryPolicy);
        };
        let margin_tiers: std::collections::BTreeMap<_, _> = self.margin_tiers.iter().collect();
        let bytes = serde_json::to_vec(&(
            "apexes.live-recovery-policy.v2",
            network,
            risk_limits,
            auto_derisk_live,
            reconcile_interval,
            stale_data_timeout_secs.unwrap_or(30),
            margin_tiers,
            &self.market_condition_config,
            self.risk_free_return,
            &self.live_observation,
            recovery_database_route(ems_postgres_url)?,
            recovery_gateway_route(&self.gateway_url)?,
        ))
        .map_err(|_| LaunchConfigError::RecoveryPolicy)?;
        Ok(format!("{:x}", Sha256::digest(bytes)))
    }

    /// Resolve the selected account through the complete independently
    /// retained catalog chain. Never consult the catalog head or accept a
    /// caller-provided account ID without validating its exact launch scope.
    pub fn promotion_account_scope(
        &self,
    ) -> Result<Option<PromotionAccountScope>, LaunchConfigError> {
        let mainnet = matches!(
            self.mode,
            SessionMode::Live {
                network: BinanceNetwork::Mainnet,
                ..
            }
        );
        let selected = self
            .promotion
            .as_ref()
            .and_then(|p| p.catalog_selection.as_ref());
        if !mainnet && selected.is_none() {
            return Ok(None);
        }
        // The normal validation also compares network, alias, symbols,
        // risk limits and stale policy with the resolved account revision.
        self.validate()?;
        let selected = selected.ok_or_else(|| {
            LaunchConfigError::CatalogSelection("mainnet promotion account scope required".into())
        })?;
        let stored = selected
            .resolve()
            .map_err(|error| LaunchConfigError::CatalogSelection(error.to_string()))?;
        Ok(Some(PromotionAccountScope {
            schema_version: 1,
            account_id: stored.identity.account_id,
            network: stored.identity.network,
            configuration_revision: stored.receipt.revision,
            configuration_sha256: stored.receipt.sha256,
            exchange_account_sha256: self
                .promotion
                .as_ref()
                .and_then(|p| p.exchange_account_sha256.clone()),
        }))
    }

    /// Canonical bytes governing the actual release. Connection endpoints,
    /// credentials, session identity and source location are excluded.
    /// Mainnet additionally binds the verified account/revision receipt.
    /// Legacy unscoped testnet/research bytes remain unchanged; legacy
    /// account-agnostic mainnet artifacts cannot authorize new launches.
    pub fn promotion_configuration_bytes(&self) -> Result<Vec<u8>, serde_json::Error> {
        let scope = self
            .promotion_account_scope()
            .map_err(serde::ser::Error::custom)?;
        let mut selected = self.clone();
        selected.session_id.clear();
        selected.gateway_url.clear();
        selected.promotion = None;
        if let StrategyRef::DriftScript { path } = &mut selected.strategy_ref {
            *path = std::path::PathBuf::from("<verified-strategy-source>");
        }
        if let SessionMode::Live {
            credentials_ref,
            ems_postgres_url,
            ..
        } = &mut selected.mode
        {
            credentials_ref.clear();
            ems_postgres_url.clear();
        }
        // Round-trip through Value for stable ordering of HashMap keys.
        let configuration = serde_json::to_value(&selected)?;
        match scope {
            Some(scope) => serde_json::to_vec(&serde_json::json!({
                "schema_version": 2,
                "kind": "account_bound_promotion_configuration",
                "configuration": configuration,
                "account_scope": scope,
            })),
            None => serde_json::to_vec(&configuration),
        }
    }

    /// Checks the parts of a config that serde cannot: live risk limits are
    /// positive, and every live instrument is a Binance Spot instrument.
    /// Backtest and paper configs are not constrained here.
    pub fn validate(&self) -> Result<(), LaunchConfigError> {
        if let Some(selection) = &self.historical_evidence {
            let invalid = |reason: &str| LaunchConfigError::HistoricalEvidence(reason.into());
            if !matches!(self.mode, SessionMode::Backtest { .. }) {
                return Err(invalid("historical evidence requires Backtest mode"));
            }
            if selection.rule_archive.is_some() && selection.rules.is_none() {
                return Err(invalid(
                    "historical archive requires selected historical rules",
                ));
            }
            for file in std::iter::once(&selection.manifest)
                .chain(selection.rules.iter())
                .chain(
                    selection
                        .rule_archive
                        .iter()
                        .flat_map(|archive| [&archive.declaration, &archive.response]),
                )
            {
                if !file.path.is_absolute()
                    || file.expected_sha256.len() != 64
                    || !file
                        .expected_sha256
                        .bytes()
                        .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
                {
                    return Err(invalid(
                        "absolute evidence path and lowercase SHA-256 required",
                    ));
                }
            }
            if selection.rules.is_some()
                && !self
                    .simulated_execution
                    .as_ref()
                    .is_some_and(|p| p.bounded())
            {
                return Err(invalid(
                    "historical rules require an explicit bounded execution policy",
                ));
            }
        }
        if let Some(promotion) = &self.promotion {
            if !matches!(self.mode, SessionMode::Live { .. }) {
                return Err(LaunchConfigError::Promotion(
                    "promotion selection is only supported for live sessions".into(),
                ));
            }
            if !matches!(self.strategy_ref, StrategyRef::DriftScript { .. }) {
                return Err(LaunchConfigError::Promotion(
                    "promoted live releases require a Drift Script strategy".into(),
                ));
            }
            promotion.validate()?;
        }
        let mainnet = matches!(
            self.mode,
            SessionMode::Live {
                network: apexes_core::binance_network::BinanceNetwork::Mainnet,
                ..
            }
        );
        if mainnet && self.promotion.is_none() {
            return Err(LaunchConfigError::PromotionRequired);
        }
        let catalog_selection = self
            .promotion
            .as_ref()
            .and_then(|promotion| promotion.catalog_selection.as_ref());
        if mainnet && catalog_selection.is_none() {
            return Err(LaunchConfigError::CatalogSelection(
                "mainnet requires independently retained account and configuration receipts".into(),
            ));
        }
        if let Some(selection) = catalog_selection {
            selection
                .validate_size()
                .map_err(|error| LaunchConfigError::CatalogSelection(error.to_string()))?;
            let stored = selection
                .resolve()
                .map_err(|error| LaunchConfigError::CatalogSelection(error.to_string()))?;
            let SessionMode::Live {
                network,
                credentials_ref,
                risk_limits,
                stale_data_timeout_secs,
                ..
            } = &self.mode
            else {
                return Err(LaunchConfigError::CatalogSelection(
                    "selection requires live mode".into(),
                ));
            };
            let mut symbols: Vec<_> = self
                .instruments
                .iter()
                .map(|instrument| instrument.symbol.clone())
                .collect();
            symbols.sort();
            if stored.identity.network != *network
                || stored.identity.credentials_ref != *credentials_ref
                || stored.config.symbols != symbols
                || stored.config.risk_limits != *risk_limits
                || stored.config.stale_data_timeout_secs != *stale_data_timeout_secs
            {
                return Err(LaunchConfigError::CatalogSelection(
                    "selected account/configuration receipt does not match live launch identity, symbols, risk limits or stale-data policy".into(),
                ));
            }
        }
        if self.live_observation.is_some() && !matches!(self.mode, SessionMode::Live { .. }) {
            return Err(LaunchConfigError::LiveObservation);
        }
        if let Some(fees) = &self.simulated_fees {
            if matches!(self.mode, SessionMode::Live { .. }) {
                return Err(LaunchConfigError::SimulatedFees(
                    "live sessions use actual exchange fees".into(),
                ));
            }
            fees.validate(&self.instruments)
                .map_err(LaunchConfigError::SimulatedFees)?;
        }
        if let Some(policy) = &self.simulated_execution {
            if matches!(self.mode, SessionMode::Live { .. }) {
                return Err(LaunchConfigError::SimulatedExecution(
                    "live uses actual exchange execution".into(),
                ));
            }
            policy
                .validate(&self.instruments)
                .map_err(LaunchConfigError::SimulatedExecution)?;
        }
        if let Some(policy) = self.simulated_depth {
            if matches!(self.mode, SessionMode::Live { .. }) {
                return Err(LaunchConfigError::SimulatedDepth(
                    "live uses actual exchange depth".into(),
                ));
            }
            policy
                .validate()
                .map_err(LaunchConfigError::SimulatedDepth)?;
        }
        if let Some(policy) = self.event_latency {
            if matches!(self.mode, SessionMode::Live { .. }) {
                return Err(LaunchConfigError::EventLatency(
                    "live uses actual exchange latency".into(),
                ));
            }
            policy.validate().map_err(LaunchConfigError::EventLatency)?;
        }
        let SessionMode::Live { risk_limits, .. } = &self.mode else {
            return Ok(());
        };
        risk_limits.validate()?;
        if self.instruments.is_empty() {
            return Err(LaunchConfigError::NoInstruments);
        }
        for instrument in &self.instruments {
            if instrument.venue != Venue::Binance || instrument.asset_class != AssetClass::Spot {
                return Err(LaunchConfigError::NotBinanceSpot {
                    symbol: instrument.symbol.clone(),
                    venue: instrument.venue,
                    asset_class: instrument.asset_class,
                });
            }
        }
        Ok(())
    }

    pub fn cost_model(&self) -> apexes_backtest::CostModel {
        self.simulated_fees.clone().unwrap_or_default().cost_model()
    }

    /// What this session is, as shown in the operator console. Built from
    /// the config the engine actually runs, so the banner cannot disagree
    /// with the real network.
    pub fn identity(&self) -> apexes_backtest::SessionIdentity {
        let (mode, network) = match &self.mode {
            SessionMode::Backtest { .. } => ("backtest", None),
            SessionMode::Paper => ("paper", None),
            SessionMode::Live { network, .. } => ("live", Some(network.to_string())),
        };
        let strategy = match &self.strategy_ref {
            StrategyRef::DriftScript { path } => path
                .file_name()
                .map(|name| name.to_string_lossy().into_owned())
                .unwrap_or_else(|| path.display().to_string()),
            StrategyRef::RustNative { name } => name.clone(),
        };
        let quote_currencies: std::collections::BTreeSet<_> = self
            .instruments
            .iter()
            .filter_map(|instrument| instrument.quote_currency.as_deref())
            .collect();
        let equity_currency = (self.instruments.iter().all(|instrument| {
            instrument
                .quote_currency
                .as_deref()
                .is_some_and(|currency| !currency.is_empty())
        }) && quote_currencies.len() == 1)
            .then(|| {
                quote_currencies
                    .first()
                    .expect("one quote currency")
                    .to_string()
            });
        apexes_backtest::SessionIdentity {
            session_id: self.session_id.clone(),
            network,
            mode: mode.to_string(),
            strategy,
            equity_currency,
            fee_label: Some(if mode == "live" {
                "Exchange fees".to_string()
            } else {
                let mut model = self.cost_model();
                model.freeze_fees(&self.instruments).map_or_else(
                    |_| "Fees unknown".to_string(),
                    |report| report.label().to_string(),
                )
            }),
        }
    }

    /// Limits the evaluation view reports utilisation against: only live
    /// sessions carry them.
    pub fn limit_spec(&self) -> apexes_backtest::LimitSpec {
        match &self.mode {
            SessionMode::Live { risk_limits, .. } => apexes_backtest::LimitSpec {
                max_position_per_symbol: Some(risk_limits.max_position_per_symbol),
                max_daily_fills: Some(risk_limits.max_daily_trade_count),
            },
            _ => apexes_backtest::LimitSpec {
                max_position_per_symbol: None,
                max_daily_fills: None,
            },
        }
    }

    /// `snapshot_min_interval`'s default per design spec §4.2/§五.
    pub fn default_snapshot_min_interval() -> Duration {
        Duration::from_millis(500)
    }
}

/// Serializes/deserializes a `Duration` as whole milliseconds (a plain
/// JSON number), since `serde`'s own built-in `Duration` impl
/// serializes as a `{secs, nanos}` struct -- a plain millisecond count
/// is simpler for `apexes-ui`'s launcher UI to produce/display.
mod duration_millis {
    use std::time::Duration;

    use serde::{Deserialize, Deserializer, Serializer};

    pub fn serialize<S: Serializer>(value: &Duration, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_u64(value.as_millis() as u64)
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Duration, D::Error> {
        let millis = u64::deserialize(deserializer)?;
        Ok(Duration::from_millis(millis))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use apexes_core::{AssetClass, MarketType, Venue};
    use rust_decimal_macros::dec;
    use std::path::PathBuf;

    fn sample_instrument() -> Instrument {
        Instrument::new(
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
        .unwrap()
    }

    pub(super) fn sample_backtest_config() -> LaunchConfig {
        LaunchConfig {
            session_id: "test-session-backtest".to_string(),
            mode: SessionMode::Backtest {
                date_range: NaiveDate::from_ymd_opt(2026, 1, 1).unwrap()
                    ..NaiveDate::from_ymd_opt(2026, 2, 1).unwrap(),
                clickhouse_url: "http://localhost:8123".to_string(),
            },
            strategy_ref: StrategyRef::DriftScript {
                path: PathBuf::from("strategies/example.drift"),
            },
            promotion: None,
            instruments: vec![sample_instrument()],
            initial_balances: HashMap::from([("USDT".to_string(), dec!(10000))]),
            cpu_cores: Some(vec![0, 1]),
            snapshot_min_interval: LaunchConfig::default_snapshot_min_interval(),
            margin_tiers: HashMap::new(),
            market_condition_config: None,
            risk_free_return: dec!(0.02),
            simulated_fees: None,
            simulated_execution: None,
            historical_evidence: None,
            simulated_depth: None,
            event_latency: None,
            live_observation: None,
            gateway_url: "ws://localhost:9001/market".to_string(),
        }
    }

    fn sample_live_config() -> LaunchConfig {
        LaunchConfig {
            session_id: "test-session-live".to_string(),
            mode: SessionMode::Live {
                network: BinanceNetwork::Testnet,
                risk_limits: crate::risk_limits::LiveRiskLimits {
                    max_order_notional: dec!(100),
                    max_order_quantity: dec!(0.01),
                    max_position_per_symbol: dec!(0.05),
                    max_daily_trade_count: 50,
                    min_account_equity: None,
                    max_daily_volume: None,
                },
                credentials_ref: "binance-main".to_string(),
                auto_derisk_live: false,
                reconcile_interval: Duration::from_secs(30),
                ems_postgres_url: "postgres://localhost/apexes_ems".to_string(),
                stale_data_timeout_secs: Some(20),
            },
            strategy_ref: StrategyRef::RustNative {
                name: "example".to_string(),
            },
            promotion: None,
            instruments: vec![sample_instrument()],
            initial_balances: HashMap::from([("USDT".to_string(), dec!(10000))]),
            cpu_cores: None,
            snapshot_min_interval: LaunchConfig::default_snapshot_min_interval(),
            margin_tiers: HashMap::new(),
            market_condition_config: None,
            risk_free_return: dec!(0.02),
            simulated_fees: None,
            simulated_execution: None,
            historical_evidence: None,
            simulated_depth: None,
            event_latency: None,
            live_observation: None,
            gateway_url: "ws://localhost:9001/market".to_string(),
        }
    }

    /// `deploy/launch-config.example.json` is what the container
    /// deployment mounts; keep it parseable as the types evolve.
    #[test]
    fn deploy_example_launch_config_parses_as_a_live_session() {
        let path = concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../deploy/launch-config.example.json"
        );
        let json = std::fs::read_to_string(path).unwrap();
        let config: LaunchConfig = serde_json::from_str(&json).unwrap();
        assert!(matches!(
            config.mode,
            SessionMode::Live {
                network: BinanceNetwork::Testnet,
                ..
            }
        ));
        config
            .validate()
            .expect("the shipped example must validate");
        assert!(matches!(
            config.strategy_ref,
            StrategyRef::DriftScript { .. }
        ));
        assert!(!config.instruments.is_empty());
    }

    #[test]
    fn live_observation_clock_is_opt_in_and_live_only() {
        use apexes_backtest::clock::LiveObservationPolicy;
        let mut live = sample_live_config();
        let old = serde_json::to_value(&live).unwrap();
        assert!(old.get("live_observation").is_none());
        assert!(
            serde_json::from_value::<LaunchConfig>(old)
                .unwrap()
                .live_observation
                .is_none()
        );
        live.live_observation = Some(LiveObservationPolicy::ConsumerUtc);
        let json = serde_json::to_value(&live).unwrap();
        assert_eq!(json["live_observation"], "consumer_utc");
        let roundtrip: LaunchConfig = serde_json::from_value(json).unwrap();
        assert_eq!(roundtrip.live_observation, live.live_observation);
        roundtrip.validate().unwrap();
        let mut historical = sample_backtest_config();
        historical.live_observation = live.live_observation;
        assert!(matches!(
            historical.validate(),
            Err(LaunchConfigError::LiveObservation)
        ));
    }

    #[test]
    fn event_latency_validates_round_trips_and_live_refuses_it() {
        use apexes_backtest::EventLatencyPolicy;
        let mut config = sample_backtest_config();
        let old: LaunchConfig =
            serde_json::from_value(serde_json::to_value(&config).unwrap()).unwrap();
        assert!(old.event_latency.is_none());
        let policy = EventLatencyPolicy { delay_ms: 250 };
        config.event_latency = Some(policy);
        let roundtrip: LaunchConfig =
            serde_json::from_value(serde_json::to_value(&config).unwrap()).unwrap();
        assert_eq!(roundtrip.event_latency, Some(policy));
        roundtrip.validate().unwrap();
        config.event_latency = Some(EventLatencyPolicy { delay_ms: 0 });
        assert!(config.validate().is_err());
        let mut live = sample_live_config();
        live.event_latency = Some(policy);
        assert!(matches!(
            live.validate(),
            Err(LaunchConfigError::EventLatency(_))
        ));
    }

    #[test]
    fn depth_policy_validates_round_trips_and_live_refuses_it() {
        use apexes_backtest::{DepthSequence, SimulatedDepthPolicy};
        let mut config = sample_backtest_config();
        let old: LaunchConfig =
            serde_json::from_value(serde_json::to_value(&config).unwrap()).unwrap();
        assert!(old.simulated_depth.is_none());
        let policy = SimulatedDepthPolicy {
            max_age_ms: 1000,
            sequence: DepthSequence::Contiguous,
        };
        config.simulated_depth = Some(policy);
        let roundtrip: LaunchConfig =
            serde_json::from_value(serde_json::to_value(&config).unwrap()).unwrap();
        assert_eq!(roundtrip.simulated_depth, Some(policy));
        roundtrip.validate().unwrap();
        config.simulated_depth = Some(SimulatedDepthPolicy {
            max_age_ms: 0,
            ..policy
        });
        assert!(config.validate().is_err());
        let mut live = sample_live_config();
        live.simulated_depth = Some(policy);
        assert!(matches!(
            live.validate(),
            Err(LaunchConfigError::SimulatedDepth(_))
        ));
    }

    #[test]
    fn bounded_execution_config_round_trips_and_live_refuses_it() {
        use apexes_backtest::SimulatedExecution;
        let mut config = sample_backtest_config();
        let old: LaunchConfig =
            serde_json::from_value(serde_json::to_value(&config).unwrap()).unwrap();
        assert!(old.simulated_execution.is_none());
        let policy = SimulatedExecution::BoundedSpotIoc {
            rules: std::collections::BTreeMap::from([(
                "BTCUSDT".into(),
                apexes_core::SymbolRules {
                    quantity_step: dec!(0.001),
                    min_quantity: dec!(0.001),
                    max_quantity: dec!(100),
                    price_tick: dec!(0.01),
                    min_notional: dec!(5),
                },
            )]),
            max_reference_age_ms: 500,
        };
        config.simulated_execution = Some(policy.clone());
        let roundtrip: LaunchConfig =
            serde_json::from_value(serde_json::to_value(&config).unwrap()).unwrap();
        assert_eq!(roundtrip.simulated_execution, Some(policy.clone()));
        roundtrip.validate().unwrap();
        config.instruments[0].venue = Venue::Okx;
        assert!(config.validate().is_err());
        let mut live = sample_live_config();
        live.simulated_execution = Some(policy);
        assert!(matches!(
            live.validate(),
            Err(LaunchConfigError::SimulatedExecution(_))
        ));
    }

    #[test]
    fn simulated_fee_config_validates_round_trips_and_labels_legacy_zero() {
        use apexes_backtest::{FillLiquidity, SimulatedFees};
        let mut config = sample_backtest_config();
        let legacy: LaunchConfig =
            serde_json::from_value(serde_json::to_value(&config).unwrap()).unwrap();
        assert!(legacy.simulated_fees.is_none());
        assert_eq!(legacy.identity().fee_label.as_deref(), Some("ZERO FEES"));
        config.simulated_fees = Some(SimulatedFees::Flat {
            maker_bps: dec!(5),
            taker_bps: dec!(10),
        });
        let roundtrip: LaunchConfig =
            serde_json::from_value(serde_json::to_value(&config).unwrap()).unwrap();
        roundtrip.validate().unwrap();
        assert_eq!(roundtrip.simulated_fees, config.simulated_fees);
        assert_eq!(
            roundtrip.identity().fee_label.as_deref(),
            Some("Modeled fees")
        );
        assert_eq!(
            roundtrip
                .cost_model()
                .fee_for_fill(Venue::Binance, FillLiquidity::Maker, dec!(1000)),
            dec!(0.5)
        );
        assert_eq!(
            roundtrip
                .cost_model()
                .fee_for_fill(Venue::Binance, FillLiquidity::Taker, dec!(1000)),
            dec!(1)
        );
        for bad in [
            SimulatedFees::Flat {
                maker_bps: dec!(-1),
                taker_bps: dec!(10),
            },
            SimulatedFees::Flat {
                maker_bps: dec!(1),
                taker_bps: dec!(10000),
            },
            SimulatedFees::BinanceSpotVip { tier: 10 },
        ] {
            config.simulated_fees = Some(bad);
            assert!(config.validate().is_err());
        }
        config.simulated_fees = Some(SimulatedFees::BinanceSpotVip { tier: 4 });
        config.validate().unwrap();
        assert_eq!(
            config
                .cost_model()
                .fee_for_fill(Venue::Binance, FillLiquidity::Taker, dec!(10000)),
            dec!(5.2)
        );
        config.instruments[0].venue = Venue::Okx;
        assert!(config.validate().is_err());
    }

    #[test]
    fn live_configuration_cannot_override_authoritative_fees() {
        let mut config = sample_live_config();
        assert_eq!(
            config.identity().fee_label.as_deref(),
            Some("Exchange fees")
        );
        config.simulated_fees = Some(apexes_backtest::SimulatedFees::Zero);
        assert!(matches!(
            config.validate(),
            Err(LaunchConfigError::SimulatedFees(_))
        ));
    }

    #[test]
    fn backtest_launch_config_round_trips_through_json() {
        let config = sample_backtest_config();
        let json = serde_json::to_string(&config).unwrap();
        let deserialized: LaunchConfig = serde_json::from_str(&json).unwrap();

        match deserialized.mode {
            SessionMode::Backtest {
                date_range,
                clickhouse_url,
            } => {
                assert_eq!(date_range, config_date_range(&config));
                assert_eq!(clickhouse_url, "http://localhost:8123");
            }
            _ => panic!("expected SessionMode::Backtest"),
        }
        assert_eq!(deserialized.gateway_url, config.gateway_url);
        assert_eq!(
            deserialized.snapshot_min_interval,
            config.snapshot_min_interval
        );
    }

    #[test]
    fn live_launch_config_round_trips_through_json() {
        let config = sample_live_config();
        let json = serde_json::to_string(&config).unwrap();
        let deserialized: LaunchConfig = serde_json::from_str(&json).unwrap();

        match deserialized.mode {
            SessionMode::Live {
                network,
                risk_limits,
                credentials_ref,
                auto_derisk_live,
                reconcile_interval,
                ems_postgres_url,
                stale_data_timeout_secs,
            } => {
                assert_eq!(network, BinanceNetwork::Testnet);
                assert_eq!(risk_limits.max_daily_trade_count, 50);
                assert_eq!(stale_data_timeout_secs, Some(20));
                assert_eq!(credentials_ref, "binance-main");
                assert!(!auto_derisk_live);
                assert_eq!(reconcile_interval, Duration::from_secs(30));
                assert_eq!(ems_postgres_url, "postgres://localhost/apexes_ems");
            }
            _ => panic!("expected SessionMode::Live"),
        }
    }

    fn live_json_without(field: &str) -> String {
        let mut value = serde_json::to_value(sample_live_config()).unwrap();
        let live = value["mode"]["Live"].as_object_mut().unwrap();
        assert!(
            live.remove(field).is_some(),
            "{field} not present to remove"
        );
        value.to_string()
    }

    #[test]
    fn a_live_config_without_network_does_not_parse() {
        let error = serde_json::from_str::<LaunchConfig>(&live_json_without("network"))
            .unwrap_err()
            .to_string();
        assert!(error.contains("network"), "{error}");
    }

    #[test]
    fn a_live_config_without_risk_limits_does_not_parse() {
        let error = serde_json::from_str::<LaunchConfig>(&live_json_without("risk_limits"))
            .unwrap_err()
            .to_string();
        assert!(error.contains("risk_limits"), "{error}");
    }

    #[test]
    fn a_valid_live_config_validates() {
        assert!(sample_live_config().validate().is_ok());
    }

    #[test]
    fn validation_rejects_zero_risk_limits() {
        let mut config = sample_live_config();
        if let SessionMode::Live { risk_limits, .. } = &mut config.mode {
            risk_limits.max_order_notional = dec!(0);
        }
        assert!(matches!(
            config.validate(),
            Err(LaunchConfigError::RiskLimits(_))
        ));
    }

    #[test]
    fn validation_rejects_non_spot_and_empty_instrument_lists() {
        let mut config = sample_live_config();
        config.instruments.clear();
        assert_eq!(config.validate(), Err(LaunchConfigError::NoInstruments));

        let mut config = sample_live_config();
        config.instruments = vec![
            Instrument::new(
                "BTCUSDT",
                MarketType::Crypto,
                Venue::Binance,
                AssetClass::Perpetual,
                Some("BTC".to_string()),
                Some("USDT".to_string()),
                dec!(0.01),
                dec!(0.0001),
                dec!(1),
            )
            .unwrap(),
        ];
        assert!(matches!(
            config.validate(),
            Err(LaunchConfigError::NotBinanceSpot { .. })
        ));
    }

    #[test]
    fn identity_reports_the_live_network_and_strategy_file_name() {
        let mut config = sample_live_config();
        config.strategy_ref = StrategyRef::DriftScript {
            path: PathBuf::from("/etc/apexes/strategy.drift"),
        };
        let identity = config.identity();
        assert_eq!(identity.network.as_deref(), Some("testnet"));
        assert_eq!(identity.mode, "live");
        assert_eq!(identity.strategy, "strategy.drift");
        assert_eq!(identity.session_id, "test-session-live");
    }

    #[test]
    fn identity_reports_a_common_equity_currency_only_for_one_quote_currency() {
        let mut config = sample_live_config();
        assert_eq!(config.identity().equity_currency.as_deref(), Some("USDT"));
        config.instruments.push(config.instruments[0].clone());
        config.instruments[1].quote_currency = Some("USD".into());
        assert_eq!(config.identity().equity_currency, None);
        config.instruments[1].quote_currency = None;
        assert_eq!(config.identity().equity_currency, None);
    }

    #[test]
    fn identity_has_no_network_for_sessions_that_touch_no_exchange() {
        assert_eq!(sample_backtest_config().identity().network, None);
        assert_eq!(sample_backtest_config().identity().mode, "backtest");
    }

    #[test]
    fn limit_spec_comes_from_live_risk_limits_only() {
        let live = sample_live_config().limit_spec();
        assert_eq!(live.max_position_per_symbol, Some(dec!(0.05)));
        assert_eq!(live.max_daily_fills, Some(50));
        assert_eq!(sample_backtest_config().limit_spec().max_daily_fills, None);
    }

    #[test]
    fn backtest_configs_are_not_constrained_by_live_validation() {
        assert!(sample_backtest_config().validate().is_ok());
    }

    #[test]
    fn mainnet_requires_an_evidence_bound_promotion_and_drift_source() {
        use apexes_core::binance_network::BinanceNetwork;
        let mut config = sample_live_config();
        let SessionMode::Live { network, .. } = &mut config.mode else {
            unreachable!()
        };
        *network = BinanceNetwork::Mainnet;
        assert_eq!(config.validate(), Err(LaunchConfigError::PromotionRequired));
        config.strategy_ref = StrategyRef::DriftScript {
            path: PathBuf::from("/srv/strategies/alpha.drift"),
        };
        config.promotion = Some(PromotionRuntimeConfig {
            clickhouse_url: "http://localhost:8123".into(),
            research_store_path: PathBuf::from("/srv/apexes/research"),
            strategy_name: "alpha".into(),
            version: 7,
            validation_receipt_id: "accepted-receipt".into(),
            dataset_selection: None,
            exchange_account_sha256: None,
            catalog_selection: Some(
                crate::account_catalog::runtime_selection_tests::test_runtime_selection(),
            ),
        });
        assert!(config.validate().is_ok());
        if let Some(promotion) = &mut config.promotion {
            promotion
                .catalog_selection
                .as_mut()
                .unwrap()
                .selected_receipt
                .revision = 2;
        }
        assert!(matches!(
            config.validate(),
            Err(LaunchConfigError::CatalogSelection(_))
        ));
        if let Some(promotion) = &mut config.promotion {
            promotion.catalog_selection =
                Some(crate::account_catalog::runtime_selection_tests::test_runtime_selection());
        }
        config.promotion.as_mut().unwrap().version = 0;
        assert!(matches!(
            config.validate(),
            Err(LaunchConfigError::Promotion(_))
        ));
    }

    #[test]
    fn mainnet_catalog_receipt_must_match_the_actual_launch_configuration() {
        let mut config = sample_live_config();
        config.strategy_ref = StrategyRef::DriftScript {
            path: PathBuf::from("/srv/strategies/alpha.drift"),
        };
        let SessionMode::Live { network, .. } = &mut config.mode else {
            unreachable!()
        };
        *network = BinanceNetwork::Mainnet;
        config.promotion = Some(PromotionRuntimeConfig {
            clickhouse_url: "http://localhost:8123".into(),
            research_store_path: PathBuf::from("/srv/apexes/research"),
            strategy_name: "alpha".into(),
            version: 1,
            validation_receipt_id: "accepted-receipt".into(),
            dataset_selection: None,
            exchange_account_sha256: None,
            catalog_selection: Some(
                crate::account_catalog::runtime_selection_tests::test_runtime_selection(),
            ),
        });
        assert!(config.validate().is_ok());
        let SessionMode::Live { risk_limits, .. } = &mut config.mode else {
            unreachable!()
        };
        risk_limits.max_order_notional = dec!(101);
        assert!(matches!(
            config.validate(),
            Err(LaunchConfigError::CatalogSelection(_))
        ));
    }

    #[test]
    fn promotion_configuration_bytes_are_stable_and_exclude_connection_identity() {
        let mut first = sample_live_config();
        first.strategy_ref = StrategyRef::DriftScript {
            path: PathBuf::from("/tmp/alpha.drift"),
        };
        let mut second = first.clone();
        second.session_id = "different-session".into();
        second.gateway_url = "ws://different-host:9000/market".into();
        second.strategy_ref = StrategyRef::DriftScript {
            path: PathBuf::from("/other/path/alpha.drift"),
        };
        if let SessionMode::Live {
            credentials_ref,
            ems_postgres_url,
            ..
        } = &mut second.mode
        {
            *credentials_ref = "different-credentials-ref".into();
            *ems_postgres_url = "postgres://different-host/different-db".into();
        }
        assert_eq!(
            first.promotion_configuration_bytes().unwrap(),
            second.promotion_configuration_bytes().unwrap()
        );
        second.initial_balances.insert("BTC".into(), dec!(1));
        assert_ne!(
            first.promotion_configuration_bytes().unwrap(),
            second.promotion_configuration_bytes().unwrap()
        );
    }

    fn mainnet_promotion_fixture(
        account: u128,
        alias: &str,
        second_revision: bool,
    ) -> LaunchConfig {
        let mut config = sample_live_config();
        config.strategy_ref = StrategyRef::DriftScript {
            path: PathBuf::from("/trusted/alpha.drift"),
        };
        if let SessionMode::Live {
            network,
            credentials_ref,
            ..
        } = &mut config.mode
        {
            *network = BinanceNetwork::Mainnet;
            *credentials_ref = alias.into();
        }
        config.promotion = Some(PromotionRuntimeConfig {
            clickhouse_url: "https://registry.example.invalid:8123".into(),
            research_store_path: PathBuf::from("/trusted/research"),
            strategy_name: "alpha".into(),
            version: 1,
            validation_receipt_id: "selected-receipt".into(),
            dataset_selection: None,
            exchange_account_sha256: None,
            catalog_selection: Some(
                crate::account_catalog::runtime_selection_tests::test_runtime_selection_for(
                    account,
                    alias,
                    second_revision,
                ),
            ),
        });
        config.validate().unwrap();
        config
    }

    #[test]
    fn exchange_account_commitment_changes_release_configuration_and_is_required_for_admission() {
        let mut config = mainnet_promotion_fixture(42, "binance-main", false);
        let old = config.promotion_configuration_bytes().unwrap();
        assert!(
            config
                .promotion
                .as_ref()
                .unwrap()
                .require_exchange_account(BinanceNetwork::Mainnet)
                .is_err()
        );
        config.promotion.as_mut().unwrap().exchange_account_sha256 = Some("a".repeat(64));
        let first = config.promotion_configuration_bytes().unwrap();
        assert_ne!(old, first);
        assert_eq!(
            config
                .promotion_account_scope()
                .unwrap()
                .unwrap()
                .exchange_account_sha256,
            Some("a".repeat(64))
        );
        assert!(
            config
                .promotion
                .as_ref()
                .unwrap()
                .require_exchange_account(BinanceNetwork::Mainnet)
                .is_ok()
        );
        config.promotion.as_mut().unwrap().exchange_account_sha256 = Some("b".repeat(64));
        assert_ne!(first, config.promotion_configuration_bytes().unwrap());
        for invalid in ["", "abc", &"A".repeat(64), &"/".repeat(64)] {
            config.promotion.as_mut().unwrap().exchange_account_sha256 = Some(invalid.into());
            assert!(config.validate().is_err());
            assert!(config.promotion_configuration_bytes().is_err());
        }
        config.promotion.as_mut().unwrap().exchange_account_sha256 = Some("a".repeat(64));
        config.promotion.as_mut().unwrap().catalog_selection = None;
        assert!(config.validate().is_err());
    }

    #[test]
    fn independent_dataset_selection_does_not_change_prevalidation_configuration_bytes() {
        let mut config = mainnet_promotion_fixture(42, "binance-main", false);
        let prior = config.promotion_configuration_bytes().unwrap();
        config.promotion.as_mut().unwrap().dataset_selection = Some(PromotionDatasetSelection {
            selection_path: "/trusted/datasets.json".into(),
            selection_sha256: "a".repeat(64),
            manifest_directory: "/trusted/manifests".into(),
        });
        assert!(config.validate().is_ok());
        assert_eq!(prior, config.promotion_configuration_bytes().unwrap());
        let serialized = serde_json::to_vec(&config).unwrap();
        let reloaded: LaunchConfig = serde_json::from_slice(&serialized).unwrap();
        assert_eq!(
            reloaded.promotion.unwrap().dataset_selection,
            config.promotion.unwrap().dataset_selection
        );
    }

    #[test]
    fn promotion_configuration_binds_account_even_with_identical_trading_policy() {
        let first = mainnet_promotion_fixture(42, "binance-main", false);
        let second = mainnet_promotion_fixture(43, "binance-main", false);
        let first_scope = first.promotion_account_scope().unwrap().unwrap();
        let second_scope = second.promotion_account_scope().unwrap().unwrap();
        assert_ne!(first_scope.account_id, second_scope.account_id);
        assert_ne!(
            first_scope.configuration_sha256,
            second_scope.configuration_sha256
        );
        assert_ne!(
            first.promotion_configuration_bytes().unwrap(),
            second.promotion_configuration_bytes().unwrap()
        );
        let changed_alias = mainnet_promotion_fixture(42, "binance-other", false);
        assert_ne!(
            first.promotion_configuration_bytes().unwrap(),
            changed_alias.promotion_configuration_bytes().unwrap()
        );
        let changed_revision = mainnet_promotion_fixture(42, "binance-main", true);
        assert_eq!(
            changed_revision
                .promotion_account_scope()
                .unwrap()
                .unwrap()
                .configuration_revision,
            2
        );
        assert_ne!(
            first.promotion_configuration_bytes().unwrap(),
            changed_revision.promotion_configuration_bytes().unwrap()
        );
    }

    #[test]
    fn scoped_configuration_does_not_reveal_connection_or_catalog_history() {
        let first = mainnet_promotion_fixture(42, "binance-main", false);
        let mut second = first.clone();
        second.session_id = "private-session-identifier".into();
        second.gateway_url = "ws://private-gateway.invalid/market".into();
        second.strategy_ref = StrategyRef::DriftScript {
            path: PathBuf::from("/private/path/strategy.drift"),
        };
        if let SessionMode::Live {
            ems_postgres_url, ..
        } = &mut second.mode
        {
            *ems_postgres_url =
                "postgres://private-user:private-secret@private-db.invalid/other".into();
        }
        let promotion = second.promotion.as_mut().unwrap();
        promotion.clickhouse_url = "https://private-registry.invalid".into();
        promotion.research_store_path = "/private/artifacts".into();
        let raw = second.promotion_configuration_bytes().unwrap();
        assert_eq!(raw, first.promotion_configuration_bytes().unwrap());
        let text = std::str::from_utf8(&raw).unwrap();
        for private in [
            "private-",
            "/private/",
            "binance-main",
            "selected-receipt",
            "catalog_selection",
            "credentials_ref\":\"binance-main",
        ] {
            assert!(!text.contains(private), "{private}");
        }
        let envelope: serde_json::Value = serde_json::from_slice(&raw).unwrap();
        assert_eq!(envelope["schema_version"], 2);
        assert_eq!(envelope["kind"], "account_bound_promotion_configuration");
        assert_eq!(
            envelope["account_scope"],
            serde_json::to_value(first.promotion_account_scope().unwrap().unwrap()).unwrap()
        );
        assert!(envelope["configuration"]["promotion"].is_null());
    }

    #[test]
    fn scoped_configuration_is_stable_for_extended_history_at_same_revision() {
        let first = mainnet_promotion_fixture(42, "binance-main", false);
        let mut extended = mainnet_promotion_fixture(42, "binance-main", true);
        let selected = extended
            .promotion
            .as_mut()
            .unwrap()
            .catalog_selection
            .as_mut()
            .unwrap();
        selected.selected_receipt = selected.selection.receipts[0].clone();
        assert!(extended.validate().is_ok());
        assert_eq!(
            first.promotion_configuration_bytes().unwrap(),
            extended.promotion_configuration_bytes().unwrap()
        );
    }

    #[test]
    fn invalid_mainnet_catalog_or_launch_never_yields_promotion_bytes() {
        let selected = mainnet_promotion_fixture(42, "binance-main", false);
        for mode in [
            "missing_promotion",
            "missing_catalog",
            "changed_receipt",
            "changed_alias",
            "changed_risk",
        ] {
            let mut bad = selected.clone();
            match mode {
                "missing_promotion" => bad.promotion = None,
                "missing_catalog" => bad.promotion.as_mut().unwrap().catalog_selection = None,
                "changed_receipt" => {
                    bad.promotion
                        .as_mut()
                        .unwrap()
                        .catalog_selection
                        .as_mut()
                        .unwrap()
                        .selected_receipt
                        .sha256 = "a".repeat(64)
                }
                "changed_alias" => {
                    if let SessionMode::Live {
                        credentials_ref, ..
                    } = &mut bad.mode
                    {
                        *credentials_ref = "different-alias".into();
                    }
                }
                "changed_risk" => {
                    if let SessionMode::Live { risk_limits, .. } = &mut bad.mode {
                        risk_limits.max_order_notional = dec!(101);
                    }
                }
                _ => unreachable!(),
            }
            assert!(bad.promotion_configuration_bytes().is_err(), "{mode}");
        }
    }

    #[test]
    fn legacy_account_agnostic_mainnet_configuration_cannot_match_new_release() {
        use apexes_research::{Artifact, ArtifactKind};
        use std::collections::BTreeMap;
        let selected = mainnet_promotion_fixture(42, "binance-main", false);
        let mut legacy = selected.clone();
        legacy.session_id.clear();
        legacy.gateway_url.clear();
        legacy.promotion = None;
        legacy.strategy_ref = StrategyRef::DriftScript {
            path: PathBuf::from("<verified-strategy-source>"),
        };
        if let SessionMode::Live {
            credentials_ref,
            ems_postgres_url,
            ..
        } = &mut legacy.mode
        {
            credentials_ref.clear();
            ems_postgres_url.clear();
        }
        let old_bytes = serde_json::to_vec(&serde_json::to_value(legacy).unwrap()).unwrap();
        let new_bytes = selected.promotion_configuration_bytes().unwrap();
        assert_ne!(old_bytes, new_bytes);
        let artifact = |bytes| {
            Artifact::new(
                ArtifactKind::Configuration,
                "live-configuration",
                "1",
                BTreeMap::new(),
                bytes,
            )
            .unwrap()
            .id()
            .unwrap()
        };
        assert_ne!(artifact(old_bytes), artifact(new_bytes));
    }

    fn config_date_range(config: &LaunchConfig) -> Range<NaiveDate> {
        match &config.mode {
            SessionMode::Backtest { date_range, .. } => date_range.clone(),
            _ => panic!("expected SessionMode::Backtest"),
        }
    }
}

#[cfg(test)]
mod historical_selection_tests {
    use super::tests::sample_backtest_config;
    use super::*;

    #[test]
    fn historical_evidence_is_opt_in_and_refuses_invalid_mode_or_commitment() {
        let mut config = sample_backtest_config();
        let original = serde_json::to_value(&config).unwrap();
        assert!(original.get("historical_evidence").is_none());
        let selected = HistoricalEvidenceSelection {
            manifest: EvidenceFileSelection {
                path: std::env::temp_dir().join("manifest.json"),
                expected_sha256: "a".repeat(64),
            },
            rules: None,
            rule_archive: None,
        };
        config.historical_evidence = Some(selected.clone());
        assert!(config.validate().is_ok());
        let roundtrip: LaunchConfig =
            serde_json::from_value(serde_json::to_value(&config).unwrap()).unwrap();
        assert_eq!(roundtrip.historical_evidence, Some(selected.clone()));
        let raw = serde_json::to_value(&roundtrip).unwrap();
        assert!(raw["historical_evidence"].get("rule_archive").is_none());
        let mut orphan = config.clone();
        orphan.historical_evidence.as_mut().unwrap().rule_archive =
            Some(HistoricalRuleArchiveSelection {
                declaration: selected.manifest.clone(),
                response: selected.manifest.clone(),
            });
        assert!(matches!(
            orphan.validate(),
            Err(LaunchConfigError::HistoricalEvidence(_))
        ));
        config
            .historical_evidence
            .as_mut()
            .unwrap()
            .manifest
            .expected_sha256 = "A".repeat(64);
        assert!(matches!(
            config.validate(),
            Err(LaunchConfigError::HistoricalEvidence(_))
        ));
        config.historical_evidence = Some(selected.clone());
        config.historical_evidence.as_mut().unwrap().manifest.path = "relative.json".into();
        assert!(config.validate().is_err());
        config.historical_evidence = Some(selected.clone());
        config.historical_evidence.as_mut().unwrap().rules = Some(selected.manifest.clone());
        assert!(config.validate().is_err());
        config.historical_evidence = Some(selected);
        config.mode = SessionMode::Paper;
        assert!(matches!(
            config.validate(),
            Err(LaunchConfigError::HistoricalEvidence(_))
        ));
    }
}
