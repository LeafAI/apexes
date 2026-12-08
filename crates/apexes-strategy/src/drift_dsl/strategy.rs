//! [`DriftScriptStrategy`]: a [`crate::Strategy`] implementation that runs
//! a user-authored Drift Script (`.drift`) file as the strategy's decision
//! logic, so researchers can iterate on strategy behavior without a Rust
//! compile cycle.

use super::global_state::GlobalCheckpoint;
use super::params::ParamCheckpoint;
use super::symbol_state::{InstrumentKey, ScriptCheckpoint};
use crate::checkpoint::{CheckpointError, MAX_PAYLOAD_BYTES, ValidatedState};
use drift_script::{DriftValue, Interpreter, ScriptParser, Stmt};
use rust_decimal::Decimal;
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use crate::drift_dsl::bindings::build_ctx_drift_value;
use crate::drift_dsl::convert::{
    demo_order_intents_from_drift_value, market_event_to_drift_value,
    order_intents_from_drift_value,
};
use crate::drift_dsl::params::ParamStore;
use crate::error::StrategyError;
use crate::strategy::{OrderIntent, Strategy, StrategyContext};

#[derive(Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct ScopedConfig {
    source_sha256: String,
    instruments: Vec<InstrumentKey>,
    initial_params: ParamCheckpoint,
}

#[derive(serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct ScopedPayload {
    config: ScopedConfig,
    params: ParamCheckpoint,
    state: ScriptCheckpoint,
}

#[derive(Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct ScopedGlobalConfig {
    scoped: ScopedConfig,
    global_names: Vec<String>,
}

#[derive(serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct ScopedGlobalPayload {
    config: ScopedGlobalConfig,
    params: ParamCheckpoint,
    state: ScriptCheckpoint,
    globals: GlobalCheckpoint,
}

/// V2 can intentionally contain an empty exported-global inventory.
/// Keep the original explicit exported-global constructors strict.
#[derive(Clone, Copy, PartialEq, Eq)]
enum GlobalMode {
    Disabled,
    Required,
    Optional,
}

/// Immutable policy of the dedicated one-symbol demo interpreter. This is
/// admission for an intent, not exchange identity or dispatch authority.
struct DemoReduceOnlyScope {
    symbol: String,
    leverage: Decimal,
    margin_mode: apexes_core::MarginMode,
}

impl DemoReduceOnlyScope {
    fn validate(
        &self,
        intents: &[OrderIntent],
        event: &apexes_core::MarketEvent,
        ctx: &StrategyContext<'_>,
    ) -> Result<(), String> {
        if !intents.iter().any(|intent| intent.reduce_only) {
            return Ok(());
        }
        let refuse = || {
            "demo reduce-only requires one matching settled position and no working order"
                .to_string()
        };
        let [intent] = intents else {
            return Err(refuse());
        };
        if event.symbol() != self.symbol
            || event.venue() != apexes_core::Venue::Binance
            || intent.symbol != self.symbol
            || intent.leverage != Some(self.leverage)
            || intent.margin_mode != Some(self.margin_mode)
            || !ctx.open_orders.is_empty()
            || !ctx.open_parent_orders.is_empty()
        {
            return Err(refuse());
        }
        let position = ctx.positions.get(&self.symbol).ok_or_else(refuse)?;
        if ctx.positions.len() != 1
            || position.symbol != self.symbol
            || position.leverage != Some(self.leverage)
            || position.margin_mode != Some(self.margin_mode)
            || position.average_entry_price <= Decimal::ZERO
            || position.allocated_margin <= Decimal::ZERO
            || position.quantity.is_zero()
            || intent.quantity > position.quantity.abs()
            || !matches!(
                (position.quantity.is_sign_positive(), intent.side),
                (true, apexes_core::Side::Sell) | (false, apexes_core::Side::Buy)
            )
        {
            return Err(refuse());
        }
        Ok(())
    }
}

/// Runs a `.drift` script's top-level `on_market_event(event, ctx)`
/// function as a [`Strategy`] implementation. The script is parsed and its
/// top-level statements executed exactly once, at construction
/// ([`DriftScriptStrategy::from_file`]); `drift-script-math`'s `math.*`
/// bindings are registered automatically, so scripts can use
/// `math.mean()`/`math.stddev()`/etc. out of the box.
///
/// A script's `param(name, default)` calls read/write a shared
/// [`ParamStore`] (`self.params`) -- see `crate::drift_dsl::params` for
/// the full top-level-vs-inside-`on_market_event` hot-reload semantics.
/// Scoped checkpointing is explicitly opt-in.
pub struct DriftScriptStrategy {
    interpreter: Interpreter,
    on_market_event_fn: DriftValue,
    on_order_outcome_fn: Option<DriftValue>,
    on_fill_fn: Option<DriftValue>,
    on_order_terminal_fn: Option<DriftValue>,
    on_parent_outcome_fn: Option<DriftValue>,
    params: Arc<ParamStore>,
    symbol_state: super::symbol_state::ScriptState,
    checkpoint_config: Option<ScopedConfig>,
    checkpoint_instruments: Option<Vec<apexes_core::Instrument>>,
    checkpoint_config_sha256: Option<String>,
    checkpoint_global_config: Option<ScopedGlobalConfig>,
    global_state_invalid: bool,
    demo_reduce_only_scope: Option<DemoReduceOnlyScope>,
    timers: Option<super::timers::DriftTimers>,
}

impl DriftScriptStrategy {
    /// Reads and parses `path`, executes its top-level statements (so a
    /// `function on_market_event(event, ctx) { ... }` declaration enters
    /// the interpreter's environment), then resolves that function's
    /// value. Returns `Err` if the file cannot be read, fails to parse, or
    /// does not define a callable `on_market_event` function at the top
    /// level -- construction fails closed, never producing a
    /// partially-usable instance.
    pub fn from_file(path: &Path) -> Result<Self, StrategyError> {
        Self::from_file_inner(
            path,
            std::collections::HashMap::new(),
            None,
            None,
            GlobalMode::Disabled,
        )
    }

    /// Like `from_file`, but registers a `param(name, default)` native
    /// function (see `crate::drift_dsl::params::register_to`) that
    /// returns `overrides.get(name)` when present, otherwise `default`.
    /// Intended for parameter-optimization callers (`apexes-optimize`)
    /// that need to re-construct the same script with different
    /// parameter values across many backtest runs.
    pub fn from_file_with_params(
        path: &Path,
        overrides: std::collections::HashMap<String, rust_decimal::Decimal>,
    ) -> Result<Self, StrategyError> {
        Self::from_file_inner(path, overrides, None, None, GlobalMode::Disabled)
    }

    /// Explicitly opt in for a script whose complete risk-relevant mutable
    /// state is confined to ctx.state_*, ctx.indicators and ctx.time, plus
    /// the parameter store. Top-level initialization must be deterministic;
    /// arbitrary interpreter globals, closures and legacy global indicators
    /// are NOT checkpointed. The caller must qualify that restriction before
    /// opting in. Existing constructors retain their legacy behavior.
    pub fn from_file_with_scoped_checkpoints(
        path: &Path,
        overrides: HashMap<String, Decimal>,
        instruments: &[apexes_core::Instrument],
    ) -> Result<Self, StrategyError> {
        Self::from_file_inner(
            path,
            overrides,
            Some(instruments),
            None,
            GlobalMode::Disabled,
        )
    }

    /// Opt in to checkpointing bounded, explicitly exported mutable globals
    /// in addition to scoped instrument state, indicators, time gates and
    /// parameters. Only `export let` / `export var` bindings with plain
    /// serializable values are included; functions, closures and other
    /// interpreter internals remain excluded. The source must still be
    /// deterministic at construction, and restore is only for an isolated
    /// candidate strategy, not live startup authority.
    pub fn from_file_with_scoped_global_checkpoints(
        path: &Path,
        overrides: HashMap<String, Decimal>,
        instruments: &[apexes_core::Instrument],
    ) -> Result<Self, StrategyError> {
        Self::from_file_inner(
            path,
            overrides,
            Some(instruments),
            None,
            GlobalMode::Required,
        )
    }

    /// Verified-source variant of the explicit exported-global checkpoint
    /// constructor. The supplied digest is checked against the exact bytes
    /// parsed by this constructor, before interpreter evaluation.
    pub fn from_file_with_verified_scoped_global_checkpoints(
        path: &Path,
        overrides: HashMap<String, Decimal>,
        instruments: &[apexes_core::Instrument],
        expected_source_sha256: &str,
    ) -> Result<Self, StrategyError> {
        Self::from_file_inner(
            path,
            overrides,
            Some(instruments),
            Some(expected_source_sha256),
            GlobalMode::Required,
        )
    }

    /// Construct only from exact independently selected source bytes. The
    /// hash is checked on the same bytes that are parsed, before evaluation.
    pub fn from_file_with_verified_scoped_checkpoints(
        path: &Path,
        overrides: HashMap<String, Decimal>,
        instruments: &[apexes_core::Instrument],
        expected_source_sha256: &str,
    ) -> Result<Self, StrategyError> {
        Self::from_file_inner(
            path,
            overrides,
            Some(instruments),
            Some(expected_source_sha256),
            GlobalMode::Disabled,
        )
    }

    /// Exact hash of the source bytes used for this scoped constructor.
    pub fn scoped_source_sha256(&self) -> Option<&str> {
        self.checkpoint_config
            .as_ref()
            .map(|config| config.source_sha256.as_str())
    }

    /// Versioned, domain-separated digest of the exact source hash, initial
    /// parameter checkpoint and sorted full instrument specifications. Use
    /// this at capture time in the independently retained StateIdentity.
    /// It is not a fingerprint of the entire engine or exchange environment.
    pub fn scoped_config_sha256(&self) -> Option<&str> {
        self.checkpoint_config_sha256.as_deref()
    }

    fn from_file_inner(
        path: &Path,
        overrides: std::collections::HashMap<String, rust_decimal::Decimal>,
        checkpoint_instruments: Option<&[apexes_core::Instrument]>,
        expected_source_sha256: Option<&str>,
        checkpoint_globals: GlobalMode,
    ) -> Result<Self, StrategyError> {
        let source = std::fs::read_to_string(path).map_err(|source| StrategyError::Io {
            path: PathBuf::from(path),
            source,
        })?;
        Self::from_source_inner(
            &source,
            overrides,
            checkpoint_instruments,
            expected_source_sha256,
            checkpoint_globals,
        )
    }

    /// Parse retained source bytes without rereading a mutable file. The caller
    /// supplies a trusted offline runtime and independently selected source hash.
    pub fn from_verified_source(
        source: &str,
        expected_source_sha256: &str,
    ) -> Result<Self, StrategyError> {
        Self::from_source_inner(
            source,
            HashMap::new(),
            None,
            Some(expected_source_sha256),
            GlobalMode::Disabled,
        )
    }

    /// Parse exact promoted source bytes with immutable registry parameters.
    pub fn from_verified_source_with_params(
        source: &str,
        overrides: HashMap<String, Decimal>,
        expected_source_sha256: &str,
    ) -> Result<Self, StrategyError> {
        Self::from_source_inner(
            source,
            overrides,
            None,
            Some(expected_source_sha256),
            GlobalMode::Disabled,
        )
    }

    /// Dedicated USD-M Futures demo source constructor. Unlike every generic,
    /// promoted, checkpoint or file constructor, this admits the canonical
    /// `reduce_only: true` intent after exact selected contract/position checks.
    /// It neither authorizes exchange access nor enables live checkpoint resume.
    pub fn from_verified_futures_demo_source_with_params(
        source: &str,
        overrides: HashMap<String, Decimal>,
        expected_source_sha256: &str,
        symbol: &str,
        leverage: u8,
        margin_mode: apexes_core::MarginMode,
    ) -> Result<Self, StrategyError> {
        if !(1..=5).contains(&leverage)
            || !apexes_core::order::reduce_only_scope(
                apexes_core::AssetClass::Perpetual,
                apexes_core::Venue::Binance,
                symbol,
                apexes_core::OrderType::Market,
                Decimal::ONE,
                None,
                None,
            )
        {
            return Err(StrategyError::DemoOrderScope);
        }
        let mut strategy =
            Self::from_verified_source_with_params(source, overrides, expected_source_sha256)?;
        if strategy.timers.is_some() {
            return Err(StrategyError::TimerContract);
        }
        strategy.demo_reduce_only_scope = Some(DemoReduceOnlyScope {
            symbol: symbol.into(),
            leverage: Decimal::from(leverage),
            margin_mode,
        });
        Ok(strategy)
    }

    /// Parse exact promoted source bytes with immutable parameters and the
    /// instrument-scoped checkpoint contract used by live recovery.
    pub fn from_verified_source_with_scoped_checkpoints(
        source: &str,
        overrides: HashMap<String, Decimal>,
        instruments: &[apexes_core::Instrument],
        expected_source_sha256: &str,
    ) -> Result<Self, StrategyError> {
        Self::from_source_inner(
            source,
            overrides,
            Some(instruments),
            Some(expected_source_sha256),
            GlobalMode::Disabled,
        )
    }

    /// Explicit schema-V2 offline constructor for scripts with zero or more
    /// exported mutable globals. Even with an empty global inventory, the
    /// V2 transactional and exact payload admission rules apply. The caller
    /// must qualify that all other risk-relevant state is in the supported
    /// scoped domains. This does not authorize live restore or migrate V1 bytes.
    pub fn from_file_with_scoped_v2_checkpoints(
        path: &Path,
        overrides: HashMap<String, Decimal>,
        instruments: &[apexes_core::Instrument],
    ) -> Result<Self, StrategyError> {
        Self::from_file_inner(
            path,
            overrides,
            Some(instruments),
            None,
            GlobalMode::Optional,
        )
    }

    /// Construct V2 from retained source bytes and an independently selected
    /// SHA-256 digest. No file is reread; no source executes before its digest
    /// matches. Supports an intentionally empty exported-global inventory.
    pub fn from_verified_source_with_scoped_v2_checkpoints(
        source: &str,
        overrides: HashMap<String, Decimal>,
        instruments: &[apexes_core::Instrument],
        expected_source_sha256: &str,
    ) -> Result<Self, StrategyError> {
        Self::from_source_inner(
            source,
            overrides,
            Some(instruments),
            Some(expected_source_sha256),
            GlobalMode::Optional,
        )
    }

    fn from_source_inner(
        source: &str,
        overrides: HashMap<String, Decimal>,
        checkpoint_instruments: Option<&[apexes_core::Instrument]>,
        expected_source_sha256: Option<&str>,
        checkpoint_globals: GlobalMode,
    ) -> Result<Self, StrategyError> {
        let checkpoint_scope = checkpoint_instruments
            .map(InstrumentKey::from_instruments)
            .transpose()?;
        let source_sha256 = format!("{:x}", Sha256::digest(source.as_bytes()));
        if expected_source_sha256.is_some_and(|expected| expected != source_sha256) {
            return Err(CheckpointError::Identity.into());
        }
        let stmts = ScriptParser::new()
            .parse(source)
            .map_err(|e| StrategyError::Parse(e.to_string()))?;

        let global_names = if checkpoint_globals != GlobalMode::Disabled {
            let names = exported_mutable_globals(&stmts)?;
            if checkpoint_globals == GlobalMode::Required && names.is_empty() {
                return Err(CheckpointError::Identity.into());
            }
            Some(names)
        } else {
            None
        };

        let mut interpreter = Interpreter::new();
        drift_script_math::register_to(&interpreter);
        crate::drift_dsl::indicators::register_to(&interpreter);
        crate::drift_dsl::signals::register_to(&interpreter);
        let params = Arc::new(ParamStore::new(overrides));
        crate::drift_dsl::params::register_to(&interpreter, Arc::clone(&params));

        let handle = tokio::runtime::Handle::current();
        handle
            .block_on(interpreter.evaluate(&stmts))
            .map_err(|e| StrategyError::Parse(e.to_string()))?;

        let on_market_event_fn = interpreter
            .env()
            .get("on_market_event")
            .ok_or(StrategyError::MissingEntryPoint)?;

        if !matches!(on_market_event_fn, DriftValue::Function(_)) {
            return Err(StrategyError::EntryPointNotCallable);
        }

        let on_order_outcome_fn = interpreter.env().get("on_order_outcome");
        if on_order_outcome_fn
            .as_ref()
            .is_some_and(|f| !matches!(f, DriftValue::Function(_)))
        {
            return Err(StrategyError::OrderOutcomeNotCallable);
        }

        let on_fill_fn = interpreter.env().get("on_fill");
        if on_fill_fn
            .as_ref()
            .is_some_and(|f| !matches!(f, DriftValue::Function(_)))
        {
            return Err(StrategyError::FillCallbackNotCallable);
        }

        let on_order_terminal_fn = interpreter.env().get("on_order_terminal");
        if on_order_terminal_fn
            .as_ref()
            .is_some_and(|f| !matches!(f, DriftValue::Function(_)))
        {
            return Err(StrategyError::TerminalCallbackNotCallable);
        }

        let on_parent_outcome_fn = interpreter.env().get("on_parent_outcome");
        if on_parent_outcome_fn
            .as_ref()
            .is_some_and(|f| !matches!(f, DriftValue::Function(_)))
        {
            return Err(StrategyError::ParentCallbackNotCallable);
        }

        if checkpoint_globals != GlobalMode::Disabled
            && [
                "on_market_event",
                "on_warmup_event",
                "on_order_outcome",
                "on_fill",
                "on_order_terminal",
                "on_parent_outcome",
            ]
            .iter()
            .any(|name| {
                matches!(interpreter.env().get(name), Some(DriftValue::Function(function)) if function.async_)
            })
        {
            // Drift async functions spawn a task immediately. Such work
            // cannot be contained by the synchronous rollback boundary.
            return Err(CheckpointError::Unsupported.into());
        }

        let checkpoint_config = match checkpoint_scope {
            Some(instruments) => Some(ScopedConfig {
                source_sha256,
                instruments,
                initial_params: params.checkpoint()?,
            }),
            None => None,
        };
        let (checkpoint_config_sha256, checkpoint_global_config) =
            match (&checkpoint_config, checkpoint_instruments, global_names) {
                (Some(config), Some(instruments), Some(global_names)) => {
                    let mut instruments = instruments.iter().collect::<Vec<_>>();
                    instruments.sort_by_key(|i| (format!("{:?}", i.venue), i.symbol.as_str()));
                    let global_config = ScopedGlobalConfig {
                        scoped: config.clone(),
                        global_names,
                    };
                    let bytes = serde_json::to_vec(&(
                        "apexes.scoped-drift-global-config.v1",
                        &global_config,
                        instruments,
                    ))
                    .map_err(|_| CheckpointError::Payload)?;
                    (
                        Some(format!("{:x}", Sha256::digest(bytes))),
                        Some(global_config),
                    )
                }
                (Some(config), Some(instruments), None) => {
                    let mut instruments = instruments.iter().collect::<Vec<_>>();
                    instruments.sort_by_key(|i| (format!("{:?}", i.venue), i.symbol.as_str()));
                    let bytes =
                        serde_json::to_vec(&("apexes.scoped-drift-config.v1", config, instruments))
                            .map_err(|_| CheckpointError::Payload)?;
                    (Some(format!("{:x}", Sha256::digest(bytes))), None)
                }
                _ => (None, None),
            };
        let timers =
            super::timers::DriftTimers::discover(&interpreter, checkpoint_config.is_some())?;
        let result = Self {
            interpreter,
            on_parent_outcome_fn,
            on_order_terminal_fn,
            on_fill_fn,
            on_order_outcome_fn,
            on_market_event_fn,
            params,
            symbol_state: Default::default(),
            checkpoint_config,
            checkpoint_instruments: checkpoint_instruments.map(<[_]>::to_vec),
            checkpoint_config_sha256,
            checkpoint_global_config,
            global_state_invalid: false,
            demo_reduce_only_scope: None,
            timers,
        };
        // Preserve the existing constructor contract for an unsupported
        // initial global image: it is inspectable but all callbacks/capture
        // refuse it. A valid image exceeding the byte limit is rejected.
        if matches!(
            result.checkpoint_budget_fits(false, None),
            Err(CheckpointError::TooLarge)
        ) {
            return Err(CheckpointError::TooLarge.into());
        }
        Ok(result)
    }
}

fn exported_mutable_globals(stmts: &[Stmt]) -> Result<Vec<String>, CheckpointError> {
    let mut names = stmts
        .iter()
        .filter_map(|stmt| {
            let Stmt::ExportDecl { decl, .. } = stmt else {
                return None;
            };
            match decl.as_ref() {
                Stmt::VariableDecl {
                    name,
                    mutable: true,
                    ..
                } => Some(name.clone()),
                _ => None,
            }
        })
        .collect::<Vec<_>>();
    names.sort();
    GlobalCheckpoint::validate_names(&names)?;
    Ok(names)
}

/// Explicit offline warm-up failure. A failed candidate must be discarded;
/// non-exported interpreter globals and parameter writes are not transactional.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum WarmupError {
    #[error("scoped checkpoints and a callable on_warmup_event are required")]
    Unsupported,
    #[error("warm-up observation is outside scope or not yet available")]
    Observation,
    #[error("warm-up callback failed")]
    Callback,
    #[error("warm-up callback must return an empty array")]
    NonemptyReturn,
    #[error("warm-up scoped state operation rejected")]
    State,
}

impl DriftScriptStrategy {
    /// Legacy/v1 strategies retain their previous callback semantics.
    /// V2 must start from a bounded checkpointable exported-global image.
    fn begin_global_callback(&self) -> Result<Option<GlobalCheckpoint>, CheckpointError> {
        if self.global_state_invalid {
            return Err(CheckpointError::Payload);
        }
        self.checkpoint_global_config
            .as_ref()
            .map(|config| GlobalCheckpoint::capture(&self.interpreter, &config.global_names))
            .transpose()
    }

    fn begin_param_admission(
        &self,
    ) -> Result<Option<super::params::ParamAdmission>, CheckpointError> {
        if self.checkpoint_global_config.is_some() {
            self.params.begin_admission().map(Some)
        } else {
            Ok(None)
        }
    }

    fn callback_is_admissible(&self, callback: &DriftValue) -> bool {
        self.checkpoint_global_config.is_none()
            || matches!(callback, DriftValue::Function(function) if !function.async_)
    }

    /// Compute the remaining exact byte allowance for the state field.
    /// A separate empty-state serialization preserves the canonical struct
    /// framing and accounts for the immutable config, prospective parameter
    /// image and exported globals, including JSON escaping.
    fn checkpoint_state_budget(
        &self,
        include_pending: bool,
        override_value: Option<(&str, Decimal)>,
    ) -> Result<Option<usize>, CheckpointError> {
        let Some(config) = &self.checkpoint_global_config else {
            return Ok(None);
        };
        let globals = self
            .begin_global_callback()?
            .ok_or(CheckpointError::Payload)?;
        let base = ScopedGlobalPayload {
            config: config.clone(),
            params: self
                .params
                .checkpoint_candidate(include_pending, override_value)?,
            state: ScriptCheckpoint::empty(),
            globals,
        };
        let bytes = super::checkpoint_budget::encoded_len(&base, MAX_PAYLOAD_BYTES)?;
        let empty = super::checkpoint_budget::encoded_len(&base.state, MAX_PAYLOAD_BYTES)?;
        Ok(Some(MAX_PAYLOAD_BYTES - bytes + empty))
    }

    fn checkpoint_budget_fits(
        &self,
        include_pending: bool,
        override_value: Option<(&str, Decimal)>,
    ) -> Result<(), CheckpointError> {
        if let Some(limit) = self.checkpoint_state_budget(include_pending, override_value)? {
            self.symbol_state.checkpoint_size_after(None, limit)?;
        }
        Ok(())
    }

    fn finish_callback(
        &mut self,
        event: &apexes_core::MarketEvent,
        state: super::symbol_state::CallbackState,
        valid: bool,
    ) -> bool {
        if !valid {
            return self.symbol_state.finish(event, state, false);
        }
        match self.checkpoint_state_budget(true, None) {
            Ok(Some(limit)) => {
                self.symbol_state
                    .finish_with_budget(event, state, valid, Some(limit))
            }
            Ok(None) => self.symbol_state.finish(event, state, valid),
            Err(_) => self.symbol_state.finish(event, state, false),
        }
    }

    fn rollback_global_callback(&mut self, before: Option<GlobalCheckpoint>) {
        if let (Some(before), Some(config)) = (before, &self.checkpoint_global_config)
            && before
                .restore(&self.interpreter, &config.global_names)
                .is_err()
        {
            // Do not resume callbacks or publish a checkpoint after an
            // unexpected failure to restore the previously admitted state.
            self.global_state_invalid = true;
            tracing::error!("exported global rollback failed; strategy callbacks disabled");
        }
    }

    fn call_outcome(&mut self, callback: DriftValue, value: DriftValue, name: &str) {
        if self.timers.as_ref().is_some_and(|timers| !timers.usable()) {
            return;
        }
        if !self.callback_is_admissible(&callback) {
            tracing::error!(
                callback = name,
                "asynchronous scoped-global callback refused"
            );
            return;
        }
        let Ok(before) = self.begin_global_callback() else {
            tracing::error!(callback = name, "exported global admission refused");
            return;
        };
        let Ok(params) = self.begin_param_admission() else {
            tracing::error!(callback = name, "parameter declaration admission refused");
            return;
        };
        let handle = tokio::runtime::Handle::current();
        let success = handle
            .block_on(self.interpreter.call(callback, vec![value]))
            .is_ok();
        if !success || self.checkpoint_budget_fits(true, None).is_err() {
            self.rollback_global_callback(before);
            tracing::error!(
                callback = name,
                "outcome callback or exported global admission failed"
            );
        } else if let Some(params) = params {
            params.commit();
        }
    }

    /// Offline only, on an isolated candidate. Configured instrument metadata
    /// is detached and does not include session rules. No order, position, wallet,
    /// risk, or execution context is supplied, and the ordinary strategy
    /// callback is never invoked. The caller must verify the complete
    /// ordered history before calling this hook and discard on any failure.
    /// Trusted scoped scripts only; this is not an OS sandbox.
    pub fn warmup_observation(
        &mut self,
        event: &apexes_core::MarketEvent,
        observed_at: chrono::DateTime<chrono::Utc>,
    ) -> Result<(), WarmupError> {
        let config = self
            .checkpoint_config
            .as_ref()
            .ok_or(WarmupError::Unsupported)?;
        if !config.instruments.iter().any(|key| key.matches(event))
            || crate::event_time::TimeObservation::new(event, observed_at).is_err()
        {
            return Err(WarmupError::Observation);
        }
        let callback = self
            .interpreter
            .env()
            .get("on_warmup_event")
            .filter(|f| matches!(f, DriftValue::Function(_)))
            .ok_or(WarmupError::Unsupported)?;
        if !self.callback_is_admissible(&callback) {
            return Err(WarmupError::Unsupported);
        }
        let before = self
            .begin_global_callback()
            .map_err(|_| WarmupError::State)?;
        let params = self
            .begin_param_admission()
            .map_err(|_| WarmupError::State)?;
        let configured_market = self
            .checkpoint_instruments
            .as_deref()
            .map_or(DriftValue::Null, |instruments| {
                super::context_market::configured_market_value(event, instruments)
            });
        let mut ctx = DriftValue::Object(HashMap::from([
            (
                "now".into(),
                DriftValue::String(Arc::new(observed_at.to_rfc3339())),
            ),
            ("configured_market".into(), configured_market),
        ]));
        let state = self.symbol_state.begin(event, true);
        state.attach(&mut ctx);
        state.attach_time(&mut ctx, event, observed_at);
        let handle = tokio::runtime::Handle::try_current().map_err(|_| WarmupError::Callback)?;
        let result = handle.block_on(
            self.interpreter
                .call(callback, vec![market_event_to_drift_value(event), ctx]),
        );
        let valid = match result {
            Ok(DriftValue::Array(items)) if items.is_empty() => Ok(()),
            Ok(_) => Err(WarmupError::NonemptyReturn),
            Err(_) => Err(WarmupError::Callback),
        };
        let committed = self.finish_callback(event, state, valid.is_ok());
        if !committed {
            self.rollback_global_callback(before);
        }
        valid?;
        if !committed {
            return Err(WarmupError::State);
        }
        if let Some(params) = params {
            params.commit();
        }
        Ok(())
    }
}

impl Strategy for DriftScriptStrategy {
    fn timer_capacity(&self) -> Option<usize> {
        self.timers
            .as_ref()
            .map(super::timers::DriftTimers::capacity)
    }

    fn initialize_timers(
        &mut self,
        schedule: &mut crate::timer::TimerRegistration<'_>,
    ) -> Result<(), crate::timer::TimerError> {
        if let Some(timers) = &mut self.timers {
            timers.initialize(&mut self.interpreter, schedule)?;
        }
        Ok(())
    }

    fn update_timers(
        &mut self,
        event: &apexes_core::MarketEvent,
        schedule: &mut crate::timer::TimerRegistration<'_>,
    ) -> Result<(), crate::timer::TimerError> {
        if let Some(timers) = &mut self.timers {
            timers.update(&mut self.interpreter, event, schedule)?;
        }
        Ok(())
    }

    fn on_timer(
        &mut self,
        observation: crate::timer::TimerObservation,
        schedule: &mut crate::timer::TimerRegistration<'_>,
    ) -> Result<(), crate::timer::TimerError> {
        if let Some(timers) = &mut self.timers {
            timers.observe(&mut self.interpreter, observation, schedule)?;
        }
        Ok(())
    }

    fn on_market_event(
        &mut self,
        event: &apexes_core::MarketEvent,
        ctx: &StrategyContext,
    ) -> Vec<OrderIntent> {
        if self.timers.as_ref().is_some_and(|timers| !timers.usable()) {
            return Vec::new();
        }
        if self
            .checkpoint_config
            .as_ref()
            .is_some_and(|config| !config.instruments.iter().any(|key| key.matches(event)))
        {
            tracing::error!(
                symbol = event.symbol(),
                "event outside scoped checkpoint universe"
            );
            return Vec::new();
        }
        // Scoped recovery only admits observations available at the decision
        // clock, independently of whether the script calls a time gate. A
        // premature event must not reach any mutable interpreter domain.
        // The ordinary (non-checkpoint) constructor retains legacy behavior.
        if self.checkpoint_config.is_some()
            && crate::event_time::TimeObservation::new(event, ctx.now).is_err()
        {
            tracing::error!(
                symbol = event.symbol(),
                venue = ?event.venue(),
                "market observation unavailable at scoped decision clock"
            );
            return Vec::new();
        }
        // The checkpoint identity includes full configured instrument metadata.
        // Never let an explicitly supplied conflicting market context warm or
        // mutate that instrument's state. Missing optional metadata remains
        // supported, including data-only strategies and legacy callers.
        if let (Some(instruments), Some(market)) = (&self.checkpoint_instruments, ctx.market)
            && !instruments.iter().any(|instrument| {
                instrument.venue == event.venue()
                    && instrument.symbol == event.symbol()
                    && instrument == market.instrument()
            })
        {
            tracing::error!(
                symbol = event.symbol(),
                venue = ?event.venue(),
                "market context differs from scoped checkpoint instrument"
            );
            return Vec::new();
        }
        if !self.callback_is_admissible(&self.on_market_event_fn) {
            tracing::error!("asynchronous scoped-global market callback refused");
            return Vec::new();
        }
        let Ok(before) = self.begin_global_callback() else {
            tracing::error!("exported global admission refused; skipping market callback");
            return Vec::new();
        };
        let Ok(params) = self.begin_param_admission() else {
            tracing::error!("parameter declaration admission refused; skipping market callback");
            return Vec::new();
        };
        let mut ctx_value = build_ctx_drift_value(
            ctx.positions.clone(),
            ctx.balances.clone(),
            ctx.open_orders.clone(),
            ctx.now,
        );
        super::context_market::attach(&mut ctx_value, event, ctx);
        let state = self
            .symbol_state
            .begin(event, self.checkpoint_config.is_some());
        state.attach(&mut ctx_value);
        state.attach_time(&mut ctx_value, event, ctx.now);
        let event_value = market_event_to_drift_value(event);

        let handle = tokio::runtime::Handle::current();
        let call_result = handle.block_on(self.interpreter.call(
            self.on_market_event_fn.clone(),
            vec![event_value, ctx_value],
        ));

        let result = match call_result {
            Ok(value) => {
                let parsed = if let Some(scope) = &self.demo_reduce_only_scope {
                    demo_order_intents_from_drift_value(value).and_then(|intents| {
                        scope.validate(&intents, event, ctx)?;
                        Ok(intents)
                    })
                } else {
                    order_intents_from_drift_value(value)
                };
                match parsed {
                    Ok(intents) => Some(intents),
                    Err(msg) => {
                        tracing::error!("on_market_event returned an invalid value: {msg}");
                        None
                    }
                }
            }
            Err(e) => {
                tracing::error!("on_market_event script error: {e}");
                None
            }
        };
        if self.finish_callback(event, state, result.is_some()) {
            if let Some(params) = params {
                params.commit();
            }
            result.unwrap_or_default()
        } else {
            self.rollback_global_callback(before);
            if result.is_some() {
                tracing::error!(symbol = event.symbol(), venue = ?event.venue(), "symbol state or exported global operation rejected; discarding callback writes and intents");
            }
            vec![]
        }
    }

    fn on_order_outcome(&mut self, outcome: &crate::OrderOutcome<'_>) {
        if let Some(callback) = self.on_order_outcome_fn.clone() {
            self.call_outcome(
                callback,
                super::order_outcome::to_value(outcome),
                "on_order_outcome",
            );
        }
    }

    fn on_fill(&mut self, outcome: &crate::FillOutcome<'_>) {
        if let Some(callback) = self.on_fill_fn.clone() {
            self.call_outcome(callback, super::fill_outcome::to_value(outcome), "on_fill");
        }
    }

    fn on_order_terminal(&mut self, outcome: &crate::TerminalOutcome<'_>) {
        if let Some(callback) = self.on_order_terminal_fn.clone() {
            self.call_outcome(
                callback,
                super::terminal_outcome::to_value(outcome),
                "on_order_terminal",
            );
        }
    }

    fn on_parent_outcome(&mut self, outcome: &crate::ParentOutcome<'_>) {
        if let Some(callback) = self.on_parent_outcome_fn.clone() {
            self.call_outcome(
                callback,
                super::parent_outcome::to_value(outcome),
                "on_parent_outcome",
            );
        }
    }

    fn checkpoint_schema_version(&self) -> Option<u32> {
        if self.checkpoint_global_config.is_some() {
            Some(2)
        } else {
            self.checkpoint_config.as_ref().map(|_| 1)
        }
    }

    fn checkpoint_config_sha256(&self) -> Option<&str> {
        self.scoped_config_sha256()
    }

    fn checkpoint_source_sha256(&self) -> Option<&str> {
        self.scoped_source_sha256()
    }

    fn checkpoint_payload(&self) -> Result<String, CheckpointError> {
        if self.global_state_invalid {
            return Err(CheckpointError::Payload);
        }
        if let Some(config) = &self.checkpoint_global_config {
            let payload = ScopedGlobalPayload {
                config: config.clone(),
                params: self.params.checkpoint()?,
                state: self.symbol_state.checkpoint()?,
                globals: GlobalCheckpoint::capture(&self.interpreter, &config.global_names)?,
            };
            super::checkpoint_budget::encoded_len(&payload, MAX_PAYLOAD_BYTES)?;
            return serde_json::to_string(&payload).map_err(|_| CheckpointError::Payload);
        }
        let config = self
            .checkpoint_config
            .as_ref()
            .ok_or(CheckpointError::Unsupported)?;
        let payload = ScopedPayload {
            config: config.clone(),
            params: self.params.checkpoint()?,
            state: self.symbol_state.checkpoint()?,
        };
        serde_json::to_string(&payload).map_err(|_| CheckpointError::Payload)
    }

    fn restore_checkpoint(&mut self, state: &ValidatedState<'_>) -> Result<(), CheckpointError> {
        if self.global_state_invalid {
            return Err(CheckpointError::Payload);
        }
        if state.identity().payload_version == 2 {
            let config = self
                .checkpoint_global_config
                .as_ref()
                .ok_or(CheckpointError::Unsupported)?;
            let payload: ScopedGlobalPayload =
                serde_json::from_str(state.payload()).map_err(|_| CheckpointError::Payload)?;
            if serde_json::to_string(&payload).map_err(|_| CheckpointError::Payload)?
                != state.payload()
            {
                return Err(CheckpointError::Payload);
            }
            if &payload.config != config {
                return Err(CheckpointError::Identity);
            }
            let mut restored = payload
                .state
                .restore(&config.scoped.instruments, state.cursor().observed_at)?;
            restored.cache_checkpoint_sizes()?;
            // All global bytes and target binding mutability are checked before
            // any strategy-owned state is applied to this isolated candidate.
            self.params
                .restore_checkpoint(payload.params, &config.scoped.initial_params)?;
            payload
                .globals
                .restore(&self.interpreter, &config.global_names)?;
            self.symbol_state = restored;
            self.checkpoint_budget_fits(false, None)?;
            return Ok(());
        }

        if state.identity().payload_version != 1 {
            return Err(CheckpointError::Identity);
        }
        let config = self
            .checkpoint_config
            .as_ref()
            .ok_or(CheckpointError::Unsupported)?;
        let payload: ScopedPayload =
            serde_json::from_str(state.payload()).map_err(|_| CheckpointError::Payload)?;
        if serde_json::to_string(&payload).map_err(|_| CheckpointError::Payload)? != state.payload()
        {
            return Err(CheckpointError::Payload);
        }
        if &payload.config != config {
            return Err(CheckpointError::Identity);
        }
        let restored = payload
            .state
            .restore(&config.instruments, state.cursor().observed_at)?;
        self.params
            .restore_checkpoint(payload.params, &config.initial_params)?;
        self.symbol_state = restored;
        Ok(())
    }

    fn current_params(&self) -> HashMap<String, Decimal> {
        self.params.snapshot()
    }

    fn set_param(&mut self, name: &str, value: Decimal) -> Result<(), StrategyError> {
        // A script that never calls `param(name, ...)` for this exact
        // name has no way to know this name exists -- accept the write
        // anyway (store it), since a FUTURE param(name, ...) call (e.g.
        // the script gets edited and relaunched, or the name is simply
        // not yet reached in execution order) would then see it.
        // Returning UnknownParam here would require tracking "names
        // this script has ever declared", which `ParamStore`
        // intentionally does not do.
        self.checkpoint_budget_fits(false, Some((name, value)))?;
        self.params.set(name.to_string(), value);
        Ok(())
    }
}
