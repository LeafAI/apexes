//! Session launcher: the form an operator fills in, and the rules that turn
//! it into a validated [`LaunchRequest`]. No rendering and no I/O, so every
//! rule is unit-testable; `crate::launcher_view` draws it.
//!
//! Defaults are chosen for safety: Testnet, small order and position caps,
//! and mainnet needs the word `MAINNET` typed.

use std::path::PathBuf;
use std::str::FromStr;
use std::time::Duration;

use apexes_core::binance_network::BinanceNetwork;
use apexes_engine::LiveRiskLimits;
use apexes_engine::account_catalog::CatalogRuntimeSelection;
use apexes_engine::launch_config::PromotionRuntimeConfig;
use apexes_strategy_loader::StrategyRef;
use apexes_supervisor::{LaunchRequest, MAINNET_CONFIRMATION, SessionInfo};
use rust_decimal::Decimal;

/// Smallest order value Binance Spot accepts (the NOTIONAL filter), in the
/// quote currency. Most USDT pairs use 5; a pair that needs more is rejected
/// by the exchange with a clear message.
pub const EXCHANGE_MIN_ORDER_VALUE: Decimal = Decimal::from_parts(5, 0, 0, false, 0);

/// Order store for launcher-started sessions (see the field default).
pub const LIVE_DATABASE_URL: &str = "postgres://apexes:apexes@localhost:5432/apexes_live";

/// How long without any market data before the engine halts trading itself.
/// The Binance testnet is a quiet, flaky feed (silences of a minute or more
/// and abrupt disconnects were observed), so a mainnet-style 30 s would halt
/// healthy testnet sessions; mainnet is a busy feed where 30 s is already a
/// long silence.
pub const STALE_DATA_SECS_TESTNET: u64 = 90;
pub const STALE_DATA_SECS_MAINNET: u64 = 30;

fn default_stale_secs(network: BinanceNetwork) -> u64 {
    match network {
        BinanceNetwork::Testnet => STALE_DATA_SECS_TESTNET,
        BinanceNetwork::Mainnet => STALE_DATA_SECS_MAINNET,
    }
}

/// A problem with one field, shown next to it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FieldProblem {
    pub field: &'static str,
    pub message: String,
}

#[derive(Debug, Clone, PartialEq)]
pub struct LauncherForm {
    pub network: BinanceNetwork,
    /// Only consulted for mainnet.
    pub mainnet_confirmation: String,
    pub credentials_ref: String,
    /// Directory scanned for `*.drift` strategies.
    pub strategies_dir: String,
    pub strategy_path: String,
    /// Comma-separated, e.g. `BTCUSDT, ETHUSDT`.
    pub symbols: String,
    pub max_order_notional: String,
    pub max_order_quantity: String,
    pub max_position_per_symbol: String,
    pub max_daily_trade_count: String,
    pub stale_data_timeout_secs: String,
    pub postgres_url: String,
    pub promotion_strategy_name: String,
    pub promotion_version: String,
    pub promotion_validation_receipt_id: String,
    pub promotion_clickhouse_url: String,
    pub promotion_research_store_path: String,
    pub promotion_exchange_account_sha256: String,
    pub promotion_dataset_selection_path: String,
    pub promotion_dataset_selection_sha256: String,
    pub promotion_dataset_manifest_directory: String,
    /// Independent receipt-chain JSON supplied by the operator.
    pub catalog_selection_file: String,
    /// Verified, portable runtime evidence written by the launcher.
    pub catalog_runtime_evidence_file: String,
    /// Exact historical catalog revision to bind to this launch.
    pub catalog_selected_revision: String,
    /// Loaded only after verifying the independent receipts against Postgres.
    pub catalog_runtime_selection: Option<CatalogRuntimeSelection>,
    /// Blank: generated.
    pub session_id: String,
}

impl Default for LauncherForm {
    fn default() -> Self {
        Self {
            network: BinanceNetwork::Testnet,
            mainnet_confirmation: String::new(),
            credentials_ref: "binance-main".to_string(),
            strategies_dir: "deploy".to_string(),
            strategy_path: "deploy/strategy.example.drift".to_string(),
            symbols: "BTCUSDT".to_string(),
            // The value cap is what protects across symbols; the base-unit caps
            // are deliberately generous so one default suits BTC and ETH alike.
            max_order_notional: "100".to_string(),
            max_order_quantity: "1".to_string(),
            max_position_per_symbol: "1".to_string(),
            max_daily_trade_count: "50".to_string(),
            stale_data_timeout_secs: STALE_DATA_SECS_TESTNET.to_string(),
            // A database of its own: the test suites TRUNCATE `apexes` and leave
            // mock orders in it, which a live engine would adopt as its own
            // open orders. `scripts/run-testnet.sh` creates this database.
            postgres_url: LIVE_DATABASE_URL.to_string(),
            promotion_strategy_name: String::new(),
            promotion_version: "1".to_string(),
            promotion_validation_receipt_id: String::new(),
            promotion_clickhouse_url: "http://localhost:8123".to_string(),
            promotion_research_store_path: "data/research".to_string(),
            promotion_exchange_account_sha256: String::new(),
            promotion_dataset_selection_path: String::new(),
            promotion_dataset_selection_sha256: String::new(),
            promotion_dataset_manifest_directory: String::new(),
            catalog_selection_file: "data/mainnet-account-receipts.json".to_string(),
            catalog_runtime_evidence_file: "data/mainnet-launch-evidence.json".to_string(),
            catalog_selected_revision: "1".to_string(),
            catalog_runtime_selection: None,
            session_id: String::new(),
        }
    }
}

fn decimal(field: &'static str, text: &str, problems: &mut Vec<FieldProblem>) -> Decimal {
    match Decimal::from_str(text.trim()) {
        Ok(value) => value,
        Err(_) => {
            problems.push(FieldProblem {
                field,
                message: format!("{text:?} is not a number"),
            });
            Decimal::ZERO
        }
    }
}

fn whole(field: &'static str, text: &str, problems: &mut Vec<FieldProblem>) -> u64 {
    match text.trim().parse::<u64>() {
        Ok(value) => value,
        Err(_) => {
            problems.push(FieldProblem {
                field,
                message: format!("{text:?} is not a whole number"),
            });
            0
        }
    }
}

impl LauncherForm {
    /// Switching network clears the typed mainnet confirmation, so a word
    /// typed earlier can never carry over to a later, different launch.
    pub fn set_network(&mut self, network: BinanceNetwork) {
        if network != self.network {
            // Follow the network's default only if the operator has not
            // chosen their own value.
            if self.stale_data_timeout_secs == default_stale_secs(self.network).to_string() {
                self.stale_data_timeout_secs = default_stale_secs(network).to_string();
            }
            self.network = network;
            self.mainnet_confirmation.clear();
        }
    }

    pub fn symbol_list(&self) -> Vec<String> {
        self.symbols
            .split(',')
            .map(|s| s.trim().to_uppercase())
            .filter(|s| !s.is_empty())
            .collect()
    }

    /// Builds the request, or lists every problem found (not just the
    /// first). The supervisor validates again before starting anything.
    pub fn to_request(&self) -> Result<LaunchRequest, Vec<FieldProblem>> {
        let mut problems = Vec::new();
        let max_order_notional = decimal(
            "max_order_notional",
            &self.max_order_notional,
            &mut problems,
        );
        let max_order_quantity = decimal(
            "max_order_quantity",
            &self.max_order_quantity,
            &mut problems,
        );
        let max_position_per_symbol = decimal(
            "max_position_per_symbol",
            &self.max_position_per_symbol,
            &mut problems,
        );
        let daily = whole(
            "max_daily_trade_count",
            &self.max_daily_trade_count,
            &mut problems,
        );
        let stale = whole(
            "stale_data_timeout_secs",
            &self.stale_data_timeout_secs,
            &mut problems,
        );

        if self.strategy_path.trim().is_empty() {
            problems.push(FieldProblem {
                field: "strategy_path",
                message: "choose a strategy file".to_string(),
            });
        }
        if self.network == BinanceNetwork::Mainnet
            && self.mainnet_confirmation.trim() != MAINNET_CONFIRMATION
        {
            problems.push(FieldProblem {
                field: "mainnet_confirmation",
                message: format!("type {MAINNET_CONFIRMATION} to trade real funds"),
            });
        }
        if stale == 0
            && !problems
                .iter()
                .any(|p| p.field == "stale_data_timeout_secs")
        {
            problems.push(FieldProblem {
                field: "stale_data_timeout_secs",
                message: "must be at least 1 second (the watchdog halts trading when data stops)"
                    .to_string(),
            });
        }

        // Binance refuses orders worth less than its minimum (5 USDT on Spot).
        // A value cap below that means every order is refused: say so here
        // instead of letting a session start and reject all of its orders.
        if max_order_notional > Decimal::ZERO && max_order_notional < EXCHANGE_MIN_ORDER_VALUE {
            problems.push(FieldProblem {
                field: "max_order_notional",
                message: format!(
                    "below the exchange's minimum order value ({EXCHANGE_MIN_ORDER_VALUE} USDT): every order would be refused"
                ),
            });
        }

        let promotion = if self.network == BinanceNetwork::Mainnet {
            let version = whole("promotion_version", &self.promotion_version, &mut problems);
            let strategy_name = if self.promotion_strategy_name.trim().is_empty() {
                PathBuf::from(self.strategy_path.trim())
                    .file_stem()
                    .map(|name| name.to_string_lossy().into_owned())
                    .unwrap_or_default()
            } else {
                self.promotion_strategy_name.trim().to_string()
            };
            if self.catalog_runtime_selection.is_none() {
                problems.push(FieldProblem {
                    field: "catalog_runtime_selection",
                    message:
                        "verify and load independently retained account/configuration receipts"
                            .into(),
                });
            }
            if self.promotion_validation_receipt_id.trim().is_empty() {
                problems.push(FieldProblem {
                    field: "promotion_validation_receipt_id",
                    message: "select an accepted walk-forward validation receipt".into(),
                });
            }
            let dataset_selection = apexes_engine::launch_config::PromotionDatasetSelection {
                selection_path: PathBuf::from(self.promotion_dataset_selection_path.trim()),
                selection_sha256: self.promotion_dataset_selection_sha256.trim().to_owned(),
                manifest_directory: PathBuf::from(self.promotion_dataset_manifest_directory.trim()),
            };
            if dataset_selection.validate().is_err() {
                problems.push(FieldProblem {
                    field: "promotion_dataset_selection",
                    message: "select independent dataset JSON, SHA-256 pin and manifest directory"
                        .into(),
                });
            }
            if !apexes_engine::launch_config::valid_exchange_account_pin(
                self.promotion_exchange_account_sha256.trim(),
            ) {
                problems.push(FieldProblem {
                    field: "promotion_exchange_account_sha256",
                    message: "select independently retained exchange account commitment".into(),
                });
            }
            let selected = PromotionRuntimeConfig {
                clickhouse_url: self.promotion_clickhouse_url.trim().to_string(),
                research_store_path: PathBuf::from(self.promotion_research_store_path.trim()),
                strategy_name,
                version: u32::try_from(version).unwrap_or_default(),
                validation_receipt_id: self.promotion_validation_receipt_id.trim().to_string(),
                catalog_selection: self.catalog_runtime_selection.clone(),
                dataset_selection: Some(dataset_selection),
                exchange_account_sha256: self
                    .catalog_runtime_selection
                    .as_ref()
                    .map(|_| self.promotion_exchange_account_sha256.trim().to_owned()),
            };
            if version == 0 || u32::try_from(version).is_err() {
                problems.push(FieldProblem {
                    field: "promotion_version",
                    message: "must be a positive 32-bit version number".into(),
                });
            }
            if let Err(error) = selected.validate() {
                problems.push(FieldProblem {
                    field: "promotion",
                    message: error.to_string(),
                });
            }
            Some(selected)
        } else {
            None
        };

        let risk_limits = LiveRiskLimits {
            max_order_notional,
            max_order_quantity,
            max_position_per_symbol,
            max_daily_trade_count: u32::try_from(daily).unwrap_or(u32::MAX),
            min_account_equity: None,
            max_daily_volume: None,
        };
        if problems.is_empty()
            && let Err(error) = risk_limits.validate()
        {
            problems.push(FieldProblem {
                field: "risk_limits",
                message: error.to_string(),
            });
        }
        if self.network == BinanceNetwork::Mainnet
            && let Some(selection) = &self.catalog_runtime_selection
        {
            match selection.resolve() {
                Ok(stored) => {
                    let mut symbols = self.symbol_list();
                    symbols.sort();
                    if stored.receipt.revision
                        != self
                            .catalog_selected_revision
                            .trim()
                            .parse::<i64>()
                            .unwrap_or_default()
                        || stored.identity.network != self.network
                        || stored.identity.credentials_ref != self.credentials_ref.trim()
                        || stored.config.symbols != symbols
                        || stored.config.risk_limits != risk_limits
                        || stored.config.stale_data_timeout_secs != Some(stale)
                    {
                        problems.push(FieldProblem {
                            field: "catalog_runtime_selection",
                            message: "verified receipt does not match the current network, credential alias, symbols, risk limits or stale-data timeout".into(),
                        });
                    }
                }
                Err(error) => problems.push(FieldProblem {
                    field: "catalog_runtime_selection",
                    message: format!("saved receipt evidence is invalid: {error}"),
                }),
            }
        }
        if !problems.is_empty() {
            return Err(problems);
        }

        let session_id = self.session_id.trim();
        Ok(LaunchRequest {
            network: self.network,
            mainnet_confirmation: self.mainnet_confirmation.clone(),
            credentials_ref: self.credentials_ref.trim().to_string(),
            strategy: StrategyRef::DriftScript {
                path: PathBuf::from(self.strategy_path.trim()),
            },
            symbols: self.symbol_list(),
            risk_limits,
            ems_postgres_url: self.postgres_url.trim().to_string(),
            promotion,
            stale_data_timeout_secs: Some(stale),
            snapshot_min_interval: Duration::from_millis(500),
            session_id: (!session_id.is_empty()).then(|| session_id.to_string()),
        })
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub enum LaunchStatus {
    #[default]
    Idle,
    /// A launch is in progress (it can take a minute: the engine reconciles
    /// with the exchange before it is considered started).
    Launching,
    Failed(String),
    Launched {
        session_id: String,
    },
}

#[derive(Debug, Default)]
pub struct LauncherState {
    pub form: LauncherForm,
    pub status: LaunchStatus,
    pub sessions: Vec<SessionInfo>,
    /// Name of a credential variable the supervisor is missing for the
    /// selected network, or `None` when both are present.
    pub missing_credential: Option<String>,
    /// Strategy files found in `form.strategies_dir`.
    pub available_strategies: Vec<PathBuf>,
    pub notice: Option<String>,
    pub catalog_selection_busy: bool,
    pub catalog_selection_status: Option<String>,
}

impl LauncherState {
    pub fn busy(&self) -> bool {
        self.status == LaunchStatus::Launching
    }

    /// Whether the Launch button may be pressed.
    pub fn can_launch(&self) -> bool {
        !self.busy()
            && !self.catalog_selection_busy
            && self.missing_credential.is_none()
            && self.form.to_request().is_ok()
    }

    /// Why Launch is disabled, for the tooltip. `None` when it is enabled.
    pub fn launch_blocker(&self) -> Option<String> {
        if self.busy() {
            return Some("a launch is already in progress".to_string());
        }
        if let Some(var) = &self.missing_credential {
            return Some(format!(
                "set {var} (and its _SECRET) in the environment this app runs in"
            ));
        }
        self.form
            .to_request()
            .err()
            .and_then(|problems| problems.into_iter().next())
            .map(|p| p.message)
    }

    pub fn refresh_strategies(&mut self) {
        let dir = PathBuf::from(self.form.strategies_dir.trim());
        self.available_strategies = apexes_strategy_loader::list_available_strategies(&dir)
            .into_iter()
            .filter_map(|r| match r {
                StrategyRef::DriftScript { path } => Some(path),
                StrategyRef::RustNative { .. } => None,
            })
            .collect();
        self.available_strategies.sort();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    fn problem_fields(form: &LauncherForm) -> Vec<&'static str> {
        form.to_request()
            .err()
            .map(|p| p.into_iter().map(|p| p.field).collect())
            .unwrap_or_default()
    }

    fn valid_mainnet_catalog_selection() -> CatalogRuntimeSelection {
        use apexes_engine::account_catalog::{
            AccountConfig, AccountIdentity, CatalogRuntimeSelection, CatalogSelection,
            ConfigReceipt,
        };
        use sha2::{Digest, Sha256};
        let identity = AccountIdentity {
            account_id: uuid::Uuid::from_u128(42),
            network: BinanceNetwork::Mainnet,
            credentials_ref: "binance-main".into(),
        };
        let config = AccountConfig {
            symbols: vec!["BTCUSDT".into()],
            risk_limits: LiveRiskLimits {
                max_order_notional: dec!(100),
                max_order_quantity: dec!(1),
                max_position_per_symbol: dec!(1),
                max_daily_trade_count: 50,
                min_account_equity: None,
                max_daily_volume: None,
            },
            stale_data_timeout_secs: Some(30),
        };
        let payload = serde_json::to_string(&config).unwrap();
        let mut digest = Sha256::new();
        digest.update(b"apexes-account-config-v1");
        digest.update(identity.account_id.as_bytes());
        digest.update(1_i64.to_be_bytes());
        for field in [
            "mainnet",
            identity.credentials_ref.as_str(),
            payload.as_str(),
        ] {
            digest.update((field.len() as u64).to_be_bytes());
            digest.update(field.as_bytes());
        }
        let sha256 = format!("{:x}", digest.finalize());
        let receipt = ConfigReceipt {
            account_id: identity.account_id,
            revision: 1,
            sha256: sha256.clone(),
        };
        let selection = CatalogSelection {
            identity: identity.clone(),
            receipts: vec![receipt.clone()],
        };
        let evidence = serde_json::from_value(serde_json::json!({
            "schema_version": 1,
            "identity": identity,
            "rows": [[1, payload, sha256]],
        }))
        .unwrap();
        CatalogRuntimeSelection::new(selection, receipt, evidence).unwrap()
    }

    #[test]
    fn the_defaults_are_testnet_small_and_valid() {
        let form = LauncherForm::default();
        assert_eq!(form.network, BinanceNetwork::Testnet);
        let request = form.to_request().expect("defaults must be launchable");
        assert_eq!(request.network, BinanceNetwork::Testnet);
        assert_eq!(request.symbols, vec!["BTCUSDT".to_string()]);
        assert_eq!(request.risk_limits.max_order_notional, dec!(100));
        assert_eq!(request.risk_limits.max_order_quantity, dec!(1));
        assert_eq!(request.stale_data_timeout_secs, Some(90));
        assert!(request.session_id.is_none(), "generated by the supervisor");
    }

    #[test]
    fn mainnet_requires_a_valid_promotion_selection_before_confirmation() {
        let mut form = LauncherForm::default();
        form.set_network(BinanceNetwork::Mainnet);
        form.mainnet_confirmation = "MAINNET".into();
        assert!(problem_fields(&form).contains(&"promotion_validation_receipt_id"));
        form.promotion_validation_receipt_id = "accepted-receipt".into();
        form.promotion_exchange_account_sha256 = "a".repeat(64);
        form.promotion_dataset_selection_path = "/trusted/selection.json".into();
        form.promotion_dataset_selection_sha256 = "a".repeat(64);
        form.promotion_dataset_manifest_directory = "/trusted/manifests".into();
        form.promotion_clickhouse_url = "file:///tmp/not-clickhouse".into();
        assert!(problem_fields(&form).contains(&"promotion"));
        form.promotion_clickhouse_url = "http://localhost:8123".into();
        assert!(problem_fields(&form).contains(&"catalog_runtime_selection"));
    }

    #[test]
    fn mainnet_cannot_be_launched_without_the_typed_word() {
        let mut form = LauncherForm::default();
        form.set_network(BinanceNetwork::Mainnet);
        form.promotion_validation_receipt_id = "accepted-receipt".into();
        form.promotion_exchange_account_sha256 = "a".repeat(64);
        form.promotion_dataset_selection_path = "/trusted/selection.json".into();
        form.promotion_dataset_selection_sha256 = "a".repeat(64);
        form.promotion_dataset_manifest_directory = "/trusted/manifests".into();
        assert_eq!(
            problem_fields(&form),
            vec!["mainnet_confirmation", "catalog_runtime_selection"]
        );
        form.mainnet_confirmation = "mainnet".to_string();
        assert!(!problem_fields(&form).is_empty(), "case matters");
        form.mainnet_confirmation = "MAINNET".to_string();
        assert!(problem_fields(&form).contains(&"catalog_runtime_selection"));
    }

    #[test]
    fn loaded_catalog_evidence_is_carried_into_the_mainnet_promotion_request() {
        let selection = valid_mainnet_catalog_selection();
        let mut form = LauncherForm::default();
        form.set_network(BinanceNetwork::Mainnet);
        form.mainnet_confirmation = "MAINNET".into();
        form.promotion_validation_receipt_id = "accepted-receipt".into();
        form.promotion_exchange_account_sha256 = "a".repeat(64);
        form.promotion_dataset_selection_path = "/trusted/selection.json".into();
        form.promotion_dataset_selection_sha256 = "a".repeat(64);
        form.promotion_dataset_manifest_directory = "/trusted/manifests".into();
        form.catalog_runtime_selection = Some(selection.clone());
        let request = form.to_request().unwrap();
        assert_eq!(
            request.promotion.unwrap().catalog_selection,
            Some(selection)
        );
    }

    #[test]
    fn mainnet_exchange_account_commitment_is_required_and_retained() {
        let mut form = LauncherForm::default();
        form.set_network(BinanceNetwork::Mainnet);
        form.mainnet_confirmation = "MAINNET".into();
        form.promotion_validation_receipt_id = "accepted-receipt".into();
        form.catalog_runtime_selection = Some(valid_mainnet_catalog_selection());
        form.promotion_dataset_selection_path = "/trusted/selection.json".into();
        form.promotion_dataset_selection_sha256 = "a".repeat(64);
        form.promotion_dataset_manifest_directory = "/trusted/manifests".into();
        for invalid in ["", "abc", &"A".repeat(64)] {
            form.promotion_exchange_account_sha256 = invalid.into();
            assert!(problem_fields(&form).contains(&"promotion_exchange_account_sha256"));
            assert!(form.to_request().is_err());
        }
        form.promotion_exchange_account_sha256 = "b".repeat(64);
        let request = form.to_request().unwrap();
        assert_eq!(
            request.promotion.unwrap().exchange_account_sha256,
            Some("b".repeat(64))
        );
    }

    #[test]
    fn mainnet_dataset_evidence_is_explicit_and_carried_to_supervisor() {
        let mut form = LauncherForm::default();
        form.set_network(BinanceNetwork::Mainnet);
        form.mainnet_confirmation = "MAINNET".into();
        form.promotion_validation_receipt_id = "accepted-receipt".into();
        form.promotion_exchange_account_sha256 = "a".repeat(64);
        form.catalog_runtime_selection = Some(valid_mainnet_catalog_selection());
        assert!(problem_fields(&form).contains(&"promotion_dataset_selection"));
        form.promotion_dataset_selection_path = "/trusted/selection.json".into();
        form.promotion_dataset_manifest_directory = "/trusted/manifests".into();
        form.promotion_dataset_selection_sha256 = "A".repeat(64);
        assert!(problem_fields(&form).contains(&"promotion_dataset_selection"));
        form.promotion_dataset_selection_sha256 = "a".repeat(64);
        let request = form.to_request().unwrap();
        let selected = request.promotion.unwrap().dataset_selection.unwrap();
        assert_eq!(
            selected.selection_path,
            PathBuf::from("/trusted/selection.json")
        );
        assert_eq!(selected.selection_sha256, "a".repeat(64));
        assert_eq!(
            selected.manifest_directory,
            PathBuf::from("/trusted/manifests")
        );
    }

    #[test]
    fn changing_any_account_bound_runtime_field_invalidates_loaded_evidence() {
        let mut form = LauncherForm::default();
        form.set_network(BinanceNetwork::Mainnet);
        form.mainnet_confirmation = "MAINNET".into();
        form.promotion_validation_receipt_id = "accepted-receipt".into();
        form.promotion_exchange_account_sha256 = "a".repeat(64);
        form.promotion_dataset_selection_path = "/trusted/selection.json".into();
        form.promotion_dataset_selection_sha256 = "a".repeat(64);
        form.promotion_dataset_manifest_directory = "/trusted/manifests".into();
        form.catalog_runtime_selection = Some(valid_mainnet_catalog_selection());
        assert!(form.to_request().is_ok());
        form.max_order_notional = "101".into();
        assert!(problem_fields(&form).contains(&"catalog_runtime_selection"));
        form.max_order_notional = "100".into();
        form.credentials_ref = "binance-main".into();
        form.catalog_selected_revision = "2".into();
        assert!(problem_fields(&form).contains(&"catalog_runtime_selection"));
        form.catalog_selected_revision = "1".into();
        form.credentials_ref = "different-account".into();
        assert!(problem_fields(&form).contains(&"catalog_runtime_selection"));
    }

    #[test]
    fn switching_networks_clears_the_confirmation() {
        let mut form = LauncherForm::default();
        form.set_network(BinanceNetwork::Mainnet);
        form.mainnet_confirmation = "MAINNET".to_string();
        form.set_network(BinanceNetwork::Testnet);
        form.set_network(BinanceNetwork::Mainnet);
        assert_eq!(
            form.mainnet_confirmation, "",
            "a word typed earlier must not carry over"
        );
        // Re-selecting the same network keeps what was typed.
        form.mainnet_confirmation = "MAIN".to_string();
        form.set_network(BinanceNetwork::Mainnet);
        assert_eq!(form.mainnet_confirmation, "MAIN");
    }

    #[test]
    fn every_bad_field_is_reported_not_just_the_first() {
        let form = LauncherForm {
            max_order_notional: "abc".to_string(),
            max_order_quantity: "".to_string(),
            max_daily_trade_count: "-3".to_string(),
            stale_data_timeout_secs: "x".to_string(),
            strategy_path: "  ".to_string(),
            ..LauncherForm::default()
        };
        let fields = problem_fields(&form);
        for expected in [
            "max_order_notional",
            "max_order_quantity",
            "max_daily_trade_count",
            "stale_data_timeout_secs",
            "strategy_path",
        ] {
            assert!(
                fields.contains(&expected),
                "{expected} missing from {fields:?}"
            );
        }
    }

    #[test]
    fn zero_and_negative_limits_are_refused() {
        for (field, value) in [
            ("qty", "0"),
            ("notional", "-1"),
            ("position", "0"),
            ("trades", "0"),
        ] {
            let mut form = LauncherForm::default();
            match field {
                "qty" => form.max_order_quantity = value.to_string(),
                "notional" => form.max_order_notional = value.to_string(),
                "position" => form.max_position_per_symbol = value.to_string(),
                _ => form.max_daily_trade_count = value.to_string(),
            }
            assert!(form.to_request().is_err(), "{field}={value}");
        }
    }

    #[test]
    fn a_value_cap_below_the_exchange_minimum_is_refused_with_the_reason() {
        let form = LauncherForm {
            max_order_notional: "4".to_string(),
            ..LauncherForm::default()
        };
        let problems = form.to_request().unwrap_err();
        let message = &problems
            .iter()
            .find(|p| p.field == "max_order_notional")
            .unwrap()
            .message;
        assert!(message.contains("minimum order value"), "{message}");
        let ok = LauncherForm {
            max_order_notional: "5".to_string(),
            ..LauncherForm::default()
        };
        assert!(ok.to_request().is_ok(), "exactly the minimum is allowed");
    }

    #[test]
    fn the_default_limits_suit_both_btc_and_eth_at_the_demo_order_size() {
        // The demo strategy holds 20 USDT: 0.0003 BTC or 0.0066 ETH.
        let limits = LauncherForm::default().to_request().unwrap().risk_limits;
        for (price, base_qty) in [(dec!(65000), dec!(0.0003)), (dec!(3000), dec!(0.0066))] {
            assert!(base_qty <= limits.max_order_quantity);
            assert!(base_qty <= limits.max_position_per_symbol);
            assert!(base_qty * price <= limits.max_order_notional);
        }
    }

    #[test]
    fn the_stale_data_timeout_follows_the_network_unless_the_operator_chose_one() {
        let mut form = LauncherForm::default();
        assert_eq!(form.stale_data_timeout_secs, "90", "testnet is tolerant");
        form.set_network(BinanceNetwork::Mainnet);
        assert_eq!(form.stale_data_timeout_secs, "30", "mainnet is strict");
        form.set_network(BinanceNetwork::Testnet);
        assert_eq!(form.stale_data_timeout_secs, "90");

        // A value the operator typed is theirs: switching never overwrites it.
        form.stale_data_timeout_secs = "45".to_string();
        form.set_network(BinanceNetwork::Mainnet);
        assert_eq!(form.stale_data_timeout_secs, "45");
    }

    #[test]
    fn live_sessions_do_not_share_the_test_suites_database() {
        let url = LauncherForm::default().postgres_url;
        assert!(url.ends_with("/apexes_live"), "{url}");
        assert!(
            !url.ends_with("/apexes"),
            "the test suites TRUNCATE `apexes`"
        );
    }

    #[test]
    fn a_zero_stale_data_timeout_is_refused_because_it_would_disable_the_watchdog() {
        let form = LauncherForm {
            stale_data_timeout_secs: "0".to_string(),
            ..LauncherForm::default()
        };
        assert_eq!(problem_fields(&form), vec!["stale_data_timeout_secs"]);
    }

    #[test]
    fn symbols_are_split_trimmed_and_upper_cased() {
        let form = LauncherForm {
            symbols: " btcusdt , ETHUSDT,, ".to_string(),
            ..LauncherForm::default()
        };
        assert_eq!(
            form.symbol_list(),
            vec!["BTCUSDT".to_string(), "ETHUSDT".to_string()]
        );
    }

    #[test]
    fn a_typed_session_id_is_passed_through_and_blank_means_generate() {
        let form = LauncherForm {
            session_id: "  my-session ".to_string(),
            ..LauncherForm::default()
        };
        assert_eq!(
            form.to_request().unwrap().session_id.as_deref(),
            Some("my-session")
        );
    }

    #[test]
    fn launch_is_blocked_while_busy_or_credentials_are_missing_and_says_why() {
        let mut state = LauncherState::default();
        assert!(state.can_launch());
        assert_eq!(state.launch_blocker(), None);

        state.missing_credential = Some("APEXES_CRED_BINANCE_MAIN_TESTNET_API_KEY".to_string());
        assert!(!state.can_launch());
        assert!(
            state
                .launch_blocker()
                .unwrap()
                .contains("APEXES_CRED_BINANCE_MAIN_TESTNET_API_KEY")
        );

        state.missing_credential = None;
        state.status = LaunchStatus::Launching;
        assert!(!state.can_launch(), "no double-launch");
        assert!(state.launch_blocker().unwrap().contains("in progress"));
    }

    #[test]
    fn launch_is_blocked_by_an_invalid_form_with_the_first_problem_as_the_reason() {
        let mut state = LauncherState::default();
        state.form.max_order_quantity = "nope".to_string();
        assert!(!state.can_launch());
        assert!(state.launch_blocker().unwrap().contains("not a number"));
    }

    #[test]
    fn strategies_in_the_directory_are_listed_sorted() {
        let dir =
            std::env::temp_dir().join(format!("apexes-ui-strat-{}", uuid::Uuid::new_v4().simple()));
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("b.drift"), "").unwrap();
        std::fs::write(dir.join("a.drift"), "").unwrap();
        std::fs::write(dir.join("notes.txt"), "").unwrap();
        let mut state = LauncherState::default();
        state.form.strategies_dir = dir.to_string_lossy().into_owned();
        state.refresh_strategies();
        let names: Vec<_> = state
            .available_strategies
            .iter()
            .map(|p| p.file_name().unwrap().to_string_lossy().into_owned())
            .collect();
        assert_eq!(names, ["a.drift", "b.drift"]);
        std::fs::remove_dir_all(dir).ok();
    }
}
