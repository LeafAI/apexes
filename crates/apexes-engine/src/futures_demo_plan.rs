//! Explicit source-pinned operator plan for the isolated Futures demo
//! session. This is not a strategy event loop or a live order launcher.
use std::{
    collections::{BTreeMap, HashMap},
    fs::File,
    io::Read,
    path::{Path, PathBuf},
};

use apexes_core::{MarginMode, UsdmEnvironment};
use apexes_gateway_binance::futures_demo_account::{
    BinanceFuturesDemoAccount, DemoStartupPolicy, dispatch::DemoDispatchLimits,
};
use apexes_oms::{ConnectedDatabaseIdentity, futures_demo_ownership::FuturesDemoOwner};
use apexes_strategy::{Strategy, drift_dsl::DriftScriptStrategy};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

const MAX_CONFIG: u64 = 64 * 1024;
const MAX_SOURCE: u64 = 256 * 1024;
const MAX_PARAMETERS: usize = 32;
#[cfg(test)]
const PRODUCT: &str = "binance-usdm-demo";

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum DemoPlanError {
    #[error(
        "Futures demo configuration or strategy file cannot be read within the configured bound"
    )]
    File,
    #[error("Futures demo configuration JSON is invalid")]
    Config,
    #[error("only explicit binance-usdm-demo or binance-usdm-mainnet products are supported")]
    Product,
    #[error("Futures demo strategy path or source digest is invalid")]
    Source,
    #[error("Futures demo strategy initialization or capability refused")]
    Strategy,
    #[error("Futures demo parameter names or exact decimal values are invalid")]
    Parameters,
    #[error("Futures demo risk limits or margin policy invalid")]
    Risk,
    #[error("Futures demo credential or database identity invalid")]
    Identity,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Config {
    product: String,
    #[serde(default)]
    native_v7: bool,
    strategy_path: PathBuf,
    source_sha256: String,
    #[serde(deserialize_with = "unique_parameters")]
    parameters: BTreeMap<String, String>,
    symbol: String,
    leverage: u8,
    margin_mode: String,
    minimum_available_usdt: String,
    max_order_notional_usdt: String,
    max_position_notional_usdt: String,
    fee_reserve_rate: String,
    credential_sha256: String,
    migration_database_sha256: String,
    runtime_database_sha256: String,
}

fn unique_parameters<'de, D: serde::Deserializer<'de>>(
    d: D,
) -> Result<BTreeMap<String, String>, D::Error> {
    struct Unique;
    impl<'de> serde::de::Visitor<'de> for Unique {
        type Value = BTreeMap<String, String>;
        fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("unique exact-string strategy parameters")
        }
        fn visit_map<M: serde::de::MapAccess<'de>>(
            self,
            mut map: M,
        ) -> Result<Self::Value, M::Error> {
            let mut values = BTreeMap::new();
            while let Some((key, value)) = map.next_entry::<String, String>()? {
                if values.len() >= MAX_PARAMETERS || values.insert(key, value).is_some() {
                    return Err(serde::de::Error::custom(
                        "duplicate or excessive strategy parameters",
                    ));
                }
            }
            Ok(values)
        }
    }
    d.deserialize_map(Unique)
}

fn read_bounded(path: &Path, max: u64) -> Result<Vec<u8>, DemoPlanError> {
    let mut options = File::options();
    options.read(true);
    // A FIFO can block inside open() before we can check the opened
    // descriptor's type. O_NONBLOCK is harmless for regular files, and
    // ensures the descriptor check remains reachable for a named pipe.
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.custom_flags(libc::O_NONBLOCK);
    }
    let file = options.open(path).map_err(|_| DemoPlanError::File)?;
    if !file.metadata().map_err(|_| DemoPlanError::File)?.is_file() {
        return Err(DemoPlanError::File);
    }
    let mut bytes = Vec::new();
    file.take(max + 1)
        .read_to_end(&mut bytes)
        .map_err(|_| DemoPlanError::File)?;
    if bytes.is_empty() || bytes.len() as u64 > max {
        return Err(DemoPlanError::File);
    }
    Ok(bytes)
}

fn digest(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}
fn decimal(raw: &str) -> Result<Decimal, DemoPlanError> {
    Decimal::from_str_exact(raw)
        .map(|d| d.normalize())
        .map_err(|_| DemoPlanError::Risk)
}

#[derive(Serialize)]
struct StrategyIdentity<'a> {
    domain: &'static str,
    source_sha256: &'a str,
    parameters: &'a BTreeMap<String, String>,
}

#[derive(Debug, Serialize)]
pub struct DemoPlanSummary {
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub native_v7: bool,
    pub product: &'static str,
    pub schema: String,
    pub owner_sha256: String,
    pub source_sha256: String,
    pub strategy_sha256: String,
    pub configuration_sha256: String,
    pub credential_sha256: String,
    pub migration_database_sha256: String,
    pub runtime_database_sha256: String,
    pub symbol: String,
    pub leverage: u8,
    pub margin_mode: String,
    pub minimum_available_usdt: String,
    pub max_order_notional_usdt: String,
    pub max_position_notional_usdt: String,
    pub fee_reserve_rate: String,
    pub parameters: BTreeMap<String, String>,
    pub strategy_execution_enabled: bool,
}

pub struct FuturesDemoPlan {
    environment: UsdmEnvironment,
    pub summary: DemoPlanSummary,
    pub owner: FuturesDemoOwner,
    pub policy: DemoStartupPolicy,
    pub limits: DemoDispatchLimits,
    pub migration_database: ConnectedDatabaseIdentity,
    pub runtime_database: ConnectedDatabaseIdentity,
    // Retain the exact compiled source instance for later engine
    // integration. Never reread a mutable path after validation.
    strategy: DriftScriptStrategy,
}

impl FuturesDemoPlan {
    /// Drift initialization uses Handle::block_on internally. Run the entire
    /// bounded load on a Tokio blocking worker, never on an async worker.
    /// This retains the exact initialized strategy without rereading its source.
    pub async fn load(path: &Path) -> Result<Self, DemoPlanError> {
        let path = path.to_path_buf();
        tokio::task::spawn_blocking(move || Self::load_blocking(&path))
            .await
            .map_err(|_| DemoPlanError::Strategy)?
    }

    fn load_blocking(path: &Path) -> Result<Self, DemoPlanError> {
        let bytes = read_bounded(path, MAX_CONFIG)?;
        let config: Config = serde_json::from_slice(&bytes).map_err(|_| DemoPlanError::Config)?;
        Self::from_config(config, path.parent().unwrap_or_else(|| Path::new(".")))
    }

    fn from_config(config: Config, base: &Path) -> Result<Self, DemoPlanError> {
        let environment =
            UsdmEnvironment::from_product(&config.product).map_err(|_| DemoPlanError::Product)?;
        if config.strategy_path.extension().and_then(|s| s.to_str()) != Some("drift") {
            return Err(DemoPlanError::Source);
        }
        let path = base.join(&config.strategy_path);
        let bytes = read_bounded(&path, MAX_SOURCE)?;
        if digest(&bytes) != config.source_sha256 {
            return Err(DemoPlanError::Source);
        }
        let source = std::str::from_utf8(&bytes).map_err(|_| DemoPlanError::Source)?;
        let (canonical, overrides) = parse_parameters(config.parameters)?;
        let identity = StrategyIdentity {
            domain: if config.native_v7 {
                "apexes-futures-demo-native-v7-v1"
            } else {
                "apexes-futures-demo-operator-v1"
            },
            source_sha256: &config.source_sha256,
            parameters: &canonical,
        };
        let strategy_sha256 =
            digest(&serde_json::to_vec(&identity).map_err(|_| DemoPlanError::Config)?);
        let mode = match config.margin_mode.as_str() {
            "isolated" => MarginMode::Isolated,
            "cross" => MarginMode::Cross,
            _ => return Err(DemoPlanError::Risk),
        };
        let minimum = decimal(&config.minimum_available_usdt)?;
        let order_cap = decimal(&config.max_order_notional_usdt)?;
        let position_cap = decimal(&config.max_position_notional_usdt)?;
        let fees = decimal(&config.fee_reserve_rate)?;
        let policy = DemoStartupPolicy::new(&config.symbol, config.leverage, mode, minimum)
            .map_err(|_| DemoPlanError::Risk)?;
        let limits = DemoDispatchLimits::new(order_cap, position_cap, fees)
            .map_err(|_| DemoPlanError::Risk)?;
        if config.native_v7
            && (config.symbol != "BTCUSDT"
                || config.leverage != 2
                || mode != MarginMode::Isolated
                || !canonical.is_empty()
                || source != include_str!("../../../deploy/strategy.futures-demo-v7.drift"))
        {
            return Err(DemoPlanError::Strategy);
        }
        let strategy = DriftScriptStrategy::from_verified_futures_demo_source_with_params(
            source,
            overrides,
            &config.source_sha256,
            &config.symbol,
            config.leverage,
            mode,
        )
        .map_err(|_| DemoPlanError::Strategy)?;
        // Timers need an explicitly qualified scheduling loop.
        if strategy.timer_capacity().is_some() {
            return Err(DemoPlanError::Strategy);
        }
        let configuration_sha256 = limits
            .configuration_digest(&strategy_sha256)
            .map_err(|_| DemoPlanError::Identity)?;
        let owner = FuturesDemoOwner::new_for_environment(
            environment,
            &config.credential_sha256,
            &configuration_sha256,
            &config.symbol,
            config.leverage,
            mode,
            minimum,
        )
        .map_err(|_| DemoPlanError::Identity)?;
        let migration_database =
            ConnectedDatabaseIdentity::from_sha256(config.migration_database_sha256)
                .map_err(|_| DemoPlanError::Identity)?;
        let runtime_database =
            ConnectedDatabaseIdentity::from_sha256(config.runtime_database_sha256)
                .map_err(|_| DemoPlanError::Identity)?;
        if migration_database == runtime_database {
            return Err(DemoPlanError::Identity);
        }
        let summary = DemoPlanSummary {
            native_v7: config.native_v7,
            product: environment.product(),
            schema: owner.schema_name_for_environment(environment),
            owner_sha256: owner.digest_for_environment(environment),
            source_sha256: config.source_sha256,
            strategy_sha256,
            configuration_sha256,
            credential_sha256: config.credential_sha256,
            migration_database_sha256: migration_database.sha256().into(),
            runtime_database_sha256: runtime_database.sha256().into(),
            symbol: config.symbol,
            leverage: config.leverage,
            margin_mode: config.margin_mode,
            minimum_available_usdt: minimum.to_string(),
            max_order_notional_usdt: order_cap.to_string(),
            max_position_notional_usdt: position_cap.to_string(),
            fee_reserve_rate: fees.to_string(),
            parameters: canonical,
            strategy_execution_enabled: false,
        };
        Ok(Self {
            environment,
            summary,
            owner,
            policy,
            limits,
            migration_database,
            runtime_database,
            strategy,
        })
    }

    /// The caller cannot substitute a different credential/account while
    /// keeping the same owner schema and strategy plan.
    pub fn environment(&self) -> UsdmEnvironment {
        self.environment
    }

    pub fn verify_account(&self, account: &BinanceFuturesDemoAccount) -> Result<(), DemoPlanError> {
        if account.environment() != self.environment {
            return Err(DemoPlanError::Identity);
        }
        let actual = account
            .ownership_identity(&self.policy, &self.summary.configuration_sha256)
            .map_err(|_| DemoPlanError::Identity)?;
        if actual != self.owner {
            return Err(DemoPlanError::Identity);
        }
        Ok(())
    }

    /// Consumes the validated plan; the returned instance is the exact
    /// one parsed from the retained source and parameters.
    pub fn into_strategy(self) -> DriftScriptStrategy {
        self.strategy
    }
}

type Parameters = (BTreeMap<String, String>, HashMap<String, Decimal>);
fn parse_parameters(raw: BTreeMap<String, String>) -> Result<Parameters, DemoPlanError> {
    if raw.len() > MAX_PARAMETERS {
        return Err(DemoPlanError::Parameters);
    }
    let mut canonical = BTreeMap::new();
    let mut overrides = HashMap::new();
    for (key, value) in raw {
        if key.is_empty()
            || key.len() > 64
            || !key.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
        {
            return Err(DemoPlanError::Parameters);
        }
        let value = Decimal::from_str_exact(&value)
            .map_err(|_| DemoPlanError::Parameters)?
            .normalize();
        canonical.insert(key.clone(), value.to_string());
        overrides.insert(key, value);
    }
    Ok((canonical, overrides))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{Value, json};
    const SOURCE: &str = "function on_market_event(event, ctx) { return []; }";
    fn fixture() -> (tempfile::TempDir, PathBuf, Value) {
        let d = tempfile::tempdir().unwrap();
        std::fs::write(d.path().join("safe.drift"), SOURCE).unwrap();
        let p = d.path().join("demo.json");
        let raw = json!({
            "product":"binance-usdm-demo","strategy_path":"safe.drift","source_sha256":digest(SOURCE.as_bytes()),
            "parameters":{"period":"2.00"},"symbol":"BTCUSDT","leverage":2,"margin_mode":"isolated",
            "minimum_available_usdt":"100","max_order_notional_usdt":"50","max_position_notional_usdt":"100",
            "fee_reserve_rate":"0.01","credential_sha256":"a".repeat(64),
            "migration_database_sha256":"b".repeat(64),"runtime_database_sha256":"c".repeat(64)
        });
        (d, p, raw)
    }
    async fn load(path: &Path, value: &Value) -> Result<FuturesDemoPlan, DemoPlanError> {
        std::fs::write(path, serde_json::to_vec(value).unwrap()).unwrap();
        FuturesDemoPlan::load(path).await
    }
    #[tokio::test]
    async fn plan_binds_exact_source_risk_and_canonical_parameters() {
        let (_d, p, mut raw) = fixture();
        let a = load(&p, &raw).await.unwrap();
        assert_eq!(a.summary.product, PRODUCT);
        assert_eq!(
            a.summary.schema,
            format!("apexes_futures_demo_{}", "a".repeat(40))
        );
        assert_eq!(a.summary.parameters["period"], "2");
        assert!(!a.summary.strategy_execution_enabled);
        raw["parameters"]["period"] = json!("2.0");
        raw["max_order_notional_usdt"] = json!("50.0");
        let b = load(&p, &raw).await.unwrap();
        assert_eq!(a.summary.strategy_sha256, b.summary.strategy_sha256);
        assert_eq!(a.owner, b.owner);
        raw["parameters"]["period"] = json!("3");
        let c = load(&p, &raw).await.unwrap();
        assert_ne!(c.summary.strategy_sha256, b.summary.strategy_sha256);
        assert_ne!(c.owner, b.owner);
        raw["max_order_notional_usdt"] = json!("51");
        let d = load(&p, &raw).await.unwrap();
        assert_eq!(d.summary.strategy_sha256, c.summary.strategy_sha256);
        assert_ne!(
            d.summary.configuration_sha256,
            c.summary.configuration_sha256
        );
        assert_ne!(d.owner, c.owner);
    }

    #[tokio::test]
    async fn owner_namespace_remains_canonical_when_policy_changes() {
        let (_d, p, mut raw) = fixture();
        let a = load(&p, &raw).await.unwrap();
        raw["symbol"] = json!("ETHUSDT");
        raw["leverage"] = json!(3);
        raw["margin_mode"] = json!("cross");
        let b = load(&p, &raw).await.unwrap();
        assert_eq!(a.owner.schema_name(), b.owner.schema_name());
        assert_ne!(a.owner, b.owner);
    }

    #[tokio::test]
    async fn changed_or_invalid_source_refused_before_network() {
        let (d, p, mut raw) = fixture();
        std::fs::write(d.path().join("safe.drift"), "function changed() {}").unwrap();
        assert!(matches!(load(&p, &raw).await, Err(DemoPlanError::Source)));
        raw["source_sha256"] = json!(digest(b"function changed() {}"));
        assert!(matches!(load(&p, &raw).await, Err(DemoPlanError::Strategy)));
        raw["strategy_path"] = json!("safe.txt");
        assert!(matches!(load(&p, &raw).await, Err(DemoPlanError::Source)));
    }

    #[tokio::test]
    async fn config_requires_explicit_demo_product_and_distinct_database_pins() {
        let (_d, p, raw) = fixture();
        for (field, value, error) in [
            ("product", json!("binance-mainnet"), DemoPlanError::Product),
            ("product", json!("spot-testnet"), DemoPlanError::Product),
            (
                "runtime_database_sha256",
                json!("b".repeat(64)),
                DemoPlanError::Identity,
            ),
            (
                "credential_sha256",
                json!("not-a-fingerprint"),
                DemoPlanError::Identity,
            ),
            ("symbol", json!("BTCUSD"), DemoPlanError::Risk),
            ("margin_mode", json!("hedge"), DemoPlanError::Risk),
            ("leverage", json!(0), DemoPlanError::Risk),
            (
                "max_position_notional_usdt",
                json!("1001"),
                DemoPlanError::Risk,
            ),
            ("max_order_notional_usdt", json!("101"), DemoPlanError::Risk),
            ("fee_reserve_rate", json!("0.001"), DemoPlanError::Risk),
            ("minimum_available_usdt", json!("0"), DemoPlanError::Risk),
        ] {
            let mut bad = raw.clone();
            bad[field] = value;
            assert!(matches!(load(&p,&bad).await,Err(e) if e==error), "{field}");
        }
    }

    #[tokio::test]
    async fn config_rejects_unknown_secret_and_duplicate_parameter_fields() {
        let (_d, p, mut raw) = fixture();
        raw["api_key"] = json!("must-not-appear");
        assert!(matches!(load(&p, &raw).await, Err(DemoPlanError::Config)));
        raw.as_object_mut().unwrap().remove("api_key");
        let duplicate = serde_json::to_string(&raw).unwrap().replace(
            "\"period\":\"2.00\"",
            "\"period\":\"2.00\",\"period\":\"3\"",
        );
        std::fs::write(&p, duplicate).unwrap();
        assert!(matches!(
            FuturesDemoPlan::load(&p).await,
            Err(DemoPlanError::Config)
        ));
    }

    #[tokio::test]
    async fn exact_parameters_reject_noncanonical_names_and_nondecimals() {
        let (_d, p, mut raw) = fixture();
        for params in [
            json!({"bad name":"1"}),
            json!({"":"1"}),
            json!({"period":"not-a-number"}),
        ] {
            raw["parameters"] = params;
            assert!(matches!(
                load(&p, &raw).await,
                Err(DemoPlanError::Parameters)
            ));
        }
        raw["parameters"] = json!({"period":1});
        assert!(matches!(load(&p, &raw).await, Err(DemoPlanError::Config)));
    }

    #[tokio::test]
    async fn oversized_config_and_source_refused() {
        let (d, p, mut raw) = fixture();
        std::fs::write(&p, vec![b' '; MAX_CONFIG as usize + 1]).unwrap();
        assert!(matches!(
            FuturesDemoPlan::load(&p).await,
            Err(DemoPlanError::File)
        ));
        let bytes = vec![b' '; MAX_SOURCE as usize + 1];
        std::fs::write(d.path().join("safe.drift"), &bytes).unwrap();
        raw["source_sha256"] = json!(digest(&bytes));
        assert!(matches!(load(&p, &raw).await, Err(DemoPlanError::File)));
    }

    #[tokio::test]
    async fn explicit_credential_fingerprint_matches_without_network() {
        let (_d, p, mut raw) = fixture();
        let key = "A".repeat(64);
        raw["credential_sha256"] = json!(digest(format!("binance-usdm-demo:{key}").as_bytes()));
        let a = load(&p, &raw).await.unwrap();
        let account = BinanceFuturesDemoAccount::new(key, "B".repeat(64)).unwrap();
        assert_eq!(a.verify_account(&account), Ok(()));
        let other = BinanceFuturesDemoAccount::new("C".repeat(64), "B".repeat(64)).unwrap();
        assert_eq!(a.verify_account(&other), Err(DemoPlanError::Identity));
    }

    #[tokio::test]
    async fn retained_compiled_strategy_survives_source_file_replacement() {
        let (d, p, raw) = fixture();
        let a = load(&p, &raw).await.unwrap();
        std::fs::write(d.path().join("safe.drift"), "invalid source").unwrap();
        let _strategy = a.into_strategy();
        assert!(matches!(load(&p, &raw).await, Err(DemoPlanError::Source)));
    }

    #[tokio::test]
    async fn mainnet_plan_is_disjoint_from_demo_and_refuses_demo_account() {
        let (_d, p, mut raw) = fixture();
        let key = "0123456789abcdef0123456789abcdef";
        let secret = "fedcba9876543210fedcba9876543210";

        raw["product"] = json!("binance-usdm-demo");
        raw["credential_sha256"] = json!(digest(
            UsdmEnvironment::Demo
                .credential_digest_input(key)
                .as_bytes()
        ));
        let demo_plan = load(&p, &raw).await.unwrap();

        raw["product"] = json!("binance-usdm-mainnet");
        raw["credential_sha256"] = json!(digest(
            UsdmEnvironment::Mainnet
                .credential_digest_input(key)
                .as_bytes()
        ));
        let main_plan = load(&p, &raw).await.unwrap();

        assert_eq!(demo_plan.environment(), UsdmEnvironment::Demo);
        assert_eq!(main_plan.environment(), UsdmEnvironment::Mainnet);
        assert_eq!(demo_plan.summary.product, "binance-usdm-demo");
        assert_eq!(main_plan.summary.product, "binance-usdm-mainnet");
        assert!(demo_plan.summary.schema.starts_with("apexes_futures_demo_"));
        assert!(
            main_plan
                .summary
                .schema
                .starts_with("apexes_futures_mainnet_")
        );
        assert_ne!(
            demo_plan.summary.owner_sha256,
            main_plan.summary.owner_sha256
        );

        let demo_acct = BinanceFuturesDemoAccount::new_for_environment(
            UsdmEnvironment::Demo,
            key.into(),
            secret.into(),
        )
        .unwrap();
        let main_acct = BinanceFuturesDemoAccount::new_for_environment(
            UsdmEnvironment::Mainnet,
            key.into(),
            secret.into(),
        )
        .unwrap();
        assert_eq!(demo_plan.verify_account(&demo_acct), Ok(()));
        assert_eq!(main_plan.verify_account(&main_acct), Ok(()));
        assert_eq!(
            main_plan.verify_account(&demo_acct),
            Err(DemoPlanError::Identity)
        );
        assert_eq!(
            demo_plan.verify_account(&main_acct),
            Err(DemoPlanError::Identity)
        );
    }
}
