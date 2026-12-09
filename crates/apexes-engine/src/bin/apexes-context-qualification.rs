//! Opt-in read-only F04.03 source qualification, never a live trading session.
use apexes_core::{AssetClass, registry::Registry};
use apexes_engine::evidence_input::read_bounded_regular;
use apexes_gateway_binance::context_rules::fetch_current_context_rules;
use apexes_gateway_binance::{BinanceExecutionGateway, BinanceGatewayConfig, BinanceNetwork};
use apexes_live_trading::context_qualification::{ContextSelection, qualify_read_only_context};
use apexes_market_data::BinanceMarketDataProvider;
use apexes_oms::{ExecutionGateway, OrderManager, OrderStore};
use clap::Parser;
use sha2::{Digest, Sha256};
use sqlx::{Connection, PgConnection};
use std::{
    fs::OpenOptions,
    io::{self, Write},
    os::unix::fs::OpenOptionsExt,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

const MAX_SELECTION_BYTES: usize = 8192;
const DB_URL_ENV: &str = "APEXES_CONTEXT_QUALIFICATION_POSTGRES_URL";
const API_KEY_ENV: &str = "APEXES_CONTEXT_QUALIFICATION_API_KEY";
const API_SECRET_ENV: &str = "APEXES_CONTEXT_QUALIFICATION_API_SECRET";

#[derive(Parser)]
#[command(
    about = "Read-only selected Binance mainnet context qualification; no trading session or order mutations"
)]
struct Args {
    #[arg(long)]
    selection: PathBuf,
    #[arg(long)]
    selection_sha256: String,
    /// Exclusive private destination for the exact public current exchangeInfo bytes.
    #[arg(long)]
    current_rule_response: PathBuf,
    /// Explicitly authorize reads with a separately provisioned read-only API key.
    #[arg(long)]
    mainnet_read_only: bool,
}

fn read_selection(path: &Path, pin: &str) -> Result<ContextSelection, &'static str> {
    let raw =
        read_bounded_regular(path, MAX_SELECTION_BYTES).map_err(|_| "selection unavailable")?;
    if raw.is_empty()
        || raw.len() > MAX_SELECTION_BYTES
        || format!("{:x}", Sha256::digest(&raw)) != pin
    {
        return Err("selection digest or size mismatch");
    }
    let selection: ContextSelection =
        serde_json::from_slice(&raw).map_err(|_| "invalid selection")?;
    if !selection.valid() {
        return Err("unsupported selection");
    }
    Ok(selection)
}

/// No replacement of existing evidence; on a write failure the operator
/// must inspect the incomplete file and choose a fresh destination.
fn retain_current_rules(path: &Path, raw: &[u8]) -> Result<(), &'static str> {
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path)
        .map_err(|_| "current rule response destination unavailable")?;
    file.write_all(raw)
        .map_err(|_| "current rule response retention failed")?;
    file.sync_all()
        .map_err(|_| "current rule response retention failed")
}

fn explicit_env(name: &str) -> Result<String, &'static str> {
    let value =
        std::env::var(name).map_err(|_| "explicit qualification environment unavailable")?;
    if value.is_empty() || value.len() > 4096 {
        return Err("invalid qualification environment");
    }
    Ok(value)
}

/// Refuse to migrate any existing operational database. Use a freshly
/// provisioned private socket-only qualification cluster, never a live OMS.
async fn private_empty_database(url: &str) -> Result<(), &'static str> {
    let mut connection = PgConnection::connect(url)
        .await
        .map_err(|_| "qualification database connection unavailable")?;
    let allowed: bool = sqlx::query_scalar(
        "SELECT pg_catalog.inet_server_addr() IS NULL
           AND pg_catalog.current_setting('listen_addresses') = ''
           AND current_user = 'qualification'
           AND pg_catalog.current_database() = 'postgres'
           AND pg_catalog.current_schema() = 'public'
           AND NOT EXISTS (
               SELECT 1 FROM pg_catalog.pg_class c
               JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
               WHERE n.nspname NOT IN ('pg_catalog', 'information_schema')
                 AND n.nspname NOT LIKE 'pg_toast%'
                 AND n.nspname NOT LIKE 'pg_temp%'
           )",
    )
    .fetch_one(&mut connection)
    .await
    .map_err(|_| "qualification database isolation check failed")?;
    if !allowed {
        return Err("qualification requires an empty private socket-only PostgreSQL cluster");
    }
    Ok(())
}

async fn run(args: Args) -> Result<bool, &'static str> {
    if !args.mainnet_read_only {
        return Err("explicit mainnet read-only authorization is required");
    }
    let selected = read_selection(&args.selection, &args.selection_sha256)?;
    // Preflight independently selected increments before reading the private
    // credentials or initializing any OMS. Do not substitute another network.
    let (current_rules, current_bytes) =
        fetch_current_context_rules(&selected.instrument, selected.order_quantity)
            .await
            .map_err(|error| match error {
                apexes_gateway_binance::context_rules::ContextRuleError::Mismatch => {
                    "current exchange rule selection mismatch"
                }
                _ => "current public rule qualification unavailable or invalid",
            })?;
    retain_current_rules(&args.current_rule_response, &current_bytes)?;
    let db = explicit_env(DB_URL_ENV)?;
    let api_key = explicit_env(API_KEY_ENV)?;
    let api_secret = explicit_env(API_SECRET_ENV)?;
    let manager = tokio::time::timeout(Duration::from_secs(20), async {
        private_empty_database(&db).await?;
        let identity = OrderStore::inspect_connected_database(&db)
            .await
            .map_err(|_| "qualification database identity unavailable")?;
        let mut store = OrderStore::new_qualified(&db, &identity)
            .await
            .map_err(|_| "qualification store initialization failed")?;
        let spot = selected.instrument.asset_class == AssetClass::Spot;
        if spot {
            store
                .bind_spot_inventory("f0403-read-only-qualification")
                .await
                .map_err(|_| "qualification inventory binding failed")?;
        }
        if !store
            .get_open_orders()
            .await
            .map_err(|_| "qualification store inspection failed")?
            .is_empty()
        {
            return Err("qualification store is not empty");
        }
        // Mainnet only. No arbitrary endpoint override, no credential reuse
        // from a production launch configuration, and no user-data listener.
        let gateway = BinanceExecutionGateway::new(BinanceGatewayConfig {
            api_key,
            api_secret,
            spot_base_url: BinanceNetwork::Mainnet.endpoints().spot_rest.to_owned(),
            futures_base_url: "https://fapi.binance.com".to_owned(),
            recv_window_ms: 5000,
        });
        let gateway: Arc<dyn ExecutionGateway> = if spot {
            Arc::new(gateway.spot_only())
        } else {
            Arc::new(gateway)
        };
        let registry = Registry::new();
        registry
            .register::<Arc<dyn ExecutionGateway>, ()>((), gateway)
            .map_err(|_| "qualification gateway registration failed")?;
        let manager = OrderManager::new(store, &registry)
            .await
            .map_err(|_| "qualification manager initialization failed")?;
        Ok::<_, &'static str>(if spot {
            manager.with_spot_scope(std::slice::from_ref(&selected.instrument))
        } else {
            manager
        })
    })
    .await
    .map_err(|_| "qualification setup timed out")??;
    let provider =
        BinanceMarketDataProvider::for_network(BinanceNetwork::Mainnet).with_quiet_bars(true);
    if !current_rules.fresh_at(chrono::Utc::now()) {
        return Err("current public rule qualification expired before observation");
    }
    let result = qualify_read_only_context(manager, &provider, &selected).await?;
    if current_rules.received_at > result.started_at || !current_rules.fresh_at(result.finished_at)
    {
        return Err("current public rule qualification expired during observation");
    }
    // Private account amounts and credentials never appear in this receipt.
    let output = serde_json::json!({
        "kind": "binance_mainnet_read_only_context_qualification",
        "selection_sha256": args.selection_sha256,
        "network": "mainnet",
        "current_rules": current_rules,
        "receipt": result,
    });
    let raw = serde_json::to_vec_pretty(&output).map_err(|_| "receipt encoding failed")?;
    let mut stdout = io::stdout().lock();
    stdout
        .write_all(&raw)
        .map_err(|_| "receipt output failed")?;
    writeln!(stdout).map_err(|_| "receipt output failed")?;
    Ok(result.complete_selected_source_observation)
}

#[tokio::main]
async fn main() {
    // Deliberately no tracing subscriber: upstream diagnostic messages may
    // include private exchange response data. Only sanitized results leave.
    match run(Args::parse()).await {
        Ok(true) => {}
        Ok(false) => std::process::exit(2),
        Err(reason) => {
            eprintln!("Context qualification refused: {reason}");
            std::process::exit(1);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::{PermissionsExt, symlink};

    #[test]
    fn current_rule_capture_is_private_and_exclusive() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("current.json");
        retain_current_rules(&path, b"original").unwrap();
        assert_eq!(std::fs::read(&path).unwrap(), b"original");
        assert_eq!(
            std::fs::metadata(&path).unwrap().permissions().mode() & 0o777,
            0o600
        );
        assert!(retain_current_rules(&path, b"replacement").is_err());
        let alias = dir.path().join("alias.json");
        symlink(&path, &alias).unwrap();
        assert!(retain_current_rules(&alias, b"replacement").is_err());
        assert_eq!(std::fs::read(&path).unwrap(), b"original");
    }
}
