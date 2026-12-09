//! Opt-in read-only F04.03 source qualification, never a live trading session.
use apexes_core::{AssetClass, registry::Registry};
use apexes_gateway_binance::{BinanceExecutionGateway, BinanceGatewayConfig, BinanceNetwork};
use apexes_live_trading::context_qualification::{ContextSelection, qualify_read_only_context};
use apexes_market_data::BinanceMarketDataProvider;
use apexes_oms::{ExecutionGateway, OrderManager, OrderStore};
use clap::Parser;
use sha2::{Digest, Sha256};
use sqlx::{Connection, PgConnection};
use std::{
    fs::File,
    io::{self, Read, Write},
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
    /// Explicitly authorize reads with a separately provisioned read-only API key.
    #[arg(long)]
    mainnet_read_only: bool,
}

fn read_selection(path: &Path, pin: &str) -> Result<ContextSelection, &'static str> {
    let mut raw = Vec::new();
    File::open(path)
        .map_err(|_| "selection unavailable")?
        .take(MAX_SELECTION_BYTES as u64 + 1)
        .read_to_end(&mut raw)
        .map_err(|_| "selection unavailable")?;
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
    let result = qualify_read_only_context(manager, &provider, &selected).await?;
    // Private account amounts and credentials never appear in this receipt.
    let output = serde_json::json!({
        "kind": "binance_mainnet_read_only_context_qualification",
        "selection_sha256": args.selection_sha256,
        "network": "mainnet",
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
