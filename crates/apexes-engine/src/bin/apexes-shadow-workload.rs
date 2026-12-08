//! Native finite shadow workload for the existing fenced canary supervisor.
//! No live account, order gateway, deployment or promotion authority.
use apexes_backtest::cost_model::{CostModel, FlatFeeSchedule};
use apexes_core::{AssetClass, Instrument, MarketEvent, MarketType, Venue, registry::Registry};
use apexes_engine::evidence_input::read_bounded_regular;
use apexes_paper::{LatencyModel, PaperTradingConfig, run_paper_trading_from_events};
use apexes_strategy::{Strategy, drift_dsl::DriftScriptStrategy};
use axum::{
    Router,
    extract::State,
    http::{HeaderMap, StatusCode},
    response::IntoResponse,
    routing::get,
};
use clap::Parser;
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::HashMap,
    fs,
    io::{self, Write},
    path::{Path, PathBuf},
    sync::Arc,
};
use tokio::sync::oneshot;

const LIMIT: usize = 8 * 1024 * 1024;

#[derive(Parser)]
struct Cli {
    #[arg(long)]
    config: PathBuf,
    #[arg(long)]
    shadow_only: bool,
    #[arg(long)]
    orders_disabled: bool,
}

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
struct Binding {
    fence: u64,
    release_id: String,
    workload_id: Option<String>,
}

fn invalid(reason: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, reason)
}

fn ident(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 64
        && s.as_bytes()[0].is_ascii_alphanumeric()
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.'))
}

fn binding(cli: &Cli, get: impl Fn(&str) -> Option<String>) -> io::Result<Binding> {
    if !cli.shadow_only
        || !cli.orders_disabled
        || [
            "APEXES_CANARY_SHADOW_ONLY",
            "APEXES_ORDERS_DISABLED",
            "APEXES_LIVE_TRADING_DISABLED",
        ]
        .iter()
        .any(|name| get(name).as_deref() != Some("1"))
        || get("APEXES_CANARY_CONFIG").map(PathBuf::from).as_deref() != Some(cli.config.as_path())
        || !cli.config.is_absolute()
    {
        return Err(invalid("exact shadow launch contract required"));
    }
    let raw = get("APEXES_CANARY_FENCE").ok_or_else(|| invalid("missing fence"))?;
    let fence = raw.parse::<u64>().map_err(io::Error::other)?;
    let release_id = get("APEXES_CANARY_RELEASE_ID")
        .filter(|s| ident(s))
        .ok_or_else(|| invalid("invalid release"))?;
    let workload_id = get("APEXES_CANARY_WORKLOAD_ID");
    if fence == 0 || raw != fence.to_string() || workload_id.as_ref().is_some_and(|s| !ident(s)) {
        return Err(invalid("invalid shadow identity"));
    }
    Ok(Binding {
        fence,
        release_id,
        workload_id,
    })
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Config {
    version: u32,
    health_port: u16,
    viewer_token_sha256: String,
    strategy_source: String,
    strategy_sha256: String,
    instruments: Vec<Instrument>,
    initial_balances: HashMap<String, Decimal>,
    events: Vec<MarketEvent>,
    maker_bps: Decimal,
    taker_bps: Decimal,
}

fn digest(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

fn hex_digest(s: &str) -> bool {
    s.len() == 64
        && s.bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

fn currency(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 32
        && s.bytes()
            .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit())
}

fn valid_levels(levels: &[apexes_core::PriceLevel], descending: bool) -> bool {
    !levels.is_empty()
        && levels.len() <= 256
        && levels
            .iter()
            .all(|l| l.price > Decimal::ZERO && l.quantity > Decimal::ZERO)
        && levels.windows(2).all(|p| {
            if descending {
                p[0].price > p[1].price
            } else {
                p[0].price < p[1].price
            }
        })
}

impl Config {
    fn validate(&self) -> io::Result<()> {
        if self.version != 1
            || self.health_port == 0
            || !hex_digest(&self.viewer_token_sha256)
            || self.strategy_source.is_empty()
            || self.strategy_source.len() > 1024 * 1024
            || digest(self.strategy_source.as_bytes()) != self.strategy_sha256
            || self.instruments.is_empty()
            || self.instruments.len() > 16
            || self.events.is_empty()
            || self.events.len() > 1024
            || self.initial_balances.is_empty()
            || self.initial_balances.len() > 64
            || self
                .initial_balances
                .iter()
                .any(|(k, v)| !currency(k) || *v < Decimal::ZERO)
            || [self.maker_bps, self.taker_bps]
                .iter()
                .any(|v| *v < Decimal::ZERO || *v > Decimal::from(100))
        {
            return Err(invalid("invalid finite shadow selection"));
        }
        let scope: Vec<_> = self
            .instruments
            .iter()
            .map(|i| (i.venue, i.symbol.clone()))
            .collect();
        apexes_backtest::observation_receipt::ObservationReceipt::validate_scope(&scope)
            .map_err(io::Error::other)?;
        for i in &self.instruments {
            if i.venue != Venue::Binance
                || i.market_type != MarketType::Crypto
                || i.asset_class != AssetClass::Spot
                || i.tick_size <= Decimal::ZERO
                || i.lot_size <= Decimal::ZERO
                || i.multiplier != Decimal::ONE
                || i.base_currency.as_deref().is_none_or(|s| !currency(s))
                || i.quote_currency.as_deref().is_none_or(|s| !currency(s))
                || i.base_currency == i.quote_currency
                || i.symbol
                    != format!(
                        "{}{}",
                        i.base_currency.as_deref().unwrap_or_default(),
                        i.quote_currency.as_deref().unwrap_or_default()
                    )
            {
                return Err(invalid("invalid shadow Spot instrument"));
            }
        }
        // Admit selected trades, BBO quotes and complete bounded snapshots.
        // Preserve input order; never invent liquidity or bar data.
        let mut last = None;
        for event in &self.events {
            let timestamp = match event {
                MarketEvent::Trade(trade)
                    if trade.price > Decimal::ZERO && trade.quantity > Decimal::ZERO =>
                {
                    trade.timestamp
                }
                MarketEvent::Tick(tick)
                    if tick.bid_price > Decimal::ZERO
                        && tick.ask_price >= tick.bid_price
                        && tick.bid_size > Decimal::ZERO
                        && tick.ask_size > Decimal::ZERO =>
                {
                    tick.timestamp
                }
                MarketEvent::Depth(depth)
                    if depth.is_snapshot
                        && depth.source_range.is_none()
                        && valid_levels(&depth.bids, true)
                        && valid_levels(&depth.asks, false)
                        && depth.bids[0].price < depth.asks[0].price =>
                {
                    depth.timestamp
                }
                _ => return Err(invalid("invalid shadow market observation")),
            };
            if !scope
                .iter()
                .any(|(venue, symbol)| *venue == event.venue() && symbol == event.symbol())
                || last.is_some_and(|time| timestamp < time)
            {
                return Err(invalid("invalid shadow event scope or ordering"));
            }
            last = Some(timestamp);
        }
        Ok(())
    }
}

#[derive(Clone, Serialize)]
struct Receipt {
    version: u32,
    binding: Binding,
    config_sha256: String,
    strategy_sha256: String,
    observations: usize,
    simulated_fills: usize,
    report_sha256: String,
    shadow_only: bool,
    orders_disabled: bool,
    deployment_authorized: bool,
    live_ready: bool,
}

fn retain(path: &Path, bytes: &[u8]) -> io::Result<()> {
    let mut options = fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let mut f = options.open(path)?;
    f.write_all(bytes)?;
    f.sync_all()?;
    fs::File::open(
        path.parent()
            .ok_or_else(|| invalid("missing output parent"))?,
    )?
    .sync_all()
}

fn preflight(directory: &Path) -> io::Result<()> {
    let m = directory.metadata()?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        if m.uid() != rustix::process::geteuid().as_raw() || m.mode() & 0o077 != 0 {
            return Err(invalid("private shadow work directory required"));
        }
    }
    if !m.is_dir() {
        return Err(invalid("private work directory required"));
    }
    for name in ["shadow-report.json", "shadow-receipt.json"] {
        match fs::symlink_metadata(directory.join(name)) {
            Ok(_) => return Err(invalid("shadow output already exists")),
            Err(e) if e.kind() == io::ErrorKind::NotFound => (),
            Err(e) => return Err(e),
        }
    }
    Ok(())
}

fn evaluate(
    config: Config,
    binding: Binding,
    config_sha256: String,
    directory: &Path,
) -> io::Result<Receipt> {
    config.validate()?;
    preflight(directory)?;
    let strategy =
        DriftScriptStrategy::from_verified_source(&config.strategy_source, &config.strategy_sha256)
            .map_err(io::Error::other)?;
    if strategy.timer_capacity().is_some() {
        return Err(invalid("shadow finite replay refuses consumer timers"));
    }
    let observations = config.events.len();
    let paper = PaperTradingConfig {
        instruments: config.instruments,
        initial_balances: config.initial_balances,
        cost_model: CostModel {
            fee_schedule: Box::new(FlatFeeSchedule {
                maker_bps: config.maker_bps,
                taker_bps: config.taker_bps,
            }),
            funding_rate_bps: None,
        },
        queue_position_factor: Decimal::ZERO,
        risk_free_return: Decimal::ZERO,
        latency_model: LatencyModel::None,
        margin_tiers: HashMap::new(),
        market_condition_config: None,
        control: None,
    };
    let (_stop, rx) = oneshot::channel();
    let report = futures::executor::block_on(run_paper_trading_from_events(
        paper,
        &Registry::new(),
        config.events,
        strategy,
        rx,
    ))
    .map_err(io::Error::other)?;
    let simulated_fills = report.trades.len();
    let bytes = serde_json::to_vec(&report).map_err(io::Error::other)?;
    if bytes.len() > LIMIT {
        return Err(invalid("shadow report capacity exceeded"));
    }
    let receipt = Receipt {
        version: 1,
        binding,
        config_sha256,
        strategy_sha256: config.strategy_sha256,
        observations,
        simulated_fills,
        report_sha256: digest(&bytes),
        shadow_only: true,
        orders_disabled: true,
        deployment_authorized: false,
        live_ready: false,
    };
    retain(&directory.join("shadow-report.json"), &bytes)?;
    retain(
        &directory.join("shadow-receipt.json"),
        &serde_json::to_vec(&receipt).map_err(io::Error::other)?,
    )?;
    Ok(receipt)
}

struct View {
    token_sha256: String,
    receipt: Receipt,
}

fn authorized(view: &View, headers: &HeaderMap) -> bool {
    let mut values = headers.get_all("authorization").iter();
    let Some(token) = values
        .next()
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.strip_prefix("Bearer "))
    else {
        return false;
    };
    if values.next().is_some() || apexes_security::validate_config_token(token).is_err() {
        return false;
    }
    let candidate = digest(token.as_bytes());
    candidate
        .bytes()
        .zip(view.token_sha256.bytes())
        .fold(0u8, |acc, (a, b)| acc | (a ^ b))
        == 0
}

async fn health(State(view): State<Arc<View>>, headers: HeaderMap) -> impl IntoResponse {
    if !authorized(&view, &headers) {
        return (
            StatusCode::UNAUTHORIZED,
            axum::Json(serde_json::json!({"status":"unauthorized"})),
        );
    }
    // The existing process-attributed collector understands this exact
    // schema. A completed offline paper prefix is NEVER managed readiness.
    (
        StatusCode::SERVICE_UNAVAILABLE,
        axum::Json(serde_json::json!({
            "status":"not_ready","managed":false,"ready":false,"halted":false,
            "health_state":null,"reconciled":false,"feed_fresh":false
        })),
    )
}

async fn evidence(State(view): State<Arc<View>>, headers: HeaderMap) -> impl IntoResponse {
    if !authorized(&view, &headers) {
        return (
            StatusCode::UNAUTHORIZED,
            axum::Json(serde_json::json!({"status":"unauthorized"})),
        );
    }
    (
        StatusCode::OK,
        axum::Json(serde_json::to_value(&view.receipt).expect("receipt serializable")),
    )
}

fn router(view: Arc<View>) -> Router {
    Router::new()
        .route("/canary/healthz", get(health))
        .route("/canary/shadow-receipt", get(evidence))
        .layer(axum::middleware::from_fn(
            |request: axum::extract::Request, next: axum::middleware::Next| async move {
                let mut response = next.run(request).await;
                response
                    .headers_mut()
                    .insert("cache-control", "no-store".parse().expect("static header"));
                response
            },
        ))
        .with_state(view)
}

fn run(cli: Cli) -> io::Result<()> {
    let selected = binding(&cli, |name| std::env::var(name).ok())?;
    let raw = read_bounded_regular(&cli.config, LIMIT)?;
    let config: Config = serde_json::from_slice(&raw).map_err(io::Error::other)?;
    config.validate()?;
    let directory = std::env::current_dir()?;
    preflight(&directory)?;
    let port = config.health_port;
    let token_sha256 = config.viewer_token_sha256.clone();
    let runtime = tokio::runtime::Runtime::new()?;
    let _entered = runtime.enter();
    // Reserve the exact port before any workload or evidence side effects.
    let listener = futures::executor::block_on(tokio::net::TcpListener::bind(("127.0.0.1", port)))?;
    let receipt = evaluate(config, selected, digest(&raw), &directory)?;
    runtime.block_on(async {
        axum::serve(
            listener,
            router(Arc::new(View {
                token_sha256,
                receipt,
            })),
        )
        .await
    })
}

fn main() -> std::process::ExitCode {
    match run(Cli::parse()) {
        Ok(()) => std::process::ExitCode::SUCCESS,
        Err(_) => {
            eprintln!("Native shadow workload refused");
            std::process::ExitCode::FAILURE
        }
    }
}
