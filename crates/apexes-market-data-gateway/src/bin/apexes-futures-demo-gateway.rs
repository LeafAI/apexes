//! Standalone loopback-only Futures demo relay. It cannot use the Spot
//! gateway PID, persistence, network selection or credential settings.

use std::sync::Arc;

use apexes_core::{AssetClass, Instrument, MarketDataProvider, MarketType, Venue};
use apexes_market_data::{BinanceFuturesDemoProvider, futures_demo_relay::DemoRelayScope};
use apexes_market_data_gateway::futures_demo::FuturesDemoRelay;
use apexes_security::{BearerToken, validate_config_token};
use clap::Parser;
use rust_decimal::Decimal;
use tokio::net::TcpListener;

#[derive(Parser)]
#[command(about = "Loopback-only USD-M Futures demo live market relay (no order execution)")]
struct Cli {
    /// Explicit port; this relay has no shared Spot PID or default port.
    #[arg(long)]
    port: u16,
    /// One to four distinct uppercase USDT perpetual symbols.
    #[arg(long, required = true, value_delimiter = ',')]
    instruments: Vec<String>,
}

fn instruments(symbols: &[String]) -> Result<Vec<Instrument>, String> {
    symbols
        .iter()
        .map(|symbol| {
            let base = symbol
                .strip_suffix("USDT")
                .ok_or("expected USDT perpetual")?;
            // Quote-only relay metadata. These placeholders are NOT exchange
            // order rules and never reach an execution gateway.
            Instrument::new(
                symbol,
                MarketType::Crypto,
                Venue::Binance,
                AssetClass::Perpetual,
                Some(base.to_owned()),
                Some("USDT".to_owned()),
                Decimal::new(1, 2),
                Decimal::new(1, 4),
                Decimal::ONE,
            )
            .map_err(|_| "invalid demo instrument".to_owned())
        })
        .collect()
}

async fn run(cli: Cli) -> Result<(), String> {
    if cli.port == 0 {
        return Err("explicit nonzero loopback port required".into());
    }
    let instruments = instruments(&cli.instruments)?;
    let scope = DemoRelayScope::from_instruments(&instruments).map_err(|e| e.to_string())?;
    let secret = std::env::var("APEXES_FUTURES_DEMO_RELAY_TOKEN")
        .map_err(|_| "missing dedicated demo relay token")?;
    validate_config_token(&secret)?;
    if !(32..=512).contains(&secret.len()) {
        return Err("demo relay token must have 32 to 512 visible ASCII characters".into());
    }
    let token = Arc::new(BearerToken::new(&secret));
    drop(secret);
    let listener = TcpListener::bind(("127.0.0.1", cli.port))
        .await
        .map_err(|_| "cannot bind demo relay loopback port")?;
    let upstream = BinanceFuturesDemoProvider
        .subscribe(&instruments)
        .await
        .map_err(|_| "demo upstream connection refused")?;
    let relay = Arc::new(FuturesDemoRelay::new(scope));
    let app = relay.clone().router(token);
    tracing::info!(
        port = cli.port,
        "demo relay listening; waiting for all upstream observations"
    );
    tokio::select! {
        result = relay.pump(upstream) => result.map_err(str::to_owned),
        result = axum::serve(listener,app) => result.map_err(|_| "demo relay listener failed".into()),
        result = tokio::signal::ctrl_c() => result.map_err(|_| "demo relay shutdown failed".into()),
    }
}

#[tokio::main]
async fn main() {
    apexes_telemetry::init_tracing();
    if let Err(error) = run(Cli::parse()).await {
        eprintln!("Futures demo relay stopped: {error}");
        std::process::exit(1);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cli_requires_port_and_explicit_scope_and_cannot_select_mainnet() {
        let cli = Cli::try_parse_from([
            "relay",
            "--port",
            "9750",
            "--instruments",
            "BTCUSDT,ETHUSDT",
        ])
        .unwrap();
        assert_eq!(cli.instruments.len(), 2);
        for args in [
            vec!["relay", "--instruments", "BTCUSDT"],
            vec!["relay", "--port", "9750"],
            vec![
                "relay",
                "--port",
                "9750",
                "--instruments",
                "BTCUSDT",
                "--network",
                "mainnet",
            ],
            vec![
                "relay",
                "--port",
                "9750",
                "--instruments",
                "BTCUSDT",
                "--host",
                "0.0.0.0",
            ],
        ] {
            assert!(Cli::try_parse_from(args).is_err());
        }
    }

    #[test]
    fn only_perpetual_scope_is_admitted() {
        let selected = instruments(&["BTCUSDT".into()]).unwrap();
        assert_eq!(selected[0].asset_class, AssetClass::Perpetual);
        assert!(DemoRelayScope::from_instruments(&selected).is_ok());
        assert!(instruments(&["BTCUSD".into()]).is_err());
    }
}
