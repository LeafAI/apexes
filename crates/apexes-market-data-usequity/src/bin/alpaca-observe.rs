//! Explicit opt-in IEX observation, no trading or gateway configuration.
use apexes_market_data_usequity::alpaca::{
    AlpacaIexProvider,
    observation::{ObservationConfig, observe},
};
use std::io::{self, Write};

const USAGE: &str = "usage: alpaca-observe <seconds> <max-trades> <NASDAQ:AAPL,NYSE:IBM>";

async fn run() -> Result<bool, &'static str> {
    let mut args = std::env::args_os().skip(1);
    let seconds = args
        .next()
        .and_then(|v| v.into_string().ok())
        .and_then(|v| v.parse::<u64>().ok())
        .ok_or(USAGE)?;
    let count = args
        .next()
        .and_then(|v| v.into_string().ok())
        .and_then(|v| v.parse::<usize>().ok())
        .ok_or(USAGE)?;
    let spec = args
        .next()
        .and_then(|v| v.into_string().ok())
        .ok_or(USAGE)?;
    if args.next().is_some() {
        return Err(USAGE);
    }
    // Validate all scope and bounds before even reading the credentials.
    let config = ObservationConfig::new(&spec, seconds, count)
        .map_err(|_| "observation configuration refused")?;
    let key = std::env::var("APEXES_ALPACA_KEY_ID")
        .map_err(|_| "explicit Alpaca credentials required")?;
    let secret = std::env::var("APEXES_ALPACA_SECRET_KEY")
        .map_err(|_| "explicit Alpaca credentials required")?;
    let provider =
        AlpacaIexProvider::new(&key, &secret).map_err(|_| "Alpaca credentials refused")?;
    drop(key);
    drop(secret);
    let report = observe(&provider, &config).await;
    let bytes = report.encode().map_err(|_| "observation report refused")?;
    io::stdout()
        .lock()
        .write_all(&bytes)
        .map_err(|_| "observation output failed")?;
    Ok(report.completed())
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> std::process::ExitCode {
    match run().await {
        Ok(true) => std::process::ExitCode::SUCCESS,
        Ok(false) => std::process::ExitCode::FAILURE,
        Err(reason) => {
            eprintln!("{reason}");
            std::process::ExitCode::FAILURE
        }
    }
}
