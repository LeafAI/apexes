//! Explicit opt-in IEX observation, no trading or gateway configuration.
use apexes_market_data_usequity::alpaca::{
    AlpacaIexProvider,
    observation::{
        ObservationConfig, ReconnectConfig, observe_reconnect, observe_with_startup_trace,
    },
};
use std::io::{self, Write};

const USAGE: &str = "usage: alpaca-observe <seconds> <max-trades> <NASDAQ:AAPL,NYSE:IBM> [--startup-trace | --reconnect-epochs N]";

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
    let (emit_trace, reconnect_epochs) = match args.next() {
        None => (false, None),
        Some(arg) if arg == "--startup-trace" => (true, None),
        Some(arg) if arg == "--reconnect-epochs" => {
            let epochs = args
                .next()
                .and_then(|v| v.into_string().ok())
                .and_then(|v| v.parse::<usize>().ok())
                .ok_or(USAGE)?;
            (false, Some(epochs))
        }
        Some(_) => return Err(USAGE),
    };
    if args.next().is_some() {
        return Err(USAGE);
    }
    // Validate all scope and bounds before even reading the credentials.
    let config = ObservationConfig::new(&spec, seconds, count)
        .map_err(|_| "observation configuration refused")?;
    // Keep the original single-epoch configuration separate from the opt-in campaign.
    let (single, reconnect) = match reconnect_epochs {
        Some(epochs) => (
            None,
            Some(
                ReconnectConfig::new(config, epochs)
                    .map_err(|_| "reconnect configuration refused")?,
            ),
        ),
        None => (Some(config), None),
    };
    let key = std::env::var("APEXES_ALPACA_KEY_ID")
        .map_err(|_| "explicit Alpaca credentials required")?;
    let secret = std::env::var("APEXES_ALPACA_SECRET_KEY")
        .map_err(|_| "explicit Alpaca credentials required")?;
    let provider =
        AlpacaIexProvider::new(&key, &secret).map_err(|_| "Alpaca credentials refused")?;
    drop(key);
    drop(secret);
    if let Some(config) = reconnect {
        let report = observe_reconnect(&provider, &config).await;
        let bytes = report.encode().map_err(|_| "reconnect report refused")?;
        io::stdout()
            .lock()
            .write_all(&bytes)
            .map_err(|_| "observation output failed")?;
        return Ok(report.completed());
    }
    let (report, trace) =
        observe_with_startup_trace(&provider, &single.expect("single config")).await;
    let bytes = report.encode().map_err(|_| "observation report refused")?;
    // Keep the existing stdout receipt schema and exit semantics unchanged.
    // Trace emission is opt-in, contains no endpoint, symbols or credentials,
    // and does not initiate a second subscription.
    if emit_trace {
        let mut trace_bytes = serde_json::to_vec(&trace).map_err(|_| "startup trace refused")?;
        trace_bytes.push(b'\n');
        io::stderr()
            .lock()
            .write_all(&trace_bytes)
            .map_err(|_| "startup trace output failed")?;
    }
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
