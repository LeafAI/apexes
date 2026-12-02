//! Bounded public Spot acquisition, isolated from trading and account APIs.
use apexes_core::binance_network::BinanceNetwork;
use apexes_market_data::raw_trade_capture;
use chrono::{DateTime, Utc};
use clap::Parser;
use serde::Serialize;
use sha2::{Digest, Sha256};
use std::{
    fs::{File, OpenOptions},
    io::Write,
    path::{Path, PathBuf},
    time::Duration,
};

#[derive(Debug, Parser)]
#[command(
    about = "Collect a bounded public Spot raw trade interval and its adjacent brackets. No account access or order submission."
)]
struct Args {
    #[arg(long)]
    network: BinanceNetwork,
    #[arg(long)]
    symbol: String,
    #[arg(long)]
    start: DateTime<Utc>,
    #[arg(long)]
    end: DateTime<Utc>,
    #[arg(long, value_parser = clap::value_parser!(u64).range(1..=600))]
    max_wait_seconds: u64,
    /// New directory under an existing trusted parent. Never overwritten.
    #[arg(long)]
    output: PathBuf,
}

#[derive(Debug, Serialize)]
struct Completion<'a> {
    version: u32,
    network: BinanceNetwork,
    symbol: &'a str,
    start: DateTime<Utc>,
    end: DateTime<Utc>,
    started_at: DateTime<Utc>,
    finished_at: DateTime<Utc>,
    wire_sha256: String,
    wire_bytes: usize,
    upstream_completeness_verified: bool,
}

fn write_new(path: &Path, bytes: &[u8]) -> std::io::Result<()> {
    let mut options = OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let mut file = options.open(path)?;
    file.write_all(bytes)?;
    file.sync_all()
}

fn retain(output: &Path, wire: &[u8], completion: &Completion<'_>) -> Result<(), String> {
    let parent = output
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    let mut dir = std::fs::DirBuilder::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        dir.mode(0o700);
    }
    dir.create(output).map_err(|e| e.to_string())?;
    File::open(parent)
        .and_then(|f| f.sync_all())
        .map_err(|e| e.to_string())?;
    write_new(&output.join("trades.json"), wire).map_err(|e| e.to_string())?;
    File::open(output)
        .and_then(|f| f.sync_all())
        .map_err(|e| e.to_string())?;
    // A completion record is written only after the wire file is synced.
    let receipt = serde_json::to_vec(completion).map_err(|e| e.to_string())?;
    write_new(&output.join("completion.json"), &receipt).map_err(|e| e.to_string())?;
    File::open(output)
        .and_then(|f| f.sync_all())
        .map_err(|e| e.to_string())?;
    Ok(())
}

async fn run(args: Args) -> Result<(), String> {
    if args.output.exists() {
        return Err("output directory already exists".into());
    }
    let started_at = Utc::now();
    let wire = raw_trade_capture::capture_interval(
        args.network,
        &args.symbol,
        args.start,
        args.end,
        Duration::from_secs(args.max_wait_seconds),
    )
    .await?;
    let completion = Completion {
        version: 1,
        network: args.network,
        symbol: &args.symbol,
        start: args.start,
        end: args.end,
        started_at,
        finished_at: Utc::now(),
        wire_sha256: format!("{:x}", Sha256::digest(&wire)),
        wire_bytes: wire.len(),
        upstream_completeness_verified: false,
    };
    retain(&args.output, &wire, &completion)?;
    println!(
        "{}",
        serde_json::to_string(&completion).map_err(|e| e.to_string())?
    );
    Ok(())
}

#[tokio::main]
async fn main() -> std::process::ExitCode {
    match run(Args::parse()).await {
        Ok(()) => std::process::ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("raw trade capture refused: {e}");
            std::process::ExitCode::FAILURE
        }
    }
}
