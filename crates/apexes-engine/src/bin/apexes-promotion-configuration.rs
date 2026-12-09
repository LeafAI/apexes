//! Read-only preparation of exact account-bound research configuration
//! bytes. No database, secret resolution, registry access, or authorization.
use apexes_engine::{launch_config::SessionMode, promotion_ingress::read_launch};
use apexes_gateway_binance::BinanceNetwork;
use clap::Parser;
use sha2::{Digest, Sha256};
use std::{io::Write, path::PathBuf};

#[derive(Parser)]
#[command(about = "Export exact account-bound mainnet promotion configuration bytes")]
struct Args {
    /// Trusted launch file including independently selected account catalog.
    #[arg(long)]
    launch: PathBuf,
    /// Compare with an independently retained raw SHA-256 before emitting bytes.
    #[arg(long)]
    expected_sha256: Option<String>,
}

fn prepare(args: &Args) -> Result<Vec<u8>, &'static str> {
    let launch = read_launch(&args.launch)?;
    launch.validate().map_err(|_| "invalid launch selection")?;
    if !matches!(
        launch.mode,
        SessionMode::Live {
            network: BinanceNetwork::Mainnet,
            ..
        }
    ) {
        return Err("account-bound mainnet launch required");
    }
    let bytes = launch
        .promotion_configuration_bytes()
        .map_err(|_| "promotion configuration unavailable")?;
    if let Some(expected) = &args.expected_sha256 {
        if expected.len() != 64
            || !expected
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
            || format!("{:x}", Sha256::digest(&bytes)) != *expected
        {
            return Err("selected configuration digest mismatch");
        }
    }
    Ok(bytes)
}

fn main() -> Result<(), &'static str> {
    let bytes = prepare(&Args::parse())?;
    // No newline: the exact bytes, including framing, are the artifact.
    std::io::stdout()
        .lock()
        .write_all(&bytes)
        .map_err(|_| "configuration output unavailable")
}
