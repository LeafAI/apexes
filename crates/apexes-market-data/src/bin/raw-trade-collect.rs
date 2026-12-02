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
    /// Repeat for each independently captured symbol (maximum eight).
    #[arg(long, required = true)]
    symbol: Vec<String>,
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

fn create_directory(output: &Path) -> Result<(), String> {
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
    Ok(())
}

fn retain(output: &Path, wire: &[u8], completion: &Completion<'_>) -> Result<(), String> {
    create_directory(output)?;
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

#[derive(Debug, Serialize)]
struct SetEntry<'a> {
    symbol: &'a str,
    completion_sha256: String,
}

#[derive(Debug, Serialize)]
struct SetCompletion<'a> {
    version: u32,
    network: BinanceNetwork,
    start: DateTime<Utc>,
    end: DateTime<Utc>,
    entries: Vec<SetEntry<'a>>,
    upstream_completeness_verified: bool,
}

fn retain_set<'a>(
    args: &Args,
    results: &'a [raw_trade_capture::set::SymbolCapture],
) -> Result<SetCompletion<'a>, String> {
    if results.len() != args.symbol.len()
        || results.is_empty()
        || results
            .iter()
            .zip(&args.symbol)
            .any(|(r, s)| &r.symbol != s)
    {
        return Err("collector set does not match requested symbols".into());
    }
    create_directory(&args.output)?;
    let mut entries = Vec::with_capacity(results.len());
    for result in results {
        let completion = completion(args, result);
        let receipt = serde_json::to_vec(&completion).map_err(|e| e.to_string())?;
        retain(&args.output.join(&result.symbol), &result.wire, &completion)?;
        entries.push(SetEntry {
            symbol: &result.symbol,
            completion_sha256: format!("{:x}", Sha256::digest(&receipt)),
        });
    }
    let manifest = SetCompletion {
        version: 1,
        network: args.network,
        start: args.start,
        end: args.end,
        entries,
        upstream_completeness_verified: false,
    };
    let bytes = serde_json::to_vec(&manifest).map_err(|e| e.to_string())?;
    // This terminal manifest is written only after every symbol is synced.
    write_new(&args.output.join("set-completion.json"), &bytes).map_err(|e| e.to_string())?;
    File::open(&args.output)
        .and_then(|f| f.sync_all())
        .map_err(|e| e.to_string())?;
    Ok(manifest)
}

fn completion<'a>(
    args: &Args,
    result: &'a raw_trade_capture::set::SymbolCapture,
) -> Completion<'a> {
    Completion {
        version: 1,
        network: args.network,
        symbol: &result.symbol,
        start: args.start,
        end: args.end,
        started_at: result.started_at,
        finished_at: result.finished_at,
        wire_sha256: format!("{:x}", Sha256::digest(&result.wire)),
        wire_bytes: result.wire.len(),
        upstream_completeness_verified: false,
    }
}

async fn run(args: Args) -> Result<(), String> {
    if args.output.exists() {
        return Err("output directory already exists".into());
    }
    let results = raw_trade_capture::set::capture_set(
        args.network,
        &args.symbol,
        args.start,
        args.end,
        Duration::from_secs(args.max_wait_seconds),
    )
    .await?;
    let report = if let [result] = results.as_slice() {
        let completion = completion(&args, result);
        retain(&args.output, &result.wire, &completion)?;
        serde_json::to_string(&completion)
    } else {
        serde_json::to_string(&retain_set(&args, &results)?)
    }
    .map_err(|e| e.to_string())?;
    println!("{report}");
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn requires_explicit_network_and_bounded_wait() {
        let args = [
            "raw-trade-collect",
            "--symbol",
            "BTCUSDT",
            "--start",
            "2026-12-03T00:00:00Z",
            "--end",
            "2026-12-03T00:00:01Z",
            "--max-wait-seconds",
            "10",
            "--output",
            "capture",
        ];
        assert!(Args::try_parse_from(args).is_err());
        let mut explicit = args.to_vec();
        explicit.extend(["--network", "testnet"]);
        assert_eq!(
            Args::try_parse_from(&explicit).unwrap().network,
            BinanceNetwork::Testnet
        );
        explicit[8] = "601";
        assert!(Args::try_parse_from(&explicit).is_err());
    }

    #[test]
    fn durable_completion_commits_exact_bytes_and_refuses_replacement() {
        let root =
            std::env::temp_dir().join(format!("apexes-trade-collector-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir(&root).unwrap();
        let output = root.join("capture");
        let wire = b"[ {\"e\":\"trade\"} ]";
        let start = DateTime::<Utc>::from_timestamp_millis(1800000000000).unwrap();
        let completion = Completion {
            version: 1,
            network: BinanceNetwork::Testnet,
            symbol: "BTCUSDT",
            start,
            end: start + chrono::TimeDelta::seconds(1),
            started_at: start - chrono::TimeDelta::seconds(1),
            finished_at: start + chrono::TimeDelta::seconds(2),
            wire_sha256: format!("{:x}", Sha256::digest(wire)),
            wire_bytes: wire.len(),
            upstream_completeness_verified: false,
        };
        retain(&output, wire, &completion).unwrap();
        assert!(retain(&output, b"different", &completion).is_err());
        assert_eq!(std::fs::read(output.join("trades.json")).unwrap(), wire);
        let receipt: serde_json::Value =
            serde_json::from_slice(&std::fs::read(output.join("completion.json")).unwrap())
                .unwrap();
        assert_eq!(receipt["wire_sha256"], completion.wire_sha256);
        assert_eq!(receipt["wire_bytes"], wire.len());
        assert_eq!(receipt["network"], "testnet");
        assert_eq!(receipt["upstream_completeness_verified"], false);
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(
                std::fs::metadata(&output).unwrap().permissions().mode() & 0o777,
                0o700
            );
            for file in ["trades.json", "completion.json"] {
                assert_eq!(
                    std::fs::metadata(output.join(file))
                        .unwrap()
                        .permissions()
                        .mode()
                        & 0o777,
                    0o600
                );
            }
        }
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn set_manifest_commits_every_symbol_receipt_and_refuses_replacement() {
        let root = std::env::temp_dir().join(format!("apexes-trade-set-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir(&root).unwrap();
        let output = root.join("capture");
        let start = DateTime::<Utc>::from_timestamp_millis(1800000000000).unwrap();
        let args = Args {
            network: BinanceNetwork::Testnet,
            symbol: vec!["BTCUSDT".into(), "ETHUSDT".into()],
            start,
            end: start + chrono::TimeDelta::seconds(1),
            max_wait_seconds: 10,
            output: output.clone(),
        };
        let results = args
            .symbol
            .iter()
            .map(|symbol| raw_trade_capture::set::SymbolCapture {
                symbol: symbol.clone(),
                started_at: start - chrono::TimeDelta::seconds(1),
                finished_at: start + chrono::TimeDelta::seconds(2),
                wire: format!("[{{\"s\":\"{symbol}\"}}]").into_bytes(),
            })
            .collect::<Vec<_>>();
        assert!(retain_set(&args, &results[..1]).is_err());
        assert!(!output.exists());
        let completion = retain_set(&args, &results).unwrap();
        assert_eq!(completion.entries.len(), 2);
        assert_eq!(
            std::fs::read(output.join("set-completion.json")).unwrap(),
            serde_json::to_vec(&completion).unwrap()
        );
        for (entry, result) in completion.entries.iter().zip(&results) {
            let dir = output.join(entry.symbol);
            let receipt = std::fs::read(dir.join("completion.json")).unwrap();
            assert_eq!(
                entry.completion_sha256,
                format!("{:x}", Sha256::digest(&receipt))
            );
            assert_eq!(std::fs::read(dir.join("trades.json")).unwrap(), result.wire);
        }
        assert!(retain_set(&args, &results).is_err());
        std::fs::remove_dir_all(root).unwrap();
    }
}
