//! Local bounded, read-only selected bar/trade reconciliation.
use apexes_backtest::{
    bar_trade_review::cross_interval::{CrossIntervalScope, review_selected_intervals},
    bar_trade_review::{BarTradeScope, MAX_COVERAGE_BYTES, MAX_EVENT_BYTES, review_selected_bars},
    historical_dataset::DatasetManifest,
};
use apexes_core::MarketEvent;
use std::{
    io::{self, Read, Write},
    path::Path,
};

fn read(path: &Path, max: usize) -> io::Result<Vec<u8>> {
    let meta = std::fs::symlink_metadata(path)?;
    if !meta.is_file() || meta.len() > max as u64 {
        return Err(io::Error::other(
            "selected file not regular or exceeds budget",
        ));
    }
    let file = std::fs::File::open(path)?;
    if !file.metadata()?.is_file() {
        return Err(io::Error::other("selected file is not regular"));
    }
    let mut bytes = Vec::new();
    file.take(max as u64 + 1).read_to_end(&mut bytes)?;
    if bytes.is_empty() || bytes.len() > max {
        return Err(io::Error::other("selected file empty or exceeds budget"));
    }
    Ok(bytes)
}

fn run() -> Result<(), &'static str> {
    let mut args: Vec<_> = std::env::args_os().skip(1).collect();
    let cross = args.first().is_some_and(|arg| arg == "--cross-interval");
    if cross {
        args.remove(0);
    }
    if args.len() != 6 {
        return Err(
            "usage: review-bars [--cross-interval] <selected-manifest> <manifest-digest> <events.json> <coverage.json> <coverage-sha256> <scope.json>",
        );
    }
    let manifest_sha = args[1].to_str().ok_or("invalid manifest digest")?;
    let coverage_sha = args[4].to_str().ok_or("invalid coverage digest")?;
    let manifest = read(
        Path::new(&args[0]),
        DatasetManifest::MAX_SELECTED_MANIFEST_BYTES,
    )
    .map_err(|_| "manifest read refused")?;
    let coverage =
        read(Path::new(&args[3]), MAX_COVERAGE_BYTES).map_err(|_| "coverage read refused")?;
    let scope_bytes = read(Path::new(&args[5]), 4096).map_err(|_| "scope read refused")?;
    let events: Vec<MarketEvent> = serde_json::from_slice(
        &read(Path::new(&args[2]), MAX_EVENT_BYTES).map_err(|_| "events read refused")?,
    )
    .map_err(|_| "events decode refused")?;
    let mut bytes = if cross {
        let scope: CrossIntervalScope =
            serde_json::from_slice(&scope_bytes).map_err(|_| "scope decode refused")?;
        let report = review_selected_intervals(
            &manifest,
            manifest_sha,
            &events,
            &coverage,
            coverage_sha,
            scope,
        )
        .map_err(|_| "selected cross-interval review refused")?;
        serde_json::to_vec_pretty(&report)
    } else {
        let scope: BarTradeScope =
            serde_json::from_slice(&scope_bytes).map_err(|_| "scope decode refused")?;
        let report = review_selected_bars(
            &manifest,
            manifest_sha,
            &events,
            &coverage,
            coverage_sha,
            scope,
        )
        .map_err(|_| "selected bar review refused")?;
        serde_json::to_vec_pretty(&report)
    }
    .map_err(|_| "report encoding refused")?;
    bytes.push(b'\n');
    io::stdout()
        .lock()
        .write_all(&bytes)
        .map_err(|_| "report output failed")
}

fn main() -> std::process::ExitCode {
    match run() {
        Ok(()) => std::process::ExitCode::SUCCESS,
        Err(reason) => {
            eprintln!("{reason}");
            std::process::ExitCode::FAILURE
        }
    }
}
