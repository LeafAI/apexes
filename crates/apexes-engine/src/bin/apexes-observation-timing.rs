//! Explicit offline retention of completed observation timing. No trading or
//! database access, and no recovery authority is granted by this export.
use apexes_backtest::observation_receipt::{
    CapturedObservations, ObservationReceipt, ObservationTimingExport,
};
use apexes_core::Venue;
use clap::Parser;
use std::fs::{File, OpenOptions};
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};

#[derive(Parser)]
struct Cli {
    /// Existing canonical durable completed-observation capture.
    #[arg(long)]
    capture: PathBuf,
    /// Independently retained ObservationReceipt JSON.
    #[arg(long)]
    receipt: PathBuf,
    /// Independently selected JSON array of [venue, symbol] pairs.
    #[arg(long)]
    scope: PathBuf,
    /// New timing-only output file (never overwritten).
    #[arg(long)]
    output: PathBuf,
}

fn read_bounded(path: &Path, limit: usize) -> io::Result<Vec<u8>> {
    let mut bytes = Vec::new();
    File::open(path)?
        .take((limit + 1) as u64)
        .read_to_end(&mut bytes)?;
    if bytes.len() > limit {
        return Err(io::Error::other("observation input exceeds size limit"));
    }
    Ok(bytes)
}

fn retain(cli: Cli) -> io::Result<()> {
    let expected: ObservationReceipt =
        serde_json::from_slice(&read_bounded(&cli.receipt, 4096)?).map_err(io::Error::other)?;
    let scope: Vec<(Venue, String)> =
        serde_json::from_slice(&read_bounded(&cli.scope, 128 * 1024)?).map_err(io::Error::other)?;
    expected.validate().map_err(io::Error::other)?;
    let capture = CapturedObservations::decode_durable(
        &read_bounded(&cli.capture, 68 * 1024 * 1024)?,
        expected.predecessor,
        expected.through,
    )
    .map_err(io::Error::other)?;
    let export = ObservationTimingExport::from_capture(&capture).map_err(io::Error::other)?;
    let bytes = export.encode(&scope).map_err(io::Error::other)?;
    ObservationTimingExport::decode_verified(&bytes, &expected, &scope)
        .map_err(io::Error::other)?;
    let parent = cli
        .output
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    let directory = File::open(parent)?;
    let mut output = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&cli.output)?;
    output.write_all(&bytes)?;
    output.sync_all()?;
    directory.sync_all()?;
    Ok(())
}

fn main() -> io::Result<()> {
    retain(Cli::parse())
}

#[cfg(test)]
mod tests {
    use super::*;
    use apexes_backtest::observation_receipt::{CompletedObservation, ObservationClock};
    use apexes_core::{MarketEvent, TradeEvent};
    use apexes_strategy::checkpoint::StateCursor;
    use chrono::DateTime;
    use rust_decimal::Decimal;

    #[test]
    fn retains_exact_timing_and_refuses_wrong_receipt_or_existing_output() {
        let dir = std::env::temp_dir().join(format!("apexes-timing-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir(&dir).unwrap();
        let scope = vec![(Venue::Binance, "BTCUSDT".to_owned())];
        let at = |s| DateTime::from_timestamp(s, 0).unwrap();
        let predecessor = StateCursor {
            ordinal: 1,
            observed_at: at(1),
        };
        let through = StateCursor {
            ordinal: 2,
            observed_at: at(3),
        };
        let records = vec![CompletedObservation {
            cursor: through,
            event: MarketEvent::Trade(TradeEvent {
                venue: Venue::Binance,
                symbol: "BTCUSDT".into(),
                price: Decimal::ONE,
                quantity: Decimal::ONE,
                side: None,
                trade_id: None,
                timestamp: at(2),
            }),
        }];
        let receipt = ObservationReceipt::build(
            predecessor,
            through,
            ObservationClock::ConsumerUtc,
            &scope,
            &records,
        )
        .unwrap();
        let capture = CapturedObservations {
            receipt: receipt.clone(),
            scope: scope.clone(),
            records,
            registered_risk: None,
            market_monitor_unqualified: false,
            margin_monitor_unqualified: false,
            market_monitor: None,
            margin_tiers: None,
            ledger: None,
            fill_observation_prefixes: None,
            opening_risk: None,
            closing_risk_captured_at: None,
            equity_observations: None,
            order_acceptances: None,
            risk_fill_observations: None,
            margin_ticks: None,
        };
        let args = || Cli {
            capture: dir.join("capture.json"),
            receipt: dir.join("receipt.json"),
            scope: dir.join("scope.json"),
            output: dir.join("timing.json"),
        };
        let cli = args();
        let original = capture.encode_durable().unwrap();
        std::fs::write(&cli.capture, &original).unwrap();
        std::fs::write(&cli.scope, serde_json::to_vec(&scope).unwrap()).unwrap();
        let mut wrong = receipt.clone();
        wrong.sha256 = "a".repeat(64);
        std::fs::write(&cli.receipt, serde_json::to_vec(&wrong).unwrap()).unwrap();
        assert!(retain(args()).is_err());
        assert!(!cli.output.exists());
        std::fs::write(&cli.receipt, serde_json::to_vec(&receipt).unwrap()).unwrap();
        retain(args()).unwrap();
        let bytes = std::fs::read(&cli.output).unwrap();
        let verified = ObservationTimingExport::decode_verified(&bytes, &receipt, &scope).unwrap();
        assert_eq!(verified.records, capture.records);
        assert!(retain(args()).is_err());
        assert_eq!(std::fs::read(&cli.output).unwrap(), bytes);
        assert_eq!(std::fs::read(&cli.capture).unwrap(), original);
        std::fs::remove_dir_all(dir).unwrap();
    }
}
