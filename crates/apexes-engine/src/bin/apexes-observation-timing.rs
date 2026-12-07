//! Explicit offline retention of completed observation timing. No trading or
//! database access, and no recovery authority is granted by this export.
use apexes_backtest::observation_receipt::{
    CapturedObservations, ObservationReceipt, ObservationTimingExport,
};
use apexes_engine::evidence_input::{read_bounded_regular, read_observation_scope};
use clap::Parser;
use std::io;
use std::path::PathBuf;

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

fn retain(cli: Cli) -> io::Result<()> {
    let expected: ObservationReceipt =
        serde_json::from_slice(&read_bounded_regular(&cli.receipt, 4096)?)
            .map_err(io::Error::other)?;
    let scope = read_observation_scope(&cli.scope)?;
    expected.validate().map_err(io::Error::other)?;
    let capture = CapturedObservations::decode_durable(
        &read_bounded_regular(&cli.capture, 68 * 1024 * 1024)?,
        expected.predecessor,
        expected.through,
    )
    .map_err(io::Error::other)?;
    let export = ObservationTimingExport::from_capture(&capture).map_err(io::Error::other)?;
    export.retain_verified_new(&cli.output, &expected, &scope)
}

fn main() -> io::Result<()> {
    retain(Cli::parse())
}

#[cfg(test)]
mod tests {
    use super::*;
    use apexes_backtest::observation_receipt::{CompletedObservation, ObservationClock};
    use apexes_core::{MarketEvent, TradeEvent, Venue};
    use apexes_strategy::checkpoint::StateCursor;
    use chrono::DateTime;
    use rust_decimal::Decimal;

    #[test]
    fn refuses_unsafe_capture_and_invalid_scope_without_output() {
        use std::os::unix::fs::symlink;
        let dir = tempfile::tempdir().unwrap();
        let args = || Cli {
            capture: dir.path().join("capture"),
            receipt: dir.path().join("receipt"),
            scope: dir.path().join("scope"),
            output: dir.path().join("output"),
        };
        let at = |s| DateTime::from_timestamp(s, 0).unwrap();
        let receipt = ObservationReceipt {
            version: 1,
            predecessor: StateCursor {
                ordinal: 1,
                observed_at: at(1),
            },
            through: StateCursor {
                ordinal: 2,
                observed_at: at(2),
            },
            clock: ObservationClock::ConsumerUtc,
            count: 1,
            sha256: "a".repeat(64),
        };
        std::fs::write(args().receipt, serde_json::to_vec(&receipt).unwrap()).unwrap();
        std::fs::write(args().scope, b"[]").unwrap();
        let error = retain(args()).unwrap_err();
        assert!(error.to_string().contains("scope"));
        assert!(!args().output.exists());
        std::fs::write(
            args().scope,
            serde_json::to_vec(&vec![(Venue::Binance, "BTCUSDT")]).unwrap(),
        )
        .unwrap();
        let fifo = args().capture;
        assert!(
            std::process::Command::new("mkfifo")
                .arg(&fifo)
                .status()
                .unwrap()
                .success()
        );
        assert!(retain(args()).is_err());
        std::fs::remove_file(&fifo).unwrap();
        symlink(args().receipt, &fifo).unwrap();
        assert!(retain(args()).is_err());
        assert!(!args().output.exists());
    }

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
            funding_settlements: None,
            ledger: None,
            opening_ledger: None,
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
