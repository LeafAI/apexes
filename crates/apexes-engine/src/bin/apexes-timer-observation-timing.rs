//! Offline timer/market evidence export. Never connects to a trading service
//! or grants recovery authority.
use apexes_backtest::timer_observations::{CapturedTimerTurns, TimerReceipt};
use apexes_core::Venue;
use clap::Parser;
use std::fs::File;
use std::io::{self, Read};
use std::path::{Path, PathBuf};

#[derive(Parser)]
struct Cli {
    /// Existing canonical durable timer capture.
    #[arg(long)]
    capture: PathBuf,
    /// Independently retained TimerReceipt JSON.
    #[arg(long)]
    receipt: PathBuf,
    /// Independently selected JSON array of [venue, symbol] pairs.
    #[arg(long)]
    scope: PathBuf,
    /// New verified timing evidence file (never overwritten).
    #[arg(long)]
    output: PathBuf,
}

fn read_bounded(path: &Path, limit: usize) -> io::Result<Vec<u8>> {
    let mut bytes = Vec::new();
    File::open(path)?
        .take((limit + 1) as u64)
        .read_to_end(&mut bytes)?;
    if bytes.len() > limit {
        return Err(io::Error::other(
            "timer observation input exceeds size limit",
        ));
    }
    Ok(bytes)
}

fn retain(cli: Cli) -> io::Result<()> {
    let expected: TimerReceipt =
        serde_json::from_slice(&read_bounded(&cli.receipt, 4096)?).map_err(io::Error::other)?;
    let scope: Vec<(Venue, String)> =
        serde_json::from_slice(&read_bounded(&cli.scope, 128 * 1024)?).map_err(io::Error::other)?;
    let capture = CapturedTimerTurns::decode_verified(
        &read_bounded(&cli.capture, CapturedTimerTurns::MAX_DURABLE_BYTES)?,
        &expected,
        &scope,
    )
    .map_err(io::Error::other)?;
    capture.retain_verified_new(&cli.output, &expected, &scope)
}

fn main() -> io::Result<()> {
    retain(Cli::parse())
}

#[cfg(test)]
mod tests {
    use super::*;
    use apexes_backtest::timer_observations::TimerTurn;
    use apexes_strategy::timer::TimerSchedule;
    use chrono::DateTime;

    #[test]
    fn exports_exact_timer_evidence_refuses_mismatch_and_never_overwrites() {
        let dir =
            std::env::temp_dir().join(format!("apexes-timer-timing-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir(&dir).unwrap();
        let at = |s| DateTime::from_timestamp(s, 0).unwrap();
        let scope = vec![(Venue::Binance, "BTCUSDT".to_owned())];
        let mut schedule = TimerSchedule::new(at(0), 4).unwrap();
        schedule.schedule(at(2)).unwrap();
        let turns = vec![TimerTurn {
            ordinal: 1,
            observed_at: at(3),
            due: schedule.advance(at(3)).unwrap(),
            market: None,
        }];
        let receipt = TimerReceipt::build(at(0), 4, &scope, &turns).unwrap();
        let capture = CapturedTimerTurns {
            receipt: receipt.clone(),
            turns,
        };
        let args = || Cli {
            capture: dir.join("capture.json"),
            receipt: dir.join("receipt.json"),
            scope: dir.join("scope.json"),
            output: dir.join("timing.json"),
        };
        let cli = args();
        let original = capture.encode_durable(&scope).unwrap();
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
        assert_eq!(bytes, original);
        assert_eq!(
            CapturedTimerTurns::decode_verified(&bytes, &receipt, &scope).unwrap(),
            capture
        );
        assert!(retain(args()).is_err());
        assert_eq!(std::fs::read(&cli.output).unwrap(), bytes);
        assert_eq!(std::fs::read(&cli.capture).unwrap(), original);
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(
                std::fs::metadata(&cli.output).unwrap().permissions().mode() & 0o077,
                0
            );
        }
        std::fs::remove_dir_all(dir).unwrap();
    }
}
