//! Offline timer/market evidence export. Never connects to a trading service
//! or grants recovery authority.
use apexes_backtest::supplemental_timer_evidence::{
    CapturedSupplementalTimers, SupplementalTimerReceipt,
};
use apexes_backtest::timer_observations::{
    CapturedPendingTimers, CapturedTimerTurns, PendingTimerReceipt, TimerReceipt,
};
use apexes_engine::evidence_input::{read_bounded_regular, read_observation_scope};
use clap::{Parser, ValueEnum};
use std::io;
use std::path::{Path, PathBuf};

#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
enum EvidenceKind {
    Turns,
    Pending,
    Supplemental,
}

#[derive(Parser)]
struct Cli {
    /// Explicit evidence kind; never infer authority or fall back on parse failure.
    #[arg(long, value_enum, default_value = "turns")]
    kind: EvidenceKind,
    /// Existing canonical durable timer capture.
    #[arg(long)]
    capture: PathBuf,
    /// Independently retained receipt JSON for the selected evidence kind.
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
    read_bounded_regular(path, limit)
        .map_err(|_| io::Error::other("cannot read bounded timer observation input"))
}

fn retain(cli: Cli) -> io::Result<()> {
    let receipt = read_bounded(&cli.receipt, 4096)?;
    let scope = read_observation_scope(&cli.scope)?;
    match cli.kind {
        EvidenceKind::Turns => {
            let expected: TimerReceipt =
                serde_json::from_slice(&receipt).map_err(io::Error::other)?;
            expected.validate_metadata().map_err(io::Error::other)?;
            let capture = CapturedTimerTurns::decode_verified(
                &read_bounded(&cli.capture, CapturedTimerTurns::MAX_DURABLE_BYTES)?,
                &expected,
                &scope,
            )
            .map_err(io::Error::other)?;
            capture.retain_verified_new(&cli.output, &expected, &scope)
        }
        EvidenceKind::Pending => {
            let expected: PendingTimerReceipt =
                serde_json::from_slice(&receipt).map_err(io::Error::other)?;
            expected.validate_metadata().map_err(io::Error::other)?;
            let capture = CapturedPendingTimers::decode_verified(
                &read_bounded(&cli.capture, CapturedPendingTimers::MAX_DURABLE_BYTES)?,
                &expected,
                &scope,
            )
            .map_err(io::Error::other)?;
            capture.retain_verified_new(&cli.output, &expected, &scope)
        }
        EvidenceKind::Supplemental => {
            let expected: SupplementalTimerReceipt =
                serde_json::from_slice(&receipt).map_err(io::Error::other)?;
            expected.validate_metadata().map_err(io::Error::other)?;
            let capture = CapturedSupplementalTimers::decode_verified(
                &read_bounded(&cli.capture, CapturedSupplementalTimers::MAX_DURABLE_BYTES)?,
                &expected,
                &scope,
            )
            .map_err(io::Error::other)?;
            capture.retain_verified_new(&cli.output, &expected, &scope)
        }
    }
}

fn main() -> io::Result<()> {
    retain(Cli::parse())
}

#[cfg(test)]
mod tests {
    use super::*;
    use apexes_backtest::timer_observations::TimerTurn;
    use apexes_core::Venue;
    use apexes_strategy::timer::TimerSchedule;
    use chrono::DateTime;

    #[test]
    fn bounded_export_input_refuses_fifo_socket_symlink_directory_and_oversize() {
        use std::os::unix::{fs::symlink, net::UnixListener};
        let dir = tempfile::tempdir().unwrap();
        let regular = dir.path().join("regular");
        std::fs::write(&regular, b"1234").unwrap();
        assert_eq!(read_bounded(&regular, 4).unwrap(), b"1234");
        assert!(read_bounded(&regular, 3).is_err());
        assert!(read_bounded(dir.path(), 4).is_err());
        let link = dir.path().join("link");
        symlink(&regular, &link).unwrap();
        assert!(read_bounded(&link, 4).is_err());
        let fifo = dir.path().join("fifo");
        assert!(
            std::process::Command::new("mkfifo")
                .arg(&fifo)
                .status()
                .unwrap()
                .success()
        );
        assert!(read_bounded(&fifo, 4).is_err());
        let socket = dir.path().join("sock");
        let _listener = UnixListener::bind(&socket).unwrap();
        assert!(read_bounded(&socket, 4).is_err());
        for (capture, receipt, scope) in [
            (&fifo, &regular, &regular),
            (&regular, &link, &regular),
            (&regular, &regular, &socket),
        ] {
            let output = dir.path().join("output");
            assert!(
                retain(Cli {
                    kind: EvidenceKind::Turns,
                    capture: capture.clone(),
                    receipt: receipt.clone(),
                    scope: scope.clone(),
                    output: output.clone()
                })
                .is_err()
            );
            assert!(!output.exists());
        }
    }

    fn pending_fixture() -> (Vec<(Venue, String)>, CapturedPendingTimers) {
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
        schedule.schedule(at(9)).unwrap();
        let pending = schedule.snapshot().unwrap();
        let receipt = TimerReceipt::build(at(0), 4, &scope, &turns).unwrap();
        let selected = PendingTimerReceipt::build(&receipt, &scope, &turns, &pending).unwrap();
        (
            scope,
            CapturedPendingTimers {
                version: 1,
                capture: CapturedTimerTurns { receipt, turns },
                pending,
                receipt: selected,
            },
        )
    }

    fn export_args(dir: &Path, kind: EvidenceKind) -> Cli {
        Cli {
            kind,
            capture: dir.join("capture.json"),
            receipt: dir.join("receipt.json"),
            scope: dir.join("scope.json"),
            output: dir.join("output.json"),
        }
    }

    #[test]
    fn metadata_preflight_refuses_invalid_receipts_before_capture_open() {
        let dir = tempfile::tempdir().unwrap();
        let (scope, evidence) = pending_fixture();
        let args = || export_args(dir.path(), EvidenceKind::Turns);
        std::fs::write(args().scope, serde_json::to_vec(&scope).unwrap()).unwrap();
        let mut receipt = evidence.capture.receipt.clone();
        receipt.capacity = 0;
        std::fs::write(args().receipt, serde_json::to_vec(&receipt).unwrap()).unwrap();
        assert!(retain(args()).unwrap_err().to_string().contains("receipt"));
        let mut pending = evidence.receipt.clone();
        pending.transcript_sha256 = "invalid".into();
        std::fs::write(args().receipt, serde_json::to_vec(&pending).unwrap()).unwrap();
        assert!(
            retain(export_args(dir.path(), EvidenceKind::Pending))
                .unwrap_err()
                .to_string()
                .contains("receipt")
        );
        let mut supplemental = SupplementalTimerReceipt::build(&evidence, &scope, &[]).unwrap();
        supplemental.version = 1;
        std::fs::write(args().receipt, serde_json::to_vec(&supplemental).unwrap()).unwrap();
        assert!(
            retain(export_args(dir.path(), EvidenceKind::Supplemental))
                .unwrap_err()
                .to_string()
                .contains("receipt")
        );
        assert!(!args().output.exists());
    }

    #[test]
    fn pending_export_preserves_schedule_and_refuses_wrong_receipt_and_kind() {
        let dir = tempfile::tempdir().unwrap();
        let args = || export_args(dir.path(), EvidenceKind::Pending);
        let (scope, evidence) = pending_fixture();
        let bytes = evidence.encode_durable(&scope).unwrap();
        std::fs::write(args().capture, &bytes).unwrap();
        std::fs::write(args().scope, serde_json::to_vec(&scope).unwrap()).unwrap();
        let mut wrong = evidence.receipt.clone();
        wrong.sha256 = "a".repeat(64);
        std::fs::write(args().receipt, serde_json::to_vec(&wrong).unwrap()).unwrap();
        assert!(retain(args()).is_err());
        assert!(!args().output.exists());
        std::fs::write(
            args().receipt,
            serde_json::to_vec(&evidence.receipt).unwrap(),
        )
        .unwrap();
        assert!(retain(export_args(dir.path(), EvidenceKind::Turns)).is_err());
        assert!(!args().output.exists());
        retain(args()).unwrap();
        assert_eq!(std::fs::read(args().output).unwrap(), bytes);
        assert!(retain(args()).is_err());
    }

    #[test]
    fn supplemental_export_preserves_empty_and_nonempty_prefixes_and_refuses_tamper() {
        use apexes_backtest::supplemental_timer_evidence::{
            SupplementalCallback, SupplementalCallbackRow,
        };
        use apexes_core::{Fill, FillId, OrderId, Side};
        use rust_decimal::Decimal;
        for nonempty in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let args = || export_args(dir.path(), EvidenceKind::Supplemental);
            let (scope, pending) = pending_fixture();
            let at = |s| DateTime::from_timestamp(s, 0).unwrap();
            let rows = if nonempty {
                vec![SupplementalCallbackRow {
                    ordinal: 1,
                    after_turn: 0,
                    at: at(1),
                    callback: SupplementalCallback::Fill {
                        fill: Fill {
                            id: FillId(uuid::Uuid::from_u128(2)),
                            order_id: OrderId(uuid::Uuid::from_u128(1)),
                            symbol: "BTCUSDT".into(),
                            venue: Venue::Binance,
                            side: Side::Buy,
                            price: Decimal::ONE,
                            quantity: Decimal::ONE,
                            fee: Decimal::ZERO,
                            fee_currency: None,
                            filled_at: at(0),
                            leverage: None,
                            margin_mode: None,
                        },
                        intent_id: Some(1),
                        parent_id: None,
                        parent_executed_quantity: None,
                    },
                }]
            } else {
                vec![]
            };
            let receipt = SupplementalTimerReceipt::build(&pending, &scope, &rows).unwrap();
            let evidence = CapturedSupplementalTimers {
                version: receipt.version,
                pending,
                rows,
                receipt,
            };
            let bytes = evidence.encode_durable(&scope).unwrap();
            std::fs::write(args().capture, &bytes).unwrap();
            std::fs::write(args().scope, serde_json::to_vec(&scope).unwrap()).unwrap();
            std::fs::write(
                args().receipt,
                serde_json::to_vec(&evidence.receipt).unwrap(),
            )
            .unwrap();
            let mut altered = bytes.clone();
            altered.push(b' ');
            std::fs::write(args().capture, altered).unwrap();
            assert!(retain(args()).is_err());
            assert!(!args().output.exists());
            std::fs::write(args().capture, &bytes).unwrap();
            assert!(retain(export_args(dir.path(), EvidenceKind::Pending)).is_err());
            assert!(!args().output.exists());
            retain(args()).unwrap();
            assert_eq!(std::fs::read(args().output).unwrap(), bytes);
            assert!(retain(args()).is_err());
        }
    }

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
            kind: EvidenceKind::Turns,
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
