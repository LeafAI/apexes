//! Offline retention of independently selected execution-free continuation
//! evidence. Never applies a checkpoint or starts a trading session.
use apexes_backtest::{
    continued_timer_capture::{ContinuedTimerCapture, ContinuedTimerOpening},
    supplemental_timer_evidence::{CapturedSupplementalTimers, SupplementalTimerReceipt},
};
use apexes_engine::evidence_input::{read_bounded_regular, read_observation_scope};
use apexes_strategy::checkpoint::CheckpointReceipt;
use clap::Parser;
use std::{io, path::PathBuf};

#[derive(Parser)]
struct Cli {
    /// Independently retained predecessor checkpoint receipt.
    #[arg(long)]
    predecessor: PathBuf,
    /// Independently retained predecessor supplemental receipt.
    #[arg(long)]
    previous_receipt: PathBuf,
    /// Canonical predecessor supplemental capture.
    #[arg(long)]
    previous: PathBuf,
    /// Independently chosen venue/symbol scope.
    #[arg(long)]
    scope: PathBuf,
    /// Canonical execution-free continuation capture.
    #[arg(long)]
    capture: PathBuf,
    /// Independently retained SHA-256 of the continuation bytes.
    #[arg(long)]
    expected_sha256: String,
    /// Exclusive new private file; never overwritten.
    #[arg(long)]
    output: PathBuf,
}

fn retain(cli: Cli) -> io::Result<()> {
    if cli.expected_sha256.len() != 64
        || !cli
            .expected_sha256
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    {
        return Err(io::Error::other("invalid selected continuation digest"));
    }
    let checkpoint: CheckpointReceipt =
        serde_json::from_slice(&read_bounded_regular(&cli.predecessor, 4096)?)
            .map_err(io::Error::other)?;
    checkpoint.validate_metadata().map_err(io::Error::other)?;
    let expected: SupplementalTimerReceipt =
        serde_json::from_slice(&read_bounded_regular(&cli.previous_receipt, 4096)?)
            .map_err(io::Error::other)?;
    expected.validate_metadata().map_err(io::Error::other)?;
    let scope = read_observation_scope(&cli.scope)?;
    let previous = CapturedSupplementalTimers::decode_verified(
        &read_bounded_regular(&cli.previous, CapturedSupplementalTimers::MAX_DURABLE_BYTES)?,
        &expected,
        &scope,
    )
    .map_err(io::Error::other)?;
    let opening = ContinuedTimerOpening {
        checkpoint: &checkpoint,
        expected: &expected,
        previous: &previous,
        scope: &scope,
    };
    opening.validate().map_err(io::Error::other)?;
    let capture = ContinuedTimerCapture::decode_verified(
        &read_bounded_regular(&cli.capture, ContinuedTimerCapture::MAX_DURABLE_BYTES)?,
        &cli.expected_sha256,
        &opening,
    )
    .map_err(io::Error::other)?;
    capture
        .retain_new(&cli.output, &opening)
        .map_err(io::Error::other)?;
    Ok(())
}

fn main() -> io::Result<()> {
    retain(Cli::parse())
}

#[cfg(test)]
mod tests {
    use super::*;
    use apexes_backtest::{
        observation_receipt::{
            CapturedObservations, CompletedObservation, ObservationClock, ObservationReceipt,
        },
        timer_continuation::TimerContinuationReceipt,
        timer_observations::{
            CapturedPendingTimers, CapturedTimerTurns, PendingTimerReceipt, TimerReceipt, TimerTurn,
        },
    };
    use apexes_core::{MarketEvent, TradeEvent, Venue};
    use apexes_strategy::{
        OrderIntent, Strategy, StrategyContext,
        checkpoint::{self, CheckpointError, StateCursor, StateIdentity},
        timer::TimerSchedule,
    };
    use chrono::{DateTime, Utc};
    use rust_decimal::Decimal;
    use sha2::{Digest, Sha256};
    use std::path::Path;

    fn at(s: i64) -> DateTime<Utc> {
        DateTime::from_timestamp(s, 0).unwrap()
    }
    fn scope() -> Vec<(Venue, String)> {
        vec![(Venue::Binance, "BTCUSDT".into())]
    }
    fn event(s: i64) -> MarketEvent {
        MarketEvent::Trade(TradeEvent {
            symbol: "BTCUSDT".into(),
            venue: Venue::Binance,
            price: Decimal::ONE,
            quantity: Decimal::ONE,
            side: None,
            trade_id: None,
            timestamp: at(s),
        })
    }
    struct Fixture;
    impl Strategy for Fixture {
        fn on_market_event(&mut self, _: &MarketEvent, _: &StrategyContext) -> Vec<OrderIntent> {
            vec![]
        }
        fn checkpoint_schema_version(&self) -> Option<u32> {
            Some(1)
        }
        fn checkpoint_payload(&self) -> Result<String, CheckpointError> {
            Ok("{}".into())
        }
    }
    fn checkpoint_at(ordinal: u64, seconds: i64) -> (CheckpointReceipt, Vec<u8>) {
        let identity = StateIdentity {
            strategy: "fixture".into(),
            revision: "v1".into(),
            config_sha256: "a".repeat(64),
            scope: "offline".into(),
            payload_version: 1,
        };
        let cursor = StateCursor {
            ordinal,
            observed_at: at(seconds),
        };
        let bytes = checkpoint::capture(&Fixture, identity.clone(), cursor).unwrap();
        (
            checkpoint::verify_checkpoint(&bytes, &identity, cursor).unwrap(),
            bytes,
        )
    }
    fn segment(schedule: &mut TimerSchedule, start: i64, end: i64) -> CapturedSupplementalTimers {
        let turns = vec![TimerTurn {
            ordinal: 1,
            observed_at: at(end),
            due: schedule.advance(at(end)).unwrap(),
            market: Some(event(end)),
        }];
        let receipt = TimerReceipt::build(at(start), 4, &scope(), &turns).unwrap();
        let pending = schedule.snapshot().unwrap();
        let selected = PendingTimerReceipt::build(&receipt, &scope(), &turns, &pending).unwrap();
        let pending = CapturedPendingTimers {
            version: 1,
            capture: CapturedTimerTurns { receipt, turns },
            pending,
            receipt: selected,
        };
        let receipt = SupplementalTimerReceipt::build(&pending, &scope(), &[]).unwrap();
        CapturedSupplementalTimers {
            version: receipt.version,
            pending,
            rows: vec![],
            receipt,
        }
    }
    fn fixture() -> (CapturedSupplementalTimers, ContinuedTimerCapture) {
        let mut schedule = TimerSchedule::new(at(0), 4).unwrap();
        schedule.schedule(at(3)).unwrap();
        let previous = segment(&mut schedule, 0, 2);
        let timers = segment(&mut schedule, 2, 4);
        let (predecessor, _) = checkpoint_at(1, 2);
        let (closing, envelope) = checkpoint_at(2, 4);
        let records = vec![CompletedObservation {
            cursor: closing.cursor,
            event: event(4),
        }];
        let receipt = ObservationReceipt::build(
            predecessor.cursor,
            closing.cursor,
            ObservationClock::ConsumerUtc,
            &scope(),
            &records,
        )
        .unwrap();
        let market = CapturedObservations {
            receipt,
            scope: scope(),
            records,
            registered_risk: None,
            market_monitor_unqualified: false,
            margin_monitor_unqualified: false,
            market_monitor: None,
            margin_tiers: None,
            funding_settlements: None,
            ledger: Some(apexes_backtest::ledger_evidence::LedgerEvidence {
                version: 1,
                scope: scope(),
                balances: vec![],
                positions: vec![],
                realized_pnl: vec![],
                fee_valuation: Some(apexes_backtest::fee_evidence::FeeValuationEvidence {
                    version: 1,
                    accounts: vec![],
                    prices: vec![],
                    decisions: Some(vec![]),
                }),
            }),
            opening_ledger: None,
            fill_observation_prefixes: Some(vec![]),
            opening_risk: None,
            closing_risk_captured_at: None,
            equity_observations: None,
            order_acceptances: None,
            risk_fill_observations: None,
            margin_ticks: None,
        };
        let link = TimerContinuationReceipt::build(&previous, &timers, &scope()).unwrap();
        (
            previous,
            ContinuedTimerCapture {
                predecessor,
                closing,
                envelope,
                market,
                timers,
                link,
            },
        )
    }
    fn args(dir: &Path, digest: &str) -> Cli {
        Cli {
            predecessor: dir.join("predecessor"),
            previous_receipt: dir.join("receipt"),
            previous: dir.join("previous"),
            scope: dir.join("scope"),
            capture: dir.join("capture"),
            expected_sha256: digest.into(),
            output: dir.join("output"),
        }
    }
    fn write_fixture(dir: &Path) -> (Vec<u8>, String) {
        let (previous, capture) = fixture();
        let scope = scope();
        let opening = ContinuedTimerOpening {
            checkpoint: &capture.predecessor,
            expected: &previous.receipt,
            previous: &previous,
            scope: &scope,
        };
        let bytes = capture.encode_durable(&opening).unwrap();
        let digest = format!("{:x}", Sha256::digest(&bytes));
        let cli = args(dir, &digest);
        std::fs::write(
            cli.predecessor,
            serde_json::to_vec(&capture.predecessor).unwrap(),
        )
        .unwrap();
        std::fs::write(
            cli.previous_receipt,
            serde_json::to_vec(&previous.receipt).unwrap(),
        )
        .unwrap();
        std::fs::write(cli.previous, previous.encode_durable(&scope).unwrap()).unwrap();
        std::fs::write(cli.scope, serde_json::to_vec(&scope).unwrap()).unwrap();
        std::fs::write(cli.capture, &bytes).unwrap();
        (bytes, digest)
    }
    #[test]
    fn exports_exact_continuation_without_overwrite() {
        let dir = tempfile::tempdir().unwrap();
        let (bytes, digest) = write_fixture(dir.path());
        retain(args(dir.path(), &digest)).unwrap();
        assert_eq!(
            std::fs::read(args(dir.path(), &digest).output).unwrap(),
            bytes
        );
        assert!(retain(args(dir.path(), &digest)).is_err());
        assert_eq!(
            std::fs::read(args(dir.path(), &digest).capture).unwrap(),
            bytes
        );
    }
    #[test]
    fn independently_selected_predecessor_receipt_scope_and_digest_are_required() {
        let dir = tempfile::tempdir().unwrap();
        let (_, digest) = write_fixture(dir.path());
        let cli = || args(dir.path(), &digest);
        assert!(retain(args(dir.path(), &"b".repeat(64))).is_err());
        assert!(!cli().output.exists());
        let original = std::fs::read(cli().predecessor).unwrap();
        let mut wrong: CheckpointReceipt = serde_json::from_slice(&original).unwrap();
        wrong.envelope_sha256 = "c".repeat(64);
        std::fs::write(cli().predecessor, serde_json::to_vec(&wrong).unwrap()).unwrap();
        assert!(retain(cli()).is_err());
        std::fs::write(cli().predecessor, original).unwrap();
        let original = std::fs::read(cli().previous_receipt).unwrap();
        let mut wrong: SupplementalTimerReceipt = serde_json::from_slice(&original).unwrap();
        wrong.sha256 = "d".repeat(64);
        std::fs::write(cli().previous_receipt, serde_json::to_vec(&wrong).unwrap()).unwrap();
        assert!(retain(cli()).is_err());
        std::fs::write(cli().previous_receipt, original).unwrap();
        std::fs::write(
            cli().scope,
            serde_json::to_vec(&vec![(Venue::Binance, "ETHUSDT")]).unwrap(),
        )
        .unwrap();
        assert!(retain(cli()).is_err());
        assert!(!cli().output.exists());
    }
    #[test]
    fn continuation_export_refuses_inconsistent_opening_before_capture_access() {
        let dir = tempfile::tempdir().unwrap();
        let (_, digest) = write_fixture(dir.path());
        let cli = args(dir.path(), &digest);
        let (checkpoint, _) = checkpoint_at(1, 3);
        std::fs::write(&cli.predecessor, serde_json::to_vec(&checkpoint).unwrap()).unwrap();
        std::fs::remove_file(&cli.capture).unwrap();
        assert!(
            retain(args(dir.path(), &digest))
                .unwrap_err()
                .to_string()
                .contains("opening schedule or clock mismatch")
        );
        assert!(!cli.output.exists());
    }

    #[test]
    fn continuation_export_rejects_noncanonical_and_unsafe_inputs() {
        let dir = tempfile::tempdir().unwrap();
        let (mut bytes, digest) = write_fixture(dir.path());
        let cli = || args(dir.path(), &digest);
        bytes.push(b' ');
        std::fs::write(cli().capture, &bytes).unwrap();
        let changed_digest = format!("{:x}", Sha256::digest(&bytes));
        assert!(retain(args(dir.path(), &changed_digest)).is_err());
        assert!(!cli().output.exists());
        std::fs::remove_file(cli().capture).unwrap();
        assert!(
            std::process::Command::new("mkfifo")
                .arg(cli().capture)
                .status()
                .unwrap()
                .success()
        );
        assert!(retain(cli()).is_err());
        std::fs::remove_file(cli().capture).unwrap();
        std::os::unix::fs::symlink(cli().previous, cli().capture).unwrap();
        assert!(retain(cli()).is_err());
        assert!(!cli().output.exists());
        assert!(
            retain(args(dir.path(), "invalid"))
                .unwrap_err()
                .to_string()
                .contains("digest")
        );
    }
    #[test]
    fn detached_verifier_refuses_execution_bearing_opening_even_with_valid_link() {
        use apexes_backtest::supplemental_timer_evidence::{
            SupplementalCallback, SupplementalCallbackRow,
        };
        use apexes_core::{Fill, FillId, OrderId, Side};
        let (mut previous, mut capture) = fixture();
        let scope = scope();
        previous.rows = vec![SupplementalCallbackRow {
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
        }];
        previous.receipt =
            SupplementalTimerReceipt::build(&previous.pending, &scope, &previous.rows).unwrap();
        previous.version = previous.receipt.version;
        capture.link = TimerContinuationReceipt::build(&previous, &capture.timers, &scope).unwrap();
        let opening = ContinuedTimerOpening {
            checkpoint: &capture.predecessor,
            expected: &previous.receipt,
            previous: &previous,
            scope: &scope,
        };
        assert!(
            capture
                .verify(&opening)
                .unwrap_err()
                .to_string()
                .contains("execution-bearing opening")
        );
        let bytes = serde_json::to_vec(&capture).unwrap();
        let digest = format!("{:x}", Sha256::digest(&bytes));
        assert!(ContinuedTimerCapture::decode_verified(&bytes, &digest, &opening).is_err());
    }

    #[test]
    fn detached_verifier_rejects_malformed_predecessor_even_when_both_receipts_agree() {
        let (previous, mut capture) = fixture();
        let scope = scope();
        capture.predecessor.envelope_sha256 = "not-a-digest".into();
        let opening = ContinuedTimerOpening {
            checkpoint: &capture.predecessor,
            expected: &previous.receipt,
            previous: &previous,
            scope: &scope,
        };
        assert!(capture.verify(&opening).is_err());
    }
    #[test]
    fn detached_verifier_refuses_unqualified_policy_even_with_matching_digest() {
        for margin in [false, true] {
            let (previous, mut capture) = fixture();
            let scope = scope();
            capture.market.margin_monitor_unqualified = margin;
            capture.market.market_monitor_unqualified = !margin;
            // The market codec alone accepts these legacy unqualified flags.
            assert!(capture.market.encode_durable().is_ok());
            let opening = ContinuedTimerOpening {
                checkpoint: &capture.predecessor,
                expected: &previous.receipt,
                previous: &previous,
                scope: &scope,
            };
            let bytes = serde_json::to_vec(&capture).unwrap();
            let digest = format!("{:x}", Sha256::digest(&bytes));
            assert!(
                ContinuedTimerCapture::decode_verified(&bytes, &digest, &opening)
                    .unwrap_err()
                    .to_string()
                    .contains("unsupported diagnostic policy")
            );
        }
    }
}
