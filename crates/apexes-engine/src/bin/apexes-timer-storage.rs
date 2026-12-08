//! Explicit offline-to-storage publication and read-only timer evidence export.
//! No engine launch, venue connection, callback replay or recovery authority.
use apexes_backtest::supplemental_timer_evidence::{
    CapturedSupplementalTimers, SupplementalTimerReceipt,
};
use apexes_backtest::timer_observations::{
    CapturedPendingTimers, CapturedTimerTurns, PendingTimerReceipt, TimerReceipt,
};
use apexes_core::Venue;
use apexes_engine::evidence_input::{read_bounded_regular, read_observation_scope};
use apexes_storage::timer_evidence_archive::{
    TimerEvidenceArchive, TimerEvidenceRecord, TimerPublishOutcome,
};
use clap::{Args, Parser, Subcommand, ValueEnum};
use serde::Serialize;
use sha2::{Digest, Sha256};
use std::{
    io,
    path::{Path, PathBuf},
};

const PASSWORD: &str = "APEXES_TIMER_ARCHIVE_PASSWORD";

#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
enum Kind {
    Turns,
    Pending,
    Supplemental,
}

impl Kind {
    fn label(self) -> &'static str {
        match self {
            Self::Turns => "turns",
            Self::Pending => "pending",
            Self::Supplemental => "supplemental",
        }
    }
}

#[derive(Args)]
struct Destination {
    #[arg(long)]
    clickhouse_url: String,
    #[arg(long)]
    database: String,
    #[arg(long)]
    user: String,
}

impl Destination {
    fn validate(&self) -> io::Result<()> {
        let url = url::Url::parse(&self.clickhouse_url)
            .map_err(|_| invalid("invalid archive endpoint"))?;
        // The current workspace ClickHouse client has no TLS connector.
        // Refuse all nonlocal routes instead of silently downgrading HTTPS.
        if url.scheme() != "http"
            || !matches!(url.host_str(), Some("127.0.0.1" | "[::1]"))
            || !url.username().is_empty()
            || url.password().is_some()
            || url.path() != "/"
            || url.query().is_some()
            || url.fragment().is_some()
        {
            return Err(invalid(
                "archive requires an explicit literal HTTP loopback endpoint",
            ));
        }
        for value in [&self.database, &self.user] {
            if value.is_empty()
                || value.len() > 64
                || !value
                    .bytes()
                    .all(|c| c.is_ascii_alphanumeric() || c == b'_')
            {
                return Err(invalid("invalid archive database or login"));
            }
        }
        Ok(())
    }

    fn open(&self, readonly: bool) -> io::Result<TimerEvidenceArchive> {
        self.validate()?;
        // Never take credentials from URL, argv, generic environment names,
        // or the source account. An explicitly configured empty password
        // is permitted for an isolated test service.
        let password =
            std::env::var(PASSWORD).map_err(|_| invalid("missing dedicated archive password"))?;
        Ok(TimerEvidenceArchive::open(
            &self.clickhouse_url,
            &self.database,
            &self.user,
            &password,
            readonly,
        ))
    }
}

#[derive(Args)]
struct Selection {
    #[arg(long, value_enum)]
    kind: Kind,
    #[arg(long)]
    session: String,
    #[arg(long)]
    receipt: PathBuf,
    /// Independently selected SHA-256 of the exact receipt file.
    #[arg(long)]
    receipt_sha256: String,
    #[arg(long)]
    scope: PathBuf,
}

#[derive(Subcommand)]
enum Action {
    /// Explicit administrator-only table provisioning.
    Provision {
        #[arg(long)]
        confirm: String,
    },
    /// Verify a local evidence file and publish exact canonical bytes.
    Publish {
        #[command(flatten)]
        selection: Selection,
        #[arg(long)]
        capture: PathBuf,
        #[arg(long)]
        confirm: String,
    },
    /// Read an exact selected record, reverify and retain a fresh file.
    Export {
        #[command(flatten)]
        selection: Selection,
        #[arg(long)]
        output: PathBuf,
    },
}

#[derive(Parser)]
#[command(about = "Selected timer evidence storage, never managed recovery")]
struct Cli {
    #[command(flatten)]
    destination: Destination,
    #[command(subcommand)]
    action: Action,
}

fn invalid(reason: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, reason)
}

enum Expected {
    Turns(TimerReceipt),
    Pending(PendingTimerReceipt),
    Supplemental(SupplementalTimerReceipt),
}

impl Expected {
    fn digest(&self) -> &str {
        match self {
            Self::Turns(r) => &r.sha256,
            Self::Pending(r) => &r.sha256,
            Self::Supplemental(r) => &r.sha256,
        }
    }

    fn limit(&self) -> usize {
        match self {
            Self::Turns(_) => CapturedTimerTurns::MAX_DURABLE_BYTES,
            Self::Pending(_) => CapturedPendingTimers::MAX_DURABLE_BYTES,
            Self::Supplemental(_) => CapturedSupplementalTimers::MAX_DURABLE_BYTES,
        }
    }

    fn decode(&self, bytes: &[u8], scope: &[(Venue, String)]) -> io::Result<Verified> {
        match self {
            Self::Turns(r) => {
                CapturedTimerTurns::decode_verified(bytes, r, scope).map(Verified::Turns)
            }
            Self::Pending(r) => {
                CapturedPendingTimers::decode_verified(bytes, r, scope).map(Verified::Pending)
            }
            Self::Supplemental(r) => CapturedSupplementalTimers::decode_verified(bytes, r, scope)
                .map(Verified::Supplemental),
        }
        .map_err(|_| invalid("timer evidence verification refused"))
    }
}

enum Verified {
    Turns(CapturedTimerTurns),
    Pending(CapturedPendingTimers),
    Supplemental(CapturedSupplementalTimers),
}

impl Verified {
    fn retain(self, expected: &Expected, scope: &[(Venue, String)], path: &Path) -> io::Result<()> {
        match (self, expected) {
            (Self::Turns(c), Expected::Turns(r)) => c.retain_verified_new(path, r, scope),
            (Self::Pending(c), Expected::Pending(r)) => c.retain_verified_new(path, r, scope),
            (Self::Supplemental(c), Expected::Supplemental(r)) => {
                c.retain_verified_new(path, r, scope)
            }
            _ => Err(invalid("timer evidence kind mismatch")),
        }
    }
}

struct Selected {
    session: String,
    kind: Kind,
    expected: Expected,
    scope: Vec<(Venue, String)>,
}

impl Selected {
    fn load(selection: Selection) -> io::Result<Self> {
        let raw = read_bounded_regular(&selection.receipt, 4096)
            .map_err(|_| invalid("cannot read selected receipt"))?;
        if format!("{:x}", Sha256::digest(&raw)) != selection.receipt_sha256 {
            return Err(invalid("selected receipt file digest mismatch"));
        }
        let expected = match selection.kind {
            Kind::Turns => {
                let receipt: TimerReceipt =
                    serde_json::from_slice(&raw).map_err(|_| invalid("invalid turns receipt"))?;
                receipt
                    .validate_metadata()
                    .map_err(|_| invalid("invalid turns receipt"))?;
                Expected::Turns(receipt)
            }
            Kind::Pending => {
                let receipt: PendingTimerReceipt =
                    serde_json::from_slice(&raw).map_err(|_| invalid("invalid pending receipt"))?;
                receipt
                    .validate_metadata()
                    .map_err(|_| invalid("invalid pending receipt"))?;
                Expected::Pending(receipt)
            }
            Kind::Supplemental => {
                let receipt: SupplementalTimerReceipt = serde_json::from_slice(&raw)
                    .map_err(|_| invalid("invalid supplemental receipt"))?;
                receipt
                    .validate_metadata()
                    .map_err(|_| invalid("invalid supplemental receipt"))?;
                Expected::Supplemental(receipt)
            }
        };
        let scope = read_observation_scope(&selection.scope)?;
        let selected = Self {
            session: selection.session,
            kind: selection.kind,
            expected,
            scope,
        };
        // Storage validates the same identity before any I/O.
        selected
            .record("{}".into())
            .validate()
            .map_err(io::Error::other)?;
        Ok(selected)
    }

    fn record(&self, capture_json: String) -> TimerEvidenceRecord {
        TimerEvidenceRecord {
            session_id: self.session.clone(),
            evidence_kind: self.kind.label().into(),
            receipt_sha256: self.expected.digest().into(),
            capture_json,
        }
    }

    fn read_local(&self, path: &Path) -> io::Result<TimerEvidenceRecord> {
        let bytes = read_bounded_regular(path, self.expected.limit())
            .map_err(|_| invalid("cannot read selected timer capture"))?;
        self.expected.decode(&bytes, &self.scope)?;
        let record =
            self.record(String::from_utf8(bytes).map_err(|_| invalid("invalid capture encoding"))?);
        record.validate().map_err(io::Error::other)?;
        Ok(record)
    }

    fn retain(&self, row: TimerEvidenceRecord, path: &Path) -> io::Result<()> {
        row.validate().map_err(io::Error::other)?;
        if row.session_id != self.session
            || row.evidence_kind != self.kind.label()
            || row.receipt_sha256 != self.expected.digest()
        {
            return Err(invalid("archive identity or selected receipt differs"));
        }
        self.expected
            .decode(row.capture_json.as_bytes(), &self.scope)?
            .retain(&self.expected, &self.scope, path)
    }
}

#[derive(Serialize)]
struct Report<'a> {
    version: u32,
    session_id: &'a str,
    evidence_kind: &'a str,
    receipt_sha256: &'a str,
    outcome: &'a str,
    recovery_authorized: bool,
    trading_authorized: bool,
}

fn report(selected: &Selected, outcome: &str) -> io::Result<()> {
    let report = Report {
        version: 1,
        session_id: &selected.session,
        evidence_kind: selected.kind.label(),
        receipt_sha256: selected.expected.digest(),
        outcome,
        recovery_authorized: false,
        trading_authorized: false,
    };
    println!(
        "{}",
        serde_json::to_string(&report).map_err(io::Error::other)?
    );
    Ok(())
}

async fn execute(cli: Cli) -> io::Result<()> {
    match cli.action {
        Action::Provision { confirm } => {
            if confirm != "provision-timer-evidence-archive" {
                return Err(invalid("explicit provision confirmation required"));
            }
            cli.destination
                .open(false)?
                .provision()
                .await
                .map_err(io::Error::other)
        }
        Action::Publish {
            selection,
            capture,
            confirm,
        } => {
            if confirm != "publish-selected-timer-evidence" {
                return Err(invalid("explicit publication confirmation required"));
            }
            let selected = Selected::load(selection)?;
            let row = selected.read_local(&capture)?;
            let outcome = cli
                .destination
                .open(false)?
                .publish(&row)
                .await
                .map_err(io::Error::other)?;
            report(
                &selected,
                match outcome {
                    TimerPublishOutcome::Inserted => "inserted",
                    TimerPublishOutcome::AlreadyPresent => "already_present",
                },
            )
        }
        Action::Export { selection, output } => {
            let selected = Selected::load(selection)?;
            if output.symlink_metadata().is_ok() {
                return Err(invalid("output already exists"));
            }
            let row = cli
                .destination
                .open(true)?
                .read(&selected.session, selected.kind.label())
                .await
                .map_err(io::Error::other)?
                .ok_or_else(|| invalid("selected archive record absent"))?;
            selected.retain(row, &output)?;
            report(&selected, "exported")
        }
    }
}

#[tokio::main]
async fn main() -> std::process::ExitCode {
    // Never dump arbitrary ClickHouse errors, paths, payloads or credentials.
    match tokio::time::timeout(std::time::Duration::from_secs(90), execute(Cli::parse())).await {
        Ok(Ok(())) => std::process::ExitCode::SUCCESS,
        _ => {
            eprintln!(
                "Timer evidence archive refused; inspect selection, authorization and storage state"
            );
            std::process::ExitCode::FAILURE
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use apexes_backtest::timer_observations::TimerTurn;
    use apexes_strategy::timer::TimerSchedule;
    use chrono::DateTime;

    fn fixture(kind: Kind) -> (tempfile::TempDir, Selection, PathBuf) {
        let directory = tempfile::tempdir().unwrap();
        let scope = vec![(Venue::Binance, "BTCUSDT".to_owned())];
        let at = |s| DateTime::from_timestamp(s, 0).unwrap();
        let mut schedule = TimerSchedule::new(at(0), 2).unwrap();
        schedule.schedule(at(1)).unwrap();
        let turns = vec![TimerTurn {
            ordinal: 1,
            observed_at: at(2),
            due: schedule.advance(at(2)).unwrap(),
            market: None,
        }];
        schedule.schedule(at(5)).unwrap();
        let receipt = TimerReceipt::build(at(0), 2, &scope, &turns).unwrap();
        let pending = schedule.snapshot().unwrap();
        let pending_receipt =
            PendingTimerReceipt::build(&receipt, &scope, &turns, &pending).unwrap();
        let capture = CapturedPendingTimers {
            version: 1,
            capture: CapturedTimerTurns { receipt, turns },
            pending,
            receipt: pending_receipt,
        };
        let (raw, bytes) = match kind {
            Kind::Turns => (
                serde_json::to_vec(&capture.capture.receipt).unwrap(),
                capture.capture.encode_durable(&scope).unwrap(),
            ),
            Kind::Pending => (
                serde_json::to_vec(&capture.receipt).unwrap(),
                capture.encode_durable(&scope).unwrap(),
            ),
            Kind::Supplemental => {
                let receipt = SupplementalTimerReceipt::build(&capture, &scope, &[]).unwrap();
                let supplemental = CapturedSupplementalTimers {
                    version: receipt.version,
                    pending: capture,
                    rows: vec![],
                    receipt,
                };
                (
                    serde_json::to_vec(&supplemental.receipt).unwrap(),
                    supplemental.encode_durable(&scope).unwrap(),
                )
            }
        };
        let receipt = directory.path().join("receipt.json");
        let scope_path = directory.path().join("scope.json");
        let capture = directory.path().join("capture.json");
        std::fs::write(&receipt, &raw).unwrap();
        std::fs::write(&scope_path, serde_json::to_vec(&scope).unwrap()).unwrap();
        std::fs::write(&capture, bytes).unwrap();
        (
            directory,
            Selection {
                kind,
                session: "timer-test".into(),
                receipt,
                receipt_sha256: format!("{:x}", Sha256::digest(raw)),
                scope: scope_path,
            },
            capture,
        )
    }

    #[test]
    fn exact_three_kinds_round_trip_without_network() {
        for kind in [Kind::Turns, Kind::Pending, Kind::Supplemental] {
            let (dir, selection, capture) = fixture(kind);
            let selected = Selected::load(selection).unwrap();
            let row = selected.read_local(&capture).unwrap();
            let output = dir.path().join("output.json");
            selected.retain(row.clone(), &output).unwrap();
            assert_eq!(
                std::fs::read(&capture).unwrap(),
                std::fs::read(&output).unwrap()
            );
            assert!(selected.retain(row, &output).is_err());
        }
    }

    #[test]
    fn changed_capture_identity_or_scope_never_exports() {
        let (dir, selection, capture) = fixture(Kind::Pending);
        let selected = Selected::load(selection).unwrap();
        let row = selected.read_local(&capture).unwrap();
        let output = dir.path().join("output.json");
        let mut changed = row.clone();
        changed.receipt_sha256 = "f".repeat(64);
        assert!(selected.retain(changed, &output).is_err());
        let mut changed = row.clone();
        changed.session_id = "other".into();
        assert!(selected.retain(changed, &output).is_err());
        let mut changed = row.clone();
        changed.evidence_kind = "turns".into();
        assert!(selected.retain(changed, &output).is_err());
        let mut changed = row;
        changed.capture_json.push(' ');
        assert!(selected.retain(changed, &output).is_err());
        assert!(!output.exists());
    }

    #[test]
    fn receipt_file_pin_and_kind_are_independent() {
        let (_dir, mut selection, _) = fixture(Kind::Pending);
        selection.receipt_sha256 = "f".repeat(64);
        assert!(Selected::load(selection).is_err());
        let (_dir, mut selection, _) = fixture(Kind::Pending);
        selection.kind = Kind::Turns;
        assert!(Selected::load(selection).is_err());
    }

    #[test]
    fn endpoint_rejects_ambient_routing_or_credentials() {
        for url in [
            "http://remote.example.invalid:8123",
            "http://localhost:8123",
            "https://127.0.0.1:8123",
            "https://example.invalid",
            "ftp://127.0.0.1",
            "http://user:pass@localhost:8123",
            "https://example.invalid/?database=other",
            "https://example.invalid/path",
            "https://example.invalid/#fragment",
        ] {
            let destination = Destination {
                clickhouse_url: url.into(),
                database: "apexes".into(),
                user: "default".into(),
            };
            assert!(destination.validate().is_err(), "{url}");
        }
        for url in ["http://127.0.0.1:8123", "http://[::1]:8123"] {
            let destination = Destination {
                clickhouse_url: url.into(),
                database: "apexes".into(),
                user: "default".into(),
            };
            assert!(destination.validate().is_ok(), "{url}");
        }
    }
}
