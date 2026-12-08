//! Offline independent review of a completed fresh-paper timer capture.
//! Neither execution nor storage/recovery authority is acquired.
use apexes_backtest::{
    observation_receipt::ObservationReceipt,
    timer_observations::{CapturedPendingTimers, PendingTimerReceipt},
};
use apexes_core::{Venue, binance_network::BinanceNetwork};
use apexes_engine::evidence_input::read_bounded_regular;
use clap::Parser;
mod paper_timer_common;
mod paper_timer_quiet_replay;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    io,
    path::{Path, PathBuf},
};

#[derive(Parser)]
#[command(about = "Offline selected fresh-paper timer evidence review; never recovery")]
struct Cli {
    #[arg(long)]
    capture_dir: PathBuf,
    /// Independently retained SHA-256 of the completed manifest file.
    #[arg(long)]
    manifest_sha256: String,
    #[arg(long)]
    config_sha256: String,
    #[arg(long)]
    source_sha256: String,
    #[arg(long)]
    scope_sha256: String,
    #[arg(long)]
    receipt_sha256: String,
    /// Independently retained original producer config (with --source).
    #[arg(long, requires = "source")]
    config: Option<PathBuf>,
    /// Independently retained original Drift source (with --config).
    #[arg(long, requires = "config")]
    source: Option<PathBuf>,
    /// Explicitly replay the isolated timer hooks of a quiet-only capture.
    #[arg(long, requires_all = ["config", "source"])]
    qualify_quiet_replay: bool,
    /// Optional exact bytes exported by the separate read-only archive operator.
    #[arg(long, requires_all = ["archive_report", "archive_report_sha256", "session"])]
    exported_capture: Option<PathBuf>,
    #[arg(long, requires = "exported_capture")]
    archive_report: Option<PathBuf>,
    #[arg(long, requires = "exported_capture")]
    archive_report_sha256: Option<String>,
    #[arg(long, requires = "exported_capture")]
    session: Option<String>,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Manifest {
    version: u32,
    kind: String,
    network: BinanceNetwork,
    config_sha256: String,
    source_sha256: String,
    receipt_sha256: String,
    files: BTreeMap<String, String>,
    real_execution: bool,
    recovery_authorized: bool,
    upstream_coverage_attested: bool,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct ArchiveReport {
    version: u32,
    session_id: String,
    evidence_kind: String,
    receipt_sha256: String,
    outcome: String,
    recovery_authorized: bool,
    trading_authorized: bool,
}

#[derive(Debug, Serialize)]
struct Review {
    version: u32,
    kind: &'static str,
    manifest_sha256: String,
    config_sha256: String,
    source_sha256: String,
    scope_sha256: String,
    receipt_file_sha256: String,
    logical_receipt_sha256: String,
    pending_sha256: String,
    observations: usize,
    selected_input_bytes_verified: bool,
    quiet_timer_replay_verified: bool,
    archive_session: Option<String>,
    archive_report_sha256: Option<String>,
    archive_bytes_match: bool,
    real_execution: bool,
    recovery_authorized: bool,
    upstream_coverage_attested: bool,
    external_custody_attested: bool,
}

fn invalid(reason: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, reason)
}

fn digest(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

fn valid_pin(pin: &str) -> bool {
    pin.len() == 64
        && pin
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

fn read_pin(path: &Path, pin: &str, limit: usize) -> io::Result<Vec<u8>> {
    if !valid_pin(pin) {
        return Err(invalid("invalid selected digest"));
    }
    let bytes = read_bounded_regular(path, limit)?;
    if digest(&bytes) != pin {
        return Err(invalid("selected file digest mismatch"));
    }
    Ok(bytes)
}

fn file_pin<'a>(manifest: &'a Manifest, name: &str) -> io::Result<&'a str> {
    manifest
        .files
        .get(name)
        .map(String::as_str)
        .filter(|pin| valid_pin(pin))
        .ok_or_else(|| invalid("manifest file selection missing or invalid"))
}

fn valid_session(session: &str) -> bool {
    !session.is_empty()
        && session.len() <= 64
        && session
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
}

fn review(cli: Cli) -> io::Result<Review> {
    for pin in [
        &cli.manifest_sha256,
        &cli.config_sha256,
        &cli.source_sha256,
        &cli.scope_sha256,
        &cli.receipt_sha256,
    ] {
        if !valid_pin(pin) {
            return Err(invalid("invalid independent digest"));
        }
    }
    let manifest_bytes = read_pin(
        &cli.capture_dir.join("manifest.json"),
        &cli.manifest_sha256,
        16 * 1024,
    )?;
    let manifest: Manifest = serde_json::from_slice(&manifest_bytes).map_err(io::Error::other)?;
    if serde_json::to_vec(&manifest).map_err(io::Error::other)? != manifest_bytes {
        return Err(invalid("noncanonical manifest"));
    }
    if manifest.version != 1
        || manifest.kind != "fresh_paper_timer_capture"
        || manifest.network != BinanceNetwork::Testnet
        || manifest.config_sha256 != cli.config_sha256
        || manifest.source_sha256 != cli.source_sha256
        || !valid_pin(&manifest.receipt_sha256)
        || manifest.real_execution
        || manifest.recovery_authorized
        || manifest.upstream_coverage_attested
        || manifest.files.len() != 3
        || file_pin(&manifest, "scope.json")? != cli.scope_sha256
        || file_pin(&manifest, "receipt.json")? != cli.receipt_sha256
    {
        return Err(invalid("manifest does not match independent selection"));
    }

    // Decode the exact bytes just hashed, not a second pathname read.
    let scope: Vec<(Venue, String)> = serde_json::from_slice(&read_pin(
        &cli.capture_dir.join("scope.json"),
        &cli.scope_sha256,
        128 * 1024,
    )?)
    .map_err(io::Error::other)?;
    ObservationReceipt::validate_scope(&scope).map_err(io::Error::other)?;
    if scope.len() > 16
        || scope.iter().any(|(venue, symbol)| {
            *venue != Venue::Binance
                || symbol.is_empty()
                || symbol.len() > 32
                || !symbol
                    .bytes()
                    .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit())
        })
    {
        return Err(invalid("unsupported selected Spot scope"));
    }
    let receipt: PendingTimerReceipt = serde_json::from_slice(&read_pin(
        &cli.capture_dir.join("receipt.json"),
        &cli.receipt_sha256,
        4096,
    )?)
    .map_err(io::Error::other)?;
    receipt.validate_metadata().map_err(io::Error::other)?;
    if receipt.sha256 != manifest.receipt_sha256 {
        return Err(invalid("logical receipt differs from manifest"));
    }

    let pending_sha256 = file_pin(&manifest, "pending.json")?.to_owned();
    let pending = read_pin(
        &cli.capture_dir.join("pending.json"),
        &pending_sha256,
        CapturedPendingTimers::MAX_DURABLE_BYTES,
    )?;
    let capture = CapturedPendingTimers::decode_verified(&pending, &receipt, &scope)
        .map_err(|_| invalid("canonical pending timer evidence refused"))?;
    let observations = capture.capture.turns.len();
    drop(pending);

    let (archive_session, archive_report_sha256) = match (
        cli.exported_capture,
        cli.archive_report,
        cli.archive_report_sha256,
        cli.session,
    ) {
        (None, None, None, None) => (None, None),
        (Some(export), Some(report_path), Some(report_pin), Some(session)) => {
            if !valid_session(&session) {
                return Err(invalid("invalid selected archive session"));
            }
            let report: ArchiveReport =
                serde_json::from_slice(&read_pin(&report_path, &report_pin, 4096)?)
                    .map_err(io::Error::other)?;
            if report.version != 1
                || report.session_id != session
                || report.evidence_kind != "pending"
                || report.receipt_sha256 != receipt.sha256
                || report.outcome != "exported"
                || report.recovery_authorized
                || report.trading_authorized
            {
                return Err(invalid("archive report differs from selection"));
            }
            // The verified original and export must have identical exact bytes
            // (not just matching logical receipt or parsed JSON).
            read_pin(
                &export,
                &pending_sha256,
                CapturedPendingTimers::MAX_DURABLE_BYTES,
            )?;
            (Some(session), Some(report_pin))
        }
        _ => return Err(invalid("incomplete archive selection")),
    };
    let (selected_input_bytes_verified, quiet_timer_replay_verified) =
        paper_timer_quiet_replay::verify(
            &cli.config,
            &cli.source,
            &cli.config_sha256,
            &cli.source_sha256,
            &scope,
            &capture,
            cli.qualify_quiet_replay,
        )?;
    Ok(Review {
        version: 1,
        kind: "fresh_paper_timer_review",
        manifest_sha256: cli.manifest_sha256,
        config_sha256: cli.config_sha256,
        source_sha256: cli.source_sha256,
        scope_sha256: cli.scope_sha256,
        receipt_file_sha256: cli.receipt_sha256,
        logical_receipt_sha256: receipt.sha256,
        pending_sha256,
        observations,
        selected_input_bytes_verified,
        quiet_timer_replay_verified,
        archive_bytes_match: archive_session.is_some(),
        archive_session,
        archive_report_sha256,
        real_execution: false,
        recovery_authorized: false,
        upstream_coverage_attested: false,
        external_custody_attested: false,
    })
}

fn main() -> std::process::ExitCode {
    match review(Cli::parse()) {
        Ok(report) => {
            println!(
                "{}",
                serde_json::to_string(&report).expect("review serializable")
            );
            std::process::ExitCode::SUCCESS
        }
        Err(_) => {
            eprintln!("Fresh paper timer review refused; inspect independent selections and files");
            std::process::ExitCode::FAILURE
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use apexes_backtest::timer_observations::{CapturedTimerTurns, TimerReceipt, TimerTurn};
    use apexes_strategy::timer::TimerSchedule;
    use chrono::DateTime;
    use std::fs;

    struct Fixture {
        dir: tempfile::TempDir,
        cli: Cli,
    }

    impl Fixture {
        fn new() -> Self {
            let dir = tempfile::tempdir().unwrap();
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
            let mut files = BTreeMap::new();
            for (name, raw) in [
                ("pending.json", capture.encode_durable(&scope).unwrap()),
                ("scope.json", serde_json::to_vec(&scope).unwrap()),
                (
                    "receipt.json",
                    serde_json::to_vec(&capture.receipt).unwrap(),
                ),
            ] {
                fs::write(dir.path().join(name), &raw).unwrap();
                files.insert(name.to_owned(), digest(&raw));
            }
            let config_sha256 = digest(b"reviewed config");
            let source_sha256 = digest(b"reviewed source");
            let manifest = Manifest {
                version: 1,
                kind: "fresh_paper_timer_capture".into(),
                network: BinanceNetwork::Testnet,
                config_sha256: config_sha256.clone(),
                source_sha256: source_sha256.clone(),
                receipt_sha256: capture.receipt.sha256,
                files,
                real_execution: false,
                recovery_authorized: false,
                upstream_coverage_attested: false,
            };
            let raw = serde_json::to_vec(&manifest).unwrap();
            fs::write(dir.path().join("manifest.json"), &raw).unwrap();
            let cli = Cli {
                capture_dir: dir.path().to_owned(),
                manifest_sha256: digest(&raw),
                config_sha256,
                source_sha256,
                scope_sha256: manifest.files["scope.json"].clone(),
                receipt_sha256: manifest.files["receipt.json"].clone(),
                config: None,
                source: None,
                qualify_quiet_replay: false,
                exported_capture: None,
                archive_report: None,
                archive_report_sha256: None,
                session: None,
            };
            Self { dir, cli }
        }

        fn manifest(&self) -> Manifest {
            serde_json::from_slice(&fs::read(self.dir.path().join("manifest.json")).unwrap())
                .unwrap()
        }

        fn replace_manifest(&mut self, manifest: &Manifest) {
            let raw = serde_json::to_vec(manifest).unwrap();
            fs::write(self.dir.path().join("manifest.json"), &raw).unwrap();
            self.cli.manifest_sha256 = digest(&raw);
        }

        fn archive(&mut self) {
            let exported_capture = self.dir.path().join("export.json");
            fs::copy(self.dir.path().join("pending.json"), &exported_capture).unwrap();
            let report = ArchiveReport {
                version: 1,
                session_id: "selected-1".into(),
                evidence_kind: "pending".into(),
                receipt_sha256: self.manifest().receipt_sha256,
                outcome: "exported".into(),
                recovery_authorized: false,
                trading_authorized: false,
            };
            self.set_archive_report(&report);
            self.cli.exported_capture = Some(exported_capture);
            self.cli.session = Some("selected-1".into());
        }

        fn set_archive_report(&mut self, report: &ArchiveReport) {
            let path = self.dir.path().join("export-report.json");
            let raw = serde_json::to_vec(report).unwrap();
            fs::write(&path, &raw).unwrap();
            self.cli.archive_report = Some(path);
            self.cli.archive_report_sha256 = Some(digest(&raw));
        }

        fn archive_report(&self) -> ArchiveReport {
            serde_json::from_slice(&fs::read(self.cli.archive_report.as_ref().unwrap()).unwrap())
                .unwrap()
        }
    }

    #[test]
    fn exact_local_and_archived_reviews_are_non_authorizing() {
        let local = Fixture::new();
        let report = review(local.cli).unwrap();
        assert_eq!(report.observations, 1);
        assert!(!report.archive_bytes_match);
        assert!(!report.recovery_authorized);
        assert!(!report.real_execution);
        assert!(!report.upstream_coverage_attested);
        assert!(!report.external_custody_attested);

        let mut archived = Fixture::new();
        archived.archive();
        let report = review(archived.cli).unwrap();
        assert!(report.archive_bytes_match);
        assert_eq!(report.archive_session.as_deref(), Some("selected-1"));
        assert!(report.archive_report_sha256.is_some());
        assert!(!report.external_custody_attested);
        assert!(!report.recovery_authorized);
    }

    #[test]
    fn independent_pins_cannot_be_replaced_by_manifest_values() {
        for index in 0..5 {
            let mut f = Fixture::new();
            let pin = match index {
                0 => &mut f.cli.manifest_sha256,
                1 => &mut f.cli.config_sha256,
                2 => &mut f.cli.source_sha256,
                3 => &mut f.cli.scope_sha256,
                _ => &mut f.cli.receipt_sha256,
            };
            *pin = digest(b"wrong");
            assert!(review(f.cli).is_err());
        }
    }

    #[test]
    fn authority_flags_and_manifest_shape_refuse_even_if_repinned() {
        for index in 0..6 {
            let mut f = Fixture::new();
            let mut manifest = f.manifest();
            match index {
                0 => manifest.real_execution = true,
                1 => manifest.recovery_authorized = true,
                2 => manifest.upstream_coverage_attested = true,
                3 => manifest.kind = "other".into(),
                4 => manifest.version = 2,
                _ => {
                    manifest.files.insert("extra".into(), digest(b"extra"));
                }
            }
            f.replace_manifest(&manifest);
            assert!(review(f.cli).is_err());
        }
    }

    #[test]
    fn repinned_noncanonical_manifest_refuses() {
        let mut f = Fixture::new();
        let path = f.dir.path().join("manifest.json");
        let mut bytes = fs::read(&path).unwrap();
        bytes.push(b' ');
        fs::write(path, &bytes).unwrap();
        f.cli.manifest_sha256 = digest(&bytes);
        assert!(review(f.cli).is_err());
    }

    #[test]
    fn missing_or_changed_files_are_not_reviewable() {
        for name in [
            "manifest.json",
            "pending.json",
            "receipt.json",
            "scope.json",
        ] {
            let f = Fixture::new();
            fs::remove_file(f.dir.path().join(name)).unwrap();
            assert!(review(f.cli).is_err());
            let f = Fixture::new();
            fs::write(f.dir.path().join(name), b"changed").unwrap();
            assert!(review(f.cli).is_err());
        }
    }

    #[test]
    fn repinned_noncanonical_pending_is_still_refused() {
        let mut f = Fixture::new();
        let path = f.dir.path().join("pending.json");
        let mut bytes = fs::read(&path).unwrap();
        bytes.push(b' ');
        fs::write(path, &bytes).unwrap();
        let mut manifest = f.manifest();
        manifest.files.insert("pending.json".into(), digest(&bytes));
        f.replace_manifest(&manifest);
        assert!(review(f.cli).is_err());
    }

    #[test]
    fn repinned_wrong_scope_cannot_reuse_the_receipt() {
        let mut f = Fixture::new();
        let bytes = serde_json::to_vec(&vec![(Venue::Binance, "ETHUSDT")]).unwrap();
        fs::write(f.dir.path().join("scope.json"), &bytes).unwrap();
        let mut manifest = f.manifest();
        f.cli.scope_sha256 = digest(&bytes);
        manifest.files.insert("scope.json".into(), digest(&bytes));
        f.replace_manifest(&manifest);
        assert!(review(f.cli).is_err());
    }

    #[test]
    fn archive_report_fields_are_checked_independently() {
        for index in 0..7 {
            let mut f = Fixture::new();
            f.archive();
            let mut report = f.archive_report();
            match index {
                0 => report.version = 2,
                1 => report.session_id = "different".into(),
                2 => report.evidence_kind = "turns".into(),
                3 => report.receipt_sha256 = digest(b"wrong"),
                4 => report.outcome = "inserted".into(),
                5 => report.recovery_authorized = true,
                _ => report.trading_authorized = true,
            }
            f.set_archive_report(&report);
            assert!(review(f.cli).is_err());
        }
    }

    #[test]
    fn incomplete_archive_selection_or_changed_export_refuses() {
        let mut f = Fixture::new();
        f.archive();
        f.cli.archive_report_sha256 = None;
        assert!(review(f.cli).is_err());
        let mut f = Fixture::new();
        f.archive();
        fs::write(f.cli.exported_capture.as_ref().unwrap(), b"different").unwrap();
        assert!(review(f.cli).is_err());
        let mut f = Fixture::new();
        f.archive();
        f.cli.archive_report_sha256 = Some(digest(b"wrong report"));
        assert!(review(f.cli).is_err());
    }

    #[cfg(unix)]
    #[test]
    fn final_symlink_refused_even_with_matching_bytes() {
        let f = Fixture::new();
        let path = f.dir.path().join("pending.json");
        let renamed = f.dir.path().join("original.json");
        fs::rename(&path, &renamed).unwrap();
        std::os::unix::fs::symlink(renamed, path).unwrap();
        assert!(review(f.cli).is_err());
    }
    mod selected_inputs {
        include!("paper_timer_quiet_replay/tests.rs");
    }
}
