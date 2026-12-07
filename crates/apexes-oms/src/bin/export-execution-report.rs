//! Export a complete or UTC-windowed OMS journal without write privileges.
//! The database URL comes from the environment; never print its value.
use apexes_oms::{
    ConnectedDatabaseIdentity, ExecutionReportExport, ExecutionWindow, export_execution_report,
    export_submission_refusals, export_window_trade_evidence,
};
use serde::Deserialize;
use sqlx::{Connection, PgConnection};
use std::{
    fs::File,
    io::{self, Read, Write},
    path::Path,
};

const MAX_SELECTION_BYTES: u64 = 4096;
const URL_ENV: &str = "APEXES_EXECUTION_REPORT_POSTGRES_URL";

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct Selection {
    schema_version: u32,
    database_identity_sha256: String,
    #[serde(default)]
    window: Option<ExecutionWindow>,
    #[serde(default)]
    expected_journal_sha256: Option<String>,
}

impl Selection {
    fn decode(reader: impl Read) -> Result<Self, &'static str> {
        let mut bytes = Vec::new();
        reader
            .take(MAX_SELECTION_BYTES + 1)
            .read_to_end(&mut bytes)
            .map_err(|_| "selection read failed")?;
        if bytes.len() as u64 > MAX_SELECTION_BYTES {
            return Err("selection exceeds capacity");
        }
        let selection: Self =
            serde_json::from_slice(&bytes).map_err(|_| "invalid selection JSON")?;
        if selection.schema_version != 1 {
            return Err("unsupported selection schema");
        }
        selection.identity()?;
        if let Some(window) = selection.window {
            ExecutionWindow::new(window.start_inclusive, window.end_exclusive)
                .map_err(|_| "invalid window")?;
        }
        if let Some(expected) = &selection.expected_journal_sha256 {
            ConnectedDatabaseIdentity::from_sha256(expected.clone())
                .map_err(|_| "invalid expected journal digest")?;
        }
        Ok(selection)
    }

    fn identity(&self) -> Result<ConnectedDatabaseIdentity, &'static str> {
        ConnectedDatabaseIdentity::from_sha256(self.database_identity_sha256.clone())
            .map_err(|_| "invalid database identity")
    }

    fn validate_report(&self, report: &ExecutionReportExport) -> Result<(), &'static str> {
        if report.schema_version != 1
            || report.database_identity_sha256 != self.database_identity_sha256
        {
            return Err("report identity differs from selection");
        }
        if self
            .expected_journal_sha256
            .as_deref()
            .is_some_and(|expected| expected != report.journal_sha256())
        {
            return Err("journal digest differs from selection");
        }
        match (&self.window, &report.report) {
            (None, apexes_oms::ExecutionReportBody::Complete(_)) => Ok(()),
            (Some(window), apexes_oms::ExecutionReportBody::Window(report))
                if window == &report.window =>
            {
                Ok(())
            }
            _ => Err("report window differs from selection"),
        }
    }
}

fn selection_file(path: &Path) -> Result<Selection, &'static str> {
    let file = File::open(path).map_err(|_| "cannot open selection file")?;
    if !file
        .metadata()
        .map_err(|_| "cannot inspect selection file")?
        .is_file()
    {
        return Err("selection must be a regular file");
    }
    Selection::decode(file)
}

async fn run(path: &Path, mode: Mode) -> Result<bool, &'static str> {
    let selection = selection_file(path)?;
    let trade_selection = if mode == Mode::Trade {
        Some((
            selection.window.ok_or("trade evidence requires a window")?,
            selection
                .expected_journal_sha256
                .as_deref()
                .ok_or("trade evidence requires an expected journal digest")?,
        ))
    } else {
        None
    };
    let refusal_selection = if mode == Mode::Refusal {
        if selection.window.is_some() {
            return Err("submission refusal evidence requires complete selection");
        }
        Some(
            selection
                .expected_journal_sha256
                .as_deref()
                .ok_or("submission refusal evidence requires expected journal digest")?,
        )
    } else {
        None
    };
    let url = std::env::var(URL_ENV).map_err(|_| "report database URL missing")?;
    let mut connection = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        PgConnection::connect(&url),
    )
    .await
    .map_err(|_| "report connection timed out")?
    .map_err(|_| "report connection refused")?;
    drop(url);
    let identity = selection.identity()?;
    let mut stdout = io::stdout().lock();
    let reconciled = if let Some(digest) = refusal_selection {
        let evidence = export_submission_refusals(&mut connection, &identity, digest)
            .await
            .map_err(|_| "submission refusal evidence snapshot or admission refused")?;
        selection.validate_report(&evidence.report)?;
        serde_json::to_writer_pretty(&mut stdout, &evidence)
            .map_err(|_| "submission refusal evidence serialization failed")?;
        evidence.report.reconciled()
    } else if let Some((window, digest)) = trade_selection {
        let evidence = export_window_trade_evidence(&mut connection, &identity, window, digest)
            .await
            .map_err(|_| "trade evidence snapshot or admission refused")?;
        selection.validate_report(&evidence.report)?;
        serde_json::to_writer_pretty(&mut stdout, &evidence)
            .map_err(|_| "trade evidence serialization failed")?;
        evidence.report.reconciled()
    } else {
        let report = export_execution_report(&mut connection, &identity, selection.window)
            .await
            .map_err(|_| "report snapshot or read-only admission refused")?;
        selection.validate_report(&report)?;
        serde_json::to_writer_pretty(&mut stdout, &report)
            .map_err(|_| "report serialization failed")?;
        report.reconciled()
    };
    writeln!(stdout).map_err(|_| "report output failed")?;
    stdout.flush().map_err(|_| "report output failed")?;
    Ok(reconciled)
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Mode {
    Report,
    Trade,
    Refusal,
}

#[tokio::main]
async fn main() {
    let args: Vec<_> = std::env::args_os().skip(1).collect();
    let (path, mode) = match args.as_slice() {
        [path] if path != "--trade-evidence" && path != "--submission-refusals" => {
            (path, Mode::Report)
        }
        [flag, path] if flag == "--trade-evidence" => (path, Mode::Trade),
        [flag, path] if flag == "--submission-refusals" => (path, Mode::Refusal),
        _ => {
            eprintln!(
                "usage: export-execution-report [--trade-evidence|--submission-refusals] <selection.json>"
            );
            std::process::exit(1);
        }
    };
    match run(Path::new(path), mode).await {
        Ok(true) => {}
        Ok(false) => std::process::exit(2),
        Err(error) => {
            eprintln!("execution report refused: {error}");
            std::process::exit(1);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn input() -> serde_json::Value {
        json!({"schema_version":1,"database_identity_sha256":"a".repeat(64)})
    }
    fn decode(value: serde_json::Value) -> Result<Selection, &'static str> {
        Selection::decode(value.to_string().as_bytes())
    }

    #[test]
    fn valid_full_and_window_selections() {
        assert!(decode(input()).unwrap().window.is_none());
        let mut value = input();
        value["window"] = json!({"start_inclusive":"2026-12-07T00:00:00Z","end_exclusive":"2026-12-08T00:00:00Z"});
        value["expected_journal_sha256"] = json!("b".repeat(64));
        let selected = decode(value).unwrap();
        assert!(selected.window.is_some());
        assert_eq!(selected.expected_journal_sha256, Some("b".repeat(64)));
    }

    #[test]
    fn rejects_unsupported_unknown_or_credential_fields() {
        for (key, value) in [
            ("schema_version", json!(2)),
            ("url", json!("secret")),
            ("database_identity_sha256", json!("A".repeat(64))),
            ("expected_journal_sha256", json!("not-a-digest")),
        ] {
            let mut selection = input();
            selection[key] = value;
            assert!(decode(selection).is_err(), "{key}");
        }
    }

    #[test]
    fn rejects_invalid_interval_and_oversized_input() {
        let mut value = input();
        value["window"] = json!({"start_inclusive":"2026-12-08T00:00:00Z","end_exclusive":"2026-12-07T00:00:00Z"});
        assert!(decode(value).is_err());
        assert!(
            Selection::decode(vec![b' '; MAX_SELECTION_BYTES as usize + 1].as_slice()).is_err()
        );
    }
}
