//! The operator application: a session launcher and the operator console in
//! one window.
//!
//! Supervisor calls (launch, stop) can take many seconds, so they run on a
//! worker thread and report back over a channel; the GUI thread never
//! blocks. The state machine in [`ShellState`] decides what each click and
//! each result means and is tested without a window.

use std::sync::mpsc as std_mpsc;
use std::time::{Duration, Instant};

use apexes_engine::account_catalog::{
    AccountCatalog, CatalogRuntimeSelection, CatalogSelection, MAX_CATALOG_WIRE_BYTES,
};
use apexes_research::ResearchStore;
use apexes_supervisor::{LaunchRequest, LaunchedSession, SessionId, SessionInfo, Supervisor};
use sqlx::postgres::PgPoolOptions;
use std::fs::{self, OpenOptions};
use std::io::{Read, Write};
use std::path::Path;
use uuid::Uuid;

use crate::backtest_report::ReportApp;
use crate::launcher::{LaunchStatus, LauncherState};
use crate::launcher_view::LauncherAction;

/// How often the session list is re-read from disk.
const REFRESH_EVERY: Duration = Duration::from_secs(3);
/// How long a stop waits for the engine to exit on its own.
pub const STOP_WAIT: Duration = Duration::from_secs(20);

#[derive(Debug)]
pub enum WorkerJob {
    Launch(Box<LaunchRequest>),
    Stop {
        session_id: String,
    },
    Forget {
        session_id: String,
    },
    VerifyCatalogSelection {
        postgres_url: String,
        selection_file: String,
        selected_revision: i64,
        output_file: String,
    },
    LoadCatalogSelection {
        evidence_file: String,
    },
    LoadBacktestReport {
        store_path: String,
        result_id: String,
        comparison_id: Option<String>,
    },
}

pub enum WorkerResult {
    Launched(Box<LaunchedSession>),
    LaunchFailed(String),
    Stopped {
        session_id: String,
    },
    StopFailed {
        session_id: String,
        message: String,
    },
    Forgotten {
        session_id: String,
    },
    ForgetFailed {
        session_id: String,
        message: String,
    },
    CatalogSelectionReady {
        selection: Box<CatalogRuntimeSelection>,
        message: String,
    },
    CatalogSelectionFailed(String),
    BacktestReportLoaded {
        report: Box<ReportApp>,
    },
    BacktestReportFailed(String),
}

/// What the shell asks the outside world to do after a click.
#[derive(Debug, PartialEq)]
pub enum Effect {
    None,
    Job(JobKind),
    Connect(SessionInfo),
    RefreshSessions,
}

#[derive(Debug, PartialEq)]
pub enum JobKind {
    Launch(Box<LaunchRequestSummary>),
    Stop(String),
    Forget(String),
    VerifyCatalogSelection {
        postgres_url: String,
        selection_file: String,
        selected_revision: i64,
        output_file: String,
    },
    LoadCatalogSelection {
        evidence_file: String,
    },
}

/// A comparable stand-in for a `LaunchRequest` in tests (the request itself
/// carries non-comparable parts).
#[derive(Debug, PartialEq, Eq)]
pub struct LaunchRequestSummary {
    pub network: apexes_core::binance_network::BinanceNetwork,
    pub symbols: Vec<String>,
}

#[derive(Default)]
pub struct ShellState {
    pub launcher: LauncherState,
    /// A Stop awaiting the operator's second click.
    pub pending_stop: Option<String>,
}

impl ShellState {
    /// Applies the operator's click; returns what to do about it. A launch
    /// request is only produced when the form is valid and not already busy.
    pub fn handle(&mut self, action: LauncherAction) -> (Effect, Option<LaunchRequest>) {
        match action {
            LauncherAction::Launch => {
                if !self.launcher.can_launch() {
                    return (Effect::None, None);
                }
                match self.launcher.form.to_request() {
                    Ok(request) => {
                        self.launcher.status = LaunchStatus::Launching;
                        self.launcher.notice = None;
                        let summary = LaunchRequestSummary {
                            network: request.network,
                            symbols: request.symbols.clone(),
                        };
                        (
                            Effect::Job(JobKind::Launch(Box::new(summary))),
                            Some(request),
                        )
                    }
                    Err(_) => (Effect::None, None),
                }
            }
            LauncherAction::VerifyCatalogSelection => {
                if self.launcher.catalog_selection_busy {
                    return (Effect::None, None);
                }
                let form = &self.launcher.form;
                let selected_revision = match form.catalog_selected_revision.trim().parse::<i64>() {
                    Ok(value) if value > 0 => value,
                    _ => {
                        self.launcher.catalog_selection_status =
                            Some("Selected revision must be a positive integer".into());
                        return (Effect::None, None);
                    }
                };
                if form.postgres_url.trim().is_empty()
                    || form.catalog_selection_file.trim().is_empty()
                    || form.catalog_runtime_evidence_file.trim().is_empty()
                {
                    self.launcher.catalog_selection_status =
                        Some("Postgres URL and both evidence file paths are required".into());
                    return (Effect::None, None);
                }
                self.launcher.catalog_selection_busy = true;
                self.launcher.catalog_selection_status =
                    Some("Verifying receipt chain against a consistent Postgres snapshot…".into());
                (
                    Effect::Job(JobKind::VerifyCatalogSelection {
                        postgres_url: form.postgres_url.trim().to_string(),
                        selection_file: form.catalog_selection_file.trim().to_string(),
                        selected_revision,
                        output_file: form.catalog_runtime_evidence_file.trim().to_string(),
                    }),
                    None,
                )
            }
            LauncherAction::LoadCatalogSelection => {
                if self.launcher.catalog_selection_busy {
                    return (Effect::None, None);
                }
                let evidence_file = self.launcher.form.catalog_runtime_evidence_file.trim();
                if evidence_file.is_empty() {
                    self.launcher.catalog_selection_status =
                        Some("Choose a saved launch-evidence file".into());
                    return (Effect::None, None);
                }
                self.launcher.catalog_selection_busy = true;
                self.launcher.catalog_selection_status =
                    Some("Loading and verifying saved launch evidence…".into());
                (
                    Effect::Job(JobKind::LoadCatalogSelection {
                        evidence_file: evidence_file.to_string(),
                    }),
                    None,
                )
            }
            LauncherAction::Refresh => (Effect::RefreshSessions, None),
            LauncherAction::Connect { session_id } => {
                let found = self
                    .launcher
                    .sessions
                    .iter()
                    .find(|s| s.id.as_str() == session_id && s.alive && s.token.is_some())
                    .cloned();
                match found {
                    Some(info) => (Effect::Connect(info), None),
                    None => {
                        self.launcher.notice =
                            Some(format!("{session_id} is not running or has no saved token"));
                        (Effect::None, None)
                    }
                }
            }
            LauncherAction::RequestStop { session_id } => {
                self.pending_stop = Some(session_id);
                (Effect::None, None)
            }
            LauncherAction::CancelStop => {
                self.pending_stop = None;
                (Effect::None, None)
            }
            LauncherAction::ConfirmStop { session_id } => {
                // Only the session actually awaiting confirmation can be
                // stopped: a stale or forged action must not stop another.
                if self.pending_stop.as_deref() != Some(session_id.as_str()) {
                    return (Effect::None, None);
                }
                self.pending_stop = None;
                (Effect::Job(JobKind::Stop(session_id)), None)
            }
            LauncherAction::Forget { session_id } => {
                (Effect::Job(JobKind::Forget(session_id)), None)
            }
        }
    }

    /// Applies a worker result. A successful launch returns the new session
    /// so the app can open its console straight away.
    pub fn apply_result(&mut self, result: WorkerResult) -> Option<SessionInfo> {
        match result {
            WorkerResult::Launched(session) => {
                self.launcher.status = LaunchStatus::Launched {
                    session_id: session.info.id.to_string(),
                };
                self.launcher.notice = None;
                return Some(session.info);
            }
            WorkerResult::LaunchFailed(message) => {
                self.launcher.status = LaunchStatus::Failed(message);
            }
            WorkerResult::Stopped { session_id } => {
                self.launcher.notice = Some(format!("Stopped {session_id}"));
            }
            WorkerResult::StopFailed {
                session_id,
                message,
            } => {
                self.launcher.notice = Some(format!("Could not stop {session_id}: {message}"));
            }
            WorkerResult::Forgotten { session_id } => {
                self.launcher.notice = Some(format!("Removed files of {session_id}"));
            }
            WorkerResult::ForgetFailed {
                session_id,
                message,
            } => {
                self.launcher.notice = Some(format!("Could not remove {session_id}: {message}"));
            }
            WorkerResult::CatalogSelectionReady { selection, message } => {
                self.launcher.form.catalog_runtime_selection = Some(*selection);
                self.launcher.catalog_selection_busy = false;
                self.launcher.catalog_selection_status = Some(message);
            }
            WorkerResult::CatalogSelectionFailed(message) => {
                self.launcher.catalog_selection_busy = false;
                self.launcher.form.catalog_runtime_selection = None;
                self.launcher.catalog_selection_status = Some(message);
            }
            WorkerResult::BacktestReportLoaded { .. } | WorkerResult::BacktestReportFailed(_) => {}
        }
        None
    }

    /// Replaces the session list and re-checks credentials for the selected
    /// network. A stale pending-stop for a session that is gone is dropped.
    pub fn apply_sessions(
        &mut self,
        sessions: Vec<SessionInfo>,
        missing_credential: Option<String>,
    ) {
        if let Some(pending) = &self.pending_stop
            && !sessions.iter().any(|s| s.id.as_str() == pending && s.alive)
        {
            self.pending_stop = None;
        }
        self.launcher.sessions = sessions;
        self.launcher.missing_credential = missing_credential;
    }
}

/// Runs supervisor jobs off the GUI thread.
pub struct Worker {
    jobs: std_mpsc::Sender<WorkerJob>,
    results: std_mpsc::Receiver<WorkerResult>,
}

impl Worker {
    pub fn spawn(supervisor: Supervisor) -> Self {
        let (job_tx, job_rx) = std_mpsc::channel::<WorkerJob>();
        let (result_tx, result_rx) = std_mpsc::channel::<WorkerResult>();
        std::thread::Builder::new()
            .name("apexes-ui-worker".to_string())
            .spawn(move || {
                while let Ok(job) = job_rx.recv() {
                    let result = run_job(&supervisor, job);
                    if result_tx.send(result).is_err() {
                        return;
                    }
                }
            })
            .ok();
        Self {
            jobs: job_tx,
            results: result_rx,
        }
    }

    pub fn submit(&self, job: WorkerJob) -> bool {
        self.jobs.send(job).is_ok()
    }

    pub fn try_results(&self) -> Vec<WorkerResult> {
        self.results.try_iter().collect()
    }
}

pub fn run_job(supervisor: &Supervisor, job: WorkerJob) -> WorkerResult {
    match job {
        WorkerJob::Launch(request) => match supervisor.launch(*request) {
            Ok(session) => WorkerResult::Launched(Box::new(session)),
            Err(error) => WorkerResult::LaunchFailed(error.to_string()),
        },
        WorkerJob::Stop { session_id } => {
            let outcome = SessionId::parse(&session_id)
                .map_err(|e| e.to_string())
                .and_then(|id| {
                    supervisor
                        .request_stop(&id, STOP_WAIT, false)
                        .map_err(|e| e.to_string())
                });
            match outcome {
                Ok(()) => WorkerResult::Stopped { session_id },
                Err(message) => WorkerResult::StopFailed {
                    session_id,
                    message,
                },
            }
        }
        WorkerJob::Forget { session_id } => {
            let outcome = SessionId::parse(&session_id)
                .map_err(|e| e.to_string())
                .and_then(|id| supervisor.forget(&id).map_err(|e| e.to_string()));
            match outcome {
                Ok(()) => WorkerResult::Forgotten { session_id },
                Err(message) => WorkerResult::ForgetFailed {
                    session_id,
                    message,
                },
            }
        }
        WorkerJob::VerifyCatalogSelection {
            postgres_url,
            selection_file,
            selected_revision,
            output_file,
        } => verify_catalog_selection(
            &postgres_url,
            &selection_file,
            selected_revision,
            &output_file,
        ),
        WorkerJob::LoadCatalogSelection { evidence_file } => load_catalog_selection(&evidence_file),
        WorkerJob::LoadBacktestReport {
            store_path,
            result_id,
            comparison_id,
        } => load_backtest_report(&store_path, &result_id, comparison_id.as_deref()),
    }
}

fn load_backtest_report(
    store_path: &str,
    result_id: &str,
    comparison_id: Option<&str>,
) -> WorkerResult {
    let result = (|| -> Result<ReportApp, String> {
        let store = ResearchStore::open(store_path)
            .map_err(|error| format!("cannot open existing research store: {error}"))?;
        let primary = crate::backtest_report::ReportModel::load(&store, result_id)
            .map_err(|error| format!("cannot load selected result {result_id}: {error}"))?;
        let comparison = comparison_id
            .map(|id| {
                crate::backtest_report::ReportModel::load(&store, id)
                    .map_err(|error| format!("cannot load comparison result {id}: {error}"))
            })
            .transpose()?;
        ReportApp::new(primary, comparison)
            .map_err(|error| format!("selected results cannot be displayed together: {error}"))
    })();
    match result {
        Ok(report) => WorkerResult::BacktestReportLoaded {
            report: Box::new(report),
        },
        Err(message) => WorkerResult::BacktestReportFailed(message),
    }
}

fn read_bounded_json<T: serde::de::DeserializeOwned>(path: &Path) -> Result<T, String> {
    let file =
        std::fs::File::open(path).map_err(|error| format!("cannot open evidence file: {error}"))?;
    let mut bytes = Vec::new();
    file.take(MAX_CATALOG_WIRE_BYTES as u64 + 1)
        .read_to_end(&mut bytes)
        .map_err(|error| format!("cannot read evidence file: {error}"))?;
    if bytes.len() > MAX_CATALOG_WIRE_BYTES {
        return Err("evidence file exceeds the 128 MiB safety limit".into());
    }
    serde_json::from_slice(&bytes).map_err(|error| format!("invalid evidence JSON: {error}"))
}

fn write_private_new_file(path: &Path, bytes: &[u8]) -> Result<(), String> {
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    fs::create_dir_all(parent)
        .map_err(|error| format!("cannot create evidence directory: {error}"))?;
    let temporary = parent.join(format!(".apexes-evidence-{}.tmp", Uuid::new_v4()));
    let mut options = OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let result = (|| {
        let mut file = options
            .open(&temporary)
            .map_err(|error| format!("cannot create temporary evidence file: {error}"))?;
        file.write_all(bytes)
            .map_err(|error| format!("cannot write evidence file: {error}"))?;
        file.sync_all()
            .map_err(|error| format!("cannot sync evidence file: {error}"))?;
        fs::hard_link(&temporary, path).map_err(|error| {
            format!("cannot publish evidence file without overwriting an existing file: {error}")
        })?;
        fs::remove_file(&temporary)
            .map_err(|error| format!("cannot clean temporary evidence file: {error}"))?;
        Ok(())
    })();
    if temporary.exists() {
        let _ = fs::remove_file(&temporary);
    }
    result
}

fn verify_catalog_selection(
    postgres_url: &str,
    selection_file: &str,
    selected_revision: i64,
    output_file: &str,
) -> WorkerResult {
    let result = (|| -> Result<(CatalogRuntimeSelection, String), String> {
        let selection: CatalogSelection = read_bounded_json(Path::new(selection_file))?;
        selection
            .validate()
            .map_err(|error| format!("invalid independent receipt chain: {error}"))?;
        if selection.identity.network != apexes_core::binance_network::BinanceNetwork::Mainnet {
            return Err("mainnet launcher requires a mainnet account receipt chain".into());
        }
        let receipt = selection
            .receipts
            .iter()
            .find(|receipt| receipt.revision == selected_revision)
            .cloned()
            .ok_or_else(|| {
                format!(
                    "revision {selected_revision} is not present in the independent receipt chain"
                )
            })?;
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|error| format!("cannot start catalog verification runtime: {error}"))?;
        let selection_for_db = selection.clone();
        let runtime_selection = runtime.block_on(async move {
            let pool = PgPoolOptions::new()
                .max_connections(2)
                .acquire_timeout(std::time::Duration::from_secs(10))
                .connect(postgres_url)
                .await
                .map_err(|error| {
                    format!("cannot connect to the configured Postgres database: {error}")
                })?;
            let runtime_role_required =
                apexes_engine::postgres_runtime_role_required().map_err(str::to_string)?;
            let catalog = if runtime_role_required {
                AccountCatalog::new_runtime(pool.clone()).await
            } else {
                AccountCatalog::new(pool.clone()).await
            }
            .map_err(|error| format!("cannot initialize or verify the account catalog: {error}"))?;
            let selection = catalog
                .export_runtime_selection(&selection_for_db, &receipt)
                .await
                .map_err(|error| {
                    format!(
                        "Postgres catalog does not match the independent receipt chain: {error}"
                    )
                })?;
            pool.close().await;
            Ok::<_, String>(selection)
        })?;
        let bytes = serde_json::to_vec_pretty(&runtime_selection)
            .map_err(|error| format!("cannot encode verified launch evidence: {error}"))?;
        write_private_new_file(Path::new(output_file), &bytes)?;
        Ok((
            runtime_selection,
            format!(
                "Verified account {} at revision {}; wrote private evidence to {}",
                selection.identity.account_id, selected_revision, output_file
            ),
        ))
    })();
    match result {
        Ok((selection, message)) => WorkerResult::CatalogSelectionReady {
            selection: Box::new(selection),
            message,
        },
        Err(message) => WorkerResult::CatalogSelectionFailed(message),
    }
}

fn load_catalog_selection(evidence_file: &str) -> WorkerResult {
    match read_bounded_json::<CatalogRuntimeSelection>(Path::new(evidence_file)).and_then(
        |selection| {
            selection
                .validate_size()
                .map_err(|error| format!("invalid saved launch evidence: {error}"))?;
            let stored = selection.resolve().map_err(|error| {
                format!("saved launch evidence failed receipt verification: {error}")
            })?;
            Ok((selection, stored))
        },
    ) {
        Ok((selection, stored)) => WorkerResult::CatalogSelectionReady {
            selection: Box::new(selection.clone()),
            message: format!(
                "Loaded verified account {} at revision {} from saved evidence",
                stored.identity.account_id, selection.selected_receipt.revision
            ),
        },
        Err(message) => WorkerResult::CatalogSelectionFailed(message),
    }
}

/// Reads the session list and the credential check the launcher needs.
pub fn read_sessions(
    supervisor: &Supervisor,
    state: &LauncherState,
) -> (Vec<SessionInfo>, Option<String>) {
    let missing =
        supervisor.missing_credential(state.form.credentials_ref.trim(), state.form.network);
    (supervisor.discover(), missing)
}

pub fn refresh_due(last: Option<Instant>) -> bool {
    last.is_none_or(|at| at.elapsed() >= REFRESH_EVERY)
}

#[cfg(test)]
mod tests {
    use super::*;
    use apexes_core::binance_network::BinanceNetwork;

    fn info(id: &str, alive: bool, token: bool) -> SessionInfo {
        SessionInfo {
            id: SessionId::parse(id).unwrap(),
            pid: 1,
            port: 2,
            network: Some(BinanceNetwork::Testnet),
            alive,
            control_url: "ws://127.0.0.1:2/session/ws".to_string(),
            token: token.then(|| "t".repeat(32)),
            log_path: "/tmp/x.log".into(),
        }
    }

    #[test]
    fn launch_marks_busy_returns_the_request_and_cannot_be_double_clicked() {
        let mut shell = ShellState::default();
        let (effect, request) = shell.handle(LauncherAction::Launch);
        assert!(matches!(effect, Effect::Job(JobKind::Launch(_))));
        assert_eq!(request.unwrap().network, BinanceNetwork::Testnet);
        assert_eq!(shell.launcher.status, LaunchStatus::Launching);

        let (effect, request) = shell.handle(LauncherAction::Launch);
        assert_eq!(
            effect,
            Effect::None,
            "no second launch while one is running"
        );
        assert!(request.is_none());
    }

    #[test]
    fn launch_is_ignored_when_credentials_are_missing_or_the_form_is_invalid() {
        let mut shell = ShellState::default();
        shell.launcher.missing_credential = Some("X".to_string());
        assert_eq!(shell.handle(LauncherAction::Launch).0, Effect::None);
        assert_eq!(shell.launcher.status, LaunchStatus::Idle);

        let mut shell = ShellState::default();
        shell.launcher.form.max_order_quantity = "bad".to_string();
        assert_eq!(shell.handle(LauncherAction::Launch).0, Effect::None);
    }

    #[test]
    fn a_mainnet_launch_without_the_typed_word_never_reaches_the_worker() {
        let mut shell = ShellState::default();
        shell.launcher.form.set_network(BinanceNetwork::Mainnet);
        shell.launcher.form.promotion_validation_receipt_id = "accepted-receipt".to_string();
        assert_eq!(shell.handle(LauncherAction::Launch).0, Effect::None);
        shell.launcher.form.mainnet_confirmation = "MAINNET".to_string();
        assert_eq!(
            shell.handle(LauncherAction::Launch).0,
            Effect::None,
            "typing MAINNET alone cannot bypass independently retained account receipts"
        );
    }

    #[test]
    fn results_update_the_status() {
        let mut shell = ShellState::default();
        shell.launcher.status = LaunchStatus::Launching;
        shell.apply_result(WorkerResult::LaunchFailed("boom".to_string()));
        assert_eq!(
            shell.launcher.status,
            LaunchStatus::Failed("boom".to_string())
        );
        assert!(
            !shell.launcher.busy(),
            "a failure frees the button for a retry"
        );
    }

    #[test]
    fn dead_or_tokenless_discovered_sessions_cannot_be_connected_automatically() {
        let mut shell = ShellState::default();
        shell.apply_sessions(
            vec![
                info("dead-session", false, true),
                info("unknown-token", true, false),
            ],
            None,
        );

        for session_id in ["dead-session", "unknown-token"] {
            let (effect, request) = shell.handle(LauncherAction::Connect {
                session_id: session_id.to_string(),
            });
            assert_eq!(effect, Effect::None);
            assert!(request.is_none());
            assert!(
                shell
                    .launcher
                    .notice
                    .as_deref()
                    .unwrap()
                    .contains(session_id)
            );
        }
    }

    #[test]
    fn stop_needs_a_confirmation_for_exactly_that_session() {
        let mut shell = ShellState::default();
        shell.apply_sessions(vec![info("a", true, true), info("b", true, true)], None);

        assert_eq!(
            shell
                .handle(LauncherAction::ConfirmStop {
                    session_id: "a".into()
                })
                .0,
            Effect::None,
            "nothing was requested"
        );
        shell.handle(LauncherAction::RequestStop {
            session_id: "a".into(),
        });
        assert_eq!(shell.pending_stop.as_deref(), Some("a"));
        assert_eq!(
            shell
                .handle(LauncherAction::ConfirmStop {
                    session_id: "b".into()
                })
                .0,
            Effect::None,
            "confirming a different session must not stop it"
        );
        assert_eq!(
            shell
                .handle(LauncherAction::ConfirmStop {
                    session_id: "a".into()
                })
                .0,
            Effect::Job(JobKind::Stop("a".into()))
        );
        assert!(shell.pending_stop.is_none());
    }

    #[test]
    fn cancelling_a_stop_sends_nothing() {
        let mut shell = ShellState::default();
        shell.handle(LauncherAction::RequestStop {
            session_id: "a".into(),
        });
        shell.handle(LauncherAction::CancelStop);
        assert!(shell.pending_stop.is_none());
    }

    #[test]
    fn a_pending_stop_for_a_session_that_has_gone_is_dropped_on_refresh() {
        let mut shell = ShellState::default();
        shell.apply_sessions(vec![info("a", true, true)], None);
        shell.handle(LauncherAction::RequestStop {
            session_id: "a".into(),
        });
        shell.apply_sessions(vec![info("a", false, true)], None);
        assert!(shell.pending_stop.is_none());
    }

    #[test]
    fn connect_requires_a_running_session_with_a_saved_token() {
        let mut shell = ShellState::default();
        shell.apply_sessions(
            vec![
                info("ok", true, true),
                info("notoken", true, false),
                info("dead", false, true),
            ],
            None,
        );
        assert!(matches!(
            shell
                .handle(LauncherAction::Connect {
                    session_id: "ok".into()
                })
                .0,
            Effect::Connect(_)
        ));
        for id in ["notoken", "dead", "missing"] {
            let mut shell2 = ShellState::default();
            shell2.apply_sessions(
                vec![info("notoken", true, false), info("dead", false, true)],
                None,
            );
            assert_eq!(
                shell2
                    .handle(LauncherAction::Connect {
                        session_id: id.into()
                    })
                    .0,
                Effect::None,
                "{id}"
            );
            assert!(shell2.launcher.notice.is_some());
        }
    }

    #[test]
    fn mainnet_catalog_verification_is_offloaded_and_blocks_launch_until_loaded() {
        let mut shell = ShellState::default();
        shell
            .launcher
            .form
            .set_network(apexes_core::binance_network::BinanceNetwork::Mainnet);
        shell.launcher.form.mainnet_confirmation = "MAINNET".into();
        shell.launcher.form.promotion_validation_receipt_id = "accepted".into();
        let (effect, request) = shell.handle(LauncherAction::VerifyCatalogSelection);
        assert!(request.is_none());
        assert!(matches!(
            effect,
            Effect::Job(JobKind::VerifyCatalogSelection {
                selected_revision: 1,
                ..
            })
        ));
        assert!(shell.launcher.catalog_selection_busy);
        assert!(!shell.launcher.can_launch());

        shell.apply_result(WorkerResult::CatalogSelectionFailed(
            "independent receipt chain mismatch".into(),
        ));
        assert!(!shell.launcher.catalog_selection_busy);
        assert!(
            shell
                .launcher
                .catalog_selection_status
                .as_deref()
                .unwrap()
                .contains("mismatch")
        );
        assert!(shell.launcher.form.catalog_runtime_selection.is_none());
    }

    #[test]
    fn loading_saved_launch_evidence_uses_the_configured_file_path() {
        let mut shell = ShellState::default();
        shell.launcher.form.catalog_runtime_evidence_file = "evidence.json".into();
        let (effect, request) = shell.handle(LauncherAction::LoadCatalogSelection);
        assert!(request.is_none());
        assert_eq!(
            effect,
            Effect::Job(JobKind::LoadCatalogSelection {
                evidence_file: "evidence.json".into(),
            })
        );
        assert!(shell.launcher.catalog_selection_busy);
    }

    #[test]
    fn evidence_writer_is_private_atomic_and_never_overwrites() {
        let dir = std::env::temp_dir().join(format!("apexes-ui-evidence-{}", Uuid::new_v4()));
        let path = dir.join("evidence.json");
        write_private_new_file(&path, br#"{"version":1}"#).unwrap();
        assert_eq!(fs::read(&path).unwrap(), br#"{"version":1}"#);
        assert!(write_private_new_file(&path, b"replacement").is_err());
        assert_eq!(fs::read(&path).unwrap(), br#"{"version":1}"#);
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(
                fs::metadata(&path).unwrap().permissions().mode() & 0o777,
                0o600
            );
        }
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn catalog_export_refuses_an_empty_receipt_chain_before_connecting_to_postgres() {
        let dir = std::env::temp_dir().join(format!("apexes-ui-empty-chain-{}", Uuid::new_v4()));
        fs::create_dir_all(&dir).unwrap();
        let input = dir.join("selection.json");
        let output = dir.join("runtime.json");
        fs::write(
            &input,
            br#"{"identity":{"account_id":"00000000-0000-0000-0000-000000000042","network":"mainnet","credentials_ref":"binance-main"},"receipts":[]}"#,
        ).unwrap();
        assert!(matches!(
            verify_catalog_selection(
                "postgres://invalid:invalid@127.0.0.1:1/apexes",
                input.to_str().unwrap(),
                1,
                output.to_str().unwrap(),
            ),
            WorkerResult::CatalogSelectionFailed(message)
                if message.contains("revision 1 is not present")
        ));
        assert!(!output.exists());
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn saved_evidence_loader_refuses_malformed_files_without_database_access() {
        let dir = std::env::temp_dir().join(format!("apexes-ui-bad-evidence-{}", Uuid::new_v4()));
        fs::create_dir_all(&dir).unwrap();
        let path = dir.join("bad.json");
        fs::write(&path, b"not json").unwrap();
        assert!(matches!(
            load_catalog_selection(path.to_str().unwrap()),
            WorkerResult::CatalogSelectionFailed(message) if message.contains("invalid evidence JSON")
        ));
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn refresh_cadence() {
        assert!(refresh_due(None));
        assert!(!refresh_due(Some(Instant::now())));
        assert!(refresh_due(Some(
            Instant::now() - REFRESH_EVERY - Duration::from_millis(1)
        )));
    }

    #[test]
    fn failed_jobs_become_notices_not_silence() {
        let mut shell = ShellState::default();
        shell.apply_result(WorkerResult::StopFailed {
            session_id: "a".into(),
            message: "still running".into(),
        });
        assert!(
            shell
                .launcher
                .notice
                .as_deref()
                .unwrap()
                .contains("still running")
        );
        shell.apply_result(WorkerResult::ForgetFailed {
            session_id: "a".into(),
            message: "nope".into(),
        });
        assert!(shell.launcher.notice.as_deref().unwrap().contains("nope"));
    }
}
