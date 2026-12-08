//! A separate bounded read-only worker. One selection may be queued,
//! executing, or completed but unread. Canceling a view does not cancel
//! filesystem verification or free the worker's slot prematurely.
use crate::backtest_report::{ReportApp, ReportModel};
use apexes_research::ResearchStore;
use std::cell::RefCell;
use std::sync::mpsc::{self, Receiver, SyncSender, TryRecvError};
use uuid::Uuid;

const MAX_STORE_PATH_BYTES: usize = 4096;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReportSelection {
    store_path: String,
    primary: String,
    comparison: Option<String>,
}

impl ReportSelection {
    pub fn new(store_path: &str, primary: &str, comparison: &str) -> Result<Self, &'static str> {
        let (store_path, primary, comparison) =
            (store_path.trim(), primary.trim(), comparison.trim());
        if store_path.is_empty() || primary.is_empty() {
            return Err("Choose an existing research store and an exact primary result ID.");
        }
        if store_path.len() > MAX_STORE_PATH_BYTES || store_path.chars().any(char::is_control) {
            return Err("Invalid research store path.");
        }
        if !comparison.is_empty() && comparison == primary {
            return Err("Primary and comparison result IDs must be distinct.");
        }
        let valid_id = |id: &str| {
            id.len() == 64
                && id
                    .bytes()
                    .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        };
        if !valid_id(primary) || (!comparison.is_empty() && !valid_id(comparison)) {
            return Err("Result IDs must be exact 64-character lowercase hexadecimal digests.");
        }
        Ok(Self {
            store_path: store_path.to_owned(),
            primary: primary.to_owned(),
            comparison: (!comparison.is_empty()).then(|| comparison.to_owned()),
        })
    }
    pub fn primary(&self) -> &str {
        &self.primary
    }
    pub fn comparison(&self) -> Option<&str> {
        self.comparison.as_deref()
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReportRequest {
    pub id: Uuid,
    pub selection: ReportSelection,
}
impl ReportRequest {
    pub fn new(selection: ReportSelection) -> Self {
        Self {
            id: Uuid::new_v4(),
            selection,
        }
    }
}

pub struct ReportCompletion {
    pub request: ReportRequest,
    pub result: Result<ReportApp, String>,
}

pub struct ReportWorker {
    jobs: SyncSender<ReportRequest>,
    results: Receiver<ReportCompletion>,
    outstanding: RefCell<Option<ReportRequest>>,
}

impl ReportWorker {
    pub fn spawn() -> Self {
        Self::spawn_with(load)
    }

    pub(crate) fn spawn_with(
        loader: impl Fn(&ReportSelection) -> Result<ReportApp, String> + Send + 'static,
    ) -> Self {
        let (jobs, job_rx) = mpsc::sync_channel::<ReportRequest>(1);
        let (result_tx, results) = mpsc::sync_channel(1);
        std::thread::Builder::new()
            .name("apexes-report-verifier".into())
            .spawn(move || {
                while let Ok(request) = job_rx.recv() {
                    let result = loader(&request.selection);
                    if result_tx
                        .send(ReportCompletion { request, result })
                        .is_err()
                    {
                        return;
                    }
                }
            })
            .ok();
        Self {
            jobs,
            results,
            outstanding: RefCell::new(None),
        }
    }

    pub fn busy(&self) -> bool {
        self.outstanding.borrow().is_some()
    }

    pub fn submit(&self, request: ReportRequest) -> Result<(), &'static str> {
        let mut outstanding = self.outstanding.borrow_mut();
        if outstanding.is_some() {
            return Err("A report verification is still in progress.");
        }
        self.jobs
            .try_send(request.clone())
            .map_err(|_| "The report worker has stopped; restart the application.")?;
        *outstanding = Some(request);
        Ok(())
    }

    pub fn poll(&self) -> Option<ReportCompletion> {
        let mut outstanding = self.outstanding.borrow_mut();
        let expected = outstanding.as_ref()?;
        match self.results.try_recv() {
            Ok(completion) => {
                let matches = &completion.request == expected;
                let request = outstanding.take().expect("outstanding request");
                Some(if matches {
                    completion
                } else {
                    ReportCompletion {
                        request,
                        result: Err("Unexpected report-worker response.".into()),
                    }
                })
            }
            Err(TryRecvError::Empty) => None,
            Err(TryRecvError::Disconnected) => Some(ReportCompletion {
                request: outstanding.take().expect("outstanding request"),
                result: Err("The report worker has stopped; restart the application.".into()),
            }),
        }
    }
}

fn load(selection: &ReportSelection) -> Result<ReportApp, String> {
    let store = ResearchStore::open(&selection.store_path)
        .map_err(|error| format!("cannot open existing research store: {error}"))?;
    let primary = ReportModel::load(&store, selection.primary())
        .map_err(|error| format!("cannot load selected result: {error}"))?;
    let comparison = selection
        .comparison()
        .map(|id| {
            ReportModel::load(&store, id)
                .map_err(|error| format!("cannot load comparison result: {error}"))
        })
        .transpose()?;
    ReportApp::new(primary, comparison)
        .map_err(|error| format!("selected results cannot be displayed together: {error}"))
}
