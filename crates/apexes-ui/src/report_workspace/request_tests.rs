use super::*;
use std::sync::{Arc, Barrier, mpsc};

fn primary_selection(fixture: &Fixture, id: &str) -> ReportSelection {
    ReportSelection::new(&fixture.root.display().to_string(), id, "").unwrap()
}

fn open(fixture: &Fixture, id: &str) -> LoadedReport {
    LoadedReport::Backtest(Box::new(
        ReportApp::new(ReportModel::load(&fixture.store, id).unwrap(), None).unwrap(),
    ))
}

#[test]
fn selected_result_digest_and_path_are_admitted_before_worker_io() {
    let good = "a".repeat(64);
    assert_eq!(
        ReportSelection::new(" /tmp/store ", &format!(" {good} "), " ").unwrap(),
        ReportSelection::new("/tmp/store", &good, "").unwrap()
    );
    for bad in [
        "",
        "abc",
        &"A".repeat(64),
        &"g".repeat(64),
        &"a".repeat(65),
        &format!("../{}", "a".repeat(61)),
        &format!("{}\n{}", "a".repeat(31), "b".repeat(32)),
    ] {
        assert!(ReportSelection::new("/tmp/store", bad, "").is_err());
    }
    for bad in ["", "   ", "path\nother", &"x".repeat(4097)] {
        assert!(ReportSelection::new(bad, &good, "").is_err());
    }
    for bad in ["short", &good, &"Z".repeat(64)] {
        assert!(ReportSelection::new("/tmp/store", &good, bad).is_err());
    }
}

#[test]
fn changed_selection_discards_loaded_report_even_before_new_submission() {
    let fixture = Fixture::new();
    let first = fixture.result("first", "dataset");
    let second = fixture.result("second", "dataset");
    let mut workspace = loaded_workspace(&fixture, &first, open(&fixture, &first));
    workspace.set_selection(fixture.root.display().to_string(), format!(" {first} "), "");
    assert!(workspace.has_report(), "same normalized selection");
    workspace.set_selection(fixture.root.display().to_string(), &first, &second);
    assert!(
        !workspace.has_report(),
        "comparison edit changes exact selection"
    );
    assert!(workspace.notice().unwrap().contains("Selection changed"));
    let mut workspace = loaded_workspace(&fixture, &first, open(&fixture, &first));
    workspace.set_selection("/tmp/other-store", first, "");
    assert!(
        !workspace.has_report(),
        "store edit changes exact selection"
    );
}

#[test]
fn failed_reload_cannot_preserve_previous_success() {
    let fixture = Fixture::new();
    let id = fixture.result("first", "dataset");
    let mut workspace = loaded_workspace(&fixture, &id, open(&fixture, &id));
    let worker = ReportWorker::spawn_with(|_| Err("receipt no longer admissible".into()));
    workspace.submit_load(&worker);
    assert!(!workspace.has_report());
    assert!(workspace.is_loading());
    workspace.complete(wait(&worker));
    assert!(!workspace.has_report());
    assert!(!workspace.is_loading());
    assert_eq!(workspace.notice(), Some("receipt no longer admissible"));
}

#[test]
fn worker_is_single_flight_even_when_completion_has_not_been_read() {
    let fixture = Fixture::new();
    let id = fixture.result("single", "dataset");
    let selection = primary_selection(&fixture, &id);
    let gate = Arc::new(Barrier::new(2));
    let entered = gate.clone();
    let (finished_tx, finished_rx) = mpsc::channel();
    let worker = ReportWorker::spawn_with(move |_| {
        entered.wait();
        finished_tx.send(()).unwrap();
        Err("completed".into())
    });
    let first = ReportRequest::new(selection.clone());
    worker.submit(first.clone()).unwrap();
    assert!(worker.busy());
    assert!(
        worker
            .submit(ReportRequest::new(selection.clone()))
            .is_err()
    );
    gate.wait();
    finished_rx.recv_timeout(Duration::from_secs(2)).unwrap();
    assert!(worker.busy());
    assert!(worker.submit(ReportRequest::new(selection)).is_err());
    let completion = wait(&worker);
    assert_eq!(completion.request, first);
    assert!(!worker.busy());
}

#[test]
fn editing_while_loading_discards_result_and_preserves_worker_bound() {
    let fixture = Fixture::new();
    let first = fixture.result("first", "dataset");
    let second = fixture.result("second", "dataset");
    let root = fixture.root.clone();
    let gate = Arc::new(Barrier::new(2));
    let entered = gate.clone();
    let worker = ReportWorker::spawn_with(move |selection| {
        entered.wait();
        let store = ResearchStore::open(&root).unwrap();
        ReportApp::new(
            ReportModel::load(&store, selection.primary()).unwrap(),
            None,
        )
        .map(|app| LoadedReport::Backtest(Box::new(app)))
        .map_err(|e| e.to_string())
    });
    let mut workspace = ReportWorkspace::default();
    workspace.set_selection(fixture.root.display().to_string(), &first, "");
    workspace.submit_load(&worker);
    assert!(workspace.is_loading());
    workspace.set_selection(fixture.root.display().to_string(), &second, "");
    assert!(!workspace.is_loading());
    workspace.submit_load(&worker);
    assert!(
        !workspace.is_loading(),
        "no queue for replacement while worker busy"
    );
    assert!(worker.busy());
    gate.wait();
    workspace.complete(wait(&worker));
    assert!(!workspace.has_report());
    assert!(workspace.notice().unwrap().contains("Selection changed"));
    workspace.submit_load(&worker);
    gate.wait();
    workspace.complete(wait(&worker));
    assert!(workspace.has_report());
    assert_eq!(
        workspace.report.as_ref().unwrap().result_ids(),
        (second.as_str(), None)
    );
}

#[test]
fn discarding_pending_then_reselecting_same_id_cannot_resurrect_completion() {
    let fixture = Fixture::new();
    let id = fixture.result("one", "dataset");
    let mut workspace = ReportWorkspace::default();
    workspace.set_selection(fixture.root.display().to_string(), &id, "");
    let worker = ReportWorker::spawn();
    workspace.submit_load(&worker);
    workspace.invalidate("Discarded");
    workspace.set_selection(fixture.root.display().to_string(), &id, "");
    assert!(worker.busy());
    workspace.complete(wait(&worker));
    assert!(!workspace.has_report());
    assert_eq!(workspace.notice(), Some("Discarded"));
    workspace.submit_load(&worker);
    workspace.complete(wait(&worker));
    assert!(workspace.has_report());
}

#[test]
fn stale_success_and_failure_cannot_overwrite_current_request() {
    let fixture = Fixture::new();
    let id = fixture.result("one", "dataset");
    let selection = primary_selection(&fixture, &id);
    let previous = ReportRequest::new(selection.clone());
    let current = ReportRequest::new(selection);
    assert_ne!(current.id, previous.id);
    let mut workspace = ReportWorkspace::default();
    workspace.set_selection(fixture.root.display().to_string(), &id, "");
    workspace.pending = Some(current.clone());
    workspace.complete(ReportCompletion {
        request: previous.clone(),
        result: Ok(open(&fixture, &id)),
    });
    assert!(!workspace.has_report());
    assert!(workspace.is_loading());
    workspace.complete(ReportCompletion {
        request: previous,
        result: Err("stale failure".into()),
    });
    assert!(workspace.is_loading());
    workspace.complete(ReportCompletion {
        request: current,
        result: Ok(open(&fixture, &id)),
    });
    assert!(workspace.has_report());
    assert!(!workspace.is_loading());
}

#[test]
fn report_identity_mismatch_refuses_even_with_current_request_tag() {
    let fixture = Fixture::new();
    let first = fixture.result("first", "dataset");
    let second = fixture.result("second", "dataset");
    let report = open(&fixture, &second);
    let mut workspace = ReportWorkspace::default();
    workspace.set_selection(fixture.root.display().to_string(), &first, "");
    let request = ReportRequest::new(workspace.selection().unwrap());
    workspace.pending = Some(request.clone());
    workspace.complete(ReportCompletion {
        request,
        result: Ok(report),
    });
    assert!(!workspace.has_report());
    assert!(!workspace.is_loading());
    assert!(workspace.notice().unwrap().contains("identities differ"));
}

#[test]
fn worker_disconnect_returns_selected_failure_and_does_not_stay_busy() {
    let fixture = Fixture::new();
    let id = fixture.result("one", "dataset");
    let worker = ReportWorker::spawn_with(|_| panic!("fixture worker disconnected"));
    let mut workspace = ReportWorkspace::default();
    workspace.set_selection(fixture.root.display().to_string(), id, "");
    workspace.submit_load(&worker);
    workspace.complete(wait(&worker));
    assert!(!workspace.has_report());
    assert!(!workspace.is_loading());
    assert!(!worker.busy());
    assert!(workspace.notice().unwrap().contains("worker has stopped"));
    workspace.submit_load(&worker);
    assert!(!workspace.is_loading());
}

#[test]
fn walk_forward_selection_refuses_comparison_and_kind_mismatch() {
    let fixture = Fixture::new();
    let id = fixture.result("first", "dataset");
    let other = fixture.result("second", "dataset");
    assert!(
        ReportSelection::new_with_kind(
            ReportKind::WalkForward,
            &fixture.root.display().to_string(),
            &id,
            &other,
        )
        .is_err()
    );

    let report = open(&fixture, &id);
    let mut workspace = ReportWorkspace::default();
    workspace.set_kind(ReportKind::WalkForward);
    workspace.set_selection(fixture.root.display().to_string(), &id, "");
    let request = ReportRequest::new(workspace.selection().unwrap());
    workspace.pending = Some(request.clone());
    workspace.complete(ReportCompletion {
        request,
        result: Ok(report),
    });
    assert!(!workspace.has_report());
    assert!(workspace.notice().unwrap().contains("identities differ"));
}
