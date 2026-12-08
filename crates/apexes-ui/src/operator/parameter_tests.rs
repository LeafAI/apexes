use super::*;
use std::time::Duration;

struct Timeline {
    state: OperatorState,
    start: Instant,
    wall: DateTime<Utc>,
}

impl Timeline {
    fn new() -> Self {
        let mut this = Self {
            state: operator(),
            start: Instant::now(),
            wall: Utc::now(),
        };
        this.observe(0, 0, &[("threshold", dec!(5)), ("size", dec!(1))]);
        this
    }

    fn at(&self, seconds: u64) -> (Instant, DateTime<Utc>) {
        (
            self.start + Duration::from_secs(seconds),
            self.wall + chrono::Duration::seconds(seconds as i64),
        )
    }

    fn observe(&mut self, source: i64, received: u64, values: &[(&str, Decimal)]) {
        let mut sample = snapshot(values, false);
        sample.timestamp = self.wall + chrono::Duration::seconds(source);
        let (now, wall) = self.at(received);
        self.state.observe_parameters(&sample, now, wall);
        self.state.snapshot = Some(sample);
    }

    fn request(&mut self, name: &str, value: Decimal, seconds: u64) -> Requested {
        let (now, wall) = self.at(seconds);
        self.state
            .request_parameter_at(name.into(), value, now, wall)
    }

    fn review(&mut self, name: &str, seconds: u64) {
        let (now, wall) = self.at(seconds);
        self.state.review_parameter_at(name, now, wall);
    }

    fn fresh(&self, seconds: u64) -> bool {
        let (now, wall) = self.at(seconds);
        self.state.parameters_fresh_at(now, wall)
    }
}

#[test]
fn exact_parameter_requests_are_single_flight_and_independent() {
    let mut t = Timeline::new();
    assert!(matches!(
        t.request("threshold", dec!(7), 1),
        Requested::Send(_)
    ));
    assert!(matches!(
        t.request("threshold", dec!(8), 1),
        Requested::Refused(_)
    ));
    assert_eq!(t.state.pending_params["threshold"].value, dec!(7));
    assert!(matches!(t.request("size", dec!(2), 1), Requested::Send(_)));
    t.observe(2, 2, &[("threshold", dec!(7)), ("size", dec!(1))]);
    assert!(!t.state.pending_params.contains_key("threshold"));
    assert_eq!(t.state.pending_params["size"].value, dec!(2));
    assert!(matches!(
        t.request("threshold", dec!(8), 2),
        Requested::Send(_)
    ));
}

#[test]
fn same_observed_value_and_missing_parameter_do_not_manufacture_confirmation() {
    let mut t = Timeline::new();
    assert!(matches!(
        t.request("threshold", dec!(5), 1),
        Requested::Refused(_)
    ));
    assert!(matches!(
        t.request("absent", dec!(1), 1),
        Requested::Refused(_)
    ));
    assert!(t.state.pending_params.is_empty());
}

#[test]
fn direct_request_cannot_bypass_pending_or_freshness_fence() {
    let mut state = operator();
    let action = OperatorAction::SetParam {
        name: "threshold".into(),
        value: dec!(7),
    };
    assert!(matches!(
        state.request(action.clone()),
        Requested::Refused(_)
    ));
    state.apply(SessionMessage::Snapshot(snapshot(
        &[("threshold", dec!(5))],
        false,
    )));
    assert!(matches!(state.request(action.clone()), Requested::Send(_)));
    assert!(matches!(state.request(action), Requested::Refused(_)));
    assert_eq!(state.pending_params.len(), 1);
}

#[test]
fn exact_duplicate_does_not_refresh_the_observation_or_release_pending() {
    let mut t = Timeline::new();
    t.request("threshold", dec!(7), 1);
    t.observe(0, 9, &[("threshold", dec!(5)), ("size", dec!(1))]);
    assert!(t.fresh(10));
    assert!(!t.fresh(11));
    assert!(t.state.pending_params.contains_key("threshold"));
    assert!(matches!(
        t.request("size", dec!(2), 11),
        Requested::Refused(_)
    ));
}

#[test]
fn regressing_conflicting_or_future_snapshot_cannot_match_a_pending_request() {
    for source in [-1, 0, 20] {
        let mut t = Timeline::new();
        t.request("threshold", dec!(7), 1);
        t.state.param_edits.insert("size".into(), "2".into());
        t.observe(source, 2, &[("threshold", dec!(7)), ("size", dec!(1))]);
        assert!(t.state.pending_params.contains_key("threshold"));
        assert!(t.state.param_edits.is_empty());
        assert!(!t.fresh(2));
        assert!(!t.state.pending_params["threshold"].awaiting(t.at(2).0));
        t.observe(0, 3, &[("threshold", dec!(5)), ("size", dec!(1))]);
        assert!(
            !t.fresh(3),
            "same watermark cannot recover an invalid observation"
        );
        t.observe(4, 4, &[("threshold", dec!(7)), ("size", dec!(1))]);
        assert!(t.fresh(4));
        assert!(t.state.pending_params.is_empty());
    }
}

#[test]
fn stale_source_timestamp_is_not_a_fresh_receipt() {
    let mut t = Timeline::new();
    t.request("threshold", dec!(7), 1);
    t.observe(2, 20, &[("threshold", dec!(7)), ("size", dec!(1))]);
    assert!(!t.fresh(20));
    assert!(t.state.pending_params.contains_key("threshold"));
    t.observe(21, 21, &[("threshold", dec!(5)), ("size", dec!(1))]);
    assert!(t.fresh(21));
    t.review("threshold", 21);
    assert!(t.state.pending_params.is_empty());
}

#[test]
fn timeout_does_not_automatically_retry_or_clear_uncertain_outcome() {
    let mut t = Timeline::new();
    t.request("threshold", dec!(7), 1);
    assert!(t.state.pending_params["threshold"].awaiting(t.at(11).0));
    assert!(!t.state.pending_params["threshold"].awaiting(t.at(12).0));
    t.review("threshold", 12);
    assert!(
        t.state.pending_params.contains_key("threshold"),
        "stale baseline is not review evidence"
    );
    t.observe(12, 12, &[("threshold", dec!(5)), ("size", dec!(1))]);
    assert!(matches!(
        t.request("threshold", dec!(8), 12),
        Requested::Refused(_)
    ));
    t.review("threshold", 12);
    assert!(t.state.pending_params.is_empty());
    assert!(
        t.state
            .notice
            .as_deref()
            .unwrap()
            .contains("outcome is not proven")
    );
    assert!(matches!(
        t.request("threshold", dec!(8), 12),
        Requested::Send(_)
    ));
}

#[test]
fn uncorrelated_error_does_not_guess_which_request_failed() {
    let mut t = Timeline::new();
    t.request("threshold", dec!(7), 1);
    t.request("size", dec!(2), 1);
    t.state.apply(SessionMessage::Error {
        message: "uncorrelated rejection".into(),
    });
    assert_eq!(t.state.pending_params.len(), 2);
    assert!(
        t.state
            .pending_params
            .values()
            .all(|p| !p.awaiting(t.at(1).0))
    );
    t.review("threshold", 1);
    assert_eq!(t.state.pending_params.len(), 2);
    t.observe(2, 2, &[("threshold", dec!(5)), ("size", dec!(2))]);
    assert_eq!(t.state.pending_params.len(), 1);
    t.review("threshold", 2);
    assert!(t.state.pending_params.is_empty());
}

#[test]
fn changed_or_removed_observed_parameter_invalidates_only_its_draft() {
    let mut t = Timeline::new();
    t.state.param_edits.insert("threshold".into(), "7".into());
    t.state.param_edits.insert("size".into(), "3".into());
    t.observe(1, 1, &[("threshold", dec!(6)), ("size", dec!(1))]);
    assert!(!t.state.param_edits.contains_key("threshold"));
    assert_eq!(t.state.param_edits["size"], "3");
    t.observe(2, 2, &[("threshold", dec!(6))]);
    assert!(t.state.param_edits.is_empty());
}

#[test]
fn removed_pending_parameter_is_uncertain_not_a_confirmed_success() {
    let mut t = Timeline::new();
    t.request("threshold", dec!(7), 1);
    t.observe(2, 2, &[("size", dec!(1))]);
    assert!(!t.state.pending_params["threshold"].awaiting(t.at(2).0));
    t.review("threshold", 2);
    assert!(t.state.pending_params.is_empty());
    assert!(matches!(
        t.request("threshold", dec!(8), 2),
        Requested::Refused(_)
    ));
}

#[test]
fn queue_refusal_only_releases_exact_unqueued_parameter() {
    let mut t = Timeline::new();
    t.request("threshold", dec!(7), 1);
    t.request("size", dec!(2), 1);
    t.state.parameter_not_queued("threshold", dec!(8));
    assert_eq!(t.state.pending_params.len(), 2);
    t.state.parameter_not_queued("threshold", dec!(7));
    assert_eq!(t.state.pending_params.len(), 1);
    assert!(t.state.pending_params.contains_key("size"));
    assert_eq!(t.state.param_edits["threshold"], "7");
}

#[test]
fn session_identity_or_connection_change_drops_prior_drafts_and_pending() {
    let mut t = Timeline::new();
    t.request("threshold", dec!(7), 1);
    t.state.param_edits.insert("size".into(), "3".into());
    let mut sample = snapshot(&[("threshold", dec!(5)), ("size", dec!(1))], false);
    sample.timestamp = t.at(2).1;
    sample.identity = live_operator().snapshot.unwrap().identity;
    t.state.observe_parameters(&sample, t.at(2).0, t.at(2).1);
    t.state.snapshot = Some(sample);
    assert!(t.state.pending_params.is_empty());
    assert!(t.state.param_edits.is_empty());
    assert!(matches!(
        t.request("threshold", dec!(7), 2),
        Requested::Send(_)
    ));
    t.state.reset_transport();
    assert!(t.state.pending_params.is_empty());
    assert!(!t.fresh(2));
}

#[test]
fn role_change_requires_new_observation_without_assuming_pending_failure() {
    let mut t = Timeline::new();
    t.request("threshold", dec!(7), 1);
    t.state
        .apply(SessionMessage::Status(status("viewer", false)));
    assert!(!t.fresh(1));
    t.state
        .apply(SessionMessage::Status(status("operator", false)));
    assert!(!t.fresh(1));
    assert!(t.state.pending_params.contains_key("threshold"));
    t.observe(2, 2, &[("threshold", dec!(5)), ("size", dec!(1))]);
    assert!(t.fresh(2));
    t.review("threshold", 2);
    assert!(t.state.pending_params.is_empty());
}

#[test]
fn monotonic_receipt_expiration_remains_effective_after_wall_clock_moves_back() {
    let t = Timeline::new();
    assert!(!t.state.parameters_fresh_at(t.at(11).0, t.wall));
    assert!(
        !t.state
            .parameters_fresh_at(t.start - Duration::from_secs(1), t.wall)
    );
}

#[test]
fn actual_full_queue_preserves_already_enqueued_parameter_and_restores_refused_drafts() {
    let mut t = Timeline::new();
    let Requested::Send(first) = t.request("threshold", dec!(7), 1) else {
        panic!("first request refused")
    };
    let Requested::Send(second) = t.request("size", dec!(2), 1) else {
        panic!("second request refused")
    };
    let (tx, mut rx) = tokio::sync::mpsc::channel(1);
    crate::operator_view::enqueue_commands(&mut t.state, &tx, 1, vec![first, second]);
    assert!(rx.try_recv().is_ok());
    assert!(rx.try_recv().is_err());
    assert_eq!(t.state.pending_params["threshold"].value, dec!(7));
    assert!(!t.state.pending_params.contains_key("size"));
    assert_eq!(t.state.param_edits["size"], "2");
    assert!(
        t.state
            .notice
            .as_deref()
            .unwrap()
            .contains("queue unavailable")
    );
}

#[test]
fn actual_closed_queue_does_not_leave_unsent_requests_pending() {
    let mut t = Timeline::new();
    let Requested::Send(first) = t.request("threshold", dec!(7), 1) else {
        panic!("first request refused")
    };
    let Requested::Send(second) = t.request("size", dec!(2), 1) else {
        panic!("second request refused")
    };
    let (tx, rx) = tokio::sync::mpsc::channel(1);
    drop(rx);
    crate::operator_view::enqueue_commands(&mut t.state, &tx, 1, vec![first, second]);
    assert!(t.state.pending_params.is_empty());
    assert_eq!(t.state.param_edits["threshold"], "7");
    assert_eq!(t.state.param_edits["size"], "2");
}
