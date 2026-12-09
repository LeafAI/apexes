use super::*;

fn at(ms: i64) -> DateTime<Utc> {
    DateTime::from_timestamp_millis(1_800_000_000_000 + ms).unwrap()
}

fn window() -> SourceWindow {
    SourceWindow {
        started: at(0),
        decision: at(10_000),
    }
}

fn success() -> OpenOrderQueryObservation {
    OpenOrderQueryObservation {
        outcome: OpenOrderQueryOutcome::Succeeded,
        started_at: at(1000),
        completed_at: Some(at(2000)),
        sampled_at: at(3000),
        age_ms: 1000,
        elapsed_ms: 1000,
    }
}

fn group(row: OpenOrderQueryObservation, product: AssetClass) -> Option<OpenOrderQueryHealth> {
    Some(match product {
        AssetClass::Spot => OpenOrderQueryHealth {
            spot: Some(row),
            perpetual: None,
        },
        AssetClass::Perpetual => OpenOrderQueryHealth {
            spot: None,
            perpetual: Some(row),
        },
        _ => panic!("unsupported test product"),
    })
}

#[test]
fn exact_interval_success_is_bound_to_product_attempt_and_run() {
    let w = window();
    let row = success();
    for product in [AssetClass::Spot, AssetClass::Perpetual] {
        let g = group(row, product);
        for data in [
            (at(1000), at(2000)),
            (at(1100), at(1900)),
            (at(2000), at(2000)),
        ] {
            assert_eq!(w.transport(g, product, Some(data)), Some("succeeded"));
        }
        for data in [
            (at(999), at(2000)),
            (at(1000), at(2001)),
            (at(2000), at(1000)),
            (at(1000), at(10_001)),
            (at(-1), at(0)),
            (at(3000), at(3000)),
        ] {
            assert_eq!(w.transport(g, product, Some(data)), None);
        }
        assert_eq!(w.transport(g, product, None), None);
        assert_eq!(
            w.transport(
                g,
                if product == AssetClass::Spot {
                    AssetClass::Perpetual
                } else {
                    AssetClass::Spot
                },
                Some((at(1000), at(2000)))
            ),
            None
        );
    }
    let both = Some(OpenOrderQueryHealth {
        spot: Some(row),
        perpetual: Some(row),
    });
    assert_eq!(
        w.transport(both, AssetClass::Spot, Some((at(1000), at(2000)))),
        None
    );
    assert_eq!(
        w.transport(None, AssetClass::Spot, Some((at(1000), at(2000)))),
        None
    );
    assert_eq!(
        w.transport(
            Some(OpenOrderQueryHealth::default()),
            AssetClass::Spot,
            Some((at(1000), at(2000)))
        ),
        None
    );
}

#[test]
fn causal_sample_and_attempt_must_be_inside_selected_run() {
    let w = window();
    for row in [
        OpenOrderQueryObservation {
            started_at: at(-1),
            ..success()
        },
        OpenOrderQueryObservation {
            sampled_at: at(10_001),
            ..success()
        },
        OpenOrderQueryObservation {
            sampled_at: at(1999),
            ..success()
        },
        OpenOrderQueryObservation {
            completed_at: Some(at(999)),
            ..success()
        },
        OpenOrderQueryObservation {
            completed_at: Some(at(3001)),
            ..success()
        },
        OpenOrderQueryObservation {
            completed_at: None,
            ..success()
        },
        OpenOrderQueryObservation {
            elapsed_ms: 999,
            ..success()
        },
        OpenOrderQueryObservation {
            age_ms: 999,
            ..success()
        },
    ] {
        assert_eq!(
            w.transport(
                group(row, AssetClass::Spot),
                AssetClass::Spot,
                Some((at(1000), at(2000)))
            ),
            None,
            "{row:?}"
        );
    }
    let later_start = SourceWindow {
        started: at(1001),
        ..w
    };
    assert_eq!(
        later_start.transport(
            group(success(), AssetClass::Spot),
            AssetClass::Spot,
            Some((at(1000), at(2000)))
        ),
        None
    );
}

#[test]
fn conservative_age_includes_time_since_sampling_not_just_reported_age() {
    let g = group(success(), AssetClass::Spot);
    let data = Some((at(1000), at(2000)));
    let w = SourceWindow {
        started: at(0),
        decision: at(32_000),
    };
    assert_eq!(w.transport(g, AssetClass::Spot, data), Some("succeeded"));
    let beyond = SourceWindow {
        decision: at(32_000) + TimeDelta::nanoseconds(1),
        ..w
    };
    assert_eq!(beyond.transport(g, AssetClass::Spot, data), None);
    let conservative = OpenOrderQueryObservation {
        age_ms: 10_000,
        ..success()
    };
    assert_eq!(
        w.transport(
            group(conservative, AssetClass::Spot),
            AssetClass::Spot,
            data
        ),
        None
    );
    let too_old = OpenOrderQueryObservation {
        age_ms: 30_001,
        ..success()
    };
    assert_eq!(
        window().transport(group(too_old, AssetClass::Spot), AssetClass::Spot, data),
        None
    );
}

#[test]
fn diagnostic_outcomes_do_not_require_or_authenticate_cached_data() {
    let w = window();
    for (outcome, label) in [
        (OpenOrderQueryOutcome::Failed, "failed"),
        (OpenOrderQueryOutcome::NotFound, "not_found"),
        (OpenOrderQueryOutcome::Cancelled, "cancelled"),
    ] {
        let row = OpenOrderQueryObservation {
            outcome,
            ..success()
        };
        let g = group(row, AssetClass::Perpetual);
        assert_eq!(w.transport(g, AssetClass::Perpetual, None), Some(label));
        assert_eq!(
            w.transport(g, AssetClass::Perpetual, Some((at(1000), at(2000)))),
            Some(label)
        );
        assert_eq!(
            w.transport(
                group(
                    OpenOrderQueryObservation {
                        completed_at: None,
                        ..row
                    },
                    AssetClass::Perpetual
                ),
                AssetClass::Perpetual,
                None
            ),
            None
        );
    }
    let pending = OpenOrderQueryObservation {
        outcome: OpenOrderQueryOutcome::Pending,
        completed_at: None,
        elapsed_ms: 2000,
        age_ms: 2000,
        ..success()
    };
    assert_eq!(
        w.transport(
            group(pending, AssetClass::Perpetual),
            AssetClass::Perpetual,
            None
        ),
        Some("pending")
    );
    let inconsistent = OpenOrderQueryObservation {
        completed_at: Some(at(2000)),
        ..pending
    };
    assert_eq!(
        w.transport(
            group(inconsistent, AssetClass::Perpetual),
            AssetClass::Perpetual,
            None
        ),
        None
    );
    let expired = SourceWindow {
        decision: at(31_001),
        ..w
    };
    assert_eq!(
        expired.transport(
            group(pending, AssetClass::Perpetual),
            AssetClass::Perpetual,
            None
        ),
        None
    );
}

#[test]
fn source_window_exact_nanosecond_bounds_and_reversed_times() {
    let w = window();
    assert!(w.contains_interval(w.started, w.decision));
    assert!(!w.contains_interval(w.decision, w.started));
    assert!(!w.contains(w.started - TimeDelta::nanoseconds(1)));
    assert!(!w.contains(w.decision + TimeDelta::nanoseconds(1)));
    for age in [1, 5, 300] {
        let w = SourceWindow {
            started: at(0),
            decision: at(1_000_000),
        };
        let limit = TimeDelta::seconds(age);
        assert!(w.fresh(w.decision - limit, limit));
        assert!(!w.fresh(w.decision - limit - TimeDelta::nanoseconds(1), limit));
        assert!(!w.fresh(w.decision + TimeDelta::nanoseconds(1), limit));
    }
    let reversed = SourceWindow {
        started: w.decision,
        decision: w.started,
    };
    assert!(!reversed.contains_interval(w.started, w.decision));
}
