use super::*;
use apexes_strategy::OpenOrderQueryOutcome::*;
use chrono::TimeDelta;

fn base() -> Stamp {
    Stamp {
        wall: DateTime::from_timestamp(1_800_000_000, 0).unwrap(),
        monotonic: Instant::now(),
    }
}

fn offset(start: Stamp, wall_ms: i64, mono_ms: u64) -> Stamp {
    Stamp {
        wall: start.wall + TimeDelta::milliseconds(wall_ms),
        monotonic: start.monotonic + Duration::from_millis(mono_ms),
    }
}

#[test]
fn unavailable_until_actual_query_and_product_scoped() {
    let mut tracker = Tracker::default();
    let now = base();
    assert_eq!(tracker.snapshot(now), OpenOrderQueryHealth::default());
    let id = tracker.begin(Product::Spot, now).unwrap();
    let pending = tracker.snapshot(offset(now, 10, 12));
    let spot = pending.spot.unwrap();
    assert_eq!(spot.outcome, Pending);
    assert_eq!(spot.age_ms, 12);
    assert_eq!(spot.elapsed_ms, 12);
    assert_eq!(spot.started_at, now.wall);
    assert_eq!(spot.completed_at, None);
    assert!(pending.perpetual.is_none());
    tracker.finish(Product::Spot, id, Succeeded, offset(now, 15, 20));
    let query = tracker.snapshot(offset(now, 21, 30)).spot.unwrap();
    assert_eq!(query.outcome, Succeeded);
    assert_eq!(query.elapsed_ms, 20);
    assert_eq!(query.age_ms, 10);
    assert_eq!(query.completed_at, Some(offset(now, 15, 20).wall));
    assert_eq!(query.sampled_at, offset(now, 21, 30).wall);
}

#[test]
fn independent_product_outcomes_never_replace_one_another() {
    let mut tracker = Tracker::default();
    let now = base();
    let spot = tracker.begin(Product::Spot, now).unwrap();
    let perp = tracker.begin(Product::Perpetual, now).unwrap();
    tracker.finish(Product::Spot, spot, Failed, offset(now, 1, 1));
    let first = tracker.snapshot(offset(now, 2, 2));
    assert_eq!(first.spot.unwrap().outcome, Failed);
    assert_eq!(first.perpetual.unwrap().outcome, Pending);
    tracker.finish(Product::Perpetual, perp, Succeeded, offset(now, 3, 3));
    let both = tracker.snapshot(offset(now, 4, 4));
    assert_eq!(both.spot.unwrap().outcome, Failed);
    assert_eq!(both.perpetual.unwrap().outcome, Succeeded);
}

#[test]
fn new_attempt_revokes_old_success_and_old_guard_cannot_replace_it() {
    let mut tracker = Tracker::default();
    let now = base();
    let old = tracker.begin(Product::Spot, now).unwrap();
    tracker.finish(Product::Spot, old, Succeeded, offset(now, 1, 1));
    let latest = tracker.begin(Product::Spot, offset(now, 2, 2)).unwrap();
    assert_ne!(old, latest);
    tracker.finish(Product::Spot, old, Failed, now);
    assert_eq!(
        tracker.snapshot(offset(now, 3, 3)).spot.unwrap().outcome,
        Pending
    );
    tracker.finish(Product::Spot, latest, Cancelled, offset(now, 4, 4));
    tracker.finish(Product::Spot, latest, Succeeded, offset(now, 5, 5));
    let observed = tracker.snapshot(offset(now, 6, 6)).spot.unwrap();
    assert_eq!(observed.outcome, Cancelled);
    assert_eq!(observed.elapsed_ms, 2);
}

#[test]
fn exact_age_bound_both_clocks_and_no_read_refresh() {
    let mut tracker = Tracker::default();
    let now = base();
    let id = tracker.begin(Product::Spot, now).unwrap();
    tracker.finish(Product::Spot, id, Succeeded, now);
    assert_eq!(
        tracker
            .snapshot(offset(now, 30_000, 29_999))
            .spot
            .unwrap()
            .age_ms,
        30_000
    );
    let expired = Stamp {
        wall: now.wall + TimeDelta::milliseconds(30_000) + TimeDelta::nanoseconds(1),
        monotonic: now.monotonic + MAX_AGE,
    };
    assert!(tracker.snapshot(expired).spot.is_none());
    assert!(tracker.snapshot(offset(now, 30_001, 30_001)).spot.is_none());
    let next = tracker
        .begin(Product::Spot, offset(now, 30_002, 30_002))
        .unwrap();
    tracker.finish(Product::Spot, next, Failed, offset(now, 30_003, 30_003));
    assert!(tracker.snapshot(offset(now, 30_004, 60_004)).spot.is_none());
}

#[test]
fn pending_expiry_does_not_manufacture_failure_but_late_response_is_fresh() {
    let mut tracker = Tracker::default();
    let now = base();
    let id = tracker.begin(Product::Perpetual, now).unwrap();
    assert!(
        tracker
            .snapshot(offset(now, 31_000, 31_000))
            .perpetual
            .is_none()
    );
    tracker.finish(
        Product::Perpetual,
        id,
        Succeeded,
        offset(now, 32_000, 32_000),
    );
    let result = tracker
        .snapshot(offset(now, 32_001, 32_001))
        .perpetual
        .unwrap();
    assert_eq!(result.outcome, Succeeded);
    assert_eq!(result.elapsed_ms, 32_000);
    assert_eq!(result.age_ms, 1);
}

#[test]
fn wall_regression_clears_both_products_without_resurrection() {
    let mut tracker = Tracker::default();
    let now = base();
    let spot = tracker.begin(Product::Spot, now).unwrap();
    let perp = tracker
        .begin(Product::Perpetual, offset(now, 10, 10))
        .unwrap();
    tracker.finish(Product::Spot, spot, Succeeded, offset(now, 20, 20));
    assert_eq!(
        tracker.snapshot(offset(now, 19, 21)),
        OpenOrderQueryHealth::default()
    );
    tracker.finish(Product::Perpetual, perp, Succeeded, offset(now, 22, 22));
    assert_eq!(
        tracker.snapshot(offset(now, 22, 22)),
        OpenOrderQueryHealth::default()
    );
    assert!(tracker.begin(Product::Spot, offset(now, 21, 23)).is_none());
    assert!(tracker.begin(Product::Spot, offset(now, 24, 24)).is_some());
}

#[test]
fn monotonic_regression_during_completion_revokes_all() {
    let mut tracker = Tracker::default();
    let now = base();
    let id = tracker.begin(Product::Spot, offset(now, 1, 10)).unwrap();
    tracker
        .begin(Product::Perpetual, offset(now, 2, 11))
        .unwrap();
    tracker.finish(Product::Spot, id, Succeeded, offset(now, 3, 9));
    assert_eq!(
        tracker.snapshot(offset(now, 4, 12)),
        OpenOrderQueryHealth::default()
    );
}

#[test]
fn wrong_product_and_pending_completion_are_ignored() {
    let mut tracker = Tracker::default();
    let now = base();
    let id = tracker.begin(Product::Spot, now).unwrap();
    tracker.finish(Product::Perpetual, id, Succeeded, now);
    tracker.finish(Product::Spot, id, Pending, now);
    let snapshot = tracker.snapshot(now);
    assert_eq!(snapshot.spot.unwrap().outcome, Pending);
    assert!(snapshot.perpetual.is_none());
}

#[test]
fn generation_exhaustion_fails_closed() {
    let mut tracker = Tracker::default();
    let now = base();
    tracker.generation = u64::MAX - 1;
    let last = tracker.begin(Product::Spot, now).unwrap();
    assert_eq!(last, u64::MAX);
    assert!(tracker.begin(Product::Perpetual, now).is_none());
    tracker.finish(Product::Spot, last, Succeeded, now);
    assert_eq!(tracker.snapshot(now), OpenOrderQueryHealth::default());
}
