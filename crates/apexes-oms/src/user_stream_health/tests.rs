use super::*;
use Event::*;
use UserStreamState as State;
use chrono::TimeDelta;
use std::time::Instant;

fn base() -> Stamp {
    Stamp {
        wall: DateTime::from_timestamp(1_800_000_000, 0).unwrap(),
        monotonic: Instant::now(),
    }
}
fn offset(t: Stamp, wall_ms: i64, mono_ms: u64) -> Stamp {
    Stamp {
        wall: t.wall + TimeDelta::milliseconds(wall_ms),
        monotonic: t.monotonic + Duration::from_millis(mono_ms),
    }
}
fn spot(tracker: &mut Tracker, now: Stamp) -> UserStreamObservation {
    tracker.snapshot(now).spot.unwrap()
}

#[test]
fn lifecycle_is_product_scoped_and_frame_does_not_claim_reconciliation() {
    let t = base();
    let mut tracker = Tracker::default();
    assert_eq!(tracker.snapshot(t), UserStreamHealth::default());
    let id = tracker.begin(Product::Spot, t).unwrap();
    assert_eq!(spot(&mut tracker, t).state, State::Connecting);
    tracker.record(Product::Spot, id, Frame, t);
    assert_eq!(spot(&mut tracker, t).state, State::Connecting);
    tracker.record(Product::Spot, id, Connected, offset(t, 1, 1));
    let connected = spot(&mut tracker, offset(t, 1, 1));
    assert_eq!(connected.state, State::Connected);
    assert_eq!(connected.connected_at, Some(offset(t, 1, 1).wall));
    assert_eq!(connected.last_frame_at, None);
    tracker.record(Product::Spot, id, Frame, offset(t, 2, 2));
    let frame = spot(&mut tracker, offset(t, 4, 4));
    assert_eq!(frame.last_frame_at, Some(offset(t, 2, 2).wall));
    assert_eq!(frame.connected_at, connected.connected_at);
    assert_eq!(frame.age_ms, 2);
    assert!(tracker.snapshot(offset(t, 4, 4)).perpetual.is_none());
    tracker.record(Product::Spot, id, Disconnected, offset(t, 5, 5));
    let disconnected = spot(&mut tracker, offset(t, 5, 5));
    assert_eq!(disconnected.state, State::Disconnected);
    assert_eq!(disconnected.last_frame_at, None);
    assert_eq!(disconnected.connected_at, None);
    tracker.record(Product::Spot, id, Frame, offset(t, 6, 6));
    assert_eq!(
        spot(&mut tracker, offset(t, 6, 6)).state,
        State::Disconnected
    );
}

#[test]
fn new_generation_cannot_be_overwritten_by_old_task_or_other_product() {
    let t = base();
    let mut tracker = Tracker::default();
    let old = tracker.begin(Product::Spot, t).unwrap();
    let futures = tracker.begin(Product::Perpetual, t).unwrap();
    tracker.record(Product::Perpetual, futures, Connected, t);
    let new = tracker.begin(Product::Spot, t).unwrap();
    tracker.record(Product::Spot, new, Connected, t);
    for event in [Connecting, Connected, Frame, Disconnected] {
        tracker.record(Product::Spot, old, event, offset(t, 1, 1));
        tracker.record(Product::Perpetual, new, event, offset(t, 1, 1));
    }
    let view = tracker.snapshot(offset(t, 2, 2));
    assert_eq!(view.spot.unwrap().state, State::Connected);
    assert_eq!(view.perpetual.unwrap().state, State::Connected);
    assert!(view.spot.unwrap().last_frame_at.is_none());
    assert!(view.perpetual.unwrap().last_frame_at.is_none());
}

#[test]
fn freshness_boundary_and_late_frame_require_fresh_handshake() {
    let t = base();
    let mut tracker = Tracker::default();
    let id = tracker.begin(Product::Spot, t).unwrap();
    tracker.record(Product::Spot, id, Connected, t);
    let boundary = offset(t, 600_000, 600_000);
    assert_eq!(spot(&mut tracker, boundary).age_ms, 600_000);
    let expired = offset(t, 600_001, 600_001);
    assert!(tracker.snapshot(expired).spot.is_none());
    tracker.record(Product::Spot, id, Frame, expired);
    assert!(tracker.snapshot(expired).spot.is_none());
    tracker.record(Product::Spot, id, Connected, expired);
    assert_eq!(spot(&mut tracker, expired).state, State::Connected);
}

#[test]
fn accumulated_wall_jump_and_monotonic_stall_expire_both_products() {
    let t = base();
    let mut tracker = Tracker::default();
    let spot_id = tracker.begin(Product::Spot, t).unwrap();
    let perpetual = tracker.begin(Product::Perpetual, t).unwrap();
    tracker.record(Product::Spot, spot_id, Connected, t);
    tracker.record(Product::Perpetual, perpetual, Connected, t);
    let jump = offset(t, 400_000, 1);
    assert_eq!(spot(&mut tracker, jump).age_ms, 400_000);
    let boundary = offset(t, 400_000, 200_001);
    assert_eq!(spot(&mut tracker, boundary).age_ms, 600_000);
    let after = offset(t, 400_000, 200_002);
    assert_eq!(tracker.snapshot(after), UserStreamHealth::default());
}

#[test]
fn rollback_revokes_all_evidence_and_frames_cannot_restore_it() {
    let t = base();
    let mut tracker = Tracker::default();
    let a = tracker.begin(Product::Spot, t).unwrap();
    let b = tracker.begin(Product::Perpetual, t).unwrap();
    tracker.record(Product::Spot, a, Connected, offset(t, 10, 10));
    tracker.record(Product::Perpetual, b, Connected, offset(t, 10, 10));
    assert_eq!(
        tracker.snapshot(offset(t, 9, 11)),
        UserStreamHealth::default()
    );
    tracker.record(Product::Spot, a, Connected, offset(t, 10, 12));
    assert_eq!(
        tracker.snapshot(offset(t, 10, 12)),
        UserStreamHealth::default()
    );
    tracker.record(Product::Spot, a, Frame, offset(t, 11, 13));
    assert_eq!(
        tracker.snapshot(offset(t, 11, 13)),
        UserStreamHealth::default()
    );
    tracker.record(Product::Spot, a, Connected, offset(t, 12, 14));
    assert_eq!(
        spot(&mut tracker, offset(t, 12, 14)).state,
        State::Connected
    );
    assert!(tracker.snapshot(offset(t, 12, 14)).perpetual.is_none());
}

#[test]
fn new_task_during_regression_revokes_old_owner_even_without_evidence() {
    let t = base();
    let mut tracker = Tracker::default();
    let old = tracker.begin(Product::Spot, offset(t, 10, 10)).unwrap();
    tracker.record(Product::Spot, old, Connected, offset(t, 10, 10));
    let new = tracker.begin(Product::Spot, offset(t, 9, 11)).unwrap();
    tracker.record(Product::Spot, old, Connected, offset(t, 11, 12));
    assert_eq!(
        tracker.snapshot(offset(t, 11, 12)),
        UserStreamHealth::default()
    );
    tracker.record(Product::Spot, new, Connected, offset(t, 12, 13));
    assert_eq!(
        spot(&mut tracker, offset(t, 12, 13)).state,
        State::Connected
    );
}
