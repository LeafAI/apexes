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

#[test]
fn six_slots_have_distinct_generations_and_do_not_overwrite_other_lookup_kinds() {
    let mut tracker = Tracker::default();
    let t = base();
    let kinds = [
        QueryKind::OpenOrders,
        QueryKind::ExchangeId,
        QueryKind::ClientId,
    ];
    let products = [Product::Spot, Product::Perpetual];
    let mut generations = Vec::new();
    for kind in kinds {
        for product in products {
            generations.push((kind, product, tracker.begin_kind(kind, product, t).unwrap()));
        }
    }
    for (index, &(kind, product, id)) in generations.iter().enumerate() {
        assert_eq!(id, index as u64 + 1);
        let outcome = match kind {
            QueryKind::OpenOrders => Succeeded,
            QueryKind::ExchangeId => NotFound,
            QueryKind::ClientId => Failed,
            _ => unreachable!("existing three-kind fixture"),
        };
        tracker.finish_kind(kind, product, id, outcome, offset(t, 1, 1));
    }
    for (kind, expected) in [
        (QueryKind::OpenOrders, Succeeded),
        (QueryKind::ExchangeId, NotFound),
        (QueryKind::ClientId, Failed),
    ] {
        let view = tracker.snapshot_kind(kind, offset(t, 2, 2));
        assert_eq!(view.spot.unwrap().outcome, expected);
        assert_eq!(view.perpetual.unwrap().outcome, expected);
    }
    let old = generations[2].2;
    let fresh = tracker
        .begin_kind(QueryKind::ExchangeId, Product::Spot, offset(t, 3, 3))
        .unwrap();
    tracker.finish_kind(QueryKind::ExchangeId, Product::Spot, old, Cancelled, t);
    tracker.finish_kind(QueryKind::ClientId, Product::Spot, fresh, Succeeded, t);
    let view = tracker.snapshot_kind(QueryKind::ExchangeId, offset(t, 4, 4));
    assert_eq!(view.spot.unwrap().outcome, Pending);
    assert_eq!(view.perpetual.unwrap().outcome, NotFound);
    assert_eq!(
        tracker
            .snapshot_kind(QueryKind::ClientId, offset(t, 4, 4))
            .spot
            .unwrap()
            .outcome,
        Failed
    );
}

#[test]
fn shared_clock_expires_other_kind_after_forward_jump_and_stall() {
    let mut tracker = Tracker::default();
    let t = base();
    let id = tracker
        .begin_kind(QueryKind::ClientId, Product::Spot, t)
        .unwrap();
    tracker.finish_kind(QueryKind::ClientId, Product::Spot, id, NotFound, t);
    let bulk = tracker
        .begin_kind(
            QueryKind::OpenOrders,
            Product::Perpetual,
            offset(t, 20_000, 1),
        )
        .unwrap();
    let edge = offset(t, 20_000, 10_001);
    assert_eq!(
        tracker
            .snapshot_kind(QueryKind::ClientId, edge)
            .spot
            .unwrap()
            .age_ms,
        30_000
    );
    let expired = Stamp {
        monotonic: edge.monotonic + Duration::from_nanos(1),
        ..edge
    };
    assert!(
        tracker
            .snapshot_kind(QueryKind::ClientId, expired)
            .spot
            .is_none()
    );
    assert!(
        tracker
            .snapshot_kind(QueryKind::ExchangeId, expired)
            .spot
            .is_none()
    );
    tracker.finish_kind(
        QueryKind::OpenOrders,
        Product::Perpetual,
        bulk,
        Succeeded,
        expired,
    );
    let view = tracker
        .snapshot_kind(QueryKind::OpenOrders, expired)
        .perpetual
        .unwrap();
    assert_eq!(view.age_ms, 0);
    assert_eq!(view.elapsed_ms, 10_000);
    assert!(
        tracker
            .snapshot_kind(QueryKind::ClientId, expired)
            .spot
            .is_none()
    );
}

#[test]
fn pending_lookup_elapsed_accumulates_across_independent_observation_calls() {
    let mut tracker = Tracker::default();
    let t = base();
    let id = tracker
        .begin_kind(QueryKind::ExchangeId, Product::Spot, t)
        .unwrap();
    assert!(
        tracker
            .snapshot_kind(QueryKind::ClientId, offset(t, 20_000, 1))
            .spot
            .is_none()
    );
    let edge = offset(t, 20_000, 10_001);
    let pending = tracker
        .snapshot_kind(QueryKind::ExchangeId, edge)
        .spot
        .unwrap();
    assert_eq!(pending.elapsed_ms, 30_000);
    assert_eq!(pending.age_ms, 30_000);
    let later = offset(t, 20_001, 10_002);
    assert!(
        tracker
            .snapshot_kind(QueryKind::ExchangeId, later)
            .spot
            .is_none()
    );
    tracker.finish_kind(QueryKind::ExchangeId, Product::Spot, id, Failed, later);
    let failed = tracker
        .snapshot_kind(QueryKind::ExchangeId, later)
        .spot
        .unwrap();
    assert_eq!(failed.elapsed_ms, 30_001);
    assert_eq!(failed.age_ms, 0);
}

#[test]
fn regression_in_one_kind_revokes_all_and_recovery_is_strict() {
    let mut tracker = Tracker::default();
    let t = base();
    let kinds = [
        QueryKind::OpenOrders,
        QueryKind::ExchangeId,
        QueryKind::ClientId,
    ];
    let mut ids = Vec::new();
    for kind in kinds {
        ids.push(
            tracker
                .begin_kind(kind, Product::Spot, offset(t, 10, 10))
                .unwrap(),
        );
        tracker
            .begin_kind(kind, Product::Perpetual, offset(t, 10, 10))
            .unwrap();
    }
    tracker.finish_kind(
        QueryKind::ClientId,
        Product::Spot,
        ids[2],
        Failed,
        offset(t, 9, 11),
    );
    let equal = offset(t, 10, 12);
    for (kind, id) in kinds.into_iter().zip(ids) {
        tracker.finish_kind(kind, Product::Spot, id, Succeeded, equal);
        assert_eq!(
            tracker.snapshot_kind(kind, equal),
            OpenOrderQueryHealth::default()
        );
        assert!(tracker.begin_kind(kind, Product::Spot, equal).is_none());
    }
    let later = offset(t, 11, 13);
    let next = tracker
        .begin_kind(QueryKind::ClientId, Product::Perpetual, later)
        .unwrap();
    tracker.finish_kind(
        QueryKind::ClientId,
        Product::Perpetual,
        next,
        NotFound,
        later,
    );
    let view = tracker.snapshot_kind(QueryKind::ClientId, later);
    assert!(view.spot.is_none());
    assert_eq!(view.perpetual.unwrap().outcome, NotFound);
    assert_eq!(
        tracker.snapshot_kind(QueryKind::OpenOrders, later),
        OpenOrderQueryHealth::default()
    );
}

#[test]
fn accumulated_elapsed_overflow_clears_every_kind_without_wrapping() {
    let mut tracker = Tracker::default();
    let t = base();
    tracker
        .begin_kind(QueryKind::ClientId, Product::Spot, t)
        .unwrap();
    tracker.watermark.as_mut().unwrap().elapsed = Duration::MAX;
    assert_eq!(
        tracker.snapshot_kind(QueryKind::ClientId, offset(t, 1, 1)),
        OpenOrderQueryHealth::default()
    );
    assert!(
        tracker
            .begin_kind(QueryKind::ExchangeId, Product::Spot, offset(t, 2, 2))
            .is_none()
    );
}

const ALL_KINDS: [QueryKind; 6] = [
    QueryKind::OpenOrders,
    QueryKind::ExchangeId,
    QueryKind::ClientId,
    QueryKind::ProtectiveIdentity,
    QueryKind::ExecutionSnapshot,
    QueryKind::FillHistory,
];

#[test]
fn execution_health_twelve_slots_are_independent_and_bounded() {
    let mut tracker = Tracker::default();
    let t = base();
    let mut generations = Vec::new();
    for kind in ALL_KINDS {
        for product in [Product::Spot, Product::Perpetual] {
            generations.push((kind, product, tracker.begin_kind(kind, product, t).unwrap()));
        }
    }
    assert_eq!(generations.len(), 12);
    for (index, &(kind, product, generation)) in generations.iter().enumerate() {
        assert_eq!(generation, index as u64 + 1);
        let outcome = if product == Product::Spot {
            Succeeded
        } else {
            Failed
        };
        tracker.finish_kind(kind, product, generation, outcome, offset(t, 1, 1));
    }
    for kind in ALL_KINDS {
        let snapshot = tracker.snapshot_kind(kind, offset(t, 2, 2));
        assert_eq!(snapshot.spot.unwrap().outcome, Succeeded);
        assert_eq!(snapshot.perpetual.unwrap().outcome, Failed);
    }
    let id = tracker
        .begin_kind(QueryKind::FillHistory, Product::Spot, offset(t, 3, 3))
        .unwrap();
    tracker.finish_kind(
        QueryKind::ExecutionSnapshot,
        Product::Spot,
        id,
        Succeeded,
        t,
    );
    tracker.finish_kind(QueryKind::FillHistory, Product::Perpetual, id, Failed, t);
    tracker.finish_kind(
        QueryKind::FillHistory,
        Product::Spot,
        generations[10].2,
        Cancelled,
        t,
    );
    let view = tracker.snapshot_kind(QueryKind::FillHistory, offset(t, 4, 4));
    assert_eq!(view.spot.unwrap().outcome, Pending);
    assert_eq!(view.perpetual.unwrap().outcome, Failed);
    assert_eq!(
        tracker
            .snapshot_kind(QueryKind::ExecutionSnapshot, offset(t, 4, 4))
            .spot
            .unwrap()
            .outcome,
        Succeeded
    );
}

#[test]
fn execution_health_regression_revokes_every_slot_and_stale_generation() {
    let t = base();
    let mut tracker = Tracker::default();
    let mut generations = Vec::new();
    for kind in ALL_KINDS {
        for product in [Product::Spot, Product::Perpetual] {
            let id = tracker
                .begin_kind(kind, product, offset(t, 10, 10))
                .unwrap();
            generations.push((kind, product, id));
            if product == Product::Spot {
                tracker.finish_kind(kind, product, id, Succeeded, offset(t, 10, 10));
            }
        }
    }
    assert_eq!(
        tracker.snapshot_kind(QueryKind::FillHistory, offset(t, 9, 11)),
        OpenOrderQueryHealth::default()
    );
    let equal = offset(t, 10, 12);
    for (kind, product, id) in generations {
        tracker.finish_kind(kind, product, id, Succeeded, equal);
        assert_eq!(
            tracker.snapshot_kind(kind, equal),
            OpenOrderQueryHealth::default()
        );
        assert!(tracker.begin_kind(kind, product, equal).is_none());
    }
    let later = offset(t, 11, 13);
    let fresh = tracker
        .begin_kind(QueryKind::ProtectiveIdentity, Product::Perpetual, later)
        .unwrap();
    tracker.finish_kind(
        QueryKind::ProtectiveIdentity,
        Product::Perpetual,
        fresh,
        NotFound,
        later,
    );
    let view = tracker.snapshot_kind(QueryKind::ProtectiveIdentity, later);
    assert_eq!(view.perpetual.unwrap().outcome, NotFound);
    assert!(view.spot.is_none());
    assert_eq!(
        tracker.snapshot_kind(QueryKind::ClientId, later),
        OpenOrderQueryHealth::default()
    );
}

#[test]
fn execution_health_pending_and_completion_age_share_conservative_clock() {
    let t = base();
    let mut tracker = Tracker::default();
    let fill = tracker
        .begin_kind(QueryKind::FillHistory, Product::Spot, t)
        .unwrap();
    let exec = tracker
        .begin_kind(QueryKind::ExecutionSnapshot, Product::Spot, t)
        .unwrap();
    tracker.finish_kind(
        QueryKind::ExecutionSnapshot,
        Product::Spot,
        exec,
        Succeeded,
        t,
    );
    tracker
        .begin_kind(
            QueryKind::ProtectiveIdentity,
            Product::Perpetual,
            offset(t, 20_000, 1),
        )
        .unwrap();
    let boundary = offset(t, 20_000, 10_001);
    assert_eq!(
        tracker
            .snapshot_kind(QueryKind::FillHistory, boundary)
            .spot
            .unwrap()
            .elapsed_ms,
        30_000
    );
    assert_eq!(
        tracker
            .snapshot_kind(QueryKind::ExecutionSnapshot, boundary)
            .spot
            .unwrap()
            .age_ms,
        30_000
    );
    let expired = offset(t, 20_001, 10_002);
    assert!(
        tracker
            .snapshot_kind(QueryKind::FillHistory, expired)
            .spot
            .is_none()
    );
    assert!(
        tracker
            .snapshot_kind(QueryKind::ExecutionSnapshot, expired)
            .spot
            .is_none()
    );
    tracker.finish_kind(QueryKind::FillHistory, Product::Spot, fill, Failed, expired);
    let observed = tracker
        .snapshot_kind(QueryKind::FillHistory, expired)
        .spot
        .unwrap();
    assert_eq!(observed.outcome, Failed);
    assert_eq!(observed.elapsed_ms, 30_001);
    assert_eq!(observed.age_ms, 0);
    assert!(
        tracker
            .snapshot_kind(QueryKind::ExecutionSnapshot, expired)
            .spot
            .is_none()
    );
}

#[test]
fn foreign_query_clear_revokes_pending_generation_without_affecting_other_scopes() {
    let t = base();
    let mut tracker = Tracker::default();
    let foreign = QueryKind::ForeignOpenOrders;
    let old = tracker.begin_kind(foreign, Product::Spot, t).unwrap();
    let perp = tracker.begin_kind(foreign, Product::Perpetual, t).unwrap();
    let bulk = tracker
        .begin_kind(QueryKind::OpenOrders, Product::Spot, t)
        .unwrap();
    tracker.clear_kind(foreign, Product::Spot, offset(t, 2, 2));
    tracker.finish_kind(foreign, Product::Spot, old, Succeeded, offset(t, 3, 3));
    let view = tracker.snapshot_kind(foreign, offset(t, 3, 3));
    assert!(view.spot.is_none());
    assert_eq!(view.perpetual.unwrap().outcome, Pending);
    let replacement = tracker
        .begin_kind(foreign, Product::Spot, offset(t, 4, 4))
        .unwrap();
    tracker.finish_kind(foreign, Product::Spot, old, Cancelled, offset(t, 5, 5));
    assert_eq!(
        tracker
            .snapshot_kind(foreign, offset(t, 5, 5))
            .spot
            .unwrap()
            .outcome,
        Pending
    );
    tracker.finish_kind(foreign, Product::Spot, replacement, Failed, offset(t, 6, 6));
    tracker.finish_kind(
        foreign,
        Product::Perpetual,
        perp,
        Succeeded,
        offset(t, 7, 7),
    );
    tracker.finish_kind(
        QueryKind::OpenOrders,
        Product::Spot,
        bulk,
        Succeeded,
        offset(t, 8, 8),
    );
    let view = tracker.snapshot_kind(foreign, offset(t, 8, 8));
    assert_eq!(view.spot.unwrap().outcome, Failed);
    assert_eq!(view.perpetual.unwrap().outcome, Succeeded);
    assert_eq!(
        tracker
            .snapshot_kind(QueryKind::OpenOrders, offset(t, 8, 8))
            .spot
            .unwrap()
            .outcome,
        Succeeded
    );
}

#[test]
fn foreign_query_expiry_and_clock_rollback_share_the_existing_evidence_clock() {
    let t = base();
    let mut tracker = Tracker::default();
    let kind = QueryKind::ForeignOpenOrders;
    let a = tracker.begin_kind(kind, Product::Spot, t).unwrap();
    tracker.finish_kind(kind, Product::Spot, a, Succeeded, t);
    let b = tracker.begin_kind(kind, Product::Perpetual, t).unwrap();
    let boundary = offset(t, 30_000, 30_000);
    assert_eq!(
        tracker.snapshot_kind(kind, boundary).spot.unwrap().age_ms,
        30_000
    );
    assert_eq!(
        tracker
            .snapshot_kind(kind, boundary)
            .perpetual
            .unwrap()
            .outcome,
        Pending
    );
    assert_eq!(
        tracker.snapshot_kind(kind, offset(t, 30_001, 30_001)),
        OpenOrderQueryHealth::default()
    );
    tracker.clear_kind(kind, Product::Spot, offset(t, 30_000, 30_002));
    tracker.finish_kind(
        kind,
        Product::Perpetual,
        b,
        Succeeded,
        offset(t, 30_001, 30_003),
    );
    assert_eq!(
        tracker.snapshot_kind(kind, offset(t, 30_001, 30_003)),
        OpenOrderQueryHealth::default()
    );
    assert!(
        tracker
            .begin_kind(kind, Product::Spot, offset(t, 30_001, 30_003))
            .is_none()
    );
    let next = tracker
        .begin_kind(kind, Product::Spot, offset(t, 30_002, 30_004))
        .unwrap();
    tracker.finish_kind(
        kind,
        Product::Spot,
        next,
        Succeeded,
        offset(t, 30_003, 30_005),
    );
    assert_eq!(
        tracker
            .snapshot_kind(kind, offset(t, 30_003, 30_005))
            .spot
            .unwrap()
            .outcome,
        Succeeded
    );
}

#[test]
fn bulk_capability_clear_does_not_touch_other_product_or_query_kinds() {
    let t = base();
    let mut tracker = Tracker::default();
    let kinds = [
        QueryKind::OpenOrders,
        QueryKind::ExchangeId,
        QueryKind::ClientId,
        QueryKind::ProtectiveIdentity,
        QueryKind::ExecutionSnapshot,
        QueryKind::FillHistory,
        QueryKind::ForeignOpenOrders,
        QueryKind::AccountWallet,
        QueryKind::AccountCommission,
    ];
    for kind in kinds {
        for product in [Product::Spot, Product::Perpetual] {
            let generation = tracker.begin_kind(kind, product, t).unwrap();
            tracker.finish_kind(kind, product, generation, Succeeded, t);
        }
    }
    tracker.clear_kind(QueryKind::OpenOrders, Product::Spot, offset(t, 1, 1));
    for kind in kinds {
        let view = tracker.snapshot_kind(kind, offset(t, 2, 2));
        assert_eq!(view.perpetual.unwrap().outcome, Succeeded);
        if kind == QueryKind::OpenOrders {
            assert!(view.spot.is_none());
        } else {
            assert_eq!(view.spot.unwrap().outcome, Succeeded);
        }
    }
}

#[test]
fn revoked_bulk_generation_cannot_overwrite_reenabled_product() {
    let t = base();
    let kind = QueryKind::OpenOrders;
    let product = Product::Perpetual;
    let mut tracker = Tracker::default();
    let revoked = tracker.begin_kind(kind, product, t).unwrap();
    tracker.clear_kind(kind, product, offset(t, 1, 1));
    let current = tracker.begin_kind(kind, product, offset(t, 2, 2)).unwrap();
    assert_ne!(revoked, current);
    for outcome in [Succeeded, Failed, Cancelled] {
        tracker.finish_kind(kind, product, revoked, outcome, offset(t, 3, 3));
        let view = tracker
            .snapshot_kind(kind, offset(t, 4, 4))
            .perpetual
            .unwrap();
        assert_eq!(view.outcome, Pending);
        assert_eq!(view.started_at, offset(t, 2, 2).wall);
    }
    tracker.finish_kind(kind, product, current, Succeeded, offset(t, 5, 5));
    assert_eq!(
        tracker
            .snapshot_kind(kind, offset(t, 6, 6))
            .perpetual
            .unwrap()
            .outcome,
        Succeeded
    );
}

#[test]
fn bulk_capability_clear_on_clock_regression_revokes_all_old_evidence() {
    let t = base();
    let mut tracker = Tracker::default();
    let kind = QueryKind::OpenOrders;
    let old = tracker.begin_kind(kind, Product::Perpetual, t).unwrap();
    let spot = tracker.begin_kind(kind, Product::Spot, t).unwrap();
    tracker.finish_kind(kind, Product::Spot, spot, Succeeded, offset(t, 20, 20));
    tracker.clear_kind(kind, Product::Spot, offset(t, 19, 21));
    assert_eq!(
        tracker.snapshot_kind(kind, offset(t, 20, 22)),
        OpenOrderQueryHealth::default()
    );
    tracker.finish_kind(kind, Product::Perpetual, old, Succeeded, offset(t, 21, 23));
    assert_eq!(
        tracker.snapshot_kind(kind, offset(t, 21, 23)),
        OpenOrderQueryHealth::default()
    );
    let recovered = tracker
        .begin_kind(kind, Product::Perpetual, offset(t, 22, 24))
        .unwrap();
    tracker.finish_kind(
        kind,
        Product::Perpetual,
        recovered,
        Succeeded,
        offset(t, 23, 25),
    );
    assert_eq!(
        tracker
            .snapshot_kind(kind, offset(t, 24, 26))
            .perpetual
            .unwrap()
            .outcome,
        Succeeded
    );
}

#[test]
fn account_read_slots_expire_and_regress_with_existing_transport_clock() {
    let t = base();
    let mut tracker = Tracker::default();
    let kinds = [QueryKind::AccountWallet, QueryKind::AccountCommission];
    for kind in kinds {
        let id = tracker.begin_kind(kind, Product::Spot, t).unwrap();
        tracker.finish_kind(kind, Product::Spot, id, Succeeded, t);
        tracker.begin_kind(kind, Product::Perpetual, t).unwrap();
    }
    for kind in kinds {
        let view = tracker.snapshot_kind(kind, offset(t, 20_000, 20_000));
        assert_eq!(view.spot.unwrap().age_ms, 20_000);
        assert_eq!(view.perpetual.unwrap().outcome, Pending);
    }
    for kind in kinds {
        let view = tracker.snapshot_kind(kind, offset(t, 20_000, 30_000));
        assert_eq!(view.spot.unwrap().age_ms, 30_000);
        assert_eq!(view.perpetual.unwrap().elapsed_ms, 30_000);
    }
    for kind in kinds {
        assert_eq!(
            tracker.snapshot_kind(kind, offset(t, 20_000, 30_001)),
            OpenOrderQueryHealth::default()
        );
    }
    let new = tracker
        .begin_kind(
            QueryKind::AccountWallet,
            Product::Spot,
            offset(t, 20_001, 30_002),
        )
        .unwrap();
    tracker.finish_kind(
        QueryKind::AccountWallet,
        Product::Spot,
        new,
        Succeeded,
        offset(t, 20_001, 30_002),
    );
    assert_eq!(
        tracker.snapshot_kind(QueryKind::AccountCommission, offset(t, 20_000, 30_003)),
        OpenOrderQueryHealth::default()
    );
    assert_eq!(
        tracker.snapshot_kind(QueryKind::AccountWallet, offset(t, 20_001, 30_004)),
        OpenOrderQueryHealth::default()
    );
    assert!(
        tracker
            .begin_kind(
                QueryKind::AccountCommission,
                Product::Perpetual,
                offset(t, 20_001, 30_004)
            )
            .is_none()
    );
    assert!(
        tracker
            .begin_kind(
                QueryKind::AccountCommission,
                Product::Perpetual,
                offset(t, 20_002, 30_005)
            )
            .is_some()
    );
}
