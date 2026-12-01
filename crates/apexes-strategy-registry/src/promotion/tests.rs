use std::collections::BTreeMap;

use chrono::Utc;
use sqlx::PgPool;

use super::journal::Command;
use super::*;
use uuid::Uuid;

fn release(strategy: &str, version: u32) -> VerifiedRelease {
    VerifiedRelease(ReleaseBinding {
        strategy: strategy.into(),
        version,
        source_hash: format!("source-{version}"),
        parameters: BTreeMap::new(),
        strategy_artifact: format!("strategy-{version}"),
        configuration_artifact: "config".into(),
        validation_plan: "plan".into(),
        validation_receipt: format!("receipt-{version}"),
        frozen_selection: "selection".into(),
        holdout_dataset: "dataset".into(),
        runtime: "runtime".into(),
    })
}

fn approval(
    id: &str,
    release: &VerifiedRelease,
    generation: u64,
    action: PromotionAction,
    expires_at_ms: i64,
) -> Approval {
    Approval {
        id: id.into(),
        approver: "reviewer".into(),
        reason: "reviewed retained validation".into(),
        action,
        expected_generation: generation,
        expires_at_ms,
        release: release.binding().clone(),
    }
}

fn activate(
    id: &str,
    release: &VerifiedRelease,
    generation: u64,
    action: PromotionAction,
) -> Command {
    Command::Activate {
        approval_id: id.into(),
        actor: "operator".into(),
        action,
        expected_generation: generation,
        release: release.binding().clone(),
    }
}

#[test]
fn approval_is_exact_expiring_generation_bound_and_separate_from_activation() {
    let one = release("strategy", 1);
    let two = release("strategy", 2);
    let mut state = PromotionSnapshot::default();
    let first = activate("first", &one, 0, PromotionAction::Promote);
    assert_eq!(state.apply(&first, 10), Decision::Refused);
    assert_eq!(
        state.apply(
            &Command::Approve {
                approval: approval("first", &one, 0, PromotionAction::Promote, 20),
            },
            10,
        ),
        Decision::Applied
    );
    assert_eq!(state.apply(&first, 20), Decision::Refused);
    let mut changed = one.clone();
    changed.0.configuration_artifact = "changed".into();
    assert_eq!(
        state.apply(
            &activate("first", &changed, 0, PromotionAction::Promote),
            11
        ),
        Decision::Refused
    );
    changed = one.clone();
    changed.0.holdout_dataset = "changed-dataset".into();
    assert_eq!(
        state.apply(
            &activate("first", &changed, 0, PromotionAction::Promote),
            11
        ),
        Decision::Refused
    );
    let mut self_approval = first.clone();
    if let Command::Activate { actor, .. } = &mut self_approval {
        *actor = "reviewer".into();
    }
    assert_eq!(state.apply(&self_approval, 11), Decision::Refused);
    assert_eq!(state.apply(&first, 11), Decision::Applied);
    assert_eq!(state.generation, 1);
    assert_eq!(state.apply(&first, 12), Decision::Refused);
    assert_eq!(
        state.apply(
            &Command::Approve {
                approval: approval("stale", &two, 0, PromotionAction::Promote, 50),
            },
            12,
        ),
        Decision::Refused
    );
    assert_eq!(state.active, Some(one.0.clone()));
}

#[test]
fn rollback_requires_new_approval_and_exact_previous_release() {
    let one = release("strategy", 1);
    let two = release("strategy", 2);
    let mut state = PromotionSnapshot::default();
    for (id, target, generation, action) in [
        ("one", &one, 0, PromotionAction::Promote),
        ("two", &two, 1, PromotionAction::Promote),
        ("rollback", &one, 2, PromotionAction::Rollback),
    ] {
        assert_eq!(
            state.apply(
                &Command::Approve {
                    approval: approval(id, target, generation, action, 100),
                },
                10,
            ),
            Decision::Applied
        );
        if action == PromotionAction::Rollback {
            assert_eq!(
                state.apply(&activate(id, &two, generation, action), 11),
                Decision::Refused
            );
        }
        assert_eq!(
            state.apply(&activate(id, target, generation, action), 11),
            Decision::Applied
        );
    }
    assert_eq!(state.generation, 3);
    assert_eq!(state.active, Some(one.0));
    assert_eq!(state.previous, Some(two.0));
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn concurrent_activation_and_rollback_replay() {
    let url = "postgres://apexes:apexes@localhost:5432/apexes";
    let store = PromotionStore::new(PgPool::connect(url).await.unwrap())
        .await
        .unwrap();
    let other = PromotionStore::new(PgPool::connect(url).await.unwrap())
        .await
        .unwrap();
    let strategy = format!("promotion-{}", Uuid::new_v4());
    let one = release(&strategy, 1);
    let two = release(&strategy, 2);
    let three = release(&strategy, 3);
    let expires = Utc::now().timestamp_millis() + 120_000;
    assert_eq!(
        store
            .approve(
                "approve-one",
                &one,
                approval("one", &one, 0, PromotionAction::Promote, expires)
            )
            .await
            .unwrap(),
        Decision::Applied
    );
    assert_eq!(
        store
            .activate(
                "activate-one",
                "one",
                "operator",
                PromotionAction::Promote,
                0,
                &one
            )
            .await
            .unwrap(),
        Decision::Applied
    );
    for (id, candidate) in [("two", &two), ("three", &three)] {
        assert_eq!(
            store
                .approve(
                    id,
                    candidate,
                    approval(id, candidate, 1, PromotionAction::Promote, expires)
                )
                .await
                .unwrap(),
            Decision::Applied
        );
    }
    let (a, b) = tokio::join!(
        store.activate(
            "activate-two",
            "two",
            "operator",
            PromotionAction::Promote,
            1,
            &two
        ),
        other.activate(
            "activate-three",
            "three",
            "operator",
            PromotionAction::Promote,
            1,
            &three
        )
    );
    assert!(matches!(
        (a.unwrap(), b.unwrap()),
        (Decision::Applied, Decision::Refused) | (Decision::Refused, Decision::Applied)
    ));
    let before = store.inspect(&strategy).await.unwrap();
    assert_eq!(before.generation, 2);
    assert_eq!(before.previous, Some(one.0.clone()));
    assert_eq!(
        store
            .approve(
                "approve-rollback",
                &one,
                approval("rollback", &one, 2, PromotionAction::Rollback, expires)
            )
            .await
            .unwrap(),
        Decision::Applied
    );
    for _ in 0..2 {
        assert_eq!(
            store
                .activate(
                    "activate-rollback",
                    "rollback",
                    "operator",
                    PromotionAction::Rollback,
                    2,
                    &one
                )
                .await
                .unwrap(),
            Decision::Applied
        );
    }
    drop(store);
    drop(other);
    let restored = PromotionStore::new(PgPool::connect(url).await.unwrap())
        .await
        .unwrap();
    let state = restored.inspect(&strategy).await.unwrap();
    assert_eq!(state.generation, 3);
    assert_eq!(state.active, Some(one.0));
    assert_eq!(state.previous, before.active);
}
