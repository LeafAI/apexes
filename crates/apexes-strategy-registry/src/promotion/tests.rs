use std::collections::BTreeMap;

use chrono::Utc;
use sqlx::PgPool;

use super::journal::Command;
use super::*;
use uuid::Uuid;

fn release(strategy: &str, version: u32) -> VerifiedRelease {
    VerifiedRelease(
        ReleaseBinding {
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
        },
        None,
    )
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
    let pool = PgPool::connect(url).await.unwrap();
    let store = PromotionStore::new(pool.clone()).await.unwrap();
    let other = PromotionStore::new(PgPool::connect(url).await.unwrap())
        .await
        .unwrap();
    let strategy = format!("promotion-{}", Uuid::new_v4());
    let one = release(&strategy, 1);
    let two = release(&strategy, 2);
    let three = release(&strategy, 3);
    assert_eq!(
        store.inspect(&strategy).await.unwrap(),
        PromotionSnapshot::default()
    );
    let created: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM release_promotion_stream WHERE strategy=$1)",
    )
    .bind(&strategy)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert!(!created);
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

#[test]
fn portable_audit_reproduces_promotion_rollback_and_refusals() {
    use super::journal::Entry;
    let one = release("audit-strategy", 1);
    let two = release("audit-strategy", 2);
    let mut snapshot = PromotionSnapshot::default();
    let mut rows = Vec::new();
    let mut append = |command| {
        let at_ms = 10 + rows.len() as i64;
        let decision = snapshot.apply(&command, at_ms);
        let ordinal = rows.len() as i64 + 1;
        rows.push((
            ordinal,
            format!("operation-{ordinal}"),
            serde_json::to_string(&Entry {
                at_ms,
                command,
                decision,
            })
            .unwrap(),
        ));
    };
    append(activate("missing", &one, 0, PromotionAction::Promote));
    for (id, target, generation, action) in [
        ("one", &one, 0, PromotionAction::Promote),
        ("two", &two, 1, PromotionAction::Promote),
        ("back", &one, 2, PromotionAction::Rollback),
    ] {
        append(Command::Approve {
            approval: approval(id, target, generation, action, 100),
        });
        append(activate(id, target, generation, action));
    }
    let audit = PromotionAudit {
        schema_version: 1,
        strategy: "audit-strategy".into(),
        rows,
    };
    let report = audit.replay().unwrap();
    assert_eq!(report.historical_snapshot, snapshot);
    assert_eq!(report.applied, 6);
    assert_eq!(report.refused, 1);
    assert_eq!(report.historical_snapshot.generation, 3);
    assert_eq!(report.historical_snapshot.active, Some(one.0));
    let wire = audit.encode(&report.selection).unwrap();
    assert_eq!(
        PromotionAudit::decode(wire.as_slice(), &report.selection)
            .unwrap()
            .verify(&report.selection)
            .unwrap(),
        report
    );
    let original = serde_json::to_value(&audit).unwrap();
    for i in 0..6 {
        let mut value = original.clone();
        match i {
            0 => {
                value["rows"].as_array_mut().unwrap().pop();
            }
            1 => value["rows"].as_array_mut().unwrap().swap(0, 1),
            2 => value["rows"][1][1] = value["rows"][0][1].clone(),
            3 => value["rows"][0][1] = serde_json::json!("substituted-operation"),
            4 => {
                let entry = value["rows"][0][2].as_str().unwrap();
                value["rows"][0][2] = serde_json::json!(format!("{entry} "));
            }
            _ => value["schema_version"] = serde_json::json!(2),
        }
        assert!(
            PromotionAudit::decode(
                serde_json::to_vec(&value).unwrap().as_slice(),
                &report.selection
            )
            .is_err()
        );
    }
    let wrong = AuditSelection {
        sha256: "0".repeat(64),
        ..report.selection
    };
    assert!(audit.verify(&wrong).is_err());
    assert!(audit.encode(&wrong).is_err());
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn portable_promotion_export_matches_database_and_does_not_create_stream() {
    let pool = match std::env::var("APEXES_PROMOTION_AUDIT_TEST_POSTGRES_URL") {
        Ok(url) => {
            let pool = PgPool::connect(&url).await.unwrap();
            let isolated: bool = sqlx::query_scalar("SELECT pg_catalog.inet_server_addr() IS NULL AND pg_catalog.current_setting('listen_addresses') = '' AND current_user = 'qualification' AND pg_catalog.current_database() = 'postgres'").fetch_one(&pool).await.unwrap();
            assert!(
                isolated,
                "override requires disposable socket-only qualification cluster"
            );
            pool
        }
        Err(std::env::VarError::NotPresent) => {
            PgPool::connect("postgres://apexes:apexes@localhost:5432/apexes")
                .await
                .unwrap()
        }
        Err(e) => panic!("invalid database override: {e}"),
    };
    let store = PromotionStore::new(pool.clone()).await.unwrap();
    let strategy = format!("audit-{}", Uuid::new_v4());
    let (empty_audit, empty_selection) = store.export_audit(&strategy).await.unwrap();
    assert_eq!(empty_selection.sequence, 0);
    assert!(empty_audit.rows.is_empty());
    let exists: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM release_promotion_stream WHERE strategy=$1)",
    )
    .bind(&strategy)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert!(!exists);
    let target = release(&strategy, 1);
    let expires = Utc::now().timestamp_millis() + 120000;
    assert_eq!(
        store
            .approve(
                "approval",
                &target,
                approval("one", &target, 0, PromotionAction::Promote, expires)
            )
            .await
            .unwrap(),
        Decision::Applied
    );
    assert_eq!(
        store
            .activate(
                "activation",
                "one",
                "operator",
                PromotionAction::Promote,
                0,
                &target
            )
            .await
            .unwrap(),
        Decision::Applied
    );
    let (audit, selection) = store.export_audit(&strategy).await.unwrap();
    let report = audit.verify(&selection).unwrap();
    assert_eq!(
        report.historical_snapshot,
        store.inspect(&strategy).await.unwrap()
    );
    assert_eq!(selection.sequence, 2);
    assert_eq!(store.export_audit(&strategy).await.unwrap().1, selection);
    assert_eq!(
        store
            .activate(
                "stale",
                "one",
                "operator",
                PromotionAction::Promote,
                0,
                &target
            )
            .await
            .unwrap(),
        Decision::Refused
    );
    let (later, later_selection) = store.export_audit(&strategy).await.unwrap();
    assert_eq!(later_selection.sequence, 3);
    assert!(later.verify(&selection).is_err());
    assert_eq!(audit.verify(&selection).unwrap(), report);
    assert_eq!(later.verify(&later_selection).unwrap().refused, 1);
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn runtime_lease_pins_active_release_until_process_stops() {
    use std::time::Duration;

    let url = "postgres://apexes:apexes@localhost:5432/apexes";
    let pool = PgPool::connect(url).await.unwrap();
    let store = PromotionStore::new(pool.clone()).await.unwrap();
    let other = store.clone();
    let strategy = format!("lease-{}", Uuid::new_v4());
    let one = release(&strategy, 1);
    let two = release(&strategy, 2);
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
    assert_eq!(
        store
            .approve(
                "approve-two",
                &two,
                approval("two", &two, 1, PromotionAction::Promote, expires)
            )
            .await
            .unwrap(),
        Decision::Applied
    );

    let lease = store.acquire_runtime_lease(&one).await.unwrap();
    assert_eq!(lease.strategy(), strategy.as_str());
    assert_eq!(lease.generation(), 1);
    assert_eq!(lease.release_binding(), one.binding());
    assert_eq!(
        store.inspect(&strategy).await.unwrap().active,
        Some(one.binding().clone())
    );

    let mut activation = tokio::spawn(async move {
        other
            .activate(
                "activate-two",
                "two",
                "operator",
                PromotionAction::Promote,
                1,
                &two,
            )
            .await
    });
    assert!(
        tokio::time::timeout(Duration::from_millis(75), &mut activation)
            .await
            .is_err(),
        "promotion must wait while a live runtime holds the release lock"
    );
    lease.release().await.unwrap();
    assert_eq!(activation.await.unwrap().unwrap(), Decision::Applied);

    assert!(store.acquire_runtime_lease(&one).await.is_err());
    let next = store
        .acquire_runtime_lease(&release(&strategy, 2))
        .await
        .unwrap();
    assert_eq!(next.generation(), 2);
    drop(next);
    let after_drop = store
        .acquire_runtime_lease(&release(&strategy, 2))
        .await
        .unwrap();
    after_drop.release().await.unwrap();
    pool.close().await;
}
