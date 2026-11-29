//! Test-only committed fixture rows. No production commit path.
use super::*;
use apexes_live_trading::{
    final_stop_staging::RetainedStopReceipt,
    periodic_batch::{PeriodicBatchProposal, inspect_acknowledged_periodic_batch},
    periodic_candidate_receipt::{PeriodicCandidateReceipt, PeriodicCandidateReceiptSelection},
};
use sqlx::{Connection, PgConnection, PgPool};

async fn insert(
    conn: &mut PgConnection,
    proposal: &PeriodicBatchProposal,
    attachments: &[Vec<u8>],
) {
    sqlx::query("INSERT INTO strategy_checkpoint_batch VALUES (TRUE,$1,$2,$3,$4,$5)")
        .bind(OWNER)
        .bind(serde_json::to_string(proposal.predecessor()).unwrap())
        .bind(proposal.sha256())
        .bind(attachments.len() as i32)
        .bind(attachments.iter().map(|a| a.len() as i64).sum::<i64>())
        .execute(&mut *conn)
        .await
        .unwrap();
    for (i, (member, bytes)) in proposal.members().iter().zip(attachments).enumerate() {
        sqlx::query("INSERT INTO strategy_checkpoint_batch_members VALUES ($1,$2,$3,$4)")
            .bind(i as i32)
            .bind(proposal.sha256())
            .bind(serde_json::to_string(member).unwrap())
            .bind(bytes)
            .execute(&mut *conn)
            .await
            .unwrap();
    }
}

pub(super) async fn exercise(
    fixture: &Fixture,
    terminal: &apexes_oms::CoherentCheckpointReceipt,
    proposal: &PeriodicBatchProposal,
    retained: &[RetainedStopReceipt],
) {
    let attachments = retained
        .iter()
        .map(|r| std::fs::read(&r.path).unwrap())
        .collect::<Vec<_>>();
    let receipts = retained
        .iter()
        .map(|r| PeriodicCandidateReceipt::read(&r.path, &r.sha256).unwrap())
        .collect::<Vec<_>>();
    let selections = receipts
        .iter()
        .zip(retained)
        .map(|(r, s)| PeriodicCandidateReceiptSelection {
            receipt: r,
            sha256: &s.sha256,
        })
        .collect::<Vec<_>>();
    let (last, earlier) = selections.split_last().unwrap();
    let pool = PgPool::connect(&fixture.url).await.unwrap();
    // Existing single-boundary lookup works without batch rows.
    let mut store = fixture.store().await;
    store.verify_coherent_boundary(terminal).await.unwrap();
    assert!(
        inspect_acknowledged_periodic_batch(
            &mut store,
            earlier,
            *last,
            proposal.sha256(),
            terminal
        )
        .await
        .is_err()
    );
    drop(store);
    let mut tx = pool.begin().await.unwrap();
    insert(&mut tx, proposal, &attachments).await;
    tx.rollback().await.unwrap();
    let mut disconnected = PgConnection::connect(&fixture.url).await.unwrap();
    sqlx::query("BEGIN")
        .execute(&mut disconnected)
        .await
        .unwrap();
    insert(&mut disconnected, proposal, &attachments).await;
    disconnected.close().await.unwrap();
    let count: i64 = sqlx::query_scalar("SELECT count(*) FROM strategy_checkpoint_batch")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(count, 0);
    // Deliberately seed a committed batch in test SQL, AFTER the real
    // single-boundary commit. This is not an atomic production writer.
    let mut tx = pool.begin().await.unwrap();
    insert(&mut tx, proposal, &attachments).await;
    tx.commit().await.unwrap();
    let mut store = fixture.store().await;
    for _ in 0..2 {
        assert_eq!(
            inspect_acknowledged_periodic_batch(
                &mut store,
                earlier,
                *last,
                proposal.sha256(),
                terminal
            )
            .await
            .unwrap(),
            *proposal
        );
    }
    store.verify_coherent_boundary(terminal).await.unwrap();
    assert!(
        inspect_acknowledged_periodic_batch(&mut store, earlier, *last, &"0".repeat(64), terminal)
            .await
            .is_err()
    );
    let mut wrong = terminal.clone();
    wrong.fill_sequence += 1;
    assert!(
        inspect_acknowledged_periodic_batch(&mut store, earlier, *last, proposal.sha256(), &wrong)
            .await
            .is_err()
    );
    let mut busy = pool.begin().await.unwrap();
    sqlx::query("LOCK TABLE strategy_checkpoint_batch_members IN ACCESS EXCLUSIVE MODE NOWAIT")
        .execute(&mut *busy)
        .await
        .unwrap();
    assert!(
        inspect_acknowledged_periodic_batch(
            &mut store,
            earlier,
            *last,
            proposal.sha256(),
            terminal
        )
        .await
        .is_err()
    );
    busy.rollback().await.unwrap();
    // Each committed damage must refuse inspection, even with the
    // original selected manifest and exact external attachments.
    for damage in [
        "DELETE FROM strategy_checkpoint_batch_members WHERE ordinal=0",
        "UPDATE strategy_checkpoint_batch_members SET attachment=decode('00','hex') WHERE ordinal=0",
        "UPDATE strategy_checkpoint_batch_members SET attachment=set_byte(attachment,0,0) WHERE ordinal=0",
        "INSERT INTO strategy_checkpoint_batch_members SELECT 16,batch_sha256,member,attachment FROM strategy_checkpoint_batch_members WHERE ordinal=0",
        "UPDATE strategy_checkpoint_batch_members SET member='{}' WHERE ordinal=0",
        "UPDATE strategy_checkpoint_batch_members SET ordinal=16 WHERE ordinal=0",
        "UPDATE strategy_checkpoint_batch SET owner='wrong-owner' WHERE singleton",
        "UPDATE strategy_checkpoint_batch SET predecessor='{}' WHERE singleton",
        "UPDATE strategy_checkpoint_batch SET member_count=17 WHERE singleton",
        "UPDATE strategy_checkpoint_batch SET attachment_bytes=1 WHERE singleton",
    ] {
        sqlx::query(damage).execute(&pool).await.unwrap();
        assert!(
            inspect_acknowledged_periodic_batch(
                &mut store,
                earlier,
                *last,
                proposal.sha256(),
                terminal
            )
            .await
            .is_err(),
            "{damage}"
        );
        let mut tx = pool.begin().await.unwrap();
        sqlx::query("DELETE FROM strategy_checkpoint_batch_members")
            .execute(&mut *tx)
            .await
            .unwrap();
        sqlx::query("DELETE FROM strategy_checkpoint_batch")
            .execute(&mut *tx)
            .await
            .unwrap();
        insert(&mut tx, proposal, &attachments).await;
        tx.commit().await.unwrap();
    }
    let original_claim = serde_json::to_string(proposal.predecessor()).unwrap();
    let boundary_json = serde_json::to_string(terminal).unwrap();
    for (damage, restore, bytes) in [
        (
            "UPDATE strategy_checkpoint_startup_claim SET receipt='{}' WHERE singleton",
            "UPDATE strategy_checkpoint_startup_claim SET receipt=$1 WHERE singleton",
            &original_claim,
        ),
        (
            "UPDATE strategy_checkpoint_boundary SET receipt='{}' WHERE singleton",
            "UPDATE strategy_checkpoint_boundary SET receipt=$1 WHERE singleton",
            &boundary_json,
        ),
        (
            "UPDATE strategy_checkpoint_head SET receipt='{}' WHERE singleton",
            "UPDATE strategy_checkpoint_head SET receipt=$1 WHERE singleton",
            &serde_json::to_string(&terminal.checkpoint).unwrap(),
        ),
    ] {
        sqlx::query(damage).execute(&pool).await.unwrap();
        assert!(
            inspect_acknowledged_periodic_batch(
                &mut store,
                earlier,
                *last,
                proposal.sha256(),
                terminal
            )
            .await
            .is_err(),
            "{damage}"
        );
        sqlx::query(restore)
            .bind(bytes)
            .execute(&pool)
            .await
            .unwrap();
    }
    drop(store);
    // Reacquire the owner-bound connection; verify exact selected evidence
    // after reopening rather than using an in-memory manager.
    let mut store = fixture.store().await;
    assert_eq!(
        inspect_acknowledged_periodic_batch(
            &mut store,
            earlier,
            *last,
            proposal.sha256(),
            terminal
        )
        .await
        .unwrap(),
        *proposal
    );
    store.verify_coherent_boundary(terminal).await.unwrap();
    drop(store);
    pool.close().await;
}
