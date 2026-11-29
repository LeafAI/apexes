//! Test-only transaction model. These tables and writes are deliberately
//! separate from the production head, claim and coherent boundary.
use apexes_live_trading::periodic_batch::PeriodicBatchProposal;
use sha2::{Digest, Sha256};
use sqlx::{Connection, PgConnection, PgPool};

type Result<T> = std::result::Result<T, sqlx::Error>;

fn conflict() -> sqlx::Error {
    sqlx::Error::Protocol("isolated batch acknowledgement conflict".into())
}

async fn state(
    conn: &mut PgConnection,
    lock: bool,
) -> Result<(String, String, String, Option<String>)> {
    let query = if lock {
        "SELECT owner, claim, head, manifest FROM batch_model_state WHERE singleton FOR UPDATE NOWAIT"
    } else {
        "SELECT owner, claim, head, manifest FROM batch_model_state WHERE singleton"
    };
    sqlx::query_as(query).fetch_one(conn).await
}

async fn rows(conn: &mut PgConnection) -> Result<Vec<(i32, String, Vec<u8>)>> {
    sqlx::query_as("SELECT ordinal, member, attachment FROM batch_model_members ORDER BY ordinal")
        .fetch_all(conn)
        .await
}

async fn boundary(conn: &mut PgConnection) -> Result<Option<(String, String)>> {
    sqlx::query_as("SELECT batch_digest, member FROM batch_model_terminal WHERE singleton")
        .fetch_optional(conn)
        .await
}
fn expected_boundary(proposal: &PeriodicBatchProposal) -> (String, String) {
    (
        proposal.sha256().to_owned(),
        serde_json::to_string(proposal.members().last().unwrap()).unwrap(),
    )
}

fn expected_rows(
    proposal: &PeriodicBatchProposal,
    attachments: &[Vec<u8>],
) -> Vec<(i32, String, Vec<u8>)> {
    assert_eq!(proposal.members().len(), attachments.len());
    proposal
        .members()
        .iter()
        .zip(attachments)
        .enumerate()
        .map(|(i, (member, attachment))| {
            (
                i as i32,
                serde_json::to_string(member).unwrap(),
                attachment.clone(),
            )
        })
        .collect()
}

// Caller owns transaction. No write or retry is exposed to production.
async fn stage(
    conn: &mut PgConnection,
    proposal: &PeriodicBatchProposal,
    attachments: &[Vec<u8>],
) -> Result<bool> {
    let (owner, claim, head, manifest) = state(conn, true).await?;
    let original = serde_json::to_string(proposal.predecessor()).unwrap();
    let final_head = serde_json::to_string(proposal.proposed_head()).unwrap();
    let expected_manifest = serde_json::to_string(proposal).unwrap();
    if attachments.len() != proposal.members().len()
        || proposal
            .members()
            .iter()
            .zip(attachments)
            .any(|(m, a)| m.attachment_sha256 != format!("{:x}", Sha256::digest(a)))
    {
        return Err(conflict());
    }
    let expected = expected_rows(proposal, attachments);
    let terminal = expected_boundary(proposal);
    if owner != proposal.owner_sha256() || claim != original {
        return Err(conflict());
    }
    if let Some(manifest) = manifest {
        if manifest != expected_manifest
            || head != final_head
            || rows(conn).await? != expected
            || boundary(conn).await? != Some(terminal)
        {
            return Err(conflict());
        }
        return Ok(false);
    }
    if head != original || !rows(conn).await?.is_empty() || boundary(conn).await?.is_some() {
        return Err(conflict());
    }
    for (ordinal, member, attachment) in expected {
        sqlx::query(
            "INSERT INTO batch_model_members (ordinal, member, attachment) VALUES ($1,$2,$3)",
        )
        .bind(ordinal)
        .bind(member)
        .bind(attachment)
        .execute(&mut *conn)
        .await?;
    }
    sqlx::query("INSERT INTO batch_model_terminal VALUES (TRUE,$1,$2)")
        .bind(&terminal.0)
        .bind(&terminal.1)
        .execute(&mut *conn)
        .await?;
    let result = sqlx::query("UPDATE batch_model_state SET head=$1,manifest=$2 WHERE singleton AND owner=$3 AND claim=$4 AND head=$4 AND manifest IS NULL")
        .bind(final_head).bind(expected_manifest).bind(owner).bind(original).execute(conn).await?;
    if result.rows_affected() != 1 {
        return Err(conflict());
    }
    Ok(true)
}

async fn assert_original(pool: &PgPool, proposal: &PeriodicBatchProposal) {
    let mut conn = pool.acquire().await.unwrap();
    let original = serde_json::to_string(proposal.predecessor()).unwrap();
    assert_eq!(
        state(&mut conn, false).await.unwrap(),
        (
            proposal.owner_sha256().to_owned(),
            original.clone(),
            original,
            None
        )
    );
    assert!(rows(&mut conn).await.unwrap().is_empty());
    assert!(boundary(&mut conn).await.unwrap().is_none());
}

pub(super) async fn exercise(
    url: &str,
    proposal: &PeriodicBatchProposal,
    attachments: &[Vec<u8>],
    competing: &PeriodicBatchProposal,
    competing_attachments: &[Vec<u8>],
) {
    let pool = PgPool::connect(url).await.unwrap();
    sqlx::query("CREATE TABLE batch_model_state (singleton BOOLEAN PRIMARY KEY CHECK(singleton),owner TEXT NOT NULL,claim TEXT NOT NULL,head TEXT NOT NULL,manifest TEXT)")
        .execute(&pool).await.unwrap();
    sqlx::query("CREATE TABLE batch_model_members (ordinal INTEGER PRIMARY KEY CHECK(ordinal>=0 AND ordinal<17),member TEXT NOT NULL,attachment BYTEA NOT NULL)")
        .execute(&pool).await.unwrap();
    sqlx::query("CREATE TABLE batch_model_terminal (singleton BOOLEAN PRIMARY KEY CHECK(singleton),batch_digest TEXT NOT NULL,member TEXT NOT NULL)")
        .execute(&pool).await.unwrap();
    sqlx::query("INSERT INTO batch_model_state VALUES (TRUE,$1,$2,$2,NULL)")
        .bind(proposal.owner_sha256())
        .bind(serde_json::to_string(proposal.predecessor()).unwrap())
        .execute(&pool)
        .await
        .unwrap();
    assert_original(&pool, proposal).await;

    let mut tampered = attachments.to_vec();
    tampered[0][0] ^= 1;
    let mut tx = pool.begin().await.unwrap();
    assert!(stage(&mut tx, proposal, &tampered).await.is_err());
    tx.rollback().await.unwrap();
    let mut swapped = attachments.to_vec();
    swapped.swap(0, 1);
    let mut tx = pool.begin().await.unwrap();
    assert!(stage(&mut tx, proposal, &swapped).await.is_err());
    tx.rollback().await.unwrap();
    for damage in [
        "UPDATE batch_model_state SET owner='wrong-owner' WHERE singleton",
        "UPDATE batch_model_state SET claim='wrong-claim' WHERE singleton",
        "UPDATE batch_model_state SET head='wrong-head' WHERE singleton",
    ] {
        let mut tx = pool.begin().await.unwrap();
        sqlx::query(damage).execute(&mut *tx).await.unwrap();
        assert!(stage(&mut tx, proposal, attachments).await.is_err());
        tx.rollback().await.unwrap();
    }
    assert_original(&pool, proposal).await;

    // In-flight rows and head are invisible to a separate reader.
    // A competing writer refuses the actual held state lock.
    let mut tx = pool.begin().await.unwrap();
    assert!(stage(&mut tx, proposal, attachments).await.unwrap());
    assert_original(&pool, proposal).await;
    let mut busy = pool.begin().await.unwrap();
    assert!(stage(&mut busy, proposal, attachments).await.is_err());
    busy.rollback().await.unwrap();
    tx.rollback().await.unwrap();
    assert_original(&pool, proposal).await;

    // Close a separate connection with an uncommitted transaction.
    let mut disconnected = PgConnection::connect(url).await.unwrap();
    sqlx::query("BEGIN")
        .execute(&mut disconnected)
        .await
        .unwrap();
    assert!(
        stage(&mut disconnected, proposal, attachments)
            .await
            .unwrap()
    );
    disconnected.close().await.unwrap();
    assert_original(&pool, proposal).await;

    // A deferred error occurs only when committing the fully staged batch.
    sqlx::query("CREATE FUNCTION batch_model_fail() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'isolated deferred batch failure'; END; $$")
        .execute(&pool).await.unwrap();
    sqlx::query("CREATE CONSTRAINT TRIGGER batch_model_failure AFTER INSERT ON batch_model_members DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION batch_model_fail()")
        .execute(&pool).await.unwrap();
    let mut tx = pool.begin().await.unwrap();
    assert!(stage(&mut tx, proposal, attachments).await.unwrap());
    assert!(tx.commit().await.is_err());
    assert_original(&pool, proposal).await;
    sqlx::query("DROP TRIGGER batch_model_failure ON batch_model_members")
        .execute(&pool)
        .await
        .unwrap();

    // Commit, discard the return value, then recover via exact retry.
    let mut tx = pool.begin().await.unwrap();
    assert!(stage(&mut tx, proposal, attachments).await.unwrap());
    tx.commit().await.unwrap();
    let mut tx = pool.begin().await.unwrap();
    assert!(!stage(&mut tx, proposal, attachments).await.unwrap());
    assert_eq!(
        rows(&mut tx).await.unwrap(),
        expected_rows(proposal, attachments)
    );
    let (_, claim, head, manifest) = state(&mut tx, false).await.unwrap();
    assert_eq!(
        claim,
        serde_json::to_string(proposal.predecessor()).unwrap()
    );
    assert_eq!(
        head,
        serde_json::to_string(proposal.proposed_head()).unwrap()
    );
    assert_eq!(manifest.unwrap(), serde_json::to_string(proposal).unwrap());
    assert_eq!(
        boundary(&mut tx).await.unwrap(),
        Some(expected_boundary(proposal))
    );
    tx.commit().await.unwrap();

    let mut tx = pool.begin().await.unwrap();
    assert!(
        stage(&mut tx, competing, competing_attachments)
            .await
            .is_err()
    );
    tx.rollback().await.unwrap();

    // Even an exact digest retry is refused if durable evidence is damaged.
    for damage in [
        "DELETE FROM batch_model_members WHERE ordinal=0",
        "UPDATE batch_model_members SET attachment='\\x00'::bytea WHERE ordinal=0",
        "UPDATE batch_model_state SET head=claim WHERE singleton",
        "UPDATE batch_model_state SET claim=head WHERE singleton",
        "DELETE FROM batch_model_terminal WHERE singleton",
        "UPDATE batch_model_terminal SET batch_digest='wrong' WHERE singleton",
        "UPDATE batch_model_state SET manifest='wrong' WHERE singleton",
    ] {
        let mut tx = pool.begin().await.unwrap();
        sqlx::query(damage).execute(&mut *tx).await.unwrap();
        assert!(stage(&mut tx, proposal, attachments).await.is_err());
        tx.rollback().await.unwrap();
    }
    let mut tx = pool.begin().await.unwrap();
    assert!(!stage(&mut tx, proposal, attachments).await.unwrap());
    tx.rollback().await.unwrap();
    pool.close().await;
}
