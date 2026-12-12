//! Local journal preservation prerequisite for explicit recovery finalization.
//! The migration principal can archive a flat unresolved journal; the normal
//! runtime cannot write, read, or delete the archive. This never clears the
//! live journal or marker, nor establishes authenticated exchange flatness.
use super::*;

pub mod finalize;

pub(in crate::futures_demo_ownership) const TABLE: &str = "futures_demo_recovery_archive";
const MAX_BYTES: usize = 2 * 1024 * 1024;
const DEADLINE: Duration = Duration::from_secs(30);
const DDL: &str = r"
CREATE TABLE futures_demo_recovery_archive (
    epoch bigint PRIMARY KEY CHECK(epoch > 0),
    session_id uuid NOT NULL UNIQUE CHECK(session_id <> '00000000-0000-0000-0000-000000000000'::uuid),
    owner_sha256 text NOT NULL CHECK(owner_sha256 ~ '^[0-9a-f]{64}$'),
    migration_database_sha256 text NOT NULL CHECK(migration_database_sha256 ~ '^[0-9a-f]{64}$'),
    snapshot_sha256 text NOT NULL CHECK(snapshot_sha256 ~ '^[0-9a-f]{64}$'),
    snapshot_text text NOT NULL CHECK(octet_length(snapshot_text) BETWEEN 1 AND 2097152)
)";

pub(in crate::futures_demo_ownership) async fn verify_schema(
    conn: &mut PgConnection,
) -> Result<(), Error> {
    let ok: bool = sqlx::query_scalar(
        "SELECT c.relkind='r' AND c.relpersistence='p'
           AND c.relowner=n.nspowner AND NOT c.relrowsecurity AND NOT c.relforcerowsecurity
           AND (SELECT count(*) FROM pg_catalog.pg_attribute a WHERE a.attrelid=c.oid
                 AND a.attnum>0 AND NOT a.attisdropped)=6
           AND (SELECT count(*) FROM pg_catalog.pg_attribute a WHERE a.attrelid=c.oid
                 AND a.attnum>0 AND NOT a.attisdropped AND a.attnotnull
                 AND NOT a.atthasdef AND a.attidentity='' AND a.attgenerated=''
                 AND (a.attnum,a.attname::text,a.atttypid::regtype::text) IN
                 ((1,'epoch','bigint'),(2,'session_id','uuid'),(3,'owner_sha256','text'),
                  (4,'migration_database_sha256','text'),(5,'snapshot_sha256','text'),
                  (6,'snapshot_text','text')))=6
           AND (SELECT count(*) FROM pg_catalog.pg_constraint k WHERE k.conrelid=c.oid AND k.contype<>'n')=8
           AND (SELECT count(*) FROM pg_catalog.pg_constraint k WHERE k.conrelid=c.oid
                 AND k.contype='c' AND k.convalidated)=6
           AND (SELECT count(*) FROM pg_catalog.pg_constraint k WHERE k.conrelid=c.oid
                 AND k.contype='p' AND k.convalidated AND NOT k.condeferrable
                 AND k.conkey=ARRAY[1]::smallint[])=1
           AND (SELECT count(*) FROM pg_catalog.pg_constraint k WHERE k.conrelid=c.oid
                 AND k.contype='u' AND k.convalidated AND NOT k.condeferrable
                 AND k.conkey=ARRAY[2]::smallint[])=1
           AND NOT EXISTS(SELECT 1 FROM pg_catalog.pg_trigger t WHERE t.tgrelid=c.oid)
           AND NOT EXISTS(SELECT 1 FROM pg_catalog.pg_rewrite r WHERE r.ev_class=c.oid)
           AND NOT EXISTS(SELECT 1 FROM pg_catalog.pg_inherits i WHERE i.inhrelid=c.oid OR i.inhparent=c.oid)
         FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace
         WHERE n.nspname=pg_catalog.current_schema() AND c.relname='futures_demo_recovery_archive'",
    ).fetch_one(conn).await.map_err(|_| Error::Schema)?;
    if !ok {
        return Err(Error::Schema);
    }
    Ok(())
}

pub(in crate::futures_demo_ownership) async fn present(
    conn: &mut PgConnection,
) -> Result<bool, Error> {
    sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n
        ON n.oid=c.relnamespace WHERE n.nspname=pg_catalog.current_schema()
        AND c.relname='futures_demo_recovery_archive')",
    )
    .fetch_one(conn)
    .await
    .map_err(|_| Error::Schema)
}

/// Do not broaden any ordinary runtime privileges. Existing legacy schemas
/// without an archive remain supported.
pub(in crate::futures_demo_ownership) async fn verify_runtime(
    conn: &mut PgConnection,
) -> Result<(), Error> {
    let ok: bool = sqlx::query_scalar(
        "SELECT NOT pg_catalog.pg_has_role(current_user,c.relowner,'MEMBER')
         AND NOT pg_catalog.has_table_privilege(current_user,c.oid,'SELECT,INSERT,UPDATE,DELETE,TRUNCATE,REFERENCES,TRIGGER')
         AND NOT pg_catalog.has_any_column_privilege(current_user,c.oid,'SELECT,INSERT,UPDATE,REFERENCES')
         FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace
         WHERE n.nspname=pg_catalog.current_schema() AND c.relname='futures_demo_recovery_archive'",
    ).fetch_one(conn).await.map_err(|_| Error::Role)?;
    if !ok {
        return Err(Error::Role);
    }
    Ok(())
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ArchiveCandidate {
    pub owner_sha256: String,
    pub migration_database_sha256: String,
    pub epoch: i64,
    pub session_id: Uuid,
    pub snapshot_sha256: String,
    pub snapshot_bytes: usize,
    pub order_count: usize,
    pub fill_count: usize,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ArchiveReceipt {
    pub candidate: ArchiveCandidate,
    /// Local row retention only, never a release permission.
    pub local_archive_readback_verified: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum ArchiveError {
    #[error("local recovery archive refused before commit: {0}")]
    Refused(#[from] Error),
    #[error(
        "local recovery archive outcome uncertain; inspect original owner and archive before further action"
    )]
    OutcomeUncertain,
}

#[derive(sqlx::FromRow, PartialEq, Eq)]
struct Stored {
    epoch: i64,
    session_id: Uuid,
    owner_sha256: String,
    migration_database_sha256: String,
    snapshot_sha256: String,
    snapshot_text: String,
}

fn digest(text: &str) -> String {
    format!("{:x}", Sha256::digest(text.as_bytes()))
}

fn admit(local: &RecoveryEvidence, epoch: i64, session: Uuid) -> Result<usize, Error> {
    let baseline = local.startup_baseline.as_ref().ok_or(Error::Recovery)?;
    let count = local
        .orders
        .iter()
        .map(|order| order.fills.len())
        .sum::<usize>();
    if epoch <= 0
        || session.is_nil()
        || local.phase != RecoveryPhase::ExecutionUnresolved
        || local.epoch != epoch
        || local.session_id != Some(session)
        || baseline.epoch != epoch
        || baseline.session_id != session
        || baseline.wallet_usdt != baseline.available_usdt
        || local.pending_order.is_some()
        || !local.v7_funding.is_empty()
        || !local.signed_quantity.is_zero()
        || local.orders.len() > 20
        || count >= 1000
        || local.orders.iter().any(|order| {
            !matches!(
                order.order.status,
                OrderStatus::Filled | OrderStatus::Cancelled
            ) || order.submission != SubmissionState::Accepted
                || order.order.exchange_order_id.is_none()
        })
    {
        return Err(Error::Recovery);
    }
    Ok(count)
}

/// Require no nonowner ACL grant, including unexpected defaults.
async fn verify_private_acl(conn: &mut PgConnection) -> Result<(), Error> {
    let private: bool = sqlx::query_scalar(
        "SELECT NOT EXISTS(SELECT 1 FROM pg_catalog.aclexplode(COALESCE(c.relacl,
          pg_catalog.acldefault('r',c.relowner))) a WHERE a.grantee<>c.relowner)
         AND NOT EXISTS(SELECT 1 FROM pg_catalog.pg_attribute a WHERE a.attrelid=c.oid AND a.attacl IS NOT NULL)
         FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace
         WHERE n.nspname=pg_catalog.current_schema() AND c.relname='futures_demo_recovery_archive'",
    ).fetch_one(&mut *conn).await.map_err(|_| Error::Role)?;
    if !private {
        return Err(Error::Role);
    }
    Ok(())
}

/// The selected migration principal must own the canonical schema and all
/// application relations. Do not accept the ordinary runtime principal.
async fn verify_migration(
    conn: &mut PgConnection,
    database: &ConnectedDatabaseIdentity,
    owner: &FuturesDemoOwner,
) -> Result<(), Error> {
    verify_database(conn, database, owner).await?;
    verify_lock(conn).await?;
    let owns: bool = sqlx::query_scalar(
        "SELECT current_user=session_user AND n.nspowner=(SELECT oid FROM pg_catalog.pg_roles WHERE rolname=current_user)
         AND NOT EXISTS(SELECT 1 FROM pg_catalog.pg_class c WHERE c.relnamespace=n.oid
           AND c.relkind IN ('r','p','v','m','f','S') AND c.relowner<>n.nspowner)
         FROM pg_catalog.pg_namespace n WHERE n.nspname=pg_catalog.current_schema()",
    ).fetch_one(&mut *conn).await.map_err(|_| Error::Role)?;
    if !owns {
        return Err(Error::Role);
    }
    verify_schema_mode(conn, SchemaMode::OwnedOmsWriter).await?;
    if present(conn).await? {
        verify_private_acl(conn).await?;
    }
    Ok(())
}

async fn configure_snapshot(conn: &mut PgConnection) -> Result<(), Error> {
    // Canonicalize PostgreSQL textual JSON output, including timestamptz.
    // These settings are transaction-local and never change the journal.
    for query in [
        "SET LOCAL TIME ZONE 'UTC'",
        "SET LOCAL DateStyle = 'ISO, YMD'",
        "SET LOCAL IntervalStyle = 'iso_8601'",
        "SET LOCAL bytea_output = 'hex'",
        "SET LOCAL extra_float_digits = 3",
    ] {
        sqlx::query(query)
            .execute(&mut *conn)
            .await
            .map_err(|_| Error::Storage)?;
    }
    Ok(())
}

async fn snapshot(
    conn: &mut PgConnection,
    database: &ConnectedDatabaseIdentity,
    owner: &FuturesDemoOwner,
    epoch: i64,
    session: Uuid,
) -> Result<(ArchiveCandidate, String), Error> {
    let local = sample_in(conn, owner).await?;
    let fills = admit(&local, epoch, session)?;
    // Capture all columns, including delivery sequences and immutable
    // durable identities, without interpreting decimals as floats.
    let text: String = sqlx::query_scalar(
        "SELECT pg_catalog.jsonb_build_object(
            'version','apexes-futures-demo-local-archive-v1',
            'migration_database_sha256',$1::text,
            'schema',pg_catalog.current_schema(),
            'owner',(SELECT pg_catalog.to_jsonb(o) FROM futures_demo_owner o),
            'baseline',(SELECT pg_catalog.to_jsonb(b) FROM futures_demo_startup_baseline b),
            'orders',COALESCE((SELECT pg_catalog.jsonb_agg(pg_catalog.to_jsonb(o)
                 ORDER BY o.terminal_delivery_seq,o.id) FROM orders o),'[]'::jsonb),
            'fills',COALESCE((SELECT pg_catalog.jsonb_agg(pg_catalog.to_jsonb(f)
                 ORDER BY f.order_id,f.delivery_seq,f.id) FROM fills f),'[]'::jsonb)
         )::text",
    )
    .bind(database.sha256())
    .fetch_one(conn)
    .await
    .map_err(|_| Error::Storage)?;
    if text.is_empty() || text.len() > MAX_BYTES {
        return Err(Error::Recovery);
    }
    Ok((
        ArchiveCandidate {
            owner_sha256: owner.digest(),
            migration_database_sha256: database.sha256().into(),
            epoch,
            session_id: session,
            snapshot_sha256: digest(&text),
            snapshot_bytes: text.len(),
            order_count: local.orders.len(),
            fill_count: fills,
        },
        text,
    ))
}

async fn stored(
    conn: &mut PgConnection,
    epoch: i64,
    session: Uuid,
) -> Result<Option<Stored>, Error> {
    if !present(conn).await? {
        return Ok(None);
    }
    let rows: Vec<Stored> = sqlx::query_as(
        "SELECT epoch,session_id,owner_sha256,migration_database_sha256,snapshot_sha256,snapshot_text
         FROM futures_demo_recovery_archive WHERE epoch=$1 OR session_id=$2 LIMIT 2",
    ).bind(epoch).bind(session).fetch_all(conn).await.map_err(|_| Error::Storage)?;
    match rows.len() {
        0 => Ok(None),
        1 => Ok(rows.into_iter().next()),
        _ => Err(Error::Recovery),
    }
}

fn matches_stored(row: &Stored, candidate: &ArchiveCandidate, text: &str) -> bool {
    row.epoch == candidate.epoch
        && row.session_id == candidate.session_id
        && row.owner_sha256 == candidate.owner_sha256
        && row.migration_database_sha256 == candidate.migration_database_sha256
        && row.snapshot_sha256 == candidate.snapshot_sha256
        && row.snapshot_text == text
        && digest(&row.snapshot_text) == candidate.snapshot_sha256
}

/// Inspect a local candidate or independently check the archived readback.
/// Neither branch creates a relation or mutates the original owner/journal.
pub async fn inspect_local_archive(
    url: &str,
    database: &ConnectedDatabaseIdentity,
    owner: &FuturesDemoOwner,
    epoch: i64,
    session: Uuid,
) -> Result<ArchiveReceipt, Error> {
    tokio::time::timeout(DEADLINE, async {
        let mut conn = connected(url, database, owner).await?;
        try_lock(&mut conn, false).await?;
        verify_migration(&mut conn, database, owner).await?;
        let mut tx = conn.begin().await.map_err(|_| Error::Storage)?;
        sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
            .execute(&mut *tx)
            .await
            .map_err(|_| Error::Storage)?;
        configure_snapshot(&mut tx).await?;
        let (candidate, text) = snapshot(&mut tx, database, owner, epoch, session).await?;
        let row = stored(&mut tx, epoch, session).await?;
        if row
            .as_ref()
            .is_some_and(|row| !matches_stored(row, &candidate, &text))
        {
            return Err(Error::Recovery);
        }
        let verified = row.is_some();
        tx.commit().await.map_err(|_| Error::Storage)?;
        verify_migration(&mut conn, database, owner).await?;
        Ok(ArchiveReceipt {
            candidate,
            local_archive_readback_verified: verified,
        })
    })
    .await
    .map_err(|_| Error::Storage)?
}

/// Insert the independently selected original local snapshot once, under
/// the canonical lock and one serializable transaction. Archive creation
/// and first row insertion are atomic. Existing rows are never overwritten.
/// This is deliberately a migration-principal-only library operation;
/// no release, deletion, strategy resume or live exchange qualification.
pub async fn preserve_local_archive(
    url: &str,
    database: &ConnectedDatabaseIdentity,
    owner: &FuturesDemoOwner,
    selected: &ArchiveCandidate,
) -> Result<ArchiveReceipt, ArchiveError> {
    if !sha256(&selected.snapshot_sha256)
        || selected.owner_sha256 != owner.digest()
        || selected.migration_database_sha256 != database.sha256()
        || selected.epoch <= 0
        || selected.session_id.is_nil()
    {
        return Err(Error::Identity.into());
    }
    tokio::time::timeout(DEADLINE, async {
        let mut conn = connected(url, database, owner).await?;
        try_lock(&mut conn, false).await?;
        verify_migration(&mut conn, database, owner).await?;
        let mut tx = conn.begin().await.map_err(|_| Error::Storage)?;
        sqlx::query("SET TRANSACTION ISOLATION LEVEL SERIALIZABLE")
            .execute(&mut *tx).await.map_err(|_| Error::Storage)?;
        configure_snapshot(&mut tx).await?;
        // Lock original marker; do not update its phase or session.
        let marker: i64 = sqlx::query_scalar("SELECT epoch FROM futures_demo_owner WHERE singleton FOR UPDATE")
            .fetch_one(&mut *tx).await.map_err(|_| Error::Storage)?;
        let (candidate, text) = snapshot(&mut tx, database, owner, selected.epoch, selected.session_id).await?;
        if marker != selected.epoch || &candidate != selected
            || stored(&mut tx, selected.epoch, selected.session_id).await?.is_some()
        {
            return Err(Error::Recovery.into());
        }
        if !present(&mut tx).await? {
            sqlx::query(DDL).execute(&mut *tx).await.map_err(|_| Error::Storage)?;
            // Do not inherit PUBLIC default privileges.
            sqlx::query("REVOKE ALL ON futures_demo_recovery_archive FROM PUBLIC")
                .execute(&mut *tx).await.map_err(|_| Error::Storage)?;
        }
        verify_schema(&mut tx).await?;
        verify_private_acl(&mut tx).await?;
        let inserted = sqlx::query(
            "INSERT INTO futures_demo_recovery_archive(epoch,session_id,owner_sha256,migration_database_sha256,snapshot_sha256,snapshot_text)
             VALUES($1,$2,$3,$4,$5,$6)",
        ).bind(candidate.epoch).bind(candidate.session_id).bind(&candidate.owner_sha256)
        .bind(&candidate.migration_database_sha256).bind(&candidate.snapshot_sha256).bind(&text)
        .execute(&mut *tx).await.map_err(|_| Error::Storage)?;
        if inserted.rows_affected()!=1 {
            return Err(Error::Recovery.into());
        }
        let (after, after_text) = snapshot(&mut tx, database, owner, candidate.epoch, candidate.session_id).await?;
        let row = stored(&mut tx, candidate.epoch, candidate.session_id).await?.ok_or(Error::Recovery)?;
        if after != candidate || after_text != text || !matches_stored(&row, &candidate, &text) {
            return Err(Error::Recovery.into());
        }
        verify_migration(&mut tx, database, owner).await?;
        tx.commit().await.map_err(|_| ArchiveError::OutcomeUncertain)?;
        // Recheck with the same still-held advisory lock after commit.
        let result = async {
            verify_migration(&mut conn, database, owner).await?;
            let mut tx = conn.begin().await.map_err(|_| Error::Storage)?;
            sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
                .execute(&mut *tx).await.map_err(|_| Error::Storage)?;
            configure_snapshot(&mut tx).await?;
            let (after, after_text) = snapshot(&mut tx, database, owner, candidate.epoch, candidate.session_id).await?;
            let row = stored(&mut tx, candidate.epoch, candidate.session_id).await?.ok_or(Error::Recovery)?;
            if after != candidate || after_text != text || !matches_stored(&row, &candidate, &text) {
                return Err(Error::Recovery);
            }
            tx.commit().await.map_err(|_| Error::Storage)?;
            verify_migration(&mut conn, database, owner).await?;
            Ok::<_,Error>(ArchiveReceipt { candidate, local_archive_readback_verified: true })
        }.await;
        result.map_err(|_| ArchiveError::OutcomeUncertain)
    }).await.map_err(|_| ArchiveError::OutcomeUncertain)?
}

/// Validate the retained exact archive and current journal in one
/// read-only repeatable-read snapshot, then revalidate the lock/identity.
/// Every authenticated audit checkpoint calls this for archive-backed guards.
pub(super) async fn verified_snapshot(
    conn: &mut PgConnection,
    database: &ConnectedDatabaseIdentity,
    owner: &FuturesDemoOwner,
    selected: &ArchiveCandidate,
) -> Result<RecoveryEvidence, Error> {
    verify_migration(conn, database, owner).await?;
    let mut tx = conn.begin().await.map_err(|_| Error::Storage)?;
    sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        .execute(&mut *tx)
        .await
        .map_err(|_| Error::Storage)?;
    configure_snapshot(&mut tx).await?;
    let (candidate, text) = snapshot(
        &mut tx,
        database,
        owner,
        selected.epoch,
        selected.session_id,
    )
    .await?;
    let row = stored(&mut tx, selected.epoch, selected.session_id)
        .await?
        .ok_or(Error::Recovery)?;
    if &candidate != selected || !matches_stored(&row, &candidate, &text) {
        return Err(Error::Recovery);
    }
    let evidence = sample_in(&mut tx, owner).await?;
    tx.commit().await.map_err(|_| Error::Storage)?;
    verify_migration(conn, database, owner).await?;
    Ok(evidence)
}

/// Acquire an original-owner read-only audit guard bound to an already
/// preserved, independently selected archive. This never upgrades the
/// runtime writer, changes permissions, or exposes a migration connection.
/// The archive and complete original journal are rechecked at every
/// verify_unchanged checkpoint. No write or release method accepts it.
pub async fn acquire_archived_audit(
    url: &str,
    database: &ConnectedDatabaseIdentity,
    owner: &FuturesDemoOwner,
    selected: &ArchiveCandidate,
) -> Result<RecoveryAuditLock, Error> {
    if !sha256(&selected.snapshot_sha256)
        || selected.owner_sha256 != owner.digest()
        || selected.migration_database_sha256 != database.sha256()
        || selected.epoch <= 0
        || selected.session_id.is_nil()
    {
        return Err(Error::Identity);
    }
    tokio::time::timeout(DEADLINE, async {
        let mut conn = connected(url, database, owner).await?;
        try_lock(&mut conn, false).await?;
        let evidence = verified_snapshot(&mut conn, database, owner, selected).await?;
        let mut guard = RecoveryAuditLock {
            conn,
            owner: owner.clone(),
            expected: database.clone(),
            evidence,
            poisoned: false,
            archived: Some(selected.clone()),
        };
        guard.verify_unchanged().await?;
        Ok(guard)
    })
    .await
    .map_err(|_| Error::Storage)?
}
