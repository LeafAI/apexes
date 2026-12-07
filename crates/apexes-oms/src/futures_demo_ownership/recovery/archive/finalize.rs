//! Explicit local finalization transaction. Trusted native callers must
//! independently confirm dedicated account use and perform fresh authenticated
//! history/account qualification on this very guard. No offline receipt loader.
use super::*;

const MAX_OBSERVATION_AGE_MS: i64 = 30_000;
const MAX_CLOCK_SKEW_MS: i64 = 2_000;

/// In-process projection from a freshly completed, authenticated paired
/// history audit. This is not deserializable and is not a proof of venue
/// provenance by itself. The caller is a trusted native qualification path.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FreshFlatFinalization {
    pub epoch: i64,
    pub session_id: Uuid,
    pub archive_sha256: String,
    pub order_count: usize,
    pub fill_count: usize,
    pub realized_pnl_usdt: Decimal,
    pub fees_usdt: Decimal,
    pub wallet_usdt: Decimal,
    pub available_usdt: Decimal,
    pub position_quantity: Decimal,
    pub isolated_wallet: Decimal,
    pub first_history_end_ms: i64,
    pub repeat_income_first_end_ms: i64,
    pub repeat_history_end_ms: i64,
    pub final_account_observed_at_ms: i64,
    /// Independent operator assertion of dedicated exclusive demo account
    /// use, not something established by the bounded history endpoints.
    pub dedicated_account_confirmed: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FinalizedArchiveEvidence {
    pub candidate: ArchiveCandidate,
    pub idle_epoch: i64,
    pub archive_readback_verified: bool,
    pub active_journal_empty: bool,
    pub startup_baseline_absent: bool,
    pub resume_authorized: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FinalizationReceipt {
    pub evidence: FinalizedArchiveEvidence,
    pub removed_orders: usize,
    pub removed_fills: usize,
    pub delivery_sequences_unchanged: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum FinalizationError {
    #[error("local finalization refused before commit: {0}")]
    Refused(#[from] Error),
    #[error(
        "local finalization outcome uncertain; independently inspect original archive and idle marker; never retry automatically"
    )]
    OutcomeUncertain,
}

fn validate_selection(
    candidate: &ArchiveCandidate,
    database: &ConnectedDatabaseIdentity,
    owner: &FuturesDemoOwner,
) -> Result<(), Error> {
    if candidate.owner_sha256 != owner.digest()
        || candidate.migration_database_sha256 != database.sha256()
        || !sha256(&candidate.snapshot_sha256)
        || candidate.epoch <= 0
        || candidate.epoch.checked_add(1).is_none()
        || candidate.session_id.is_nil()
        || !(1..=MAX_BYTES).contains(&candidate.snapshot_bytes)
        || candidate.order_count > 20
        || candidate.fill_count >= 1000
    {
        return Err(Error::Identity);
    }
    Ok(())
}

fn qualify(
    local: &RecoveryEvidence,
    selected: &ArchiveCandidate,
    proof: &FreshFlatFinalization,
    now: i64,
) -> Result<(), Error> {
    let fills = admit(local, selected.epoch, selected.session_id)?;
    let baseline = local.startup_baseline.as_ref().ok_or(Error::Recovery)?;
    let wallet = baseline
        .wallet_usdt
        .checked_add(local.realized_pnl_usdt)
        .and_then(|v| v.checked_sub(local.fees_usdt))
        .ok_or(Error::Recovery)?;
    if !proof.dedicated_account_confirmed
        || proof.epoch != selected.epoch
        || proof.session_id != selected.session_id
        || proof.archive_sha256 != selected.snapshot_sha256
        || proof.order_count != selected.order_count
        || proof.order_count != local.orders.len()
        || proof.fill_count != selected.fill_count
        || proof.fill_count != fills
        || local.fees_usdt < Decimal::ZERO
        || proof.fees_usdt != local.fees_usdt
        || proof.realized_pnl_usdt != local.realized_pnl_usdt
        || wallet < Decimal::ZERO
        || proof.wallet_usdt != wallet
        || proof.available_usdt != wallet
        || proof.position_quantity != Decimal::ZERO
        || proof.isolated_wallet != Decimal::ZERO
        || proof.first_history_end_ms < baseline.observed_at_ms
        || proof.repeat_income_first_end_ms <= proof.first_history_end_ms
        || proof.repeat_history_end_ms < proof.repeat_income_first_end_ms
        || proof
            .final_account_observed_at_ms
            .saturating_add(MAX_CLOCK_SKEW_MS)
            < proof.repeat_history_end_ms
        || proof.final_account_observed_at_ms > now.saturating_add(MAX_CLOCK_SKEW_MS)
        || now.saturating_sub(proof.final_account_observed_at_ms) > MAX_OBSERVATION_AGE_MS
        || now.saturating_sub(proof.repeat_history_end_ms) > MAX_OBSERVATION_AGE_MS
    {
        return Err(Error::Recovery);
    }
    Ok(())
}

async fn sequence_state(conn: &mut PgConnection) -> Result<[(i64, bool); 2], Error> {
    let orders = sqlx::query_as("SELECT last_value,is_called FROM oms_terminal_delivery_seq")
        .fetch_one(&mut *conn)
        .await
        .map_err(|_| Error::Storage)?;
    let fills = sqlx::query_as("SELECT last_value,is_called FROM fills_delivery_seq_seq")
        .fetch_one(conn)
        .await
        .map_err(|_| Error::Storage)?;
    Ok([orders, fills])
}

/// Reject unexpected destructive side effects, including a cross-schema FK
/// that could cascade a deletion. Only the original fills->orders FK is
/// admissible; the referenced rows are deleted explicitly, fills first.
async fn verify_delete_boundary(conn: &mut PgConnection) -> Result<(), Error> {
    let ok: bool = sqlx::query_scalar(
        "WITH targets AS (
           SELECT c.oid,c.relname FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n
           ON n.oid=c.relnamespace WHERE n.nspname=pg_catalog.current_schema()
           AND c.relname IN ('fills','orders','futures_demo_startup_baseline','futures_demo_owner','futures_demo_recovery_archive'))
         SELECT (SELECT count(*) FROM targets)=5
          AND NOT EXISTS(SELECT 1 FROM targets t JOIN pg_catalog.pg_class c ON c.oid=t.oid
             WHERE c.relkind<>'r' OR c.relpersistence<>'p' OR c.relrowsecurity OR c.relforcerowsecurity)
          AND NOT EXISTS(SELECT 1 FROM targets t JOIN pg_catalog.pg_trigger g ON g.tgrelid=t.oid
             WHERE NOT g.tgisinternal)
          AND NOT EXISTS(SELECT 1 FROM targets t JOIN pg_catalog.pg_rewrite r ON r.ev_class=t.oid)
          AND NOT EXISTS(SELECT 1 FROM targets t JOIN pg_catalog.pg_inherits i ON i.inhrelid=t.oid OR i.inhparent=t.oid)
          AND NOT EXISTS(SELECT 1 FROM targets t JOIN pg_catalog.pg_constraint k ON k.confrelid=t.oid
             WHERE k.contype='f' AND NOT (t.relname='orders' AND k.conrelid=(SELECT oid FROM targets WHERE relname='fills')
              AND k.convalidated AND NOT k.condeferrable AND k.confdeltype IN ('a','r','c')))",
    ).fetch_one(conn).await.map_err(|_| Error::Schema)?;
    if !ok {
        return Err(Error::Schema);
    }
    Ok(())
}

async fn lock_journal(conn: &mut PgConnection) -> Result<(), Error> {
    // Static, canonical identifiers from the checksum-pinned schema.
    sqlx::query(
        "LOCK TABLE futures_demo_owner, futures_demo_startup_baseline, futures_demo_recovery_archive,
         orders, fills, spot_inventory_owner, spot_parent_allocations, strategy_checkpoint_head,
         strategy_checkpoint_startup_claim, strategy_checkpoint_boundary, strategy_checkpoint_batch,
         strategy_checkpoint_batch_members, strategy_coherent_startup_claim, account_capital_state,
         account_capital_journal, oms_pre_trade_risk_refusals, oms_schema_migrations
         IN SHARE ROW EXCLUSIVE MODE",
    ).execute(conn).await.map_err(|_| Error::Storage)?;
    Ok(())
}

fn selected_stored(
    row: &Stored,
    candidate: &ArchiveCandidate,
    owner: &FuturesDemoOwner,
) -> Result<(), Error> {
    if row.snapshot_text.len() != candidate.snapshot_bytes
        || !matches_stored(row, candidate, &row.snapshot_text)
    {
        return Err(Error::Recovery);
    }
    // Only structural metadata is decoded. Monetary and sequence values
    // retain exact raw PostgreSQL bytes, never reserialized as floats.
    let value: serde_json::Value =
        serde_json::from_str(&row.snapshot_text).map_err(|_| Error::Recovery)?;
    let orders = value["orders"].as_array().ok_or(Error::Recovery)?;
    let fills = value["fills"].as_array().ok_or(Error::Recovery)?;
    let session = candidate.session_id.to_string();
    if value["version"] != "apexes-futures-demo-local-archive-v1"
        || value["schema"].as_str() != Some(owner.schema_name().as_str())
        || value["migration_database_sha256"].as_str()
            != Some(candidate.migration_database_sha256.as_str())
        || value["owner"]["owner_sha256"].as_str() != Some(candidate.owner_sha256.as_str())
        || value["owner"]["phase"] != "execution_unresolved"
        || value["owner"]["epoch"].as_i64() != Some(candidate.epoch)
        || value["owner"]["session_id"].as_str() != Some(session.as_str())
        || value["baseline"]["epoch"].as_i64() != Some(candidate.epoch)
        || value["baseline"]["session_id"].as_str() != Some(session.as_str())
        || orders.len() != candidate.order_count
        || fills.len() != candidate.fill_count
    {
        return Err(Error::Recovery);
    }
    Ok(())
}

async fn idle_evidence(
    conn: &mut PgConnection,
    database: &ConnectedDatabaseIdentity,
    owner: &FuturesDemoOwner,
    selected: &ArchiveCandidate,
) -> Result<(FinalizedArchiveEvidence, Stored), Error> {
    verify_migration(conn, database, owner).await?;
    verify_oms_scope(conn, owner, true).await?;
    let current = sample_in(conn, owner).await?;
    if current.phase != RecoveryPhase::Idle
        || current.epoch != selected.epoch
        || current.session_id.is_some()
        || current.startup_baseline.is_some()
        || !current.orders.is_empty()
        || current.pending_order.is_some()
    {
        return Err(Error::Recovery);
    }
    let row = stored(conn, selected.epoch, selected.session_id)
        .await?
        .ok_or(Error::Recovery)?;
    selected_stored(&row, selected, owner)?;
    Ok((
        FinalizedArchiveEvidence {
            candidate: selected.clone(),
            idle_epoch: current.epoch,
            archive_readback_verified: true,
            active_journal_empty: true,
            startup_baseline_absent: true,
            resume_authorized: false,
        },
        row,
    ))
}

/// Independently inspect an uncertain finalization outcome. Only the exact
/// selected idle epoch is recognized. Never adopt a replacement epoch,
/// automatically retry, or infer that a new session has been admitted.
pub async fn inspect_finalized_archive(
    url: &str,
    database: &ConnectedDatabaseIdentity,
    owner: &FuturesDemoOwner,
    selected: &ArchiveCandidate,
) -> Result<FinalizedArchiveEvidence, Error> {
    validate_selection(selected, database, owner)?;
    tokio::time::timeout(DEADLINE, async {
        let mut conn = connected(url, database, owner).await?;
        try_lock(&mut conn, false).await?;
        let mut tx = conn.begin().await.map_err(|_| Error::Storage)?;
        sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
            .execute(&mut *tx)
            .await
            .map_err(|_| Error::Storage)?;
        let (evidence, _) = idle_evidence(&mut tx, database, owner, selected).await?;
        tx.commit().await.map_err(|_| Error::Storage)?;
        verify_migration(&mut conn, database, owner).await?;
        Ok(evidence)
    })
    .await
    .map_err(|_| Error::Storage)?
}

/// Single-use, explicit native finalization capability. It is not an
/// execution lease; acquiring it does not change any durable state.
pub struct FinalizationLock {
    audit: RecoveryAuditLock,
    selected: ArchiveCandidate,
    owner: FuturesDemoOwner,
    database: ConnectedDatabaseIdentity,
    original: RecoveryEvidence,
}

impl FinalizationLock {
    pub async fn acquire(
        url: &str,
        database: &ConnectedDatabaseIdentity,
        owner: &FuturesDemoOwner,
        selected: &ArchiveCandidate,
    ) -> Result<Self, Error> {
        validate_selection(selected, database, owner)?;
        let audit = acquire_archived_audit(url, database, owner, selected).await?;
        Ok(Self {
            original: audit.evidence().clone(),
            audit,
            selected: selected.clone(),
            owner: owner.clone(),
            database: database.clone(),
        })
    }

    pub fn selected_archive(&self) -> &ArchiveCandidate {
        &self.selected
    }

    /// A trusted gateway performs its new authenticated observations on
    /// this guard. No offline report may substitute for those observations.
    pub fn audit_guard(&mut self) -> &mut RecoveryAuditLock {
        &mut self.audit
    }

    /// Archive-verified transactional clearing and marker transition. Only
    /// called by an explicitly admitted native qualification path, after its
    /// fresh audit and independent dedicated-account confirmation.
    pub async fn commit_after_authenticated_flat_audit(
        mut self,
        proof: &FreshFlatFinalization,
    ) -> Result<FinalizationReceipt, FinalizationError> {
        if self.audit.archived.as_ref() != Some(&self.selected)
            || self.audit.owner != self.owner
            || self.audit.expected != self.database
            || self.audit.evidence() != &self.original
        {
            return Err(Error::Recovery.into());
        }
        qualify(
            &self.original,
            &self.selected,
            proof,
            chrono::Utc::now().timestamp_millis(),
        )?;
        self.audit.verify_unchanged().await?;
        tokio::time::timeout(DEADLINE, async {
            let conn = &mut self.audit.conn;
            let owner = &self.owner;
            let database = &self.database;
            let selected = &self.selected;
            let mut tx = conn.begin().await.map_err(|_| Error::Storage)?;
            sqlx::query("SET TRANSACTION ISOLATION LEVEL SERIALIZABLE")
                .execute(&mut *tx).await.map_err(|_| Error::Storage)?;
            lock_journal(&mut tx).await?;
            verify_migration(&mut tx, database, owner).await?;
            verify_delete_boundary(&mut tx).await?;
            configure_snapshot(&mut tx).await?;
            let (before, text) = snapshot(&mut tx, database, owner, selected.epoch, selected.session_id).await?;
            let archived = stored(&mut tx, selected.epoch, selected.session_id).await?.ok_or(Error::Recovery)?;
            if &before != selected || !matches_stored(&archived, selected, &text)
                || sample_in(&mut tx, owner).await? != self.original {
                return Err(Error::Recovery.into());
            }
            selected_stored(&archived, selected, owner)?;
            qualify(&self.original, selected, proof, chrono::Utc::now().timestamp_millis())?;
            let sequences = sequence_state(&mut tx).await?;
            let fills = sqlx::query("DELETE FROM fills").execute(&mut *tx).await
                .map_err(|_| Error::Storage)?.rows_affected();
            let orders = sqlx::query("DELETE FROM orders").execute(&mut *tx).await
                .map_err(|_| Error::Storage)?.rows_affected();
            let baseline = sqlx::query("DELETE FROM futures_demo_startup_baseline WHERE epoch=$1 AND session_id=$2 AND owner_sha256=$3")
                .bind(selected.epoch).bind(selected.session_id).bind(&selected.owner_sha256)
                .execute(&mut *tx).await.map_err(|_| Error::Storage)?.rows_affected();
            if fills != selected.fill_count as u64 || orders != selected.order_count as u64 || baseline != 1 {
                return Err(Error::Recovery.into());
            }
            let changed = sqlx::query("UPDATE futures_demo_owner SET phase='idle',session_id=NULL
                WHERE singleton AND phase='execution_unresolved' AND epoch=$1 AND session_id=$2 AND owner_sha256=$3")
                .bind(selected.epoch).bind(selected.session_id).bind(&selected.owner_sha256)
                .execute(&mut *tx).await.map_err(|_| Error::Storage)?.rows_affected();
            if changed != 1 { return Err(Error::Recovery.into()); }
            let (expected, after) = idle_evidence(&mut tx, database, owner, selected).await?;
            if archived != after || sequence_state(&mut tx).await? != sequences {
                return Err(Error::Recovery.into());
            }
            verify_lock(&mut tx).await?;
            qualify(&self.original, selected, proof, chrono::Utc::now().timestamp_millis())?;
            tx.commit().await.map_err(|_| FinalizationError::OutcomeUncertain)?;
            let readback = async {
                let mut tx = conn.begin().await.map_err(|_| Error::Storage)?;
                sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
                    .execute(&mut *tx).await.map_err(|_| Error::Storage)?;
                let (observed, stored) = idle_evidence(&mut tx, database, owner, selected).await?;
                if observed != expected || stored != archived || sequence_state(&mut tx).await? != sequences {
                    return Err(Error::Recovery);
                }
                tx.commit().await.map_err(|_| Error::Storage)?;
                verify_migration(conn, database, owner).await?;
                Ok::<_,Error>(FinalizationReceipt {
                    evidence: observed, removed_orders: selected.order_count,
                    removed_fills: selected.fill_count, delivery_sequences_unchanged: true,
                })
            }.await;
            readback.map_err(|_| FinalizationError::OutcomeUncertain)
        }).await.map_err(|_| FinalizationError::OutcomeUncertain)?
    }
}
