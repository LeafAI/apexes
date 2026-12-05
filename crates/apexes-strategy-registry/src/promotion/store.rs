use sqlx::{Connection, PgConnection, PgPool, Postgres, Transaction};

use super::journal::{Command, Entry};
use super::{
    Approval, Decision, PromotionAction, PromotionError, PromotionSnapshot, ReleaseBinding,
    VerifiedRelease, invalid, label,
};

/// Durable approval and activation journal. Mutations serialize through a
/// per-strategy advisory transaction lock and row lock; live leases hold the
/// matching session-level advisory lock.
#[derive(Clone)]
pub struct PromotionStore {
    pool: PgPool,
}

/// A live-session guard that holds a strategy-scoped PostgreSQL advisory
/// lock on a dedicated connection. Approvals and activations for this
/// strategy wait until the guard is released or the connection is dropped.
#[must_use = "hold the promotion lease for the lifetime of the live session"]
pub struct PromotionLease {
    connection: Option<PgConnection>,
    strategy: String,
    generation: u64,
    release: ReleaseBinding,
}

impl PromotionLease {
    pub fn strategy(&self) -> &str {
        &self.strategy
    }

    pub fn generation(&self) -> u64 {
        self.generation
    }

    pub fn release_binding(&self) -> &ReleaseBinding {
        &self.release
    }

    /// Release the runtime lock explicitly. Dropping the guard closes its
    /// dedicated connection, which also releases the session-level lock.
    pub async fn release(mut self) -> Result<(), PromotionError> {
        if let Some(mut connection) = self.connection.take() {
            let unlocked: bool = sqlx::query_scalar(
                "SELECT pg_advisory_unlock(hashtextextended(current_schema() || ':' || $1, 2026120203))",
            )
            .bind(&self.strategy)
            .fetch_one(&mut connection)
            .await?;
            if !unlocked {
                return Err(invalid("runtime promotion lock was not held"));
            }
            connection.close().await?;
        }
        Ok(())
    }
}

impl PromotionStore {
    pub async fn new(pool: PgPool) -> Result<Self, PromotionError> {
        Self::migrate_schema(&pool).await?;
        Ok(Self { pool })
    }

    /// Apply the promotion journal DDL without creating a runtime store.
    pub async fn migrate_schema(pool: &PgPool) -> Result<(), PromotionError> {
        let mut tx = pool.begin().await?;
        sqlx::query("SELECT pg_advisory_xact_lock(hashtext(current_schema()), 2026120202)")
            .execute(&mut *tx)
            .await?;
        sqlx::query(
            "CREATE TABLE IF NOT EXISTS release_promotion_stream (
                strategy TEXT PRIMARY KEY
            )",
        )
        .execute(&mut *tx)
        .await?;
        sqlx::query(
            "CREATE TABLE IF NOT EXISTS release_promotion_journal (
                strategy TEXT NOT NULL REFERENCES release_promotion_stream(strategy),
                sequence BIGINT NOT NULL CHECK(sequence > 0),
                operation TEXT NOT NULL,
                entry TEXT NOT NULL,
                PRIMARY KEY(strategy,sequence),
                UNIQUE(strategy,operation)
            )",
        )
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(())
    }

    /// Open an existing promotion journal through a restricted DML-only
    /// runtime principal. Initialization is read-only and performs no DDL.
    pub async fn new_runtime(pool: PgPool) -> Result<Self, PromotionError> {
        apexes_oms::verify_postgres_runtime_role(
            &pool,
            &["release_promotion_stream", "release_promotion_journal"],
            &[],
            &[],
        )
        .await
        .map_err(|_| invalid("PostgreSQL runtime role refused promotion privileges"))?;
        let valid: bool = sqlx::query_scalar(
            "SELECT to_regclass(format('%I.%I',current_schema(),'release_promotion_stream')) IS NOT NULL
                AND to_regclass(format('%I.%I',current_schema(),'release_promotion_journal')) IS NOT NULL
                AND (SELECT count(*) FROM information_schema.columns
                    WHERE table_schema=current_schema() AND
                      ((table_name='release_promotion_stream' AND column_name='strategy') OR
                       (table_name='release_promotion_journal' AND column_name IN
                         ('strategy','sequence','operation','entry')))) = 5
                AND (SELECT count(*) FROM pg_constraint c
                    JOIN pg_class t ON t.oid=c.conrelid
                    JOIN pg_namespace n ON n.oid=t.relnamespace
                    WHERE n.nspname=current_schema()
                      AND t.relname IN ('release_promotion_stream','release_promotion_journal')
                      AND c.contype <> 'n') = 5
                AND (SELECT count(*) FROM pg_constraint c
                    JOIN pg_class t ON t.oid=c.conrelid
                    JOIN pg_namespace n ON n.oid=t.relnamespace
                    WHERE n.nspname=current_schema()
                      AND t.relname IN ('release_promotion_stream','release_promotion_journal')
                      AND c.contype='p') = 2
                AND (SELECT count(*) FROM pg_constraint c
                    JOIN pg_class t ON t.oid=c.conrelid
                    JOIN pg_namespace n ON n.oid=t.relnamespace
                    WHERE n.nspname=current_schema()
                      AND t.relname IN ('release_promotion_stream','release_promotion_journal')
                      AND c.contype='u') = 1
                AND (SELECT count(*) FROM pg_constraint c
                    JOIN pg_class t ON t.oid=c.conrelid
                    JOIN pg_namespace n ON n.oid=t.relnamespace
                    WHERE n.nspname=current_schema()
                      AND t.relname IN ('release_promotion_stream','release_promotion_journal')
                      AND c.contype='f') = 1
                AND (SELECT count(*) FROM pg_constraint c
                    JOIN pg_class t ON t.oid=c.conrelid
                    JOIN pg_namespace n ON n.oid=t.relnamespace
                    WHERE n.nspname=current_schema()
                      AND t.relname IN ('release_promotion_stream','release_promotion_journal')
                      AND c.contype='c') = 1",
        )
        .fetch_one(&pool)
        .await?;
        if !valid {
            return Err(invalid("promotion journal schema is not initialized"));
        }
        Ok(Self { pool })
    }

    async fn lock(
        tx: &mut Transaction<'_, Postgres>,
        strategy: &str,
    ) -> Result<(), PromotionError> {
        if !label(strategy) {
            return Err(invalid("invalid strategy identity"));
        }
        sqlx::query(
            "SELECT pg_advisory_xact_lock(hashtextextended(current_schema() || ':' || $1, 2026120203))",
        )
        .bind(strategy)
        .execute(&mut **tx)
        .await?;
        sqlx::query(
            "INSERT INTO release_promotion_stream(strategy) VALUES($1) ON CONFLICT DO NOTHING",
        )
        .bind(strategy)
        .execute(&mut **tx)
        .await?;
        sqlx::query("SELECT strategy FROM release_promotion_stream WHERE strategy=$1 FOR UPDATE")
            .bind(strategy)
            .fetch_one(&mut **tx)
            .await?;
        Ok(())
    }

    async fn replay(
        tx: &mut Transaction<'_, Postgres>,
        strategy: &str,
    ) -> Result<(PromotionSnapshot, i64), PromotionError> {
        let rows: Vec<(i64, String)> = sqlx::query_as(
            "SELECT sequence,entry FROM release_promotion_journal
             WHERE strategy=$1 ORDER BY sequence",
        )
        .bind(strategy)
        .fetch_all(&mut **tx)
        .await?;
        let mut snapshot = PromotionSnapshot::default();
        let mut sequence = 0_i64;
        for (ordinal, encoded) in rows {
            sequence = sequence
                .checked_add(1)
                .ok_or_else(|| invalid("journal overflow"))?;
            let entry: Entry = serde_json::from_str(&encoded)?;
            let binding = match &entry.command {
                Command::Approve { approval } => &approval.release,
                Command::Activate { release, .. } => release,
            };
            if sequence != ordinal
                || binding.strategy != strategy
                || snapshot.apply(&entry.command, entry.at_ms) != entry.decision
            {
                return Err(invalid("promotion journal replay mismatch"));
            }
        }
        Ok((snapshot, sequence))
    }

    async fn apply(
        &self,
        strategy: &str,
        operation: &str,
        command: Command,
    ) -> Result<Decision, PromotionError> {
        if !label(operation) {
            return Err(invalid("invalid operation identity"));
        }
        let mut tx = self.pool.begin().await?;
        Self::lock(&mut tx, strategy).await?;
        let (mut snapshot, sequence) = Self::replay(&mut tx, strategy).await?;
        let prior: Option<String> = sqlx::query_scalar(
            "SELECT entry FROM release_promotion_journal WHERE strategy=$1 AND operation=$2",
        )
        .bind(strategy)
        .bind(operation)
        .fetch_optional(&mut *tx)
        .await?;
        if let Some(prior) = prior {
            let entry: Entry = serde_json::from_str(&prior)?;
            if entry.command != command {
                return Err(invalid("operation identity reused with different evidence"));
            }
            tx.commit().await?;
            return Ok(entry.decision);
        }
        let at_ms: i64 = sqlx::query_scalar(
            "SELECT floor(extract(epoch FROM clock_timestamp()) * 1000)::BIGINT",
        )
        .fetch_one(&mut *tx)
        .await?;
        let decision = snapshot.apply(&command, at_ms);
        let entry = Entry {
            at_ms,
            command,
            decision,
        };
        let sequence = sequence
            .checked_add(1)
            .ok_or_else(|| invalid("journal overflow"))?;
        sqlx::query(
            "INSERT INTO release_promotion_journal(strategy,sequence,operation,entry)
             VALUES($1,$2,$3,$4)",
        )
        .bind(strategy)
        .bind(sequence)
        .bind(operation)
        .bind(serde_json::to_string(&entry)?)
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(decision)
    }

    /// Trusted operator ingress must authenticate the approver. Evidence
    /// must be freshly verified before both approval and activation.
    pub async fn approve(
        &self,
        operation: &str,
        release: &VerifiedRelease,
        approval: Approval,
    ) -> Result<Decision, PromotionError> {
        if &approval.release != release.binding() {
            return Err(invalid("approval does not bind verified release"));
        }
        self.apply(
            &release.binding().strategy,
            operation,
            Command::Approve { approval },
        )
        .await
    }

    pub async fn activate(
        &self,
        operation: &str,
        approval_id: &str,
        actor: &str,
        action: PromotionAction,
        expected_generation: u64,
        release: &VerifiedRelease,
    ) -> Result<Decision, PromotionError> {
        self.apply(
            &release.binding().strategy,
            operation,
            Command::Activate {
                approval_id: approval_id.into(),
                actor: actor.into(),
                action,
                expected_generation,
                release: release.binding().clone(),
            },
        )
        .await
    }

    /// Acquire the active release for a live process and hold the per-strategy
    /// advisory lock until the returned guard is released or dropped. The caller
    /// must freshly verify the on-disk strategy/configuration and validation
    /// evidence before acquiring this guard; this lock prevents a concurrent
    /// approval/activation from changing the journal while that process runs.
    pub async fn acquire_runtime_lease(
        &self,
        release: &VerifiedRelease,
    ) -> Result<PromotionLease, PromotionError> {
        let binding = release.binding();
        if !label(&binding.strategy) {
            return Err(invalid("invalid strategy identity"));
        }
        let mut pooled = self.pool.acquire().await?;
        sqlx::query(
            "SELECT pg_advisory_lock(hashtextextended(current_schema() || ':' || $1, 2026120203))",
        )
        .bind(&binding.strategy)
        .execute(&mut *pooled)
        .await?;

        let snapshot = async {
            let mut tx = pooled.begin().await?;
            let (snapshot, _) = Self::replay(&mut tx, &binding.strategy).await?;
            tx.commit().await?;
            Ok::<PromotionSnapshot, PromotionError>(snapshot)
        }
        .await;
        let snapshot = match snapshot {
            Ok(snapshot) => snapshot,
            Err(error) => {
                let connection = pooled.detach();
                let _ = connection.close().await;
                return Err(error);
            }
        };
        if snapshot.active.as_ref() != Some(binding) {
            let connection = pooled.detach();
            let _ = connection.close().await;
            return Err(invalid("verified release is not the active promotion"));
        }
        let connection = pooled.detach();
        Ok(PromotionLease {
            connection: Some(connection),
            strategy: binding.strategy.clone(),
            generation: snapshot.generation,
            release: binding.clone(),
        })
    }

    /// Export a strategy's consistent historical prefix without creating a
    /// stream or altering the authorization journal. An absent stream exports
    /// as an empty, non-authorizing history.
    pub async fn export_audit(
        &self,
        strategy: &str,
    ) -> Result<(super::PromotionAudit, super::AuditSelection), PromotionError> {
        use super::audit::{MAX_RAW_BYTES, MAX_ROWS};
        if !label(strategy) {
            return Err(invalid("invalid strategy identity"));
        }
        let mut tx = self.pool.begin().await?;
        sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
            .execute(&mut *tx)
            .await?;
        let exists: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM release_promotion_stream WHERE strategy=$1)",
        )
        .bind(strategy)
        .fetch_one(&mut *tx)
        .await?;
        if !exists {
            let audit = super::PromotionAudit {
                schema_version: 1,
                strategy: strategy.to_owned(),
                rows: Vec::new(),
            };
            let selection = audit.replay()?.selection;
            tx.commit().await?;
            return Ok((audit, selection));
        }
        let (count,bytes): (i64,i64) = sqlx::query_as("SELECT count(*), COALESCE(sum(octet_length(operation)::bigint + octet_length(entry)::bigint),0)::bigint FROM release_promotion_journal WHERE strategy=$1").bind(strategy).fetch_one(&mut *tx).await?;
        if count > MAX_ROWS || bytes > MAX_RAW_BYTES as i64 {
            return Err(invalid("audit capacity exceeded"));
        }
        let rows = sqlx::query_as("SELECT sequence,operation,entry FROM release_promotion_journal WHERE strategy=$1 ORDER BY sequence").bind(strategy).fetch_all(&mut *tx).await?;
        let audit = super::PromotionAudit {
            schema_version: 1,
            strategy: strategy.to_owned(),
            rows,
        };
        let report = audit.replay()?;
        if report.selection.sequence != count {
            return Err(invalid("audit count mismatch"));
        }
        tx.commit().await?;
        Ok((audit, report.selection))
    }

    /// A historical successful activation is not current authorization.
    /// Return a consistent read-only snapshot without creating a stream;
    /// deployment consumers should acquire a runtime lease for live use.
    pub async fn inspect(&self, strategy: &str) -> Result<PromotionSnapshot, PromotionError> {
        if !label(strategy) {
            return Err(invalid("invalid strategy identity"));
        }
        let mut tx = self.pool.begin().await?;
        sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
            .execute(&mut *tx)
            .await?;
        let exists: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM release_promotion_stream WHERE strategy=$1)",
        )
        .bind(strategy)
        .fetch_one(&mut *tx)
        .await?;
        if !exists {
            tx.commit().await?;
            return Ok(PromotionSnapshot::default());
        }
        let (snapshot, _) = Self::replay(&mut tx, strategy).await?;
        tx.commit().await?;
        Ok(snapshot)
    }
}
