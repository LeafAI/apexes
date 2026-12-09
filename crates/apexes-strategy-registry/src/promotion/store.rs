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
    lock_key: i64,
    account_lock: Option<(i32, i32)>,
    backend_pid: i32,
    lost: bool,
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

    /// Whether this lease includes the independently release-bound
    /// account exclusion. Legacy unbound releases hold strategy only.
    pub fn account_bound(&self) -> bool {
        self.account_lock.is_some()
    }

    /// Observe the exact lock held by the original PostgreSQL backend.
    /// No reconnect, reacquire, or substitute session is permitted. A
    /// failed/canceled probe permanently invalidates this lease object.
    pub async fn verify_held(&mut self) -> Result<(), PromotionError> {
        if self.lost {
            return Err(invalid("runtime promotion lease already lost"));
        }
        // Set before awaiting so cancellation cannot leave a reusable proof.
        self.lost = true;
        let connection = self
            .connection
            .as_mut()
            .ok_or_else(|| invalid("runtime promotion connection absent"))?;
        let held: bool = sqlx::query_scalar(
            "SELECT pg_backend_pid() = $1 AND EXISTS (
                SELECT 1 FROM pg_locks
                WHERE locktype = 'advisory' AND granted AND mode = 'ExclusiveLock'
                  AND pid = pg_backend_pid()
                  AND database = (SELECT oid FROM pg_database WHERE datname = current_database())
                  AND objsubid = 1
                  AND classid::bigint = (($2::bigint >> 32) & 4294967295::bigint)
                  AND objid::bigint = ($2::bigint & 4294967295::bigint)
            ) AND (NOT $3::boolean OR EXISTS (
                SELECT 1 FROM pg_locks
                WHERE locktype = 'advisory' AND granted AND mode = 'ExclusiveLock'
                  AND pid = pg_backend_pid()
                  AND database = (SELECT oid FROM pg_database WHERE datname = current_database())
                  AND objsubid = 2
                  AND classid::bigint = ($4::bigint & 4294967295::bigint)
                  AND objid::bigint = ($5::bigint & 4294967295::bigint)
            ))",
        )
        .bind(self.backend_pid)
        .bind(self.lock_key)
        .bind(self.account_lock.is_some())
        .bind(self.account_lock.map_or(0, |key| key.0))
        .bind(self.account_lock.map_or(0, |key| key.1))
        .fetch_one(connection)
        .await?;
        if !held {
            return Err(invalid(
                "runtime promotion strategy or account lock no longer held",
            ));
        }
        self.lost = false;
        Ok(())
    }

    /// Release the runtime lock explicitly. Dropping the guard closes its
    /// dedicated connection, which also releases the session-level lock.
    pub async fn release(mut self) -> Result<(), PromotionError> {
        if let Some(mut connection) = self.connection.take() {
            // Always close the detached session, even if one explicit
            // unlock fails. Retain account exclusion until strategy unlock
            // has finished; no lock can return to the pool.
            let result = async {
                let strategy: bool = sqlx::query_scalar("SELECT pg_advisory_unlock($1)")
                    .bind(self.lock_key)
                    .fetch_one(&mut connection)
                    .await?;
                let account = if let Some((first, second)) = self.account_lock {
                    sqlx::query_scalar("SELECT pg_advisory_unlock($1, $2)")
                        .bind(first)
                        .bind(second)
                        .fetch_one(&mut connection)
                        .await?
                } else {
                    true
                };
                if !strategy || !account {
                    return Err(invalid(
                        "runtime promotion strategy or account lock was not held",
                    ));
                }
                Ok::<(), PromotionError>(())
            }
            .await;
            let closed = connection.close().await;
            result?;
            closed?;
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
        // Detach before any session-level lock acquisition. Cancellation or
        // failure must close this connection, never return a session with
        // a held (or still pending) advisory lock to the pool.
        let mut connection = self.pool.acquire().await?.detach();
        let (lock_key, backend_pid): (i64, i32) = sqlx::query_as(
            "SELECT hashtextextended(current_schema() || ':' || $1, 2026120203), pg_backend_pid()",
        )
        .bind(&binding.strategy)
        .fetch_one(&mut connection)
        .await?;
        sqlx::query("SELECT pg_advisory_lock($1)")
            .bind(lock_key)
            .execute(&mut connection)
            .await?;
        let mut tx = connection.begin().await?;
        let (snapshot, _) = Self::replay(&mut tx, &binding.strategy).await?;
        tx.commit().await?;
        if snapshot.active.as_ref() != Some(binding) {
            return Err(invalid("verified release is not the active promotion"));
        }
        // Acquire the account lock only after the strategy is confirmed
        // active. Nonblocking exclusion avoids retaining an indefinitely
        // waiting strategy lock when a different strategy owns this account.
        // Refusal/cancellation drops the detached connection and both locks.
        let account_lock = release
            .1
            .as_ref()
            .map(super::evidence::ExchangeAccount::lock_key);
        if let Some((first, second)) = account_lock {
            let locked: bool = sqlx::query_scalar("SELECT pg_try_advisory_lock($1, $2)")
                .bind(first)
                .bind(second)
                .fetch_one(&mut connection)
                .await?;
            if !locked {
                return Err(invalid(
                    "exchange account already leased in this promotion database",
                ));
            }
        }
        Ok(PromotionLease {
            connection: Some(connection),
            strategy: binding.strategy.clone(),
            generation: snapshot.generation,
            release: binding.clone(),
            lock_key,
            account_lock,
            backend_pid,
            lost: false,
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

#[cfg(test)]
mod lease_tests {
    use super::*;
    use chrono::Utc;
    use std::time::Duration;
    use uuid::Uuid;

    async fn selected(pool: &PgPool) -> (PromotionStore, VerifiedRelease) {
        selected_account(pool, None).await
    }

    pub(super) async fn selected_account(
        pool: &PgPool,
        pin: Option<&str>,
    ) -> (PromotionStore, VerifiedRelease) {
        let store = PromotionStore::new(pool.clone()).await.unwrap();
        let release = VerifiedRelease(
            ReleaseBinding {
                strategy: format!("lease-probe-{}", Uuid::new_v4()),
                version: 1,
                source_hash: "source".into(),
                parameters: Default::default(),
                strategy_artifact: "strategy".into(),
                configuration_artifact: "config".into(),
                validation_plan: "plan".into(),
                validation_receipt: "receipt".into(),
                frozen_selection: "selection".into(),
                holdout_dataset: "dataset".into(),
                runtime: "runtime".into(),
            },
            pin.map(super::super::evidence::ExchangeAccount::fixture),
        );
        let approved = Approval {
            id: "one".into(),
            approver: "reviewer".into(),
            reason: "synthetic test".into(),
            action: PromotionAction::Promote,
            expected_generation: 0,
            expires_at_ms: Utc::now().timestamp_millis() + 120_000,
            release: release.binding().clone(),
        };
        assert_eq!(
            store.approve("approve", &release, approved).await.unwrap(),
            Decision::Applied
        );
        assert_eq!(
            store
                .activate(
                    "activate",
                    "one",
                    "operator",
                    PromotionAction::Promote,
                    0,
                    &release
                )
                .await
                .unwrap(),
            Decision::Applied
        );
        (store, release)
    }

    pub(super) async fn pool() -> PgPool {
        let url = std::env::var("APEXES_PROMOTION_LEASE_POSTGRES_URL")
            .unwrap_or_else(|_| "postgres://apexes:apexes@localhost:5432/apexes".into());
        sqlx::postgres::PgPoolOptions::new()
            .max_connections(4)
            .connect(&url)
            .await
            .unwrap()
    }

    #[tokio::test]
    #[ignore = "requires PostgreSQL"]
    async fn exact_lock_loss_is_permanent_even_if_backend_survives() {
        let pool = pool().await;
        let (store, selected) = selected(&pool).await;
        let mut lease = store.acquire_runtime_lease(&selected).await.unwrap();
        lease.verify_held().await.unwrap();
        let conn = lease.connection.as_mut().unwrap();
        let unlocked: bool = sqlx::query_scalar("SELECT pg_advisory_unlock($1)")
            .bind(lease.lock_key)
            .fetch_one(&mut *conn)
            .await
            .unwrap();
        assert!(unlocked);
        // A different advisory lock on the same backend is insufficient.
        sqlx::query("SELECT pg_advisory_lock($1)")
            .bind(lease.lock_key.wrapping_add(1))
            .execute(&mut *conn)
            .await
            .unwrap();
        assert!(lease.verify_held().await.is_err());
        // Even an administratively restored exact lock cannot refresh a
        // lease that has already failed its observation.
        sqlx::query("SELECT pg_advisory_lock($1)")
            .bind(lease.lock_key)
            .execute(lease.connection.as_mut().unwrap())
            .await
            .unwrap();
        assert!(lease.verify_held().await.is_err());
        drop(lease);
        let mut next = store.acquire_runtime_lease(&selected).await.unwrap();
        next.verify_held().await.unwrap();
        next.release().await.unwrap();
        pool.close().await;
    }

    #[tokio::test]
    #[ignore = "requires PostgreSQL"]
    async fn terminated_backend_cannot_be_replaced_by_another_lease() {
        let pool = pool().await;
        let (store, selected) = selected(&pool).await;
        let mut original = store.acquire_runtime_lease(&selected).await.unwrap();
        original.verify_held().await.unwrap();
        let killed: bool = sqlx::query_scalar("SELECT pg_terminate_backend($1)")
            .bind(original.backend_pid)
            .fetch_one(&pool)
            .await
            .unwrap();
        assert!(killed);
        assert!(
            tokio::time::timeout(Duration::from_secs(3), original.verify_held())
                .await
                .unwrap()
                .is_err()
        );
        let mut successor = tokio::time::timeout(
            Duration::from_secs(3),
            store.acquire_runtime_lease(&selected),
        )
        .await
        .unwrap()
        .unwrap();
        assert_ne!(successor.backend_pid, original.backend_pid);
        assert!(original.verify_held().await.is_err());
        successor.verify_held().await.unwrap();
        successor.release().await.unwrap();
        drop(original);
        pool.close().await;
    }

    #[tokio::test]
    #[ignore = "requires PostgreSQL"]
    async fn cancelled_waiting_acquisition_does_not_leak_session_lock_into_pool() {
        let pool = pool().await;
        let (store, selected) = selected(&pool).await;
        let mut held = store.acquire_runtime_lease(&selected).await.unwrap();
        let waiting_store = store.clone();
        let waiting_release = selected.clone();
        let mut waiting =
            tokio::spawn(
                async move { waiting_store.acquire_runtime_lease(&waiting_release).await },
            );
        assert!(
            tokio::time::timeout(Duration::from_millis(100), &mut waiting)
                .await
                .is_err()
        );
        waiting.abort();
        assert!(matches!(waiting.await, Err(error) if error.is_cancelled()));
        held.verify_held().await.unwrap();
        held.release().await.unwrap();
        let next = tokio::time::timeout(
            Duration::from_secs(5),
            store.acquire_runtime_lease(&selected),
        )
        .await
        .unwrap()
        .unwrap();
        next.release().await.unwrap();
        pool.close().await;
    }
}

#[cfg(test)]
mod account_lease_tests {
    use super::lease_tests::{pool, selected_account};
    use std::time::Duration;
    use uuid::Uuid;

    fn pin() -> String {
        let id = Uuid::new_v4().simple().to_string();
        format!("{id}{id}")
    }

    #[tokio::test]
    #[ignore = "requires PostgreSQL"]
    async fn same_account_excludes_different_active_strategies_but_disjoint_accounts_can_run() {
        let pool = pool().await;
        let account = pin();
        let (store, first) = selected_account(&pool, Some(&account)).await;
        let (_, second) = selected_account(&pool, Some(&account)).await;
        let (_, third) = selected_account(&pool, Some(&pin())).await;
        let mut held = store.acquire_runtime_lease(&first).await.unwrap();
        assert!(held.account_bound());
        held.verify_held().await.unwrap();
        assert!(
            tokio::time::timeout(Duration::from_secs(3), store.acquire_runtime_lease(&second))
                .await
                .unwrap()
                .is_err()
        );
        let mut disjoint = store.acquire_runtime_lease(&third).await.unwrap();
        disjoint.verify_held().await.unwrap();
        held.verify_held().await.unwrap();
        disjoint.release().await.unwrap();
        held.release().await.unwrap();
        let mut successor =
            tokio::time::timeout(Duration::from_secs(3), store.acquire_runtime_lease(&second))
                .await
                .unwrap()
                .unwrap();
        successor.verify_held().await.unwrap();
        successor.release().await.unwrap();
        pool.close().await;
    }

    #[tokio::test]
    #[ignore = "requires PostgreSQL"]
    async fn losing_only_account_lock_invalidates_both_lock_proof_and_cannot_be_rearmed() {
        let pool = pool().await;
        let account = pin();
        let (store, first) = selected_account(&pool, Some(&account)).await;
        let (_, second) = selected_account(&pool, Some(&account)).await;
        let mut held = store.acquire_runtime_lease(&first).await.unwrap();
        let (a, b) = held.account_lock.unwrap();
        let connection = held.connection.as_mut().unwrap();
        let unlocked: bool = sqlx::query_scalar("SELECT pg_advisory_unlock($1,$2)")
            .bind(a)
            .bind(b)
            .fetch_one(&mut *connection)
            .await
            .unwrap();
        assert!(unlocked);
        // Another two-int advisory lock and the original strategy lock
        // are insufficient. Even an exact account lock on another
        // backend must not qualify this lease.
        sqlx::query("SELECT pg_advisory_lock($1,$2)")
            .bind(a)
            .bind(b.wrapping_add(1))
            .execute(&mut *connection)
            .await
            .unwrap();
        let mut successor = store.acquire_runtime_lease(&second).await.unwrap();
        successor.verify_held().await.unwrap();
        assert!(held.verify_held().await.is_err());
        successor.release().await.unwrap();
        sqlx::query("SELECT pg_advisory_lock($1,$2)")
            .bind(a)
            .bind(b)
            .execute(held.connection.as_mut().unwrap())
            .await
            .unwrap();
        assert!(held.verify_held().await.is_err());
        drop(held);
        let mut replacement = store.acquire_runtime_lease(&first).await.unwrap();
        replacement.verify_held().await.unwrap();
        replacement.release().await.unwrap();
        pool.close().await;
    }

    #[tokio::test]
    #[ignore = "requires PostgreSQL"]
    async fn account_exclusion_is_database_wide_across_promotion_schemas() {
        let pool = pool().await;
        let schema = format!("account_lease_{}", Uuid::new_v4().simple());
        sqlx::query(sqlx::AssertSqlSafe(format!("CREATE SCHEMA {schema}")))
            .execute(&pool)
            .await
            .unwrap();
        let options = pool
            .connect_options()
            .as_ref()
            .clone()
            .options([("search_path", schema.as_str())]);
        let scoped = sqlx::postgres::PgPoolOptions::new()
            .max_connections(4)
            .connect_with(options)
            .await
            .unwrap();
        let account = pin();
        let (store, first) = selected_account(&pool, Some(&account)).await;
        let (other, second) = selected_account(&scoped, Some(&account)).await;
        let held = store.acquire_runtime_lease(&first).await.unwrap();
        assert!(
            tokio::time::timeout(Duration::from_secs(3), other.acquire_runtime_lease(&second))
                .await
                .unwrap()
                .is_err()
        );
        held.release().await.unwrap();
        let mut successor = other.acquire_runtime_lease(&second).await.unwrap();
        successor.verify_held().await.unwrap();
        successor.release().await.unwrap();
        scoped.close().await;
        sqlx::query(sqlx::AssertSqlSafe(format!("DROP SCHEMA {schema} CASCADE")))
            .execute(&pool)
            .await
            .unwrap();
        pool.close().await;
    }

    #[tokio::test]
    #[ignore = "requires PostgreSQL"]
    async fn failed_explicit_unlock_closes_session_and_does_not_leak_strategy_or_account() {
        let pool = pool().await;
        let account = pin();
        let (store, first) = selected_account(&pool, Some(&account)).await;
        let (_, second) = selected_account(&pool, Some(&account)).await;
        let mut held = store.acquire_runtime_lease(&first).await.unwrap();
        let key = held.lock_key;
        let unlocked: bool = sqlx::query_scalar("SELECT pg_advisory_unlock($1)")
            .bind(key)
            .fetch_one(held.connection.as_mut().unwrap())
            .await
            .unwrap();
        assert!(unlocked);
        assert!(held.release().await.is_err());
        let mut next = store.acquire_runtime_lease(&second).await.unwrap();
        next.verify_held().await.unwrap();
        next.release().await.unwrap();
        let mut original = store.acquire_runtime_lease(&first).await.unwrap();
        original.verify_held().await.unwrap();
        original.release().await.unwrap();
        pool.close().await;
    }
}
