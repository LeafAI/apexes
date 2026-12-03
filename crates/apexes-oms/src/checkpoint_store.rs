//! F04.05: owner-bound, transactional checkpoint head and exact recovery
//! selection. Not a runner integration or an atomic OMS/callback checkpoint.
use apexes_strategy::checkpoint::{
    CheckpointError, CheckpointReceipt, StateCursor, StateIdentity, verify_checkpoint,
};
use sha2::{Digest, Sha256};
use sqlx::{Connection, PgConnection, PgPool, Postgres, Transaction};

use super::OrderStore;

#[path = "coherent_checkpoint.rs"]
mod coherent_checkpoint;
#[path = "recovery_turnover.rs"]
mod recovery_turnover;
use crate::OmsError;
pub(crate) use coherent_checkpoint::CompletedPrefix;
pub use coherent_checkpoint::{
    BatchCommitState, BatchPublicationError, CoherentRecoverySnapshot, RollbackBatchMember,
};
pub use coherent_checkpoint::{
    CoherentCheckpointReceipt, EmsCheckpointReceipt, EmsParentCallbackReceipt,
};
pub use recovery_turnover::RecoveryTurnoverReceipt;

#[derive(Debug, thiserror::Error)]
pub enum CheckpointStoreError {
    #[error("checkpoint store requires a bound inventory lease")]
    Unbound,
    #[error("checkpoint store owner does not match its bound inventory owner")]
    Owner,
    #[error("required checkpoint is missing")]
    Missing,
    #[error("checkpoint exists; explicit recovery receipt required")]
    Unexpected,
    #[error("checkpoint startup has already been claimed; atomic recovery is not available")]
    AlreadyClaimed,
    #[error("checkpoint startup requires an execution-history-free inventory")]
    ExecutionHistory,
    #[error("checkpoint startup requires the same database URL as the inventory")]
    DatabaseScope,
    #[error("checkpoint connected database identity mismatch")]
    DatabaseIdentity,
    #[error("checkpoint startup requires a fresh reconciled managed session")]
    StartupPhase,
    #[error("checkpoint boundary is not quiescent or has unverified lifecycle progress")]
    Boundary,
    #[error("checkpoint journal differs from its committed boundary")]
    JournalChanged,
    #[error("checkpoint receipt does not match current head")]
    Conflict,
    #[error("checkpoint publication would change identity or regress the observation cursor")]
    NonMonotonic,
    #[error("invalid stored checkpoint receipt or envelope")]
    Corrupt,
    #[error("checkpoint validation failed: {0}")]
    Envelope(#[from] CheckpointError),
    // Do not include database error detail here: it may contain payload data.
    #[error("checkpoint database operation failed; publication outcome may be unknown")]
    Database,
}

impl From<sqlx::Error> for CheckpointStoreError {
    fn from(_: sqlx::Error) -> Self {
        Self::Database
    }
}

type Result<T> = std::result::Result<T, CheckpointStoreError>;

// Lock-based qualification must observe commits made before each evidence
// read, not an inherited transaction-wide snapshot taken before a wait.
const CHECKPOINT_TRANSACTION: &str = "BEGIN ISOLATION LEVEL READ COMMITTED";

struct CheckpointLease<'a> {
    owner: &'a str,
    connection: &'a mut PgConnection,
    expected: Option<&'a super::ConnectedDatabaseIdentity>,
    gate: Option<&'a crate::KillSwitch>,
}

#[derive(Clone, Copy)]
struct CheckpointIdentity<'a> {
    expected: Option<&'a super::ConnectedDatabaseIdentity>,
    gate: Option<&'a crate::KillSwitch>,
}

impl CheckpointIdentity<'_> {
    async fn verify(self, tx: &mut Transaction<'_, Postgres>) -> Result<()> {
        if let Some(expected) = self.expected {
            let check = tokio::time::timeout(
                std::time::Duration::from_secs(2),
                expected.verify_connection(tx),
            )
            .await;
            if !matches!(check, Ok(Ok(()))) {
                if let Some(gate) = self.gate {
                    gate.fault("checkpoint connected database identity refused");
                }
                return Err(CheckpointStoreError::DatabaseIdentity);
            }
        }
        Ok(())
    }

    async fn qualify<T>(self, tx: &mut Transaction<'_, Postgres>, result: Result<T>) -> Result<T> {
        let value = result?;
        self.verify(tx).await?;
        Ok(value)
    }
}

impl<'a> CheckpointLease<'a> {
    async fn begin(self) -> Result<(&'a str, Transaction<'a, Postgres>, CheckpointIdentity<'a>)> {
        let mut tx = self.connection.begin_with(CHECKPOINT_TRANSACTION).await?;
        let identity = CheckpointIdentity {
            expected: self.expected,
            gate: self.gate,
        };
        if let Err(error) = identity.verify(&mut tx).await {
            tx.rollback().await?;
            return Err(error);
        }
        Ok((self.owner, tx, identity))
    }
}

#[derive(sqlx::FromRow)]
struct StoredHead {
    owner: String,
    receipt: String,
    envelope: Vec<u8>,
}

impl StoredHead {
    fn verified(&self, owner: &str) -> Result<CheckpointReceipt> {
        if self.owner != owner {
            return Err(CheckpointStoreError::Owner);
        }
        let receipt: CheckpointReceipt =
            serde_json::from_str(&self.receipt).map_err(|_| CheckpointStoreError::Corrupt)?;
        if serde_json::to_string(&receipt).map_err(|_| CheckpointStoreError::Corrupt)?
            != self.receipt
        {
            return Err(CheckpointStoreError::Corrupt);
        }
        let verified = verify_checkpoint(&self.envelope, &receipt.identity, receipt.cursor)
            .map_err(|_| CheckpointStoreError::Corrupt)?;
        if verified != receipt {
            return Err(CheckpointStoreError::Corrupt);
        }
        Ok(receipt)
    }
}

async fn read_head(tx: &mut Transaction<'_, Postgres>, owner: &str) -> Result<Option<StoredHead>> {
    // Validate the binding in the transaction holding the dedicated
    // advisory-lock connection. A lost connection is never replaced.
    let bound: Option<String> =
        sqlx::query_scalar("SELECT owner FROM spot_inventory_owner WHERE singleton FOR SHARE")
            .fetch_optional(&mut **tx)
            .await?;
    if bound.as_deref() != Some(owner) {
        return Err(CheckpointStoreError::Owner);
    }
    Ok(sqlx::query_as(
        "SELECT owner, receipt, envelope FROM strategy_checkpoint_head WHERE singleton FOR UPDATE",
    )
    .fetch_optional(&mut **tx)
    .await?)
}

fn validate_transition(
    previous: Option<&CheckpointReceipt>,
    next: &CheckpointReceipt,
) -> Result<()> {
    if let Some(previous) = previous
        && (previous.identity != next.identity
            || previous.cursor.ordinal >= next.cursor.ordinal
            || previous.cursor.observed_at > next.cursor.observed_at)
    {
        return Err(CheckpointStoreError::NonMonotonic);
    }
    Ok(())
}

async fn finish<T>(tx: Transaction<'_, Postgres>, result: Result<T>) -> Result<T> {
    match result {
        Ok(value) => {
            tx.commit().await?;
            Ok(value)
        }
        Err(error) => {
            // This lease connection survives the operation. Flush rollback
            // now, rather than leaving row locks held until its next query.
            tx.rollback().await?;
            Err(error)
        }
    }
}

async fn select_head(
    tx: &mut Transaction<'_, Postgres>,
    owner: &str,
    expected: Option<&CheckpointReceipt>,
) -> Result<Option<Vec<u8>>> {
    match (expected, read_head(tx, owner).await?) {
        (None, None) => Ok(None),
        (Some(_), None) => Err(CheckpointStoreError::Missing),
        (None, Some(_)) => Err(CheckpointStoreError::Unexpected),
        (Some(expected), Some(head)) => {
            if &head.verified(owner)? != expected {
                return Err(CheckpointStoreError::Conflict);
            }
            Ok(Some(head.envelope))
        }
    }
}

async fn write_head(
    tx: &mut Transaction<'_, Postgres>,
    owner: &str,
    previous: Option<&CheckpointReceipt>,
    next: &CheckpointReceipt,
    receipt: &str,
    envelope: &[u8],
) -> Result<()> {
    // Do not inherit asynchronous commit settings from the connection.
    sqlx::query("SET LOCAL synchronous_commit = on")
        .execute(&mut **tx)
        .await?;
    let head = read_head(tx, owner).await?;
    write_locked_head(tx, owner, previous, next, receipt, envelope, head).await
}

async fn write_locked_head(
    tx: &mut Transaction<'_, Postgres>,
    owner: &str,
    previous: Option<&CheckpointReceipt>,
    next: &CheckpointReceipt,
    receipt: &str,
    envelope: &[u8],
    head: Option<StoredHead>,
) -> Result<()> {
    if let Some(head) = &head {
        let current = head.verified(owner)?;
        if &current == next && head.envelope == envelope {
            return Ok(());
        }
        if previous != Some(&current) {
            return Err(CheckpointStoreError::Conflict);
        }
    } else if previous.is_some() {
        return Err(CheckpointStoreError::Missing);
    }
    // A plain insert on an empty head must fail on a racing insert,
    // never turn it into an unvalidated overwrite. An existing row
    // is held by the FOR UPDATE lock until the commit.
    let statement = if head.is_some() {
        "UPDATE strategy_checkpoint_head SET receipt=$2, envelope=$3 WHERE singleton AND owner=$1"
    } else {
        "INSERT INTO strategy_checkpoint_head (singleton, owner, receipt, envelope) VALUES (TRUE, $1, $2, $3)"
    };
    let result = sqlx::query(statement)
        .bind(owner)
        .bind(receipt)
        .bind(envelope)
        .execute(&mut **tx)
        .await?;
    if result.rows_affected() != 1 {
        return Err(CheckpointStoreError::Conflict);
    }
    Ok(())
}

async fn require_unclaimed(tx: &mut Transaction<'_, Postgres>) -> Result<()> {
    let claimed: bool =
        sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM strategy_checkpoint_startup_claim)")
            .fetch_one(&mut **tx)
            .await?;
    if claimed {
        return Err(CheckpointStoreError::AlreadyClaimed);
    }
    Ok(())
}

// Shared by opening qualification and coherent journal witnesses. Keep
// optional EMS relation checks and lock order identical across both paths.
pub(super) async fn lock_checkpoint_journal(tx: &mut Transaction<'_, Postgres>) -> Result<bool> {
    // A missing EMS relation cannot be protected by a relation lock.
    // Refuse concurrent cooperating schema initialization before lookup.
    let schema_guard: bool = sqlx::query_scalar(
        "SELECT pg_try_advisory_xact_lock_shared(hashtext(current_schema()), $1)",
    )
    .bind(super::EMS_SCHEMA_LOCK_KEY)
    .fetch_one(&mut **tx)
    .await?;
    if !schema_guard {
        return Err(CheckpointStoreError::Database);
    }
    sqlx::query("LOCK TABLE orders, fills, spot_parent_allocations IN SHARE MODE NOWAIT")
        .execute(&mut **tx)
        .await?;
    let parent_orders: bool = sqlx::query_scalar("SELECT to_regclass('parent_orders') IS NOT NULL")
        .fetch_one(&mut **tx)
        .await?;
    let parent_children: bool =
        sqlx::query_scalar("SELECT to_regclass('parent_order_children') IS NOT NULL")
            .fetch_one(&mut **tx)
            .await?;
    if parent_orders != parent_children {
        return Err(CheckpointStoreError::Boundary);
    }
    if parent_orders {
        sqlx::query("LOCK TABLE parent_orders, parent_order_children IN SHARE MODE NOWAIT")
            .execute(&mut **tx)
            .await?;
    }
    Ok(parent_orders)
}

async fn lock_execution_journal(
    tx: &mut Transaction<'_, Postgres>,
    unsupported: CheckpointStoreError,
) -> Result<()> {
    let has_ems_schema = lock_checkpoint_journal(tx).await?;
    let has_parent_allocations: bool =
        sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM spot_parent_allocations)")
            .fetch_one(&mut **tx)
            .await?;
    if has_parent_allocations {
        return Err(unsupported);
    }
    if has_ems_schema {
        let has_ems_history: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM parent_orders) OR EXISTS(SELECT 1 FROM parent_order_children)",
        )
        .fetch_one(&mut **tx)
        .await?;
        if has_ems_history {
            return Err(unsupported);
        }
    }
    Ok(())
}

async fn require_empty_execution_history(tx: &mut Transaction<'_, Postgres>) -> Result<()> {
    lock_execution_journal(tx, CheckpointStoreError::ExecutionHistory).await?;
    let exists: bool =
        sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM orders) OR EXISTS(SELECT 1 FROM fills)")
            .fetch_one(&mut **tx)
            .await?;
    if exists {
        return Err(CheckpointStoreError::ExecutionHistory);
    }
    Ok(())
}

// Qualify the missing claim and terminal boundary as locked predicates,
// not merely MVCC snapshots of potentially busy tables. Match the atomic
// checkpoint order and bound the head/owner wait as well.
async fn lock_opening_admission(tx: &mut Transaction<'_, Postgres>) -> Result<()> {
    sqlx::query("SET LOCAL lock_timeout = '250ms'")
        .execute(&mut **tx)
        .await?;
    sqlx::query("SET LOCAL statement_timeout = '5s'")
        .execute(&mut **tx)
        .await?;
    sqlx::query("LOCK TABLE strategy_checkpoint_startup_claim IN SHARE ROW EXCLUSIVE MODE NOWAIT")
        .execute(&mut **tx)
        .await?;
    coherent_checkpoint::lock_terminal_boundary(tx).await
}

// Legacy admission and plain CAS may see an empty head, so a row lock
// alone cannot establish the absence of a concurrent head writer.
async fn lock_head_table(tx: &mut Transaction<'_, Postgres>) -> Result<()> {
    sqlx::query("LOCK TABLE strategy_checkpoint_head IN SHARE ROW EXCLUSIVE MODE NOWAIT")
        .execute(&mut **tx)
        .await?;
    Ok(())
}

async fn qualify_opening(
    tx: &mut Transaction<'_, Postgres>,
    owner: &str,
    expected: &CheckpointReceipt,
) -> Result<Vec<u8>> {
    lock_opening_admission(tx).await?;
    let envelope = select_head(tx, owner, Some(expected))
        .await?
        .ok_or(CheckpointStoreError::Missing)?;
    require_unclaimed(tx).await?;
    require_empty_execution_history(tx).await?;
    coherent_checkpoint::lock_batch(tx).await?;
    coherent_checkpoint::require_absent(tx).await?;
    Ok(envelope)
}

async fn claim_head(
    tx: &mut Transaction<'_, Postgres>,
    owner: &str,
    expected: &CheckpointReceipt,
) -> Result<Vec<u8>> {
    sqlx::query("SET LOCAL synchronous_commit = on")
        .execute(&mut **tx)
        .await?;
    let envelope = qualify_opening(tx, owner, expected).await?;
    let receipt = serde_json::to_string(expected).map_err(|_| CheckpointStoreError::Corrupt)?;
    let result = sqlx::query(
        "INSERT INTO strategy_checkpoint_startup_claim (singleton, owner, receipt)
         VALUES (TRUE, $1, $2) ON CONFLICT (singleton) DO NOTHING",
    )
    .bind(owner)
    .bind(receipt)
    .execute(&mut **tx)
    .await?;
    if result.rows_affected() != 1 {
        return Err(CheckpointStoreError::AlreadyClaimed);
    }
    Ok(envelope)
}

impl OrderStore {
    pub(crate) async fn migrate_strategy_checkpoints(
        pool: &PgPool,
    ) -> std::result::Result<(), OmsError> {
        // One head per exclusively bound schema. No historical fallback.
        // Bound the stored bytes before any application-level decoding.
        sqlx::query(
            "CREATE TABLE IF NOT EXISTS strategy_checkpoint_head (
                singleton BOOLEAN PRIMARY KEY CHECK (singleton),
                owner TEXT NOT NULL,
                receipt TEXT NOT NULL CHECK (octet_length(receipt) BETWEEN 1 AND 8192),
                envelope BYTEA NOT NULL CHECK (octet_length(envelope) BETWEEN 1 AND 7340032)
            )",
        )
        .execute(pool)
        .await?;
        // A one-time startup claim is deliberately separate from the head.
        // Even a later head replacement cannot authorize a second launch
        // before atomic execution/callback recovery is available.
        sqlx::query(
            "CREATE TABLE IF NOT EXISTS strategy_checkpoint_startup_claim (
                singleton BOOLEAN PRIMARY KEY CHECK (singleton),
                owner TEXT NOT NULL,
                receipt TEXT NOT NULL CHECK (octet_length(receipt) BETWEEN 1 AND 8192)
            )",
        )
        .execute(pool)
        .await?;
        coherent_checkpoint::migrate(pool).await?;
        Ok(())
    }

    fn checkpoint_connection(&mut self) -> Result<CheckpointLease<'_>> {
        let owner = self
            .inventory_owner
            .as_deref()
            .ok_or(CheckpointStoreError::Unbound)?;
        let connection = self
            .inventory_lease
            .as_mut()
            .ok_or(CheckpointStoreError::Unbound)?;
        Ok(CheckpointLease {
            owner,
            connection,
            expected: self.connected_identity.as_ref(),
            gate: self.identity_gate.as_deref(),
        })
    }

    /// The recovery caller independently establishes the exact receipt.
    /// None means an explicitly empty store is required, not "latest".
    /// An absent, changed or corrupt head never yields usable state.
    pub async fn load_strategy_checkpoint(
        &mut self,
        expected: Option<&CheckpointReceipt>,
    ) -> Result<Option<Vec<u8>>> {
        let lease = self.checkpoint_connection()?;
        let (owner, mut tx, identity_guard) = lease.begin().await?;
        let selected = async {
            sqlx::query("SET LOCAL lock_timeout = '250ms'")
                .execute(&mut *tx)
                .await?;
            sqlx::query("SET LOCAL statement_timeout = '5s'")
                .execute(&mut *tx)
                .await?;
            // Protect the empty-head predicate as well as the selected row.
            sqlx::query("LOCK TABLE strategy_checkpoint_head IN SHARE MODE NOWAIT")
                .execute(&mut *tx)
                .await?;
            select_head(&mut tx, owner, expected).await
        }
        .await;
        let selected = identity_guard.qualify(&mut tx, selected).await;
        tx.rollback().await?;
        selected
    }

    /// Startup must not silently ignore a durable head or a previous claim.
    /// Legacy unbound standalone OMS stores have no checkpoint contract.
    pub(crate) async fn check_legacy_checkpoint_startup(&mut self) -> Result<()> {
        if !self.inventory_bound() {
            return Ok(());
        }
        let lease = self.checkpoint_connection()?;
        let (owner, mut tx, identity_guard) = lease.begin().await?;
        let result = async {
            lock_opening_admission(&mut tx).await?;
            lock_head_table(&mut tx).await?;
            require_unclaimed(&mut tx).await?;
            select_head(&mut tx, owner, None).await?;
            coherent_checkpoint::lock_batch(&mut tx).await?;
            coherent_checkpoint::require_absent(&mut tx).await?;
            Ok(())
        }
        .await;
        let result = identity_guard.qualify(&mut tx, result).await;
        finish(tx, result).await
    }

    /// Read-only qualification of the exact unclaimed, execution-free
    /// opening boundary. Never reserve or advance a startup claim.
    pub async fn inspect_opening_checkpoint(
        &mut self,
        expected: &CheckpointReceipt,
        owner_sha256: &str,
        ems_postgres_url: &str,
    ) -> Result<()> {
        let url_hash: [u8; 32] = Sha256::digest(ems_postgres_url.as_bytes()).into();
        if self.checkpoint_database_sha256 != url_hash {
            return Err(CheckpointStoreError::DatabaseScope);
        }
        let lease = self.checkpoint_connection()?;
        if format!("{:x}", Sha256::digest(lease.owner.as_bytes())) != owner_sha256 {
            return Err(CheckpointStoreError::Owner);
        }
        let (owner, mut tx, identity_guard) = lease.begin().await?;
        let result = async {
            qualify_opening(&mut tx, owner, expected).await?;
            Ok(())
        }
        .await;
        let result = identity_guard.qualify(&mut tx, result).await;
        finish(tx, result).await
    }

    /// A conservative, one-use startup reservation for an independently
    /// selected pre-execution checkpoint. Never infer callback receipts from
    /// the OMS recovery baseline. A successful claim is not reversible by
    /// this API, even if later semantic restoration or startup fails.
    pub(crate) async fn claim_strategy_checkpoint_startup(
        &mut self,
        expected: &CheckpointReceipt,
        owner_sha256: &str,
        ems_postgres_url: &str,
    ) -> Result<Vec<u8>> {
        let url_hash: [u8; 32] = Sha256::digest(ems_postgres_url.as_bytes()).into();
        if self.checkpoint_database_sha256 != url_hash {
            return Err(CheckpointStoreError::DatabaseScope);
        }
        let lease = self.checkpoint_connection()?;
        if format!("{:x}", Sha256::digest(lease.owner.as_bytes())) != owner_sha256 {
            return Err(CheckpointStoreError::Owner);
        }
        let (owner, mut tx, identity_guard) = lease.begin().await?;
        let result = claim_head(&mut tx, owner, expected).await;
        let result = identity_guard.qualify(&mut tx, result).await;
        finish(tx, result).await
    }

    /// CAS publication with strict identity/cursor monotonicity and exact
    /// idempotent retry after an uncertain commit response. A returned
    /// receipt is acknowledged only after commit; callers must persist the
    /// independently selected recovery receipt separately. This does not
    /// commit strategy state atomically with OMS executions.
    pub async fn publish_strategy_checkpoint(
        &mut self,
        previous: Option<&CheckpointReceipt>,
        identity: &StateIdentity,
        cursor: StateCursor,
        envelope: &[u8],
    ) -> Result<CheckpointReceipt> {
        let next = verify_checkpoint(envelope, identity, cursor)?;
        validate_transition(previous, &next)?;
        let receipt = serde_json::to_string(&next).map_err(|_| CheckpointStoreError::Corrupt)?;
        let lease = self.checkpoint_connection()?;
        let (owner, mut tx, identity_guard) = lease.begin().await?;
        let written = async {
            // A plain publication must never detach a coherent execution
            // receipt from its state. No downgrade/replacement API yet.
            lock_opening_admission(&mut tx).await?;
            lock_head_table(&mut tx).await?;
            let head = read_head(&mut tx, owner).await?;
            coherent_checkpoint::lock_batch(&mut tx).await?;
            coherent_checkpoint::require_absent(&mut tx).await?;
            sqlx::query("SET LOCAL synchronous_commit = on")
                .execute(&mut *tx)
                .await?;
            write_locked_head(&mut tx, owner, previous, &next, &receipt, envelope, head).await
        }
        .await;
        let written = identity_guard.qualify(&mut tx, written).await;
        finish(tx, written).await?;
        Ok(next)
    }
}

#[cfg(test)]
mod identity_exit_tests {
    use super::*;
    use std::sync::Arc;

    #[tokio::test]
    #[ignore = "requires isolated PostgreSQL"]
    async fn transaction_exit_refuses_changed_local_identity_and_rolls_back() {
        let url = "postgres://apexes:apexes@localhost:5432/apexes";
        let admin = PgPool::connect(url).await.unwrap();
        let name = format!("checkpoint_exit_{}", uuid::Uuid::new_v4().simple());
        let other = format!("{name}_other");
        for schema in [&name, &other] {
            sqlx::query(sqlx::AssertSqlSafe(format!("CREATE SCHEMA {schema}")))
                .execute(&admin)
                .await
                .unwrap();
        }
        let scoped = format!("{url}?options[search_path]={name}");
        let expected = OrderStore::inspect_connected_database(&scoped)
            .await
            .unwrap();
        let gate = Arc::new(crate::KillSwitch::managed());
        let mut store =
            OrderStore::new_qualified_with_health(&scoped, &expected, Some(gate.clone()))
                .await
                .unwrap();
        store
            .bind_spot_inventory("checkpoint-exit-fixture")
            .await
            .unwrap();
        gate.begin_reconciliation();
        gate.startup_ready();
        let (_, mut tx, identity) = store
            .checkpoint_connection()
            .unwrap()
            .begin()
            .await
            .unwrap();
        // Simulate an identity change after successful transaction entry.
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "SET LOCAL search_path TO {other}"
        )))
        .execute(&mut *tx)
        .await
        .unwrap();
        let result = identity.qualify(&mut tx, Ok(())).await;
        assert!(matches!(
            finish(tx, result).await,
            Err(CheckpointStoreError::DatabaseIdentity)
        ));
        assert!(gate.is_engaged());
        gate.startup_ready();
        assert!(gate.blocks_submissions());
        // Rollback restores the original connection settings, but not health.
        assert!(
            store
                .load_strategy_checkpoint(None)
                .await
                .unwrap()
                .is_none()
        );
        assert!(gate.is_engaged());
        drop(store);
        for schema in [&name, &other] {
            sqlx::query(sqlx::AssertSqlSafe(format!("DROP SCHEMA {schema} CASCADE")))
                .execute(&admin)
                .await
                .unwrap();
        }
    }
}
