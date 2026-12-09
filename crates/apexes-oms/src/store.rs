//! [`OrderStore`]: pure PostgreSQL read/write for `Order`/`Fill` -- no
//! business logic (no risk checks, no gateway calls, no state-machine
//! validation). [`crate::manager::OrderManager`] is the business-logic
//! layer built on top of this.

use apexes_core::{Fill, Order, OrderId, OrderStatus};
use sha2::Digest;
use sqlx::{Connection, PgConnection, PgPool, postgres::PgPoolOptions};

use crate::error::OmsError;
use crate::manager::SpotReservation;
use std::collections::HashMap;

#[path = "futures_demo_order_evidence.rs"]
pub mod futures_demo_order_evidence;

#[path = "terminal_evidence.rs"]
mod terminal_evidence;
pub use terminal_evidence::TerminalEvidence;

#[path = "checkpoint_store.rs"]
mod checkpoint_store;
pub(crate) use checkpoint_store::CompletedPrefix;
pub use checkpoint_store::{
    BatchCommitState, BatchPublicationError, CheckpointStoreError, CoherentCheckpointReceipt,
    CoherentRecoverySnapshot, CoherentStartupClaim, EmsCheckpointReceipt,
    EmsChildExecutionSnapshot, EmsChildFillSnapshot, EmsChildLifecycleLink, EmsLifecycleSnapshot,
    EmsParentCallbackReceipt, EmsParentLifecycle, EmsRecoverySnapshot, RecoveryTurnoverReceipt,
    RollbackBatchMember,
};

#[path = "execution_report.rs"]
mod execution_report;
pub use execution_report::{
    ExecutionJournalException, ExecutionQuantityKey, ExecutionReportBody, ExecutionReportExport,
    ExecutionWindow, MAX_EXECUTION_REPORT_FILLS, MAX_EXECUTION_REPORT_ORDERS,
    MAX_EXECUTION_REPORT_RISK_REFUSALS, MAX_EXECUTION_REPORT_TEXT_BYTES, PostTradeExecutionReport,
    PostTradeExecutionWindowReport, PreTradeRiskRefusalEvidence, PreTradeRiskViolationEvidence,
    ReservationBreachEvidence, SubmissionRefusalEvidence, SubmissionRefusalExport,
    WindowExecutionAmounts, WindowExecutionQuantity, WindowInstrumentSide, WindowTradeEvidence,
    WindowTradeEvidenceExport, export_execution_report, export_submission_refusals,
    export_window_trade_evidence,
};
#[path = "fill_reconciliation.rs"]
mod fill_reconciliation;
#[path = "migrations.rs"]
mod migrations;
#[path = "parent_capital.rs"]
mod parent_capital;
#[path = "promotion_journal.rs"]
mod promotion_journal;
#[path = "promotion_quiescence.rs"]
mod promotion_quiescence;
use crate::schema::{FillRow, OrderRow};
pub(crate) use migrations::{
    REQUIRED_READ_ONLY_TABLES, REQUIRED_SEQUENCES, REQUIRED_TABLES, apply_schema_migrations,
    apply_schema_migrations_on, verify_existing_schema, verify_existing_schema_on,
    verify_runtime_role,
};
pub use migrations::{
    parse_runtime_role_setting, postgres_runtime_role_required, verify_runtime_role_for_objects,
};
pub(crate) use parent_capital::projection::ParentHoldProjection;

/// Durable submission state, separate from the exchange order lifecycle.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SubmissionState {
    Submitting,
    Uncertain,
    Accepted,
    Rejected,
}

impl SubmissionState {
    fn as_str(self) -> &'static str {
        match self {
            Self::Submitting => "Submitting",
            Self::Uncertain => "Uncertain",
            Self::Accepted => "Accepted",
            Self::Rejected => "Rejected",
        }
    }

    fn parse(value: &str) -> Result<Self, OmsError> {
        match value {
            "Submitting" => Ok(Self::Submitting),
            "Uncertain" => Ok(Self::Uncertain),
            "Accepted" => Ok(Self::Accepted),
            "Rejected" => Ok(Self::Rejected),
            _ => Err(OmsError::InvalidRow {
                reason: "invalid submission state".into(),
            }),
        }
    }

    fn from_order(order: &Order) -> Self {
        if order.exchange_order_id.is_some() {
            Self::Accepted
        } else if order.status == OrderStatus::Rejected {
            Self::Rejected
        } else {
            Self::Uncertain
        }
    }
}

/// Schema-scoped advisory transaction lock namespace for cooperating EMS
/// schema initialization and checkpoint journal qualification. EMS takes
/// it exclusively; checkpoint readers take it shared before relation lookup.
/// Unrelated external DDL is not covered by this protocol.
pub const EMS_SCHEMA_LOCK_KEY: i32 = 2026113001;
const INVENTORY_LEASE_KEY: i32 = 20261126;

/// Non-secret connected database/schema evidence. This includes catalog
/// identities, effective role and search path, and observed server address.
/// It is not cryptographic attestation of a PostgreSQL physical cluster:
/// cloned catalogs and deliberately impersonating servers remain possible.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConnectedDatabaseIdentity(String);

impl ConnectedDatabaseIdentity {
    pub fn from_sha256(sha256: String) -> Result<Self, OmsError> {
        if sha256.len() != 64
            || !sha256
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        {
            return Err(OmsError::InvalidRow {
                reason: "invalid connected database identity".into(),
            });
        }
        Ok(Self(sha256))
    }

    pub fn sha256(&self) -> &str {
        &self.0
    }

    /// Compare the selected identity on the actual connection.
    pub async fn verify_connection(&self, connection: &mut PgConnection) -> Result<(), OmsError> {
        if &Self::read(connection).await? != self {
            return Err(OmsError::InvalidRow {
                reason: "connected database identity mismatch".into(),
            });
        }
        Ok(())
    }

    async fn read(connection: &mut PgConnection) -> Result<Self, OmsError> {
        type Route = (
            String,
            String,
            String,
            i64,
            i64,
            Vec<String>,
            Option<String>,
            Option<i32>,
        );
        // Use catalog-qualified functions, types and equality operators.
        // A temporary namespace or non-first pg_catalog can change the
        // meaning of later unqualified journal SQL without changing the
        // explicit search path. Refuse such sessions rather than bless them.
        let route: Route = sqlx::query_as("SELECT pg_catalog.current_database()::pg_catalog.text, current_user::pg_catalog.text, n.nspname::pg_catalog.text, d.oid::pg_catalog.int8, n.oid::pg_catalog.int8, pg_catalog.current_schemas(false)::pg_catalog.text[], pg_catalog.host(pg_catalog.inet_server_addr()), pg_catalog.inet_server_port() FROM pg_catalog.pg_database d CROSS JOIN pg_catalog.pg_namespace n WHERE d.datname OPERATOR(pg_catalog.=) pg_catalog.current_database() AND n.nspname OPERATOR(pg_catalog.=) pg_catalog.current_schema() AND pg_catalog.pg_my_temp_schema() OPERATOR(pg_catalog.=) 0::pg_catalog.oid AND (pg_catalog.current_schemas(true))[1] OPERATOR(pg_catalog.=) 'pg_catalog'::pg_catalog.name")
            .fetch_one(connection).await.map_err(|_| OmsError::InvalidRow { reason: "connected database identity unavailable".into() })?;
        let bytes = serde_json::to_vec(&("apexes.connected-database.v1", route)).map_err(|_| {
            OmsError::InvalidRow {
                reason: "connected database identity encoding failed".into(),
            }
        })?;
        Ok(Self(format!("{:x}", sha2::Sha256::digest(bytes))))
    }
}

pub struct OrderStore {
    pool: PgPool,
    // A detached connection owns the schema-scoped advisory lock for the
    // lifetime of the managed order store, rather than returning it to a pool.
    inventory_lease: Option<sqlx::PgConnection>,
    inventory_owner: Option<String>,
    checkpoint_database_sha256: [u8; 32],
    connected_identity: Option<ConnectedDatabaseIdentity>,
    identity_gate: Option<std::sync::Arc<crate::KillSwitch>>,
}

impl OrderStore {
    /// Connects to PostgreSQL at `url`, applies any missing immutable OMS
    /// schema migrations, verifies the applied ledger/schema and recovers
    /// terminal parent-capital settlements.
    pub async fn new(url: &str) -> Result<Self, OmsError> {
        let pool = PgPool::connect(url)
            .await
            .map_err(|error| OmsError::ConnectionFailed {
                reason: error.to_string(),
            })?;

        Self::initialize(url, pool).await
    }

    /// Read connected identity without creating or migrating any tables.
    /// Capture from an independently qualified original connection, never
    /// derive a replacement expected identity from a recovery destination.
    pub async fn inspect_connected_database(
        url: &str,
    ) -> Result<ConnectedDatabaseIdentity, OmsError> {
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            let mut connection =
                PgConnection::connect(url)
                    .await
                    .map_err(|_| OmsError::ConnectionFailed {
                        reason: "connected database identity probe failed".into(),
                    })?;
            ConnectedDatabaseIdentity::read(&mut connection).await
        })
        .await
        .map_err(|_| OmsError::ConnectionFailed {
            reason: "connected database identity probe timed out".into(),
        })?
    }

    /// Refuse an independently selected identity mismatch before any DDL.
    /// The pool also qualifies each new connection before handing it out.
    pub async fn new_qualified(
        url: &str,
        expected: &ConnectedDatabaseIdentity,
    ) -> Result<Self, OmsError> {
        Self::new_qualified_with_health(url, expected, None).await
    }

    /// Qualified pool and detached lease checks share the managed health gate.
    pub async fn new_qualified_with_health(
        url: &str,
        expected: &ConnectedDatabaseIdentity,
        gate: Option<std::sync::Arc<crate::KillSwitch>>,
    ) -> Result<Self, OmsError> {
        if Self::inspect_connected_database(url).await.ok().as_ref() != Some(expected) {
            if let Some(gate) = &gate {
                gate.fault("OMS connected database identity refused");
            }
            return Err(OmsError::InvalidRow {
                reason: "connected database identity mismatch".into(),
            });
        }
        let connect_expected = expected.clone();
        let checkout_expected = expected.clone();
        let connect_gate = gate.clone();
        let checkout_gate = gate.clone();
        let pool = PgPoolOptions::new()
            .acquire_timeout(std::time::Duration::from_secs(5))
            .after_connect(move |connection, _| {
                let expected = connect_expected.clone();
                let gate = connect_gate.clone();
                Box::pin(async move {
                    if expected.verify_connection(connection).await.is_err() {
                        if let Some(gate) = gate {
                            gate.fault("OMS connected database identity refused");
                        }
                        return Err(sqlx::Error::Protocol(
                            "connected database identity mismatch".into(),
                        ));
                    }
                    Ok(())
                })
            })
            .before_acquire(move |connection, _| {
                let expected = checkout_expected.clone();
                let gate = checkout_gate.clone();
                Box::pin(async move {
                    if expected.verify_connection(connection).await.is_err() {
                        if let Some(gate) = gate {
                            gate.fault("OMS connected database identity refused");
                        }
                        return Ok(false);
                    }
                    Ok(true)
                })
            })
            .connect(url)
            .await
            .map_err(|_| OmsError::ConnectionFailed {
                reason: "qualified database connection unavailable".into(),
            })?;
        let mut store = Self::initialize(url, pool).await?;
        store.connected_identity = Some(expected.clone());
        store.identity_gate = gate;
        Ok(store)
    }

    /// Apply OMS schema migrations without opening a trading store or
    /// performing parent-capital recovery. Intended for the deployment-only
    /// migration binary, never for a runtime session.
    pub async fn migrate_schema(url: &str) -> Result<(), OmsError> {
        let pool = PgPoolOptions::new()
            .acquire_timeout(std::time::Duration::from_secs(5))
            .connect(url)
            .await
            .map_err(|_| OmsError::ConnectionFailed {
                reason: "PostgreSQL migration connection unavailable".into(),
            })?;
        apply_schema_migrations(&pool).await?;
        pool.close().await;
        Ok(())
    }

    /// Connect to a pre-migrated schema with a restricted DML-only role.
    /// Unlike `new_qualified`, this constructor never attempts DDL or schema
    /// migration. A separate deployment principal must apply migrations.
    pub async fn new_runtime(
        url: &str,
        expected: &ConnectedDatabaseIdentity,
    ) -> Result<Self, OmsError> {
        Self::new_runtime_with_health(url, expected, None).await
    }

    /// Least-privilege counterpart to `new_qualified_with_health` for a
    /// schema already migrated by a separate deployment principal.
    pub async fn new_runtime_with_health(
        url: &str,
        expected: &ConnectedDatabaseIdentity,
        gate: Option<std::sync::Arc<crate::KillSwitch>>,
    ) -> Result<Self, OmsError> {
        if Self::inspect_connected_database(url).await.ok().as_ref() != Some(expected) {
            if let Some(gate) = &gate {
                gate.fault("OMS connected database identity refused");
            }
            return Err(OmsError::InvalidRow {
                reason: "connected database identity mismatch".into(),
            });
        }
        let connect_expected = expected.clone();
        let checkout_expected = expected.clone();
        let connect_gate = gate.clone();
        let checkout_gate = gate.clone();
        let pool = PgPoolOptions::new()
            .acquire_timeout(std::time::Duration::from_secs(5))
            .after_connect(move |connection, _| {
                let expected = connect_expected.clone();
                let gate = connect_gate.clone();
                Box::pin(async move {
                    if expected.verify_connection(connection).await.is_err() {
                        if let Some(gate) = gate {
                            gate.fault("OMS connected database identity refused");
                        }
                        return Err(sqlx::Error::Protocol(
                            "connected database identity mismatch".into(),
                        ));
                    }
                    Ok(())
                })
            })
            .before_acquire(move |connection, _| {
                let expected = checkout_expected.clone();
                let gate = checkout_gate.clone();
                Box::pin(async move {
                    if expected.verify_connection(connection).await.is_err() {
                        if let Some(gate) = gate {
                            gate.fault("OMS connected database identity refused");
                        }
                        return Ok(false);
                    }
                    Ok(true)
                })
            })
            .connect(url)
            .await
            .map_err(|_| OmsError::ConnectionFailed {
                reason: "restricted PostgreSQL runtime connection unavailable".into(),
            })?;
        if verify_existing_schema(&pool).await.is_err() || verify_runtime_role(&pool).await.is_err()
        {
            pool.close().await;
            if let Some(gate) = &gate {
                gate.fault("OMS least-privilege database preflight refused");
            }
            return Err(OmsError::InvalidRow {
                reason: "OMS schema or least-privilege runtime role refused".into(),
            });
        }
        Self::recover_parent_capital(&pool).await?;
        Ok(Self {
            pool,
            inventory_lease: None,
            inventory_owner: None,
            checkpoint_database_sha256: sha2::Sha256::digest(url.as_bytes()).into(),
            connected_identity: Some(expected.clone()),
            identity_gate: gate,
        })
    }

    async fn initialize(url: &str, pool: PgPool) -> Result<Self, OmsError> {
        apply_schema_migrations(&pool).await?;
        Self::recover_parent_capital(&pool).await?;
        Ok(Self {
            pool,
            inventory_lease: None,
            inventory_owner: None,
            checkpoint_database_sha256: sha2::Sha256::digest(url.as_bytes()).into(),
            connected_identity: None,
            identity_gate: None,
        })
    }

    /// Pricing is a separate, read-mostly task using the same schema.
    pub fn fee_journal(&self) -> Option<crate::FeeJournal> {
        self.inventory_lease.as_ref()?;
        Some(crate::FeeJournal {
            pool: self.pool.clone(),
        })
    }

    /// Bind a dedicated live schema to one stable credential/strategy and
    /// instrument set. Never guess ownership of legacy unbound orders.
    pub async fn bind_spot_inventory(&mut self, owner: &str) -> Result<(), OmsError> {
        if self.inventory_lease.is_some() || owner.is_empty() {
            return Err(OmsError::InvalidRow {
                reason: "invalid inventory binding".into(),
            });
        }
        let mut connection = self.pool.acquire().await?.detach();
        let locked: bool =
            sqlx::query_scalar("SELECT pg_try_advisory_lock(hashtext(current_schema()), $1)")
                .bind(INVENTORY_LEASE_KEY)
                .fetch_one(&mut connection)
                .await?;
        if !locked {
            return Err(OmsError::InvalidRow {
                reason: "another live engine owns this inventory schema".into(),
            });
        }
        let existing: Option<String> =
            sqlx::query_scalar("SELECT owner FROM spot_inventory_owner WHERE singleton")
                .fetch_optional(&mut connection)
                .await?;
        match existing {
            Some(value) if value == owner => {}
            Some(_) => return Err(OmsError::InvalidRow {
                reason:
                    "inventory schema belongs to a different credential, strategy or instrument set"
                        .into(),
            }),
            None => {
                let has_orders: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM orders)")
                    .fetch_one(&mut connection)
                    .await?;
                let has_parents: bool =
                    sqlx::query_scalar("SELECT to_regclass('parent_orders') IS NOT NULL")
                        .fetch_one(&mut connection)
                        .await?;
                let has_parent_rows = if has_parents {
                    sqlx::query_scalar::<_, bool>("SELECT EXISTS(SELECT 1 FROM parent_orders)")
                        .fetch_one(&mut connection)
                        .await?
                } else {
                    false
                };
                let has_checkpoints: bool = sqlx::query_scalar(
                    "SELECT EXISTS(SELECT 1 FROM strategy_checkpoint_head)
                        OR EXISTS(SELECT 1 FROM strategy_checkpoint_startup_claim)
                        OR EXISTS(SELECT 1 FROM strategy_checkpoint_boundary)",
                )
                .fetch_one(&mut connection)
                .await?;
                if has_orders || has_parent_rows || has_checkpoints {
                    return Err(OmsError::InvalidRow { reason: "legacy unbound inventory history requires audited migration; no automatic adoption".into() });
                }
                sqlx::query(
                    "INSERT INTO spot_inventory_owner (singleton, owner) VALUES (TRUE, $1)",
                )
                .bind(owner)
                .execute(&mut connection)
                .await?;
            }
        }
        self.inventory_lease = Some(connection);
        self.inventory_owner = Some(owner.to_owned());
        Ok(())
    }

    /// Recheck the actual bound lease, not a separately opened connection.
    pub async fn verify_connected_database(
        &mut self,
        expected: &ConnectedDatabaseIdentity,
    ) -> Result<(), OmsError> {
        let connection = self
            .inventory_lease
            .as_mut()
            .ok_or_else(|| OmsError::InvalidRow {
                reason: "connected database identity requires a bound lease".into(),
            })?;
        let actual = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            ConnectedDatabaseIdentity::read(connection),
        )
        .await
        .map_err(|_| OmsError::ConnectionFailed {
            reason: "bound database identity probe timed out".into(),
        })??;
        if &actual != expected {
            return Err(OmsError::InvalidRow {
                reason: "connected database identity mismatch".into(),
            });
        }
        Ok(())
    }

    /// Read-only recovery qualification of the actual dedicated connection,
    /// selected database, persisted owner and granted advisory lock.
    /// Never reacquires a lock, reconnects, or changes admission state.
    pub async fn verify_recovery_inventory_lease(
        &mut self,
        expected: &ConnectedDatabaseIdentity,
        owner_sha256: &str,
    ) -> Result<(), OmsError> {
        self.verify_connected_database(expected).await?;
        let refused = || OmsError::InvalidRow {
            reason: "selected recovery inventory lease unavailable".into(),
        };
        let owner = self.inventory_owner.as_deref().ok_or_else(refused)?;
        if format!("{:x}", sha2::Sha256::digest(owner.as_bytes())) != owner_sha256 {
            return Err(refused());
        }
        let connection = self.inventory_lease.as_mut().ok_or_else(refused)?;
        let held: bool = tokio::time::timeout(
            std::time::Duration::from_secs(2),
            sqlx::query_scalar(
                "SELECT EXISTS(SELECT 1 FROM pg_catalog.pg_locks
                 WHERE locktype='advisory' AND pid=pg_catalog.pg_backend_pid()
                 AND database=(SELECT oid FROM pg_catalog.pg_database WHERE datname=pg_catalog.current_database())
                 AND classid::bigint=(pg_catalog.hashtext(pg_catalog.current_schema())::bigint & 4294967295)
                 AND objid::bigint=$1 AND objsubid=2 AND mode='ExclusiveLock' AND granted)
                 AND EXISTS(SELECT 1 FROM spot_inventory_owner WHERE singleton AND owner=$2)",
            ).bind(i64::from(INVENTORY_LEASE_KEY)).bind(owner).fetch_one(&mut *connection),
        ).await.map_err(|_|refused())?.map_err(|_|refused())?;
        if !held {
            return Err(refused());
        }
        Ok(())
    }

    /// A bound store must never silently reconnect its lease connection.
    /// A lost lease latches the live session through the OMS caller.
    pub(crate) async fn verify_inventory_lease(&mut self) -> Result<(), OmsError> {
        if let Some(connection) = self.inventory_lease.as_mut() {
            let result = tokio::time::timeout(std::time::Duration::from_secs(2), async {
                if let Some(expected) = &self.connected_identity {
                    expected.verify_connection(connection).await
                } else {
                    sqlx::query("SELECT 1").execute(connection).await?;
                    Ok(())
                }
            })
            .await;
            if !matches!(result, Ok(Ok(()))) {
                if let Some(gate) = &self.identity_gate {
                    gate.fault("OMS connected database lease refused");
                }
                return Err(OmsError::QueryFailed {
                    reason: "live inventory lease unavailable".into(),
                });
            }
        }
        Ok(())
    }

    /// Strategy-owned Spot inventory, including native base fees.
    /// Called under the single-writer manager lock, after delivery ack.
    pub(crate) async fn owned_spot_quantity(
        &self,
        symbol: &str,
        venue: apexes_core::Venue,
        base: &str,
    ) -> Result<rust_decimal::Decimal, OmsError> {
        Ok(sqlx::query_scalar(
            "SELECT COALESCE(SUM(
            CASE WHEN side='Buy' THEN quantity ELSE -quantity END
            - CASE WHEN fee_currency=$3 THEN fee ELSE 0 END),0)
            FROM fills WHERE symbol=$1 AND venue=$2",
        )
        .bind(symbol)
        .bind(format!("{venue:?}"))
        .bind(base)
        .fetch_one(&self.pool)
        .await?)
    }

    /// Replay source: the durable order/fill history, not account balances.
    /// Validate the persisted fill quantities before returning a stable
    /// ordering of the exchange fills. F02.02 adds ongoing reconciliation.
    pub async fn spot_inventory_fills(&mut self) -> Result<Vec<Fill>, OmsError> {
        let connection = self
            .inventory_lease
            .as_mut()
            .ok_or_else(|| OmsError::InvalidRow {
                reason: "inventory history is not bound to a live owner".into(),
            })?;
        let breached: bool =
            sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM orders WHERE reservation_breached)")
                .fetch_one(&mut *connection)
                .await?;
        if breached {
            return Err(OmsError::InvalidRow { reason: "persisted spot reservation breach requires audited reconciliation before startup".into() });
        }
        let inconsistent: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM orders o LEFT JOIN
              (SELECT order_id, SUM(quantity) AS quantity FROM fills GROUP BY order_id) f ON f.order_id = o.id
              WHERE o.asset_class <> 'Spot' OR o.leverage IS NOT NULL
              OR o.filled_quantity <> COALESCE(f.quantity, 0)
              OR (o.status = 'Filled' AND o.filled_quantity <> o.quantity)
              OR o.filled_quantity > o.quantity)"
        ).fetch_one(&mut *connection).await?;
        let mismatched: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM fills f JOIN orders o ON f.order_id = o.id
              WHERE f.symbol <> o.symbol OR f.venue <> o.venue OR f.side <> o.side)",
        )
        .fetch_one(&mut *connection)
        .await?;
        if inconsistent || mismatched {
            return Err(OmsError::InvalidRow {
                reason: "durable spot order/fill history inconsistent; reconcile before startup"
                    .into(),
            });
        }
        let rows: Vec<FillRow> = sqlx::query_as(
            "SELECT * FROM fills ORDER BY filled_at, venue, symbol, length(exchange_trade_id), exchange_trade_id, id"
        ).fetch_all(&mut *connection).await?;
        rows.into_iter().map(Fill::try_from).collect()
    }

    /// Inserts a new order, or updates it if `order.id` already exists
    /// (`ON CONFLICT (id) DO UPDATE`) -- an idempotent upsert, since
    /// `OrderManager` writes the same order multiple times across its
    /// lifecycle: once at creation, again after gateway submission
    /// updates `exchange_order_id`, again on every status change.
    pub async fn update_amended_order(&self, order: &Order) -> Result<(), OmsError> {
        let exchange_order_id = order
            .exchange_order_id
            .as_deref()
            .ok_or(OmsError::ExchangeOrderIdUnknown { order_id: order.id })?;
        let result = sqlx::query(
            "UPDATE orders
             SET exchange_order_id = $2,
                 quantity = $3,
                 price = $4,
                 updated_at = $5
             WHERE id = $1
               AND status IN ('New', 'PartiallyFilled')
               AND reduce_only = $6",
        )
        .bind(order.id.0)
        .bind(exchange_order_id)
        .bind(order.quantity)
        .bind(order.price)
        .bind(order.updated_at)
        .bind(order.reduce_only)
        .execute(&self.pool)
        .await?;
        if result.rows_affected() != 1 {
            return Err(OmsError::InvalidRow {
                reason: "amended order update requires an open matching row".into(),
            });
        }
        Ok(())
    }

    pub async fn upsert_order(&self, order: &Order) -> Result<(), OmsError> {
        self.write_order(
            order,
            SubmissionState::from_order(order),
            None,
            None,
            None,
            None,
        )
        .await
    }

    /// Atomically resolve the exact durable pre-dispatch marker and retain
    /// its known rejection provenance. No raw gateway or health text enters
    /// the database. Unknown outcomes must never use this path.
    pub(crate) async fn record_definite_submission_refusal(
        &self,
        order: &Order,
        reason: Option<&str>,
    ) -> Result<(), OmsError> {
        use sha2::{Digest, Sha256};
        if order.status != OrderStatus::Rejected
            || order.exchange_order_id.is_some()
            || order.filled_quantity != rust_decimal::Decimal::ZERO
            || order.updated_at < order.created_at
        {
            return Err(OmsError::InvalidRow {
                reason: "invalid definite submission refusal".into(),
            });
        }
        let (kind, digest, bounded_reason) = match reason {
            Some(reason) => {
                let mut hash = Sha256::new();
                hash.update(b"apexes-gateway-submission-refusal-v1\0");
                hash.update(reason.as_bytes());
                let bounded = bounded_refusal_reason(reason);
                (
                    "gateway_definite_rejection",
                    Some(format!("{:x}", hash.finalize())),
                    bounded,
                )
            }
            None => ("local_health_gate", None, None),
        };
        let result = sqlx::query(
            "UPDATE orders SET status='Rejected', submission_state='Rejected',
                 updated_at=$2, submission_refusal_kind=$3,
                 submission_refusal_sha256=$4, submission_refusal_reason=$5,
                 submission_refused_at=$2
             WHERE id=$1 AND status='New' AND submission_state='Submitting'
                 AND exchange_order_id IS NULL AND filled_quantity=0
                 AND submission_refusal_kind IS NULL AND submission_refusal_sha256 IS NULL
                 AND submission_refusal_reason IS NULL
                 AND submission_refused_at IS NULL AND updated_at <= $2
                 AND NOT EXISTS (SELECT 1 FROM fills WHERE order_id=$1)",
        )
        .bind(order.id.0)
        .bind(order.updated_at)
        .bind(kind)
        .bind(digest)
        .bind(bounded_reason)
        .execute(&self.pool)
        .await?;
        if result.rows_affected() != 1 {
            return Err(OmsError::InvalidRow {
                reason: "definite submission refusal requires exact unresolved marker".into(),
            });
        }
        Ok(())
    }

    /// Persist the client ID and a pre-dispatch marker before any exchange I/O.
    pub(crate) async fn begin_submission(
        &self,
        order: &Order,
        reservation: Option<&SpotReservation>,
        parent: Option<uuid::Uuid>,
        link: Option<crate::IntentLink>,
        child: Option<crate::ChildLink>,
    ) -> Result<(), OmsError> {
        if self.inventory_bound() && reservation.is_none_or(|r| r.commission.is_none()) {
            return Err(OmsError::InvalidRow {
                reason: "managed submission requires durable reservation".into(),
            });
        }
        let link = link.map(crate::IntentLink::validate).transpose()?;
        let child = child.map(crate::ChildLink::validate).transpose()?;
        self.write_order(
            order,
            SubmissionState::Submitting,
            reservation,
            parent,
            link,
            child,
        )
        .await
    }

    pub(crate) async fn has_reservation_breach(&self) -> Result<bool, OmsError> {
        Ok(
            sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM orders WHERE reservation_breached)")
                .fetch_one(&self.pool)
                .await?,
        )
    }

    /// Restore evidence only for orders that may still consume capital.
    /// Legacy working orders have no evidence and remain blocked by OMS.
    /// Terminal rows retain their original reservation for audit.
    /// A narrow direct-order-only observation can be qualified only
    /// when no durable parent allocation is present, including retained
    /// released parents. Do not infer absence from the strategy's view.
    pub(crate) async fn no_spot_parent_allocations(&self) -> Result<bool, OmsError> {
        Ok(
            sqlx::query_scalar("SELECT NOT EXISTS(SELECT 1 FROM spot_parent_allocations)")
                .fetch_one(&self.pool)
                .await?,
        )
    }

    pub(crate) async fn load_spot_reservations(
        &self,
    ) -> Result<HashMap<OrderId, SpotReservation>, OmsError> {
        #[derive(sqlx::FromRow)]
        struct Row {
            id: uuid::Uuid,
            reserved_spend_asset: Option<String>,
            reserved_receipt_asset: Option<String>,
            reserved_amount: Option<rust_decimal::Decimal>,
            reserved_owned_quantity: Option<rust_decimal::Decimal>,
            reserved_reference_price: Option<rust_decimal::Decimal>,
            reserved_market_buy_cap: Option<rust_decimal::Decimal>,
            reserved_commission_rate: Option<rust_decimal::Decimal>,
            reserved_commission_at: Option<chrono::DateTime<chrono::Utc>>,
            reserved_discount_asset: Option<String>,
            reserved_discount_amount: Option<rust_decimal::Decimal>,
            reserved_discount_price: Option<rust_decimal::Decimal>,
            reserved_discount_at: Option<chrono::DateTime<chrono::Utc>>,
        }
        let rows: Vec<Row> = sqlx::query_as(
            "SELECT id, reserved_spend_asset, reserved_receipt_asset,
            reserved_amount, reserved_owned_quantity, reserved_reference_price, reserved_market_buy_cap, reserved_commission_rate, reserved_commission_at, reserved_discount_asset,
            reserved_discount_amount, reserved_discount_price, reserved_discount_at FROM orders
            WHERE status IN ('New','PartiallyFilled')",
        )
        .fetch_all(&self.pool)
        .await?;
        let mut result = HashMap::new();
        for row in rows {
            let commission = match (
                row.reserved_commission_rate,
                row.reserved_commission_at,
                row.reserved_discount_asset,
            ) {
                (None, None, None) => None,
                (Some(rate), Some(observed_at), discount_asset) => {
                    let c = crate::SpotCommission {
                        rate,
                        // The exact third-asset fee debit is persisted separately;
                        // recovery only needs the undiscounted fallback rate.
                        discounted_rate: rate,
                        observed_at,
                        discount_asset,
                    };
                    if !c.valid() {
                        return Err(OmsError::InvalidRow {
                            reason: "invalid persisted commission evidence".into(),
                        });
                    }
                    Some(c)
                }
                _ => {
                    return Err(OmsError::InvalidRow {
                        reason: "incomplete persisted commission evidence".into(),
                    });
                }
            };
            match (
                row.reserved_spend_asset,
                row.reserved_receipt_asset,
                row.reserved_amount,
                row.reserved_owned_quantity,
                row.reserved_reference_price,
            ) {
                (None, None, None, None, None)
                    if row.reserved_market_buy_cap.is_none()
                        && commission.is_none()
                        && row.reserved_discount_amount.is_none()
                        && row.reserved_discount_price.is_none()
                        && row.reserved_discount_at.is_none() => {}
                (
                    Some(spend_asset),
                    Some(receipt_asset),
                    Some(amount),
                    Some(owned_quantity),
                    Some(reference_price),
                ) if !spend_asset.is_empty()
                    && !receipt_asset.is_empty()
                    && spend_asset != receipt_asset
                    && amount > rust_decimal::Decimal::ZERO
                    && owned_quantity >= rust_decimal::Decimal::ZERO
                    && reference_price > rust_decimal::Decimal::ZERO
                    && row
                        .reserved_market_buy_cap
                        .is_none_or(|cap| cap == reference_price) =>
                {
                    let is_third_discount = commission
                        .as_ref()
                        .and_then(|c| c.discount_asset.as_deref())
                        .is_some_and(|asset| asset != spend_asset && asset != receipt_asset);
                    let discount_fee = match (
                        is_third_discount,
                        row.reserved_discount_amount,
                        row.reserved_discount_price,
                        row.reserved_discount_at,
                    ) {
                        (true, Some(fee), Some(price), Some(observed_at))
                            if fee >= rust_decimal::Decimal::ZERO
                                && price > rust_decimal::Decimal::ZERO =>
                        {
                            Some((fee, price, observed_at))
                        }
                        (false, None, None, None) => None,
                        _ => {
                            return Err(OmsError::InvalidRow {
                                reason: "incomplete persisted third-asset fee reservation".into(),
                            });
                        }
                    };
                    result.insert(
                        OrderId(row.id),
                        SpotReservation {
                            spend_asset,
                            receipt_asset,
                            amount,
                            owned_quantity,
                            reference_price,
                            market_buy_cap: row.reserved_market_buy_cap,
                            commission,
                            discount_fee_amount: discount_fee.map(|(fee, _, _)| fee),
                            discount_fee_price: discount_fee.map(|(_, price, _)| price),
                            discount_fee_at: discount_fee.map(|(_, _, observed_at)| observed_at),
                        },
                    );
                }
                _ => {
                    return Err(OmsError::InvalidRow {
                        reason: "invalid persisted spot reservation".into(),
                    });
                }
            }
        }
        Ok(result)
    }

    pub async fn get_submission_state(
        &self,
        id: OrderId,
    ) -> Result<Option<SubmissionState>, OmsError> {
        let state: Option<String> =
            sqlx::query_scalar("SELECT submission_state FROM orders WHERE id = $1")
                .bind(id.0)
                .fetch_optional(&self.pool)
                .await?;
        state.as_deref().map(SubmissionState::parse).transpose()
    }

    async fn write_order(
        &self,
        order: &Order,
        state: SubmissionState,
        reservation: Option<&SpotReservation>,
        parent: Option<uuid::Uuid>,
        link: Option<crate::IntentLink>,
        child: Option<crate::ChildLink>,
    ) -> Result<(), OmsError> {
        if order.reduce_only && !order.valid_reduce_only_scope() {
            return Err(OmsError::InvalidRow {
                reason: "invalid durable reduce-only order scope".into(),
            });
        }
        let row = OrderRow::from(order);
        let mut tx = self.pool.begin().await?;
        if let Some(parent) = parent {
            let r = reservation.ok_or_else(|| OmsError::InvalidRow {
                reason: "missing child reservation".into(),
            })?;
            Self::consume_parent_capital(&mut tx, parent, order, r).await?;
        }
        let result = sqlx::query(
            "INSERT INTO orders (id, exchange_order_id, symbol, venue, asset_class, side, order_type, quantity, price, stop_price, leverage, margin_mode, filled_quantity, status, created_at, updated_at, submission_state,
                reserved_spend_asset, reserved_receipt_asset, reserved_amount, reserved_owned_quantity, reserved_reference_price, reserved_market_buy_cap, reserved_commission_rate, reserved_commission_at, reserved_discount_asset, reserved_discount_amount, reserved_discount_price, reserved_discount_at, parent_allocation_id, intent_scope, intent_ordinal, ems_parent_id, ems_dispatch_id, reduce_only)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20, $21, $22, $23, $24, $25, $26, $27, $28, $29, $30, $31, $32, $33, $34, $35)
             ON CONFLICT (id) DO UPDATE SET
                exchange_order_id = EXCLUDED.exchange_order_id,
                leverage = EXCLUDED.leverage,
                margin_mode = EXCLUDED.margin_mode,
                filled_quantity = EXCLUDED.filled_quantity,
                status = EXCLUDED.status,
                updated_at = EXCLUDED.updated_at,
                submission_state = EXCLUDED.submission_state
             WHERE $17 <> 'Submitting' AND orders.reduce_only = EXCLUDED.reduce_only",
        )
        .bind(row.id)
        .bind(&row.exchange_order_id)
        .bind(&row.symbol)
        .bind(&row.venue)
        .bind(&row.asset_class)
        .bind(&row.side)
        .bind(&row.order_type)
        .bind(row.quantity)
        .bind(row.price)
        .bind(row.stop_price)
        .bind(row.leverage)
        .bind(&row.margin_mode)
        .bind(row.filled_quantity)
        .bind(&row.status)
        .bind(row.created_at)
        .bind(row.updated_at)
        .bind(state.as_str())
        .bind(reservation.map(|r| r.spend_asset.as_str()))
        .bind(reservation.map(|r| r.receipt_asset.as_str()))
        .bind(reservation.map(|r| r.amount))
        .bind(reservation.map(|r| r.owned_quantity))
        .bind(reservation.map(|r| r.reference_price))
        .bind(reservation.and_then(|r| r.market_buy_cap))
        .bind(reservation.and_then(|r| r.commission.as_ref().map(|c| c.rate)))
        .bind(reservation.and_then(|r| r.commission.as_ref().map(|c| c.observed_at)))
        .bind(reservation.and_then(|r| r.commission.as_ref().and_then(|c| c.discount_asset.as_deref())))
        .bind(reservation.and_then(|r| r.discount_fee_amount))
        .bind(reservation.and_then(|r| r.discount_fee_price))
        .bind(reservation.and_then(|r| r.discount_fee_at))
        .bind(parent)
        .bind(link.map(|l|l.run_scope))
        .bind(link.map(|l|rust_decimal::Decimal::from(l.intent_id.0)))
        .bind(child.map(|c|c.parent_id.0))
        .bind(child.map(|c|c.dispatch_id))
        .bind(row.reduce_only)
        .execute(&mut *tx)
        .await?;
        if result.rows_affected() != 1 {
            return Err(OmsError::QueryFailed {
                reason: "client order ID already exists".into(),
            });
        }
        tx.commit().await?;
        Ok(())
    }

    /// Read identity and submission state from the same durable row.
    pub(crate) async fn identity_snapshot(
        &self,
        id: OrderId,
    ) -> Result<
        Option<(
            Order,
            SubmissionState,
            Option<crate::IntentLink>,
            Option<crate::ChildLink>,
        )>,
        OmsError,
    > {
        #[derive(sqlx::FromRow)]
        struct IdentityRow {
            #[sqlx(flatten)]
            order: OrderRow,
            submission_state: String,
            intent_scope: Option<uuid::Uuid>,
            intent_ordinal: Option<rust_decimal::Decimal>,
            ems_parent_id: Option<uuid::Uuid>,
            ems_dispatch_id: Option<uuid::Uuid>,
        }
        let row: Option<IdentityRow> = sqlx::query_as("SELECT * FROM orders WHERE id = $1")
            .bind(id.0)
            .fetch_optional(&self.pool)
            .await?;
        row.map(|row| {
            Ok((
                Order::try_from(row.order)?,
                SubmissionState::parse(&row.submission_state)?,
                decode_intent_link(row.intent_scope, row.intent_ordinal)?,
                decode_child_link(row.ems_parent_id, row.ems_dispatch_id)?,
            ))
        })
        .transpose()
    }

    /// Read a persisted execution and immutable OMS linkage in one SQL snapshot.
    /// An unknown fill ID is not evidence that an exchange never executed.
    pub async fn fill_identity(
        &self,
        id: apexes_core::FillId,
    ) -> Result<Option<crate::FillIdentity>, OmsError> {
        Ok(self.fill_identities(&[id]).await?.pop().flatten())
    }

    /// Batch lookup, aligned to the caller's fill IDs. No execution or
    /// delivery state is modified by this independent evidence query.
    pub async fn fill_identities(
        &self,
        ids: &[apexes_core::FillId],
    ) -> Result<Vec<Option<crate::FillIdentity>>, OmsError> {
        #[derive(sqlx::FromRow)]
        struct Row {
            #[sqlx(flatten)]
            fill: FillRow,
            delivery_seq: i64,
            intent_scope: Option<uuid::Uuid>,
            intent_ordinal: Option<rust_decimal::Decimal>,
            ems_parent_id: Option<uuid::Uuid>,
            ems_dispatch_id: Option<uuid::Uuid>,
            matching_order: bool,
        }
        let keys: Vec<_> = ids.iter().map(|id| id.0).collect();
        let rows: Vec<Row> = sqlx::query_as(
            "SELECT f.*, o.intent_scope, o.intent_ordinal, o.ems_parent_id, o.ems_dispatch_id,
             (f.symbol=o.symbol AND f.venue=o.venue AND f.side=o.side
              AND f.quantity>0 AND f.quantity<=o.quantity AND f.price>0 AND f.fee>=0)
             AS matching_order
             FROM fills f JOIN orders o ON o.id=f.order_id WHERE f.id=ANY($1)",
        )
        .bind(&keys)
        .fetch_all(&self.pool)
        .await?;
        let mut by_id = HashMap::with_capacity(rows.len());
        for row in rows {
            let intent_link = decode_intent_link(row.intent_scope, row.intent_ordinal)?;
            let child_link = decode_child_link(row.ems_parent_id, row.ems_dispatch_id)?;
            if !row.matching_order
                || row.delivery_seq <= 0
                || row.fill.exchange_trade_id.is_empty()
                || (intent_link.is_some() && child_link.is_some())
            {
                return Err(OmsError::InvalidRow {
                    reason: "conflicting durable fill attribution".into(),
                });
            }
            let identity = crate::FillIdentity {
                delivery_sequence: row.delivery_seq,
                exchange_trade_id: row.fill.exchange_trade_id.clone(),
                fill: Fill::try_from(row.fill)?,
                intent_link,
                child_link,
            };
            by_id.insert(identity.fill.id, identity);
        }
        Ok(ids.iter().map(|id| by_id.remove(id)).collect())
    }

    /// Resolve a previously persisted run-scoped intent, including terminal
    /// orders. Absence is not authority to retry a previous submission.
    pub async fn client_order_for_intent(
        &self,
        link: crate::IntentLink,
    ) -> Result<Option<OrderId>, OmsError> {
        let link = link.validate()?;
        let id: Option<uuid::Uuid> = sqlx::query_scalar(
            "SELECT id FROM orders WHERE intent_scope = $1 AND intent_ordinal = $2",
        )
        .bind(link.run_scope)
        .bind(rust_decimal::Decimal::from(link.intent_id.0))
        .fetch_optional(&self.pool)
        .await?;
        Ok(id.map(OrderId))
    }

    /// Read-only exact dispatch lookup, including terminal children.
    pub async fn client_order_for_dispatch(
        &self,
        link: crate::ChildLink,
    ) -> Result<Option<OrderId>, OmsError> {
        let link = link.validate()?;
        let id: Option<uuid::Uuid> = sqlx::query_scalar(
            "SELECT id FROM orders WHERE ems_parent_id=$1 AND ems_dispatch_id=$2",
        )
        .bind(link.parent_id.0)
        .bind(link.dispatch_id)
        .fetch_optional(&self.pool)
        .await?;
        Ok(id.map(OrderId))
    }

    pub async fn get_order(&self, id: OrderId) -> Result<Option<Order>, OmsError> {
        let row: Option<OrderRow> = sqlx::query_as("SELECT * FROM orders WHERE id = $1")
            .bind(id.0)
            .fetch_optional(&self.pool)
            .await?;
        row.map(Order::try_from).transpose()
    }

    /// Returns every order currently NOT in a terminal state (`New` or
    /// `PartiallyFilled`) -- used by `OrderManager::reconcile` (and
    /// `OrderManager::new`'s startup recovery) to know which local
    /// orders need to be checked against the exchange.
    pub async fn get_open_orders(&self) -> Result<Vec<Order>, OmsError> {
        let rows: Vec<OrderRow> =
            sqlx::query_as("SELECT * FROM orders WHERE status IN ('New', 'PartiallyFilled')")
                .fetch_all(&self.pool)
                .await?;
        rows.into_iter().map(Order::try_from).collect()
    }

    /// Inserts a fill, keyed for deduplication on `(order_id,
    /// exchange_trade_id)` -- a real exchange's "my trades" endpoint
    /// returns the full trade history for an order every call, so this
    /// must be safely callable multiple times with the same
    /// `exchange_trade_id` without creating duplicate rows. Returns
    /// `Ok(true)` if a new row was inserted, `Ok(false)` if it already
    /// existed (the `ON CONFLICT DO NOTHING` path) -- callers (see
    /// `OrderManager::apply_exchange_update`, Task 10) use this to know
    /// whether to propagate the fill onward (e.g. into a
    /// `PortfolioLedger`).
    pub async fn insert_fill(
        &self,
        fill: &Fill,
        exchange_trade_id: &str,
    ) -> Result<bool, OmsError> {
        let mut connection = self.pool.acquire().await?;
        fill_reconciliation::insert_fill_on(&mut connection, fill, exchange_trade_id).await
    }

    pub async fn get_fills_for_order(&self, order_id: OrderId) -> Result<Vec<Fill>, OmsError> {
        let rows: Vec<FillRow> = sqlx::query_as("SELECT * FROM fills WHERE order_id = $1")
            .bind(order_id.0)
            .fetch_all(&self.pool)
            .await?;
        rows.into_iter().map(Fill::try_from).collect()
    }
}

fn decode_child_link(
    parent: Option<uuid::Uuid>,
    dispatch: Option<uuid::Uuid>,
) -> Result<Option<crate::ChildLink>, OmsError> {
    match (parent, dispatch) {
        (None, None) => Ok(None),
        (Some(parent), Some(dispatch_id)) => crate::ChildLink {
            parent_id: apexes_strategy::ParentOrderId(parent),
            dispatch_id,
        }
        .validate()
        .map(Some),
        _ => Err(OmsError::InvalidRow {
            reason: "incomplete EMS child linkage".into(),
        }),
    }
}

fn decode_intent_link(
    scope: Option<uuid::Uuid>,
    ordinal: Option<rust_decimal::Decimal>,
) -> Result<Option<crate::IntentLink>, OmsError> {
    use rust_decimal::prelude::ToPrimitive;
    match (scope, ordinal) {
        (None, None) => Ok(None),
        (Some(run_scope), Some(ordinal)) if ordinal.fract().is_zero() => {
            let id = ordinal.to_u64().ok_or_else(|| OmsError::InvalidRow {
                reason: "invalid intent ordinal".into(),
            })?;
            crate::IntentLink {
                run_scope,
                intent_id: apexes_strategy::IntentId(id),
            }
            .validate()
            .map(Some)
        }
        _ => Err(OmsError::InvalidRow {
            reason: "incomplete or invalid intent linkage".into(),
        }),
    }
}

#[cfg(test)]
mod connected_identity_tests {
    use super::*;
    use std::sync::Arc;
    use uuid::Uuid;

    #[tokio::test]
    #[ignore = "requires isolated PostgreSQL"]
    async fn recovery_lease_inspection_refuses_missing_advisory_lock() {
        let url = "postgres://apexes:apexes@localhost:5432/apexes";
        let admin = PgPool::connect(url).await.unwrap();
        let schema = format!("oms_lease_fixture_{}", Uuid::new_v4().simple());
        sqlx::query(sqlx::AssertSqlSafe(format!("CREATE SCHEMA {schema}")))
            .execute(&admin)
            .await
            .unwrap();
        let url = format!("{url}?options[search_path]={schema}");
        let expected = OrderStore::inspect_connected_database(&url).await.unwrap();
        let owner = "recovery-lease-fixture";
        let digest = format!("{:x}", sha2::Sha256::digest(owner.as_bytes()));
        let mut store = OrderStore::new(&url).await.unwrap();
        assert!(
            store
                .verify_recovery_inventory_lease(&expected, &digest)
                .await
                .is_err()
        );
        store.bind_spot_inventory(owner).await.unwrap();
        store
            .verify_recovery_inventory_lease(&expected, &digest)
            .await
            .unwrap();
        assert!(
            store
                .verify_recovery_inventory_lease(&expected, &"0".repeat(64))
                .await
                .is_err()
        );
        // Test-only simulation: remove this isolated fixture's session lock
        // while keeping the same connected identity and persisted owner.
        let released: bool =
            sqlx::query_scalar("SELECT pg_advisory_unlock(hashtext(current_schema()), $1)")
                .bind(INVENTORY_LEASE_KEY)
                .fetch_one(store.inventory_lease.as_mut().unwrap())
                .await
                .unwrap();
        assert!(released);
        store.verify_connected_database(&expected).await.unwrap();
        assert!(
            store
                .verify_recovery_inventory_lease(&expected, &digest)
                .await
                .is_err()
        );
        let mut competitor = OrderStore::new(&url).await.unwrap();
        competitor.bind_spot_inventory(owner).await.unwrap();
        competitor
            .verify_recovery_inventory_lease(&expected, &digest)
            .await
            .unwrap();
        assert!(
            store
                .verify_recovery_inventory_lease(&expected, &digest)
                .await
                .is_err()
        );
        drop(competitor);
        drop(store);
        sqlx::query(sqlx::AssertSqlSafe(format!("DROP SCHEMA {schema} CASCADE")))
            .execute(&admin)
            .await
            .unwrap();
    }

    #[tokio::test]
    #[ignore = "requires isolated PostgreSQL"]
    async fn qualified_checkpoint_transactions_refuse_same_owner_other_schema() {
        use apexes_strategy::checkpoint::{CheckpointReceipt, StateCursor, StateIdentity};
        let url = "postgres://apexes:apexes@localhost:5432/apexes";
        let admin = PgPool::connect(url).await.unwrap();
        let schema = format!("oms_checkpoint_identity_{}", Uuid::new_v4().simple());
        let other = format!("{schema}_other");
        for name in [&schema, &other] {
            sqlx::query(sqlx::AssertSqlSafe(format!("CREATE SCHEMA {name}")))
                .execute(&admin)
                .await
                .unwrap();
        }
        let original_url = format!("{url}?options[search_path]={schema}");
        let other_url = format!("{url}?options[search_path]={other}");
        let owner = "same-owner-fixture";
        let expected = OrderStore::inspect_connected_database(&original_url)
            .await
            .unwrap();
        let gate = Arc::new(crate::KillSwitch::managed());
        let mut store =
            OrderStore::new_qualified_with_health(&original_url, &expected, Some(gate.clone()))
                .await
                .unwrap();
        store.bind_spot_inventory(owner).await.unwrap();
        let mut other_store = OrderStore::new(&other_url).await.unwrap();
        other_store.bind_spot_inventory(owner).await.unwrap();
        assert!(
            other_store
                .load_strategy_checkpoint(None)
                .await
                .unwrap()
                .is_none()
        );
        drop(other_store);
        assert!(
            store
                .load_strategy_checkpoint(None)
                .await
                .unwrap()
                .is_none()
        );
        gate.begin_reconciliation();
        gate.startup_ready();
        sqlx::query(sqlx::AssertSqlSafe(format!("SET search_path TO {other}")))
            .execute(store.inventory_lease.as_mut().unwrap())
            .await
            .unwrap();
        assert!(matches!(
            store.load_strategy_checkpoint(None).await,
            Err(crate::CheckpointStoreError::DatabaseIdentity)
        ));
        assert!(matches!(
            store.check_legacy_checkpoint_startup().await,
            Err(crate::CheckpointStoreError::DatabaseIdentity)
        ));
        let receipt = crate::CoherentCheckpointReceipt {
            version: 1,
            checkpoint: CheckpointReceipt {
                identity: StateIdentity {
                    strategy: "fixture".into(),
                    revision: "v1".into(),
                    config_sha256: "a".repeat(64),
                    scope: "fixture".into(),
                    payload_version: 1,
                },
                cursor: StateCursor {
                    ordinal: 1,
                    observed_at: chrono::Utc::now(),
                },
                envelope_sha256: "b".repeat(64),
            },
            run_scope: Uuid::new_v4(),
            last_intent: 0,
            fill_sequence: 0,
            terminal_sequence: 0,
            order_count: 0,
            fill_count: 0,
            journal_sha256: "c".repeat(64),
            capture_sha256: None,
            ems: None,
        };
        assert!(matches!(
            store.verify_coherent_boundary(&receipt).await,
            Err(crate::CheckpointStoreError::DatabaseIdentity)
        ));
        assert!(gate.is_engaged());
        gate.startup_ready();
        assert!(gate.blocks_submissions());
        for scoped in [&original_url, &other_url] {
            let pool = PgPool::connect(scoped).await.unwrap();
            assert!(sqlx::query_scalar::<_, bool>("SELECT NOT EXISTS(SELECT 1 FROM strategy_checkpoint_head) AND NOT EXISTS(SELECT 1 FROM strategy_checkpoint_startup_claim) AND NOT EXISTS(SELECT 1 FROM strategy_checkpoint_boundary)").fetch_one(&pool).await.unwrap());
            pool.close().await;
        }
        drop(store);
        for name in [schema, other] {
            sqlx::query(sqlx::AssertSqlSafe(format!("DROP SCHEMA {name} CASCADE")))
                .execute(&admin)
                .await
                .unwrap();
        }
    }

    #[tokio::test]
    #[ignore = "requires isolated PostgreSQL"]
    async fn qualified_oms_checkout_and_lease_refuse_changed_identity() {
        let url = "postgres://apexes:apexes@localhost:5432/apexes";
        let admin = PgPool::connect(url).await.unwrap();
        for lease in [false, true] {
            let schema = format!("oms_identity_{}", Uuid::new_v4().simple());
            let other = format!("{schema}_other");
            for name in [&schema, &other] {
                sqlx::query(sqlx::AssertSqlSafe(format!("CREATE SCHEMA {name}")))
                    .execute(&admin)
                    .await
                    .unwrap();
            }
            let scoped_url = format!("{url}?options[search_path]={schema}");
            let expected = OrderStore::inspect_connected_database(&scoped_url)
                .await
                .unwrap();
            let gate = Arc::new(crate::KillSwitch::managed());
            let mut store =
                OrderStore::new_qualified_with_health(&scoped_url, &expected, Some(gate.clone()))
                    .await
                    .unwrap();
            store
                .bind_spot_inventory("identity-test-owner")
                .await
                .unwrap();
            gate.begin_reconciliation();
            gate.startup_ready();
            assert!(!gate.blocks_submissions());
            let change = sqlx::AssertSqlSafe(format!("SET search_path TO {other}"));
            if lease {
                sqlx::query(change)
                    .execute(store.inventory_lease.as_mut().unwrap())
                    .await
                    .unwrap();
                assert!(store.verify_inventory_lease().await.is_err());
            } else {
                let mut held = Vec::new();
                for _ in 0..store.pool.size() {
                    held.push(store.pool.acquire().await.unwrap());
                }
                let mut connection = held.pop().expect("pool has an initialized connection");
                sqlx::query(change).execute(&mut *connection).await.unwrap();
                connection.return_to_pool().await;
                let mut checked = store.pool.acquire().await.unwrap();
                expected.verify_connection(&mut checked).await.unwrap();
                drop(checked);
                drop(held);
            }
            assert!(gate.is_engaged());
            gate.startup_ready();
            assert!(gate.blocks_submissions());
            let other_url = format!("{url}?options[search_path]={other}");
            let other_pool = PgPool::connect(&other_url).await.unwrap();
            assert!(sqlx::query_scalar::<_, bool>("SELECT to_regclass('orders') IS NULL AND to_regclass('strategy_checkpoint_head') IS NULL").fetch_one(&other_pool).await.unwrap());
            other_pool.close().await;
            drop(store);
            for name in [schema, other] {
                sqlx::query(sqlx::AssertSqlSafe(format!("DROP SCHEMA {name} CASCADE")))
                    .execute(&admin)
                    .await
                    .unwrap();
            }
        }
    }
}

#[cfg(test)]
mod intent_link_tests {
    use super::*;
    use rust_decimal::Decimal;
    use uuid::Uuid;
    #[test]
    fn decode_scoped_identity_without_rounding_or_partial_links() {
        let scope = Uuid::new_v4();
        assert_eq!(decode_intent_link(None, None).unwrap(), None);
        assert_eq!(
            decode_intent_link(Some(scope), Some(Decimal::from(u64::MAX))).unwrap(),
            Some(crate::IntentLink {
                run_scope: scope,
                intent_id: apexes_strategy::IntentId(u64::MAX)
            })
        );
        for (scope, ordinal) in [
            (Some(scope), None),
            (None, Some(Decimal::ONE)),
            (Some(Uuid::nil()), Some(Decimal::ONE)),
            (Some(scope), Some(Decimal::ZERO)),
            (Some(scope), Some(Decimal::NEGATIVE_ONE)),
            (Some(scope), Some(Decimal::new(15, 1))),
            (Some(scope), Some(Decimal::from(u64::MAX) + Decimal::ONE)),
        ] {
            assert!(decode_intent_link(scope, ordinal).is_err());
        }
    }
}

fn bounded_refusal_reason(reason: &str) -> Option<&str> {
    if reason.is_empty() {
        return None;
    }
    if reason.len() <= 4096 {
        return Some(reason);
    }
    let mut end = 4096;
    while end > 0 && !reason.is_char_boundary(end) {
        end -= 1;
    }
    (end > 0).then(|| &reason[..end])
}
