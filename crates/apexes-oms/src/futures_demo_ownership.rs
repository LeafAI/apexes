//! Dedicated USD-M demo ownership boundary. Unlike the Spot OMS owner,
//! this is an explicit product-specific schema with no inherited orders.
//! A lost lease or an armed session requires audited recovery, not a
//! replacement startup based on an apparently flat account.

use apexes_core::UsdmEnvironment;
use std::time::Duration;

use apexes_core::{MarginMode, OrderId};
use rust_decimal::Decimal;
use sha2::{Digest, Sha256};
use sqlx::{Connection, PgConnection};
use uuid::Uuid;

use crate::ConnectedDatabaseIdentity;
use crate::store::{
    REQUIRED_READ_ONLY_TABLES, REQUIRED_SEQUENCES, REQUIRED_TABLES, apply_schema_migrations_on,
    futures_demo_order_evidence::{FuturesDemoOrderEvidence, read_order_evidence_on},
    verify_existing_schema_on,
};

pub mod baseline;
pub mod execution;
pub mod recovery;
pub mod v7_funding;

const TIMEOUT: Duration = Duration::from_secs(5);
// Same cooperating schema lock namespace as the existing inventory lease.
// The canonical schema name is derived from the credential fingerprint;
// this prevents changing the strategy or schema to bypass a dirty owner.
const SCHEMA_LOCK_KEY: i32 = 20261126;
const TABLE: &str = "futures_demo_owner";
const DDL: &str = r"
CREATE TABLE futures_demo_owner (
    singleton boolean PRIMARY KEY CHECK(singleton),
    credential_sha256 text NOT NULL CHECK(credential_sha256 ~ '^[0-9a-f]{64}$'),
    owner_sha256 text NOT NULL CHECK(owner_sha256 ~ '^[0-9a-f]{64}$'),
    epoch bigint NOT NULL CHECK(epoch >= 0),
    phase text NOT NULL CHECK(phase IN ('idle','observing','execution_unresolved')),
    session_id uuid,
    CHECK ((phase='idle' AND session_id IS NULL)
        OR (phase<>'idle' AND session_id IS NOT NULL
            AND session_id <> '00000000-0000-0000-0000-000000000000'::uuid))
)";

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum FuturesDemoOwnershipError {
    #[error("invalid Futures demo ownership identity")]
    Identity,
    #[error("selected Futures demo database or canonical schema mismatch")]
    Database,
    #[error("Futures demo schema not exclusively provisioned for this product")]
    Schema,
    #[error("Futures demo runtime principal has unsafe or insufficient privileges")]
    Role,
    #[error("Futures demo ownership is already leased")]
    Busy,
    #[error("Futures demo schema belongs to another credential or strategy configuration")]
    Owner,
    #[error("prior Futures demo session is unresolved; audited recovery required")]
    Recovery,
    #[error("Futures demo ownership lease was lost or contradicted")]
    Lease,
    #[error("Futures demo ownership transition is not permitted")]
    Transition,
    #[error("Futures demo ownership database operation failed or timed out")]
    Storage,
}

type Error = FuturesDemoOwnershipError;

fn sha256(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

/// Identifies the initial single-symbol, one-way, USDT demo policy.
/// The caller must independently pin the complete strategy/config digest,
/// including strategy parameters, limits, and product-specific settings.
/// No secrets or raw API keys belong in this type.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FuturesDemoOwner {
    environment: UsdmEnvironment,
    credential_sha256: String,
    configuration_sha256: String,
    symbol: String,
    leverage: u8,
    margin_mode: MarginMode,
    minimum_available_usdt: Decimal,
}

impl FuturesDemoOwner {
    pub fn new(
        credential_sha256: &str,
        configuration_sha256: &str,
        symbol: &str,
        leverage: u8,
        margin_mode: MarginMode,
        minimum_available_usdt: Decimal,
    ) -> Result<Self, Error> {
        Self::new_for_environment(
            UsdmEnvironment::Demo,
            credential_sha256,
            configuration_sha256,
            symbol,
            leverage,
            margin_mode,
            minimum_available_usdt,
        )
    }

    pub fn new_for_environment(
        environment: UsdmEnvironment,
        credential_sha256: &str,
        configuration_sha256: &str,
        symbol: &str,
        leverage: u8,
        margin_mode: MarginMode,
        minimum_available_usdt: Decimal,
    ) -> Result<Self, Error> {
        if !sha256(credential_sha256)
            || !sha256(configuration_sha256)
            || !(1..=5).contains(&leverage)
            || minimum_available_usdt <= Decimal::ZERO
            || !symbol.strip_suffix("USDT").is_some_and(|base| {
                (1..=14).contains(&base.len())
                    && base
                        .bytes()
                        .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit())
            })
        {
            return Err(Error::Identity);
        }
        Ok(Self {
            environment,
            credential_sha256: credential_sha256.into(),
            configuration_sha256: configuration_sha256.into(),
            symbol: symbol.into(),
            leverage,
            margin_mode,
            minimum_available_usdt: minimum_available_usdt.normalize(),
        })
    }

    pub fn environment(&self) -> UsdmEnvironment {
        self.environment
    }

    /// Canonical database-local owner namespace. Changing strategy or
    /// risk configuration does not create a fresh namespace.
    pub fn schema_name(&self) -> String {
        self.schema_name_for_environment(self.environment)
    }

    pub fn schema_name_for_environment(&self, environment: UsdmEnvironment) -> String {
        let prefix = match environment {
            UsdmEnvironment::Demo => "apexes_futures_demo_",
            UsdmEnvironment::Mainnet => "apexes_futures_mainnet_",
        };
        format!("{prefix}{}", &self.credential_sha256[..40])
    }

    pub fn digest(&self) -> String {
        self.digest_for_environment(self.environment)
    }

    pub fn digest_for_environment(&self, environment: UsdmEnvironment) -> String {
        let mode = match self.margin_mode {
            MarginMode::Cross => "cross",
            MarginMode::Isolated => "isolated",
        };
        format!(
            "{:x}",
            Sha256::digest(
                format!(
                    "{}\0{}\0{}\0{}\0{}\0{mode}\0{}",
                    environment.owner_marker_domain(),
                    self.credential_sha256,
                    self.configuration_sha256,
                    self.symbol,
                    self.leverage,
                    self.minimum_available_usdt,
                )
                .as_bytes()
            )
        )
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FuturesDemoOwnershipPhase {
    Observing,
    ExecutionUnresolved,
}

impl FuturesDemoOwnershipPhase {
    fn wire(self) -> &'static str {
        match self {
            Self::Observing => "observing",
            Self::ExecutionUnresolved => "execution_unresolved",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, sqlx::FromRow)]
struct OwnerRow {
    credential_sha256: String,
    owner_sha256: String,
    epoch: i64,
    phase: String,
    session_id: Option<Uuid>,
}

async fn connected(
    url: &str,
    expected: &ConnectedDatabaseIdentity,
    owner: &FuturesDemoOwner,
) -> Result<PgConnection, Error> {
    let mut conn = tokio::time::timeout(TIMEOUT, PgConnection::connect(url))
        .await
        .map_err(|_| Error::Storage)?
        .map_err(|_| Error::Storage)?;
    verify_database(&mut conn, expected, owner).await?;
    Ok(conn)
}

async fn verify_database(
    conn: &mut PgConnection,
    expected: &ConnectedDatabaseIdentity,
    owner: &FuturesDemoOwner,
) -> Result<(), Error> {
    tokio::time::timeout(TIMEOUT, expected.verify_connection(conn))
        .await
        .map_err(|_| Error::Database)?
        .map_err(|_| Error::Database)?;
    let exact: bool = sqlx::query_scalar(
        "SELECT pg_catalog.current_schema()::text=$1
            AND pg_catalog.current_schemas(false)::text[]=ARRAY[$1]::text[]
            AND pg_catalog.pg_my_temp_schema()=0",
    )
    .bind(owner.schema_name())
    .fetch_one(conn)
    .await
    .map_err(|_| Error::Database)?;
    if !exact {
        return Err(Error::Database);
    }
    Ok(())
}

async fn try_lock(conn: &mut PgConnection, transaction: bool) -> Result<(), Error> {
    let sql: &'static str = if transaction {
        "SELECT pg_catalog.pg_try_advisory_xact_lock(pg_catalog.hashtext(pg_catalog.current_schema()),$1)"
    } else {
        "SELECT pg_catalog.pg_try_advisory_lock(pg_catalog.hashtext(pg_catalog.current_schema()),$1)"
    };
    let held: bool = sqlx::query_scalar(sql)
        .bind(SCHEMA_LOCK_KEY)
        .fetch_one(conn)
        .await
        .map_err(|_| Error::Storage)?;
    if !held {
        return Err(Error::Busy);
    }
    Ok(())
}

async fn verify_lock(conn: &mut PgConnection) -> Result<(), Error> {
    let held:bool=sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM pg_catalog.pg_locks
            WHERE locktype='advisory' AND pid=pg_catalog.pg_backend_pid()
            AND database=(SELECT oid FROM pg_catalog.pg_database WHERE datname=pg_catalog.current_database())
            AND classid::bigint=(pg_catalog.hashtext(pg_catalog.current_schema())::bigint & 4294967295)
            AND objid::bigint=$1 AND objsubid=2 AND mode='ExclusiveLock' AND granted)")
        .bind(i64::from(SCHEMA_LOCK_KEY)).fetch_one(conn).await.map_err(|_|Error::Lease)?;
    if !held {
        return Err(Error::Lease);
    }
    Ok(())
}

async fn relations(conn: &mut PgConnection) -> Result<Vec<String>, Error> {
    sqlx::query_scalar(
        "SELECT c.relname::text FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace
         WHERE n.nspname=pg_catalog.current_schema() AND c.relkind IN ('r','p','v','m','f','S')
         ORDER BY c.relname")
        .fetch_all(conn).await.map_err(|_|Error::Schema)
}

async fn verify_owner_table(conn: &mut PgConnection) -> Result<(), Error> {
    // Check ordinary permanent table, exact column names/types/nullability,
    // singleton primary key and declared checks. This is a cooperating
    // application boundary, not attestation against a hostile DB owner.
    let valid:bool=sqlx::query_scalar(
        "SELECT c.relkind='r' AND c.relpersistence='p' AND NOT c.relrowsecurity AND NOT c.relforcerowsecurity
          AND (SELECT count(*) FROM pg_catalog.pg_attribute a WHERE a.attrelid=c.oid AND a.attnum>0 AND NOT a.attisdropped)=6
          AND (SELECT count(*) FROM pg_catalog.pg_attribute a WHERE a.attrelid=c.oid AND a.attnum>0 AND NOT a.attisdropped
                AND (a.attname::text, a.atttypid::regtype::text, a.attnotnull) IN
                (('singleton','boolean',true),('credential_sha256','text',true),('owner_sha256','text',true),
                 ('epoch','bigint',true),('phase','text',true),('session_id','uuid',false)))=6
          AND (SELECT count(*) FROM pg_catalog.pg_constraint k WHERE k.conrelid=c.oid AND k.contype='p'
                AND k.convalidated AND k.conkey=ARRAY[1]::smallint[])=1
          AND (SELECT count(*) FROM pg_catalog.pg_constraint k WHERE k.conrelid=c.oid AND k.contype='c' AND k.convalidated)=6
          AND NOT EXISTS(SELECT 1 FROM pg_catalog.pg_trigger t WHERE t.tgrelid=c.oid AND NOT t.tgisinternal)
          AND NOT EXISTS(SELECT 1 FROM pg_catalog.pg_rewrite r WHERE r.ev_class=c.oid)
         FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace
         WHERE n.nspname=pg_catalog.current_schema() AND c.relname='futures_demo_owner'")
        .fetch_one(conn).await.map_err(|_|Error::Schema)?;
    if !valid {
        return Err(Error::Schema);
    }
    Ok(())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SchemaMode {
    OwnerOnly,
    OwnedOmsReader,
    OwnedOmsWriter,
}

fn expected_relations(mode: SchemaMode) -> Vec<String> {
    let mut names = vec![TABLE.to_owned()];
    if mode != SchemaMode::OwnerOnly {
        names.extend(
            REQUIRED_TABLES
                .iter()
                .chain(REQUIRED_READ_ONLY_TABLES)
                .chain(REQUIRED_SEQUENCES)
                .map(|name| (*name).to_owned()),
        );
    }
    names.sort_unstable();
    names
}

async fn verify_relations(conn: &mut PgConnection, mode: SchemaMode) -> Result<(), Error> {
    let actual = relations(conn).await?;
    let mut expected = expected_relations(mode);
    if mode != SchemaMode::OwnerOnly && actual.iter().any(|name| name == baseline::BASELINE_TABLE) {
        expected.push(baseline::BASELINE_TABLE.to_owned());
        expected.sort_unstable();
        baseline::verify_schema(conn).await?;
    }
    if mode != SchemaMode::OwnerOnly && actual.iter().any(|name| name == recovery::archive::TABLE) {
        if !actual.iter().any(|name| name == baseline::BASELINE_TABLE) {
            return Err(Error::Schema);
        }
        expected.push(recovery::archive::TABLE.to_owned());
        expected.sort_unstable();
        recovery::archive::verify_schema(conn).await?;
    }
    if mode != SchemaMode::OwnerOnly && actual.iter().any(|name| name == v7_funding::TABLE) {
        if !actual.iter().any(|name| name == baseline::BASELINE_TABLE) {
            return Err(Error::Schema);
        }
        expected.push(v7_funding::TABLE.to_owned());
        expected.sort_unstable();
        v7_funding::verify_schema(conn).await?;
    }
    if actual != expected {
        return Err(Error::Schema);
    }
    verify_owner_table(conn).await
}

async fn verify_schema_mode(conn: &mut PgConnection, mode: SchemaMode) -> Result<(), Error> {
    verify_relations(conn, mode).await?;
    if mode != SchemaMode::OwnerOnly {
        let mut tx = conn.begin().await.map_err(|_| Error::Storage)?;
        verify_existing_schema_on(&mut tx)
            .await
            .map_err(|_| Error::Schema)?;
        tx.rollback().await.map_err(|_| Error::Storage)?;
    }
    Ok(())
}

/// The combined schema is a reader boundary, not the general Spot
/// runtime role. No execution writes or sequence mutations yet.
async fn verify_oms_role(conn: &mut PgConnection, mode: SchemaMode) -> Result<(), Error> {
    if baseline::present(conn).await? {
        baseline::verify_role(conn, mode == SchemaMode::OwnedOmsWriter).await?;
    }
    if recovery::archive::present(conn).await? {
        recovery::archive::verify_runtime(conn).await?;
    }
    if v7_funding::present(conn).await? {
        v7_funding::verify_role(conn, mode == SchemaMode::OwnedOmsWriter).await?;
    }
    if mode == SchemaMode::OwnedOmsWriter {
        return execution::verify_writer_role(conn).await;
    }
    let names: Vec<&str> = REQUIRED_TABLES
        .iter()
        .chain(REQUIRED_READ_ONLY_TABLES)
        .copied()
        .collect();
    let tables_ok:bool=sqlx::query_scalar(
        "SELECT count(*)=$2 AND COALESCE(bool_and(
            c.relkind='r' AND c.relpersistence='p' AND NOT c.relrowsecurity AND NOT c.relforcerowsecurity
            AND NOT pg_catalog.pg_has_role(current_user,c.relowner,'MEMBER')
            AND pg_catalog.has_table_privilege(current_user,c.oid,'SELECT')
            AND NOT pg_catalog.has_table_privilege(current_user,c.oid,'INSERT,UPDATE,DELETE,TRUNCATE,REFERENCES,TRIGGER')
            AND NOT pg_catalog.has_any_column_privilege(current_user,c.oid,'INSERT,UPDATE,REFERENCES')
            AND NOT EXISTS(SELECT 1 FROM pg_catalog.pg_trigger t WHERE t.tgrelid=c.oid AND NOT t.tgisinternal)
            AND NOT EXISTS(SELECT 1 FROM pg_catalog.pg_rewrite r WHERE r.ev_class=c.oid)
            ),false)
         FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace
         WHERE n.nspname=pg_catalog.current_schema() AND c.relname::text=ANY($1)")
        .bind(&names).bind(names.len() as i64).fetch_one(&mut *conn).await.map_err(|_|Error::Role)?;
    let sequences_ok: bool = sqlx::query_scalar(
        "SELECT count(*)=$2 AND COALESCE(bool_and(
            c.relkind='S' AND NOT pg_catalog.pg_has_role(current_user,c.relowner,'MEMBER')
            AND NOT pg_catalog.has_sequence_privilege(current_user,c.oid,'USAGE,SELECT,UPDATE')
            ),false)
         FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace
         WHERE n.nspname=pg_catalog.current_schema() AND c.relname::text=ANY($1)",
    )
    .bind(REQUIRED_SEQUENCES)
    .bind(REQUIRED_SEQUENCES.len() as i64)
    .fetch_one(conn)
    .await
    .map_err(|_| Error::Role)?;
    if !tables_ok || !sequences_ok {
        return Err(Error::Role);
    }
    Ok(())
}

/// The legacy-compatible schema cannot adopt Spot or unrelated history.
async fn verify_oms_scope(
    conn: &mut PgConnection,
    owner: &FuturesDemoOwner,
    require_empty: bool,
) -> Result<(), Error> {
    let empty_aux: bool = sqlx::query_scalar(
        "SELECT NOT EXISTS(SELECT 1 FROM spot_inventory_owner)
         AND NOT EXISTS(SELECT 1 FROM spot_parent_allocations)
         AND NOT EXISTS(SELECT 1 FROM strategy_checkpoint_head)
         AND NOT EXISTS(SELECT 1 FROM strategy_checkpoint_startup_claim)
         AND NOT EXISTS(SELECT 1 FROM strategy_checkpoint_boundary)
         AND NOT EXISTS(SELECT 1 FROM strategy_checkpoint_batch)
         AND NOT EXISTS(SELECT 1 FROM strategy_checkpoint_batch_members)
         AND NOT EXISTS(SELECT 1 FROM strategy_coherent_startup_claim)
         AND NOT EXISTS(SELECT 1 FROM account_capital_state)
         AND NOT EXISTS(SELECT 1 FROM account_capital_journal)
         AND NOT EXISTS(SELECT 1 FROM oms_pre_trade_risk_refusals)",
    )
    .fetch_one(&mut *conn)
    .await
    .map_err(|_| Error::Schema)?;
    if !empty_aux {
        return Err(Error::Recovery);
    }
    if require_empty && !v7_funding::read(conn).await?.is_empty() {
        return Err(Error::Recovery);
    }
    let valid: bool = sqlx::query_scalar(
        "SELECT NOT EXISTS(SELECT 1 FROM orders WHERE
           $1 OR symbol<>$2 OR venue<>'Binance' OR asset_class<>'Perpetual'
           OR leverage IS DISTINCT FROM $3 OR margin_mode IS DISTINCT FROM $4
           OR ems_parent_id IS NOT NULL OR ems_dispatch_id IS NOT NULL
           OR parent_allocation_id IS NOT NULL OR reserved_amount IS NOT NULL
           OR reservation_breached)
         AND NOT EXISTS(SELECT 1 FROM fills f LEFT JOIN orders o ON o.id=f.order_id
           WHERE $1 OR o.id IS NULL OR f.symbol<>o.symbol OR f.venue<>o.venue
           OR f.side<>o.side OR f.fee_currency IS DISTINCT FROM 'USDT')",
    )
    .bind(require_empty)
    .bind(&owner.symbol)
    .bind(Decimal::from(owner.leverage))
    .bind(format!("{:?}", owner.margin_mode))
    .fetch_one(conn)
    .await
    .map_err(|_| Error::Schema)?;
    if !valid {
        return Err(Error::Recovery);
    }
    Ok(())
}

async fn verify_runtime_role(conn: &mut PgConnection) -> Result<(), Error> {
    // Explicit migration principal provisions the row. The runtime is
    // allowed SELECT and UPDATE on transition columns only, never owner,
    // insert/delete/truncate or DDL. Do not run with the migration login.
    let ok: bool = sqlx::query_scalar(
        "SELECT current_user=session_user AND r.rolcanlogin
            AND NOT EXISTS(SELECT 1 FROM pg_catalog.pg_auth_members m WHERE m.member=r.oid)
            AND NOT r.rolsuper AND NOT r.rolcreaterole AND NOT r.rolcreatedb
            AND NOT r.rolreplication AND NOT r.rolbypassrls
            AND NOT pg_catalog.pg_has_role(current_user,n.nspowner,'MEMBER')
            AND NOT pg_catalog.pg_has_role(current_user,c.relowner,'MEMBER')
            AND NOT pg_catalog.pg_has_role(current_user,d.datdba,'MEMBER')
            AND NOT pg_catalog.has_schema_privilege(current_user,n.oid,'CREATE')
            AND pg_catalog.has_schema_privilege(current_user,n.oid,'USAGE')
            AND NOT pg_catalog.has_database_privilege(current_user,d.oid,'CREATE')
            AND pg_catalog.has_table_privilege(current_user,c.oid,'SELECT')
            AND NOT pg_catalog.has_table_privilege(current_user,c.oid,'INSERT')
            AND NOT pg_catalog.has_table_privilege(current_user,c.oid,'UPDATE')
            AND NOT pg_catalog.has_table_privilege(current_user,c.oid,'DELETE')
            AND NOT pg_catalog.has_table_privilege(current_user,c.oid,'TRUNCATE')
            AND NOT pg_catalog.has_table_privilege(current_user,c.oid,'REFERENCES')
            AND NOT pg_catalog.has_table_privilege(current_user,c.oid,'TRIGGER')
            AND NOT pg_catalog.has_any_column_privilege(current_user,c.oid,'INSERT')
            AND NOT pg_catalog.has_any_column_privilege(current_user,c.oid,'REFERENCES')
            AND NOT pg_catalog.has_column_privilege(current_user,c.oid,'singleton','UPDATE')
            AND NOT pg_catalog.has_column_privilege(current_user,c.oid,'credential_sha256','UPDATE')
            AND NOT pg_catalog.has_column_privilege(current_user,c.oid,'owner_sha256','UPDATE')
            AND pg_catalog.has_column_privilege(current_user,c.oid,'epoch','UPDATE')
            AND pg_catalog.has_column_privilege(current_user,c.oid,'phase','UPDATE')
            AND pg_catalog.has_column_privilege(current_user,c.oid,'session_id','UPDATE')
         FROM pg_catalog.pg_roles r
         JOIN pg_catalog.pg_database d ON d.datname=pg_catalog.current_database()
         JOIN pg_catalog.pg_namespace n ON n.nspname=pg_catalog.current_schema()
         JOIN pg_catalog.pg_class c ON c.relnamespace=n.oid AND c.relname='futures_demo_owner'
         WHERE r.rolname=current_user",
    )
    .fetch_one(conn)
    .await
    .map_err(|_| Error::Role)?;
    if !ok {
        return Err(Error::Role);
    }
    Ok(())
}

async fn owner_row(conn: &mut PgConnection, owner: &FuturesDemoOwner) -> Result<OwnerRow, Error> {
    let rows:Vec<OwnerRow>=sqlx::query_as(
        "SELECT credential_sha256,owner_sha256,epoch,phase,session_id FROM futures_demo_owner LIMIT 2")
        .fetch_all(conn).await.map_err(|_|Error::Storage)?;
    let [row] = rows.as_slice() else {
        return Err(Error::Schema);
    };
    if row.credential_sha256 != owner.credential_sha256 || row.owner_sha256 != owner.digest() {
        return Err(Error::Owner);
    }
    if row.epoch < 0
        || match row.phase.as_str() {
            "idle" => row.session_id.is_some(),
            "observing" | "execution_unresolved" => {
                row.epoch == 0 || row.session_id.is_none_or(|id| id.is_nil())
            }
            _ => true,
        }
    {
        return Err(Error::Schema);
    }
    Ok(row.clone())
}

/// Explicit provisioning only. The administrator must pre-create the
/// canonical schema and use an independently pinned database identity.
/// Never adopts or resets an existing table, even for the same owner.
pub async fn provision_futures_demo_owner(
    url: &str,
    expected: &ConnectedDatabaseIdentity,
    owner: &FuturesDemoOwner,
) -> Result<(), Error> {
    provision_with_mode(url, expected, owner, SchemaMode::OwnerOnly, false).await
}

/// Explicit combined provisioning, only into the empty canonical schema.
/// Owner marker and checksum-pinned OMS migrations commit atomically.
/// No automatic upgrade or adoption of an existing owner-only schema.
pub async fn provision_futures_demo_owner_with_oms(
    url: &str,
    expected: &ConnectedDatabaseIdentity,
    owner: &FuturesDemoOwner,
) -> Result<(), Error> {
    provision_with_mode(url, expected, owner, SchemaMode::OwnedOmsReader, false).await
}

/// Explicit fresh V7 schema provisioning. No upgrade/adoption of an existing owner.
pub async fn provision_futures_demo_v7_owner(
    url: &str,
    expected: &ConnectedDatabaseIdentity,
    owner: &FuturesDemoOwner,
) -> Result<(), Error> {
    if owner.symbol.trim().is_empty()
        || owner.leverage != 2
        || owner.margin_mode != MarginMode::Isolated
    {
        return Err(Error::Identity);
    }
    provision_with_mode(url, expected, owner, SchemaMode::OwnedOmsReader, true).await
}

async fn provision_with_mode(
    url: &str,
    expected: &ConnectedDatabaseIdentity,
    owner: &FuturesDemoOwner,
    mode: SchemaMode,
    v7: bool,
) -> Result<(), Error> {
    tokio::time::timeout(TIMEOUT,async {
        let mut conn=connected(url,expected,owner).await?;
        let mut tx=conn.begin().await.map_err(|_|Error::Storage)?;
        try_lock(&mut tx,true).await?;
        if !relations(&mut tx).await?.is_empty(){return Err(Error::Schema);}
        sqlx::query(DDL).execute(&mut *tx).await.map_err(|_|Error::Storage)?;
        sqlx::query("INSERT INTO futures_demo_owner(singleton,credential_sha256,owner_sha256,epoch,phase,session_id)
                    VALUES(TRUE,$1,$2,0,'idle',NULL)")
            .bind(&owner.credential_sha256).bind(owner.digest()).execute(&mut *tx).await.map_err(|_|Error::Storage)?;
        if mode!=SchemaMode::OwnerOnly {
            apply_schema_migrations_on(&mut tx).await.map_err(|_|Error::Schema)?;
            sqlx::query(baseline::BASELINE_DDL).execute(&mut *tx).await.map_err(|_|Error::Storage)?;
            if v7 { sqlx::query(v7_funding::DDL).execute(&mut *tx).await.map_err(|_|Error::Storage)?; }
        }
        verify_relations(&mut tx,mode).await?;
        tx.commit().await.map_err(|_|Error::Storage)
    }).await.map_err(|_|Error::Storage)?
}

/// Validate the same idle-owner admission used by a new lease. The caller
/// holds the canonical cooperating lock. This function performs no writes.
async fn validate_idle_claim(
    conn: &mut PgConnection,
    owner: &FuturesDemoOwner,
    mode: SchemaMode,
    require_baseline: bool,
) -> Result<OwnerRow, Error> {
    verify_schema_mode(conn, mode).await?;
    if require_baseline && !baseline::present(conn).await? {
        return Err(Error::Schema);
    }
    verify_runtime_role(conn).await?;
    if mode != SchemaMode::OwnerOnly {
        verify_oms_role(conn, mode).await?;
        verify_oms_scope(conn, owner, true).await?;
    }
    let row = owner_row(conn, owner).await?;
    if row.phase != "idle" || row.epoch.checked_add(1).is_none() {
        return Err(Error::Recovery);
    }
    if mode != SchemaMode::OwnerOnly && baseline::read(conn, owner, &row).await?.is_some() {
        return Err(Error::Recovery);
    }
    Ok(row)
}

/// A point-in-time, cooperating-lock-protected inspection of a provisioned
/// runtime writer. It does not reserve the owner, increment the epoch,
/// validate exchange credentials or establish that the venue is flat.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FuturesDemoRuntimePreflight {
    pub observed_idle_epoch: i64,
}

/// Check the exact runtime claim prerequisites without acquiring a durable
/// lease. Use a read-only transaction and release the session lock before
/// returning. A later claim must independently validate everything again.
pub async fn preflight_futures_demo_runtime(
    url: &str,
    expected: &ConnectedDatabaseIdentity,
    owner: &FuturesDemoOwner,
) -> Result<FuturesDemoRuntimePreflight, Error> {
    tokio::time::timeout(TIMEOUT, async {
        let mut conn = connected(url, expected, owner).await?;
        try_lock(&mut conn, false).await?;
        let mut tx = conn.begin().await.map_err(|_| Error::Storage)?;
        sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
            .execute(&mut *tx)
            .await
            .map_err(|_| Error::Storage)?;
        verify_database(&mut tx, expected, owner).await?;
        verify_lock(&mut tx).await?;
        let row = validate_idle_claim(&mut tx, owner, SchemaMode::OwnedOmsWriter, true).await?;
        verify_lock(&mut tx).await?;
        tx.rollback().await.map_err(|_| Error::Storage)?;
        // Closing releases the cooperating session lock. Do not report
        // successful inspection if the close itself fails.
        conn.close().await.map_err(|_| Error::Storage)?;
        Ok(FuturesDemoRuntimePreflight {
            observed_idle_epoch: row.epoch,
        })
    })
    .await
    .map_err(|_| Error::Storage)?
}

/// Non-cloneable, single dedicated connection. Never returns to a pool.
/// Dropping after a crash leaves the durable marker intact.
pub struct FuturesDemoOwnershipLease {
    conn: PgConnection,
    expected: ConnectedDatabaseIdentity,
    owner: FuturesDemoOwner,
    session_id: Uuid,
    epoch: i64,
    phase: FuturesDemoOwnershipPhase,
    schema_mode: SchemaMode,
    startup_baseline: Option<baseline::StartupBaseline>,
    poisoned: bool,
}

impl FuturesDemoOwnershipLease {
    /// Claims a new read-only observation session before any exchange
    /// reads. An existing non-idle marker requires explicit future
    /// recovery; flat REST inventory alone cannot clear it.
    pub async fn claim(
        url: &str,
        expected: &ConnectedDatabaseIdentity,
        owner: &FuturesDemoOwner,
    ) -> Result<Self, Error> {
        Self::claim_mode(url, expected, owner, SchemaMode::OwnerOnly, false).await
    }

    /// Claim the independently provisioned owner + OMS reader schema.
    /// All history must be empty for a new idle claim.
    pub async fn claim_with_oms(
        url: &str,
        expected: &ConnectedDatabaseIdentity,
        owner: &FuturesDemoOwner,
    ) -> Result<Self, Error> {
        Self::claim_mode(url, expected, owner, SchemaMode::OwnedOmsReader, false).await
    }

    /// Explicit writer claim. Requires the same fresh combined schema
    /// with narrowly scoped execution grants, not the reader role.
    pub async fn claim_with_oms_writer(
        url: &str,
        expected: &ConnectedDatabaseIdentity,
        owner: &FuturesDemoOwner,
    ) -> Result<Self, Error> {
        Self::claim_mode(url, expected, owner, SchemaMode::OwnedOmsWriter, false).await
    }

    /// Required by a new dispatch launcher. Refuse legacy schemas
    /// before changing the owner marker, rather than claim and abandon.
    pub async fn claim_with_oms_baseline_writer(
        url: &str,
        expected: &ConnectedDatabaseIdentity,
        owner: &FuturesDemoOwner,
    ) -> Result<Self, Error> {
        Self::claim_mode(url, expected, owner, SchemaMode::OwnedOmsWriter, true).await
    }

    async fn claim_mode(
        url: &str,
        expected: &ConnectedDatabaseIdentity,
        owner: &FuturesDemoOwner,
        mode: SchemaMode,
        require_baseline: bool,
    ) -> Result<Self, Error> {
        tokio::time::timeout(TIMEOUT,async {
            let mut conn=connected(url,expected,owner).await?;
            try_lock(&mut conn,false).await?;
            let row=validate_idle_claim(&mut conn,owner,mode,require_baseline).await?;
            let epoch=row.epoch.checked_add(1).ok_or(Error::Recovery)?;
            let session_id=Uuid::new_v4();
            let updated=sqlx::query(
                "UPDATE futures_demo_owner SET epoch=$1,phase='observing',session_id=$2
                 WHERE singleton AND owner_sha256=$3 AND epoch=$4 AND phase='idle' AND session_id IS NULL")
                .bind(epoch).bind(session_id).bind(owner.digest()).bind(row.epoch)
                .execute(&mut conn).await.map_err(|_|Error::Storage)?;
            if updated.rows_affected()!=1 {return Err(Error::Lease);}
            Ok(Self{conn,expected:expected.clone(),owner:owner.clone(),session_id,epoch,
                phase:FuturesDemoOwnershipPhase::Observing,schema_mode:mode,startup_baseline:None,poisoned:false})
        }).await.map_err(|_|Error::Storage)?
    }

    pub fn owner(&self) -> &FuturesDemoOwner {
        &self.owner
    }
    pub fn epoch(&self) -> i64 {
        self.epoch
    }
    pub fn session_id(&self) -> Uuid {
        self.session_id
    }
    pub fn phase(&self) -> FuturesDemoOwnershipPhase {
        self.phase
    }

    async fn verify_inner(&mut self) -> Result<(), Error> {
        verify_database(&mut self.conn, &self.expected, &self.owner).await?;
        verify_lock(&mut self.conn).await?;
        verify_schema_mode(&mut self.conn, self.schema_mode).await?;
        verify_runtime_role(&mut self.conn).await?;
        if self.schema_mode != SchemaMode::OwnerOnly {
            verify_oms_role(&mut self.conn, self.schema_mode).await?;
            verify_oms_scope(
                &mut self.conn,
                &self.owner,
                self.phase == FuturesDemoOwnershipPhase::Observing,
            )
            .await?;
            if self.schema_mode == SchemaMode::OwnedOmsWriter {
                let missing: bool = sqlx::query_scalar(
                    "SELECT EXISTS(SELECT 1 FROM fills WHERE futures_realized_pnl_usdt IS NULL)",
                )
                .fetch_one(&mut self.conn)
                .await
                .map_err(|_| Error::Recovery)?;
                if missing {
                    return Err(Error::Recovery);
                }
            }
        }
        let row = owner_row(&mut self.conn, &self.owner).await?;
        if self.schema_mode != SchemaMode::OwnerOnly
            && baseline::read(&mut self.conn, &self.owner, &row).await? != self.startup_baseline
        {
            return Err(Error::Recovery);
        }
        if row.epoch != self.epoch
            || row.session_id != Some(self.session_id)
            || row.phase != self.phase.wire()
        {
            return Err(Error::Lease);
        }
        Ok(())
    }

    /// A cancellation or error permanently invalidates this handle. No
    /// implicit reconnect or lease reacquisition is permitted.
    pub async fn verify(&mut self) -> Result<(), Error> {
        if self.poisoned {
            return Err(Error::Lease);
        }
        self.poisoned = true;
        let result = tokio::time::timeout(TIMEOUT, self.verify_inner())
            .await
            .map_err(|_| Error::Lease)?;
        if result.is_ok() {
            self.poisoned = false;
        }
        result
    }

    /// Read the exact durable OMS order prefix on the locked connection.
    /// A missing row is not exchange absence. Only the combined product
    /// schema and an armed boundary may supply this evidence.
    /// Cancellation/ambiguity poisons the lease before another operation.
    pub async fn read_oms_order_evidence(
        &mut self,
        id: OrderId,
    ) -> Result<Option<FuturesDemoOrderEvidence>, Error> {
        if self.poisoned
            || self.schema_mode == SchemaMode::OwnerOnly
            || self.phase != FuturesDemoOwnershipPhase::ExecutionUnresolved
            || id.0.is_nil()
        {
            return Err(Error::Transition);
        }
        self.poisoned = true;
        let result = tokio::time::timeout(TIMEOUT, async {
            self.verify_inner().await?;
            let evidence = read_order_evidence_on(
                &mut self.conn,
                id,
                &self.owner.symbol,
                self.owner.leverage,
                self.owner.margin_mode,
            )
            .await
            .map_err(|_| Error::Recovery)?;
            self.verify_inner().await?;
            Ok(evidence)
        })
        .await
        .map_err(|_| Error::Lease)?;
        if result.is_ok() {
            self.poisoned = false;
        }
        result
    }

    /// Durable irreversible marker BEFORE any potentially mutating
    /// exchange request. This is necessary but NOT execution permission.
    /// Until the full reconciliation contract exists no armed session
    /// can be cleared by this API, even if an exchange reports flat.
    pub async fn mark_execution_unresolved(&mut self) -> Result<(), Error> {
        if self.phase != FuturesDemoOwnershipPhase::Observing {
            return Err(Error::Transition);
        }
        self.verify().await?;
        self.poisoned = true;
        let updated=tokio::time::timeout(TIMEOUT,sqlx::query(
            "UPDATE futures_demo_owner SET phase='execution_unresolved'
             WHERE singleton AND owner_sha256=$1 AND epoch=$2 AND session_id=$3 AND phase='observing'")
            .bind(self.owner.digest()).bind(self.epoch).bind(self.session_id).execute(&mut self.conn))
            .await.map_err(|_|Error::Lease)?.map_err(|_|Error::Storage)?;
        if updated.rows_affected() != 1 {
            return Err(Error::Lease);
        }
        self.phase = FuturesDemoOwnershipPhase::ExecutionUnresolved;
        self.poisoned = false;
        Ok(())
    }

    /// Only a never-armed read-only session can explicitly release its
    /// durable claim. A dropped/poisoned handle cannot erase evidence.
    pub async fn finish_read_only(mut self) -> Result<(), Error> {
        if self.phase != FuturesDemoOwnershipPhase::Observing {
            return Err(Error::Transition);
        }
        self.verify().await?;
        self.poisoned = true;
        let updated=tokio::time::timeout(TIMEOUT,sqlx::query(
            "UPDATE futures_demo_owner SET phase='idle',session_id=NULL
             WHERE singleton AND owner_sha256=$1 AND epoch=$2 AND session_id=$3 AND phase='observing'")
            .bind(self.owner.digest()).bind(self.epoch).bind(self.session_id).execute(&mut self.conn))
            .await.map_err(|_|Error::Lease)?.map_err(|_|Error::Storage)?;
        if updated.rows_affected() != 1 {
            return Err(Error::Lease);
        }
        // Explicit close relinquishes the session advisory lock. The
        // idle update is already durable and there was no external mutation.
        tokio::time::timeout(TIMEOUT, self.conn.close())
            .await
            .map_err(|_| Error::Storage)?
            .map_err(|_| Error::Storage)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::OrderStore;

    fn owner() -> FuturesDemoOwner {
        FuturesDemoOwner::new(
            &format!("{:x}", Sha256::digest(Uuid::new_v4().as_bytes())),
            &"a".repeat(64),
            "BTCUSDT",
            2,
            MarginMode::Isolated,
            Decimal::from(100),
        )
        .unwrap()
    }

    #[test]
    fn canonical_schema_and_configuration_binding() {
        let a = owner();
        let mut b = a.clone();
        b.configuration_sha256 = "b".repeat(64);
        assert_eq!(a.schema_name(), b.schema_name());
        assert_ne!(a.digest(), b.digest());
        b = a.clone();
        b.symbol = "ETHUSDT".into();
        assert_ne!(a.digest(), b.digest());
        b = a.clone();
        b.leverage = 3;
        assert_ne!(a.digest(), b.digest());
        b = a.clone();
        b.margin_mode = MarginMode::Cross;
        assert_ne!(a.digest(), b.digest());
        b = a.clone();
        b.minimum_available_usdt = Decimal::from(101);
        assert_ne!(a.digest(), b.digest());
        assert_eq!(a.schema_name().len(), 60);
    }

    #[test]
    fn rejects_malformed_identity_and_unsupported_policy() {
        for (key, config, symbol, leverage) in [
            ("a".repeat(63), "b".repeat(64), "BTCUSDT", 2),
            ("A".repeat(64), "b".repeat(64), "BTCUSDT", 2),
            ("a".repeat(64), "b".repeat(64), "BTCUSD", 2),
            ("a".repeat(64), "b".repeat(64), "BTC?USDT", 2),
            ("a".repeat(64), "b".repeat(64), "USDT", 2),
            ("a".repeat(64), "b".repeat(64), "BTCUSDT", 0),
            ("a".repeat(64), "b".repeat(64), "BTCUSDT", 6),
            ("a".repeat(64), "b".repeat(63), "BTCUSDT", 2),
        ] {
            assert_eq!(
                FuturesDemoOwner::new(
                    &key,
                    &config,
                    symbol,
                    leverage,
                    MarginMode::Cross,
                    Decimal::from(100)
                ),
                Err(Error::Identity)
            );
        }
    }

    struct Fixture {
        admin: PgConnection,
        admin_url: String,
        schema: String,
        role: String,
        migration_url: String,
        runtime_url: String,
        migration_identity: ConnectedDatabaseIdentity,
        runtime_identity: ConnectedDatabaseIdentity,
        owner: FuturesDemoOwner,
    }

    impl Fixture {
        async fn new() -> Self {
            // CI uses this same isolated PostgreSQL endpoint for OMS tests.
            let url = std::env::var("APEXES_POST_TRADE_TEST_POSTGRES_URL")
                .unwrap_or_else(|_| "postgres://apexes:apexes@localhost:5432/apexes".into());
            let mut admin = PgConnection::connect(&url).await.unwrap();
            let owner = owner();
            let schema = owner.schema_name();
            let role = format!("future_{}", Uuid::new_v4().simple());
            let password = Uuid::new_v4().simple().to_string();
            let (_, host) = url.rsplit_once('@').expect("test URL requires userinfo");
            let sep = if url.contains('?') { '&' } else { '?' };
            let migration_url = format!("{url}{sep}options=-csearch_path%3D{schema}");
            let runtime_url =
                format!("postgres://{role}:{password}@{host}{sep}options=-csearch_path%3D{schema}");
            for command in [
                format!("CREATE SCHEMA {schema}"),
                format!("CREATE ROLE {role} LOGIN PASSWORD '{password}'"),
                format!("GRANT USAGE ON SCHEMA {schema} TO {role}"),
            ] {
                sqlx::query(sqlx::AssertSqlSafe(command))
                    .execute(&mut admin)
                    .await
                    .unwrap();
            }
            let migration_identity = OrderStore::inspect_connected_database(&migration_url)
                .await
                .unwrap();
            let runtime_identity = OrderStore::inspect_connected_database(&runtime_url)
                .await
                .unwrap();
            Self {
                admin,
                admin_url: url,
                schema,
                role,
                migration_url,
                runtime_url,
                migration_identity,
                runtime_identity,
                owner,
            }
        }

        async fn provision(&mut self) {
            provision_futures_demo_owner(
                &self.migration_url,
                &self.migration_identity,
                &self.owner,
            )
            .await
            .unwrap();
            self.exec(format!(
                "GRANT SELECT, UPDATE(epoch,phase,session_id) ON {}.{TABLE} TO {}",
                self.schema, self.role
            ))
            .await;
        }

        async fn provision_oms(&mut self) {
            provision_futures_demo_owner_with_oms(
                &self.migration_url,
                &self.migration_identity,
                &self.owner,
            )
            .await
            .unwrap();
            self.exec(format!(
                "GRANT SELECT ON ALL TABLES IN SCHEMA {} TO {}",
                self.schema, self.role
            ))
            .await;
            self.exec(format!(
                "GRANT UPDATE(epoch,phase,session_id) ON {}.{TABLE} TO {}",
                self.schema, self.role
            ))
            .await;
        }

        async fn grant_writer(&mut self) {
            use execution::{FILL_INSERT, ORDER_INSERT, ORDER_UPDATE};
            for (table, privilege, columns) in [
                ("orders", "INSERT", ORDER_INSERT),
                ("orders", "UPDATE", ORDER_UPDATE),
                ("fills", "INSERT", FILL_INSERT),
            ] {
                self.exec(format!(
                    "GRANT {privilege}({}) ON {}.{table} TO {}",
                    columns.join(","),
                    self.schema,
                    self.role
                ))
                .await;
            }
            self.exec(format!("GRANT USAGE ON SEQUENCE {}.oms_terminal_delivery_seq,{}.fills_delivery_seq_seq TO {}",self.schema,self.schema,self.role)).await;
            self.exec(format!(
                "GRANT INSERT({}) ON {}.{} TO {}",
                baseline::INSERT_COLUMNS,
                self.schema,
                baseline::BASELINE_TABLE,
                self.role
            ))
            .await;
        }

        async fn claim_writer(&self) -> Result<FuturesDemoOwnershipLease, Error> {
            FuturesDemoOwnershipLease::claim_with_oms_writer(
                &self.runtime_url,
                &self.runtime_identity,
                &self.owner,
            )
            .await
        }

        async fn claim_oms(&self) -> Result<FuturesDemoOwnershipLease, Error> {
            FuturesDemoOwnershipLease::claim_with_oms(
                &self.runtime_url,
                &self.runtime_identity,
                &self.owner,
            )
            .await
        }

        async fn seed_order(&mut self, id: OrderId, asset_class: &str) {
            // Test-only migration-principal fixture. The combined runtime
            // role intentionally cannot insert these rows.
            sqlx::query(sqlx::AssertSqlSafe(format!(
                "INSERT INTO {}.orders(id,exchange_order_id,symbol,venue,asset_class,side,order_type,quantity,
                 leverage,margin_mode,filled_quantity,status,created_at,updated_at,submission_state,reduce_only)
                 VALUES($1,'42','BTCUSDT','Binance',$2,'Buy','Market',1,2,'Isolated',0,'New',NOW(),NOW(),'Accepted',FALSE)",self.schema
            ))).bind(id.0).bind(asset_class).execute(&mut self.admin).await.unwrap();
        }

        async fn exec(&mut self, command: String) {
            sqlx::query(sqlx::AssertSqlSafe(command))
                .execute(&mut self.admin)
                .await
                .unwrap();
        }

        async fn claim(&self) -> Result<FuturesDemoOwnershipLease, Error> {
            FuturesDemoOwnershipLease::claim(&self.runtime_url, &self.runtime_identity, &self.owner)
                .await
        }

        async fn row(&mut self) -> OwnerRow {
            sqlx::query_as(sqlx::AssertSqlSafe(format!(
                "SELECT credential_sha256,owner_sha256,epoch,phase,session_id FROM {}.{TABLE}",
                self.schema
            )))
            .fetch_one(&mut self.admin)
            .await
            .unwrap()
        }

        async fn cleanup(mut self) {
            self.exec(format!("DROP SCHEMA {} CASCADE", self.schema))
                .await;
            self.exec(format!("DROP ROLE {}", self.role)).await;
            self.admin.close().await.unwrap();
        }
    }

    async fn preflight(f: &Fixture) -> Result<FuturesDemoRuntimePreflight, Error> {
        preflight_futures_demo_runtime(&f.runtime_url, &f.runtime_identity, &f.owner).await
    }

    #[tokio::test]
    #[ignore = "requires isolated PostgreSQL with role creation"]
    async fn runtime_preflight_does_not_claim_or_advance_epoch_and_releases_lock() {
        let mut f = Fixture::new().await;
        f.provision_oms().await;
        f.grant_writer().await;
        let original = f.row().await;
        assert_eq!(original.epoch, 0);
        for _ in 0..2 {
            assert_eq!(
                preflight(&f).await,
                Ok(FuturesDemoRuntimePreflight {
                    observed_idle_epoch: 0
                })
            );
            assert_eq!(f.row().await, original);
        }
        let lease = FuturesDemoOwnershipLease::claim_with_oms_baseline_writer(
            &f.runtime_url,
            &f.runtime_identity,
            &f.owner,
        )
        .await
        .unwrap();
        assert_eq!(lease.epoch(), 1);
        let observing = f.row().await;
        assert_eq!(preflight(&f).await, Err(Error::Busy));
        assert_eq!(f.row().await, observing);
        lease.finish_read_only().await.unwrap();
        let idle = f.row().await;
        assert_eq!(idle.epoch, 1);
        assert_eq!(idle.phase, "idle");
        assert_eq!(
            preflight(&f).await,
            Ok(FuturesDemoRuntimePreflight {
                observed_idle_epoch: 1
            })
        );
        assert_eq!(f.row().await, idle);
        f.cleanup().await;
    }

    #[tokio::test]
    #[ignore = "requires isolated PostgreSQL with role creation"]
    async fn runtime_preflight_refuses_unprovisioned_wrong_role_and_wrong_owner() {
        let mut f = Fixture::new().await;
        assert_eq!(preflight(&f).await, Err(Error::Schema));
        f.provision_oms().await;
        let original = f.row().await;
        assert_eq!(preflight(&f).await, Err(Error::Role));
        f.grant_writer().await;
        let other = ConnectedDatabaseIdentity::from_sha256("f".repeat(64)).unwrap();
        assert_eq!(
            preflight_futures_demo_runtime(&f.runtime_url, &other, &f.owner).await,
            Err(Error::Database)
        );
        assert_eq!(
            preflight_futures_demo_runtime(&f.migration_url, &f.migration_identity, &f.owner).await,
            Err(Error::Role)
        );
        let mut changed = f.owner.clone();
        changed.configuration_sha256 = "e".repeat(64);
        assert_eq!(
            preflight_futures_demo_runtime(&f.runtime_url, &f.runtime_identity, &changed).await,
            Err(Error::Owner)
        );
        assert_eq!(f.row().await, original);
        assert!(preflight(&f).await.is_ok());
        f.cleanup().await;
    }

    #[tokio::test]
    #[ignore = "requires isolated PostgreSQL with role creation"]
    async fn runtime_preflight_refuses_grant_drift_and_incomplete_baseline_schema() {
        let mut f = Fixture::new().await;
        f.provision_oms().await;
        f.grant_writer().await;
        let original = f.row().await;
        f.exec(format!(
            "GRANT UPDATE(wallet_usdt) ON {}.{} TO {}",
            f.schema,
            baseline::BASELINE_TABLE,
            f.role
        ))
        .await;
        assert_eq!(preflight(&f).await, Err(Error::Role));
        f.exec(format!(
            "REVOKE UPDATE(wallet_usdt) ON {}.{} FROM {}",
            f.schema,
            baseline::BASELINE_TABLE,
            f.role
        ))
        .await;
        assert!(preflight(&f).await.is_ok());
        f.exec(format!(
            "DROP TABLE {}.{}",
            f.schema,
            baseline::BASELINE_TABLE
        ))
        .await;
        assert_eq!(preflight(&f).await, Err(Error::Schema));
        assert_eq!(f.row().await, original);
        f.cleanup().await;
    }

    #[tokio::test]
    #[ignore = "requires isolated PostgreSQL with role creation"]
    async fn runtime_preflight_preserves_unresolved_owner_and_baseline() {
        let mut f = Fixture::new().await;
        f.provision_oms().await;
        f.grant_writer().await;
        let mut lease = f.claim_writer().await.unwrap();
        lease
            .arm_with_startup_baseline(
                Decimal::from(200),
                Decimal::from(200),
                chrono::Utc::now().timestamp_millis(),
            )
            .await
            .unwrap();
        drop(lease);
        let before =
            recovery::inspect_futures_demo_recovery(&f.runtime_url, &f.runtime_identity, &f.owner)
                .await
                .unwrap();
        assert_eq!(before.phase, recovery::RecoveryPhase::ExecutionUnresolved);
        assert!(before.startup_baseline.is_some());
        let original = f.row().await;
        assert_eq!(preflight(&f).await, Err(Error::Recovery));
        assert_eq!(f.row().await, original);
        let after =
            recovery::inspect_futures_demo_recovery(&f.runtime_url, &f.runtime_identity, &f.owner)
                .await
                .unwrap();
        assert_eq!(before, after);
        f.cleanup().await;
    }

    #[tokio::test]
    #[ignore = "requires isolated PostgreSQL with role creation"]
    async fn runtime_preflight_refuses_stale_observing_marker_and_exhausted_idle_epoch() {
        let mut f = Fixture::new().await;
        f.provision_oms().await;
        f.grant_writer().await;
        let lease = f.claim_writer().await.unwrap();
        drop(lease);
        let observing = f.row().await;
        assert_eq!(observing.phase, "observing");
        assert_eq!(preflight(&f).await, Err(Error::Recovery));
        assert_eq!(f.row().await, observing);
        // Fixture-only administrator mutation; never an operator recovery path.
        f.exec(format!(
            "UPDATE {}.{TABLE} SET phase='idle',session_id=NULL,epoch={}",
            f.schema,
            i64::MAX
        ))
        .await;
        let exhausted = f.row().await;
        assert_eq!(preflight(&f).await, Err(Error::Recovery));
        assert_eq!(f.row().await, exhausted);
        assert!(matches!(f.claim_writer().await, Err(Error::Recovery)));
        f.cleanup().await;
    }

    #[tokio::test]
    #[ignore = "requires isolated PostgreSQL with role creation"]
    async fn runtime_preflight_refuses_nonempty_history_and_schema_drift() {
        let mut f = Fixture::new().await;
        f.provision_oms().await;
        f.grant_writer().await;
        let before = f.row().await;
        f.exec(format!(
            "CREATE TABLE {}.unexpected_relation (id bigint)",
            f.schema
        ))
        .await;
        assert_eq!(preflight(&f).await, Err(Error::Schema));
        f.exec(format!("DROP TABLE {}.unexpected_relation", f.schema))
            .await;
        f.seed_order(OrderId(Uuid::new_v4()), "Perpetual").await;
        assert_eq!(preflight(&f).await, Err(Error::Recovery));
        assert_eq!(f.row().await, before);
        let count: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT count(*) FROM {}.orders",
            f.schema
        )))
        .fetch_one(&mut f.admin)
        .await
        .unwrap();
        assert_eq!(count, 1);
        f.cleanup().await;
    }

    #[tokio::test]
    #[ignore = "requires isolated PostgreSQL with role creation"]
    async fn runtime_preflight_refuses_missing_and_excess_sequence_permissions() {
        let mut f = Fixture::new().await;
        f.provision_oms().await;
        f.grant_writer().await;
        let original = f.row().await;
        let schema = f.schema.clone();
        let role = f.role.clone();
        f.exec(format!(
            "REVOKE USAGE ON SEQUENCE {schema}.oms_terminal_delivery_seq FROM {role}"
        ))
        .await;
        assert_eq!(preflight(&f).await, Err(Error::Role));
        f.exec(format!(
            "GRANT USAGE ON SEQUENCE {schema}.oms_terminal_delivery_seq TO {role}"
        ))
        .await;
        assert!(preflight(&f).await.is_ok());
        f.exec(format!(
            "GRANT SELECT ON SEQUENCE {schema}.oms_terminal_delivery_seq TO {role}"
        ))
        .await;
        assert_eq!(preflight(&f).await, Err(Error::Role));
        f.exec(format!(
            "REVOKE SELECT ON SEQUENCE {schema}.oms_terminal_delivery_seq FROM {role}"
        ))
        .await;
        assert!(preflight(&f).await.is_ok());
        assert_eq!(f.row().await, original);
        f.cleanup().await;
    }

    #[tokio::test]
    #[ignore = "requires isolated PostgreSQL with role creation"]
    async fn runtime_preflight_refuses_migration_ledger_drift_without_repairing() {
        let mut f = Fixture::new().await;
        f.provision_oms().await;
        f.grant_writer().await;
        let original = f.row().await;
        assert!(preflight(&f).await.is_ok());
        let schema = f.schema.clone();
        // The isolated fixture administrator simulates corrupted migration
        // evidence. A preflight must neither adopt nor repair that schema.
        f.exec(format!(
            "UPDATE {schema}.oms_schema_migrations SET checksum=decode(repeat('00',32),'hex')"
        ))
        .await;
        assert_eq!(preflight(&f).await, Err(Error::Schema));
        assert!(matches!(f.claim_writer().await, Err(Error::Schema)));
        let changed: bool = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT bool_and(checksum=decode(repeat('00',32),'hex')) FROM {schema}.oms_schema_migrations"
        )))
        .fetch_one(&mut f.admin)
        .await
        .unwrap();
        assert!(changed);
        assert_eq!(f.row().await, original);
        f.cleanup().await;
    }

    fn pending_order(
        side: apexes_core::Side,
        reduce_only: bool,
        quantity: i64,
    ) -> apexes_core::Order {
        use apexes_core::{AssetClass, Order, OrderStatus, OrderType, Venue};
        use chrono::{TimeZone, Utc};
        let time = Utc
            .timestamp_millis_opt(1_800_000_000_000)
            .single()
            .unwrap();
        Order {
            id: OrderId(Uuid::new_v4()),
            exchange_order_id: None,
            symbol: "BTCUSDT".into(),
            asset_class: AssetClass::Perpetual,
            venue: Venue::Binance,
            side,
            order_type: OrderType::Market,
            quantity: Decimal::from(quantity),
            price: None,
            stop_price: None,
            leverage: Some(Decimal::from(2)),
            margin_mode: Some(MarginMode::Isolated),
            reduce_only,
            filled_quantity: Decimal::ZERO,
            status: OrderStatus::New,
            created_at: time,
            updated_at: time,
        }
    }

    fn execution_batch(
        order: &apexes_core::Order,
        exchange_id: i64,
        status: apexes_core::OrderStatus,
        total: i64,
        trades: &[(i64, i64, i64)],
    ) -> execution::FuturesDemoExecution {
        execution::FuturesDemoExecution {
            order_id: order.id,
            exchange_id,
            status,
            executed_quantity: Decimal::from(total),
            update_time_ms: order.created_at.timestamp_millis() + 1000,
            new_trades: trades
                .iter()
                .map(|&(id, qty, pnl)| execution::FuturesDemoTrade {
                    trade_id: id,
                    quantity: Decimal::from(qty),
                    price: Decimal::from(100),
                    fee_usdt: Decimal::new(1, 2),
                    realized_pnl_usdt: Decimal::from(pnl),
                    time_ms: order.created_at.timestamp_millis() + id,
                })
                .collect(),
        }
    }

    /// Exercise the actual operator grant script and owned journal on a
    /// disposable PostgreSQL server; no exchange or user data involved.
    #[tokio::test]
    #[ignore = "requires isolated PostgreSQL with role creation and psql"]
    async fn v7_funding_restart_postgres() {
        use apexes_core::{OrderStatus, Side};
        use recovery::{RecoveryAuditLock, V7ResumeProof};
        use v7_funding::{FundingRecord, project_funding};
        let mut f = Fixture::new().await;
        provision_futures_demo_v7_owner(&f.migration_url, &f.migration_identity, &f.owner)
            .await
            .unwrap();
        let (db,oid,migration):(String,i64,String)=sqlx::query_as(
            "SELECT current_database()::text,oid::bigint,current_user::text FROM pg_database WHERE datname=current_database()")
            .fetch_one(&mut f.admin).await.unwrap();
        let script = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../scripts/grant_futures_demo_runtime.sql");
        let output = std::process::Command::new("psql")
            .arg("-X")
            .arg(&f.admin_url)
            .args([
                "-v",
                "ON_ERROR_STOP=1",
                "-v",
                &format!("database_name={db}"),
                "-v",
                &format!("database_oid={oid}"),
                "-v",
                &format!("schema_name={}", f.schema),
                "-v",
                &format!("migration_role={migration}"),
                "-v",
                &format!("runtime_role={}", f.role),
                "-v",
                &format!("credential_sha256={}", f.owner.credential_sha256),
                "-v",
                &format!("owner_sha256={}", f.owner.digest()),
                "-v",
                "v7_funding_journal=true",
            ])
            .arg("-f")
            .arg(script)
            .output()
            .expect("psql installed");
        assert!(
            output.status.success(),
            "operator grant script refused: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        let mut lease = f.claim_writer().await.unwrap();
        let boundary = (chrono::Utc::now().timestamp_millis() / 28_800_000 - 1) * 28_800_000;
        lease
            .arm_with_startup_baseline(Decimal::from(200), Decimal::from(200), boundary - 20_000)
            .await
            .unwrap();
        let epoch = lease.epoch();
        let session = lease.session_id();
        let mut open = pending_order(Side::Buy, false, 1);
        open.created_at = chrono::DateTime::from_timestamp_millis(boundary - 10_000).unwrap();
        open.updated_at = open.created_at;
        lease.prepare_oms_order(&open).await.unwrap();
        let initial = lease
            .read_oms_order_evidence(open.id)
            .await
            .unwrap()
            .unwrap();
        lease
            .commit_oms_execution(
                &initial,
                &execution_batch(&open, 41, OrderStatus::Filled, 1, &[(1, 1, 0)]),
            )
            .await
            .unwrap();
        let before = lease.v7_settlement_evidence().await.unwrap();
        let payment = FundingRecord {
            sequence: 1,
            owner_sha256: f.owner.digest(),
            epoch,
            session_id: session,
            transaction_id: 71,
            settlement_ms: boundary,
            observed_at_ms: boundary + 5000,
            fill_count: 1,
            signed_position: Decimal::ONE,
            amount_usdt: Decimal::new(-3, 2),
            wallet_before_usdt: Decimal::new(19999, 2),
            wallet_after_usdt: Decimal::new(19996, 2),
        };
        let next = lease
            .commit_v7_funding(&before, payment.clone())
            .await
            .unwrap();
        assert_eq!(next.wallet_usdt, Decimal::new(19996, 2));
        let funded = lease.v7_settlement_evidence().await.unwrap();
        let funded_marker = f.row().await;
        drop(lease);
        let guard = RecoveryAuditLock::acquire(&f.runtime_url, &f.runtime_identity, &f.owner)
            .await
            .unwrap();
        let open_proof = V7ResumeProof {
            owner_sha256: f.owner.digest(),
            epoch,
            session_id: session,
            order_count: 1,
            fill_count: 1,
            funding_count: 1,
            wallet_usdt: next.wallet_usdt,
            available_usdt: Decimal::from(150),
            signed_position: Decimal::ONE,
            isolated_wallet_usdt: Decimal::from(49),
            observed_at_ms: chrono::Utc::now().timestamp_millis(),
            dedicated_account_confirmed: true,
        };
        let wrong = V7ResumeProof {
            signed_position: -Decimal::ONE,
            ..open_proof.clone()
        };
        assert!(matches!(
            guard.resume_v7_reconciled(wrong).await,
            Err(Error::Recovery)
        ));
        let guard = RecoveryAuditLock::acquire(&f.runtime_url, &f.runtime_identity, &f.owner)
            .await
            .unwrap();
        let mut lease = guard.resume_v7_reconciled(open_proof).await.unwrap();
        assert_eq!(lease.v7_settlement_evidence().await.unwrap(), funded);
        assert_eq!(f.row().await, funded_marker);
        assert!(matches!(f.claim_writer().await, Err(Error::Busy)));
        let mut close = pending_order(Side::Sell, true, 1);
        close.created_at = chrono::DateTime::from_timestamp_millis(boundary + 10_000).unwrap();
        close.updated_at = close.created_at;
        lease.prepare_oms_order(&close).await.unwrap();
        let initial = lease
            .read_oms_order_evidence(close.id)
            .await
            .unwrap()
            .unwrap();
        lease
            .commit_oms_execution(
                &initial,
                &execution_batch(&close, 42, OrderStatus::Filled, 1, &[(2, 1, 1)]),
            )
            .await
            .unwrap();
        let closed = lease.v7_settlement_evidence().await.unwrap();
        let final_wallet = Decimal::new(20095, 2);
        assert_eq!(project_funding(&closed).unwrap().wallet_usdt, final_wallet);
        assert_eq!(closed.v7_funding, vec![payment]);
        let marker = f.row().await;
        drop(lease);
        assert!(matches!(f.claim_writer().await, Err(Error::Recovery)));
        let guard = RecoveryAuditLock::acquire(&f.runtime_url, &f.runtime_identity, &f.owner)
            .await
            .unwrap();
        let proof = V7ResumeProof {
            owner_sha256: f.owner.digest(),
            epoch,
            session_id: session,
            order_count: 2,
            fill_count: 2,
            funding_count: 1,
            wallet_usdt: final_wallet,
            available_usdt: final_wallet,
            signed_position: Decimal::ZERO,
            isolated_wallet_usdt: Decimal::ZERO,
            observed_at_ms: chrono::Utc::now().timestamp_millis(),
            dedicated_account_confirmed: true,
        };
        let mut bad = proof.clone();
        bad.wallet_usdt = Decimal::ONE;
        assert!(matches!(
            guard.resume_v7_reconciled(bad).await,
            Err(Error::Recovery)
        ));
        let guard = RecoveryAuditLock::acquire(&f.runtime_url, &f.runtime_identity, &f.owner)
            .await
            .unwrap();
        let mut resumed = guard.resume_v7_reconciled(proof).await.unwrap();
        assert_eq!(resumed.epoch(), epoch);
        assert_eq!(resumed.session_id(), session);
        assert_eq!(resumed.v7_settlement_evidence().await.unwrap(), closed);
        assert_eq!(f.row().await, marker);
        assert!(matches!(f.claim_writer().await, Err(Error::Busy)));
        drop(resumed);
        // Runtime must not be able to modify or erase an already committed payment.
        let mut runtime = PgConnection::connect(&f.runtime_url).await.unwrap();
        assert!(
            sqlx::query("UPDATE futures_demo_v7_funding SET amount_usdt=0")
                .execute(&mut runtime)
                .await
                .is_err()
        );
        assert!(
            sqlx::query("DELETE FROM futures_demo_v7_funding")
                .execute(&mut runtime)
                .await
                .is_err()
        );
        drop(runtime);
        let guard = RecoveryAuditLock::acquire(&f.runtime_url, &f.runtime_identity, &f.owner)
            .await
            .unwrap();
        assert_eq!(guard.evidence(), &closed);
        drop(guard);
        f.cleanup().await;
    }

    #[tokio::test]
    #[ignore = "requires isolated PostgreSQL with role creation"]
    async fn baseline_is_atomic_with_armed_marker_and_survives_disconnect() {
        use recovery::{RecoveryPhase, inspect_futures_demo_recovery};
        let mut f = Fixture::new().await;
        f.provision_oms().await;
        f.grant_writer().await;
        let mut lease = f.claim_writer().await.unwrap();
        assert!(lease.supports_startup_baseline().await.unwrap());
        let observed = chrono::Utc::now().timestamp_millis();
        let wallet = Decimal::new(20001, 2);
        let available = Decimal::from(200);
        lease
            .arm_with_startup_baseline(wallet, available, observed)
            .await
            .unwrap();
        assert_eq!(
            lease.phase(),
            FuturesDemoOwnershipPhase::ExecutionUnresolved
        );
        assert_eq!(
            lease
                .arm_with_startup_baseline(wallet, available, observed)
                .await,
            Err(Error::Transition)
        );
        lease.verify().await.unwrap();
        let epoch = lease.epoch();
        let session = lease.session_id();
        drop(lease);
        let evidence = inspect_futures_demo_recovery(&f.runtime_url, &f.runtime_identity, &f.owner)
            .await
            .unwrap();
        assert_eq!(evidence.phase, RecoveryPhase::ExecutionUnresolved);
        let b = evidence.startup_baseline.unwrap();
        assert_eq!(b.wallet_usdt, wallet);
        assert_eq!(b.available_usdt, available);
        assert_eq!(b.epoch, epoch);
        assert_eq!(b.session_id, session);
        assert_eq!(b.observed_at_ms, observed);
        assert_eq!(b.owner_sha256, f.owner.digest());
        assert!(matches!(f.claim_writer().await, Err(Error::Recovery)));
        f.cleanup().await;
    }

    #[tokio::test]
    #[ignore = "requires isolated PostgreSQL with role creation"]
    async fn invalid_baseline_does_not_arm_or_insert() {
        let mut f = Fixture::new().await;
        f.provision_oms().await;
        f.grant_writer().await;
        let mut lease = f.claim_writer().await.unwrap();
        let now = chrono::Utc::now().timestamp_millis();
        for (wallet, available, time) in [
            (200, 99, now),
            (200, 201, now),
            (0, 0, now),
            (200, 200, 0),
            (200, 200, now + 60_000),
        ] {
            assert_eq!(
                lease
                    .arm_with_startup_baseline(
                        Decimal::from(wallet),
                        Decimal::from(available),
                        time
                    )
                    .await,
                Err(Error::Transition)
            );
        }
        lease.finish_read_only().await.unwrap();
        let evidence =
            recovery::inspect_futures_demo_recovery(&f.runtime_url, &f.runtime_identity, &f.owner)
                .await
                .unwrap();
        assert_eq!(evidence.phase, recovery::RecoveryPhase::Idle);
        assert!(evidence.startup_baseline.is_none());
        f.cleanup().await;
    }

    #[tokio::test]
    #[ignore = "requires isolated PostgreSQL with role creation"]
    async fn baseline_update_grant_and_owner_mismatch_are_refused() {
        let mut f = Fixture::new().await;
        f.provision_oms().await;
        f.grant_writer().await;
        f.exec(format!(
            "GRANT UPDATE(wallet_usdt) ON {}.{} TO {}",
            f.schema,
            baseline::BASELINE_TABLE,
            f.role
        ))
        .await;
        assert!(matches!(f.claim_writer().await, Err(Error::Role)));
        f.exec(format!(
            "REVOKE UPDATE(wallet_usdt) ON {}.{} FROM {}",
            f.schema,
            baseline::BASELINE_TABLE,
            f.role
        ))
        .await;
        let mut lease = f.claim_writer().await.unwrap();
        lease
            .arm_with_startup_baseline(
                Decimal::from(200),
                Decimal::from(200),
                chrono::Utc::now().timestamp_millis(),
            )
            .await
            .unwrap();
        f.exec(format!(
            "UPDATE {}.{} SET wallet_usdt=201",
            f.schema,
            baseline::BASELINE_TABLE
        ))
        .await;
        assert_eq!(lease.verify().await, Err(Error::Recovery));
        drop(lease);
        f.exec(format!(
            "UPDATE {}.{} SET epoch=epoch+1",
            f.schema,
            baseline::BASELINE_TABLE
        ))
        .await;
        assert_eq!(
            recovery::inspect_futures_demo_recovery(&f.runtime_url, &f.runtime_identity, &f.owner)
                .await,
            Err(Error::Recovery)
        );
        f.cleanup().await;
    }

    #[tokio::test]
    #[ignore = "requires isolated PostgreSQL with role creation"]
    async fn legacy_combined_schema_can_be_audited_but_cannot_arm_with_baseline() {
        let mut f = Fixture::new().await;
        f.provision_oms().await;
        f.grant_writer().await;
        f.exec(format!(
            "DROP TABLE {}.{}",
            f.schema,
            baseline::BASELINE_TABLE
        ))
        .await;
        assert!(matches!(
            FuturesDemoOwnershipLease::claim_with_oms_baseline_writer(
                &f.runtime_url,
                &f.runtime_identity,
                &f.owner
            )
            .await,
            Err(Error::Schema)
        ));
        assert_eq!(f.row().await.phase, "idle");
        let mut lease = f.claim_writer().await.unwrap();
        assert!(!lease.supports_startup_baseline().await.unwrap());
        assert_eq!(
            lease
                .arm_with_startup_baseline(
                    Decimal::from(200),
                    Decimal::from(200),
                    chrono::Utc::now().timestamp_millis()
                )
                .await,
            Err(Error::Schema)
        );
        drop(lease);
        let evidence =
            recovery::inspect_futures_demo_recovery(&f.runtime_url, &f.runtime_identity, &f.owner)
                .await
                .unwrap();
        assert_eq!(evidence.phase, recovery::RecoveryPhase::Observing);
        assert!(evidence.startup_baseline.is_none());
        f.cleanup().await;
    }

    #[tokio::test]
    #[ignore = "requires isolated PostgreSQL with role creation"]
    async fn recovery_audit_lock_retains_exclusivity_and_detects_changed_marker() {
        use recovery::RecoveryAuditLock;
        let mut f = Fixture::new().await;
        f.provision_oms().await;
        f.grant_writer().await;
        let mut guard = RecoveryAuditLock::acquire(&f.runtime_url, &f.runtime_identity, &f.owner)
            .await
            .unwrap();
        assert!(matches!(f.claim_writer().await, Err(Error::Busy)));
        guard.verify_unchanged().await.unwrap();
        f.exec(format!(
            "UPDATE {}.futures_demo_owner SET epoch=epoch+1",
            f.schema
        ))
        .await;
        assert_eq!(guard.verify_unchanged().await, Err(Error::Recovery));
        assert_eq!(guard.verify_unchanged().await, Err(Error::Lease));
        drop(guard);
        assert_eq!(f.row().await.epoch, 1);
        f.cleanup().await;
    }

    #[tokio::test]
    #[ignore = "requires isolated PostgreSQL with role creation"]
    async fn recovery_inspection_preserves_idle_and_unresolved_markers() {
        use recovery::{RecoveryPhase, inspect_futures_demo_recovery};
        let mut f = Fixture::new().await;
        f.provision_oms().await;
        f.grant_writer().await;
        let idle = inspect_futures_demo_recovery(&f.runtime_url, &f.runtime_identity, &f.owner)
            .await
            .unwrap();
        assert_eq!(idle.phase, RecoveryPhase::Idle);
        assert_eq!(idle.epoch, 0);
        assert!(idle.orders.is_empty());
        let mut lease = f.claim_writer().await.unwrap();
        assert_eq!(
            inspect_futures_demo_recovery(&f.runtime_url, &f.runtime_identity, &f.owner).await,
            Err(Error::Busy)
        );
        lease.mark_execution_unresolved().await.unwrap();
        let epoch = lease.epoch();
        let session = lease.session_id();
        drop(lease);
        let evidence = inspect_futures_demo_recovery(&f.runtime_url, &f.runtime_identity, &f.owner)
            .await
            .unwrap();
        assert_eq!(evidence.phase, RecoveryPhase::ExecutionUnresolved);
        assert_eq!(evidence.epoch, epoch);
        assert_eq!(evidence.session_id, Some(session));
        assert!(evidence.pending_order.is_none());
        assert_eq!(f.row().await.phase, "execution_unresolved");
        assert!(matches!(f.claim_writer().await, Err(Error::Recovery)));
        f.cleanup().await;
    }

    #[tokio::test]
    #[ignore = "requires isolated PostgreSQL with role creation"]
    async fn recovery_inspection_preserves_prepared_unknown_order_and_refuses_wrong_identity() {
        use apexes_core::Side;
        use recovery::{RecoveryPhase, inspect_futures_demo_recovery};
        let mut f = Fixture::new().await;
        f.provision_oms().await;
        f.grant_writer().await;
        let mut lease = f.claim_writer().await.unwrap();
        lease.mark_execution_unresolved().await.unwrap();
        let o = pending_order(Side::Buy, false, 1);
        lease.prepare_oms_order(&o).await.unwrap();
        drop(lease);
        let a = inspect_futures_demo_recovery(&f.runtime_url, &f.runtime_identity, &f.owner)
            .await
            .unwrap();
        assert_eq!(a.phase, RecoveryPhase::ExecutionUnresolved);
        assert_eq!(a.pending_order, Some(o.id));
        assert_eq!(a.orders[0].submission, crate::SubmissionState::Submitting);
        assert_eq!(a.orders[0].order.exchange_order_id, None);
        assert_eq!(a.signed_quantity, Decimal::ZERO);
        assert_eq!(
            a,
            inspect_futures_demo_recovery(&f.runtime_url, &f.runtime_identity, &f.owner)
                .await
                .unwrap()
        );
        let mut wrong = f.owner.clone();
        wrong.configuration_sha256 = "b".repeat(64);
        assert_eq!(
            inspect_futures_demo_recovery(&f.runtime_url, &f.runtime_identity, &wrong).await,
            Err(Error::Owner)
        );
        assert_eq!(f.row().await.phase, "execution_unresolved");
        f.cleanup().await;
    }

    #[tokio::test]
    #[ignore = "requires isolated PostgreSQL with role creation"]
    async fn recovery_inspection_reconstructs_committed_round_trip_and_refuses_missing_pnl() {
        use apexes_core::{OrderStatus, Side};
        use recovery::inspect_futures_demo_recovery;
        let mut f = Fixture::new().await;
        f.provision_oms().await;
        f.grant_writer().await;
        let mut lease = f.claim_writer().await.unwrap();
        lease.mark_execution_unresolved().await.unwrap();
        let open = pending_order(Side::Buy, false, 2);
        lease.prepare_oms_order(&open).await.unwrap();
        let before = lease
            .read_oms_order_evidence(open.id)
            .await
            .unwrap()
            .unwrap();
        lease
            .commit_oms_execution(
                &before,
                &execution_batch(&open, 41, OrderStatus::Filled, 2, &[(1, 2, 0)]),
            )
            .await
            .unwrap();
        let mut close = pending_order(Side::Sell, true, 1);
        close.created_at += chrono::Duration::seconds(2);
        close.updated_at = close.created_at;
        lease.prepare_oms_order(&close).await.unwrap();
        let before = lease
            .read_oms_order_evidence(close.id)
            .await
            .unwrap()
            .unwrap();
        lease
            .commit_oms_execution(
                &before,
                &execution_batch(&close, 42, OrderStatus::Filled, 1, &[(2, 1, 7)]),
            )
            .await
            .unwrap();
        drop(lease);
        let report = inspect_futures_demo_recovery(&f.runtime_url, &f.runtime_identity, &f.owner)
            .await
            .unwrap();
        assert_eq!(report.orders.len(), 2);
        assert_eq!(report.orders[0].order.id, open.id);
        assert_eq!(report.orders[1].order.id, close.id);
        assert_eq!(report.signed_quantity, Decimal::ONE);
        assert_eq!(report.realized_pnl_usdt, Decimal::from(7));
        assert_eq!(report.fees_usdt, Decimal::new(2, 2));
        assert!(report.pending_order.is_none());
        f.exec(format!(
            "UPDATE {}.fills SET futures_realized_pnl_usdt=NULL WHERE order_id='{}'",
            f.schema, close.id.0
        ))
        .await;
        assert_eq!(
            inspect_futures_demo_recovery(&f.runtime_url, &f.runtime_identity, &f.owner).await,
            Err(Error::Recovery)
        );
        assert_eq!(f.row().await.phase, "execution_unresolved");
        f.cleanup().await;
    }

    #[tokio::test]
    #[ignore = "requires isolated PostgreSQL with role creation"]
    async fn recovery_inspection_refuses_corrupt_terminal_sequence_and_broad_grant() {
        use apexes_core::{OrderStatus, Side};
        use recovery::inspect_futures_demo_recovery;
        let mut f = Fixture::new().await;
        f.provision_oms().await;
        f.grant_writer().await;
        let mut lease = f.claim_writer().await.unwrap();
        lease.mark_execution_unresolved().await.unwrap();
        let open = pending_order(Side::Buy, false, 1);
        lease.prepare_oms_order(&open).await.unwrap();
        let before = lease
            .read_oms_order_evidence(open.id)
            .await
            .unwrap()
            .unwrap();
        lease
            .commit_oms_execution(
                &before,
                &execution_batch(&open, 41, OrderStatus::Filled, 1, &[(1, 1, 0)]),
            )
            .await
            .unwrap();
        drop(lease);
        f.exec(format!(
            "GRANT UPDATE(quantity) ON {}.orders TO {}",
            f.schema, f.role
        ))
        .await;
        assert_eq!(
            inspect_futures_demo_recovery(&f.runtime_url, &f.runtime_identity, &f.owner).await,
            Err(Error::Role)
        );
        f.exec(format!(
            "REVOKE UPDATE(quantity) ON {}.orders FROM {}",
            f.schema, f.role
        ))
        .await;
        f.exec(format!(
            "UPDATE {}.orders SET terminal_delivery_seq=NULL",
            f.schema
        ))
        .await;
        assert_eq!(
            inspect_futures_demo_recovery(&f.runtime_url, &f.runtime_identity, &f.owner).await,
            Err(Error::Recovery)
        );
        f.cleanup().await;
    }

    #[tokio::test]
    #[ignore = "requires isolated PostgreSQL with role creation"]
    async fn writer_requires_exact_column_and_sequence_grants() {
        let mut f = Fixture::new().await;
        f.provision_oms().await;
        assert!(matches!(f.claim_writer().await, Err(Error::Role)));
        f.grant_writer().await;
        assert!(matches!(f.claim_oms().await, Err(Error::Role)));
        f.exec(format!(
            "GRANT UPDATE(quantity) ON {}.orders TO {}",
            f.schema, f.role
        ))
        .await;
        assert!(matches!(f.claim_writer().await, Err(Error::Role)));
        f.exec(format!(
            "REVOKE UPDATE(quantity) ON {}.orders FROM {}",
            f.schema, f.role
        ))
        .await;
        let lease = f.claim_writer().await.unwrap();
        lease.finish_read_only().await.unwrap();
        f.cleanup().await;
    }

    #[tokio::test]
    #[ignore = "requires isolated PostgreSQL with role creation"]
    async fn writer_atomically_commits_partial_terminal_and_reducing_fills_with_pnl() {
        use crate::SubmissionState;
        use apexes_core::{OrderStatus, Side};
        let mut f = Fixture::new().await;
        f.provision_oms().await;
        f.grant_writer().await;
        let mut lease = f.claim_writer().await.unwrap();
        let open = pending_order(Side::Buy, false, 2);
        assert_eq!(lease.prepare_oms_order(&open).await, Err(Error::Transition));
        lease.mark_execution_unresolved().await.unwrap();
        lease.prepare_oms_order(&open).await.unwrap();
        let initial = lease
            .read_oms_order_evidence(open.id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(initial.submission, SubmissionState::Submitting);
        let first = execution_batch(&open, 41, OrderStatus::PartiallyFilled, 1, &[(1, 1, 0)]);
        let receipt = lease.commit_oms_execution(&initial, &first).await.unwrap();
        assert_eq!(receipt.new_fills.len(), 1);
        assert_eq!(receipt.order.filled_quantity, Decimal::ONE);
        let partial = lease
            .read_oms_order_evidence(open.id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(partial.submission, SubmissionState::Accepted);
        assert_eq!(partial.fills[0].realized_pnl_usdt, Some(Decimal::ZERO));
        let final_batch = execution_batch(&open, 41, OrderStatus::Filled, 2, &[(2, 1, 0)]);
        let terminal = lease
            .commit_oms_execution(&partial, &final_batch)
            .await
            .unwrap();
        assert_eq!(terminal.order.status, OrderStatus::Filled);
        let settled = lease
            .read_oms_order_evidence(open.id)
            .await
            .unwrap()
            .unwrap();
        let repeated = execution_batch(&open, 41, OrderStatus::Filled, 2, &[]);
        assert!(
            lease
                .commit_oms_execution(&settled, &repeated)
                .await
                .unwrap()
                .new_fills
                .is_empty()
        );
        assert_eq!(lease.read_committed_trades(open.id).await.unwrap().len(), 2);
        let close = pending_order(Side::Sell, true, 2);
        lease.prepare_oms_order(&close).await.unwrap();
        let prepared = lease
            .read_oms_order_evidence(close.id)
            .await
            .unwrap()
            .unwrap();
        let close_batch = execution_batch(&close, 42, OrderStatus::Filled, 2, &[(3, 2, 7)]);
        let receipt = lease
            .commit_oms_execution(&prepared, &close_batch)
            .await
            .unwrap();
        assert!(receipt.order.reduce_only);
        assert_eq!(
            lease.read_committed_trades(close.id).await.unwrap()[0].realized_pnl_usdt,
            Decimal::from(7)
        );
        let pnl: Decimal = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT SUM(futures_realized_pnl_usdt) FROM {}.fills",
            f.schema
        )))
        .fetch_one(&mut f.admin)
        .await
        .unwrap();
        assert_eq!(pnl, Decimal::from(7));
        let terminal_count: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT count(*) FROM {}.orders WHERE terminal_delivery_seq IS NOT NULL",
            f.schema
        )))
        .fetch_one(&mut f.admin)
        .await
        .unwrap();
        assert_eq!(terminal_count, 2);
        drop(lease);
        assert_eq!(f.row().await.phase, "execution_unresolved");
        f.cleanup().await;
    }

    #[tokio::test]
    #[ignore = "requires isolated PostgreSQL with role creation"]
    async fn writer_refuses_stale_prefix_without_writing_new_fills() {
        use apexes_core::{OrderStatus, Side};
        let mut f = Fixture::new().await;
        f.provision_oms().await;
        f.grant_writer().await;
        let mut lease = f.claim_writer().await.unwrap();
        lease.mark_execution_unresolved().await.unwrap();
        let o = pending_order(Side::Buy, false, 2);
        lease.prepare_oms_order(&o).await.unwrap();
        let prior = lease.read_oms_order_evidence(o.id).await.unwrap().unwrap();
        let partial = execution_batch(&o, 41, OrderStatus::PartiallyFilled, 1, &[(1, 1, 0)]);
        lease.commit_oms_execution(&prior, &partial).await.unwrap();
        let stale = execution_batch(&o, 41, OrderStatus::Filled, 2, &[(2, 2, 0)]);
        assert_eq!(
            lease.commit_oms_execution(&prior, &stale).await,
            Err(Error::Recovery)
        );
        assert_eq!(lease.verify().await, Err(Error::Lease));
        let count: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT count(*) FROM {}.fills",
            f.schema
        )))
        .fetch_one(&mut f.admin)
        .await
        .unwrap();
        assert_eq!(count, 1);
        drop(lease);
        f.cleanup().await;
    }

    #[tokio::test]
    #[ignore = "requires isolated PostgreSQL with role creation"]
    async fn writer_refuses_second_working_order_and_preserves_submission_marker() {
        use apexes_core::Side;
        let mut f = Fixture::new().await;
        f.provision_oms().await;
        f.grant_writer().await;
        let mut lease = f.claim_writer().await.unwrap();
        lease.mark_execution_unresolved().await.unwrap();
        let first = pending_order(Side::Buy, false, 1);
        lease.prepare_oms_order(&first).await.unwrap();
        let second = pending_order(Side::Buy, false, 1);
        assert_eq!(lease.prepare_oms_order(&second).await, Err(Error::Recovery));
        let count: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT count(*) FROM {}.orders WHERE submission_state='Submitting'",
            f.schema
        )))
        .fetch_one(&mut f.admin)
        .await
        .unwrap();
        assert_eq!(count, 1);
        drop(lease);
        f.cleanup().await;
    }

    #[tokio::test]
    #[ignore = "requires isolated PostgreSQL with role creation"]
    async fn writer_cannot_prepare_unowned_reduce_only_order() {
        use apexes_core::Side;
        let mut f = Fixture::new().await;
        f.provision_oms().await;
        f.grant_writer().await;
        let mut lease = f.claim_writer().await.unwrap();
        lease.mark_execution_unresolved().await.unwrap();
        assert_eq!(
            lease
                .prepare_oms_order(&pending_order(Side::Sell, true, 1))
                .await,
            Err(Error::Recovery)
        );
        let count: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT count(*) FROM {}.orders",
            f.schema
        )))
        .fetch_one(&mut f.admin)
        .await
        .unwrap();
        assert_eq!(count, 0);
        drop(lease);
        f.cleanup().await;
    }

    #[test]
    fn combined_schema_uses_complete_migration_relations_not_a_spot_adoption() {
        let expected = expected_relations(SchemaMode::OwnedOmsReader);
        assert!(expected.windows(2).all(|pair| pair[0] < pair[1]));
        for required in [
            TABLE,
            "orders",
            "fills",
            "oms_schema_migrations",
            "fills_delivery_seq_seq",
        ] {
            assert!(expected.iter().any(|n| n == required));
        }
        assert_eq!(
            expected_relations(SchemaMode::OwnerOnly),
            vec![TABLE.to_owned()]
        );
    }

    #[tokio::test]
    #[ignore = "requires isolated PostgreSQL with role creation"]
    async fn combined_provisioning_and_exclusive_reader_lease() {
        let mut f = Fixture::new().await;
        f.provision_oms().await;
        assert!(matches!(f.claim().await, Err(Error::Schema)));
        let mut lease = f.claim_oms().await.unwrap();
        assert!(matches!(f.claim_oms().await, Err(Error::Busy)));
        assert!(matches!(
            lease.read_oms_order_evidence(OrderId(Uuid::new_v4())).await,
            Err(Error::Transition)
        ));
        lease.verify().await.unwrap();
        lease.finish_read_only().await.unwrap();
        let again = f.claim_oms().await.unwrap();
        assert_eq!(again.epoch(), 2);
        again.finish_read_only().await.unwrap();
        f.cleanup().await;
    }

    #[tokio::test]
    #[ignore = "requires isolated PostgreSQL with role creation"]
    async fn combined_provisioning_refuses_existing_owner_or_dirty_schema() {
        let mut f = Fixture::new().await;
        f.exec(format!("CREATE TABLE {}.orders(id uuid)", f.schema))
            .await;
        assert_eq!(
            provision_futures_demo_owner_with_oms(
                &f.migration_url,
                &f.migration_identity,
                &f.owner
            )
            .await,
            Err(Error::Schema)
        );
        let absent: bool = sqlx::query_scalar("SELECT to_regclass($1) IS NULL")
            .bind(format!("{}.{TABLE}", f.schema))
            .fetch_one(&mut f.admin)
            .await
            .unwrap();
        assert!(absent);
        f.exec(format!("DROP TABLE {}.orders", f.schema)).await;
        f.provision().await;
        assert_eq!(
            provision_futures_demo_owner_with_oms(
                &f.migration_url,
                &f.migration_identity,
                &f.owner
            )
            .await,
            Err(Error::Schema)
        );
        assert!(matches!(f.claim_oms().await, Err(Error::Schema)));
        f.claim().await.unwrap().finish_read_only().await.unwrap();
        f.cleanup().await;
    }

    #[tokio::test]
    #[ignore = "requires isolated PostgreSQL with role creation"]
    async fn combined_reader_refuses_write_privilege_and_schema_drift() {
        let mut f = Fixture::new().await;
        f.provision_oms().await;
        f.exec(format!(
            "GRANT UPDATE(status) ON {}.orders TO {}",
            f.schema, f.role
        ))
        .await;
        assert!(matches!(f.claim_oms().await, Err(Error::Role)));
        f.exec(format!(
            "REVOKE UPDATE(status) ON {}.orders FROM {}",
            f.schema, f.role
        ))
        .await;
        let mut lease = f.claim_oms().await.unwrap();
        f.exec(format!("CREATE TABLE {}.unrelated(id uuid)", f.schema))
            .await;
        assert_eq!(lease.verify().await, Err(Error::Schema));
        f.exec(format!("DROP TABLE {}.unrelated", f.schema)).await;
        assert_eq!(lease.verify().await, Err(Error::Lease));
        drop(lease);
        f.cleanup().await;
    }

    #[tokio::test]
    #[ignore = "requires isolated PostgreSQL with role creation"]
    async fn combined_claim_refuses_nonempty_legacy_inventory_or_order_history() {
        let mut f = Fixture::new().await;
        f.provision_oms().await;
        f.exec(format!(
            "INSERT INTO {}.spot_inventory_owner(singleton,owner) VALUES(TRUE,'legacy-spot')",
            f.schema
        ))
        .await;
        assert!(matches!(f.claim_oms().await, Err(Error::Recovery)));
        f.exec(format!("DELETE FROM {}.spot_inventory_owner", f.schema))
            .await;
        let id = OrderId(Uuid::new_v4());
        f.seed_order(id, "Perpetual").await;
        assert!(matches!(f.claim_oms().await, Err(Error::Recovery)));
        assert_eq!(f.row().await.phase, "idle");
        f.cleanup().await;
    }

    #[tokio::test]
    #[ignore = "requires isolated PostgreSQL with role creation"]
    async fn combined_reader_uses_armed_lease_and_refuses_foreign_durable_rows() {
        let mut f = Fixture::new().await;
        f.provision_oms().await;
        let mut lease = f.claim_oms().await.unwrap();
        lease.mark_execution_unresolved().await.unwrap();
        let id = OrderId(Uuid::new_v4());
        assert!(lease.read_oms_order_evidence(id).await.unwrap().is_none());
        f.seed_order(id, "Perpetual").await;
        let evidence = lease.read_oms_order_evidence(id).await.unwrap().unwrap();
        assert_eq!(evidence.order.id, id);
        assert_eq!(evidence.order.exchange_order_id.as_deref(), Some("42"));
        assert!(evidence.fills.is_empty());
        f.seed_order(OrderId(Uuid::new_v4()), "Spot").await;
        assert_eq!(
            lease.read_oms_order_evidence(id).await,
            Err(Error::Recovery)
        );
        assert_eq!(lease.verify().await, Err(Error::Lease));
        drop(lease);
        assert_eq!(f.row().await.phase, "execution_unresolved");
        f.cleanup().await;
    }

    #[tokio::test]
    #[ignore = "requires isolated PostgreSQL with role creation"]
    async fn explicit_provisioning_excludes_spot_or_other_relations() {
        let mut f = Fixture::new().await;
        assert!(matches!(f.claim().await, Err(Error::Schema)));
        f.exec(format!("CREATE TABLE {}.orders(id uuid)", f.schema))
            .await;
        assert_eq!(
            provision_futures_demo_owner(&f.migration_url, &f.migration_identity, &f.owner).await,
            Err(Error::Schema)
        );
        f.exec(format!("DROP TABLE {}.orders", f.schema)).await;
        f.provision().await;
        assert_eq!(
            provision_futures_demo_owner(&f.migration_url, &f.migration_identity, &f.owner).await,
            Err(Error::Schema)
        );
        assert_eq!(f.row().await.phase, "idle");
        f.cleanup().await;
    }

    #[tokio::test]
    #[ignore = "requires isolated PostgreSQL with role creation"]
    async fn lease_exclusive_and_clean_read_only_release_advances_epoch() {
        let mut f = Fixture::new().await;
        f.provision().await;
        let mut a = f.claim().await.unwrap();
        assert_eq!(a.epoch(), 1);
        assert_eq!(a.phase(), FuturesDemoOwnershipPhase::Observing);
        assert!(matches!(f.claim().await, Err(Error::Busy)));
        a.verify().await.unwrap();
        let first = a.session_id();
        a.finish_read_only().await.unwrap();
        let b = f.claim().await.unwrap();
        assert_eq!(b.epoch(), 2);
        assert_ne!(b.session_id(), first);
        b.finish_read_only().await.unwrap();
        let row = f.row().await;
        assert_eq!(row.epoch, 2);
        assert_eq!(row.phase, "idle");
        assert!(row.session_id.is_none());
        f.cleanup().await;
    }

    #[tokio::test]
    #[ignore = "requires isolated PostgreSQL with role creation"]
    async fn dropped_observation_and_armed_session_cannot_be_restarted() {
        for arm in [false, true] {
            let mut f = Fixture::new().await;
            f.provision().await;
            let mut a = f.claim().await.unwrap();
            let id = a.session_id();
            if arm {
                a.mark_execution_unresolved().await.unwrap();
                a.verify().await.unwrap();
                assert_eq!(a.mark_execution_unresolved().await, Err(Error::Transition));
                assert_eq!(a.finish_read_only().await, Err(Error::Transition));
            } else {
                // Close the connection without clearing the persisted claim,
                // equivalent to a dead writer after its committed claim.
                a.conn.close().await.unwrap();
            }
            // A dropped SQLx connection may take a scheduling turn to
            // release its backend lock; only Recovery is acceptable after.
            let mut blocked = false;
            for _ in 0..20 {
                match f.claim().await {
                    Err(Error::Recovery) => {
                        blocked = true;
                        break;
                    }
                    Err(Error::Busy) => tokio::time::sleep(Duration::from_millis(20)).await,
                    _ => panic!("unresolved session was not refused"),
                }
            }
            assert!(blocked);
            let row = f.row().await;
            assert_eq!(
                row.phase,
                if arm {
                    "execution_unresolved"
                } else {
                    "observing"
                }
            );
            assert_eq!(row.session_id, Some(id));
            f.cleanup().await;
        }
    }

    #[tokio::test]
    #[ignore = "requires isolated PostgreSQL with role creation"]
    async fn immutable_owner_cannot_be_replaced_with_another_configuration() {
        let mut f = Fixture::new().await;
        f.provision().await;
        let mut other = f.owner.clone();
        other.configuration_sha256 = "b".repeat(64);
        assert_eq!(other.schema_name(), f.schema);
        assert!(matches!(
            FuturesDemoOwnershipLease::claim(&f.runtime_url, &f.runtime_identity, &other).await,
            Err(Error::Owner)
        ));
        let mut wrong = f.owner.clone();
        wrong.credential_sha256 = "f".repeat(64);
        assert!(matches!(
            FuturesDemoOwnershipLease::claim(&f.runtime_url, &f.runtime_identity, &wrong).await,
            Err(Error::Database)
        ));
        assert_eq!(f.row().await.epoch, 0);
        f.cleanup().await;
    }

    #[tokio::test]
    #[ignore = "requires isolated PostgreSQL with role creation"]
    async fn unsafe_principal_and_database_identity_are_refused() {
        let mut f = Fixture::new().await;
        f.provision().await;
        assert!(matches!(
            FuturesDemoOwnershipLease::claim(&f.migration_url, &f.migration_identity, &f.owner)
                .await,
            Err(Error::Role)
        ));
        assert!(matches!(
            FuturesDemoOwnershipLease::claim(&f.runtime_url, &f.migration_identity, &f.owner).await,
            Err(Error::Database)
        ));
        f.exec(format!(
            "GRANT UPDATE(owner_sha256) ON {}.{TABLE} TO {}",
            f.schema, f.role
        ))
        .await;
        assert!(matches!(f.claim().await, Err(Error::Role)));
        assert_eq!(f.row().await.epoch, 0);
        f.cleanup().await;
    }

    #[tokio::test]
    #[ignore = "requires isolated PostgreSQL with role creation"]
    async fn lost_lock_poisoned_handle_cannot_clear_durable_claim() {
        let mut f = Fixture::new().await;
        f.provision().await;
        let mut a = f.claim().await.unwrap();
        sqlx::query("SELECT pg_catalog.pg_advisory_unlock_all()")
            .execute(&mut a.conn)
            .await
            .unwrap();
        assert_eq!(a.verify().await, Err(Error::Lease));
        assert_eq!(a.verify().await, Err(Error::Lease));
        assert_eq!(a.finish_read_only().await, Err(Error::Lease));
        assert_eq!(f.row().await.phase, "observing");
        assert!(matches!(f.claim().await, Err(Error::Recovery)));
        f.cleanup().await;
    }

    #[tokio::test]
    #[ignore = "requires isolated PostgreSQL with role creation"]
    async fn changed_namespace_or_catalog_poison_the_live_lease() {
        let mut f = Fixture::new().await;
        f.provision().await;
        let mut a = f.claim().await.unwrap();
        f.exec(format!("CREATE TABLE {}.unexpected(id uuid)", f.schema))
            .await;
        assert_eq!(a.verify().await, Err(Error::Schema));
        assert_eq!(a.finish_read_only().await, Err(Error::Lease));
        assert_eq!(f.row().await.phase, "observing");
        f.cleanup().await;
    }

    #[tokio::test]
    #[ignore = "requires isolated PostgreSQL with role creation"]
    async fn terminal_recovery_commits_only_missing_suffix_and_retains_owner() {
        use apexes_core::{OrderStatus, Side};
        use recovery::{RecoveryPhase, TerminalRecoveryLock, TerminalRecoveryProjection};
        let mut f = Fixture::new().await;
        f.provision_oms().await;
        f.grant_writer().await;
        let mut lease = f.claim_writer().await.unwrap();
        lease
            .arm_with_startup_baseline(
                Decimal::from(250),
                Decimal::from(250),
                chrono::Utc::now().timestamp_millis(),
            )
            .await
            .unwrap();
        let epoch = lease.epoch();
        let session = lease.session_id();
        let open = pending_order(Side::Buy, false, 2);
        lease.prepare_oms_order(&open).await.unwrap();
        let initial = lease
            .read_oms_order_evidence(open.id)
            .await
            .unwrap()
            .unwrap();
        lease
            .commit_oms_execution(
                &initial,
                &execution_batch(&open, 41, OrderStatus::Filled, 2, &[(1, 2, 0)]),
            )
            .await
            .unwrap();
        let mut close = pending_order(Side::Sell, true, 2);
        close.created_at += chrono::Duration::seconds(2);
        close.updated_at = close.created_at;
        lease.prepare_oms_order(&close).await.unwrap();
        let prepared = lease
            .read_oms_order_evidence(close.id)
            .await
            .unwrap()
            .unwrap();
        lease
            .commit_oms_execution(
                &prepared,
                &execution_batch(&close, 42, OrderStatus::PartiallyFilled, 1, &[(2, 1, 3)]),
            )
            .await
            .unwrap();
        drop(lease);
        let mut lock = TerminalRecoveryLock::acquire(
            &f.runtime_url,
            &f.runtime_identity,
            &f.owner,
            epoch,
            session,
        )
        .await
        .unwrap();
        assert!(matches!(f.claim_writer().await, Err(Error::Busy)));
        let before = lock.audit_guard().evidence().clone();
        let batch = execution_batch(&close, 42, OrderStatus::Filled, 2, &[(3, 1, 4)]);
        let expected = TerminalRecoveryProjection {
            signed_quantity: Decimal::ZERO,
            realized_pnl_usdt: Decimal::from(7),
            fees_usdt: Decimal::new(3, 2),
            missing_fill_count: 1,
            observed_wallet_usdt: Decimal::new(25697, 2),
        };
        let receipt = lock.commit_terminal(&batch, &expected).await.unwrap();
        assert_eq!(receipt.before, before);
        assert_eq!(receipt.newly_committed_fills, 1);
        assert_eq!(receipt.after.orders[0], before.orders[0]);
        assert_eq!(receipt.after.orders[1].fills[0], before.orders[1].fills[0]);
        assert_eq!(receipt.after.orders[1].fills[1].exchange_trade_id, 3);
        assert_eq!(
            receipt.after.orders[1].fills[1].realized_pnl_usdt,
            Some(Decimal::from(4))
        );
        assert_eq!(receipt.after.orders[1].order.status, OrderStatus::Filled);
        assert_eq!(receipt.after.phase, RecoveryPhase::ExecutionUnresolved);
        assert_eq!(receipt.after.startup_baseline, before.startup_baseline);
        assert_eq!(receipt.after.epoch, epoch);
        assert_eq!(receipt.after.session_id, Some(session));
        assert!(receipt.after.pending_order.is_none());
        let readback =
            recovery::inspect_futures_demo_recovery(&f.runtime_url, &f.runtime_identity, &f.owner)
                .await
                .unwrap();
        assert_eq!(readback, receipt.after);
        assert!(matches!(
            TerminalRecoveryLock::acquire(
                &f.runtime_url,
                &f.runtime_identity,
                &f.owner,
                epoch,
                session
            )
            .await,
            Err(Error::Recovery)
        ));
        assert!(matches!(f.claim_writer().await, Err(Error::Recovery)));
        f.cleanup().await;
    }

    #[tokio::test]
    #[ignore = "requires isolated PostgreSQL with role creation"]
    async fn terminal_recovery_zero_fill_cancellation_does_not_invent_trade() {
        use apexes_core::{OrderStatus, Side};
        use recovery::{TerminalRecoveryLock, TerminalRecoveryProjection};
        let mut f = Fixture::new().await;
        f.provision_oms().await;
        f.grant_writer().await;
        let mut lease = f.claim_writer().await.unwrap();
        lease
            .arm_with_startup_baseline(
                Decimal::from(250),
                Decimal::from(250),
                chrono::Utc::now().timestamp_millis(),
            )
            .await
            .unwrap();
        let epoch = lease.epoch();
        let session = lease.session_id();
        let order = pending_order(Side::Buy, false, 1);
        lease.prepare_oms_order(&order).await.unwrap();
        drop(lease);
        let lock = TerminalRecoveryLock::acquire(
            &f.runtime_url,
            &f.runtime_identity,
            &f.owner,
            epoch,
            session,
        )
        .await
        .unwrap();
        let batch = execution_batch(&order, 41, OrderStatus::Cancelled, 0, &[]);
        let projection = TerminalRecoveryProjection {
            signed_quantity: Decimal::ZERO,
            realized_pnl_usdt: Decimal::ZERO,
            fees_usdt: Decimal::ZERO,
            missing_fill_count: 0,
            observed_wallet_usdt: Decimal::from(250),
        };
        let receipt = lock.commit_terminal(&batch, &projection).await.unwrap();
        assert_eq!(receipt.newly_committed_fills, 0);
        assert!(receipt.after.orders[0].fills.is_empty());
        assert_eq!(receipt.after.orders[0].order.status, OrderStatus::Cancelled);
        assert_eq!(
            receipt.after.orders[0].order.exchange_order_id.as_deref(),
            Some("41")
        );
        assert_eq!(
            receipt.after.orders[0].submission,
            crate::SubmissionState::Accepted
        );
        assert!(receipt.after.pending_order.is_none());
        assert_eq!(f.row().await.phase, "execution_unresolved");
        f.cleanup().await;
    }

    #[tokio::test]
    #[ignore = "requires isolated PostgreSQL with role creation"]
    async fn terminal_recovery_refuses_wrong_projection_marker_and_nonterminal_batch() {
        use apexes_core::{OrderStatus, Side};
        use recovery::{TerminalRecoveryError, TerminalRecoveryLock, TerminalRecoveryProjection};
        let mut f = Fixture::new().await;
        f.provision_oms().await;
        f.grant_writer().await;
        let mut lease = f.claim_writer().await.unwrap();
        lease
            .arm_with_startup_baseline(
                Decimal::from(250),
                Decimal::from(250),
                chrono::Utc::now().timestamp_millis(),
            )
            .await
            .unwrap();
        let epoch = lease.epoch();
        let session = lease.session_id();
        let order = pending_order(Side::Buy, false, 2);
        lease.prepare_oms_order(&order).await.unwrap();
        drop(lease);
        assert!(matches!(
            TerminalRecoveryLock::acquire(
                &f.runtime_url,
                &f.runtime_identity,
                &f.owner,
                epoch + 1,
                session
            )
            .await,
            Err(Error::Recovery)
        ));
        assert!(matches!(
            TerminalRecoveryLock::acquire(
                &f.runtime_url,
                &f.runtime_identity,
                &f.owner,
                epoch,
                Uuid::new_v4()
            )
            .await,
            Err(Error::Recovery)
        ));
        let original =
            recovery::inspect_futures_demo_recovery(&f.runtime_url, &f.runtime_identity, &f.owner)
                .await
                .unwrap();
        let projection = TerminalRecoveryProjection {
            signed_quantity: Decimal::from(2),
            realized_pnl_usdt: Decimal::ZERO,
            fees_usdt: Decimal::new(1, 2),
            missing_fill_count: 1,
            observed_wallet_usdt: Decimal::new(24999, 2),
        };
        let good = execution_batch(&order, 41, OrderStatus::Filled, 2, &[(1, 2, 0)]);
        let mut wrong = projection.clone();
        wrong.observed_wallet_usdt = Decimal::from(250);
        let partial = execution_batch(&order, 41, OrderStatus::PartiallyFilled, 1, &[(1, 1, 0)]);
        for (batch, expected) in [(&good, &wrong), (&partial, &projection)] {
            let lock = TerminalRecoveryLock::acquire(
                &f.runtime_url,
                &f.runtime_identity,
                &f.owner,
                epoch,
                session,
            )
            .await
            .unwrap();
            assert_eq!(
                lock.commit_terminal(batch, expected).await,
                Err(TerminalRecoveryError::Refused(Error::Recovery))
            );
            assert_eq!(
                recovery::inspect_futures_demo_recovery(
                    &f.runtime_url,
                    &f.runtime_identity,
                    &f.owner
                )
                .await
                .unwrap(),
                original
            );
        }
        let mut lock = TerminalRecoveryLock::acquire(
            &f.runtime_url,
            &f.runtime_identity,
            &f.owner,
            epoch,
            session,
        )
        .await
        .unwrap();
        lock.audit_guard().verify_unchanged().await.unwrap();
        f.exec(format!(
            "UPDATE {}.futures_demo_owner SET epoch=epoch+1",
            f.schema
        ))
        .await;
        assert_eq!(
            lock.commit_terminal(&good, &projection).await,
            Err(TerminalRecoveryError::Refused(Error::Recovery))
        );
        let after =
            recovery::inspect_futures_demo_recovery(&f.runtime_url, &f.runtime_identity, &f.owner)
                .await;
        // The immutable baseline is bound to the prior epoch, so inspection
        // itself now refuses. Direct fixture checks prove no new fill.
        assert!(after.is_err());
        let count: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT count(*) FROM {}.fills",
            f.schema
        )))
        .fetch_one(&mut f.admin)
        .await
        .unwrap();
        assert_eq!(count, 0);
        f.cleanup().await;
    }

    async fn archive_candidate(
        f: &Fixture,
        epoch: i64,
        session: Uuid,
    ) -> Result<recovery::archive::ArchiveReceipt, Error> {
        recovery::archive::inspect_local_archive(
            &f.migration_url,
            &f.migration_identity,
            &f.owner,
            epoch,
            session,
        )
        .await
    }

    #[tokio::test]
    #[ignore = "requires isolated PostgreSQL with role creation"]
    async fn local_archive_preserves_complete_flat_journal_without_release() {
        use apexes_core::{OrderStatus, Side};
        use recovery::archive::{ArchiveError, preserve_local_archive};
        let mut f = Fixture::new().await;
        f.provision_oms().await;
        f.grant_writer().await;
        let mut lease = f.claim_writer().await.unwrap();
        lease
            .arm_with_startup_baseline(
                Decimal::from(250),
                Decimal::from(250),
                chrono::Utc::now().timestamp_millis(),
            )
            .await
            .unwrap();
        let epoch = lease.epoch();
        let session = lease.session_id();
        assert_eq!(
            archive_candidate(&f, epoch, session).await,
            Err(Error::Busy)
        );
        let open = pending_order(Side::Buy, false, 2);
        lease.prepare_oms_order(&open).await.unwrap();
        let first = lease
            .read_oms_order_evidence(open.id)
            .await
            .unwrap()
            .unwrap();
        lease
            .commit_oms_execution(
                &first,
                &execution_batch(&open, 41, OrderStatus::Filled, 2, &[(1, 2, 0)]),
            )
            .await
            .unwrap();
        let mut close = pending_order(Side::Sell, true, 2);
        close.created_at += chrono::Duration::seconds(2);
        close.updated_at = close.created_at;
        lease.prepare_oms_order(&close).await.unwrap();
        let second = lease
            .read_oms_order_evidence(close.id)
            .await
            .unwrap()
            .unwrap();
        lease
            .commit_oms_execution(
                &second,
                &execution_batch(&close, 42, OrderStatus::Filled, 2, &[(2, 2, 3)]),
            )
            .await
            .unwrap();
        drop(lease);
        let before =
            recovery::inspect_futures_demo_recovery(&f.runtime_url, &f.runtime_identity, &f.owner)
                .await
                .unwrap();
        let marker = f.row().await;
        let first = archive_candidate(&f, epoch, session).await.unwrap();
        assert!(!first.local_archive_readback_verified);
        assert_eq!(first.candidate.order_count, 2);
        assert_eq!(first.candidate.fill_count, 2);
        assert_eq!(first.candidate.owner_sha256, f.owner.digest());
        assert_eq!(first, archive_candidate(&f, epoch, session).await.unwrap());
        let mut forged = first.candidate.clone();
        forged.snapshot_sha256 = "f".repeat(64);
        assert_eq!(
            preserve_local_archive(&f.migration_url, &f.migration_identity, &f.owner, &forged)
                .await,
            Err(ArchiveError::Refused(Error::Recovery))
        );
        let receipt = preserve_local_archive(
            &f.migration_url,
            &f.migration_identity,
            &f.owner,
            &first.candidate,
        )
        .await
        .unwrap();
        assert!(receipt.local_archive_readback_verified);
        assert_eq!(receipt.candidate, first.candidate);
        assert_eq!(
            receipt,
            archive_candidate(&f, epoch, session).await.unwrap()
        );
        assert_eq!(marker, f.row().await);
        assert_eq!(
            before,
            recovery::inspect_futures_demo_recovery(&f.runtime_url, &f.runtime_identity, &f.owner)
                .await
                .unwrap()
        );
        assert!(matches!(f.claim_writer().await, Err(Error::Recovery)));
        let snapshot: String = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT snapshot_text FROM {}.futures_demo_recovery_archive",
            f.schema
        )))
        .fetch_one(&mut f.admin)
        .await
        .unwrap();
        assert_eq!(
            format!("{:x}", Sha256::digest(snapshot.as_bytes())),
            receipt.candidate.snapshot_sha256
        );
        let value: serde_json::Value = serde_json::from_str(&snapshot).unwrap();
        assert_eq!(value["owner"]["phase"], "execution_unresolved");
        assert_eq!(value["baseline"]["session_id"], session.to_string());
        assert_eq!(value["orders"][0]["id"], open.id.0.to_string());
        assert_eq!(value["orders"][1]["id"], close.id.0.to_string());
        assert!(
            value["orders"][0]["terminal_delivery_seq"]
                .as_i64()
                .unwrap()
                > 0
        );
        let archived_fills = value["fills"].as_array().unwrap();
        for order in &before.orders {
            for fill in &order.fills {
                assert!(archived_fills.iter().any(|row| {
                    row["id"] == fill.fill.id.0.to_string()
                        && row["exchange_trade_id"]
                            .as_str()
                            .and_then(|id| id.parse::<i64>().ok())
                            == Some(fill.exchange_trade_id)
                        && row["delivery_seq"].as_i64().is_some_and(|n| n > 0)
                }));
            }
        }
        assert_eq!(
            preserve_local_archive(
                &f.migration_url,
                &f.migration_identity,
                &f.owner,
                &first.candidate
            )
            .await,
            Err(ArchiveError::Refused(Error::Recovery))
        );
        assert_eq!(
            receipt,
            archive_candidate(&f, epoch, session).await.unwrap()
        );
        f.cleanup().await;
    }

    #[tokio::test]
    #[ignore = "requires isolated PostgreSQL with role creation"]
    async fn local_archive_refuses_pending_wrong_marker_or_runtime_principal() {
        use apexes_core::{OrderStatus, Side};
        use recovery::archive::{ArchiveError, inspect_local_archive, preserve_local_archive};
        let mut f = Fixture::new().await;
        f.provision_oms().await;
        f.grant_writer().await;
        let mut lease = f.claim_writer().await.unwrap();
        lease
            .arm_with_startup_baseline(
                Decimal::from(250),
                Decimal::from(250),
                chrono::Utc::now().timestamp_millis(),
            )
            .await
            .unwrap();
        let epoch = lease.epoch();
        let session = lease.session_id();
        let order = pending_order(Side::Buy, false, 1);
        lease.prepare_oms_order(&order).await.unwrap();
        drop(lease);
        assert_eq!(
            archive_candidate(&f, epoch, session).await,
            Err(Error::Recovery)
        );
        let lock = recovery::TerminalRecoveryLock::acquire(
            &f.runtime_url,
            &f.runtime_identity,
            &f.owner,
            epoch,
            session,
        )
        .await
        .unwrap();
        lock.commit_terminal(
            &execution_batch(&order, 41, OrderStatus::Cancelled, 0, &[]),
            &recovery::TerminalRecoveryProjection {
                signed_quantity: Decimal::ZERO,
                realized_pnl_usdt: Decimal::ZERO,
                fees_usdt: Decimal::ZERO,
                missing_fill_count: 0,
                observed_wallet_usdt: Decimal::from(250),
            },
        )
        .await
        .unwrap();
        assert_eq!(
            archive_candidate(&f, epoch + 1, session).await,
            Err(Error::Recovery)
        );
        assert_eq!(
            archive_candidate(&f, epoch, Uuid::new_v4()).await,
            Err(Error::Recovery)
        );
        assert_eq!(
            inspect_local_archive(
                &f.runtime_url,
                &f.runtime_identity,
                &f.owner,
                epoch,
                session
            )
            .await,
            Err(Error::Role)
        );
        let candidate = archive_candidate(&f, epoch, session)
            .await
            .unwrap()
            .candidate;
        assert_eq!(
            preserve_local_archive(&f.runtime_url, &f.runtime_identity, &f.owner, &candidate).await,
            Err(ArchiveError::Refused(Error::Identity))
        );
        f.exec(format!(
            "UPDATE {}.orders SET updated_at=updated_at+interval '1 millisecond'",
            f.schema
        ))
        .await;
        assert_eq!(
            preserve_local_archive(
                &f.migration_url,
                &f.migration_identity,
                &f.owner,
                &candidate
            )
            .await,
            Err(ArchiveError::Refused(Error::Recovery))
        );
        assert!(
            !archive_candidate(&f, epoch, session)
                .await
                .unwrap()
                .local_archive_readback_verified
        );
        f.cleanup().await;
    }

    #[tokio::test]
    #[ignore = "requires isolated PostgreSQL with role creation"]
    async fn local_archive_refuses_tamper_and_excess_runtime_privilege() {
        use recovery::archive::preserve_local_archive;
        let mut f = Fixture::new().await;
        f.provision_oms().await;
        f.grant_writer().await;
        let mut lease = f.claim_writer().await.unwrap();
        lease
            .arm_with_startup_baseline(
                Decimal::from(250),
                Decimal::from(250),
                chrono::Utc::now().timestamp_millis(),
            )
            .await
            .unwrap();
        let epoch = lease.epoch();
        let session = lease.session_id();
        drop(lease);
        let candidate = archive_candidate(&f, epoch, session)
            .await
            .unwrap()
            .candidate;
        let receipt = preserve_local_archive(
            &f.migration_url,
            &f.migration_identity,
            &f.owner,
            &candidate,
        )
        .await
        .unwrap();
        assert!(receipt.local_archive_readback_verified);
        let mut runtime = PgConnection::connect(&f.runtime_url).await.unwrap();
        assert!(
            sqlx::query("SELECT snapshot_text FROM futures_demo_recovery_archive")
                .fetch_all(&mut runtime)
                .await
                .is_err()
        );
        assert!(
            sqlx::query("DELETE FROM futures_demo_recovery_archive")
                .execute(&mut runtime)
                .await
                .is_err()
        );
        drop(runtime);
        f.exec(format!(
            "GRANT SELECT ON {}.futures_demo_recovery_archive TO {}",
            f.schema, f.role
        ))
        .await;
        assert_eq!(
            recovery::inspect_futures_demo_recovery(&f.runtime_url, &f.runtime_identity, &f.owner)
                .await,
            Err(Error::Role)
        );
        assert_eq!(
            archive_candidate(&f, epoch, session).await,
            Err(Error::Role)
        );
        f.exec(format!(
            "REVOKE SELECT ON {}.futures_demo_recovery_archive FROM {}",
            f.schema, f.role
        ))
        .await;
        assert!(
            recovery::inspect_futures_demo_recovery(&f.runtime_url, &f.runtime_identity, &f.owner)
                .await
                .is_ok()
        );
        f.exec(format!(
            "UPDATE {}.futures_demo_recovery_archive SET snapshot_text='corrupted'",
            f.schema
        ))
        .await;
        assert_eq!(
            archive_candidate(&f, epoch, session).await,
            Err(Error::Recovery)
        );
        assert_eq!(f.row().await.phase, "execution_unresolved");
        f.cleanup().await;
    }

    #[tokio::test]
    #[ignore = "requires isolated PostgreSQL with role creation"]
    async fn local_archive_default_grants_refuse_atomically() {
        use recovery::archive::{ArchiveError, preserve_local_archive};
        let mut f = Fixture::new().await;
        f.provision_oms().await;
        f.grant_writer().await;
        let mut lease = f.claim_writer().await.unwrap();
        lease
            .arm_with_startup_baseline(
                Decimal::from(250),
                Decimal::from(250),
                chrono::Utc::now().timestamp_millis(),
            )
            .await
            .unwrap();
        let epoch = lease.epoch();
        let session = lease.session_id();
        drop(lease);
        let candidate = archive_candidate(&f, epoch, session)
            .await
            .unwrap()
            .candidate;
        f.exec(format!(
            "ALTER DEFAULT PRIVILEGES IN SCHEMA {} GRANT SELECT ON TABLES TO {}",
            f.schema, f.role
        ))
        .await;
        assert_eq!(
            preserve_local_archive(
                &f.migration_url,
                &f.migration_identity,
                &f.owner,
                &candidate
            )
            .await,
            Err(ArchiveError::Refused(Error::Role))
        );
        assert!(
            !archive_candidate(&f, epoch, session)
                .await
                .unwrap()
                .local_archive_readback_verified
        );
        let exists: bool = sqlx::query_scalar("SELECT pg_catalog.to_regclass($1) IS NOT NULL")
            .bind(format!("{}.futures_demo_recovery_archive", f.schema))
            .fetch_one(&mut f.admin)
            .await
            .unwrap();
        assert!(!exists);
        f.exec(format!(
            "ALTER DEFAULT PRIVILEGES IN SCHEMA {} REVOKE SELECT ON TABLES FROM {}",
            f.schema, f.role
        ))
        .await;
        assert!(
            preserve_local_archive(
                &f.migration_url,
                &f.migration_identity,
                &f.owner,
                &candidate
            )
            .await
            .unwrap()
            .local_archive_readback_verified
        );
        f.cleanup().await;
    }

    #[tokio::test]
    #[ignore = "requires isolated PostgreSQL with role creation"]
    async fn archived_audit_lock_requires_selected_archive_and_poison_on_drift() {
        use recovery::archive::{acquire_archived_audit, preserve_local_archive};
        let mut f = Fixture::new().await;
        f.provision_oms().await;
        f.grant_writer().await;
        let mut lease = f.claim_writer().await.unwrap();
        lease
            .arm_with_startup_baseline(
                Decimal::from(250),
                Decimal::from(250),
                chrono::Utc::now().timestamp_millis(),
            )
            .await
            .unwrap();
        let epoch = lease.epoch();
        let session = lease.session_id();
        drop(lease);
        let candidate = archive_candidate(&f, epoch, session)
            .await
            .unwrap()
            .candidate;
        assert!(matches!(
            acquire_archived_audit(
                &f.migration_url,
                &f.migration_identity,
                &f.owner,
                &candidate
            )
            .await,
            Err(Error::Recovery)
        ));
        preserve_local_archive(
            &f.migration_url,
            &f.migration_identity,
            &f.owner,
            &candidate,
        )
        .await
        .unwrap();
        let mut bad = candidate.clone();
        bad.snapshot_sha256 = "f".repeat(64);
        assert!(matches!(
            acquire_archived_audit(&f.migration_url, &f.migration_identity, &f.owner, &bad).await,
            Err(Error::Recovery)
        ));
        assert!(matches!(
            acquire_archived_audit(&f.runtime_url, &f.runtime_identity, &f.owner, &candidate).await,
            Err(Error::Identity)
        ));
        let original =
            recovery::inspect_futures_demo_recovery(&f.runtime_url, &f.runtime_identity, &f.owner)
                .await
                .unwrap();
        let mut guard = acquire_archived_audit(
            &f.migration_url,
            &f.migration_identity,
            &f.owner,
            &candidate,
        )
        .await
        .unwrap();
        assert_eq!(guard.evidence(), &original);
        assert!(matches!(f.claim_writer().await, Err(Error::Busy)));
        guard.verify_unchanged().await.unwrap();
        f.exec(format!(
            "UPDATE {}.futures_demo_recovery_archive SET snapshot_text='corrupted'",
            f.schema
        ))
        .await;
        assert_eq!(guard.verify_unchanged().await, Err(Error::Recovery));
        assert_eq!(guard.verify_unchanged().await, Err(Error::Lease));
        drop(guard);
        assert_eq!(f.row().await.phase, "execution_unresolved");
        assert_eq!(
            original,
            recovery::inspect_futures_demo_recovery(&f.runtime_url, &f.runtime_identity, &f.owner)
                .await
                .unwrap()
        );
        f.cleanup().await;
    }

    #[tokio::test]
    #[ignore = "requires isolated PostgreSQL with role creation"]
    async fn archived_audit_guard_refuses_changed_live_rows_and_archive_grants() {
        use recovery::archive::{acquire_archived_audit, preserve_local_archive};
        let mut f = Fixture::new().await;
        f.provision_oms().await;
        f.grant_writer().await;
        let mut lease = f.claim_writer().await.unwrap();
        lease
            .arm_with_startup_baseline(
                Decimal::from(250),
                Decimal::from(250),
                chrono::Utc::now().timestamp_millis(),
            )
            .await
            .unwrap();
        let epoch = lease.epoch();
        let session = lease.session_id();
        drop(lease);
        let candidate = archive_candidate(&f, epoch, session)
            .await
            .unwrap()
            .candidate;
        preserve_local_archive(
            &f.migration_url,
            &f.migration_identity,
            &f.owner,
            &candidate,
        )
        .await
        .unwrap();
        let mut guard = acquire_archived_audit(
            &f.migration_url,
            &f.migration_identity,
            &f.owner,
            &candidate,
        )
        .await
        .unwrap();
        f.exec(format!(
            "GRANT SELECT ON {}.futures_demo_recovery_archive TO {}",
            f.schema, f.role
        ))
        .await;
        assert_eq!(guard.verify_unchanged().await, Err(Error::Role));
        assert_eq!(guard.verify_unchanged().await, Err(Error::Lease));
        drop(guard);
        f.exec(format!(
            "REVOKE SELECT ON {}.futures_demo_recovery_archive FROM {}",
            f.schema, f.role
        ))
        .await;
        let mut guard = acquire_archived_audit(
            &f.migration_url,
            &f.migration_identity,
            &f.owner,
            &candidate,
        )
        .await
        .unwrap();
        f.exec(format!(
            "UPDATE {}.futures_demo_startup_baseline SET wallet_usdt=251,available_usdt=251",
            f.schema
        ))
        .await;
        assert_eq!(guard.verify_unchanged().await, Err(Error::Recovery));
        assert_eq!(guard.verify_unchanged().await, Err(Error::Lease));
        drop(guard);
        assert_eq!(f.row().await.phase, "execution_unresolved");
        f.cleanup().await;
    }

    fn finalization_projection(
        local: &recovery::RecoveryEvidence,
        candidate: &recovery::archive::ArchiveCandidate,
    ) -> recovery::archive::finalize::FreshFlatFinalization {
        let now = chrono::Utc::now().timestamp_millis();
        let wallet = local.startup_baseline.as_ref().unwrap().wallet_usdt + local.realized_pnl_usdt
            - local.fees_usdt;
        recovery::archive::finalize::FreshFlatFinalization {
            epoch: candidate.epoch,
            session_id: candidate.session_id,
            archive_sha256: candidate.snapshot_sha256.clone(),
            order_count: candidate.order_count,
            fill_count: candidate.fill_count,
            realized_pnl_usdt: local.realized_pnl_usdt,
            fees_usdt: local.fees_usdt,
            wallet_usdt: wallet,
            available_usdt: wallet,
            position_quantity: Decimal::ZERO,
            isolated_wallet: Decimal::ZERO,
            first_history_end_ms: now,
            repeat_income_first_end_ms: now + 1,
            repeat_history_end_ms: now + 2,
            final_account_observed_at_ms: now + 2,
            dedicated_account_confirmed: true,
        }
    }

    #[tokio::test]
    #[ignore = "requires isolated PostgreSQL with role creation"]
    async fn finalization_preserves_archive_and_sequences_and_allows_next_explicit_claim() {
        use apexes_core::{OrderStatus, Side};
        use recovery::archive::{
            finalize::{FinalizationLock, inspect_finalized_archive},
            preserve_local_archive,
        };
        let mut f = Fixture::new().await;
        f.provision_oms().await;
        f.grant_writer().await;
        let mut lease = f.claim_writer().await.unwrap();
        lease
            .arm_with_startup_baseline(
                Decimal::from(250),
                Decimal::from(250),
                chrono::Utc::now().timestamp_millis(),
            )
            .await
            .unwrap();
        let epoch = lease.epoch();
        let session = lease.session_id();
        let open = pending_order(Side::Buy, false, 2);
        lease.prepare_oms_order(&open).await.unwrap();
        let evidence = lease
            .read_oms_order_evidence(open.id)
            .await
            .unwrap()
            .unwrap();
        lease
            .commit_oms_execution(
                &evidence,
                &execution_batch(&open, 41, OrderStatus::Filled, 2, &[(1, 2, 0)]),
            )
            .await
            .unwrap();
        let mut close = pending_order(Side::Sell, true, 2);
        close.created_at += chrono::Duration::seconds(2);
        close.updated_at = close.created_at;
        lease.prepare_oms_order(&close).await.unwrap();
        let evidence = lease
            .read_oms_order_evidence(close.id)
            .await
            .unwrap()
            .unwrap();
        lease
            .commit_oms_execution(
                &evidence,
                &execution_batch(&close, 42, OrderStatus::Filled, 2, &[(2, 2, 3)]),
            )
            .await
            .unwrap();
        drop(lease);
        let candidate = archive_candidate(&f, epoch, session)
            .await
            .unwrap()
            .candidate;
        preserve_local_archive(
            &f.migration_url,
            &f.migration_identity,
            &f.owner,
            &candidate,
        )
        .await
        .unwrap();
        assert_eq!(
            inspect_finalized_archive(
                &f.migration_url,
                &f.migration_identity,
                &f.owner,
                &candidate
            )
            .await,
            Err(Error::Recovery)
        );
        let mut lock = FinalizationLock::acquire(
            &f.migration_url,
            &f.migration_identity,
            &f.owner,
            &candidate,
        )
        .await
        .unwrap();
        assert!(matches!(f.claim_writer().await, Err(Error::Busy)));
        let proof = finalization_projection(lock.audit_guard().evidence(), &candidate);
        let receipt = lock
            .commit_after_authenticated_flat_audit(&proof)
            .await
            .unwrap();
        assert_eq!(receipt.removed_orders, 2);
        assert_eq!(receipt.removed_fills, 2);
        assert!(receipt.delivery_sequences_unchanged);
        assert!(!receipt.evidence.resume_authorized);
        assert_eq!(receipt.evidence.idle_epoch, epoch);
        assert_eq!(
            receipt.evidence,
            inspect_finalized_archive(
                &f.migration_url,
                &f.migration_identity,
                &f.owner,
                &candidate
            )
            .await
            .unwrap()
        );
        let marker = f.row().await;
        assert_eq!(marker.phase, "idle");
        assert_eq!(marker.epoch, epoch);
        assert_eq!(marker.session_id, None);
        assert_eq!(
            preflight_futures_demo_runtime(&f.runtime_url, &f.runtime_identity, &f.owner)
                .await
                .unwrap()
                .observed_idle_epoch,
            epoch
        );
        assert!(matches!(
            FinalizationLock::acquire(
                &f.migration_url,
                &f.migration_identity,
                &f.owner,
                &candidate
            )
            .await,
            Err(Error::Recovery)
        ));
        // A new lease is a separate explicit operation. Old archive cannot
        // masquerade as readback for a replacement epoch.
        let next = f.claim_writer().await.unwrap();
        assert_eq!(next.epoch(), epoch + 1);
        assert!(matches!(
            inspect_finalized_archive(
                &f.migration_url,
                &f.migration_identity,
                &f.owner,
                &candidate
            )
            .await,
            Err(Error::Busy)
        ));
        drop(next);
        assert_eq!(
            inspect_finalized_archive(
                &f.migration_url,
                &f.migration_identity,
                &f.owner,
                &candidate
            )
            .await,
            Err(Error::Recovery)
        );
        f.cleanup().await;
    }

    #[tokio::test]
    #[ignore = "requires isolated PostgreSQL with role creation"]
    async fn finalization_refuses_stale_projection_and_preserves_original_owner() {
        use recovery::archive::{
            finalize::{FinalizationError, FinalizationLock},
            preserve_local_archive,
        };
        let mut f = Fixture::new().await;
        f.provision_oms().await;
        f.grant_writer().await;
        let mut lease = f.claim_writer().await.unwrap();
        lease
            .arm_with_startup_baseline(
                Decimal::from(250),
                Decimal::from(250),
                chrono::Utc::now().timestamp_millis(),
            )
            .await
            .unwrap();
        let epoch = lease.epoch();
        let session = lease.session_id();
        drop(lease);
        let original = f.row().await;
        let candidate = archive_candidate(&f, epoch, session)
            .await
            .unwrap()
            .candidate;
        preserve_local_archive(
            &f.migration_url,
            &f.migration_identity,
            &f.owner,
            &candidate,
        )
        .await
        .unwrap();
        for change in 0..13 {
            let mut lock = FinalizationLock::acquire(
                &f.migration_url,
                &f.migration_identity,
                &f.owner,
                &candidate,
            )
            .await
            .unwrap();
            let mut proof = finalization_projection(lock.audit_guard().evidence(), &candidate);
            match change {
                0 => proof.dedicated_account_confirmed = false,
                1 => proof.epoch += 1,
                2 => proof.session_id = Uuid::new_v4(),
                3 => proof.archive_sha256 = "f".repeat(64),
                4 => proof.wallet_usdt += Decimal::ONE,
                5 => proof.available_usdt -= Decimal::ONE,
                6 => proof.position_quantity = Decimal::ONE,
                7 => proof.isolated_wallet = Decimal::ONE,
                8 => proof.repeat_income_first_end_ms = proof.first_history_end_ms,
                9 => proof.final_account_observed_at_ms -= 60_000,
                10 => proof.final_account_observed_at_ms += 60_000,
                11 => proof.fill_count += 1,
                12 => proof.fees_usdt = Decimal::ONE,
                _ => unreachable!(),
            }
            assert_eq!(
                lock.commit_after_authenticated_flat_audit(&proof).await,
                Err(FinalizationError::Refused(Error::Recovery))
            );
            assert_eq!(f.row().await, original);
            assert!(
                archive_candidate(&f, epoch, session)
                    .await
                    .unwrap()
                    .local_archive_readback_verified
            );
        }
        assert!(matches!(f.claim_writer().await, Err(Error::Recovery)));
        f.cleanup().await;
    }

    #[tokio::test]
    #[ignore = "requires isolated PostgreSQL with role creation"]
    async fn finalization_refuses_cross_schema_delete_cascade_and_archive_drift() {
        use recovery::archive::{
            finalize::{FinalizationError, FinalizationLock},
            preserve_local_archive,
        };
        let mut f = Fixture::new().await;
        f.provision_oms().await;
        f.grant_writer().await;
        let mut lease = f.claim_writer().await.unwrap();
        lease
            .arm_with_startup_baseline(
                Decimal::from(250),
                Decimal::from(250),
                chrono::Utc::now().timestamp_millis(),
            )
            .await
            .unwrap();
        let epoch = lease.epoch();
        let session = lease.session_id();
        drop(lease);
        let candidate = archive_candidate(&f, epoch, session)
            .await
            .unwrap()
            .candidate;
        preserve_local_archive(
            &f.migration_url,
            &f.migration_identity,
            &f.owner,
            &candidate,
        )
        .await
        .unwrap();
        let before = f.row().await;
        let foreign = format!("external_{}", Uuid::new_v4().simple());
        f.exec(format!("CREATE SCHEMA {foreign}")).await;
        f.exec(format!(
            "CREATE TABLE {foreign}.dependency(id uuid REFERENCES {}.orders(id) ON DELETE CASCADE)",
            f.schema
        ))
        .await;
        let mut lock = FinalizationLock::acquire(
            &f.migration_url,
            &f.migration_identity,
            &f.owner,
            &candidate,
        )
        .await
        .unwrap();
        let proof = finalization_projection(lock.audit_guard().evidence(), &candidate);
        assert_eq!(
            lock.commit_after_authenticated_flat_audit(&proof).await,
            Err(FinalizationError::Refused(Error::Schema))
        );
        assert_eq!(f.row().await, before);
        f.exec(format!("DROP SCHEMA {foreign} CASCADE")).await;
        let mut lock = FinalizationLock::acquire(
            &f.migration_url,
            &f.migration_identity,
            &f.owner,
            &candidate,
        )
        .await
        .unwrap();
        let proof = finalization_projection(lock.audit_guard().evidence(), &candidate);
        f.exec(format!(
            "UPDATE {}.futures_demo_recovery_archive SET snapshot_text='corrupted'",
            f.schema
        ))
        .await;
        assert_eq!(
            lock.commit_after_authenticated_flat_audit(&proof).await,
            Err(FinalizationError::Refused(Error::Recovery))
        );
        assert_eq!(f.row().await, before);
        f.cleanup().await;
    }
}
