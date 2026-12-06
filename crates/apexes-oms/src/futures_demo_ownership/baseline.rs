//! Immutable flat-start wallet evidence. The record belongs to exactly
//! one unresolved owner epoch. It is not a recovery authorization.
use super::*;
use chrono::Utc;

pub(super) const BASELINE_TABLE: &str = "futures_demo_startup_baseline";
pub(super) const BASELINE_DDL: &str = r"
CREATE TABLE futures_demo_startup_baseline (
    singleton boolean PRIMARY KEY CHECK(singleton),
    owner_sha256 text NOT NULL CHECK(owner_sha256 ~ '^[0-9a-f]{64}$'),
    epoch bigint NOT NULL CHECK(epoch > 0),
    session_id uuid NOT NULL CHECK(session_id <> '00000000-0000-0000-0000-000000000000'::uuid),
    wallet_usdt numeric NOT NULL CHECK(wallet_usdt > 0),
    available_usdt numeric NOT NULL CHECK(available_usdt >= 0 AND available_usdt <= wallet_usdt),
    observed_at_ms bigint NOT NULL CHECK(observed_at_ms > 0)
)";
#[cfg(test)]
pub(super) const INSERT_COLUMNS: &str =
    "singleton,owner_sha256,epoch,session_id,wallet_usdt,available_usdt,observed_at_ms";

#[derive(Debug, Clone, PartialEq, Eq, sqlx::FromRow)]
pub struct StartupBaseline {
    pub owner_sha256: String,
    pub epoch: i64,
    pub session_id: Uuid,
    pub wallet_usdt: Decimal,
    pub available_usdt: Decimal,
    /// Local completion time of the owned flat observation, not an
    /// exchange sequence or a proof of account history completeness.
    pub observed_at_ms: i64,
}

fn valid_amounts(
    owner: &FuturesDemoOwner,
    wallet: Decimal,
    available: Decimal,
    observed: i64,
) -> bool {
    wallet > Decimal::ZERO
        && available >= owner.minimum_available_usdt
        && available <= wallet
        && observed > 0
        && observed <= Utc::now().timestamp_millis().saturating_add(2000)
        && chrono::DateTime::from_timestamp_millis(observed).is_some()
}

pub(super) async fn present(conn: &mut PgConnection) -> Result<bool, Error> {
    sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname=pg_catalog.current_schema() AND c.relname='futures_demo_startup_baseline')")
        .fetch_one(conn).await.map_err(|_|Error::Schema)
}

pub(super) async fn verify_schema(conn: &mut PgConnection) -> Result<(), Error> {
    let ok:bool=sqlx::query_scalar(
        "SELECT c.relkind='r' AND c.relpersistence='p' AND NOT c.relrowsecurity AND NOT c.relforcerowsecurity
         AND (SELECT count(*) FROM pg_catalog.pg_attribute a WHERE a.attrelid=c.oid AND a.attnum>0 AND NOT a.attisdropped)=7
         AND (SELECT count(*) FROM pg_catalog.pg_attribute a WHERE a.attrelid=c.oid AND a.attnum>0 AND NOT a.attisdropped AND a.attnotnull
              AND (a.attname::text,a.atttypid::regtype::text) IN
              (('singleton','boolean'),('owner_sha256','text'),('epoch','bigint'),('session_id','uuid'),
               ('wallet_usdt','numeric'),('available_usdt','numeric'),('observed_at_ms','bigint')))=7
         AND (SELECT count(*) FROM pg_catalog.pg_constraint k WHERE k.conrelid=c.oid AND k.contype='p'
              AND k.convalidated AND k.conkey=ARRAY[1]::smallint[])=1
         AND (SELECT count(*) FROM pg_catalog.pg_constraint k WHERE k.conrelid=c.oid AND k.contype='c' AND k.convalidated)=7
         AND NOT EXISTS(SELECT 1 FROM pg_catalog.pg_trigger t WHERE t.tgrelid=c.oid AND NOT t.tgisinternal)
         AND NOT EXISTS(SELECT 1 FROM pg_catalog.pg_rewrite r WHERE r.ev_class=c.oid)
         FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace
         WHERE n.nspname=pg_catalog.current_schema() AND c.relname='futures_demo_startup_baseline'")
        .fetch_one(conn).await.map_err(|_|Error::Schema)?;
    if !ok {
        return Err(Error::Schema);
    }
    Ok(())
}

pub(super) async fn verify_role(conn: &mut PgConnection, writer: bool) -> Result<(), Error> {
    let ok:bool=sqlx::query_scalar(
        "SELECT NOT pg_catalog.pg_has_role(current_user,c.relowner,'MEMBER')
         AND pg_catalog.has_table_privilege(current_user,c.oid,'SELECT')
         AND NOT pg_catalog.has_table_privilege(current_user,c.oid,'INSERT,UPDATE,DELETE,TRUNCATE,REFERENCES,TRIGGER')
         AND NOT pg_catalog.has_any_column_privilege(current_user,c.oid,'UPDATE,REFERENCES')
         AND (SELECT count(*) FROM pg_catalog.pg_attribute a WHERE a.attrelid=c.oid AND a.attnum>0 AND NOT a.attisdropped
              AND pg_catalog.has_column_privilege(current_user,c.oid,a.attnum,'INSERT'))=CASE WHEN $1 THEN 7 ELSE 0 END
         FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace
         WHERE n.nspname=pg_catalog.current_schema() AND c.relname='futures_demo_startup_baseline'")
        .bind(writer).fetch_one(conn).await.map_err(|_|Error::Role)?;
    if !ok {
        return Err(Error::Role);
    }
    Ok(())
}

pub(super) async fn read(
    conn: &mut PgConnection,
    owner: &FuturesDemoOwner,
    row: &OwnerRow,
) -> Result<Option<StartupBaseline>, Error> {
    if !present(conn).await? {
        return Ok(None);
    }
    let records:Vec<StartupBaseline>=sqlx::query_as(
        "SELECT owner_sha256,epoch,session_id,wallet_usdt,available_usdt,observed_at_ms FROM futures_demo_startup_baseline LIMIT 2")
        .fetch_all(conn).await.map_err(|_|Error::Recovery)?;
    match records.as_slice() {
        [] => Ok(None),
        [b] if row.phase == "execution_unresolved"
            && b.owner_sha256 == owner.digest()
            && b.epoch == row.epoch
            && Some(b.session_id) == row.session_id
            && valid_amounts(owner, b.wallet_usdt, b.available_usdt, b.observed_at_ms) =>
        {
            Ok(Some(b.clone()))
        }
        _ => Err(Error::Recovery),
    }
}

impl FuturesDemoOwnershipLease {
    /// Legacy combined schemas remain inspectable, but cannot start the
    /// dispatch session without an immutable baseline relation.
    pub async fn supports_startup_baseline(&mut self) -> Result<bool, Error> {
        self.verify().await?;
        if self.schema_mode != SchemaMode::OwnedOmsWriter {
            return Ok(false);
        }
        present(&mut self.conn).await
    }

    /// Record the original owned flat wallet and arm in one transaction.
    /// Neither a caller's proposed value nor a successful write is an
    /// exchange authorization; the gateway owns the observation seam.
    pub async fn arm_with_startup_baseline(
        &mut self,
        wallet_usdt: Decimal,
        available_usdt: Decimal,
        observed_at_ms: i64,
    ) -> Result<(), Error> {
        if self.phase != FuturesDemoOwnershipPhase::Observing
            || self.schema_mode != SchemaMode::OwnedOmsWriter
            || self.startup_baseline.is_some()
            || !valid_amounts(&self.owner, wallet_usdt, available_usdt, observed_at_ms)
        {
            return Err(Error::Transition);
        }
        self.verify().await?;
        self.poisoned = true;
        let result=tokio::time::timeout(TIMEOUT,async{
            if !present(&mut self.conn).await?{return Err(Error::Schema);}
            let b=StartupBaseline{owner_sha256:self.owner.digest(),epoch:self.epoch,session_id:self.session_id,
                wallet_usdt,available_usdt,observed_at_ms};
            let mut tx=self.conn.begin().await.map_err(|_|Error::Storage)?;
            let inserted=sqlx::query(
                "INSERT INTO futures_demo_startup_baseline(singleton,owner_sha256,epoch,session_id,wallet_usdt,available_usdt,observed_at_ms)
                 VALUES(TRUE,$1,$2,$3,$4,$5,$6)")
                .bind(&b.owner_sha256).bind(b.epoch).bind(b.session_id).bind(b.wallet_usdt).bind(b.available_usdt).bind(b.observed_at_ms)
                .execute(&mut *tx).await.map_err(|_|Error::Storage)?;
            if inserted.rows_affected()!=1{return Err(Error::Lease);}
            let updated=sqlx::query(
                "UPDATE futures_demo_owner SET phase='execution_unresolved'
                 WHERE singleton AND owner_sha256=$1 AND epoch=$2 AND session_id=$3 AND phase='observing'")
                .bind(&b.owner_sha256).bind(b.epoch).bind(b.session_id).execute(&mut *tx).await.map_err(|_|Error::Storage)?;
            if updated.rows_affected()!=1{return Err(Error::Lease);}
            tx.commit().await.map_err(|_|Error::Storage)?;
            self.phase=FuturesDemoOwnershipPhase::ExecutionUnresolved;
            self.startup_baseline=Some(b);
            self.verify_inner().await
        }).await.map_err(|_|Error::Lease)?;
        if result.is_ok() {
            self.poisoned = false;
        }
        result
    }
}
