//! Immutable funding journal for the original owned USD-M demo session.
//! The caller must obtain authenticated income + account evidence. This
//! module independently checks it against the durable order/fill prefix;
//! it cannot adopt an external position, clear an owner or create orders.
use super::{recovery::RecoveryEvidence, *};
use apexes_core::Side;
use chrono::Utc;
use serde::{Deserialize, Serialize};

pub(super) const TABLE: &str = "futures_demo_v7_funding";
const MAX_PAYMENTS: usize = 1000;
const PERIOD_MS: i64 = 28_800_000;
pub(super) const DDL: &str = r"
CREATE TABLE futures_demo_v7_funding (
    sequence bigint PRIMARY KEY CHECK(sequence > 0),
    owner_sha256 text NOT NULL CHECK(owner_sha256 ~ '^[0-9a-f]{64}$'),
    epoch bigint NOT NULL CHECK(epoch > 0),
    session_id uuid NOT NULL CHECK(session_id <> '00000000-0000-0000-0000-000000000000'::uuid),
    transaction_id bigint NOT NULL UNIQUE CHECK(transaction_id > 0),
    settlement_ms bigint NOT NULL CHECK(settlement_ms > 0),
    observed_at_ms bigint NOT NULL CHECK(observed_at_ms >= settlement_ms),
    fill_count bigint NOT NULL CHECK(fill_count > 0),
    signed_position numeric NOT NULL CHECK(signed_position <> 0),
    amount_usdt numeric NOT NULL,
    wallet_before_usdt numeric NOT NULL CHECK(wallet_before_usdt >= 0),
    wallet_after_usdt numeric NOT NULL CHECK(wallet_after_usdt >= 0),
    CHECK(wallet_before_usdt + amount_usdt = wallet_after_usdt)
)";

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, sqlx::FromRow)]
#[serde(deny_unknown_fields)]
pub struct FundingRecord {
    pub sequence: i64,
    pub owner_sha256: String,
    pub epoch: i64,
    pub session_id: Uuid,
    pub transaction_id: i64,
    pub settlement_ms: i64,
    pub observed_at_ms: i64,
    pub fill_count: i64,
    pub signed_position: Decimal,
    pub amount_usdt: Decimal,
    pub wallet_before_usdt: Decimal,
    pub wallet_after_usdt: Decimal,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FundingProjection {
    pub signed_position: Decimal,
    pub funding_net_usdt: Decimal,
    pub wallet_usdt: Decimal,
}

fn add(a: Decimal, b: Decimal) -> Result<Decimal, Error> {
    a.checked_add(b)
        .filter(|v| v.checked_sub(a) == Some(b) && v.checked_sub(b) == Some(a))
        .ok_or(Error::Recovery)
}

#[derive(Debug, Clone, Copy)]
struct FillPoint {
    time: i64,
    signed: Decimal,
    pnl: Decimal,
    fee: Decimal,
}

fn project(
    baseline: &baseline::StartupBaseline,
    fills: &[FillPoint],
    records: &[FundingRecord],
) -> Result<FundingProjection, Error> {
    if records.len() > MAX_PAYMENTS || baseline.wallet_usdt <= Decimal::ZERO {
        return Err(Error::Recovery);
    }
    let mut position = Decimal::ZERO;
    let mut wallet = baseline.wallet_usdt;
    let mut funding = Decimal::ZERO;
    let mut cursor = 0usize;
    let mut prior_boundary = None;
    let mut prior_observed = baseline.observed_at_ms;
    let mut ids = std::collections::HashSet::new();
    for (i, record) in records.iter().enumerate() {
        if record.owner_sha256 != baseline.owner_sha256
            || record.epoch != baseline.epoch
            || record.session_id != baseline.session_id
            || record.sequence != i as i64 + 1
            || record.transaction_id <= 0
            || !ids.insert(record.transaction_id)
            || record.settlement_ms <= baseline.observed_at_ms
            || record.settlement_ms > i64::MAX - PERIOD_MS
            || record.observed_at_ms < record.settlement_ms
            || record.observed_at_ms < prior_observed
            || record.observed_at_ms > Utc::now().timestamp_millis().saturating_add(2000)
        {
            return Err(Error::Recovery);
        }
        let boundary = ((record.settlement_ms + PERIOD_MS / 2) / PERIOD_MS) * PERIOD_MS;
        if record.settlement_ms.abs_diff(boundary) > 2000
            || prior_boundary.is_some_and(|b| boundary <= b)
        {
            return Err(Error::Recovery);
        }
        let count = usize::try_from(record.fill_count).map_err(|_| Error::Recovery)?;
        if count < cursor || count > fills.len() || count == 0 {
            return Err(Error::Recovery);
        }
        // Every fill before this settlement must be present in the prefix.
        // No order or fill near settlement or between settlement and
        // observation can be silently assigned to either side.
        if fills[..count]
            .iter()
            .any(|f| f.time >= boundary.saturating_sub(2000))
            || fills[count..]
                .iter()
                .any(|f| f.time <= record.observed_at_ms.max(boundary.saturating_add(2000)))
        {
            return Err(Error::Recovery);
        }
        for fill in &fills[cursor..count] {
            position = add(position, fill.signed)?;
            wallet = add(add(wallet, fill.pnl)?, -fill.fee)?;
        }
        if position.is_zero()
            || position != record.signed_position
            || wallet != record.wallet_before_usdt
        {
            return Err(Error::Recovery);
        }
        wallet = add(wallet, record.amount_usdt)?;
        funding = add(funding, record.amount_usdt)?;
        if wallet != record.wallet_after_usdt || wallet < Decimal::ZERO {
            return Err(Error::Recovery);
        }
        cursor = count;
        prior_boundary = Some(boundary);
        prior_observed = record.observed_at_ms;
    }
    for fill in &fills[cursor..] {
        position = add(position, fill.signed)?;
        wallet = add(add(wallet, fill.pnl)?, -fill.fee)?;
    }
    if wallet < Decimal::ZERO {
        return Err(Error::Recovery);
    }
    Ok(FundingProjection {
        signed_position: position,
        funding_net_usdt: funding,
        wallet_usdt: wallet,
    })
}

/// Reconstruct funding-aware wallet from original durable evidence. No
/// exchange completeness or authorization to resume is inferred.
pub fn project_funding(evidence: &RecoveryEvidence) -> Result<FundingProjection, Error> {
    let baseline = evidence.startup_baseline.as_ref().ok_or(Error::Recovery)?;
    if evidence.phase != recovery::RecoveryPhase::ExecutionUnresolved
        || baseline.epoch != evidence.epoch
        || Some(baseline.session_id) != evidence.session_id
    {
        return Err(Error::Recovery);
    }
    let mut fills = Vec::new();
    for order in &evidence.orders {
        let sign = if order.order.side == Side::Buy {
            Decimal::ONE
        } else {
            -Decimal::ONE
        };
        for durable in &order.fills {
            let fill = &durable.fill;
            fills.push(FillPoint {
                time: fill.filled_at.timestamp_millis(),
                signed: sign * fill.quantity,
                pnl: durable.realized_pnl_usdt.ok_or(Error::Recovery)?,
                fee: fill.fee,
            });
        }
    }
    let p = project(baseline, &fills, &evidence.v7_funding)?;
    if p.signed_position != evidence.signed_quantity {
        return Err(Error::Recovery);
    }
    Ok(p)
}

pub(super) async fn present(conn: &mut PgConnection) -> Result<bool, Error> {
    sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname=current_schema() AND c.relname='futures_demo_v7_funding')")
        .fetch_one(conn).await.map_err(|_| Error::Schema)
}

pub(super) async fn verify_schema(conn: &mut PgConnection) -> Result<(), Error> {
    let ok:bool=sqlx::query_scalar(
        "SELECT c.relkind='r' AND c.relpersistence='p' AND c.relowner=n.nspowner AND NOT c.relrowsecurity AND NOT c.relforcerowsecurity
          AND (SELECT count(*) FROM pg_attribute a WHERE a.attrelid=c.oid AND a.attnum>0 AND NOT a.attisdropped)=12
          AND (SELECT count(*) FROM pg_attribute a WHERE a.attrelid=c.oid AND a.attnum>0 AND NOT a.attisdropped AND a.attnotnull
              AND (a.attname::text,a.atttypid::regtype::text) IN
              (('sequence','bigint'),('owner_sha256','text'),('epoch','bigint'),('session_id','uuid'),
               ('transaction_id','bigint'),('settlement_ms','bigint'),('observed_at_ms','bigint'),('fill_count','bigint'),
               ('signed_position','numeric'),('amount_usdt','numeric'),('wallet_before_usdt','numeric'),('wallet_after_usdt','numeric')))=12
          AND (SELECT count(*) FROM pg_constraint k WHERE k.conrelid=c.oid AND k.contype='p' AND k.convalidated AND k.conkey=ARRAY[1]::smallint[])=1
          AND (SELECT count(*) FROM pg_constraint k WHERE k.conrelid=c.oid AND k.contype='u' AND k.convalidated AND k.conkey=ARRAY[5]::smallint[])=1
          AND (SELECT count(*) FROM pg_constraint k WHERE k.conrelid=c.oid AND k.contype='c' AND k.convalidated)=12
          AND NOT EXISTS(SELECT 1 FROM pg_constraint k WHERE k.conrelid=c.oid AND k.contype NOT IN ('c','p','u','n'))
          AND NOT EXISTS(SELECT 1 FROM pg_inherits i WHERE i.inhrelid=c.oid OR i.inhparent=c.oid)
          AND NOT EXISTS(SELECT 1 FROM pg_trigger t WHERE t.tgrelid=c.oid)
          AND NOT EXISTS(SELECT 1 FROM pg_rewrite r WHERE r.ev_class=c.oid)
         FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
         WHERE n.nspname=current_schema() AND c.relname='futures_demo_v7_funding'")
        .fetch_one(conn).await.map_err(|_|Error::Schema)?;
    if !ok {
        return Err(Error::Schema);
    }
    Ok(())
}

pub(super) async fn verify_role(conn: &mut PgConnection, writer: bool) -> Result<(), Error> {
    let ok:bool=sqlx::query_scalar(
        "SELECT NOT pg_has_role(current_user,c.relowner,'MEMBER')
          AND has_table_privilege(current_user,c.oid,'SELECT')
          AND NOT has_table_privilege(current_user,c.oid,'SELECT WITH GRANT OPTION')
          AND NOT has_table_privilege(current_user,c.oid,'INSERT,UPDATE,DELETE,TRUNCATE,REFERENCES,TRIGGER')
          AND NOT has_any_column_privilege(current_user,c.oid,'UPDATE,REFERENCES')
          AND (SELECT bool_and(has_column_privilege(current_user,c.oid,a.attname,'INSERT')=$1
              AND NOT has_column_privilege(current_user,c.oid,a.attname,'INSERT WITH GRANT OPTION'))
              FROM pg_attribute a WHERE a.attrelid=c.oid AND a.attnum>0 AND NOT a.attisdropped)
         FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
         WHERE n.nspname=current_schema() AND c.relname='futures_demo_v7_funding'")
        .bind(writer).fetch_one(conn).await.map_err(|_|Error::Role)?;
    if !ok {
        return Err(Error::Role);
    }
    Ok(())
}

pub(super) async fn read(conn: &mut PgConnection) -> Result<Vec<FundingRecord>, Error> {
    if !present(conn).await? {
        return Ok(Vec::new());
    }
    let rows: Vec<FundingRecord> = sqlx::query_as(
        "SELECT sequence,owner_sha256,epoch,session_id,transaction_id,settlement_ms,observed_at_ms,
                fill_count,signed_position,amount_usdt,wallet_before_usdt,wallet_after_usdt
         FROM futures_demo_v7_funding ORDER BY sequence LIMIT $1",
    )
    .bind((MAX_PAYMENTS + 1) as i64)
    .fetch_all(conn)
    .await
    .map_err(|_| Error::Recovery)?;
    if rows.len() > MAX_PAYMENTS {
        return Err(Error::Recovery);
    }
    Ok(rows)
}

impl FuturesDemoOwnershipLease {
    /// The opt-in journal must be provisioned before the initial claim is used.
    pub async fn v7_journal_available(&mut self) -> Result<bool, Error> {
        self.verify().await?;
        present(&mut self.conn).await
    }

    /// Inspect the complete owned durable prefix while retaining the
    /// original writer lock. No read can become submission authority.
    pub async fn v7_settlement_evidence(&mut self) -> Result<RecoveryEvidence, Error> {
        if self.poisoned || !self.is_oms_writer() {
            return Err(Error::Transition);
        }
        self.poisoned = true;
        let result = tokio::time::timeout(Duration::from_secs(30), async {
            self.verify_inner().await?;
            if !present(&mut self.conn).await? {
                return Err(Error::Schema);
            }
            let evidence = recovery::sample(&mut self.conn, &self.owner).await?;
            if evidence.pending_order.is_some() {
                return Err(Error::Recovery);
            }
            if self.phase == FuturesDemoOwnershipPhase::Observing {
                if evidence.startup_baseline.is_some()
                    || !evidence.orders.is_empty()
                    || !evidence.v7_funding.is_empty()
                {
                    return Err(Error::Recovery);
                }
            } else {
                project_funding(&evidence)?;
            }
            self.verify_inner().await?;
            Ok(evidence)
        })
        .await
        .map_err(|_| Error::Storage)?;
        if result.is_ok() {
            self.poisoned = false;
        }
        result
    }

    /// Persist a single authenticated payment at a verified quiet seam.
    /// The prior evidence and wallet must match the exact durable prefix.
    /// A failure/cancellation poisons the lease; no duplicate retry.
    pub async fn commit_v7_funding(
        &mut self,
        prior: &RecoveryEvidence,
        record: FundingRecord,
    ) -> Result<FundingProjection, Error> {
        if self.poisoned
            || !self.is_oms_writer()
            || self.phase != FuturesDemoOwnershipPhase::ExecutionUnresolved
        {
            return Err(Error::Transition);
        }
        self.poisoned = true;
        let result=tokio::time::timeout(Duration::from_secs(30),async {
            self.verify_inner().await?;
            let mut tx=self.conn.begin().await.map_err(|_|Error::Storage)?;
            sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ").execute(&mut *tx).await.map_err(|_|Error::Storage)?;
            let mut evidence=recovery::sample_in(&mut tx,&self.owner).await?;
            if &evidence!=prior || evidence.pending_order.is_some()
                || record.fill_count != evidence.orders.iter().map(|o|o.fills.len() as i64).sum::<i64>()
            { return Err(Error::Recovery); }
            let old=project_funding(&evidence)?;
            if old.wallet_usdt!=record.wallet_before_usdt || old.signed_position!=record.signed_position {
                return Err(Error::Recovery);
            }
            evidence.v7_funding.push(record.clone());
            let next=project_funding(&evidence)?;
            if next.wallet_usdt!=record.wallet_after_usdt { return Err(Error::Recovery); }
            sqlx::query("INSERT INTO futures_demo_v7_funding(sequence,owner_sha256,epoch,session_id,transaction_id,
                settlement_ms,observed_at_ms,fill_count,signed_position,amount_usdt,wallet_before_usdt,wallet_after_usdt)
                VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12)")
                .bind(record.sequence).bind(&record.owner_sha256).bind(record.epoch).bind(record.session_id)
                .bind(record.transaction_id).bind(record.settlement_ms).bind(record.observed_at_ms)
                .bind(record.fill_count).bind(record.signed_position).bind(record.amount_usdt)
                .bind(record.wallet_before_usdt).bind(record.wallet_after_usdt)
                .execute(&mut *tx).await.map_err(|_|Error::Storage)?;
            if recovery::sample_in(&mut tx,&self.owner).await? != evidence { return Err(Error::Recovery); }
            tx.commit().await.map_err(|_|Error::Storage)?;
            self.verify_inner().await?;
            Ok(next)
        }).await.map_err(|_|Error::Storage)?;
        if result.is_ok() {
            self.poisoned = false;
        }
        result
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;
    const B: i64 = 1_700_000_000_000 / PERIOD_MS * PERIOD_MS;
    fn base() -> baseline::StartupBaseline {
        baseline::StartupBaseline {
            owner_sha256: "a".repeat(64),
            epoch: 1,
            session_id: Uuid::new_v4(),
            wallet_usdt: dec!(200),
            available_usdt: dec!(200),
            observed_at_ms: B - 20_000,
        }
    }
    fn payment(b: &baseline::StartupBaseline) -> FundingRecord {
        FundingRecord {
            sequence: 1,
            owner_sha256: b.owner_sha256.clone(),
            epoch: b.epoch,
            session_id: b.session_id,
            transaction_id: 1,
            settlement_ms: B,
            observed_at_ms: B + 5000,
            fill_count: 1,
            signed_position: dec!(0.001),
            amount_usdt: dec!(-0.03),
            wallet_before_usdt: dec!(199.9),
            wallet_after_usdt: dec!(199.87),
        }
    }
    fn fills() -> Vec<FillPoint> {
        vec![
            FillPoint {
                time: B - 10_000,
                signed: dec!(0.001),
                pnl: Decimal::ZERO,
                fee: dec!(0.1),
            },
            FillPoint {
                time: B + 10_000,
                signed: dec!(-0.001),
                pnl: dec!(0.5),
                fee: dec!(0.1),
            },
        ]
    }
    #[test]
    fn funding_reconstructs_exact_wallet_and_position_across_later_close() {
        let b = base();
        let p = payment(&b);
        let result = project(&b, &fills(), &[p]).unwrap();
        assert_eq!(result.signed_position, Decimal::ZERO);
        assert_eq!(result.funding_net_usdt, dec!(-0.03));
        assert_eq!(result.wallet_usdt, dec!(200.27));
    }
    #[test]
    fn refuses_wrong_owner_replay_wallet_and_ambiguous_fill_order() {
        let b = base();
        let p = payment(&b);
        for bad in [
            FundingRecord {
                epoch: 2,
                ..p.clone()
            },
            FundingRecord {
                session_id: Uuid::new_v4(),
                ..p.clone()
            },
            FundingRecord {
                sequence: 2,
                ..p.clone()
            },
            FundingRecord {
                signed_position: dec!(-0.001),
                ..p.clone()
            },
            FundingRecord {
                wallet_after_usdt: dec!(199.88),
                ..p.clone()
            },
            FundingRecord {
                fill_count: 2,
                ..p.clone()
            },
        ] {
            assert_eq!(project(&b, &fills(), &[bad]), Err(Error::Recovery));
        }
        assert_eq!(
            project(&b, &fills(), &[p.clone(), p.clone()]),
            Err(Error::Recovery)
        );
        let mut f = fills();
        f[0].time = B - 1000;
        assert_eq!(
            project(&b, &f, std::slice::from_ref(&p)),
            Err(Error::Recovery)
        );
        let mut f = fills();
        f[1].time = B + 3000;
        assert_eq!(project(&b, &f, &[p]), Err(Error::Recovery));
    }
}
