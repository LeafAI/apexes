//! Offline durable recovery evidence under the canonical exclusive lock.
//! Inspection never claims a replacement session or changes owner state.
use super::*;
use crate::{SubmissionState, store::futures_demo_order_evidence::read_order_evidence_in};
use apexes_core::{OrderStatus, Side};
use std::collections::HashSet;

const MAX_ORDERS: usize = 1000;
const MAX_FILLS: usize = 10_000;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RecoveryPhase {
    Idle,
    Observing,
    ExecutionUnresolved,
}

#[derive(Debug, Clone, PartialEq)]
pub struct RecoveryEvidence {
    pub phase: RecoveryPhase,
    pub startup_baseline: Option<baseline::StartupBaseline>,
    pub epoch: i64,
    pub session_id: Option<Uuid>,
    pub orders: Vec<FuturesDemoOrderEvidence>,
    pub signed_quantity: Decimal,
    pub realized_pnl_usdt: Decimal,
    pub fees_usdt: Decimal,
    /// Even a flat terminal journal is not evidence of a flat exchange.
    pub pending_order: Option<OrderId>,
}

fn phase(row: &OwnerRow) -> Result<RecoveryPhase, Error> {
    match row.phase.as_str() {
        "idle" => Ok(RecoveryPhase::Idle),
        "observing" => Ok(RecoveryPhase::Observing),
        "execution_unresolved" => Ok(RecoveryPhase::ExecutionUnresolved),
        _ => Err(Error::Recovery),
    }
}

fn project(
    row: &OwnerRow,
    orders: Vec<FuturesDemoOrderEvidence>,
) -> Result<RecoveryEvidence, Error> {
    let phase = phase(row)?;
    if phase != RecoveryPhase::ExecutionUnresolved && !orders.is_empty() {
        return Err(Error::Recovery);
    }
    if orders.len() > MAX_ORDERS {
        return Err(Error::Recovery);
    }
    let mut ids = HashSet::new();
    let mut exchanges = HashSet::new();
    let mut fill_ids = HashSet::new();
    let mut last_trade = None;
    let mut last_time = None;
    let mut last_order = None;
    let mut position = Decimal::ZERO;
    let mut pnl = Decimal::ZERO;
    let mut fees = Decimal::ZERO;
    let mut pending = None;
    for evidence in &orders {
        let order = &evidence.order;
        if !ids.insert(order.id)
            || pending.is_some()
            || last_order.is_some_and(|at: i64| {
                order.created_at.timestamp_millis() < at.saturating_sub(2000)
            })
        {
            return Err(Error::Recovery);
        }
        last_order = Some(order.updated_at.timestamp_millis());
        if order
            .exchange_order_id
            .as_ref()
            .is_some_and(|id| !exchanges.insert(id.clone()))
        {
            return Err(Error::Recovery);
        }
        let terminal = matches!(order.status, OrderStatus::Filled | OrderStatus::Cancelled);
        if terminal && evidence.submission != SubmissionState::Accepted {
            return Err(Error::Recovery);
        }
        if !terminal {
            pending = Some(order.id);
        }
        // A prepared reducing order may have no fills yet, but its entire
        // quantity must have been covered by the prior committed position.
        let opposite = (position > Decimal::ZERO && order.side == Side::Sell)
            || (position < Decimal::ZERO && order.side == Side::Buy);
        if (order.reduce_only && (!opposite || order.quantity > position.abs()))
            || (!order.reduce_only && opposite)
        {
            return Err(Error::Recovery);
        }
        for durable in &evidence.fills {
            let f = &durable.fill;
            let realized = durable.realized_pnl_usdt.ok_or(Error::Recovery)?;
            if !fill_ids.insert(f.id)
                || fill_ids.len() > MAX_FILLS
                || last_trade.is_some_and(|id| durable.exchange_trade_id <= id)
                || last_time.is_some_and(|at| f.filled_at < at)
                || f.filled_at.timestamp_millis()
                    > order.updated_at.timestamp_millis().saturating_add(2000)
                || (!order.reduce_only && !realized.is_zero())
                || order.price.is_some_and(|price| match order.side {
                    Side::Buy => f.price > price,
                    Side::Sell => f.price < price,
                })
            {
                return Err(Error::Recovery);
            }
            let signed = if order.side == Side::Buy {
                f.quantity
            } else {
                -f.quantity
            };
            if order.reduce_only && f.quantity > position.abs() {
                return Err(Error::Recovery);
            }
            position = position.checked_add(signed).ok_or(Error::Recovery)?;
            pnl = pnl.checked_add(realized).ok_or(Error::Recovery)?;
            fees = fees.checked_add(f.fee).ok_or(Error::Recovery)?;
            last_trade = Some(durable.exchange_trade_id);
            last_time = Some(f.filled_at);
        }
    }
    Ok(RecoveryEvidence {
        phase,
        startup_baseline: None,
        epoch: row.epoch,
        session_id: row.session_id,
        orders,
        signed_quantity: position,
        realized_pnl_usdt: pnl,
        fees_usdt: fees,
        pending_order: pending,
    })
}

async fn sample(
    conn: &mut PgConnection,
    owner: &FuturesDemoOwner,
) -> Result<RecoveryEvidence, Error> {
    let mut tx = conn.begin().await.map_err(|_| Error::Storage)?;
    sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        .execute(&mut *tx)
        .await
        .map_err(|_| Error::Storage)?;
    let row = owner_row(&mut tx, owner).await?;
    verify_oms_scope(&mut tx, owner, false).await?;
    // Serial execution assigns a terminal sequence before the next order.
    // A pending order sorts last; duplicate/missing sequences are refused.
    let rows:Vec<(Uuid,Option<i64>)>=sqlx::query_as(
        "SELECT id,terminal_delivery_seq FROM orders ORDER BY terminal_delivery_seq NULLS LAST,id LIMIT $1")
        .bind((MAX_ORDERS+1) as i64).fetch_all(&mut *tx).await.map_err(|_|Error::Recovery)?;
    if rows.len() > MAX_ORDERS {
        return Err(Error::Recovery);
    }
    let count: i64 = sqlx::query_scalar("SELECT count(*) FROM (SELECT 1 FROM fills LIMIT $1) f")
        .bind((MAX_FILLS + 1) as i64)
        .fetch_one(&mut *tx)
        .await
        .map_err(|_| Error::Storage)?;
    if count > MAX_FILLS as i64 {
        return Err(Error::Recovery);
    }
    let mut orders = Vec::with_capacity(rows.len());
    let mut previous = None;
    let mut fill_count = 0usize;
    for (id, sequence) in rows {
        let evidence = read_order_evidence_in(
            &mut tx,
            OrderId(id),
            &owner.symbol,
            owner.leverage,
            owner.margin_mode,
        )
        .await
        .map_err(|_| Error::Recovery)?
        .ok_or(Error::Recovery)?;
        let terminal = matches!(
            evidence.order.status,
            OrderStatus::Filled | OrderStatus::Cancelled
        );
        if terminal != sequence.is_some()
            || sequence.is_some_and(|n| n <= 0 || previous.is_some_and(|p| n <= p))
        {
            return Err(Error::Recovery);
        }
        if sequence.is_some() {
            previous = sequence;
        }
        fill_count += evidence.fills.len();
        orders.push(evidence);
    }
    if fill_count as i64 != count {
        return Err(Error::Recovery);
    }
    let mut evidence = project(&row, orders)?;
    evidence.startup_baseline = baseline::read(&mut tx, owner, &row).await?;
    tx.commit().await.map_err(|_| Error::Storage)?;
    Ok(evidence)
}

/// Non-cloneable read-only guard. Holding it prevents another cooperating
/// owner from claiming the canonical schema during an external audit.
/// It cannot change the marker or promote itself to an execution lease.
pub struct RecoveryAuditLock {
    conn: PgConnection,
    owner: FuturesDemoOwner,
    expected: ConnectedDatabaseIdentity,
    evidence: RecoveryEvidence,
    poisoned: bool,
}

async fn verify_context(
    conn: &mut PgConnection,
    expected: &ConnectedDatabaseIdentity,
    owner: &FuturesDemoOwner,
) -> Result<(), Error> {
    verify_database(conn, expected, owner).await?;
    verify_lock(conn).await?;
    verify_schema_mode(conn, SchemaMode::OwnedOmsWriter).await?;
    verify_runtime_role(conn).await?;
    verify_oms_role(conn, SchemaMode::OwnedOmsWriter).await
}

impl RecoveryAuditLock {
    pub async fn acquire(
        url: &str,
        expected: &ConnectedDatabaseIdentity,
        owner: &FuturesDemoOwner,
    ) -> Result<Self, Error> {
        tokio::time::timeout(Duration::from_secs(30), async {
            let mut conn = connected(url, expected, owner).await?;
            try_lock(&mut conn, false).await?;
            verify_context(&mut conn, expected, owner).await?;
            let first = sample(&mut conn, owner).await?;
            let second = sample(&mut conn, owner).await?;
            if first != second {
                return Err(Error::Recovery);
            }
            let mut guard = Self {
                conn,
                owner: owner.clone(),
                expected: expected.clone(),
                evidence: second,
                poisoned: false,
            };
            guard.verify_unchanged().await?;
            Ok(guard)
        })
        .await
        .map_err(|_| Error::Storage)?
    }

    pub fn owner(&self) -> &FuturesDemoOwner {
        &self.owner
    }
    pub fn evidence(&self) -> &RecoveryEvidence {
        &self.evidence
    }

    /// Recheck the entire durable prefix and original owner marker, not
    /// just the existence of the advisory lock. A canceled/failed check
    /// permanently invalidates this guard.
    pub async fn verify_unchanged(&mut self) -> Result<(), Error> {
        if self.poisoned {
            return Err(Error::Lease);
        }
        self.poisoned = true;
        let result = tokio::time::timeout(Duration::from_secs(30), async {
            verify_context(&mut self.conn, &self.expected, &self.owner).await?;
            let after = sample(&mut self.conn, &self.owner).await?;
            if after != self.evidence {
                return Err(Error::Recovery);
            }
            verify_context(&mut self.conn, &self.expected, &self.owner).await?;
            let row = owner_row(&mut self.conn, &self.owner).await?;
            if phase(&row)? != after.phase
                || row.epoch != after.epoch
                || row.session_id != after.session_id
            {
                return Err(Error::Recovery);
            }
            Ok(())
        })
        .await
        .map_err(|_| Error::Storage)?;
        if result.is_ok() {
            self.poisoned = false;
        }
        result
    }
}

/// Read matching durable snapshots under the canonical lock. No DML.
pub async fn inspect_futures_demo_recovery(
    url: &str,
    expected: &ConnectedDatabaseIdentity,
    owner: &FuturesDemoOwner,
) -> Result<RecoveryEvidence, Error> {
    let guard = RecoveryAuditLock::acquire(url, expected, owner).await?;
    Ok(guard.evidence)
}
