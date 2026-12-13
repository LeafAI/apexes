//! Offline durable recovery evidence under the canonical exclusive lock.
//! Inspection never claims a replacement session or changes owner state.
use super::*;
use crate::{SubmissionState, store::futures_demo_order_evidence::read_order_evidence_in};
use apexes_core::{OrderStatus, Side};
use std::collections::HashSet;

pub mod archive;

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
    pub v7_funding: Vec<v7_funding::FundingRecord>,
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
        v7_funding: Vec::new(),
        pending_order: pending,
    })
}

pub(super) async fn sample(
    conn: &mut PgConnection,
    owner: &FuturesDemoOwner,
) -> Result<RecoveryEvidence, Error> {
    let mut tx = conn.begin().await.map_err(|_| Error::Storage)?;
    sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        .execute(&mut *tx)
        .await
        .map_err(|_| Error::Storage)?;
    let evidence = sample_in(&mut tx, owner).await?;
    tx.commit().await.map_err(|_| Error::Storage)?;
    Ok(evidence)
}

/// Reconstruct the entire journal within an existing transaction snapshot.
pub(super) async fn sample_in(
    conn: &mut PgConnection,
    owner: &FuturesDemoOwner,
) -> Result<RecoveryEvidence, Error> {
    let row = owner_row(&mut *conn, owner).await?;
    verify_oms_scope(&mut *conn, owner, false).await?;
    // Serial execution assigns a terminal sequence before the next order.
    // A pending order sorts last; duplicate/missing sequences are refused.
    let rows:Vec<(Uuid,Option<i64>)>=sqlx::query_as(
        "SELECT id,terminal_delivery_seq FROM orders ORDER BY terminal_delivery_seq NULLS LAST,id LIMIT $1")
        .bind((MAX_ORDERS+1) as i64).fetch_all(&mut *conn).await.map_err(|_|Error::Recovery)?;
    if rows.len() > MAX_ORDERS {
        return Err(Error::Recovery);
    }
    let count: i64 = sqlx::query_scalar("SELECT count(*) FROM (SELECT 1 FROM fills LIMIT $1) f")
        .bind((MAX_FILLS + 1) as i64)
        .fetch_one(&mut *conn)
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
            &mut *conn,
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
    evidence.startup_baseline = baseline::read(&mut *conn, owner, &row).await?;
    evidence.v7_funding = v7_funding::read(conn).await?;
    if !evidence.v7_funding.is_empty() {
        v7_funding::project_funding(&evidence)?;
    }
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
    archived: Option<archive::ArchiveCandidate>,
}

/// Fresh in-process evidence supplied by the trusted native gateway
/// after repeated authenticated history/flat-account observations.
/// Deliberately not deserializable. Does not itself prove provenance.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct V7ResumeProof {
    pub owner_sha256: String,
    pub epoch: i64,
    pub session_id: Uuid,
    pub order_count: usize,
    pub fill_count: usize,
    pub funding_count: usize,
    pub wallet_usdt: Decimal,
    pub available_usdt: Decimal,
    pub signed_position: Decimal,
    pub isolated_wallet_usdt: Decimal,
    pub observed_at_ms: i64,
    pub dedicated_account_confirmed: bool,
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
                archived: None,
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

    /// Explicit same-epoch continuation at a fully reconciled boundary.
    /// Trusted native caller must freshly authenticate the original
    /// account, income and complete bounded order/trade history under
    /// this very guard. No deserialized receipt or new owner is accepted.
    /// The guard transfers its existing locked connection; there is no
    /// unlock/claim gap, marker reset or journal rewrite.
    pub async fn resume_v7_reconciled(
        mut self,
        proof: V7ResumeProof,
    ) -> Result<FuturesDemoOwnershipLease, Error> {
        use chrono::Utc;
        let baseline = self
            .evidence
            .startup_baseline
            .clone()
            .ok_or(Error::Recovery)?;
        let projected = v7_funding::project_funding(&self.evidence)?;
        let now = Utc::now().timestamp_millis();
        if self.archived.is_some()
            || self.poisoned
            || self.owner.symbol.trim().is_empty()
            || self.owner.leverage != 2
            || self.owner.margin_mode != MarginMode::Isolated
            || self.evidence.phase != RecoveryPhase::ExecutionUnresolved
            || self.evidence.pending_order.is_some()
            || proof.signed_position != projected.signed_position
            || proof.epoch != self.evidence.epoch
            || Some(proof.session_id) != self.evidence.session_id
            || proof.owner_sha256 != self.owner.digest()
            || !proof.dedicated_account_confirmed
            || proof.order_count != self.evidence.orders.len()
            || proof.funding_count != self.evidence.v7_funding.len()
            || proof.fill_count
                != self
                    .evidence
                    .orders
                    .iter()
                    .map(|o| o.fills.len())
                    .sum::<usize>()
            || proof.wallet_usdt != projected.wallet_usdt
            || proof.available_usdt < Decimal::ZERO
            || proof.available_usdt > proof.wallet_usdt
            || (proof.signed_position.is_zero()
                && (proof.available_usdt != proof.wallet_usdt
                    || !proof.isolated_wallet_usdt.is_zero()))
            || (!proof.signed_position.is_zero()
                && (proof.isolated_wallet_usdt <= Decimal::ZERO
                    || proof.isolated_wallet_usdt > proof.wallet_usdt))
            || proof.wallet_usdt < self.owner.minimum_available_usdt
            || proof.observed_at_ms < baseline.observed_at_ms
            || proof.observed_at_ms > now
            || now.saturating_sub(proof.observed_at_ms) > 15_000
            || !v7_funding::present(&mut self.conn).await?
        {
            return Err(Error::Recovery);
        }
        self.verify_unchanged().await?;
        let mut lease = FuturesDemoOwnershipLease {
            conn: self.conn,
            expected: self.expected,
            owner: self.owner,
            session_id: proof.session_id,
            epoch: proof.epoch,
            phase: FuturesDemoOwnershipPhase::ExecutionUnresolved,
            schema_mode: SchemaMode::OwnedOmsWriter,
            startup_baseline: Some(baseline),
            poisoned: false,
        };
        lease.verify().await?;
        if Utc::now()
            .timestamp_millis()
            .saturating_sub(proof.observed_at_ms)
            > 15_000
        {
            return Err(Error::Recovery);
        }
        Ok(lease)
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
            let after = if let Some(selected) = &self.archived {
                archive::verified_snapshot(&mut self.conn, &self.expected, &self.owner, selected)
                    .await?
            } else {
                verify_context(&mut self.conn, &self.expected, &self.owner).await?;
                sample(&mut self.conn, &self.owner).await?
            };
            if after != self.evidence {
                return Err(Error::Recovery);
            }
            if let Some(selected) = &self.archived {
                if archive::verified_snapshot(&mut self.conn, &self.expected, &self.owner, selected)
                    .await?
                    != after
                {
                    return Err(Error::Recovery);
                }
            } else {
                verify_context(&mut self.conn, &self.expected, &self.owner).await?;
            }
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

/// Exact account projection obtained by a fresh, authenticated history
/// reconciliation. The caller is a trusted native gateway, not a JSON
/// receipt loader. This is deliberately not deserializable.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TerminalRecoveryProjection {
    pub signed_quantity: Decimal,
    pub realized_pnl_usdt: Decimal,
    pub fees_usdt: Decimal,
    pub missing_fill_count: usize,
    pub observed_wallet_usdt: Decimal,
}

#[derive(Debug, Clone, PartialEq)]
pub struct TerminalRecoveryReceipt {
    pub before: RecoveryEvidence,
    pub after: RecoveryEvidence,
    pub newly_committed_fills: usize,
}

/// Refusal before COMMIT is distinct from an ambiguous commit or readback.
/// Never automatically retry an uncertain outcome; inspect the original
/// unresolved owner and its exact durable journal instead.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum TerminalRecoveryError {
    #[error("terminal recovery refused before commit: {0}")]
    Refused(#[from] Error),
    #[error("terminal recovery outcome uncertain; inspect original unresolved owner")]
    OutcomeUncertain,
}

use super::execution::{
    FuturesDemoCommitReceipt, FuturesDemoExecution, apply_execution_in, validate_execution,
};
use crate::store::futures_demo_order_evidence::FuturesDemoDurableFill;

fn admit_terminal(
    before: &RecoveryEvidence,
    batch: &FuturesDemoExecution,
    expected: &TerminalRecoveryProjection,
) -> Result<(), Error> {
    if before.phase != RecoveryPhase::ExecutionUnresolved
        || before.epoch <= 0
        || before.session_id.is_none_or(|id| id.is_nil())
        || before.pending_order != Some(batch.order_id)
        || !matches!(batch.status, OrderStatus::Filled | OrderStatus::Cancelled)
    {
        return Err(Error::Recovery);
    }
    let baseline = before.startup_baseline.as_ref().ok_or(Error::Recovery)?;
    let pending = before.orders.last().ok_or(Error::Recovery)?;
    if baseline.epoch != before.epoch
        || Some(baseline.session_id) != before.session_id
        || pending.order.id != batch.order_id
        || matches!(
            pending.order.status,
            OrderStatus::Filled | OrderStatus::Cancelled
        )
        || before.orders.len() > 20
        || expected.missing_fill_count != batch.new_trades.len()
        || before
            .orders
            .iter()
            .map(|order| order.fills.len())
            .sum::<usize>()
            .saturating_add(batch.new_trades.len())
            >= 1000
    {
        return Err(Error::Recovery);
    }
    if before.orders.iter().any(|order| {
        order.order.created_at.timestamp_millis() < baseline.observed_at_ms
            || order
                .fills
                .iter()
                .any(|fill| fill.fill.filled_at.timestamp_millis() < baseline.observed_at_ms)
    }) {
        return Err(Error::Recovery);
    }
    validate_execution(pending, batch)?;
    let mut quantity = before.signed_quantity;
    let mut pnl = before.realized_pnl_usdt;
    let mut fees = before.fees_usdt;
    let mut prior = before
        .orders
        .iter()
        .flat_map(|order| order.fills.iter())
        .next_back()
        .map(|fill| {
            (
                fill.exchange_trade_id,
                fill.fill.filled_at.timestamp_millis(),
            )
        });
    for trade in &batch.new_trades {
        if trade.time_ms < baseline.observed_at_ms
            || prior.is_some_and(|(id, at)| trade.trade_id <= id || trade.time_ms < at)
        {
            return Err(Error::Recovery);
        }
        let signed = match pending.order.side {
            Side::Buy => trade.quantity,
            Side::Sell => -trade.quantity,
        };
        let opposite = (quantity > Decimal::ZERO && signed < Decimal::ZERO)
            || (quantity < Decimal::ZERO && signed > Decimal::ZERO);
        if (pending.order.reduce_only && (!opposite || trade.quantity > quantity.abs()))
            || (!pending.order.reduce_only && opposite)
        {
            return Err(Error::Recovery);
        }
        quantity = quantity.checked_add(signed).ok_or(Error::Recovery)?;
        pnl = pnl
            .checked_add(trade.realized_pnl_usdt)
            .ok_or(Error::Recovery)?;
        fees = fees.checked_add(trade.fee_usdt).ok_or(Error::Recovery)?;
        prior = Some((trade.trade_id, trade.time_ms));
    }
    let wallet = baseline
        .wallet_usdt
        .checked_add(pnl)
        .and_then(|value| value.checked_sub(fees))
        .ok_or(Error::Recovery)?;
    if quantity != expected.signed_quantity
        || pnl != expected.realized_pnl_usdt
        || fees != expected.fees_usdt
        || wallet < Decimal::ZERO
        || wallet != expected.observed_wallet_usdt
    {
        return Err(Error::Recovery);
    }
    Ok(())
}

fn expected_after(
    before: &RecoveryEvidence,
    receipt: &FuturesDemoCommitReceipt,
    expected: &TerminalRecoveryProjection,
) -> Result<RecoveryEvidence, Error> {
    let mut after = before.clone();
    let pending = after.orders.last_mut().ok_or(Error::Recovery)?;
    if pending.order.id != receipt.order.id
        || receipt.trades.len() != receipt.new_fills.len()
        || receipt.new_fills.len() != expected.missing_fill_count
        || !matches!(
            receipt.order.status,
            OrderStatus::Filled | OrderStatus::Cancelled
        )
    {
        return Err(Error::Recovery);
    }
    pending.order = receipt.order.clone();
    pending.submission = SubmissionState::Accepted;
    pending.fills.extend(
        receipt
            .new_fills
            .iter()
            .zip(&receipt.trades)
            .map(|(fill, trade)| FuturesDemoDurableFill {
                exchange_trade_id: trade.trade_id,
                fill: fill.clone(),
                realized_pnl_usdt: Some(trade.realized_pnl_usdt),
            }),
    );
    after.signed_quantity = expected.signed_quantity;
    after.realized_pnl_usdt = expected.realized_pnl_usdt;
    after.fees_usdt = expected.fees_usdt;
    after.pending_order = None;
    Ok(after)
}

/// Explicit, single-use journal-only recovery boundary. Unlike an audit
/// lock, this can commit one already observed terminal order suffix. It
/// cannot create a new order, change the owner marker, or resume execution.
/// The native gateway must perform a fresh authenticated bounded history
/// audit on audit_guard() and pass its matching terminal batch/projection;
/// never construct these inputs from retained offline reports.
pub struct TerminalRecoveryLock {
    audit: RecoveryAuditLock,
    original: RecoveryEvidence,
    selected_owner: FuturesDemoOwner,
    selected_database: ConnectedDatabaseIdentity,
}

impl TerminalRecoveryLock {
    pub async fn acquire(
        url: &str,
        database: &ConnectedDatabaseIdentity,
        owner: &FuturesDemoOwner,
        epoch: i64,
        session: Uuid,
    ) -> Result<Self, Error> {
        if epoch <= 0 || session.is_nil() {
            return Err(Error::Recovery);
        }
        let audit = RecoveryAuditLock::acquire(url, database, owner).await?;
        let evidence = audit.evidence();
        if evidence.phase != RecoveryPhase::ExecutionUnresolved
            || evidence.epoch != epoch
            || evidence.session_id != Some(session)
            || evidence.pending_order.is_none()
            || evidence.startup_baseline.is_none()
            || evidence.orders.len() > 20
            || evidence
                .orders
                .iter()
                .map(|order| order.fills.len())
                .sum::<usize>()
                >= 1000
        {
            return Err(Error::Recovery);
        }
        Ok(Self {
            original: evidence.clone(),
            audit,
            selected_owner: owner.clone(),
            selected_database: database.clone(),
        })
    }

    pub fn audit_guard(&mut self) -> &mut RecoveryAuditLock {
        &mut self.audit
    }

    /// Commit only the missing suffix and terminal status of the original
    /// pending order. Compare the entire journal before and after within one
    /// SERIALIZABLE transaction. The owner remains execution_unresolved,
    /// including after a flat projection or a zero-fill cancellation.
    pub async fn commit_terminal(
        mut self,
        batch: &FuturesDemoExecution,
        expected: &TerminalRecoveryProjection,
    ) -> Result<TerminalRecoveryReceipt, TerminalRecoveryError> {
        if self.audit.archived.is_some()
            || self.audit.evidence() != &self.original
            || self.audit.owner != self.selected_owner
            || self.audit.expected != self.selected_database
        {
            return Err(Error::Recovery.into());
        }
        admit_terminal(&self.original, batch, expected)?;
        self.audit.verify_unchanged().await?;
        // A timeout during the commit or post-commit verification is
        // conservatively uncertain. Consume the guard even on refusal.
        tokio::time::timeout(Duration::from_secs(30), async {
            let before = self.audit.evidence.clone();
            let conn = &mut self.audit.conn;
            let owner = &self.audit.owner;
            let database = &self.audit.expected;
            verify_context(conn, database, owner).await?;
            let mut tx = conn.begin().await.map_err(|_| Error::Storage)?;
            sqlx::query("SET TRANSACTION ISOLATION LEVEL SERIALIZABLE")
                .execute(&mut *tx)
                .await
                .map_err(|_| Error::Storage)?;
            // Hold the original owner row throughout the write. No UPDATE
            // or replacement claim, only a row lock on its existing marker.
            let marker: i64 = sqlx::query_scalar(
                "SELECT epoch FROM futures_demo_owner WHERE singleton FOR UPDATE",
            )
            .fetch_one(&mut *tx)
            .await
            .map_err(|_| Error::Storage)?;
            if marker != before.epoch || sample_in(&mut tx, owner).await? != before {
                return Err(Error::Recovery.into());
            }
            verify_context(&mut tx, database, owner).await?;
            let pending = before.orders.last().ok_or(Error::Recovery)?;
            let receipt = apply_execution_in(&mut tx, owner, pending, batch).await?;
            let after = expected_after(&before, &receipt, expected)?;
            if sample_in(&mut tx, owner).await? != after {
                return Err(Error::Recovery.into());
            }
            verify_context(&mut tx, database, owner).await?;
            tx.commit()
                .await
                .map_err(|_| TerminalRecoveryError::OutcomeUncertain)?;
            verify_context(conn, database, owner)
                .await
                .map_err(|_| TerminalRecoveryError::OutcomeUncertain)?;
            if sample(conn, owner)
                .await
                .map_err(|_| TerminalRecoveryError::OutcomeUncertain)?
                != after
            {
                return Err(TerminalRecoveryError::OutcomeUncertain);
            }
            verify_context(conn, database, owner)
                .await
                .map_err(|_| TerminalRecoveryError::OutcomeUncertain)?;
            Ok(TerminalRecoveryReceipt {
                before,
                after,
                newly_committed_fills: receipt.new_fills.len(),
            })
        })
        .await
        .map_err(|_| TerminalRecoveryError::OutcomeUncertain)?
    }
}
