//! Atomic checkpoint and current-process lifecycle prefix evidence.
//! Direct managed Spot only, at an explicitly requested quiescent stop.
//! Verification is read-only; this does not authorize repeatable restart.
use super::*;
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use uuid::Uuid;

const MAX_JOURNAL_ROWS: i64 = 100_000;
const PAGE: i64 = 256;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CoherentCheckpointReceipt {
    pub version: u32,
    pub checkpoint: CheckpointReceipt,
    pub run_scope: Uuid,
    pub last_intent: u64,
    pub fill_sequence: i64,
    pub terminal_sequence: i64,
    pub order_count: i64,
    pub fill_count: i64,
    pub journal_sha256: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub capture_sha256: Option<String>,
    /// Exact EMS parents whose final synchronous strategy callbacks returned.
    /// Absent for legacy direct-only boundaries, preserving their encoding.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ems: Option<EmsCheckpointReceipt>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EmsCheckpointReceipt {
    pub parent_count: i64,
    pub child_count: i64,
    pub allocation_count: i64,
    pub journal_sha256: String,
    pub parent_callbacks: Vec<EmsParentCallbackReceipt>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EmsParentCallbackReceipt {
    pub parent_id: Uuid,
    pub intent_ordinal: u64,
    pub phase: String,
}

impl From<&EmsCheckpointReceipt> for apexes_strategy::PeriodicEmsPrefix {
    fn from(ems: &EmsCheckpointReceipt) -> Self {
        Self {
            parent_count: ems.parent_count,
            child_count: ems.child_count,
            allocation_count: ems.allocation_count,
            journal_sha256: ems.journal_sha256.clone(),
            parent_callbacks: ems
                .parent_callbacks
                .iter()
                .map(|callback| apexes_strategy::PeriodicEmsParentCallback {
                    parent_id: callback.parent_id,
                    intent_ordinal: callback.intent_ordinal,
                    phase: callback.phase.clone(),
                })
                .collect(),
        }
    }
}

impl From<&apexes_strategy::PeriodicEmsPrefix> for EmsCheckpointReceipt {
    fn from(ems: &apexes_strategy::PeriodicEmsPrefix) -> Self {
        Self {
            parent_count: ems.parent_count,
            child_count: ems.child_count,
            allocation_count: ems.allocation_count,
            journal_sha256: ems.journal_sha256.clone(),
            parent_callbacks: ems
                .parent_callbacks
                .iter()
                .map(|callback| EmsParentCallbackReceipt {
                    parent_id: callback.parent_id,
                    intent_ordinal: callback.intent_ordinal,
                    phase: callback.phase.clone(),
                })
                .collect(),
        }
    }
}

/// Constructed only from the manager's contiguous, process-local progress.
/// The caller still owns the actual synchronous strategy observation and
/// attempt callback boundary, not inferred from database rows.
#[derive(Clone)]
pub(crate) struct CompletedPrefix {
    pub run_scope: Uuid,
    pub last_intent: u64,
    pub fill_sequence: i64,
    pub terminal_sequence: i64,
    pub parent_callbacks: Vec<EmsParentCallbackReceipt>,
}

pub(super) async fn require_absent(tx: &mut Transaction<'_, Postgres>) -> Result<()> {
    let exists: bool =
        sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM strategy_checkpoint_boundary) OR EXISTS(SELECT 1 FROM strategy_checkpoint_batch) OR EXISTS(SELECT 1 FROM strategy_checkpoint_batch_members)")
            .fetch_one(&mut **tx)
            .await?;
    if exists {
        return Err(CheckpointStoreError::Boundary);
    }
    Ok(())
}

// Locks prevent background writes between verification and publication.
// NOWAIT deliberately refuses a busy boundary instead of holding the
// manager lock while waiting on a competing database writer.
async fn lock_journal(tx: &mut Transaction<'_, Postgres>) -> Result<bool> {
    sqlx::query("SET LOCAL statement_timeout = '5s'")
        .execute(&mut **tx)
        .await?;
    let has_ems_schema = super::lock_checkpoint_journal(tx).await?;
    sqlx::query("SET LOCAL TIME ZONE 'UTC'")
        .execute(&mut **tx)
        .await?;
    Ok(has_ems_schema)
}

async fn hash_rows(
    tx: &mut Transaction<'_, Postgres>,
    query: &'static str,
    count: i64,
    digest: &mut Sha256,
) -> Result<()> {
    if !(0..=MAX_JOURNAL_ROWS).contains(&count) {
        return Err(CheckpointStoreError::Boundary);
    }
    let mut after: Option<Uuid> = None;
    let mut seen = 0;
    loop {
        let rows: Vec<(Uuid, Vec<u8>)> = sqlx::query_as(query)
            .bind(after)
            .bind(PAGE)
            .fetch_all(&mut **tx)
            .await?;
        if rows.is_empty() {
            break;
        }
        for (id, hash) in rows {
            if hash.len() != 32 || after.is_some_and(|previous| id <= previous) {
                return Err(CheckpointStoreError::Corrupt);
            }
            digest.update(id.as_bytes());
            digest.update(hash);
            after = Some(id);
            seen += 1;
            if seen > count {
                return Err(CheckpointStoreError::Corrupt);
            }
        }
    }
    if seen != count {
        return Err(CheckpointStoreError::Corrupt);
    }
    Ok(())
}

async fn hash_child_rows(
    tx: &mut Transaction<'_, Postgres>,
    count: i64,
    digest: &mut Sha256,
) -> Result<()> {
    if !(0..=MAX_JOURNAL_ROWS).contains(&count) {
        return Err(CheckpointStoreError::Boundary);
    }
    let mut after: Option<(Uuid, Uuid)> = None;
    let mut seen = 0;
    loop {
        let rows: Vec<(Uuid, Uuid, Vec<u8>)> = sqlx::query_as(
            "SELECT parent_order_id,child_order_id,sha256(convert_to(to_jsonb(t)::text,'UTF8'))
             FROM parent_order_children t
             WHERE ($1::uuid IS NULL OR (parent_order_id,child_order_id)>($1,$2))
             ORDER BY parent_order_id,child_order_id LIMIT $3",
        )
        .bind(after.map(|key| key.0))
        .bind(after.map(|key| key.1))
        .bind(PAGE)
        .fetch_all(&mut **tx)
        .await?;
        if rows.is_empty() {
            break;
        }
        for (parent, child, hash) in rows {
            if hash.len() != 32 || after.is_some_and(|previous| (parent, child) <= previous) {
                return Err(CheckpointStoreError::Corrupt);
            }
            digest.update(parent.as_bytes());
            digest.update(child.as_bytes());
            digest.update(hash);
            after = Some((parent, child));
            seen += 1;
            if seen > count {
                return Err(CheckpointStoreError::Corrupt);
            }
        }
    }
    if seen != count {
        return Err(CheckpointStoreError::Corrupt);
    }
    Ok(())
}

#[allow(clippy::type_complexity)]
async fn ems_checkpoint_witness(
    tx: &mut Transaction<'_, Postgres>,
    prefix: &CompletedPrefix,
    has_ems_schema: bool,
) -> Result<Option<EmsCheckpointReceipt>> {
    if !has_ems_schema {
        let orphaned_oms_child: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM orders WHERE ems_parent_id IS NOT NULL OR ems_dispatch_id IS NOT NULL)
               OR EXISTS(SELECT 1 FROM spot_parent_allocations)",
        )
        .fetch_one(&mut **tx)
        .await?;
        return if prefix.parent_callbacks.is_empty() && !orphaned_oms_child {
            Ok(None)
        } else {
            Err(CheckpointStoreError::Boundary)
        };
    }
    let required_ems_columns: bool = sqlx::query_scalar(
        "SELECT NOT EXISTS (
           SELECT 1 FROM (VALUES
             ('parent_orders','intent_scope'),
             ('parent_orders','intent_ordinal'),
             ('parent_orders','dispatch_pending'),
             ('parent_orders','pending_dispatch_id'),
             ('parent_orders','pending_dispatch_quantity'),
             ('parent_order_children','dispatch_id'),
             ('orders','ems_parent_id'),
             ('orders','ems_dispatch_id')
           ) AS required(table_name,column_name)
           WHERE NOT EXISTS (
             SELECT 1 FROM information_schema.columns c
             WHERE c.table_schema=current_schema()
               AND c.table_name=required.table_name
               AND c.column_name=required.column_name
           )
         )",
    )
    .fetch_one(&mut **tx)
    .await?;
    if !required_ems_columns {
        let parent_count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM parent_orders")
            .fetch_one(&mut **tx)
            .await?;
        let child_count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM parent_order_children")
            .fetch_one(&mut **tx)
            .await?;
        let allocation_count: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM spot_parent_allocations")
                .fetch_one(&mut **tx)
                .await?;
        let oms_link_columns: bool = sqlx::query_scalar(
            "SELECT COUNT(*)=2 FROM information_schema.columns
             WHERE table_schema=current_schema() AND table_name='orders'
               AND column_name IN ('ems_parent_id','ems_dispatch_id')",
        )
        .fetch_one(&mut **tx)
        .await?;
        let has_oms_child_markers = if oms_link_columns {
            sqlx::query_scalar::<_, bool>(
                "SELECT EXISTS(SELECT 1 FROM orders WHERE ems_parent_id IS NOT NULL OR ems_dispatch_id IS NOT NULL)",
            )
            .fetch_one(&mut **tx)
            .await?
        } else {
            false
        };
        return if parent_count == 0
            && child_count == 0
            && allocation_count == 0
            && !has_oms_child_markers
            && prefix.parent_callbacks.is_empty()
        {
            Ok(None)
        } else {
            Err(CheckpointStoreError::Boundary)
        };
    }
    let orphaned: bool = sqlx::query_scalar(
        "SELECT EXISTS(
           SELECT 1 FROM parent_order_children c
           LEFT JOIN orders o ON o.id=c.child_order_id
           WHERE o.id IS NULL OR c.dispatch_id IS NULL OR o.ems_parent_id IS DISTINCT FROM c.parent_order_id
              OR o.ems_dispatch_id IS DISTINCT FROM c.dispatch_id
         ) OR EXISTS(
           SELECT 1 FROM orders o WHERE (o.ems_parent_id IS NOT NULL OR o.ems_dispatch_id IS NOT NULL)
             AND NOT EXISTS (SELECT 1 FROM parent_order_children c
               WHERE c.parent_order_id=o.ems_parent_id AND c.child_order_id=o.id
                 AND c.dispatch_id=o.ems_dispatch_id)
         )",
    )
    .fetch_one(&mut **tx)
    .await?;
    if orphaned {
        return Err(CheckpointStoreError::Boundary);
    }
    let parent_count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM parent_orders")
        .fetch_one(&mut **tx)
        .await?;
    let child_count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM parent_order_children")
        .fetch_one(&mut **tx)
        .await?;
    let allocation_count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM spot_parent_allocations")
        .fetch_one(&mut **tx)
        .await?;
    if parent_count == 0 && child_count == 0 && allocation_count == 0 {
        return if prefix.parent_callbacks.is_empty() {
            Ok(None)
        } else {
            Err(CheckpointStoreError::Boundary)
        };
    }
    if parent_count <= 0
        || parent_count > 2048
        || !(0..=MAX_JOURNAL_ROWS).contains(&child_count)
        || allocation_count != parent_count
        || prefix.parent_callbacks.len() as i64 != parent_count
        || prefix
            .parent_callbacks
            .windows(2)
            .any(|w| w[0].parent_id >= w[1].parent_id)
    {
        return Err(CheckpointStoreError::Boundary);
    }

    use rust_decimal::prelude::ToPrimitive;
    let parents: Vec<(
        Uuid,
        Option<Uuid>,
        Option<Decimal>,
        String,
        Decimal,
        Decimal,
        bool,
        Option<Uuid>,
        Option<Decimal>,
    )> = sqlx::query_as(
        "SELECT id,intent_scope,intent_ordinal,status,total_quantity,filled_quantity,
                dispatch_pending,pending_dispatch_id,pending_dispatch_quantity
         FROM parent_orders ORDER BY id",
    )
    .fetch_all(&mut **tx)
    .await?;
    if parents.len() as i64 != parent_count {
        return Err(CheckpointStoreError::Corrupt);
    }
    let allocations: Vec<(
        Uuid,
        String,
        String,
        Decimal,
        Decimal,
        Decimal,
        Decimal,
        Decimal,
        Decimal,
        bool,
    )> = sqlx::query_as(
        "SELECT id,symbol,side,total_quantity,allocated_quantity,budget,allocated_amount,
                discount_budget,allocated_discount_amount,release_requested
         FROM spot_parent_allocations ORDER BY id",
    )
    .fetch_all(&mut **tx)
    .await?;
    if allocations.len() as i64 != allocation_count {
        return Err(CheckpointStoreError::Corrupt);
    }
    let allocations: HashMap<Uuid, _> = allocations.into_iter().map(|row| (row.0, row)).collect();
    if allocations.len() as i64 != allocation_count {
        return Err(CheckpointStoreError::Corrupt);
    }
    let mut parent_totals = HashMap::with_capacity(parents.len());
    let mut callback_ordinals = HashSet::with_capacity(parents.len());
    for ((id, scope, ordinal, status, total, submitted, pending, dispatch, quantity), callback) in
        parents.iter().zip(&prefix.parent_callbacks)
    {
        let intent = ordinal
            .and_then(|value| value.to_u64().filter(|n| Decimal::from(*n) == value))
            .filter(|value| *value > 0 && *value <= prefix.last_intent)
            .ok_or(CheckpointStoreError::Boundary)?;
        let phase = match status.as_str() {
            "Completed" if submitted == total => "completed",
            "Cancelled" => "cancelled",
            "Failed" => "failed",
            _ => return Err(CheckpointStoreError::Boundary),
        };
        if *scope != Some(prefix.run_scope)
            || callback.parent_id != *id
            || callback.intent_ordinal != intent
            || !callback_ordinals.insert(intent)
            || callback.phase != phase
            || *pending
            || dispatch.is_some()
            || quantity.is_some()
            || *total <= Decimal::ZERO
            || *submitted < Decimal::ZERO
            || *submitted > *total
        {
            return Err(CheckpointStoreError::Boundary);
        }
        if parent_totals.insert(*id, (*total, *submitted)).is_some() {
            return Err(CheckpointStoreError::Corrupt);
        }
    }
    let children: Vec<(
        Uuid,
        Uuid,
        i32,
        Option<Uuid>,
        Option<Uuid>,
        Option<Uuid>,
        String,
        String,
        String,
        String,
        Decimal,
        String,
        String,
        Option<String>,
        Option<i64>,
    )> = sqlx::query_as(
        "SELECT c.parent_order_id,c.child_order_id,c.sequence_number,c.dispatch_id,
                o.ems_parent_id,o.ems_dispatch_id,o.symbol,o.venue,o.side,o.asset_class,o.quantity,
                o.status,o.submission_state,o.exchange_order_id,o.terminal_delivery_seq
         FROM parent_order_children c JOIN orders o ON o.id=c.child_order_id
         ORDER BY c.parent_order_id,c.child_order_id",
    )
    .fetch_all(&mut **tx)
    .await?;
    if children.len() as i64 != child_count {
        return Err(CheckpointStoreError::Corrupt);
    }
    let settlements: Vec<(
        Uuid,
        Option<Uuid>,
        bool,
        Option<Decimal>,
        Option<Decimal>,
        Option<Decimal>,
    )> = sqlx::query_as(
        "SELECT id,parent_allocation_id,parent_budget_settled,parent_consumed_quantity,
                parent_consumed_amount,parent_consumed_discount_amount
         FROM orders WHERE ems_parent_id IS NOT NULL ORDER BY id",
    )
    .fetch_all(&mut **tx)
    .await?;
    if settlements.len() as i64 != child_count {
        return Err(CheckpointStoreError::Boundary);
    }
    let settlements: HashMap<Uuid, _> = settlements.into_iter().map(|row| (row.0, row)).collect();
    let parent_specs: HashMap<Uuid, (String, String, String)> =
        sqlx::query_as("SELECT id,symbol,venue,side FROM parent_orders ORDER BY id")
            .fetch_all(&mut **tx)
            .await?
            .into_iter()
            .map(|(id, symbol, venue, side)| (id, (symbol, venue, side)))
            .collect();
    let mut submitted_by_parent: HashMap<Uuid, Decimal> = HashMap::new();
    let mut consumed_by_parent: HashMap<Uuid, (Decimal, Decimal, Decimal)> = HashMap::new();
    let mut sequences = HashMap::<Uuid, HashSet<i32>>::new();
    for (
        parent,
        child,
        sequence,
        dispatch,
        oms_parent,
        oms_dispatch,
        symbol,
        venue,
        side,
        asset_class,
        quantity,
        status,
        submission,
        exchange_id,
        terminal_sequence,
    ) in children
    {
        let link = parent_specs
            .get(&parent)
            .ok_or(CheckpointStoreError::Boundary)?;
        let allocation = allocations
            .get(&parent)
            .ok_or(CheckpointStoreError::Boundary)?;
        let settlement = settlements
            .get(&child)
            .ok_or(CheckpointStoreError::Boundary)?;
        let dispatch = dispatch.ok_or(CheckpointStoreError::Boundary)?;
        if sequence < 0
            || !sequences.entry(parent).or_default().insert(sequence)
            || oms_parent != Some(parent)
            || oms_dispatch != Some(dispatch)
            || symbol != link.0
            || venue != link.1
            || side != link.2
            || allocation.1 != *link.0
            || allocation.2 != *link.2
            || asset_class != "Spot"
            || quantity <= Decimal::ZERO
            || !matches!(status.as_str(), "Filled" | "Cancelled" | "Rejected")
            || submission != "Accepted"
            || exchange_id.as_deref().is_none_or(str::is_empty)
            || !terminal_sequence.is_some_and(|sequence| sequence > 0)
            || settlement.1 != Some(parent)
            || !settlement.2
            || settlement.3.is_none()
            || settlement.4.is_none()
            || settlement.5.is_none()
        {
            return Err(CheckpointStoreError::Boundary);
        }
        *submitted_by_parent.entry(parent).or_default() += quantity;
        let totals = consumed_by_parent.entry(parent).or_default();
        totals.0 += settlement.3.ok_or(CheckpointStoreError::Boundary)?;
        totals.1 += settlement.4.ok_or(CheckpointStoreError::Boundary)?;
        totals.2 += settlement.5.ok_or(CheckpointStoreError::Boundary)?;
        let _ = child;
    }
    for (id, (total, submitted)) in parent_totals {
        if submitted_by_parent.get(&id).copied().unwrap_or_default() != submitted {
            return Err(CheckpointStoreError::Boundary);
        }
        let allocation = allocations.get(&id).ok_or(CheckpointStoreError::Boundary)?;
        let parent_spec = parent_specs
            .get(&id)
            .ok_or(CheckpointStoreError::Boundary)?;
        let consumed = consumed_by_parent.get(&id).copied().unwrap_or_default();
        if allocation.1 != parent_spec.0
            || allocation.2 != parent_spec.2
            || allocation.3 != total
            || !allocation.9
            || allocation.3 <= Decimal::ZERO
            || allocation.4 != consumed.0
            || allocation.5 <= Decimal::ZERO
            || allocation.6 != consumed.1
            || allocation.7 < Decimal::ZERO
            || allocation.8 != consumed.2
            || allocation.8 > allocation.7
        {
            return Err(CheckpointStoreError::Boundary);
        }
        let sequence_count = sequences.get(&id).map_or(0, HashSet::len);
        if sequences
            .get(&id)
            .is_some_and(|set| (0..sequence_count as i32).any(|n| !set.contains(&n)))
        {
            return Err(CheckpointStoreError::Boundary);
        }
    }

    let mut digest = Sha256::new();
    digest.update(b"apexes-coherent-ems-journal-v1\0parents\0");
    digest.update(parent_count.to_be_bytes());
    hash_rows(
        tx,
        "SELECT id,sha256(convert_to(to_jsonb(t)::text,'UTF8')) FROM parent_orders t WHERE ($1::uuid IS NULL OR id>$1) ORDER BY id LIMIT $2",
        parent_count,
        &mut digest,
    )
    .await?;
    digest.update(b"\0children\0");
    digest.update(child_count.to_be_bytes());
    hash_child_rows(tx, child_count, &mut digest).await?;
    digest.update(b"\0allocations\0");
    digest.update(allocation_count.to_be_bytes());
    hash_rows(
        tx,
        "SELECT id,sha256(convert_to(to_jsonb(t)::text,'UTF8')) FROM spot_parent_allocations t WHERE ($1::uuid IS NULL OR id>$1) ORDER BY id LIMIT $2",
        allocation_count,
        &mut digest,
    )
    .await?;
    Ok(Some(EmsCheckpointReceipt {
        parent_count,
        child_count,
        allocation_count,
        journal_sha256: format!("{:x}", digest.finalize()),
        parent_callbacks: prefix.parent_callbacks.clone(),
    }))
}

// Read row commitments while the v1 witness's journal locks are held.
async fn periodic_rows(
    tx: &mut Transaction<'_, Postgres>,
    witness: &CoherentCheckpointReceipt,
) -> Result<apexes_strategy::periodic_journal::PeriodicJournalRows> {
    use apexes_strategy::periodic_journal::{
        MAX_PERIODIC_ROWS, PeriodicFillRow, PeriodicJournalRows, PeriodicOrderRow,
    };
    use rust_decimal::prelude::ToPrimitive;
    if witness.order_count < 0
        || witness.fill_count < 0
        || witness.order_count.saturating_add(witness.fill_count) > MAX_PERIODIC_ROWS as i64
    {
        return Err(CheckpointStoreError::Boundary);
    }
    let orders: Vec<(Uuid, Decimal, Option<i64>, Vec<u8>)> = sqlx::query_as(
        "SELECT id, intent_ordinal, terminal_delivery_seq, sha256(convert_to(to_jsonb(t)::text,'UTF8')) FROM orders t ORDER BY id LIMIT $1",
    ).bind(witness.order_count + 1).fetch_all(&mut **tx).await?;
    let fills: Vec<(Uuid, Uuid, i64, Vec<u8>)> = sqlx::query_as(
        "SELECT id, order_id, delivery_seq, sha256(convert_to(to_jsonb(t)::text,'UTF8')) FROM fills t ORDER BY id LIMIT $1",
    ).bind(witness.fill_count + 1).fetch_all(&mut **tx).await?;
    let orders = orders
        .into_iter()
        .map(|(id, intent, terminal_sequence, hash)| {
            let n = intent
                .to_u64()
                .filter(|n| Decimal::from(*n) == intent)
                .ok_or(CheckpointStoreError::Corrupt)?;
            Ok(PeriodicOrderRow {
                id,
                intent: n,
                terminal_sequence,
                sha256: hash.try_into().map_err(|_| CheckpointStoreError::Corrupt)?,
            })
        })
        .collect::<Result<Vec<_>>>()?;
    let fills = fills
        .into_iter()
        .map(|(id, order_id, delivery_sequence, hash)| {
            Ok(PeriodicFillRow {
                id,
                order_id,
                delivery_sequence,
                sha256: hash.try_into().map_err(|_| CheckpointStoreError::Corrupt)?,
            })
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(PeriodicJournalRows { orders, fills })
}

async fn witness(
    tx: &mut Transaction<'_, Postgres>,
    prefix: CompletedPrefix,
    checkpoint: CheckpointReceipt,
) -> Result<CoherentCheckpointReceipt> {
    if prefix.run_scope.is_nil() || prefix.fill_sequence < 0 || prefix.terminal_sequence < 0 {
        return Err(CheckpointStoreError::Boundary);
    }
    let has_ems_schema = lock_journal(tx).await?;
    // Direct orders retain their original intent contract. EMS children
    // instead prove terminal acceptance through an exact parent/dispatch
    // link, qualified again below against both EMS tables.
    let invalid_orders: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM orders o WHERE
          o.asset_class <> 'Spot' OR o.venue <> 'Binance'
          OR o.reservation_breached
          OR (o.ems_parent_id IS NULL AND (
            o.ems_dispatch_id IS NOT NULL OR o.parent_allocation_id IS NOT NULL
            OR o.intent_scope IS DISTINCT FROM $1 OR o.intent_ordinal IS NULL
            OR o.intent_ordinal <= 0 OR o.intent_ordinal > $2
            OR NOT (
              (o.status IN ('Filled','Cancelled','Rejected') AND o.submission_state='Accepted'
               AND o.exchange_order_id IS NOT NULL AND o.exchange_order_id <> ''
               AND o.terminal_delivery_seq IS NOT NULL AND o.terminal_delivery_seq > 0)
              OR (o.status='Rejected' AND o.submission_state='Rejected'
               AND o.exchange_order_id IS NULL AND o.filled_quantity=0 AND o.terminal_delivery_seq IS NULL)
            )
          ))
          OR ((o.ems_parent_id IS NULL) <> (o.ems_dispatch_id IS NULL))
          OR (o.ems_parent_id IS NOT NULL AND o.parent_allocation_id IS DISTINCT FROM o.ems_parent_id)
          OR (o.ems_parent_id IS NOT NULL AND NOT (
            o.status IN ('Filled','Cancelled','Rejected') AND o.submission_state='Accepted'
            AND o.exchange_order_id IS NOT NULL AND o.exchange_order_id <> ''
            AND o.terminal_delivery_seq IS NOT NULL AND o.terminal_delivery_seq > 0
          ))
          OR o.filled_quantity <> COALESCE((SELECT SUM(f.quantity) FROM fills f WHERE f.order_id=o.id),0)
        )",
    ).bind(prefix.run_scope).bind(Decimal::from(prefix.last_intent)).fetch_one(&mut **tx).await?;
    let (orders, terminal): (i64, i64) =
        sqlx::query_as("SELECT COUNT(*), COALESCE(MAX(terminal_delivery_seq),0) FROM orders")
            .fetch_one(&mut **tx)
            .await?;
    let (fills, fill_seq, bad_fills): (i64,i64,i64) = sqlx::query_as(
        "SELECT COUNT(*), COALESCE(MAX(delivery_seq),0),
          COUNT(*) FILTER (WHERE delivery_seq IS NULL OR delivery_seq <= 0 OR exchange_trade_id = '' OR quantity <= 0)
         FROM fills",
    ).fetch_one(&mut **tx).await?;
    if invalid_orders
        || bad_fills != 0
        || terminal != prefix.terminal_sequence
        || fill_seq != prefix.fill_sequence
    {
        return Err(CheckpointStoreError::Boundary);
    }
    // Fixed-size hashes of canonical JSONB row projections, keyed and
    // ordered by UUID. Include every order/fill column, including fee
    // evidence; later changes conservatively invalidate this witness.
    // Limit the total history and memory; never aggregate an unbounded blob.
    let mut digest = Sha256::new();
    digest.update(b"apexes-coherent-journal-v1\0orders\0");
    digest.update(orders.to_be_bytes());
    hash_rows(tx, "SELECT id, sha256(convert_to(to_jsonb(t)::text,'UTF8')) FROM orders t WHERE ($1::uuid IS NULL OR id>$1) ORDER BY id LIMIT $2", orders, &mut digest).await?;
    digest.update(b"\0fills\0");
    digest.update(fills.to_be_bytes());
    hash_rows(tx, "SELECT id, sha256(convert_to(to_jsonb(t)::text,'UTF8')) FROM fills t WHERE ($1::uuid IS NULL OR id>$1) ORDER BY id LIMIT $2", fills, &mut digest).await?;
    let ems = ems_checkpoint_witness(tx, &prefix, has_ems_schema).await?;
    Ok(CoherentCheckpointReceipt {
        version: if ems.is_some() { 2 } else { 1 },
        checkpoint,
        run_scope: prefix.run_scope,
        last_intent: prefix.last_intent,
        fill_sequence: fill_seq,
        terminal_sequence: terminal,
        order_count: orders,
        fill_count: fills,
        journal_sha256: format!("{:x}", digest.finalize()),
        capture_sha256: None,
        ems,
    })
}

/// Borrowed evidence for rollback-only staging. The live caller must
/// separately qualify canonical observation and callback extension;
/// OMS checks the byte binding and exact locked journal rows.
pub struct RollbackBatchMember<'a> {
    pub checkpoint: &'a CheckpointReceipt,
    pub execution: &'a apexes_strategy::PeriodicExecutionPrefix,
    pub envelope: &'a [u8],
    pub capture: &'a [u8],
    pub attachment: &'a [u8],
    pub candidate_sha256: &'a str,
    pub attachment_sha256: &'a str,
}

const MAX_BATCH_BYTES: usize = 32 * 1024 * 1024;
const MAX_BATCH_MEMBERS: usize = 17;

fn hash_bytes(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

fn valid_digest(d: &str) -> bool {
    d.len() == 64
        && d.bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

impl RollbackBatchMember<'_> {
    fn validate(&self, previous: &CheckpointReceipt) -> Result<()> {
        if !self.execution.valid_rows()
            || !valid_digest(self.candidate_sha256)
            || self.capture.is_empty()
            || self.envelope.len().saturating_add(self.capture.len()) > self.attachment.len()
            || self.attachment.len() > MAX_BATCH_BYTES
            || hash_bytes(self.attachment) != self.attachment_sha256
            || verify_checkpoint(self.envelope, &previous.identity, self.checkpoint.cursor)?
                != *self.checkpoint
        {
            return Err(CheckpointStoreError::Boundary);
        }
        // Match the existing durable receipt framing exactly. No
        // reinterpretation of payloads or trusting a detached hash alone.
        #[derive(Serialize)]
        struct Header<'a> {
            version: u32,
            predecessor: &'a CheckpointReceipt,
            cursor: StateCursor,
            execution: &'a apexes_strategy::PeriodicExecutionPrefix,
            sha256: &'a str,
        }
        let header = serde_json::to_vec(&Header {
            version: 1,
            predecessor: previous,
            cursor: self.checkpoint.cursor,
            execution: self.execution,
            sha256: self.candidate_sha256,
        })
        .map_err(|_| CheckpointStoreError::Corrupt)?;
        if header.len() > 4 * 1024 * 1024 {
            return Err(CheckpointStoreError::Boundary);
        }
        let mut frame = [0u8; 20];
        frame[..8].copy_from_slice(b"APXPC001");
        for (offset, size) in [
            (8, header.len()),
            (12, self.envelope.len()),
            (16, self.capture.len()),
        ] {
            frame[offset..offset + 4].copy_from_slice(
                &u32::try_from(size)
                    .map_err(|_| CheckpointStoreError::Boundary)?
                    .to_be_bytes(),
            );
        }
        let mut remaining = self.attachment;
        for expected in [&frame[..], &header, self.envelope, self.capture] {
            remaining = remaining
                .strip_prefix(expected)
                .ok_or(CheckpointStoreError::Corrupt)?;
        }
        if !remaining.is_empty() {
            return Err(CheckpointStoreError::Corrupt);
        }
        // Independently reproduce the existing candidate commitment.
        #[derive(Serialize)]
        struct Body<'a> {
            version: u32,
            predecessor: &'a CheckpointReceipt,
            cursor: StateCursor,
            envelope_sha256: String,
            capture_sha256: String,
            execution: &'a apexes_strategy::PeriodicExecutionPrefix,
        }
        let body = serde_json::to_vec(&Body {
            version: 1,
            predecessor: previous,
            cursor: self.checkpoint.cursor,
            envelope_sha256: self.checkpoint.envelope_sha256.clone(),
            capture_sha256: hash_bytes(self.capture),
            execution: self.execution,
        })
        .map_err(|_| CheckpointStoreError::Corrupt)?;
        let mut hash = Sha256::new();
        hash.update(b"apexes-periodic-candidate-v1:");
        hash.update(body);
        if format!("{:x}", hash.finalize()) != self.candidate_sha256 {
            return Err(CheckpointStoreError::Corrupt);
        }
        Ok(())
    }
}

#[derive(Serialize)]
struct StagedMember<'a> {
    checkpoint: &'a CheckpointReceipt,
    candidate_sha256: &'a str,
    attachment_sha256: &'a str,
    capture_sha256: String,
    journal_sha256: &'a str,
    last_intent: u64,
    fill_sequence: i64,
    terminal_sequence: i64,
    order_count: i64,
    fill_count: i64,
}

fn validate_staging_batch(
    previous: &CheckpointReceipt,
    members: &[RollbackBatchMember<'_>],
    batch_sha256: &str,
) -> Result<Vec<String>> {
    if !(2..=MAX_BATCH_MEMBERS).contains(&members.len()) || !valid_digest(batch_sha256) {
        return Err(CheckpointStoreError::Boundary);
    }
    let mut total = 0usize;
    let mut prior = previous;
    let mut prior_execution: Option<&apexes_strategy::PeriodicExecutionPrefix> = None;
    let mut rows = Vec::with_capacity(members.len());
    for member in members {
        total = total
            .checked_add(member.attachment.len())
            .filter(|n| *n <= MAX_BATCH_BYTES)
            .ok_or(CheckpointStoreError::Boundary)?;
        member.validate(previous)?;
        validate_transition(Some(prior), member.checkpoint)?;
        if prior_execution.is_some_and(|p| !member.execution.extends_rows(p)) {
            return Err(CheckpointStoreError::JournalChanged);
        }
        prior = member.checkpoint;
        prior_execution = Some(member.execution);
        let e = member.execution;
        rows.push(StagedMember {
            checkpoint: member.checkpoint,
            candidate_sha256: member.candidate_sha256,
            attachment_sha256: member.attachment_sha256,
            capture_sha256: hash_bytes(member.capture),
            journal_sha256: &e.journal_sha256,
            last_intent: e.last_intent,
            fill_sequence: e.fill_sequence,
            terminal_sequence: e.terminal_sequence,
            order_count: e.order_count,
            fill_count: e.fill_count,
        });
    }
    let first = members[0].execution;
    let mut hash = Sha256::new();
    hash.update(b"apexes-periodic-batch-proposal-v1:");
    hash.update(
        serde_json::to_vec(&(1u32, previous, &first.owner_sha256, first.run_scope, &rows))
            .map_err(|_| CheckpointStoreError::Corrupt)?,
    );
    if format!("{:x}", hash.finalize()) != batch_sha256 {
        return Err(CheckpointStoreError::Corrupt);
    }
    rows.iter()
        .map(|r| serde_json::to_string(r).map_err(|_| CheckpointStoreError::Corrupt))
        .collect()
}

// An empty boundary has no row to lock. Exclude independent boundary
// writers before choosing the acknowledged/unchanged branch or staging.
pub(super) async fn lock_terminal_boundary(tx: &mut Transaction<'_, Postgres>) -> Result<()> {
    sqlx::query("LOCK TABLE strategy_checkpoint_boundary IN SHARE ROW EXCLUSIVE MODE NOWAIT")
        .execute(&mut **tx)
        .await?;
    Ok(())
}

// Coherent publication, atomic staging and restart inspection lock the
// claim, terminal boundary table, bound head, journal, then batch tables.
pub(super) async fn lock_batch(tx: &mut Transaction<'_, Postgres>) -> Result<()> {
    sqlx::query("LOCK TABLE strategy_checkpoint_batch, strategy_checkpoint_batch_members IN SHARE ROW EXCLUSIVE MODE NOWAIT")
        .execute(&mut **tx).await?;
    Ok(())
}

async fn verify_batch_rows(
    tx: &mut Transaction<'_, Postgres>,
    owner: &str,
    previous: &CheckpointReceipt,
    members: &[RollbackBatchMember<'_>],
    member_json: &[String],
    batch_sha256: &str,
) -> Result<()> {
    let expected = serde_json::to_string(previous).map_err(|_| CheckpointStoreError::Corrupt)?;
    let total = members
        .iter()
        .map(|m| m.attachment.len() as i64)
        .sum::<i64>();
    let stored: Option<(String,String,String,i32,i64)> = sqlx::query_as(
        "SELECT owner,predecessor,batch_sha256,member_count,attachment_bytes FROM strategy_checkpoint_batch WHERE singleton"
    ).fetch_optional(&mut **tx).await?;
    if stored
        != Some((
            owner.to_owned(),
            expected,
            batch_sha256.to_owned(),
            members.len() as i32,
            total,
        ))
    {
        return Err(CheckpointStoreError::Conflict);
    }
    // Bound the aggregate before fetching BYTEA, under the table lock.
    let sizes: (i64,i64,i64) = sqlx::query_as(
        "SELECT count(*),coalesce(sum(octet_length(attachment)::bigint),0)::bigint,coalesce(sum(octet_length(member)::bigint),0)::bigint FROM strategy_checkpoint_batch_members"
    ).fetch_one(&mut **tx).await?;
    if sizes.0 != members.len() as i64 || sizes.1 != total || sizes.2 > 17 * 16384 {
        return Err(CheckpointStoreError::Corrupt);
    }
    let staged: Vec<(i32,String,String,Vec<u8>)> = sqlx::query_as(
        "SELECT ordinal,batch_sha256,member,attachment FROM strategy_checkpoint_batch_members ORDER BY ordinal"
    ).fetch_all(&mut **tx).await?;
    if staged.len() != members.len()
        || staged
            .iter()
            .zip(members.iter().zip(member_json))
            .enumerate()
            .any(
                |(i, ((ordinal, digest, json, bytes), (member, expected_json)))| {
                    *ordinal != i as i32
                        || digest != batch_sha256
                        || json != expected_json
                        || bytes != member.attachment
                },
            )
    {
        return Err(CheckpointStoreError::Corrupt);
    }
    Ok(())
}

fn terminal_receipt(member: &RollbackBatchMember<'_>) -> CoherentCheckpointReceipt {
    let e = member.execution;
    CoherentCheckpointReceipt {
        version: 1,
        checkpoint: member.checkpoint.clone(),
        run_scope: e.run_scope,
        last_intent: e.last_intent,
        fill_sequence: e.fill_sequence,
        terminal_sequence: e.terminal_sequence,
        order_count: e.order_count,
        fill_count: e.fill_count,
        journal_sha256: e.journal_sha256.clone(),
        capture_sha256: Some(hash_bytes(member.capture)),
        ems: e.ems.as_ref().map(EmsCheckpointReceipt::from),
    }
}

/// A failed attempt never grants permission to retry publication.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BatchPublicationError {
    NotAttempted,
    RolledBack,
    Unknown,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BatchCommitState {
    Acknowledged,
    OriginalUnchanged,
}

async fn stage_locked_batch(
    tx: &mut Transaction<'_, Postgres>,
    owner: &str,
    previous: &CheckpointReceipt,
    members: &[RollbackBatchMember<'_>],
    batch_sha256: &str,
    member_json: &[String],
    prefix: CompletedPrefix,
) -> Result<CoherentCheckpointReceipt> {
    let final_member = members.last().ok_or(CheckpointStoreError::Boundary)?;
    sqlx::query("SET LOCAL lock_timeout = '250ms'")
        .execute(&mut **tx)
        .await?;
    sqlx::query("SET LOCAL statement_timeout = '5s'")
        .execute(&mut **tx)
        .await?;
    // Absence is qualified only after obtaining the ordered writer locks.
    let claim: Option<(String,String)> = sqlx::query_as(
                "SELECT owner, receipt FROM strategy_checkpoint_startup_claim WHERE singleton FOR UPDATE NOWAIT",
            ).fetch_optional(&mut **tx).await?;
    let expected = serde_json::to_string(previous).map_err(|_| CheckpointStoreError::Corrupt)?;
    if claim != Some((owner.to_owned(), expected.clone())) {
        return Err(CheckpointStoreError::Boundary);
    }
    lock_terminal_boundary(tx).await?;
    select_head(tx, owner, Some(previous))
        .await?
        .ok_or(CheckpointStoreError::Missing)?;
    let mut receipt = witness(tx, prefix, final_member.checkpoint.clone()).await?;
    let actual = apexes_strategy::PeriodicExecutionPrefix {
        owner_sha256: hash_bytes(owner.as_bytes()),
        rows: periodic_rows(tx, &receipt).await?,
        run_scope: receipt.run_scope,
        last_intent: receipt.last_intent,
        fill_sequence: receipt.fill_sequence,
        terminal_sequence: receipt.terminal_sequence,
        order_count: receipt.order_count,
        fill_count: receipt.fill_count,
        journal_sha256: receipt.journal_sha256.clone(),
        ems: receipt
            .ems
            .as_ref()
            .map(apexes_strategy::PeriodicEmsPrefix::from),
    };
    if !actual.valid_rows() || &actual != final_member.execution {
        return Err(CheckpointStoreError::JournalChanged);
    }
    lock_batch(tx).await?;
    require_absent(tx).await?;
    let total = members
        .iter()
        .map(|m| m.attachment.len() as i64)
        .sum::<i64>();
    sqlx::query("INSERT INTO strategy_checkpoint_batch VALUES (TRUE,$1,$2,$3,$4,$5)")
        .bind(owner)
        .bind(&expected)
        .bind(batch_sha256)
        .bind(members.len() as i32)
        .bind(total)
        .execute(&mut **tx)
        .await?;
    for (i, (member, json)) in members.iter().zip(member_json).enumerate() {
        sqlx::query("INSERT INTO strategy_checkpoint_batch_members VALUES ($1,$2,$3,$4)")
            .bind(i as i32)
            .bind(batch_sha256)
            .bind(json)
            .bind(member.attachment)
            .execute(&mut **tx)
            .await?;
    }
    receipt.capture_sha256 = Some(hash_bytes(final_member.capture));
    let head_json = serde_json::to_string(final_member.checkpoint)
        .map_err(|_| CheckpointStoreError::Corrupt)?;
    write_head(
        tx,
        owner,
        Some(previous),
        final_member.checkpoint,
        &head_json,
        final_member.envelope,
    )
    .await?;
    let receipt_json =
        serde_json::to_string(&receipt).map_err(|_| CheckpointStoreError::Corrupt)?;
    sqlx::query("INSERT INTO strategy_checkpoint_boundary (singleton,owner,receipt,capture) VALUES (TRUE,$1,$2,$3)")
                .bind(owner).bind(receipt_json).bind(final_member.capture).execute(&mut **tx).await?;
    // Force deferred checks before readback or possible commit.
    sqlx::query("SET CONSTRAINTS ALL IMMEDIATE")
        .execute(&mut **tx)
        .await?;
    let (envelope, capture) = verify_boundary(tx, owner, &receipt).await?;
    if envelope != final_member.envelope || capture.as_deref() != Some(final_member.capture) {
        return Err(CheckpointStoreError::Corrupt);
    }
    verify_batch_rows(tx, owner, previous, members, member_json, batch_sha256).await?;
    let unchanged: Option<(String, String)> = sqlx::query_as(
        "SELECT owner,receipt FROM strategy_checkpoint_startup_claim WHERE singleton",
    )
    .fetch_optional(&mut **tx)
    .await?;
    if unchanged != Some((owner.to_owned(), expected)) {
        return Err(CheckpointStoreError::Corrupt);
    }
    Ok(receipt)
}

impl OrderStore {
    pub(crate) async fn publish_coherent_boundary(
        &mut self,
        previous: &CheckpointReceipt,
        cursor: StateCursor,
        envelope: &[u8],
        prefix: CompletedPrefix,
        capture: Option<&[u8]>,
    ) -> Result<CoherentCheckpointReceipt> {
        self.write_coherent_boundary(
            previous, cursor, envelope, prefix, capture, None, None, false,
        )
        .await
    }

    pub(crate) async fn publish_coherent_boundary_after_restore(
        &mut self,
        previous: &CheckpointReceipt,
        previous_boundary: &CoherentCheckpointReceipt,
        cursor: StateCursor,
        envelope: &[u8],
        prefix: CompletedPrefix,
        capture: Option<&[u8]>,
    ) -> Result<CoherentCheckpointReceipt> {
        if previous_boundary.checkpoint != *previous {
            return Err(CheckpointStoreError::Conflict);
        }
        self.write_coherent_boundary(
            previous,
            cursor,
            envelope,
            prefix,
            capture,
            None,
            Some(previous_boundary),
            false,
        )
        .await
    }

    pub(crate) async fn stage_coherent_boundary_rollback(
        &mut self,
        previous: &CheckpointReceipt,
        cursor: StateCursor,
        envelope: &[u8],
        prefix: CompletedPrefix,
        capture: &[u8],
        expected: &apexes_strategy::PeriodicExecutionPrefix,
    ) -> Result<()> {
        self.write_coherent_boundary(
            previous,
            cursor,
            envelope,
            prefix,
            Some(capture),
            Some(expected),
            None,
            true,
        )
        .await
        .map(|_| ())
    }

    pub(crate) async fn publish_selected_coherent_attachment(
        &mut self,
        previous: &CheckpointReceipt,
        cursor: StateCursor,
        envelope: &[u8],
        prefix: CompletedPrefix,
        capture: &[u8],
        selected: &apexes_strategy::PeriodicExecutionPrefix,
    ) -> Result<CoherentCheckpointReceipt> {
        self.write_coherent_boundary(
            previous,
            cursor,
            envelope,
            prefix,
            Some(capture),
            Some(selected),
            None,
            false,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn write_coherent_boundary(
        &mut self,
        previous: &CheckpointReceipt,
        cursor: StateCursor,
        envelope: &[u8],
        prefix: CompletedPrefix,
        capture: Option<&[u8]>,
        selected: Option<&apexes_strategy::PeriodicExecutionPrefix>,
        previous_boundary: Option<&CoherentCheckpointReceipt>,
        rollback: bool,
    ) -> Result<CoherentCheckpointReceipt> {
        if capture.is_some_and(|bytes| bytes.is_empty() || bytes.len() > 68 * 1024 * 1024) {
            return Err(CheckpointStoreError::Boundary);
        }
        let next = verify_checkpoint(envelope, &previous.identity, cursor)?;
        validate_transition(Some(previous), &next)?;
        let lease = self.checkpoint_connection()?;
        let (owner, mut tx, identity_guard) = lease.begin().await?;
        let result = async {
            sqlx::query("SET LOCAL lock_timeout = '250ms'").execute(&mut *tx).await?;
            sqlx::query("SET LOCAL statement_timeout = '5s'").execute(&mut *tx).await?;
            // The one-time claim is the only eligible predecessor. No
            // inferred history or checkpoint publication from legacy runs.
            let claim: Option<(String,String)> = sqlx::query_as(
                "SELECT owner, receipt FROM strategy_checkpoint_startup_claim WHERE singleton FOR UPDATE NOWAIT",
            ).fetch_optional(&mut *tx).await?;
            let previous_json = serde_json::to_string(previous).map_err(|_| CheckpointStoreError::Corrupt)?;
            if claim != Some((owner.to_owned(), previous_json)) {
                return Err(CheckpointStoreError::Boundary);
            }
            lock_terminal_boundary(&mut tx).await?;
            select_head(&mut tx, owner, Some(previous)).await?;
            lock_batch(&mut tx).await?;
            let previous_boundary_json = if let Some(previous_boundary) = previous_boundary {
                let encoded = serde_json::to_string(previous_boundary)
                    .map_err(|_| CheckpointStoreError::Corrupt)?;
                let stored: Option<(String, String)> = sqlx::query_as(
                    "SELECT owner,receipt FROM strategy_checkpoint_boundary WHERE singleton FOR UPDATE NOWAIT",
                )
                .fetch_optional(&mut *tx).await?;
                if stored != Some((owner.to_owned(), encoded.clone())) {
                    return Err(CheckpointStoreError::Boundary);
                }
                let batch_exists: bool = sqlx::query_scalar(
                    "SELECT EXISTS(SELECT 1 FROM strategy_checkpoint_batch) OR EXISTS(SELECT 1 FROM strategy_checkpoint_batch_members)",
                ).fetch_one(&mut *tx).await?;
                if batch_exists {
                    return Err(CheckpointStoreError::Boundary);
                }
                Some(encoded)
            } else {
                require_absent(&mut tx).await?;
                None
            };
            let mut receipt = witness(&mut tx, prefix, next.clone()).await?;
            if let Some(expected) = selected {
                let rows = periodic_rows(&mut tx, &receipt).await?;
                let actual = apexes_strategy::PeriodicExecutionPrefix {
                    owner_sha256: format!("{:x}", Sha256::digest(owner.as_bytes())),
                    rows,
                    run_scope: receipt.run_scope,
                    last_intent: receipt.last_intent,
                    fill_sequence: receipt.fill_sequence,
                    terminal_sequence: receipt.terminal_sequence,
                    order_count: receipt.order_count,
                    fill_count: receipt.fill_count,
                    journal_sha256: receipt.journal_sha256.clone(),
                    ems: receipt.ems.as_ref().map(apexes_strategy::PeriodicEmsPrefix::from),
                };
                if !actual.valid_rows() || &actual != expected {
                    return Err(CheckpointStoreError::JournalChanged);
                }
            }
            receipt.capture_sha256 = capture.map(|bytes| format!("{:x}",Sha256::digest(bytes)));
            let head_json = serde_json::to_string(&next).map_err(|_| CheckpointStoreError::Corrupt)?;
            write_head(&mut tx, owner, Some(previous), &next, &head_json, envelope).await?;
            let receipt_json = serde_json::to_string(&receipt).map_err(|_| CheckpointStoreError::Corrupt)?;
            if let Some(previous_boundary_json) = previous_boundary_json {
                let updated = sqlx::query(
                    "UPDATE strategy_checkpoint_boundary SET receipt=$1,capture=$2
                     WHERE singleton AND owner=$3 AND receipt=$4",
                )
                .bind(receipt_json)
                .bind(capture)
                .bind(owner)
                .bind(previous_boundary_json)
                .execute(&mut *tx).await?;
                if updated.rows_affected() != 1 {
                    return Err(CheckpointStoreError::Boundary);
                }
            } else {
                sqlx::query("INSERT INTO strategy_checkpoint_boundary (singleton, owner, receipt, capture) VALUES (TRUE,$1,$2,$3)")
                    .bind(owner).bind(receipt_json).bind(capture).execute(&mut *tx).await?;
            }
            Ok(receipt)
        }.await;
        let result = identity_guard.qualify(&mut tx, result).await;
        if rollback {
            // Never expose a receipt for an uncommitted boundary.
            tx.rollback().await?;
            result
        } else {
            finish(tx, result).await
        }
    }

    /// Exercise the actual owner-bound head and terminal boundary write
    /// inside a mandatory rollback transaction. No committed batch records,
    /// commit branch, or acknowledgement is returned.
    pub(crate) async fn stage_periodic_batch_rollback(
        &mut self,
        previous: &CheckpointReceipt,
        members: &[RollbackBatchMember<'_>],
        batch_sha256: &str,
        prefix: CompletedPrefix,
    ) -> Result<()> {
        let member_json = validate_staging_batch(previous, members, batch_sha256)?;
        let lease = self.checkpoint_connection()?;
        let (owner, mut tx, identity_guard) = lease.begin().await?;
        let result = stage_locked_batch(
            &mut tx,
            owner,
            previous,
            members,
            batch_sha256,
            &member_json,
            prefix,
        )
        .await;
        let result = identity_guard.qualify(&mut tx, result).await;
        tx.rollback().await?;
        result.map(|_| ())
    }

    pub(crate) async fn publish_periodic_batch(
        &mut self,
        previous: &CheckpointReceipt,
        members: &[RollbackBatchMember<'_>],
        batch_sha256: &str,
        prefix: CompletedPrefix,
    ) -> std::result::Result<CoherentCheckpointReceipt, BatchPublicationError> {
        use BatchPublicationError as E;
        let json =
            validate_staging_batch(previous, members, batch_sha256).map_err(|_| E::NotAttempted)?;
        let lease = self.checkpoint_connection().map_err(|_| E::NotAttempted)?;
        let (owner, mut tx, identity_guard) = lease.begin().await.map_err(|_| E::NotAttempted)?;
        match stage_locked_batch(
            &mut tx,
            owner,
            previous,
            members,
            batch_sha256,
            &json,
            prefix,
        )
        .await
        {
            Ok(receipt) => {
                if identity_guard.verify(&mut tx).await.is_err() {
                    tx.rollback().await.map_err(|_| E::Unknown)?;
                    return Err(E::RolledBack);
                }
                // A COMMIT error is conservatively unknown, even if the
                // server may have rolled back. Never retry this writer.
                tx.commit().await.map_err(|_| E::Unknown)?;
                Ok(receipt)
            }
            Err(_) => {
                tx.rollback().await.map_err(|_| E::Unknown)?;
                Err(E::RolledBack)
            }
        }
    }

    /// Exact restart-safe inspection, not a startup selection. The
    /// caller supplies the independently selected full chain and terminal
    /// receipt; no discovery or fallback to an earlier member.
    pub async fn inspect_acknowledged_periodic_batch(
        &mut self,
        previous: &CheckpointReceipt,
        members: &[RollbackBatchMember<'_>],
        batch_sha256: &str,
        expected: &CoherentCheckpointReceipt,
    ) -> Result<()> {
        match self
            .resolve_periodic_batch_commit(previous, members, batch_sha256, expected)
            .await?
        {
            BatchCommitState::Acknowledged => Ok(()),
            BatchCommitState::OriginalUnchanged => Err(CheckpointStoreError::Missing),
        }
    }

    pub async fn resolve_periodic_batch_commit(
        &mut self,
        previous: &CheckpointReceipt,
        members: &[RollbackBatchMember<'_>],
        batch_sha256: &str,
        expected: &CoherentCheckpointReceipt,
    ) -> Result<BatchCommitState> {
        let member_json = validate_staging_batch(previous, members, batch_sha256)?;
        let final_member = members.last().ok_or(CheckpointStoreError::Boundary)?;
        if terminal_receipt(final_member) != *expected {
            return Err(CheckpointStoreError::Conflict);
        }
        let lease = self.checkpoint_connection()?;
        if hash_bytes(lease.owner.as_bytes()) != final_member.execution.owner_sha256 {
            return Err(CheckpointStoreError::Owner);
        }
        let (owner, mut tx, identity_guard) = lease.begin().await?;
        let result = async {
            sqlx::query("SET LOCAL lock_timeout = '250ms'").execute(&mut *tx).await?;
            sqlx::query("SET LOCAL statement_timeout = '5s'").execute(&mut *tx).await?;
            let claim: Option<(String,String)> = sqlx::query_as("SELECT owner,receipt FROM strategy_checkpoint_startup_claim WHERE singleton FOR SHARE NOWAIT")
                .fetch_optional(&mut *tx).await?;
            let original = serde_json::to_string(previous).map_err(|_| CheckpointStoreError::Corrupt)?;
            if claim != Some((owner.to_owned(),original)) {return Err(CheckpointStoreError::Conflict);}
            lock_terminal_boundary(&mut tx).await?;
            // Absence is a positive, locked assertion, never inferred
            // from failed acknowledged inspection. The original head and
            // exact final journal must still match the selected attempt.
            let exists: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM strategy_checkpoint_boundary)")
                .fetch_one(&mut *tx).await?;
            if !exists {
                select_head(&mut tx,owner,Some(previous)).await?.ok_or(CheckpointStoreError::Missing)?;
                let actual = witness(&mut tx,CompletedPrefix {
                    run_scope:expected.run_scope,last_intent:expected.last_intent,
                    fill_sequence:expected.fill_sequence,terminal_sequence:expected.terminal_sequence,
                    parent_callbacks: Vec::new(),
                }, expected.checkpoint.clone()).await?;
                if actual.journal_sha256 != expected.journal_sha256
                    || periodic_rows(&mut tx,&actual).await? != final_member.execution.rows {
                    return Err(CheckpointStoreError::JournalChanged);
                }
                lock_batch(&mut tx).await?;
                require_absent(&mut tx).await?;
                return Ok(BatchCommitState::OriginalUnchanged);
            }
            let (envelope,capture) = verify_boundary(&mut tx,owner,expected).await?;
            if envelope != final_member.envelope || capture.as_deref() != Some(final_member.capture)
                || periodic_rows(&mut tx,expected).await? != final_member.execution.rows
            { return Err(CheckpointStoreError::JournalChanged); }
            lock_batch(&mut tx).await?;
            verify_batch_rows(&mut tx,owner,previous,members,&member_json,batch_sha256).await?;
            Ok(BatchCommitState::Acknowledged)
        }.await;
        let result = identity_guard.qualify(&mut tx, result).await;
        tx.rollback().await?;
        result
    }

    /// Inspect a candidate while the original head and claim remain intact.
    /// Roll back even on success; no boundary row or head is written.
    pub(crate) async fn inspect_periodic_prefix(
        &mut self,
        previous: &CheckpointReceipt,
        cursor: StateCursor,
        envelope: &[u8],
        prefix: CompletedPrefix,
    ) -> Result<apexes_strategy::PeriodicExecutionPrefix> {
        self.inspect_candidate_prefix(previous, cursor, envelope, prefix, false)
            .await
            .map(|(prefix, _)| prefix)
    }

    pub(crate) async fn inspect_selected_coherent_candidate(
        &mut self,
        previous: &CheckpointReceipt,
        cursor: StateCursor,
        envelope: &[u8],
        prefix: CompletedPrefix,
        selected: &apexes_strategy::PeriodicExecutionPrefix,
    ) -> Result<CoherentRecoverySnapshot> {
        let (actual, snapshot) = self
            .inspect_candidate_prefix(previous, cursor, envelope, prefix, true)
            .await?;
        if &actual != selected {
            return Err(CheckpointStoreError::JournalChanged);
        }
        snapshot.ok_or(CheckpointStoreError::Corrupt)
    }

    async fn inspect_candidate_prefix(
        &mut self,
        previous: &CheckpointReceipt,
        cursor: StateCursor,
        envelope: &[u8],
        prefix: CompletedPrefix,
        include_snapshot: bool,
    ) -> Result<(
        apexes_strategy::PeriodicExecutionPrefix,
        Option<CoherentRecoverySnapshot>,
    )> {
        let next = verify_checkpoint(envelope, &previous.identity, cursor)?;
        validate_transition(Some(previous), &next)?;
        let lease = self.checkpoint_connection()?;
        let (owner, mut tx, identity_guard) = lease.begin().await?;
        let result = async {
            sqlx::query("SET LOCAL lock_timeout = '250ms'").execute(&mut *tx).await?;
            sqlx::query("SET LOCAL statement_timeout = '5s'").execute(&mut *tx).await?;
            let claim: Option<(String,String)> = sqlx::query_as(
                "SELECT owner, receipt FROM strategy_checkpoint_startup_claim WHERE singleton FOR UPDATE NOWAIT",
            ).fetch_optional(&mut *tx).await?;
            let expected=serde_json::to_string(previous).map_err(|_|CheckpointStoreError::Corrupt)?;
            if claim != Some((owner.to_owned(),expected)) {return Err(CheckpointStoreError::Boundary);}
            sqlx::query("LOCK TABLE strategy_checkpoint_boundary IN SHARE MODE NOWAIT").execute(&mut *tx).await?;
            select_head(&mut tx,owner,Some(previous)).await?;
            let row=witness(&mut tx,prefix,next).await?;
            let rows = periodic_rows(&mut tx, &row).await?;
            sqlx::query("LOCK TABLE strategy_checkpoint_batch, strategy_checkpoint_batch_members IN SHARE MODE NOWAIT").execute(&mut *tx).await?;
            require_absent(&mut tx).await?;
            let result = apexes_strategy::PeriodicExecutionPrefix {
                owner_sha256: format!("{:x}", Sha256::digest(owner.as_bytes())),
                rows,
                run_scope:row.run_scope,last_intent:row.last_intent,
                fill_sequence:row.fill_sequence,terminal_sequence:row.terminal_sequence,
                order_count:row.order_count,fill_count:row.fill_count,journal_sha256:row.journal_sha256.clone(),
                ems: row.ems.as_ref().map(apexes_strategy::PeriodicEmsPrefix::from),
            };
            if !result.valid_rows() {return Err(CheckpointStoreError::Boundary);}
            let snapshot = if include_snapshot {
                Some(read_recovery_snapshot(&mut tx, &row, envelope.to_vec(), None).await?)
            } else { None };
            Ok((result,snapshot))
        }.await;
        let result = identity_guard.qualify(&mut tx, result).await;
        tx.rollback().await?;
        result
    }

    /// Read-only qualification against an independently retained exact
    /// receipt. This is intentionally not a restore/startup API.
    pub async fn verify_coherent_boundary(
        &mut self,
        expected: &CoherentCheckpointReceipt,
    ) -> Result<()> {
        let lease = self.checkpoint_connection()?;
        let (owner, mut tx, identity_guard) = lease.begin().await?;
        let result = async {
            sqlx::query("SET LOCAL lock_timeout = '250ms'")
                .execute(&mut *tx)
                .await?;
            sqlx::query("SET LOCAL statement_timeout = '5s'")
                .execute(&mut *tx)
                .await?;
            lock_terminal_boundary(&mut tx).await?;
            verify_boundary(&mut tx, owner, expected).await.map(|_| ())
        }
        .await;
        let result = identity_guard.qualify(&mut tx, result).await;
        finish(tx, result).await
    }

    /// Consume the independently selected coherent boundary exactly once.
    /// The predecessor claim, coherent receipt, OMS/EMS journal witness and
    /// recovery snapshot are verified in one transaction. A committed claim
    /// is intentionally not retryable: a lost response or process crash must
    /// be reconciled operationally rather than replaying lifecycle callbacks.
    pub async fn claim_coherent_recovery_startup(
        &mut self,
        previous: &CheckpointReceipt,
        expected: &CoherentCheckpointReceipt,
        owner_sha256: &str,
        ems_postgres_url: &str,
    ) -> Result<CoherentRecoverySnapshot> {
        if !matches!(expected.version, 1 | 2)
            || (expected.version == 1 && expected.ems.is_some())
            || (expected.version == 2 && expected.ems.is_none())
            || !(0..=2048).contains(&expected.order_count)
            || !(0..=8192).contains(&expected.fill_count)
        {
            return Err(CheckpointStoreError::Boundary);
        }
        let encoded_boundary =
            serde_json::to_string(expected).map_err(|_| CheckpointStoreError::Corrupt)?;
        if encoded_boundary.len() > 32_768 {
            return Err(CheckpointStoreError::Boundary);
        }
        let boundary_sha256 = format!("{:x}", Sha256::digest(encoded_boundary.as_bytes()));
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
            validate_transition(Some(previous), &expected.checkpoint)?;
            sqlx::query("SET LOCAL lock_timeout = '250ms'")
                .execute(&mut *tx).await?;
            sqlx::query("SET LOCAL statement_timeout = '5s'")
                .execute(&mut *tx).await?;
            sqlx::query("SET LOCAL synchronous_commit = on")
                .execute(&mut *tx).await?;
            sqlx::query("LOCK TABLE strategy_coherent_startup_claim IN SHARE ROW EXCLUSIVE MODE NOWAIT")
                .execute(&mut *tx).await?;
            let predecessor = serde_json::to_string(previous)
                .map_err(|_| CheckpointStoreError::Corrupt)?;
            let existing: Option<(String, String, String, String)> = sqlx::query_as(
                "SELECT owner,predecessor,receipt,boundary_sha256
                 FROM strategy_coherent_startup_claim WHERE singleton FOR UPDATE NOWAIT",
            ).fetch_optional(&mut *tx).await?;
            if let Some((claimed_owner, old_predecessor, old_receipt, old_digest)) = existing {
                if claimed_owner != owner {
                    return Err(CheckpointStoreError::Owner);
                }
                if old_receipt == encoded_boundary {
                    return Err(CheckpointStoreError::CoherentAlreadyClaimed);
                }
                let prior_boundary: CoherentCheckpointReceipt = serde_json::from_str(&old_receipt)
                    .map_err(|_| CheckpointStoreError::Corrupt)?;
                let prior_predecessor: CheckpointReceipt = serde_json::from_str(&old_predecessor)
                    .map_err(|_| CheckpointStoreError::Corrupt)?;
                if serde_json::to_string(&prior_boundary).map_err(|_| CheckpointStoreError::Corrupt)? != old_receipt
                    || serde_json::to_string(&prior_predecessor).map_err(|_| CheckpointStoreError::Corrupt)? != old_predecessor
                    || format!("{:x}", Sha256::digest(old_receipt.as_bytes())) != old_digest
                    || prior_boundary.checkpoint != *previous
                {
                    return Err(CheckpointStoreError::Conflict);
                }
                validate_transition(Some(&prior_predecessor), &prior_boundary.checkpoint)?;
                if prior_boundary.checkpoint != *previous
                {
                    return Err(CheckpointStoreError::Conflict);
                }
            }
            let prior_claim: Option<(String, String)> = sqlx::query_as(
                "SELECT owner, receipt FROM strategy_checkpoint_startup_claim WHERE singleton FOR UPDATE NOWAIT",
            ).fetch_optional(&mut *tx).await?;
            if prior_claim != Some((owner.to_owned(), predecessor.clone())) {
                return Err(CheckpointStoreError::Conflict);
            }
            lock_terminal_boundary(&mut tx).await?;
            let (envelope, capture) = verify_boundary(&mut tx, owner, expected).await?;
            let snapshot = read_recovery_snapshot(&mut tx, expected, envelope, capture).await?;
            if let Some(ems) = snapshot.ems.as_ref() {
                let lifecycle = ems.lifecycle()?;
                lifecycle.validate_orders(&snapshot.orders)?;
                lifecycle.child_execution_views(&snapshot.orders, &snapshot.fills)?;
            } else if expected.version == 2 {
                return Err(CheckpointStoreError::Boundary);
            }
            let next_head = serde_json::to_string(&expected.checkpoint)
                .map_err(|_| CheckpointStoreError::Corrupt)?;
            let advanced = sqlx::query(
                "UPDATE strategy_checkpoint_startup_claim SET receipt=$1
                 WHERE singleton AND owner=$2 AND receipt=$3",
            )
            .bind(next_head)
            .bind(owner)
            .bind(&predecessor)
            .execute(&mut *tx).await?;
            if advanced.rows_affected() != 1 {
                return Err(CheckpointStoreError::Conflict);
            }
            sqlx::query("DELETE FROM strategy_coherent_startup_claim WHERE singleton AND owner=$1")
                .bind(owner).execute(&mut *tx).await?;
            sqlx::query(
                "INSERT INTO strategy_coherent_startup_claim
                 (singleton, owner, predecessor, receipt, boundary_sha256)
                 VALUES (TRUE, $1, $2, $3, $4)",
            )
            .bind(owner)
            .bind(predecessor)
            .bind(&encoded_boundary)
            .bind(&boundary_sha256)
            .execute(&mut *tx).await?;
            Ok(snapshot)
        }.await;
        let result = identity_guard.qualify(&mut tx, result).await;
        finish(tx, result).await
    }

    /// Resolve the durable outcome of a coherent claim without retrying it.
    /// The table lock makes an absent row a point-in-time, non-racing
    /// observation relative to cooperating claim writers.
    pub async fn inspect_coherent_startup_claim(
        &mut self,
        previous: &CheckpointReceipt,
        expected: &CoherentCheckpointReceipt,
        owner_sha256: &str,
    ) -> Result<Option<CoherentStartupClaim>> {
        let lease = self.checkpoint_connection()?;
        if format!("{:x}", Sha256::digest(lease.owner.as_bytes())) != owner_sha256 {
            return Err(CheckpointStoreError::Owner);
        }
        let (owner, mut tx, identity_guard) = lease.begin().await?;
        let result = async {
            sqlx::query("SET LOCAL lock_timeout = '250ms'")
                .execute(&mut *tx)
                .await?;
            sqlx::query("SET LOCAL statement_timeout = '5s'")
                .execute(&mut *tx)
                .await?;
            sqlx::query("LOCK TABLE strategy_coherent_startup_claim IN SHARE MODE NOWAIT")
                .execute(&mut *tx)
                .await?;
            let row: Option<(String, String, String, String)> = sqlx::query_as(
                "SELECT owner,predecessor,receipt,boundary_sha256
                 FROM strategy_coherent_startup_claim WHERE singleton FOR SHARE",
            )
            .fetch_optional(&mut *tx)
            .await?;
            let Some((stored_owner, predecessor_json, receipt_json, digest)) = row else {
                return Ok(None);
            };
            if stored_owner != owner {
                return Err(CheckpointStoreError::Owner);
            }
            let predecessor: CheckpointReceipt = serde_json::from_str(&predecessor_json)
                .map_err(|_| CheckpointStoreError::Corrupt)?;
            if serde_json::to_string(&predecessor).map_err(|_| CheckpointStoreError::Corrupt)?
                != predecessor_json
                || &predecessor != previous
            {
                return Err(CheckpointStoreError::Conflict);
            }
            let receipt: CoherentCheckpointReceipt =
                serde_json::from_str(&receipt_json).map_err(|_| CheckpointStoreError::Corrupt)?;
            if serde_json::to_string(&receipt).map_err(|_| CheckpointStoreError::Corrupt)?
                != receipt_json
                || &receipt != expected
            {
                return Err(CheckpointStoreError::Conflict);
            }
            validate_transition(Some(&predecessor), &receipt.checkpoint)?;
            let actual_digest = format!("{:x}", Sha256::digest(receipt_json.as_bytes()));
            if digest != actual_digest {
                return Err(CheckpointStoreError::Corrupt);
            }
            Ok(Some(CoherentStartupClaim {
                owner_sha256: owner_sha256.to_owned(),
                predecessor,
                receipt,
                boundary_sha256: digest,
            }))
        }
        .await;
        let result = identity_guard.qualify(&mut tx, result).await;
        tx.rollback().await?;
        result
    }

    /// Bounded locked snapshot of the independently selected boundary.
    pub async fn inspect_coherent_recovery(
        &mut self,
        previous: &CheckpointReceipt,
        expected: &CoherentCheckpointReceipt,
        owner_sha256: &str,
        ems_postgres_url: &str,
    ) -> Result<CoherentRecoverySnapshot> {
        // The boundary witness validates direct OMS rows and, for v2,
        // the complete EMS parent/child/allocation journal plus the exact
        // callback prefix. Snapshot all OMS orders/fills only after that
        // combined witness has been re-derived under the same journal lock.
        if !matches!(expected.version, 1 | 2)
            || (expected.version == 1 && expected.ems.is_some())
            || (expected.version == 2 && expected.ems.is_none())
        {
            return Err(CheckpointStoreError::Boundary);
        }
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
            if !(0..=2048).contains(&expected.order_count)
                || !(0..=8192).contains(&expected.fill_count) {
                return Err(CheckpointStoreError::Boundary);
            }
            validate_transition(Some(previous), &expected.checkpoint)?;
            sqlx::query("SET LOCAL lock_timeout = '250ms'").execute(&mut *tx).await?;
            sqlx::query("SET LOCAL statement_timeout = '5s'").execute(&mut *tx).await?;
            let claim: Option<(String, String)> = sqlx::query_as(
                "SELECT owner, receipt FROM strategy_checkpoint_startup_claim WHERE singleton FOR SHARE NOWAIT",
            ).fetch_optional(&mut *tx).await?;
            let encoded = serde_json::to_string(previous).map_err(|_| CheckpointStoreError::Corrupt)?;
            let direct_claim = claim == Some((owner.to_owned(), encoded.clone()));
            let claimed_boundary = if direct_claim {
                false
            } else {
                let receipt_json = serde_json::to_string(expected)
                    .map_err(|_| CheckpointStoreError::Corrupt)?;
                let next_head = serde_json::to_string(&expected.checkpoint)
                    .map_err(|_| CheckpointStoreError::Corrupt)?;
                let durable: Option<(String, String, String)> = sqlx::query_as(
                    "SELECT owner,predecessor,receipt FROM strategy_coherent_startup_claim WHERE singleton",
                ).fetch_optional(&mut *tx).await?;
                durable == Some((owner.to_owned(), encoded, receipt_json))
                    && claim == Some((owner.to_owned(), next_head))
            };
            if !direct_claim && !claimed_boundary {
                return Err(CheckpointStoreError::Conflict);
            }
            lock_terminal_boundary(&mut tx).await?;
            let (envelope, capture) = verify_boundary(&mut tx, owner, expected).await?;
            read_recovery_snapshot(&mut tx, expected, envelope, capture).await
        }.await;
        let result = identity_guard.qualify(&mut tx, result).await;
        finish(tx, result).await
    }
}

/// Read-only proof that a coherent startup claim committed. This is useful
/// after an uncertain commit response, but it is not a retry token and does
/// not authorize state application, callback replay, or live execution.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CoherentStartupClaim {
    pub owner_sha256: String,
    pub predecessor: CheckpointReceipt,
    pub receipt: CoherentCheckpointReceipt,
    pub boundary_sha256: String,
}

/// Exact journal and envelope selected by a read-only inspection.
/// Not an exchange reconciliation result or permission to trade.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EmsRecoverySnapshot {
    /// Exact v2 witness independently selected by the caller.
    pub receipt: EmsCheckpointReceipt,
    /// Canonical JSONB text for parent rows in UUID order. Keep text so
    /// PostgreSQL NUMERIC values are never rounded through JSON f64.
    pub parents: Vec<String>,
    /// Canonical JSONB text for parent-child link rows in parent/child UUID order.
    pub child_links: Vec<String>,
    /// Canonical JSONB text for capital-allocation rows in UUID order.
    pub allocations: Vec<String>,
}

/// Typed, read-only projection of the EMS portion of a selected coherent
/// checkpoint. It deliberately contains no executable scheduler state: a
/// caller must still reconcile each child with the exchange before restart.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EmsLifecycleSnapshot {
    pub callbacks: Vec<EmsParentCallbackReceipt>,
    pub parents: Vec<EmsParentLifecycle>,
    pub child_links: Vec<EmsChildLifecycleLink>,
    pub allocation_ids: Vec<Uuid>,
    /// Canonical allocation rows retain every exact budget/commission value.
    pub allocation_rows: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EmsParentLifecycle {
    pub id: Uuid,
    pub symbol: String,
    pub venue: String,
    pub side: String,
    pub status: String,
    pub intent_scope: Uuid,
    pub intent_ordinal: u64,
    pub dispatch_pending: bool,
    pub pending_dispatch_id: Option<Uuid>,
    pub pending_dispatch_quantity: Option<String>,
    /// Full canonical row, including exact NUMERIC and scheduler parameters.
    pub canonical_row: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EmsChildLifecycleLink {
    pub parent_order_id: Uuid,
    pub child_order_id: Uuid,
    pub sequence_number: i64,
    pub dispatch_id: Uuid,
}

/// Exact OMS execution facts joined to one retained EMS child link. This is
/// evidence for reconciliation, not a reconstructed scheduler or callback.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EmsChildExecutionSnapshot {
    pub parent_order_id: Uuid,
    pub child_order_id: Uuid,
    pub sequence_number: i64,
    pub dispatch_id: Uuid,
    pub exchange_order_id: Option<String>,
    pub status: apexes_core::OrderStatus,
    pub quantity: Decimal,
    pub filled_quantity: Decimal,
    pub fills: Vec<EmsChildFillSnapshot>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EmsChildFillSnapshot {
    pub id: Uuid,
    pub exchange_trade_id: String,
    pub price: Decimal,
    pub quantity: Decimal,
    pub fee: Decimal,
    pub fee_currency: Option<String>,
    pub filled_at: chrono::DateTime<chrono::Utc>,
}

impl EmsRecoverySnapshot {
    /// Produce a typed callback/lifecycle view after rechecking the complete
    /// offline witness. This is inspection evidence only; it does not restore
    /// EMS scheduling, issue callbacks, or authorize live order submission.
    pub fn lifecycle(&self) -> Result<EmsLifecycleSnapshot> {
        self.verify()?;
        let parents = self
            .parents
            .iter()
            .map(|text| {
                let row: serde_json::Value =
                    serde_json::from_str(text).map_err(|_| CheckpointStoreError::Corrupt)?;
                let string = |key: &str| {
                    row.get(key)
                        .and_then(serde_json::Value::as_str)
                        .map(str::to_owned)
                        .ok_or(CheckpointStoreError::Corrupt)
                };
                let uuid = |key: &str| {
                    row.get(key)
                        .and_then(serde_json::Value::as_str)
                        .and_then(|value| Uuid::parse_str(value).ok())
                        .ok_or(CheckpointStoreError::Corrupt)
                };
                let optional_uuid = |key: &str| -> Result<Option<Uuid>> {
                    match row.get(key) {
                        Some(value) if value.is_null() => Ok(None),
                        Some(value) => value
                            .as_str()
                            .and_then(|value| Uuid::parse_str(value).ok())
                            .map(Some)
                            .ok_or(CheckpointStoreError::Corrupt),
                        None => Err(CheckpointStoreError::Corrupt),
                    }
                };
                let optional_decimal = |key: &str| -> Result<Option<String>> {
                    match row.get(key) {
                        Some(value) if value.is_null() => Ok(None),
                        Some(value) => value
                            .as_str()
                            .map(str::to_owned)
                            .or_else(|| value.as_number().map(ToString::to_string))
                            .map(Some)
                            .ok_or(CheckpointStoreError::Corrupt),
                        None => Err(CheckpointStoreError::Corrupt),
                    }
                };
                Ok(EmsParentLifecycle {
                    id: uuid("id")?,
                    symbol: string("symbol")?,
                    venue: string("venue")?,
                    side: string("side")?,
                    status: string("status")?,
                    intent_scope: uuid("intent_scope")?,
                    intent_ordinal: row
                        .get("intent_ordinal")
                        .and_then(serde_json::Value::as_u64)
                        .ok_or(CheckpointStoreError::Corrupt)?,
                    dispatch_pending: row
                        .get("dispatch_pending")
                        .and_then(serde_json::Value::as_bool)
                        .ok_or(CheckpointStoreError::Corrupt)?,
                    pending_dispatch_id: optional_uuid("pending_dispatch_id")?,
                    pending_dispatch_quantity: optional_decimal("pending_dispatch_quantity")?,
                    canonical_row: text.clone(),
                })
            })
            .collect::<Result<Vec<_>>>()?;
        let child_links = self
            .child_links
            .iter()
            .map(|text| {
                let row: serde_json::Value =
                    serde_json::from_str(text).map_err(|_| CheckpointStoreError::Corrupt)?;
                let uuid = |key: &str| {
                    row.get(key)
                        .and_then(serde_json::Value::as_str)
                        .and_then(|value| Uuid::parse_str(value).ok())
                        .ok_or(CheckpointStoreError::Corrupt)
                };
                Ok(EmsChildLifecycleLink {
                    parent_order_id: uuid("parent_order_id")?,
                    child_order_id: uuid("child_order_id")?,
                    sequence_number: row
                        .get("sequence_number")
                        .and_then(serde_json::Value::as_i64)
                        .ok_or(CheckpointStoreError::Corrupt)?,
                    dispatch_id: uuid("dispatch_id")?,
                })
            })
            .collect::<Result<Vec<_>>>()?;
        let allocation_ids = self
            .allocations
            .iter()
            .map(|text| {
                let row: serde_json::Value =
                    serde_json::from_str(text).map_err(|_| CheckpointStoreError::Corrupt)?;
                row.get("id")
                    .and_then(serde_json::Value::as_str)
                    .and_then(|value| Uuid::parse_str(value).ok())
                    .ok_or(CheckpointStoreError::Corrupt)
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(EmsLifecycleSnapshot {
            callbacks: self.receipt.parent_callbacks.clone(),
            parents,
            child_links,
            allocation_ids,
            allocation_rows: self.allocations.clone(),
        })
    }
}

impl EmsLifecycleSnapshot {
    /// Cross-check each retained EMS child link against the same coherent
    /// OMS order snapshot. A valid EMS digest alone cannot establish that a
    /// child is present in the OMS journal or belongs to the linked parent.
    pub fn validate_orders(&self, orders: &[apexes_core::Order]) -> Result<()> {
        let parents: HashMap<Uuid, &EmsParentLifecycle> = self
            .parents
            .iter()
            .map(|parent| (parent.id, parent))
            .collect();
        if parents.len() != self.parents.len() {
            return Err(CheckpointStoreError::Corrupt);
        }
        let order_count = orders.len();
        let orders: HashMap<Uuid, &apexes_core::Order> =
            orders.iter().map(|order| (order.id.0, order)).collect();
        if orders.len() != order_count {
            return Err(CheckpointStoreError::Corrupt);
        }
        let mut children = HashSet::with_capacity(self.child_links.len());
        for link in &self.child_links {
            let parent = parents
                .get(&link.parent_order_id)
                .ok_or(CheckpointStoreError::Corrupt)?;
            let child = orders
                .get(&link.child_order_id)
                .ok_or(CheckpointStoreError::Corrupt)?;
            if !children.insert(link.child_order_id)
                || parent.id == link.child_order_id
                || child.symbol != parent.symbol
                || format!("{:?}", child.venue) != parent.venue
                || format!("{:?}", child.side) != parent.side
                || child.asset_class != apexes_core::AssetClass::Spot
            {
                return Err(CheckpointStoreError::Corrupt);
            }
        }
        Ok(())
    }

    /// Join the retained child sequence to OMS orders and fills without
    /// synthesizing missing executions. Every linked child must exist and its
    /// persisted fill total must equal the OMS cumulative quantity.
    pub fn child_execution_views(
        &self,
        orders: &[apexes_core::Order],
        fills: &[crate::schema::FillRow],
    ) -> Result<Vec<EmsChildExecutionSnapshot>> {
        self.validate_orders(orders)?;
        if orders.len() > 2048 || fills.len() > 8192 {
            return Err(CheckpointStoreError::Boundary);
        }
        let by_order: HashMap<Uuid, &apexes_core::Order> =
            orders.iter().map(|order| (order.id.0, order)).collect();
        let child_ids: HashSet<Uuid> = self
            .child_links
            .iter()
            .map(|link| link.child_order_id)
            .collect();
        let mut by_child = HashMap::<Uuid, Vec<EmsChildFillSnapshot>>::new();
        let mut fill_ids = HashSet::with_capacity(fills.len());
        let mut trade_ids = HashSet::with_capacity(fills.len());
        for fill in fills {
            let order = by_order
                .get(&fill.order_id)
                .ok_or(CheckpointStoreError::Corrupt)?;
            if !fill_ids.insert(fill.id)
                || fill.exchange_trade_id.is_empty()
                || !trade_ids.insert((
                    fill.venue.as_str(),
                    fill.symbol.as_str(),
                    fill.exchange_trade_id.as_str(),
                ))
                || fill.symbol != order.symbol
                || fill.venue != format!("{:?}", order.venue)
                || fill.side != format!("{:?}", order.side)
                || fill.price <= Decimal::ZERO
                || fill.quantity <= Decimal::ZERO
                || fill.fee < Decimal::ZERO
            {
                return Err(CheckpointStoreError::Corrupt);
            }
            if child_ids.contains(&fill.order_id) {
                by_child
                    .entry(fill.order_id)
                    .or_default()
                    .push(EmsChildFillSnapshot {
                        id: fill.id,
                        exchange_trade_id: fill.exchange_trade_id.clone(),
                        price: fill.price,
                        quantity: fill.quantity,
                        fee: fill.fee,
                        fee_currency: fill.fee_currency.clone(),
                        filled_at: fill.filled_at,
                    });
            }
        }
        let mut views = Vec::with_capacity(self.child_links.len());
        for link in &self.child_links {
            let order = by_order
                .get(&link.child_order_id)
                .ok_or(CheckpointStoreError::Corrupt)?;
            let mut child_fills = by_child.remove(&link.child_order_id).unwrap_or_default();
            child_fills.sort_by(|left, right| {
                left.filled_at
                    .cmp(&right.filled_at)
                    .then_with(|| left.exchange_trade_id.cmp(&right.exchange_trade_id))
                    .then_with(|| left.id.cmp(&right.id))
            });
            let filled = child_fills.iter().try_fold(Decimal::ZERO, |total, fill| {
                total
                    .checked_add(fill.quantity)
                    .ok_or(CheckpointStoreError::Corrupt)
            })?;
            if filled != order.filled_quantity {
                return Err(CheckpointStoreError::Corrupt);
            }
            views.push(EmsChildExecutionSnapshot {
                parent_order_id: link.parent_order_id,
                child_order_id: link.child_order_id,
                sequence_number: link.sequence_number,
                dispatch_id: link.dispatch_id,
                exchange_order_id: order.exchange_order_id.clone(),
                status: order.status,
                quantity: order.quantity,
                filled_quantity: order.filled_quantity,
                fills: child_fills,
            });
        }
        if by_child.values().any(|child_fills| !child_fills.is_empty()) {
            return Err(CheckpointStoreError::Corrupt);
        }
        views.sort_by_key(|view| (view.parent_order_id, view.sequence_number));
        Ok(views)
    }
}

impl EmsRecoverySnapshot {
    /// Recompute the v2 EMS journal digest without a database. Canonical
    /// JSONB text preserves NUMERIC precision and is hashed byte-for-byte.
    pub fn verify(&self) -> Result<()> {
        fn row_uuid(row: &serde_json::Value, field: &str) -> Result<Uuid> {
            row.get(field)
                .and_then(serde_json::Value::as_str)
                .and_then(|value| Uuid::parse_str(value).ok())
                .ok_or(CheckpointStoreError::Corrupt)
        }

        fn row_text<'a>(row: &'a serde_json::Value, field: &str) -> Result<&'a str> {
            row.get(field)
                .and_then(serde_json::Value::as_str)
                .ok_or(CheckpointStoreError::Corrupt)
        }
        fn hash_row(digest: &mut Sha256, id: Uuid, bytes: &[u8]) {
            digest.update(id.as_bytes());
            digest.update(Sha256::digest(bytes));
        }

        let receipt = &self.receipt;
        if receipt.parent_count <= 0
            || receipt.parent_count > 2048
            || receipt.child_count < 0
            || receipt.child_count > MAX_JOURNAL_ROWS
            || receipt.allocation_count != receipt.parent_count
            || self.parents.len() as i64 != receipt.parent_count
            || self.child_links.len() as i64 != receipt.child_count
            || self.allocations.len() as i64 != receipt.allocation_count
            || receipt.journal_sha256.len() != 64
            || !receipt
                .journal_sha256
                .bytes()
                .all(|b| b.is_ascii_hexdigit())
        {
            return Err(CheckpointStoreError::Corrupt);
        }

        let mut digest = Sha256::new();
        digest.update(b"apexes-coherent-ems-journal-v1\0parents\0");
        digest.update(receipt.parent_count.to_be_bytes());
        let mut parent_ids = Vec::with_capacity(self.parents.len());
        let mut callback_intents = HashSet::with_capacity(receipt.parent_callbacks.len());
        if receipt.parent_callbacks.len() != self.parents.len()
            || receipt.parent_callbacks.iter().any(|callback| {
                callback.parent_id.is_nil()
                    || callback.intent_ordinal == 0
                    || !matches!(
                        callback.phase.as_str(),
                        "completed" | "cancelled" | "failed"
                    )
                    || !callback_intents.insert(callback.intent_ordinal)
            })
        {
            return Err(CheckpointStoreError::Corrupt);
        }
        for (text, callback) in self.parents.iter().zip(&receipt.parent_callbacks) {
            let row: serde_json::Value =
                serde_json::from_str(text).map_err(|_| CheckpointStoreError::Corrupt)?;
            let id = row_uuid(&row, "id")?;
            let status_phase = match row_text(&row, "status")? {
                "Completed" => "completed",
                "Cancelled" => "cancelled",
                "Failed" => "failed",
                _ => return Err(CheckpointStoreError::Corrupt),
            };
            let intent_ordinal = row
                .get("intent_ordinal")
                .and_then(serde_json::Value::as_u64)
                .ok_or(CheckpointStoreError::Corrupt)?;
            let dispatch_pending = row
                .get("dispatch_pending")
                .and_then(serde_json::Value::as_bool)
                .ok_or(CheckpointStoreError::Corrupt)?;
            if parent_ids.last().is_some_and(|previous| *previous >= id)
                || callback.parent_id != id
                || callback.phase != status_phase
                || callback.intent_ordinal != intent_ordinal
                || row
                    .get("intent_scope")
                    .and_then(serde_json::Value::as_str)
                    .is_none()
                || dispatch_pending
                || !row
                    .get("pending_dispatch_id")
                    .is_some_and(serde_json::Value::is_null)
                || !row
                    .get("pending_dispatch_quantity")
                    .is_some_and(serde_json::Value::is_null)
            {
                return Err(CheckpointStoreError::Corrupt);
            }
            parent_ids.push(id);
            hash_row(&mut digest, id, text.as_bytes());
        }

        let parent_set: HashSet<Uuid> = parent_ids.iter().copied().collect();
        digest.update(b"\0children\0");
        digest.update(receipt.child_count.to_be_bytes());
        let mut previous_link: Option<(Uuid, Uuid)> = None;
        let mut sequences = HashMap::<Uuid, HashSet<i64>>::new();
        let mut dispatch_ids = HashSet::with_capacity(self.child_links.len());
        for link_text in &self.child_links {
            let link: serde_json::Value =
                serde_json::from_str(link_text).map_err(|_| CheckpointStoreError::Corrupt)?;
            let parent = row_uuid(&link, "parent_order_id")?;
            let child = row_uuid(&link, "child_order_id")?;
            let dispatch = row_uuid(&link, "dispatch_id")?;
            let sequence = link
                .get("sequence_number")
                .and_then(serde_json::Value::as_i64)
                .filter(|value| *value >= 0)
                .ok_or(CheckpointStoreError::Corrupt)?;
            let key = (parent, child);
            let parent_sequences = sequences.entry(parent).or_default();
            if !parent_sequences.insert(sequence)
                || !dispatch_ids.insert(dispatch)
                || previous_link.is_some_and(|previous| previous >= key)
                || !parent_set.contains(&parent)
            {
                return Err(CheckpointStoreError::Corrupt);
            }
            previous_link = Some(key);
            digest.update(parent.as_bytes());
            digest.update(child.as_bytes());
            digest.update(Sha256::digest(link_text.as_bytes()));
        }

        if sequences
            .values()
            .any(|set| (0..set.len() as i64).any(|sequence| !set.contains(&sequence)))
        {
            return Err(CheckpointStoreError::Corrupt);
        }

        digest.update(b"\0allocations\0");
        digest.update(receipt.allocation_count.to_be_bytes());
        let mut allocation_ids = Vec::with_capacity(self.allocations.len());
        for text in &self.allocations {
            let row: serde_json::Value =
                serde_json::from_str(text).map_err(|_| CheckpointStoreError::Corrupt)?;
            let id = row_uuid(&row, "id")?;
            if allocation_ids
                .last()
                .is_some_and(|previous| *previous >= id)
                || !parent_ids.contains(&id)
            {
                return Err(CheckpointStoreError::Corrupt);
            }
            allocation_ids.push(id);
            hash_row(&mut digest, id, text.as_bytes());
        }
        if allocation_ids != parent_ids
            || receipt.parent_callbacks.len() != parent_ids.len()
            || receipt
                .parent_callbacks
                .iter()
                .zip(&parent_ids)
                .any(|(callback, parent)| callback.parent_id != *parent)
            || format!("{:x}", digest.finalize()) != receipt.journal_sha256
        {
            return Err(CheckpointStoreError::Corrupt);
        }
        Ok(())
    }
}

pub struct CoherentRecoverySnapshot {
    pub envelope: Vec<u8>,
    pub orders: Vec<apexes_core::Order>,
    pub fills: Vec<crate::schema::FillRow>,
    pub capture: Option<Vec<u8>>,
    /// Exact accepted direct order identities and original intent ordinals
    /// from the selected journal; rejected submissions are excluded.
    pub accepted_intents: Vec<(Uuid, Decimal)>,
    /// Exact per-stream delivery order under the verified journal lock.
    /// This is not a cross-stream callback ordering or timing receipt.
    pub fill_delivery_order: Vec<Uuid>,
    pub terminal_delivery_order: Vec<Uuid>,
    /// Complete, bounded EMS state covered by the v2 witness. None for v1.
    pub ems: Option<EmsRecoverySnapshot>,
}

const MAX_EMS_RECOVERY_SNAPSHOT_BYTES: i64 = 64 * 1024 * 1024;

async fn read_ems_recovery_snapshot(
    tx: &mut Transaction<'_, Postgres>,
    receipt: Option<&EmsCheckpointReceipt>,
) -> Result<Option<EmsRecoverySnapshot>> {
    let Some(receipt) = receipt else {
        return Ok(None);
    };
    if receipt.parent_count <= 0
        || receipt.parent_count > 2048
        || receipt.child_count < 0
        || receipt.child_count > MAX_JOURNAL_ROWS
        || receipt.allocation_count != receipt.parent_count
    {
        return Err(CheckpointStoreError::Boundary);
    }
    let bytes: i64 = sqlx::query_scalar(
        "SELECT
           (SELECT COALESCE(SUM(octet_length(to_jsonb(t)::text)),0) FROM parent_orders t)
         + (SELECT COALESCE(SUM(octet_length(to_jsonb(t)::text)),0) FROM parent_order_children t)
         + (SELECT COALESCE(SUM(octet_length(to_jsonb(t)::text)),0) FROM spot_parent_allocations t)",
    )
    .fetch_one(&mut **tx)
    .await?;
    if !(0..=MAX_EMS_RECOVERY_SNAPSHOT_BYTES).contains(&bytes) {
        return Err(CheckpointStoreError::Boundary);
    }
    let parents: Vec<String> =
        sqlx::query_scalar("SELECT to_jsonb(t)::text FROM parent_orders t ORDER BY id")
            .fetch_all(&mut **tx)
            .await?;
    let child_links: Vec<String> = sqlx::query_scalar(
        "SELECT to_jsonb(t)::text FROM parent_order_children t
         ORDER BY parent_order_id,child_order_id",
    )
    .fetch_all(&mut **tx)
    .await?;
    let allocations: Vec<String> =
        sqlx::query_scalar("SELECT to_jsonb(t)::text FROM spot_parent_allocations t ORDER BY id")
            .fetch_all(&mut **tx)
            .await?;
    if parents.len() as i64 != receipt.parent_count
        || child_links.len() as i64 != receipt.child_count
        || allocations.len() as i64 != receipt.allocation_count
    {
        return Err(CheckpointStoreError::Corrupt);
    }
    Ok(Some(EmsRecoverySnapshot {
        receipt: receipt.clone(),
        parents,
        child_links,
        allocations,
    }))
}

// Only called while the selected journal and owner-bound head are locked.
async fn read_recovery_snapshot(
    tx: &mut Transaction<'_, Postgres>,
    expected: &CoherentCheckpointReceipt,
    envelope: Vec<u8>,
    capture: Option<Vec<u8>>,
) -> Result<CoherentRecoverySnapshot> {
    if !(0..=2048).contains(&expected.order_count) || !(0..=8192).contains(&expected.fill_count) {
        return Err(CheckpointStoreError::Boundary);
    }
    let inconsistent: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM orders o WHERE
         o.leverage IS NOT NULL OR o.margin_mode IS NOT NULL OR o.quantity<=0
         OR o.filled_quantity<0 OR o.filled_quantity>o.quantity
         OR (o.status='Filled' AND o.filled_quantity<>o.quantity))
         OR EXISTS(SELECT 1 FROM fills f JOIN orders o ON f.order_id=o.id
           WHERE f.symbol<>o.symbol OR f.venue<>o.venue OR f.side<>o.side
           OR f.price<=0 OR f.fee<0)",
    )
    .fetch_one(&mut **tx)
    .await?;
    if inconsistent {
        return Err(CheckpointStoreError::Corrupt);
    }
    let orders: Vec<crate::schema::OrderRow> = sqlx::query_as("SELECT * FROM orders ORDER BY id")
        .fetch_all(&mut **tx)
        .await?;
    // Match the existing fee-aware Spot recovery ordering.
    let fills: Vec<crate::schema::FillRow> = sqlx::query_as(
        "SELECT * FROM fills ORDER BY filled_at, venue, symbol, length(exchange_trade_id), exchange_trade_id, id",
    ).fetch_all(&mut **tx).await?;
    if orders.len() as i64 != expected.order_count || fills.len() as i64 != expected.fill_count {
        return Err(CheckpointStoreError::Corrupt);
    }
    // Read the original accepted-submission identities under the
    // same verified journal lock, not inferred from final status.
    let accepted_intents: Vec<(Uuid, Decimal)> = sqlx::query_as(
        "SELECT id, intent_ordinal FROM orders
         WHERE submission_state='Accepted' AND ems_parent_id IS NULL ORDER BY id",
    )
    .fetch_all(&mut **tx)
    .await?;
    let orders = orders
        .into_iter()
        .map(apexes_core::Order::try_from)
        .collect::<std::result::Result<Vec<_>, _>>()
        .map_err(|_| CheckpointStoreError::Corrupt)?;
    let fill_delivery_order: Vec<Uuid> =
        sqlx::query_scalar("SELECT id FROM fills ORDER BY delivery_seq")
            .fetch_all(&mut **tx)
            .await?;
    let terminal_delivery_order: Vec<Uuid> = sqlx::query_scalar(
        "SELECT id FROM orders WHERE terminal_delivery_seq IS NOT NULL ORDER BY terminal_delivery_seq",
    ).fetch_all(&mut **tx).await?;
    let terminal_order_count: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM orders WHERE terminal_delivery_seq IS NOT NULL")
            .fetch_one(&mut **tx)
            .await?;
    if fill_delivery_order.len() != fills.len()
        || terminal_delivery_order.len() as i64 != terminal_order_count
    {
        return Err(CheckpointStoreError::Corrupt);
    }
    let ems = read_ems_recovery_snapshot(tx, expected.ems.as_ref()).await?;
    if let Some(ems) = &ems {
        ems.verify()?;
    }
    Ok(CoherentRecoverySnapshot {
        envelope,
        orders,
        fills,
        capture,
        accepted_intents,
        fill_delivery_order,
        terminal_delivery_order,
        ems,
    })
}

async fn verify_boundary(
    tx: &mut Transaction<'_, Postgres>,
    owner: &str,
    expected: &CoherentCheckpointReceipt,
) -> Result<(Vec<u8>, Option<Vec<u8>>)> {
    if !matches!(expected.version, 1 | 2)
        || (expected.version == 1 && expected.ems.is_some())
        || (expected.version == 2 && expected.ems.is_none())
    {
        return Err(CheckpointStoreError::Corrupt);
    }
    let envelope = select_head(tx, owner, Some(&expected.checkpoint))
        .await?
        .ok_or(CheckpointStoreError::Missing)?;
    let row: Option<(String, String, Option<i32>)> = sqlx::query_as(
        "SELECT owner, receipt, octet_length(capture) FROM strategy_checkpoint_boundary WHERE singleton FOR SHARE",
    )
    .fetch_optional(&mut **tx)
    .await?;
    let encoded = serde_json::to_string(expected).map_err(|_| CheckpointStoreError::Corrupt)?;
    let Some((stored_owner, stored_receipt, length)) = row else {
        return Err(CheckpointStoreError::Conflict);
    };
    if stored_owner != owner || stored_receipt != encoded {
        return Err(CheckpointStoreError::Conflict);
    }
    let capture = match (&expected.capture_sha256, length) {
        (None, None) => None,
        (Some(digest), Some(length)) if (1..=68 * 1024 * 1024).contains(&length) => {
            let bytes: Vec<u8> = sqlx::query_scalar(
                "SELECT capture FROM strategy_checkpoint_boundary WHERE singleton",
            )
            .fetch_one(&mut **tx)
            .await?;
            if &format!("{:x}", Sha256::digest(&bytes)) != digest {
                return Err(CheckpointStoreError::Corrupt);
            }
            Some(bytes)
        }
        _ => return Err(CheckpointStoreError::Corrupt),
    };
    let prefix = CompletedPrefix {
        run_scope: expected.run_scope,
        last_intent: expected.last_intent,
        fill_sequence: expected.fill_sequence,
        terminal_sequence: expected.terminal_sequence,
        parent_callbacks: expected
            .ems
            .as_ref()
            .map(|ems| ems.parent_callbacks.clone())
            .unwrap_or_default(),
    };
    let mut actual = witness(tx, prefix, expected.checkpoint.clone()).await?;
    actual.capture_sha256 = capture
        .as_ref()
        .map(|bytes| format!("{:x}", Sha256::digest(bytes)));
    if &actual != expected {
        return Err(CheckpointStoreError::JournalChanged);
    }
    Ok((envelope, capture))
}

#[cfg(test)]
mod ems_snapshot_tests {
    use super::*;
    use serde_json::json;

    fn fixture() -> EmsRecoverySnapshot {
        let parent = Uuid::from_u128(1);
        let child_a = Uuid::from_u128(2);
        let child_b = Uuid::from_u128(4);
        let dispatch_a = Uuid::from_u128(3);
        let dispatch_b = Uuid::from_u128(5);
        let parents = vec![
            json!({
                "id": parent,
                "symbol": "BTCUSDT",
                "venue": "Binance",
                "side": "Buy",
                "status": "Completed",
                "intent_scope": Uuid::from_u128(9),
                "intent_ordinal": 1,
                "dispatch_pending": false,
                "pending_dispatch_id": null,
                "pending_dispatch_quantity": null
            })
            .to_string(),
        ];
        let child_links = vec![
            json!({"parent_order_id":parent,"child_order_id":child_a,"sequence_number":0,"dispatch_id":dispatch_a}).to_string(),
            json!({"parent_order_id":parent,"child_order_id":child_b,"sequence_number":1,"dispatch_id":dispatch_b}).to_string(),
        ];
        let allocations = vec![json!({"id": parent}).to_string()];
        let mut digest = Sha256::new();
        digest.update(b"apexes-coherent-ems-journal-v1\0parents\0");
        digest.update(1_i64.to_be_bytes());
        digest.update(parent.as_bytes());
        digest.update(Sha256::digest(parents[0].as_bytes()));
        digest.update(b"\0children\0");
        digest.update(2_i64.to_be_bytes());
        for (child, link) in [(child_a, &child_links[0]), (child_b, &child_links[1])] {
            digest.update(parent.as_bytes());
            digest.update(child.as_bytes());
            digest.update(Sha256::digest(link.as_bytes()));
        }
        digest.update(b"\0allocations\0");
        digest.update(1_i64.to_be_bytes());
        digest.update(parent.as_bytes());
        digest.update(Sha256::digest(allocations[0].as_bytes()));
        EmsRecoverySnapshot {
            receipt: EmsCheckpointReceipt {
                parent_count: 1,
                child_count: 2,
                allocation_count: 1,
                journal_sha256: format!("{:x}", digest.finalize()),
                parent_callbacks: vec![EmsParentCallbackReceipt {
                    parent_id: parent,
                    intent_ordinal: 1,
                    phase: "completed".into(),
                }],
            },
            parents,
            child_links,
            allocations,
        }
    }

    #[test]
    fn offline_ems_snapshot_recomputes_the_exact_journal_digest() {
        let snapshot = fixture();
        snapshot.verify().unwrap();
        let lifecycle = snapshot.lifecycle().unwrap();
        assert_eq!(lifecycle.parents.len(), 1);
        assert_eq!(lifecycle.parents[0].status, "Completed");
        assert_eq!(lifecycle.parents[0].intent_ordinal, 1);
        assert_eq!(lifecycle.child_links.len(), 2);
        assert_eq!(lifecycle.child_links[0].sequence_number, 0);
        assert_eq!(lifecycle.child_links[1].sequence_number, 1);
        assert_eq!(lifecycle.allocation_ids, vec![Uuid::from_u128(1)]);
        assert_eq!(lifecycle.callbacks, snapshot.receipt.parent_callbacks);

        let mut changed_parent = snapshot.clone();
        changed_parent.parents[0] = json!({"id": Uuid::from_u128(6)}).to_string();
        assert!(changed_parent.verify().is_err());

        let mut changed_child = snapshot.clone();
        let mut link: serde_json::Value =
            serde_json::from_str(&changed_child.child_links[1]).unwrap();
        link["sequence_number"] = json!(2);
        changed_child.child_links[1] = link.to_string();
        assert!(changed_child.verify().is_err());

        let mut duplicate_dispatch = snapshot;
        let first: serde_json::Value =
            serde_json::from_str(&duplicate_dispatch.child_links[0]).unwrap();
        let mut second: serde_json::Value =
            serde_json::from_str(&duplicate_dispatch.child_links[1]).unwrap();
        second["dispatch_id"] = first["dispatch_id"].clone();
        duplicate_dispatch.child_links[1] = second.to_string();
        assert!(duplicate_dispatch.verify().is_err());
    }

    #[test]
    fn offline_ems_snapshot_refuses_callback_and_allocation_drift() {
        let snapshot = fixture();
        let mut changed_phase = snapshot.clone();
        changed_phase.receipt.parent_callbacks[0].phase = "scheduling".into();
        assert!(changed_phase.verify().is_err());

        let mut changed_intent = snapshot.clone();
        changed_intent.receipt.parent_callbacks[0].intent_ordinal = 0;
        assert!(changed_intent.verify().is_err());

        let mut changed_allocation = snapshot;
        changed_allocation.allocations[0] = json!({"id": Uuid::from_u128(8)}).to_string();
        assert!(changed_allocation.verify().is_err());
    }
}

#[cfg(test)]
mod periodic_ems_terminal_tests {
    use super::*;

    #[test]
    fn batch_terminal_receipt_preserves_ems_prefix() {
        let checkpoint = CheckpointReceipt {
            identity: apexes_strategy::checkpoint::StateIdentity {
                strategy: "fixture".into(),
                revision: "v1".into(),
                config_sha256: "a".repeat(64),
                scope: "fixture".into(),
                payload_version: 1,
            },
            cursor: apexes_strategy::checkpoint::StateCursor {
                ordinal: 2,
                observed_at: chrono::DateTime::from_timestamp(1_800_000_000, 0).unwrap(),
            },
            envelope_sha256: "b".repeat(64),
        };
        let execution = apexes_strategy::PeriodicExecutionPrefix {
            owner_sha256: "c".repeat(64),
            rows: apexes_strategy::periodic_journal::PeriodicJournalRows {
                orders: vec![],
                fills: vec![],
            },
            run_scope: Uuid::from_u128(9),
            last_intent: 1,
            fill_sequence: 0,
            terminal_sequence: 0,
            order_count: 0,
            fill_count: 0,
            journal_sha256: "d".repeat(64),
            ems: Some(apexes_strategy::PeriodicEmsPrefix {
                parent_count: 1,
                child_count: 0,
                allocation_count: 1,
                journal_sha256: "e".repeat(64),
                parent_callbacks: vec![apexes_strategy::PeriodicEmsParentCallback {
                    parent_id: Uuid::from_u128(7),
                    intent_ordinal: 1,
                    phase: "failed".into(),
                }],
            }),
        };
        let member = RollbackBatchMember {
            checkpoint: &checkpoint,
            execution: &execution,
            envelope: b"envelope",
            capture: b"capture",
            attachment: b"attachment",
            candidate_sha256: &"f".repeat(64),
            attachment_sha256: &"1".repeat(64),
        };
        let terminal = terminal_receipt(&member);
        let ems = terminal.ems.unwrap();
        assert_eq!(
            (ems.parent_count, ems.child_count, ems.allocation_count),
            (1, 0, 1)
        );
        assert_eq!(ems.parent_callbacks.len(), 1);
        assert_eq!(ems.parent_callbacks[0].parent_id, Uuid::from_u128(7));
        assert_eq!(ems.parent_callbacks[0].intent_ordinal, 1);
        assert_eq!(ems.parent_callbacks[0].phase, "failed");
    }
}
