//! Promotion handoff must not confuse an empty exchange order list with
//! a quiescent durable EMS journal. A predecessor may have reserved a
//! parent budget or committed an ambiguous child dispatch without a
//! currently working exchange order.
use super::{INVENTORY_LEASE_KEY, OrderStore, checkpoint_store::lock_checkpoint_journal};
use crate::OmsError;
use sqlx::{Connection, Postgres, Transaction};

pub(super) fn refused() -> OmsError {
    OmsError::InvalidRow {
        reason: "promoted handoff durable journal qualification refused".into(),
    }
}

// Evaluate numeric budget totals in PostgreSQL, not with rounded Decimal
// arithmetic. These are historical consumed amounts, not free capital.
// Recompute the terminal spend using the same basis as settlement; reject
// overruns even if the persisted settlement clamped them to the budget.
const ALLOCATION_CONFLICT: &str = "
    SELECT EXISTS (
        SELECT 1 FROM spot_parent_allocations p
        LEFT JOIN (
            SELECT parent_allocation_id,
                SUM(parent_consumed_quantity) AS quantity,
                SUM(parent_consumed_amount) AS amount,
                SUM(parent_consumed_discount_amount) AS discount
            FROM orders WHERE parent_allocation_id IS NOT NULL
            GROUP BY parent_allocation_id
        ) s ON s.parent_allocation_id=p.id
        WHERE NOT p.release_requested
            OR p.allocated_quantity IS DISTINCT FROM COALESCE(s.quantity,0)
            OR p.allocated_amount IS DISTINCT FROM COALESCE(s.amount,0)
            OR p.allocated_discount_amount IS DISTINCT FROM COALESCE(s.discount,0)
    ) OR EXISTS (
        SELECT 1 FROM orders o
        LEFT JOIN spot_parent_allocations p ON p.id=o.parent_allocation_id
        LEFT JOIN LATERAL (
            SELECT COALESCE(SUM(f.quantity),0) AS filled,
                COALESCE(SUM(
                    CASE WHEN o.side='Buy' THEN f.price*f.quantity ELSE f.quantity END
                    + CASE WHEN f.fee_currency=o.reserved_spend_asset
                        OR (f.fee_currency IS NULL AND o.side='Buy')
                        THEN f.fee ELSE 0 END),0) AS spend,
                COALESCE(SUM(CASE WHEN f.fee_currency=o.reserved_discount_asset
                    THEN f.fee ELSE 0 END),0) AS discount
            FROM fills f WHERE f.order_id=o.id
        ) actual ON TRUE
        WHERE o.parent_allocation_id IS NOT NULL AND (
            p.id IS NULL OR NOT o.parent_budget_settled
            OR o.parent_consumed_quantity IS NULL
            OR o.parent_consumed_amount IS NULL
            OR o.parent_consumed_discount_amount IS NULL
            OR o.parent_consumed_quantity < 0
            OR o.parent_consumed_amount < 0
            OR o.parent_consumed_discount_amount < 0
            OR o.parent_consumed_quantity IS DISTINCT FROM
                CASE WHEN o.exchange_order_id IS NOT NULL THEN o.quantity ELSE 0 END
            OR o.reserved_amount IS NULL OR o.reserved_amount < 0
            OR COALESCE(o.reserved_discount_amount,0) < 0
            OR actual.filled IS DISTINCT FROM o.filled_quantity
            OR actual.spend < 0 OR actual.spend > o.reserved_amount
            OR actual.discount < 0 OR actual.discount > COALESCE(o.reserved_discount_amount,0)
            OR actual.spend IS DISTINCT FROM o.parent_consumed_amount
            OR actual.discount IS DISTINCT FROM o.parent_consumed_discount_amount
            OR o.symbol IS DISTINCT FROM p.symbol
            OR o.side IS DISTINCT FROM p.side
            OR o.reserved_spend_asset IS DISTINCT FROM p.spend_asset
            OR o.reserved_receipt_asset IS DISTINCT FROM p.receipt_asset
            OR o.reserved_discount_asset IS DISTINCT FROM p.discount_asset
        )
    )";

// No EMS tables is a legitimate fresh direct-only schema, but not when
// durable OMS rows already refer to an EMS dispatch or a parent budget.
const WITHOUT_EMS_CONFLICT: &str = "
    SELECT EXISTS(SELECT 1 FROM orders WHERE
        ems_parent_id IS NOT NULL OR ems_dispatch_id IS NOT NULL
        OR parent_allocation_id IS NOT NULL)
    OR EXISTS(SELECT 1 FROM spot_parent_allocations)";

const EMS_CONFLICT: &str = "
    SELECT EXISTS(
        SELECT 1 FROM parent_orders p
        LEFT JOIN spot_parent_allocations a ON a.id=p.id
        WHERE p.status NOT IN ('Completed','Cancelled','Failed')
            OR p.dispatch_pending OR p.pending_dispatch_id IS NOT NULL
            OR p.pending_dispatch_quantity IS NOT NULL
            OR p.venue <> 'Binance'
            OR p.total_quantity <= 0 OR p.filled_quantity < 0
            OR p.filled_quantity > p.total_quantity
            OR (p.status='Completed' AND p.filled_quantity <> p.total_quantity)
            OR a.id IS NULL OR a.symbol IS DISTINCT FROM p.symbol
            OR a.side IS DISTINCT FROM p.side
            OR a.total_quantity IS DISTINCT FROM p.total_quantity
            OR a.allocated_quantity IS DISTINCT FROM p.filled_quantity
    ) OR EXISTS(
        SELECT 1 FROM spot_parent_allocations a
        LEFT JOIN parent_orders p ON p.id=a.id
        WHERE p.id IS NULL
    ) OR EXISTS(
        SELECT 1 FROM parent_order_children c
        LEFT JOIN parent_orders p ON p.id=c.parent_order_id
        LEFT JOIN orders o ON o.id=c.child_order_id
        WHERE p.id IS NULL OR o.id IS NULL
            OR c.dispatch_id IS NULL OR c.sequence_number < 0
            OR o.ems_parent_id IS DISTINCT FROM c.parent_order_id
            OR o.ems_dispatch_id IS DISTINCT FROM c.dispatch_id
            OR o.parent_allocation_id IS DISTINCT FROM c.parent_order_id
            OR o.symbol IS DISTINCT FROM p.symbol
            OR o.side IS DISTINCT FROM p.side
            OR o.venue IS DISTINCT FROM p.venue
    ) OR EXISTS(
        SELECT 1 FROM orders o
        LEFT JOIN parent_order_children c ON c.child_order_id=o.id
          AND c.parent_order_id=o.ems_parent_id AND c.dispatch_id=o.ems_dispatch_id
        WHERE (o.ems_parent_id IS NOT NULL OR o.ems_dispatch_id IS NOT NULL
            OR o.parent_allocation_id IS NOT NULL) AND c.child_order_id IS NULL
    ) OR EXISTS(
        SELECT 1 FROM parent_order_children GROUP BY child_order_id HAVING COUNT(*) <> 1
    ) OR EXISTS(
        SELECT 1 FROM parent_order_children GROUP BY parent_order_id
        HAVING MIN(sequence_number) <> 0
            OR MAX(sequence_number)::bigint <> COUNT(*) - 1
            OR COUNT(DISTINCT sequence_number) <> COUNT(*)
    )";

pub(super) async fn inventory_lock_held(
    tx: &mut Transaction<'_, Postgres>,
    owner: &str,
) -> Result<bool, OmsError> {
    Ok(sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM pg_catalog.pg_locks
         WHERE locktype='advisory' AND pid=pg_catalog.pg_backend_pid()
         AND database=(SELECT oid FROM pg_catalog.pg_database WHERE datname=pg_catalog.current_database())
         AND classid::bigint=(pg_catalog.hashtext(pg_catalog.current_schema())::bigint & 4294967295)
         AND objid::bigint=$1 AND objsubid=2 AND mode='ExclusiveLock' AND granted)
         AND EXISTS(SELECT 1 FROM spot_inventory_owner WHERE singleton AND owner=$2)",
    )
    .bind(i64::from(INVENTORY_LEASE_KEY))
    .bind(owner)
    .fetch_one(&mut **tx)
    .await?)
}

pub(super) async fn lock_promotion_journal(
    tx: &mut Transaction<'_, Postgres>,
) -> Result<bool, OmsError> {
    sqlx::query("SET LOCAL lock_timeout = '250ms'")
        .execute(&mut **tx)
        .await?;
    sqlx::query("SET LOCAL statement_timeout = '5s'")
        .execute(&mut **tx)
        .await?;
    sqlx::query("SET LOCAL TIME ZONE 'UTC'")
        .execute(&mut **tx)
        .await?;
    let has_ems = lock_checkpoint_journal(tx).await.map_err(|_| refused())?;
    sqlx::query("LOCK TABLE spot_inventory_owner IN SHARE MODE NOWAIT")
        .execute(&mut **tx)
        .await?;
    let same_schema: bool = sqlx::query_scalar(
        "SELECT COUNT(*)=$1 FROM pg_catalog.pg_class c
         JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace
         WHERE c.oid IN (to_regclass('orders'),to_regclass('fills'),
             to_regclass('spot_parent_allocations'),to_regclass('spot_inventory_owner'),
             to_regclass('parent_orders'),to_regclass('parent_order_children'))
         AND n.nspname=current_schema() AND c.relkind='r'",
    )
    .bind(if has_ems { 6_i64 } else { 4_i64 })
    .fetch_one(&mut **tx)
    .await?;
    if !same_schema {
        return Err(refused());
    }
    Ok(has_ems)
}

pub(super) async fn journal_quiescent(
    tx: &mut Transaction<'_, Postgres>,
    has_ems: bool,
) -> Result<bool, OmsError> {
    let conflict: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM orders
         WHERE status NOT IN ('Filled','Cancelled','Rejected')
             OR submission_state NOT IN ('Accepted','Rejected')
             OR reservation_breached)",
    )
    .fetch_one(&mut **tx)
    .await?;
    if conflict {
        return Ok(false);
    }
    if sqlx::query_scalar::<_, bool>(ALLOCATION_CONFLICT)
        .fetch_one(&mut **tx)
        .await?
    {
        return Ok(false);
    }
    let sql = if has_ems {
        EMS_CONFLICT
    } else {
        WITHOUT_EMS_CONFLICT
    };
    let conflict: bool = sqlx::query_scalar(sql).fetch_one(&mut **tx).await?;
    Ok(!conflict)
}

impl OrderStore {
    /// A bounded read-only predicate on the original inventory connection.
    /// Lock the OMS and optional EMS journal together using the existing
    /// checkpoint lock order; never release reservations or repair rows.
    /// A failed check is not authority to retry or resume a predecessor.
    pub(crate) async fn verify_promotion_journal_quiescent(&mut self) -> Result<bool, OmsError> {
        self.verify_inventory_lease().await?;
        let owner = self.inventory_owner.as_deref().ok_or_else(refused)?;
        let conn = self.inventory_lease.as_mut().ok_or_else(refused)?;
        let mut tx = conn.begin().await?;
        let result = async {
            let has_ems = lock_promotion_journal(&mut tx).await?;
            if !inventory_lock_held(&mut tx, owner).await? {
                return Err(refused());
            }
            let clean = journal_quiescent(&mut tx, has_ems).await?;
            if !inventory_lock_held(&mut tx, owner).await? {
                return Err(refused());
            }
            Ok(clean)
        }
        .await;
        tx.rollback().await?;
        result
    }
}
