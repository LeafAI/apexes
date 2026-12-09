//! A process-local, bounded promotion handoff witness. All predicates,
//! row commitments, reconstructed fills and delivery watermarks are read
//! under one journal lock on the original inventory lease. No DML and no
//! new authorization, persistent receipt, or venue snapshot is created.
use super::{
    OrderStore,
    promotion_quiescence::{
        inventory_lock_held, journal_quiescent, lock_promotion_journal, refused,
    },
};
use crate::{OmsError, schema::FillRow};
use apexes_core::Fill;
use sha2::{Digest, Sha256};
use sqlx::{Connection, Postgres, Transaction};

const MAX_ROWS: i64 = 100_000;

pub(crate) struct PromotionJournalSnapshot {
    pub(crate) fills: Vec<Fill>,
    pub(crate) fill_sequence: i64,
    pub(crate) terminal_sequence: i64,
    pub(crate) parent_free: bool,
    pub(crate) witness: [u8; 32],
}

// The hash commits to the full row, not a projection into Fill or a
// terminal maximum. UUID/composite keys provide stable distinct order.
// PostgreSQL hashes the raw NUMERIC and metadata before Rust decoding.
// Domain-separated relations and fixed-size row hashes prevent ambiguity.
async fn commit_rows(
    tx: &mut Transaction<'_, Postgres>,
    digest: &mut Sha256,
    domain: &[u8],
    query: &'static str,
    remaining: &mut i64,
) -> Result<i64, OmsError> {
    let hashes: Vec<Vec<u8>> = sqlx::query_scalar(query)
        .bind(*remaining + 1)
        .fetch_all(&mut **tx)
        .await?;
    let count = i64::try_from(hashes.len()).map_err(|_| refused())?;
    if count > *remaining || hashes.iter().any(|hash| hash.len() != 32) {
        return Err(refused());
    }
    *remaining -= count;
    digest.update(domain);
    digest.update(count.to_be_bytes());
    for hash in hashes {
        digest.update(hash);
    }
    Ok(count)
}

async fn snapshot(
    tx: &mut Transaction<'_, Postgres>,
    has_ems: bool,
) -> Result<PromotionJournalSnapshot, OmsError> {
    if !journal_quiescent(tx, has_ems).await? {
        return Err(refused());
    }
    let mut digest = Sha256::new();
    digest.update(b"apexes/promotion/journal-witness/v1\0");
    digest.update([u8::from(has_ems)]);
    let mut remaining = MAX_ROWS;
    let order_count = commit_rows(
        tx,
        &mut digest,
        b"orders\0",
        "SELECT pg_catalog.sha256(pg_catalog.convert_to(to_jsonb(t)::text,'UTF8'))
         FROM orders t ORDER BY id LIMIT $1",
        &mut remaining,
    )
    .await?;
    let fill_count = commit_rows(
        tx,
        &mut digest,
        b"fills\0",
        "SELECT pg_catalog.sha256(pg_catalog.convert_to(to_jsonb(t)::text,'UTF8'))
         FROM fills t ORDER BY id LIMIT $1",
        &mut remaining,
    )
    .await?;
    let allocation_count = commit_rows(
        tx,
        &mut digest,
        b"allocations\0",
        "SELECT pg_catalog.sha256(pg_catalog.convert_to(to_jsonb(t)::text,'UTF8'))
         FROM spot_parent_allocations t ORDER BY id LIMIT $1",
        &mut remaining,
    )
    .await?;
    if has_ems {
        commit_rows(
            tx,
            &mut digest,
            b"parents\0",
            "SELECT pg_catalog.sha256(pg_catalog.convert_to(to_jsonb(t)::text,'UTF8'))
             FROM parent_orders t ORDER BY id LIMIT $1",
            &mut remaining,
        )
        .await?;
        commit_rows(
            tx,
            &mut digest,
            b"children\0",
            "SELECT pg_catalog.sha256(pg_catalog.convert_to(to_jsonb(t)::text,'UTF8'))
             FROM parent_order_children t ORDER BY parent_order_id,child_order_id LIMIT $1",
            &mut remaining,
        )
        .await?;
    }
    // Validate quantity and identity in the database before converting
    // rows. Negative, nonfinite, or orphaned rows must not qualify via
    // an aggregate that happens to have the same net quantity.
    let conflict: bool = sqlx::query_scalar(
        "SELECT EXISTS(
            SELECT 1 FROM orders o LEFT JOIN
              (SELECT order_id,SUM(quantity) AS quantity FROM fills GROUP BY order_id) f
              ON f.order_id=o.id
            WHERE o.asset_class<>'Spot' OR o.venue<>'Binance'
              OR o.leverage IS NOT NULL OR o.margin_mode IS NOT NULL
              OR o.quantity<=0 OR o.filled_quantity<0
              OR o.filled_quantity>o.quantity
              OR o.filled_quantity IS DISTINCT FROM COALESCE(f.quantity,0)
              OR (o.status='Filled' AND o.filled_quantity<>o.quantity)
              OR (o.status='Rejected' AND o.filled_quantity<>0)
              OR (o.submission_state='Rejected' AND (o.status<>'Rejected' OR o.filled_quantity<>0))
              OR (o.terminal_delivery_seq IS NOT NULL AND o.terminal_delivery_seq<=0)
              OR o.quantity::text IN ('NaN','Infinity','-Infinity')
              OR o.filled_quantity::text IN ('NaN','Infinity','-Infinity')
         ) OR EXISTS(
            SELECT 1 FROM fills f LEFT JOIN orders o ON o.id=f.order_id
            WHERE o.id IS NULL OR f.symbol IS DISTINCT FROM o.symbol
              OR f.venue IS DISTINCT FROM o.venue OR f.side IS DISTINCT FROM o.side
              OR f.quantity<=0 OR f.price<=0 OR f.fee<0
              OR f.delivery_seq IS NULL OR f.delivery_seq<=0
              OR f.exchange_trade_id IS NULL OR f.exchange_trade_id=''
              OR f.quantity::text IN ('NaN','Infinity','-Infinity')
              OR f.price::text IN ('NaN','Infinity','-Infinity')
              OR f.fee::text IN ('NaN','Infinity','-Infinity')
              OR EXISTS(SELECT 1 FROM (VALUES(f.quantity),(f.price),(f.fee)) n(v)
                  WHERE scale(trim_scale(n.v))>28
                      OR abs(trim_scale(n.v))*power(10::numeric,scale(trim_scale(n.v)))>79228162514264337593543950335::numeric)
         ) OR EXISTS(
            SELECT 1 FROM fills GROUP BY delivery_seq HAVING COUNT(*)<>1
         ) OR EXISTS(
            SELECT 1 FROM orders WHERE terminal_delivery_seq IS NOT NULL
            GROUP BY terminal_delivery_seq HAVING COUNT(*)<>1
         )",
    ).fetch_one(&mut **tx).await?;
    if conflict {
        return Err(refused());
    }
    let (fill_sequence, terminal_sequence, observed_orders, observed_fills): (i64, i64, i64, i64) =
        sqlx::query_as(
            "SELECT (SELECT COALESCE(MAX(delivery_seq),0) FROM fills),
                    (SELECT COALESCE(MAX(terminal_delivery_seq),0) FROM orders),
                    (SELECT COUNT(*) FROM orders), (SELECT COUNT(*) FROM fills)",
        )
        .fetch_one(&mut **tx)
        .await?;
    if observed_orders != order_count || observed_fills != fill_count {
        return Err(refused());
    }
    let rows: Vec<FillRow> = sqlx::query_as(
        "SELECT * FROM fills ORDER BY filled_at,venue,symbol,
         length(exchange_trade_id),exchange_trade_id,id LIMIT $1",
    )
    .bind(fill_count + 1)
    .fetch_all(&mut **tx)
    .await?;
    if i64::try_from(rows.len()).map_err(|_| refused())? != fill_count {
        return Err(refused());
    }
    let fills = rows
        .into_iter()
        .map(Fill::try_from)
        .collect::<Result<Vec<_>, _>>()?;
    digest.update(fill_sequence.to_be_bytes());
    digest.update(terminal_sequence.to_be_bytes());
    Ok(PromotionJournalSnapshot {
        fills,
        fill_sequence,
        terminal_sequence,
        parent_free: allocation_count == 0,
        witness: digest.finalize().into(),
    })
}

impl OrderStore {
    pub(crate) async fn promotion_journal_snapshot(
        &mut self,
    ) -> Result<PromotionJournalSnapshot, OmsError> {
        self.verify_inventory_lease().await?;
        let owner = self.inventory_owner.as_deref().ok_or_else(refused)?;
        let connection = self.inventory_lease.as_mut().ok_or_else(refused)?;
        // A separate bound on all statements together, in addition to
        // lock_timeout and statement_timeout. Dropping a canceled tx rolls
        // it back; no successful result is installed on partial reads.
        let observed = tokio::time::timeout(std::time::Duration::from_secs(5), async {
            let mut tx = connection.begin().await?;
            let result = async {
                let has_ems = lock_promotion_journal(&mut tx).await?;
                if !inventory_lock_held(&mut tx, owner).await? {
                    return Err(refused());
                }
                let observed = snapshot(&mut tx, has_ems).await?;
                if !inventory_lock_held(&mut tx, owner).await? {
                    return Err(refused());
                }
                Ok(observed)
            }
            .await;
            // Explicitly finish even on refusal. A queued drop rollback
            // alone can retain relation locks on the detached session.
            tx.rollback().await?;
            result
        })
        .await;
        // On cancellation the transaction queues rollback on its original
        // session. The manager faults startup; the owner is never silently
        // made unbound or allowed to reacquire a different connection.
        observed.map_err(|_| refused())?
    }
}

#[cfg(test)]
#[path = "promotion_journal/tests.rs"]
mod tests;
