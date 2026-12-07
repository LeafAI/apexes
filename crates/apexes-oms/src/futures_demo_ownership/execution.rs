//! Native, one-working-order Futures demo journal. No network mutation
//! is exposed here. Only a live, armed writer lease can prepare or commit
//! exchange evidence. Reconciliation remains a separate authenticated read.

use super::*;
use crate::store::futures_demo_order_evidence::read_order_evidence_in;
use apexes_core::{AssetClass, Fill, FillId, Order, OrderStatus, Side, Venue};
use chrono::{DateTime, TimeZone, Utc};

pub(super) const ORDER_INSERT: &[&str] = &[
    "id",
    "symbol",
    "venue",
    "asset_class",
    "side",
    "order_type",
    "quantity",
    "price",
    "leverage",
    "margin_mode",
    "filled_quantity",
    "status",
    "created_at",
    "updated_at",
    "submission_state",
    "reduce_only",
];
pub(super) const ORDER_UPDATE: &[&str] = &[
    "exchange_order_id",
    "status",
    "filled_quantity",
    "updated_at",
    "submission_state",
    "terminal_delivery_seq",
];
pub(super) const FILL_INSERT: &[&str] = &[
    "id",
    "order_id",
    "exchange_trade_id",
    "symbol",
    "venue",
    "side",
    "price",
    "quantity",
    "fee",
    "fee_currency",
    "filled_at",
    "futures_realized_pnl_usdt",
];

/// These grants are strictly checked. The writer does not own or modify
/// auxiliary Spot/EMS state, migration metadata, previous fill rows,
/// immutable order identity or any sequence through setval.
pub(super) async fn verify_writer_role(conn: &mut PgConnection) -> Result<(), Error> {
    let tables: Vec<&str> = REQUIRED_TABLES
        .iter()
        .chain(REQUIRED_READ_ONLY_TABLES)
        .copied()
        .collect();
    let table_ok:bool=sqlx::query_scalar(
        "SELECT count(*)=$2 AND COALESCE(bool_and(
         c.relkind='r' AND c.relpersistence='p' AND NOT c.relrowsecurity AND NOT c.relforcerowsecurity
         AND NOT pg_catalog.pg_has_role(current_user,c.relowner,'MEMBER')
         AND pg_catalog.has_table_privilege(current_user,c.oid,'SELECT')
         AND NOT pg_catalog.has_table_privilege(current_user,c.oid,'INSERT,UPDATE,DELETE,TRUNCATE,REFERENCES,TRIGGER')
         AND NOT pg_catalog.has_any_column_privilege(current_user,c.oid,'REFERENCES')
         AND NOT EXISTS(SELECT 1 FROM pg_catalog.pg_trigger t WHERE t.tgrelid=c.oid AND NOT t.tgisinternal)
         AND NOT EXISTS(SELECT 1 FROM pg_catalog.pg_rewrite r WHERE r.ev_class=c.oid)
         ),false)
         FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace
         WHERE n.nspname=pg_catalog.current_schema() AND c.relname::text=ANY($1)")
        .bind(&tables).bind(tables.len() as i64).fetch_one(&mut *conn).await.map_err(|_|Error::Role)?;
    let cols_ok:bool=sqlx::query_scalar(
        "SELECT COALESCE(bool_and(
         pg_catalog.has_column_privilege(current_user,c.oid,a.attnum,'INSERT') =
           ((c.relname='orders' AND a.attname::text=ANY($2)) OR (c.relname='fills' AND a.attname::text=ANY($3)))
         AND pg_catalog.has_column_privilege(current_user,c.oid,a.attnum,'UPDATE') =
           (c.relname='orders' AND a.attname::text=ANY($4))
         ),false)
         FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace
         JOIN pg_catalog.pg_attribute a ON a.attrelid=c.oid AND a.attnum>0 AND NOT a.attisdropped
         WHERE n.nspname=pg_catalog.current_schema() AND c.relname::text=ANY($1)")
        .bind(&tables).bind(ORDER_INSERT).bind(FILL_INSERT).bind(ORDER_UPDATE)
        .fetch_one(&mut *conn).await.map_err(|_|Error::Role)?;
    let seq_ok: bool = sqlx::query_scalar(
        "SELECT count(*)=$2 AND COALESCE(bool_and(
         c.relkind='S' AND NOT pg_catalog.pg_has_role(current_user,c.relowner,'MEMBER')
         AND pg_catalog.has_sequence_privilege(current_user,c.oid,'USAGE')
         AND NOT pg_catalog.has_sequence_privilege(current_user,c.oid,'SELECT,UPDATE')
         ),false)
         FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace
         WHERE n.nspname=pg_catalog.current_schema() AND c.relname::text=ANY($1)",
    )
    .bind(REQUIRED_SEQUENCES)
    .bind(REQUIRED_SEQUENCES.len() as i64)
    .fetch_one(conn)
    .await
    .map_err(|_| Error::Role)?;
    if !table_ok || !cols_ok || !seq_ok {
        return Err(Error::Role);
    }
    Ok(())
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FuturesDemoTrade {
    pub trade_id: i64,
    pub quantity: Decimal,
    pub price: Decimal,
    pub fee_usdt: Decimal,
    pub realized_pnl_usdt: Decimal,
    pub time_ms: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FuturesDemoExecution {
    pub order_id: OrderId,
    pub exchange_id: i64,
    pub status: OrderStatus,
    pub executed_quantity: Decimal,
    pub update_time_ms: i64,
    /// Strict suffix of the exact authenticated durable prefix.
    pub new_trades: Vec<FuturesDemoTrade>,
}

/// A receipt is only produced after commit. It is not an exchange
/// submission authorization; an ambiguous commit poisons the lease.
#[derive(Debug, Clone, PartialEq)]
pub struct FuturesDemoCommitReceipt {
    pub order: Order,
    pub new_fills: Vec<Fill>,
    pub trades: Vec<FuturesDemoTrade>,
}

fn exact_db(value: Decimal) -> bool {
    value.normalize().scale() <= 10
        && value.abs() < Decimal::from_i128_with_scale(10_i128.pow(28), 0)
}
fn ms(value: i64) -> Result<DateTime<Utc>, Error> {
    Utc.timestamp_millis_opt(value)
        .single()
        .filter(|_| value > 0)
        .ok_or(Error::Recovery)
}
fn valid_order(owner: &FuturesDemoOwner, o: &Order) -> bool {
    o.asset_class == AssetClass::Perpetual
        && o.venue == Venue::Binance
        && o.symbol == owner.symbol
        && o.leverage == Some(Decimal::from(owner.leverage))
        && o.margin_mode == Some(owner.margin_mode)
        && !o.id.0.is_nil()
        && apexes_core::order::reduce_only_scope(
            o.asset_class,
            o.venue,
            &o.symbol,
            o.order_type,
            o.quantity,
            o.price,
            o.stop_price,
        )
        && exact_db(o.quantity)
        && o.price.is_none_or(exact_db)
        && o.created_at.timestamp_subsec_nanos().is_multiple_of(1_000)
        && o.updated_at.timestamp_subsec_nanos().is_multiple_of(1_000)
}
fn valid_prepared(owner: &FuturesDemoOwner, o: &Order) -> bool {
    valid_order(owner, o)
        && o.exchange_order_id.is_none()
        && o.status == OrderStatus::New
        && o.filled_quantity.is_zero()
        && o.created_at == o.updated_at
}

fn status_quantity(status: OrderStatus, executed: Decimal, quantity: Decimal) -> bool {
    match status {
        OrderStatus::New => executed.is_zero(),
        OrderStatus::PartiallyFilled => executed > Decimal::ZERO && executed < quantity,
        OrderStatus::Filled => executed == quantity,
        OrderStatus::Cancelled => executed >= Decimal::ZERO && executed < quantity,
        OrderStatus::Rejected => false,
    }
}

pub(super) fn validate_execution(
    local: &FuturesDemoOrderEvidence,
    batch: &FuturesDemoExecution,
) -> Result<DateTime<Utc>, Error> {
    let o = &local.order;
    let time = ms(batch.update_time_ms)?;
    if batch.order_id != o.id
        || batch.exchange_id <= 0
        || o.exchange_order_id
            .as_ref()
            .is_some_and(|id| id != &batch.exchange_id.to_string())
        || batch.executed_quantity < o.filled_quantity
        || !exact_db(batch.executed_quantity)
        || !status_quantity(batch.status, batch.executed_quantity, o.quantity)
        || time.timestamp_millis() < o.updated_at.timestamp_millis().saturating_sub(2000)
        || (matches!(o.status, OrderStatus::Filled | OrderStatus::Cancelled)
            && (batch.status != o.status
                || batch.executed_quantity != o.filled_quantity
                || !batch.new_trades.is_empty()))
        || (o.status == OrderStatus::PartiallyFilled && batch.status == OrderStatus::New)
        || local.fills.len().saturating_add(batch.new_trades.len()) >= 1000
    {
        return Err(Error::Recovery);
    }
    let mut total = o.filled_quantity;
    let mut prior = local
        .fills
        .last()
        .map(|f| (f.exchange_trade_id, f.fill.filled_at.timestamp_millis()));
    for t in &batch.new_trades {
        if t.trade_id <= 0
            || t.quantity <= Decimal::ZERO
            || t.price <= Decimal::ZERO
            || t.fee_usdt < Decimal::ZERO
            || !exact_db(t.quantity)
            || !exact_db(t.price)
            || !exact_db(t.fee_usdt)
            || t.time_ms < o.created_at.timestamp_millis().saturating_sub(2000)
            || t.time_ms > batch.update_time_ms
            || ms(t.time_ms).is_err()
            || prior.is_some_and(|(id, at)| t.trade_id <= id || t.time_ms < at)
            || (!o.reduce_only && !t.realized_pnl_usdt.is_zero())
            || o.price.is_some_and(|price| match o.side {
                Side::Buy => t.price > price,
                Side::Sell => t.price < price,
            })
        {
            return Err(Error::Recovery);
        }
        total = total.checked_add(t.quantity).ok_or(Error::Recovery)?;
        prior = Some((t.trade_id, t.time_ms));
    }
    if total != batch.executed_quantity {
        return Err(Error::Recovery);
    }
    Ok(time.max(o.updated_at))
}

/// Check the exact owned signed inventory from committed fills.
/// Serial admission is deliberately limited to one working order.
async fn signed_position(conn: &mut PgConnection) -> Result<Decimal, Error> {
    sqlx::query_scalar(
        "SELECT COALESCE(SUM(CASE WHEN side='Buy' THEN quantity ELSE -quantity END),0) FROM fills",
    )
    .fetch_one(conn)
    .await
    .map_err(|_| Error::Recovery)
}

/// Apply the shared journal mutation on the caller's existing transaction.
/// Does not commit or acquire/release ownership; callers must qualify and
/// serialize their transaction and compare its entire recovery state if needed.
pub(super) async fn apply_execution_in(
    conn: &mut PgConnection,
    owner: &FuturesDemoOwner,
    expected: &FuturesDemoOrderEvidence,
    batch: &FuturesDemoExecution,
) -> Result<FuturesDemoCommitReceipt, Error> {
    if !valid_order(owner, &expected.order) {
        return Err(Error::Recovery);
    }
    let updated = validate_execution(expected, batch)?;
    let local = read_order_evidence_in(
        &mut *conn,
        batch.order_id,
        &owner.symbol,
        owner.leverage,
        owner.margin_mode,
    )
    .await
    .map_err(|_| Error::Recovery)?
    .ok_or(Error::Recovery)?;
    if &local != expected {
        return Err(Error::Recovery);
    }
    // Every prior fill must have committed PnL; old legacy rows
    // cannot be silently reinterpreted as zero-realized trades.
    let missing: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM fills WHERE futures_realized_pnl_usdt IS NULL)",
    )
    .fetch_one(&mut *conn)
    .await
    .map_err(|_| Error::Storage)?;
    if missing {
        return Err(Error::Recovery);
    }
    let collision: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM orders WHERE exchange_order_id=$1 AND id<>$2)",
    )
    .bind(batch.exchange_id.to_string())
    .bind(batch.order_id.0)
    .fetch_one(&mut *conn)
    .await
    .map_err(|_| Error::Storage)?;
    if collision {
        return Err(Error::Recovery);
    }
    let max_trade: Option<i64> =
        sqlx::query_scalar("SELECT MAX(exchange_trade_id::bigint) FROM fills")
            .fetch_one(&mut *conn)
            .await
            .map_err(|_| Error::Recovery)?;
    if batch
        .new_trades
        .first()
        .is_some_and(|t| max_trade.is_some_and(|id| t.trade_id <= id))
    {
        return Err(Error::Recovery);
    }
    let mut position = signed_position(&mut *conn).await?;
    let mut new_fills = Vec::new();
    for trade in &batch.new_trades {
        let collision:bool=sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM fills WHERE venue='Binance' AND symbol=$1 AND exchange_trade_id=$2)")
            .bind(&local.order.symbol).bind(trade.trade_id.to_string()).fetch_one(&mut *conn).await.map_err(|_|Error::Storage)?;
        if collision {
            return Err(Error::Recovery);
        }
        let signed = if local.order.side == Side::Buy {
            trade.quantity
        } else {
            -trade.quantity
        };
        let opposite = (position > Decimal::ZERO && signed < Decimal::ZERO)
            || (position < Decimal::ZERO && signed > Decimal::ZERO);
        if (local.order.reduce_only && (!opposite || trade.quantity > position.abs()))
            || (!local.order.reduce_only && opposite)
        {
            return Err(Error::Recovery);
        }
        position = position.checked_add(signed).ok_or(Error::Recovery)?;
        let fill = Fill {
            id: FillId(Uuid::new_v4()),
            order_id: local.order.id,
            symbol: local.order.symbol.clone(),
            venue: Venue::Binance,
            side: local.order.side,
            price: trade.price,
            quantity: trade.quantity,
            fee: trade.fee_usdt,
            fee_currency: Some("USDT".into()),
            filled_at: ms(trade.time_ms)?,
            leverage: local.order.leverage,
            margin_mode: local.order.margin_mode,
        };
        sqlx::query(
            "INSERT INTO fills(id,order_id,exchange_trade_id,symbol,venue,side,price,quantity,fee,fee_currency,filled_at,futures_realized_pnl_usdt)
             VALUES($1,$2,$3,$4,'Binance',$5,$6,$7,$8,'USDT',$9,$10)")
            .bind(fill.id.0).bind(fill.order_id.0).bind(trade.trade_id.to_string()).bind(&fill.symbol)
            .bind(format!("{:?}",fill.side)).bind(fill.price).bind(fill.quantity).bind(fill.fee)
            .bind(fill.filled_at).bind(trade.realized_pnl_usdt).execute(&mut *conn).await.map_err(|_|Error::Storage)?;
        new_fills.push(fill);
    }
    let total: Decimal =
        sqlx::query_scalar("SELECT COALESCE(SUM(quantity),0) FROM fills WHERE order_id=$1")
            .bind(local.order.id.0)
            .fetch_one(&mut *conn)
            .await
            .map_err(|_| Error::Storage)?;
    if total != batch.executed_quantity {
        return Err(Error::Recovery);
    }
    let mut order = local.order;
    let terminal = matches!(batch.status, OrderStatus::Filled | OrderStatus::Cancelled);
    let already_terminal = matches!(order.status, OrderStatus::Filled | OrderStatus::Cancelled);
    if !already_terminal {
        let changed=sqlx::query(
            "UPDATE orders SET exchange_order_id=$2,status=$3,filled_quantity=$4,updated_at=$5,submission_state='Accepted',
             terminal_delivery_seq=CASE WHEN $6 THEN nextval('oms_terminal_delivery_seq') ELSE terminal_delivery_seq END
             WHERE id=$1 AND exchange_order_id IS NOT DISTINCT FROM $7 AND status=$8 AND filled_quantity=$9 AND updated_at=$10 AND submission_state=$11")
            .bind(order.id.0).bind(batch.exchange_id.to_string()).bind(format!("{:?}",batch.status))
            .bind(total).bind(updated).bind(terminal).bind(&order.exchange_order_id)
            .bind(format!("{:?}",order.status)).bind(order.filled_quantity).bind(order.updated_at)
            .bind(format!("{:?}",local.submission)).execute(&mut *conn).await.map_err(|_|Error::Storage)?;
        if changed.rows_affected() != 1 {
            return Err(Error::Recovery);
        }
        order.exchange_order_id = Some(batch.exchange_id.to_string());
        order.status = batch.status;
        order.filled_quantity = total;
        order.updated_at = updated;
    }
    Ok(FuturesDemoCommitReceipt {
        order,
        new_fills,
        trades: batch.new_trades.clone(),
    })
}

impl FuturesDemoOwnershipLease {
    /// Product writer identity without implying health or readiness.
    pub fn is_oms_writer(&self) -> bool {
        self.schema_mode == SchemaMode::OwnedOmsWriter
    }

    fn require_writer(&self) -> Result<(), Error> {
        if self.poisoned
            || self.schema_mode != SchemaMode::OwnedOmsWriter
            || self.phase != FuturesDemoOwnershipPhase::ExecutionUnresolved
        {
            return Err(Error::Transition);
        }
        Ok(())
    }

    /// Record the client UUID and Submitting marker *before* an exchange
    /// request. No automatic resubmission on duplicate or uncertainty.
    /// Caller still needs a fresh settled account, mark, strategy/risk
    /// admission and continuous private stream; this is a journal API.
    pub async fn prepare_oms_order(&mut self, order: &Order) -> Result<(), Error> {
        self.require_writer()?;
        if !valid_prepared(&self.owner, order) {
            return Err(Error::Recovery);
        }
        self.poisoned = true;
        let result=tokio::time::timeout(TIMEOUT,async{
            self.verify_inner().await?;
            let mut tx=self.conn.begin().await.map_err(|_|Error::Storage)?;
            sqlx::query("SET TRANSACTION ISOLATION LEVEL SERIALIZABLE").execute(&mut *tx).await.map_err(|_|Error::Storage)?;
            let busy:bool=sqlx::query_scalar(
                "SELECT EXISTS(SELECT 1 FROM orders WHERE status IN ('New','PartiallyFilled') OR submission_state IN ('Submitting','Uncertain'))")
                .fetch_one(&mut *tx).await.map_err(|_|Error::Storage)?;
            if busy{return Err(Error::Recovery);}
            let position=signed_position(&mut tx).await?;
            let opposite=(position>Decimal::ZERO && order.side==Side::Sell)
                || (position<Decimal::ZERO && order.side==Side::Buy);
            if (order.reduce_only && (!opposite || order.quantity>position.abs()))
                || (!order.reduce_only && opposite){return Err(Error::Recovery);}
            sqlx::query(
                "INSERT INTO orders(id,symbol,venue,asset_class,side,order_type,quantity,price,leverage,margin_mode,
                 filled_quantity,status,created_at,updated_at,submission_state,reduce_only)
                 VALUES($1,$2,'Binance','Perpetual',$3,$4,$5,$6,$7,$8,0,'New',$9,$9,'Submitting',$10)")
                .bind(order.id.0).bind(&order.symbol).bind(format!("{:?}",order.side))
                .bind(format!("{:?}",order.order_type)).bind(order.quantity).bind(order.price)
                .bind(order.leverage).bind(format!("{:?}",self.owner.margin_mode))
                .bind(order.created_at).bind(order.reduce_only)
                .execute(&mut *tx).await.map_err(|_|Error::Storage)?;
            tx.commit().await.map_err(|_|Error::Storage)?;
            self.verify_inner().await
        }).await.map_err(|_|Error::Lease)?;
        if result.is_ok() {
            self.poisoned = false;
        }
        result
    }

    /// Commit an authenticated order reconciliation proposal exactly
    /// against the expected local prefix. Fill, realized PnL and cumulative
    /// order status publish atomically on the same locked connection.
    /// Unknown or contradictory evidence leaves no partial write.
    pub async fn commit_oms_execution(
        &mut self,
        expected: &FuturesDemoOrderEvidence,
        batch: &FuturesDemoExecution,
    ) -> Result<FuturesDemoCommitReceipt, Error> {
        self.require_writer()?;
        if !valid_order(&self.owner, &expected.order) {
            return Err(Error::Recovery);
        }
        validate_execution(expected, batch)?;
        self.poisoned = true;
        let result = tokio::time::timeout(TIMEOUT, async {
            self.verify_inner().await?;
            let mut tx = self.conn.begin().await.map_err(|_| Error::Storage)?;
            sqlx::query("SET TRANSACTION ISOLATION LEVEL SERIALIZABLE")
                .execute(&mut *tx)
                .await
                .map_err(|_| Error::Storage)?;
            let receipt = apply_execution_in(&mut tx, &self.owner, expected, batch).await?;
            tx.commit().await.map_err(|_| Error::Storage)?;
            self.verify_inner().await?;
            Ok(receipt)
        })
        .await
        .map_err(|_| Error::Lease)?;
        if result.is_ok() {
            self.poisoned = false;
        }
        result
    }

    /// Re-read complete committed PnL-bearing trade history for a
    /// terminal order. No fabricated values for legacy fills.
    pub async fn read_committed_trades(
        &mut self,
        id: OrderId,
    ) -> Result<Vec<FuturesDemoTrade>, Error> {
        self.require_writer()?;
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
            .map_err(|_| Error::Recovery)?
            .ok_or(Error::Recovery)?;
            if !matches!(
                evidence.order.status,
                OrderStatus::Filled | OrderStatus::Cancelled
            ) {
                return Err(Error::Recovery);
            }
            let trades = evidence
                .fills
                .into_iter()
                .map(|f| {
                    Ok(FuturesDemoTrade {
                        trade_id: f.exchange_trade_id,
                        quantity: f.fill.quantity,
                        price: f.fill.price,
                        fee_usdt: f.fill.fee,
                        realized_pnl_usdt: f.realized_pnl_usdt.ok_or(Error::Recovery)?,
                        time_ms: f.fill.filled_at.timestamp_millis(),
                    })
                })
                .collect::<Result<Vec<_>, Error>>()?;
            self.verify_inner().await?;
            Ok(trades)
        })
        .await
        .map_err(|_| Error::Lease)?;
        if result.is_ok() {
            self.poisoned = false;
        }
        result
    }
}
