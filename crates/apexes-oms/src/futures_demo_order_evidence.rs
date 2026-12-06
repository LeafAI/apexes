//! Read-only exact durable order and fill prefix for Futures demo
//! reconciliation. No adoption, delivery, recovery or submission writes.
use std::collections::HashSet;

use apexes_core::{AssetClass, Fill, MarginMode, Order, OrderId, OrderStatus, Venue};
use rust_decimal::Decimal;
use sqlx::{Connection, PgConnection};

use super::{OrderStore, SubmissionState};
use crate::{
    OmsError,
    schema::{FillRow, OrderRow},
};

pub const MAX_FUTURES_DEMO_TRADES: usize = 1000;

#[derive(Debug, Clone, PartialEq)]
pub struct FuturesDemoDurableFill {
    pub exchange_trade_id: i64,
    pub fill: Fill,
    /// Absent only in legacy (not writer-qualified) history.
    pub realized_pnl_usdt: Option<Decimal>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct FuturesDemoOrderEvidence {
    pub order: Order,
    pub submission: SubmissionState,
    pub fills: Vec<FuturesDemoDurableFill>,
}

fn invalid() -> OmsError {
    OmsError::InvalidRow {
        reason: "invalid Futures demo durable order evidence".into(),
    }
}

fn positive_id(raw: &str) -> Result<i64, OmsError> {
    let value = raw.parse::<i64>().map_err(|_| invalid())?;
    if value <= 0 || value.to_string() != raw {
        return Err(invalid());
    }
    Ok(value)
}

fn validate(
    order: Order,
    submission: SubmissionState,
    rows: Vec<FillRow>,
    symbol: &str,
    leverage: u8,
    mode: MarginMode,
) -> Result<FuturesDemoOrderEvidence, OmsError> {
    if order.id.0.is_nil()
        || order.asset_class != AssetClass::Perpetual
        || order.venue != Venue::Binance
        || order.symbol != symbol
        || !(1..=5).contains(&leverage)
        || order.leverage != Some(Decimal::from(leverage))
        || order.margin_mode != Some(mode)
        || !apexes_core::order::reduce_only_scope(
            order.asset_class,
            order.venue,
            &order.symbol,
            order.order_type,
            order.quantity,
            order.price,
            order.stop_price,
        )
        || rows.len() >= MAX_FUTURES_DEMO_TRADES
        || order.updated_at < order.created_at
        || !match order.status {
            OrderStatus::New => order.filled_quantity.is_zero(),
            OrderStatus::PartiallyFilled => {
                order.filled_quantity > Decimal::ZERO && order.filled_quantity < order.quantity
            }
            OrderStatus::Filled => order.filled_quantity == order.quantity,
            OrderStatus::Cancelled => {
                order.filled_quantity >= Decimal::ZERO && order.filled_quantity < order.quantity
            }
            OrderStatus::Rejected => false,
        }
        || submission == SubmissionState::Rejected
    {
        return Err(invalid());
    }
    if let Some(id) = order.exchange_order_id.as_deref() {
        positive_id(id)?;
        if submission != SubmissionState::Accepted {
            return Err(invalid());
        }
    } else if submission == SubmissionState::Accepted
        || !order.filled_quantity.is_zero()
        || order.status != OrderStatus::New
    {
        return Err(invalid());
    }
    let mut ids = HashSet::new();
    let mut fills = Vec::with_capacity(rows.len());
    let mut total = Decimal::ZERO;
    for row in rows {
        let exchange_trade_id = positive_id(&row.exchange_trade_id)?;
        let mut fill = Fill::try_from(row)?;
        if !ids.insert(exchange_trade_id)
            || fill.id.0.is_nil()
            || fill.order_id != order.id
            || fill.symbol != order.symbol
            || fill.venue != order.venue
            || fill.side != order.side
            || fill.quantity <= Decimal::ZERO
            || fill.price <= Decimal::ZERO
            || fill.fee < Decimal::ZERO
            || fill.fee_currency.as_deref() != Some("USDT")
            || fill.filled_at.timestamp_millis()
                < order.created_at.timestamp_millis().saturating_sub(2000)
        {
            return Err(invalid());
        }
        total = total.checked_add(fill.quantity).ok_or_else(invalid)?;
        // Fill rows predate margin fields: use the verified immutable order
        // terms rather than treating recovered perpetual fills as Spot.
        fill.leverage = order.leverage;
        fill.margin_mode = order.margin_mode;
        fills.push(FuturesDemoDurableFill {
            exchange_trade_id,
            fill,
            realized_pnl_usdt: None,
        });
    }
    if total != order.filled_quantity {
        return Err(invalid());
    }
    fills.sort_by_key(|f| f.exchange_trade_id);
    if fills
        .windows(2)
        .any(|pair| pair[0].fill.filled_at > pair[1].fill.filled_at)
    {
        return Err(invalid());
    }
    Ok(FuturesDemoOrderEvidence {
        order,
        submission,
        fills,
    })
}

impl OrderStore {
    /// Capture order, submission state and complete bounded fill prefix
    /// in one repeatable-read read-only snapshot. A missing row is not
    /// evidence that an exchange order is absent. The caller must bind
    /// this store to the independently selected product/owner database.
    pub async fn futures_demo_order_evidence(
        &self,
        id: OrderId,
        symbol: &str,
        leverage: u8,
        mode: MarginMode,
    ) -> Result<Option<FuturesDemoOrderEvidence>, OmsError> {
        let mut conn = self.pool.acquire().await?;
        read_order_evidence_on(&mut conn, id, symbol, leverage, mode).await
    }
}

/// Reuse the identical durable evidence query on the actual leased
/// connection rather than a separately selected pooled database.
pub(crate) async fn read_order_evidence_on(
    conn: &mut PgConnection,
    id: OrderId,
    symbol: &str,
    leverage: u8,
    mode: MarginMode,
) -> Result<Option<FuturesDemoOrderEvidence>, OmsError> {
    let mut tx = conn.begin().await?;
    sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        .execute(&mut *tx)
        .await?;
    let evidence = read_order_evidence_in(&mut tx, id, symbol, leverage, mode).await?;
    tx.commit().await?;
    Ok(evidence)
}

/// The caller owns transaction isolation and commit/rollback.
pub(crate) async fn read_order_evidence_in(
    conn: &mut PgConnection,
    id: OrderId,
    symbol: &str,
    leverage: u8,
    mode: MarginMode,
) -> Result<Option<FuturesDemoOrderEvidence>, OmsError> {
    #[derive(sqlx::FromRow)]
    struct Row {
        #[sqlx(flatten)]
        order: OrderRow,
        submission_state: String,
    }
    let row: Option<Row> = sqlx::query_as("SELECT * FROM orders WHERE id=$1")
        .bind(id.0)
        .fetch_optional(&mut *conn)
        .await?;
    let Some(row) = row else {
        return Ok(None);
    };
    let duplicate: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM fills a JOIN fills b
             ON a.venue=b.venue AND a.symbol=b.symbol AND a.exchange_trade_id=b.exchange_trade_id
             AND a.order_id<>b.order_id WHERE a.order_id=$1)",
    )
    .bind(id.0)
    .fetch_one(&mut *conn)
    .await?;
    if duplicate {
        return Err(invalid());
    }
    #[derive(sqlx::FromRow)]
    struct WithPnl {
        #[sqlx(flatten)]
        fill: FillRow,
        futures_realized_pnl_usdt: Option<Decimal>,
    }
    let rows: Vec<WithPnl> = sqlx::query_as(
        "SELECT * FROM fills WHERE order_id=$1 ORDER BY exchange_trade_id,id LIMIT 1000",
    )
    .bind(id.0)
    .fetch_all(&mut *conn)
    .await?;
    let pnl: std::collections::HashMap<_, _> = rows
        .iter()
        .map(|r| {
            (
                r.fill.exchange_trade_id.clone(),
                r.futures_realized_pnl_usdt,
            )
        })
        .collect();
    let mut evidence = validate(
        Order::try_from(row.order)?,
        SubmissionState::parse(&row.submission_state)?,
        rows.into_iter().map(|r| r.fill).collect(),
        symbol,
        leverage,
        mode,
    )?;
    for fill in &mut evidence.fills {
        fill.realized_pnl_usdt = pnl
            .get(&fill.exchange_trade_id.to_string())
            .copied()
            .flatten();
    }
    Ok(Some(evidence))
}

#[cfg(test)]
mod tests {
    use super::*;
    use apexes_core::{FillId, OrderType, Side};
    use chrono::{TimeZone, Utc};
    use rust_decimal_macros::dec;
    use uuid::Uuid;

    fn order() -> Order {
        let now = Utc.timestamp_millis_opt(1_800_000_000_000).unwrap();
        Order {
            reduce_only: true,
            id: OrderId(Uuid::new_v4()),
            exchange_order_id: Some("42".into()),
            symbol: "BTCUSDT".into(),
            venue: Venue::Binance,
            asset_class: AssetClass::Perpetual,
            side: Side::Sell,
            order_type: OrderType::Market,
            quantity: dec!(2),
            price: None,
            stop_price: None,
            leverage: Some(dec!(2)),
            margin_mode: Some(MarginMode::Isolated),
            filled_quantity: dec!(1),
            status: OrderStatus::PartiallyFilled,
            created_at: now,
            updated_at: now,
        }
    }
    fn fill(order: &Order, id: &str) -> FillRow {
        FillRow::from_fill(
            &Fill {
                id: FillId(Uuid::new_v4()),
                order_id: order.id,
                symbol: order.symbol.clone(),
                venue: order.venue,
                side: order.side,
                price: dec!(100),
                quantity: dec!(1),
                fee: dec!(0.01),
                fee_currency: Some("USDT".into()),
                filled_at: order.updated_at,
                leverage: None,
                margin_mode: None,
            },
            id,
        )
    }
    fn check(order: Order, rows: Vec<FillRow>) -> Result<FuturesDemoOrderEvidence, OmsError> {
        validate(
            order,
            SubmissionState::Accepted,
            rows,
            "BTCUSDT",
            2,
            MarginMode::Isolated,
        )
    }
    #[test]
    fn rehydrates_verified_margin_terms_and_complete_prefix() {
        let o = order();
        let evidence = check(o.clone(), vec![fill(&o, "13")]).unwrap();
        assert_eq!(evidence.order, o);
        assert_eq!(evidence.fills[0].exchange_trade_id, 13);
        assert_eq!(evidence.fills[0].fill.leverage, Some(dec!(2)));
        assert_eq!(
            evidence.fills[0].fill.margin_mode,
            Some(MarginMode::Isolated)
        );
    }
    #[test]
    fn rejects_missing_duplicate_and_noncanonical_trade_ids() {
        let o = order();
        assert!(check(o.clone(), vec![]).is_err());
        for id in ["0", "-1", "013", "x"] {
            assert!(check(o.clone(), vec![fill(&o, id)]).is_err());
        }
        let mut o = order();
        o.quantity = dec!(3);
        o.filled_quantity = dec!(2);
        assert!(check(o.clone(), vec![fill(&o, "13"), fill(&o, "13")]).is_err());
    }
    #[test]
    fn rejects_spot_foreign_terms_and_fill_attribution() {
        let o = order();
        let mut wrong = o.clone();
        wrong.asset_class = AssetClass::Spot;
        assert!(check(wrong, vec![fill(&o, "13")]).is_err());
        let mut wrong = o.clone();
        wrong.margin_mode = Some(MarginMode::Cross);
        assert!(check(wrong, vec![fill(&o, "13")]).is_err());
        let mut row = fill(&o, "13");
        row.fee_currency = Some("BNB".into());
        assert!(check(o.clone(), vec![row]).is_err());
        let mut row = fill(&o, "13");
        row.symbol = "ETHUSDT".into();
        assert!(check(o, vec![row]).is_err());
    }
    #[test]
    fn uncertain_submission_is_only_unacknowledged_new_without_fills() {
        let mut o = order();
        o.exchange_order_id = None;
        o.filled_quantity = Decimal::ZERO;
        o.status = OrderStatus::New;
        assert!(
            validate(
                o.clone(),
                SubmissionState::Uncertain,
                vec![],
                "BTCUSDT",
                2,
                MarginMode::Isolated
            )
            .is_ok()
        );
        assert!(
            validate(
                o.clone(),
                SubmissionState::Submitting,
                vec![],
                "BTCUSDT",
                2,
                MarginMode::Isolated
            )
            .is_ok()
        );
        assert!(check(o, vec![]).is_err());
    }
    #[tokio::test]
    #[ignore = "requires isolated PostgreSQL"]
    async fn read_only_snapshot_detects_unknown_missing_and_mismatched_order_terms() {
        let base = std::env::var("APEXES_POST_TRADE_TEST_POSTGRES_URL")
            .unwrap_or_else(|_| "postgres://apexes:apexes@localhost:5432/apexes".into());
        let admin = sqlx::PgPool::connect(&base).await.unwrap();
        let schema = format!("futures_order_evidence_{}", Uuid::new_v4().simple());
        sqlx::query(sqlx::AssertSqlSafe(format!("CREATE SCHEMA {schema}")))
            .execute(&admin)
            .await
            .unwrap();
        let separator = if base.contains('?') { '&' } else { '?' };
        let url = format!("{base}{separator}options=-csearch_path%3D{schema}");
        let store = OrderStore::new(&url).await.unwrap();
        let o = order();
        assert!(
            store
                .futures_demo_order_evidence(o.id, "BTCUSDT", 2, MarginMode::Isolated)
                .await
                .unwrap()
                .is_none()
        );
        store.upsert_order(&o).await.unwrap();
        assert!(
            store
                .futures_demo_order_evidence(o.id, "BTCUSDT", 2, MarginMode::Isolated)
                .await
                .is_err()
        );
        let f = Fill::try_from(fill(&o, "13")).unwrap();
        assert!(store.insert_fill(&f, "13").await.unwrap());
        let evidence = store
            .futures_demo_order_evidence(o.id, "BTCUSDT", 2, MarginMode::Isolated)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(evidence.order, o);
        assert_eq!(evidence.fills.len(), 1);
        assert_eq!(evidence.fills[0].fill.leverage, Some(dec!(2)));
        assert_eq!(
            store
                .futures_demo_order_evidence(o.id, "BTCUSDT", 2, MarginMode::Isolated)
                .await
                .unwrap()
                .unwrap(),
            evidence
        );
        assert!(
            store
                .futures_demo_order_evidence(o.id, "BTCUSDT", 3, MarginMode::Isolated)
                .await
                .is_err()
        );
        drop(store);
        sqlx::query(sqlx::AssertSqlSafe(format!("DROP SCHEMA {schema} CASCADE")))
            .execute(&admin)
            .await
            .unwrap();
        admin.close().await;
    }
}
