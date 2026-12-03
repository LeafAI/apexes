//! F02.05: durable, conservative capital budgets for managed Spot EMS
//! parents. Allocation is exclusive across all potentially affected
//! assets; child reservations consume budget before dispatch, then settle
//! against authoritative terminal spend so unused capacity can be reused.
use super::OrderStore;
use crate::{OmsError, manager::SpotReservation};
use apexes_core::{Order, Side};
use apexes_strategy::OrderIntent;
use rust_decimal::Decimal;
use sqlx::PgConnection;
use uuid::Uuid;

#[derive(sqlx::FromRow)]
struct Allocation {
    id: Uuid,
    symbol: String,
    side: String,
    total_quantity: Decimal,
    allocated_quantity: Decimal,
    budget: Decimal,
    allocated_amount: Decimal,
    spend_asset: String,
    receipt_asset: String,
    discount_asset: Option<String>,
    discount_budget: Decimal,
    allocated_discount_amount: Decimal,
    release_requested: bool,
}

#[derive(sqlx::FromRow)]
struct ParentSettlement {
    parent_allocation_id: Uuid,
    side: String,
    spend_asset: String,
    reserved_amount: Decimal,
    discount_asset: Option<String>,
    reserved_discount_amount: Option<Decimal>,
    quantity: Decimal,
    exchange_order_id: Option<String>,
}

const ACTIVE: &str = "SELECT p.* FROM spot_parent_allocations p
 WHERE NOT p.release_requested OR EXISTS(
 SELECT 1 FROM orders o WHERE o.parent_allocation_id=p.id
 AND o.status IN ('New','PartiallyFilled'))";

fn reject(reason: &str) -> OmsError {
    OmsError::OrderRejected {
        reason: reason.into(),
    }
}

impl Allocation {
    fn matches(&self, intent: &OrderIntent, reservation: &SpotReservation) -> bool {
        self.symbol == intent.symbol
            && self.side == format!("{:?}", intent.side)
            && self.spend_asset == reservation.spend_asset
            && self.receipt_asset == reservation.receipt_asset
            && self.discount_asset.as_deref()
                == reservation
                    .commission
                    .as_ref()
                    .and_then(|c| c.discount_asset.as_deref())
    }

    fn overlaps(&self, reservation: &SpotReservation) -> bool {
        let own = [
            Some(self.spend_asset.as_str()),
            Some(self.receipt_asset.as_str()),
            self.discount_asset.as_deref(),
        ];
        let other = [
            Some(reservation.spend_asset.as_str()),
            Some(reservation.receipt_asset.as_str()),
            reservation
                .commission
                .as_ref()
                .and_then(|c| c.discount_asset.as_deref()),
        ];
        own.into_iter()
            .flatten()
            .any(|asset| other.contains(&Some(asset)))
    }
}

impl OrderStore {
    pub(super) async fn migrate_parent_capital(pool: &sqlx::PgPool) -> Result<(), OmsError> {
        sqlx::query("CREATE TABLE IF NOT EXISTS spot_parent_allocations (
            id UUID PRIMARY KEY, symbol TEXT NOT NULL, side TEXT NOT NULL,
            total_quantity NUMERIC NOT NULL CHECK(total_quantity>0),
            allocated_quantity NUMERIC NOT NULL DEFAULT 0 CHECK(allocated_quantity>=0 AND allocated_quantity<=total_quantity),
            budget NUMERIC NOT NULL CHECK(budget>0),
            allocated_amount NUMERIC NOT NULL DEFAULT 0 CHECK(allocated_amount>=0 AND allocated_amount<=budget),
            spend_asset TEXT NOT NULL, receipt_asset TEXT NOT NULL, discount_asset TEXT,
            commission_rate NUMERIC NOT NULL, commission_at TIMESTAMPTZ NOT NULL,
            reference_price NUMERIC NOT NULL,
            discount_budget NUMERIC NOT NULL DEFAULT 0 CHECK(discount_budget>=0),
            allocated_discount_amount NUMERIC NOT NULL DEFAULT 0 CHECK(allocated_discount_amount>=0 AND allocated_discount_amount<=discount_budget),
            discount_price NUMERIC, discount_at TIMESTAMPTZ,
            release_requested BOOLEAN NOT NULL DEFAULT FALSE,
            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW())").execute(pool).await?;
        sqlx::query(
            "ALTER TABLE spot_parent_allocations
            ADD COLUMN IF NOT EXISTS discount_budget NUMERIC NOT NULL DEFAULT 0,
            ADD COLUMN IF NOT EXISTS allocated_discount_amount NUMERIC NOT NULL DEFAULT 0,
            ADD COLUMN IF NOT EXISTS discount_price NUMERIC,
            ADD COLUMN IF NOT EXISTS discount_at TIMESTAMPTZ",
        )
        .execute(pool)
        .await?;
        sqlx::query("DO $$ BEGIN
            IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname='spot_parent_allocations_discount_budget_check') THEN
                ALTER TABLE spot_parent_allocations ADD CONSTRAINT spot_parent_allocations_discount_budget_check
                CHECK (discount_budget >= 0 AND allocated_discount_amount >= 0 AND allocated_discount_amount <= discount_budget);
            END IF;
            IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname='spot_parent_allocations_discount_evidence_check') THEN
                ALTER TABLE spot_parent_allocations ADD CONSTRAINT spot_parent_allocations_discount_evidence_check
                CHECK ((discount_price IS NULL AND discount_at IS NULL) OR (discount_price > 0 AND discount_at IS NOT NULL));
            END IF;
        END $$")
            .execute(pool).await?;
        sqlx::query(
            "ALTER TABLE orders
             ADD COLUMN IF NOT EXISTS parent_allocation_id UUID REFERENCES spot_parent_allocations(id),
             ADD COLUMN IF NOT EXISTS parent_budget_settled BOOLEAN NOT NULL DEFAULT FALSE,
             ADD COLUMN IF NOT EXISTS parent_consumed_quantity NUMERIC,
             ADD COLUMN IF NOT EXISTS parent_consumed_amount NUMERIC,
             ADD COLUMN IF NOT EXISTS parent_consumed_discount_amount NUMERIC",
        )
        .execute(pool)
        .await?;
        sqlx::query("DO $$ BEGIN
            IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname='orders_parent_budget_settlement_check') THEN
                ALTER TABLE orders ADD CONSTRAINT orders_parent_budget_settlement_check CHECK (
                    (NOT parent_budget_settled AND parent_consumed_quantity IS NULL
                        AND parent_consumed_amount IS NULL AND parent_consumed_discount_amount IS NULL)
                    OR (parent_budget_settled AND parent_consumed_quantity IS NOT NULL
                        AND parent_consumed_amount IS NOT NULL AND parent_consumed_discount_amount IS NOT NULL
                        AND parent_consumed_quantity >= 0 AND parent_consumed_amount >= 0
                        AND parent_consumed_discount_amount >= 0));
            END IF;
        END $$")
            .execute(pool).await?;
        sqlx::query("CREATE INDEX IF NOT EXISTS idx_orders_parent_allocation ON orders(parent_allocation_id)").execute(pool).await?;

        // Recover a crash between terminal order persistence and parent-budget
        // settlement. The per-order marker makes this idempotent.
        let terminal: Vec<Uuid> = sqlx::query_scalar(
            "SELECT id FROM orders WHERE parent_allocation_id IS NOT NULL
             AND NOT parent_budget_settled AND status IN ('Filled','Cancelled','Rejected')
             ORDER BY created_at,id",
        )
        .fetch_all(pool)
        .await?;
        for order_id in terminal {
            let mut tx = pool.begin().await?;
            Self::settle_parent_capital_on(&mut tx, order_id).await?;
            tx.commit().await?;
        }
        Ok(())
    }

    pub(crate) async fn settle_parent_capital(&self, order_id: Uuid) -> Result<(), OmsError> {
        let mut tx = self.pool.begin().await?;
        Self::settle_parent_capital_on(&mut tx, order_id).await?;
        tx.commit().await?;
        Ok(())
    }

    pub(crate) async fn settle_parent_capital_on(
        connection: &mut PgConnection,
        order_id: Uuid,
    ) -> Result<(), OmsError> {
        let row: Option<ParentSettlement> = sqlx::query_as(
            "SELECT parent_allocation_id,side,reserved_spend_asset AS spend_asset,reserved_amount,
                    reserved_discount_asset AS discount_asset,reserved_discount_amount,
                    quantity,exchange_order_id
             FROM orders
             WHERE id=$1 AND parent_allocation_id IS NOT NULL
               AND NOT parent_budget_settled
               AND status IN ('Filled','Cancelled','Rejected')
             FOR UPDATE",
        )
        .bind(order_id)
        .fetch_optional(&mut *connection)
        .await?;
        let Some(row) = row else {
            return Ok(());
        };
        let ParentSettlement {
            parent_allocation_id: parent,
            side,
            spend_asset,
            reserved_amount,
            discount_asset,
            reserved_discount_amount,
            quantity,
            exchange_order_id,
        } = row;
        let reserved_discount = reserved_discount_amount.unwrap_or(Decimal::ZERO);
        if reserved_amount < Decimal::ZERO || reserved_discount < Decimal::ZERO {
            return Err(reject("invalid terminal parent reservation"));
        }
        let (actual_spend, actual_discount): (Decimal, Decimal) = sqlx::query_as(
            "SELECT
                COALESCE(SUM(
                    CASE WHEN $2='Buy' THEN f.price*f.quantity ELSE f.quantity END
                    + CASE WHEN f.fee_currency=$3 OR (f.fee_currency IS NULL AND $2='Buy')
                        THEN f.fee ELSE 0 END),0),
                COALESCE(SUM(CASE WHEN $4::text IS NOT NULL AND f.fee_currency=$4
                    THEN f.fee ELSE 0 END),0)
             FROM fills f WHERE f.order_id=$1",
        )
        .bind(order_id)
        .bind(&side)
        .bind(&spend_asset)
        .bind(discount_asset.as_deref())
        .fetch_one(&mut *connection)
        .await?;
        if actual_spend < Decimal::ZERO || actual_discount < Decimal::ZERO {
            return Err(reject("invalid authoritative terminal spend"));
        }
        // Never credit an overrun back into a parent budget. The separate
        // reservation-breach latch remains authoritative for excess fills.
        let consumed_quantity = if exchange_order_id.is_some() {
            quantity
        } else {
            Decimal::ZERO
        };
        let consumed_amount = actual_spend.min(reserved_amount);
        let consumed_discount = actual_discount.min(reserved_discount);
        let released_quantity = quantity - consumed_quantity;
        let released_amount = reserved_amount - consumed_amount;
        let released_discount = reserved_discount - consumed_discount;
        let result = sqlx::query(
            "UPDATE spot_parent_allocations
             SET allocated_quantity=allocated_quantity-$2,
                 allocated_amount=allocated_amount-$3,
                 allocated_discount_amount=allocated_discount_amount-$4
             WHERE id=$1 AND allocated_quantity >= $2
               AND allocated_amount >= $3 AND allocated_discount_amount >= $4",
        )
        .bind(parent)
        .bind(released_quantity)
        .bind(released_amount)
        .bind(released_discount)
        .execute(&mut *connection)
        .await?;
        if result.rows_affected() != 1 {
            return Err(reject("terminal parent budget settlement is inconsistent"));
        }
        let result = sqlx::query(
            "UPDATE orders SET parent_budget_settled=TRUE,
                parent_consumed_quantity=$2,parent_consumed_amount=$3,
                parent_consumed_discount_amount=$4
             WHERE id=$1 AND NOT parent_budget_settled",
        )
        .bind(order_id)
        .bind(consumed_quantity)
        .bind(consumed_amount)
        .bind(consumed_discount)
        .execute(&mut *connection)
        .await?;
        if result.rows_affected() != 1 {
            return Err(reject("terminal parent budget settlement raced"));
        }
        Ok(())
    }

    pub(crate) async fn check_parent_capital(
        &self,
        parent: Option<Uuid>,
        intent: &OrderIntent,
        reservation: &SpotReservation,
    ) -> Result<(), OmsError> {
        let rows: Vec<Allocation> = sqlx::query_as(ACTIVE).fetch_all(&self.pool).await?;
        let mut found = parent.is_none();
        for row in rows {
            if Some(row.id) == parent {
                found = true;
                if row.release_requested
                    || !row.matches(intent, reservation)
                    || row.allocated_quantity + intent.quantity > row.total_quantity
                    || row.allocated_amount + reservation.amount > row.budget
                    || row.allocated_discount_amount
                        + reservation.discount_fee_amount.unwrap_or(Decimal::ZERO)
                        > row.discount_budget
                {
                    return Err(reject(
                        "EMS child exceeds or mismatches durable parent allocation",
                    ));
                }
            } else if row.overlaps(reservation) {
                return Err(reject("asset reserved by an EMS parent"));
            }
        }
        if !found {
            return Err(reject("EMS parent allocation missing"));
        }
        Ok(())
    }

    pub(crate) async fn reserve_parent_capital(
        &self,
        id: Uuid,
        intent: &OrderIntent,
        reservation: &SpotReservation,
    ) -> Result<(), OmsError> {
        let commission = reservation
            .commission
            .as_ref()
            .ok_or_else(|| reject("parent commission missing"))?;
        sqlx::query("INSERT INTO spot_parent_allocations(id,symbol,side,total_quantity,budget,spend_asset,receipt_asset,
            discount_asset,commission_rate,commission_at,reference_price,discount_budget,discount_price,discount_at)
            VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14)")
            .bind(id).bind(&intent.symbol).bind(format!("{:?}",intent.side)).bind(intent.quantity)
            .bind(reservation.amount).bind(&reservation.spend_asset).bind(&reservation.receipt_asset)
            .bind(&commission.discount_asset).bind(commission.rate).bind(commission.observed_at).bind(reservation.reference_price)
            .bind(reservation.discount_fee_amount.unwrap_or(Decimal::ZERO)).bind(reservation.discount_fee_price).bind(reservation.discount_fee_at)
            .execute(&self.pool).await?;
        Ok(())
    }

    pub(crate) async fn consume_parent_capital(
        connection: &mut PgConnection,
        parent: Uuid,
        order: &Order,
        reservation: &SpotReservation,
    ) -> Result<(), OmsError> {
        let discount_amount = reservation.discount_fee_amount.unwrap_or(Decimal::ZERO);
        let result=sqlx::query("UPDATE spot_parent_allocations SET allocated_quantity=allocated_quantity+$4,
            allocated_amount=allocated_amount+$5, allocated_discount_amount=allocated_discount_amount+$9
            WHERE id=$1 AND symbol=$2 AND side=$3 AND NOT release_requested
            AND allocated_quantity+$4<=total_quantity AND allocated_amount+$5<=budget
            AND allocated_discount_amount+$9<=discount_budget
            AND spend_asset=$6 AND receipt_asset=$7 AND discount_asset IS NOT DISTINCT FROM $8")
            .bind(parent).bind(&order.symbol).bind(format!("{:?}",order.side)).bind(order.quantity).bind(reservation.amount)
            .bind(&reservation.spend_asset).bind(&reservation.receipt_asset)
            .bind(reservation.commission.as_ref().and_then(|c|c.discount_asset.as_deref()))
            .bind(discount_amount)
            .execute(connection).await?;
        if result.rows_affected() != 1 {
            return Err(reject("EMS parent allocation unavailable or exhausted"));
        }
        Ok(())
    }

    pub(crate) async fn verify_parent_capital(
        &self,
        id: Uuid,
        symbol: &str,
        side: Side,
        total: Decimal,
        submitted: Decimal,
    ) -> Result<(), OmsError> {
        let row: Option<Allocation> =
            sqlx::query_as("SELECT * FROM spot_parent_allocations WHERE id=$1")
                .bind(id)
                .fetch_optional(&self.pool)
                .await?;
        let (quantity, amount, discount_amount): (Decimal, Decimal, Decimal) = sqlx::query_as(
            "SELECT COALESCE(SUM(COALESCE(parent_consumed_quantity,quantity)),0),
             COALESCE(SUM(COALESCE(parent_consumed_amount,reserved_amount)),0),
             COALESCE(SUM(COALESCE(parent_consumed_discount_amount,reserved_discount_amount)),0)
             FROM orders WHERE parent_allocation_id=$1",
        )
        .bind(id)
        .fetch_one(&self.pool)
        .await?;
        if !row.is_some_and(|p| {
            !p.release_requested
                && p.symbol == symbol
                && p.side == format!("{side:?}")
                && p.total_quantity == total
                && p.allocated_quantity == submitted
                && p.allocated_quantity == quantity
                && p.allocated_amount == amount
                && p.allocated_discount_amount == discount_amount
                && p.allocated_discount_amount <= p.discount_budget
        }) {
            return Err(reject(
                "EMS parent allocation does not match recovered scheduling journal",
            ));
        }
        Ok(())
    }

    pub(crate) async fn release_parent_capital(&self, id: Uuid) -> Result<(), OmsError> {
        sqlx::query("UPDATE spot_parent_allocations SET release_requested=TRUE WHERE id=$1")
            .bind(id)
            .execute(&self.pool)
            .await?;
        Ok(())
    }
}
