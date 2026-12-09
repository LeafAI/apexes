//! Coherent, read-only projection of durable managed EMS parent budgets.
//! Parent allocation totals include both outstanding child holds and
//! historical consumed amounts. Only the unallocated remainder of an
//! unreleased parent is an additional hold.
use super::{Allocation, OrderStore, reject};
use crate::{OmsError, manager::SpotReservation};
use apexes_core::{Instrument, Order, OrderId, OrderStatus, Side};
use apexes_strategy::CapitalObservation;
use rust_decimal::Decimal;
use std::collections::{HashMap, HashSet};
use uuid::Uuid;

const MAX_PARENTS: usize = 512;
const MAX_CHILDREN: usize = 8192;

// Include unsettled terminal children so a release cannot hide a
// settlement failure. Fully settled and released history is not a hold.
const ACTIVE_PARENTS: &str = "SELECT p.* FROM spot_parent_allocations p
    WHERE NOT p.release_requested OR EXISTS(
        SELECT 1 FROM orders o WHERE o.parent_allocation_id=p.id
        AND (NOT o.parent_budget_settled OR o.status IN ('New','PartiallyFilled')))
    ORDER BY p.id LIMIT 513";

const SELECT_CHILDREN: &str = "SELECT id,parent_allocation_id,symbol,side,status,
    quantity,filled_quantity,reserved_spend_asset,reserved_receipt_asset,
    reserved_amount,reserved_discount_asset,reserved_discount_amount,
    parent_budget_settled,parent_consumed_quantity,parent_consumed_amount,
    parent_consumed_discount_amount
    FROM orders WHERE parent_allocation_id=ANY($1)
    ORDER BY parent_allocation_id,id LIMIT 8193";

#[derive(Debug, Clone, sqlx::FromRow)]
struct Child {
    id: Uuid,
    parent_allocation_id: Uuid,
    symbol: String,
    side: String,
    status: String,
    quantity: Decimal,
    filled_quantity: Decimal,
    reserved_spend_asset: Option<String>,
    reserved_receipt_asset: Option<String>,
    reserved_amount: Option<Decimal>,
    reserved_discount_asset: Option<String>,
    reserved_discount_amount: Option<Decimal>,
    parent_budget_settled: bool,
    parent_consumed_quantity: Option<Decimal>,
    parent_consumed_amount: Option<Decimal>,
    parent_consumed_discount_amount: Option<Decimal>,
}

#[derive(Debug, Clone)]
struct WorkingChild {
    parent: Uuid,
    row: Child,
}

#[derive(Debug, Clone, Default)]
pub(crate) struct ParentHoldProjection {
    /// The extra budget holds beyond the already tracked working orders.
    additional: HashMap<String, Vec<Decimal>>,
    working: HashMap<OrderId, WorkingChild>,
    // Parent admission excludes overlapping spend, receipt and discount
    // assets, even if only one of them currently has a positive hold.
    exclusive: HashMap<String, Uuid>,
    unreleased: HashSet<Uuid>,
}

fn exact_sum(values: impl IntoIterator<Item = Decimal>) -> Option<Decimal> {
    // from_reservations uses the same exact arithmetic as the strategy
    // projection, not Decimal's silently rounded intermediate addition.
    Some(CapitalObservation::from_reservations(Decimal::ZERO, values)?.reserved)
}

fn remainder(total: Decimal, consumed: Decimal) -> Option<Decimal> {
    if total < consumed {
        return None;
    }
    Some(CapitalObservation::from_balances(total, consumed)?.unreserved)
}

fn asset(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 24
        && value
            .bytes()
            .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit())
}

fn valid_child(parent: &Allocation, child: &Child) -> Option<(Decimal, Decimal, Decimal, bool)> {
    let third = parent
        .discount_asset
        .as_deref()
        .filter(|a| *a != parent.spend_asset && *a != parent.receipt_asset);
    if child.parent_allocation_id != parent.id
        || child.symbol != parent.symbol
        || child.side != parent.side
        || child.reserved_spend_asset.as_deref() != Some(parent.spend_asset.as_str())
        || child.reserved_receipt_asset.as_deref() != Some(parent.receipt_asset.as_str())
        || child.reserved_discount_asset != parent.discount_asset
        || child.quantity <= Decimal::ZERO
        || child.filled_quantity < Decimal::ZERO
        || child.filled_quantity > child.quantity
    {
        return None;
    }
    let spend = child.reserved_amount?;
    if spend <= Decimal::ZERO {
        return None;
    }
    let discount = match (third, child.reserved_discount_amount) {
        (None, None) => Decimal::ZERO,
        (Some(_), Some(v)) if v >= Decimal::ZERO => v,
        _ => return None,
    };
    let consumed = (
        child.parent_consumed_quantity,
        child.parent_consumed_amount,
        child.parent_consumed_discount_amount,
    );
    match child.status.as_str() {
        "New" | "PartiallyFilled"
            if !child.parent_budget_settled
                && consumed == (None, None, None)
                && child.filled_quantity < child.quantity
                && (child.status == "New") == child.filled_quantity.is_zero() =>
        {
            Some((child.quantity, spend, discount, true))
        }
        "Filled" | "Cancelled" | "Rejected" if child.parent_budget_settled => {
            if (child.status == "Filled" && child.filled_quantity != child.quantity)
                || (child.status == "Rejected" && !child.filled_quantity.is_zero())
            {
                return None;
            }
            let (q, s, d) = (consumed.0?, consumed.1?, consumed.2?);
            if q < child.filled_quantity
                || q > child.quantity
                || s < Decimal::ZERO
                || s > spend
                || d < Decimal::ZERO
                || d > discount
            {
                return None;
            }
            Some((q, s, d, false))
        }
        _ => None,
    }
}

fn project(
    parents: &[Allocation],
    children: Vec<Child>,
    instruments: &[Instrument],
) -> Option<ParentHoldProjection> {
    if parents.len() > MAX_PARENTS
        || children.len() > MAX_CHILDREN
        || instruments.is_empty()
        || instruments.len() > 128
    {
        return None;
    }
    let mut scope = HashMap::new();
    for i in instruments {
        if scope
            .insert(i.symbol.as_str(), apexes_core::spot_wallet::wallet_pair(i)?)
            .is_some()
        {
            return None;
        }
    }
    let mut result = ParentHoldProjection::default();
    let mut grouped: HashMap<Uuid, Vec<Child>> = HashMap::new();
    let mut child_ids = HashSet::new();
    for child in children {
        if !child_ids.insert(child.id) {
            return None;
        }
        grouped
            .entry(child.parent_allocation_id)
            .or_default()
            .push(child);
    }
    let mut parent_ids = HashSet::new();
    for p in parents {
        let (base, quote) = *scope.get(p.symbol.as_str())?;
        let (spend, receipt) = match p.side.as_str() {
            "Buy" => (quote, base),
            "Sell" => (base, quote),
            _ => return None,
        };
        if !parent_ids.insert(p.id)
            || p.spend_asset != spend
            || p.receipt_asset != receipt
            || p.total_quantity <= Decimal::ZERO
            || p.budget <= Decimal::ZERO
            || p.allocated_quantity < Decimal::ZERO
            || p.allocated_quantity > p.total_quantity
            || p.discount_asset.as_deref().is_some_and(|a| !asset(a))
        {
            return None;
        }
        let third = p
            .discount_asset
            .as_deref()
            .filter(|a| *a != spend && *a != receipt);
        if third.is_none()
            && (!p.discount_budget.is_zero() || !p.allocated_discount_amount.is_zero())
        {
            return None;
        }
        let remaining = remainder(p.budget, p.allocated_amount)?;
        let remaining_discount = remainder(p.discount_budget, p.allocated_discount_amount)?;
        let mut qty = Vec::new();
        let mut amounts = Vec::new();
        let mut discounts = Vec::new();
        let mut has_working = false;
        for child in grouped.remove(&p.id).unwrap_or_default() {
            let (q, s, d, working) = valid_child(p, &child)?;
            qty.push(q);
            amounts.push(s);
            discounts.push(d);
            if working {
                has_working = true;
                result.working.insert(
                    OrderId(child.id),
                    WorkingChild {
                        parent: p.id,
                        row: child,
                    },
                );
            }
        }
        if exact_sum(qty)? != p.allocated_quantity
            || exact_sum(amounts)? != p.allocated_amount
            || exact_sum(discounts)? != p.allocated_discount_amount
        {
            return None;
        }
        if p.release_requested && !has_working {
            // A released, fully settled parent is excluded by the query.
            return None;
        }
        for a in [Some(spend), Some(receipt), third].into_iter().flatten() {
            if result.exclusive.insert(a.to_owned(), p.id).is_some() {
                return None;
            }
        }
        if !p.release_requested {
            result.unreleased.insert(p.id);
            result
                .additional
                .entry(spend.to_owned())
                .or_default()
                .push(remaining);
            if let Some(a) = third {
                result
                    .additional
                    .entry(a.to_owned())
                    .or_default()
                    .push(remaining_discount);
            }
        }
    }
    if !grouped.is_empty() {
        return None;
    }
    Some(result)
}

impl ParentHoldProjection {
    /// The caller's parent lifecycle map must agree exactly with the
    /// currently unreleased durable parent allocations. A transition in
    /// progress is not proof of a complete local budget view.
    pub(crate) fn matches_parents(
        &self,
        parents: &HashMap<apexes_strategy::ParentOrderId, apexes_strategy::ParentOrderStatus>,
    ) -> bool {
        self.unreleased.len() == parents.len()
            && parents.iter().all(|(id, status)| {
                matches!(status, apexes_strategy::ParentOrderStatus::Scheduling)
                    && self.unreleased.contains(&id.0)
            })
    }

    /// Verify durable working children against the current in-process
    /// manager map, then return only extra parent holds. The caller
    /// already counts all working orders, so never add child holds again.
    pub(crate) fn additional_holds(
        &self,
        orders: &HashMap<OrderId, Order>,
        reservations: &HashMap<OrderId, SpotReservation>,
    ) -> Option<&HashMap<String, Vec<Decimal>>> {
        for (id, child) in &self.working {
            let order = orders.get(id)?;
            let reservation = reservations.get(id)?;
            let row = &child.row;
            let side = match order.side {
                Side::Buy => "Buy",
                Side::Sell => "Sell",
            };
            let status = match order.status {
                OrderStatus::New => "New",
                OrderStatus::PartiallyFilled => "PartiallyFilled",
                _ => return None,
            };
            if order.id != *id
                || order.symbol != row.symbol
                || side != row.side
                || status != row.status
                || order.quantity != row.quantity
                || order.filled_quantity != row.filled_quantity
                || row.reserved_amount != Some(reservation.amount)
                || row.reserved_spend_asset.as_deref() != Some(&reservation.spend_asset)
                || row.reserved_receipt_asset.as_deref() != Some(&reservation.receipt_asset)
                || row.reserved_discount_amount != reservation.discount_fee_amount
                || row.reserved_discount_asset.as_deref()
                    != reservation.commission.as_ref()?.discount_asset.as_deref()
                || self.exclusive.get(&reservation.spend_asset) != Some(&child.parent)
            {
                return None;
            }
        }
        for (id, r) in reservations {
            if !self.working.contains_key(id)
                && [
                    Some(r.spend_asset.as_str()),
                    Some(r.receipt_asset.as_str()),
                    r.commission.as_ref()?.discount_asset.as_deref(),
                ]
                .into_iter()
                .flatten()
                .any(|a| self.exclusive.contains_key(a))
            {
                return None;
            }
        }
        Some(&self.additional)
    }
}

impl OrderStore {
    /// Both selected tables are read from one read-only repeatable-read
    /// snapshot. No DDL, locks on orders, or repair writes are performed.
    pub(crate) async fn read_parent_hold_projection(
        &self,
        instruments: &[Instrument],
    ) -> Result<ParentHoldProjection, OmsError> {
        let mut tx = self.pool.begin().await?;
        sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
            .execute(&mut *tx)
            .await?;
        let parents: Vec<Allocation> = sqlx::query_as(ACTIVE_PARENTS).fetch_all(&mut *tx).await?;
        if parents.len() > MAX_PARENTS {
            return Err(reject("parent projection exceeds bounded inventory"));
        }
        let ids: Vec<_> = parents.iter().map(|p| p.id).collect();
        let children: Vec<Child> = sqlx::query_as(SELECT_CHILDREN)
            .bind(ids)
            .fetch_all(&mut *tx)
            .await?;
        let result = project(&parents, children, instruments)
            .ok_or_else(|| reject("parent capital projection incomplete"))?;
        tx.commit().await?;
        Ok(result)
    }
}

#[cfg(test)]
#[path = "projection/tests.rs"]
mod tests;
