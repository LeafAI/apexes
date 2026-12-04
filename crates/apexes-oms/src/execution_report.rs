//! Read-only reconciliation of the authoritative OMS order and fill tables.
//!
//! The current OMS schema has no account foreign key on orders or fills. This
//! report is therefore explicitly schema-wide; it must never be presented as
//! an account-specific report. Account-scoped native-balance and exposure
//! reporting remains the separate `AccountCapitalStore` contract.

use std::collections::BTreeMap;

use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use sqlx::FromRow;
use uuid::Uuid;

use crate::{OmsError, store::OrderStore};

/// Hard bounds for a complete schema-wide OMS journal snapshot.
pub const MAX_EXECUTION_REPORT_ORDERS: i64 = 10_000;
pub const MAX_EXECUTION_REPORT_FILLS: i64 = 50_000;
pub const MAX_EXECUTION_REPORT_TEXT_BYTES: i64 = 64 * 1024 * 1024;

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct ExecutionQuantityKey {
    pub symbol: String,
    pub side: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExecutionJournalException {
    pub code: String,
    pub order_id: Option<Uuid>,
    pub fill_id: Option<Uuid>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReservationBreachEvidence {
    pub order_id: Uuid,
    pub spend_asset: Option<String>,
    pub receipt_asset: Option<String>,
    pub reserved_amount: Option<Decimal>,
    pub owned_quantity: Option<Decimal>,
    pub reference_price: Option<Decimal>,
    pub market_buy_cap: Option<Decimal>,
    pub commission_rate: Option<Decimal>,
    pub commission_observed_at: Option<DateTime<Utc>>,
    pub discount_asset: Option<String>,
    pub discount_amount: Option<Decimal>,
    pub discount_price: Option<Decimal>,
    pub discount_observed_at: Option<DateTime<Utc>>,
    pub parent_allocation_id: Option<Uuid>,
    pub fill_ids: Vec<Uuid>,
}

/// Deterministic report over every order and fill in one connected schema.
/// Quantities remain grouped by symbol/side and fees by native fee asset;
/// no quote currency, account, FX rate or risk refusal reason is inferred.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PostTradeExecutionReport {
    pub schema_version: u32,
    pub scope: String,
    pub database: String,
    pub schema: String,
    pub order_count: u64,
    pub fill_count: u64,
    pub working_orders: u64,
    pub reservation_breach_orders: u64,
    pub reservation_breaches: Vec<ReservationBreachEvidence>,
    pub unresolved_submissions: u64,
    pub unpriced_fee_count: u64,
    pub order_status_counts: BTreeMap<String, u64>,
    pub submission_state_counts: BTreeMap<String, u64>,
    pub filled_quantity_by_symbol_side: BTreeMap<ExecutionQuantityKey, Decimal>,
    pub fees_by_asset: BTreeMap<String, Decimal>,
    pub reconciled: bool,
    pub exceptions: Vec<ExecutionJournalException>,
    pub journal_sha256: String,
}

#[derive(Debug, Clone, FromRow, Serialize)]
struct OrderJournalRow {
    id: Uuid,
    exchange_order_id: Option<String>,
    symbol: String,
    venue: String,
    asset_class: String,
    side: String,
    order_type: String,
    quantity: Decimal,
    price: Option<Decimal>,
    leverage: Option<Decimal>,
    margin_mode: Option<String>,
    filled_quantity: Decimal,
    status: String,
    created_at: DateTime<Utc>,
    updated_at: DateTime<Utc>,
    submission_state: String,
    reservation_breached: bool,
    reserved_spend_asset: Option<String>,
    reserved_receipt_asset: Option<String>,
    reserved_amount: Option<Decimal>,
    reserved_owned_quantity: Option<Decimal>,
    reserved_reference_price: Option<Decimal>,
    reserved_market_buy_cap: Option<Decimal>,
    reserved_commission_rate: Option<Decimal>,
    reserved_commission_at: Option<DateTime<Utc>>,
    reserved_discount_asset: Option<String>,
    reserved_discount_amount: Option<Decimal>,
    reserved_discount_price: Option<Decimal>,
    reserved_discount_at: Option<DateTime<Utc>>,
    parent_allocation_id: Option<Uuid>,
    ems_parent_id: Option<Uuid>,
    ems_dispatch_id: Option<Uuid>,
}

#[derive(Debug, Clone, FromRow, Serialize)]
struct FillJournalRow {
    id: Uuid,
    order_id: Uuid,
    exchange_trade_id: String,
    symbol: String,
    venue: String,
    side: String,
    price: Decimal,
    quantity: Decimal,
    fee: Decimal,
    fee_currency: Option<String>,
    filled_at: DateTime<Utc>,
}

fn invalid(reason: &'static str) -> OmsError {
    OmsError::InvalidRow {
        reason: reason.into(),
    }
}

fn check_report_bounds(orders: i64, fills: i64, text_bytes: i64) -> Result<(), OmsError> {
    if orders < 0
        || fills < 0
        || text_bytes < 0
        || orders > MAX_EXECUTION_REPORT_ORDERS
        || fills > MAX_EXECUTION_REPORT_FILLS
        || text_bytes > MAX_EXECUTION_REPORT_TEXT_BYTES
    {
        return Err(invalid("OMS execution journal exceeds report bounds"));
    }
    Ok(())
}

fn checked_add(target: &mut Decimal, value: Decimal) -> Result<(), OmsError> {
    *target = target
        .checked_add(value)
        .ok_or_else(|| invalid("post-trade execution report amount overflow"))?;
    Ok(())
}

fn add_count(map: &mut BTreeMap<String, u64>, key: &str) {
    *map.entry(key.to_owned()).or_default() += 1;
}

fn exception(
    exceptions: &mut Vec<ExecutionJournalException>,
    code: &str,
    order_id: Option<Uuid>,
    fill_id: Option<Uuid>,
) {
    exceptions.push(ExecutionJournalException {
        code: code.to_owned(),
        order_id,
        fill_id,
    });
}

fn hash_row<T: Serialize>(hash: &mut Sha256, row: &T) -> Result<(), OmsError> {
    let bytes =
        serde_json::to_vec(row).map_err(|_| invalid("post-trade journal serialization failed"))?;
    hash.update((bytes.len() as u64).to_be_bytes());
    hash.update(bytes);
    Ok(())
}

fn build_report(
    database: String,
    schema: String,
    orders: &[OrderJournalRow],
    fills: &[FillJournalRow],
) -> Result<PostTradeExecutionReport, OmsError> {
    let mut order_by_id = BTreeMap::new();
    let mut report = PostTradeExecutionReport {
        schema_version: 1,
        scope: "all_orders_and_fills_in_connected_schema".into(),
        database: database.clone(),
        schema: schema.clone(),
        order_count: orders.len() as u64,
        fill_count: fills.len() as u64,
        working_orders: 0,
        reservation_breach_orders: 0,
        reservation_breaches: Vec::new(),
        unresolved_submissions: 0,
        unpriced_fee_count: 0,
        order_status_counts: BTreeMap::new(),
        submission_state_counts: BTreeMap::new(),
        filled_quantity_by_symbol_side: BTreeMap::new(),
        fees_by_asset: BTreeMap::new(),
        reconciled: false,
        exceptions: Vec::new(),
        journal_sha256: String::new(),
    };
    let mut hash = Sha256::new();
    hash.update(b"apexes-post-trade-execution-report-v1\0");
    hash_row(&mut hash, &database)?;
    hash_row(&mut hash, &schema)?;
    for order in orders {
        if order_by_id.insert(order.id, order).is_some() {
            return Err(invalid(
                "duplicate OMS order primary key in report snapshot",
            ));
        }
        hash_row(&mut hash, order)?;
        add_count(&mut report.order_status_counts, &order.status);
        add_count(&mut report.submission_state_counts, &order.submission_state);
        if matches!(order.status.as_str(), "New" | "PartiallyFilled") {
            report.working_orders += 1;
        }
        if order.reservation_breached {
            report.reservation_breach_orders += 1;
            exception(
                &mut report.exceptions,
                "persisted_reservation_breach",
                Some(order.id),
                None,
            );
        }
        let unresolved = match order.submission_state.as_str() {
            "Submitting" | "Uncertain" => true,
            "Accepted" => order.exchange_order_id.is_none(),
            "Rejected" => order.exchange_order_id.is_some(),
            _ => {
                exception(
                    &mut report.exceptions,
                    "unknown_submission_state",
                    Some(order.id),
                    None,
                );
                true
            }
        };
        if unresolved {
            report.unresolved_submissions += 1;
            exception(
                &mut report.exceptions,
                "submission_outcome_unresolved",
                Some(order.id),
                None,
            );
        }
        if matches!(order.status.as_str(), "New" | "PartiallyFilled")
            && order.exchange_order_id.is_none()
        {
            exception(
                &mut report.exceptions,
                "working_order_without_exchange_identity",
                Some(order.id),
                None,
            );
        }
        if (order.ems_parent_id.is_some()) != (order.ems_dispatch_id.is_some()) {
            exception(
                &mut report.exceptions,
                "incomplete_ems_child_identity",
                Some(order.id),
                None,
            );
        }
        if !matches!(
            order.venue.as_str(),
            "Sse" | "Szse" | "Hkex" | "Nasdaq" | "Nyse" | "Binance" | "Okx" | "Coinbase"
        ) {
            exception(
                &mut report.exceptions,
                "unknown_order_venue",
                Some(order.id),
                None,
            );
        }
        if !matches!(order.side.as_str(), "Buy" | "Sell") {
            exception(
                &mut report.exceptions,
                "unknown_order_side",
                Some(order.id),
                None,
            );
        }
        if !matches!(
            order.asset_class.as_str(),
            "Spot" | "Perpetual" | "Future" | "Option" | "Equity"
        ) {
            exception(
                &mut report.exceptions,
                "unknown_order_asset_class",
                Some(order.id),
                None,
            );
        }
        if !matches!(
            order.order_type.as_str(),
            "Market" | "Limit" | "Stop" | "StopLimit"
        ) {
            exception(
                &mut report.exceptions,
                "unknown_order_type",
                Some(order.id),
                None,
            );
        }
        if order.symbol.trim().is_empty() {
            exception(
                &mut report.exceptions,
                "empty_order_symbol",
                Some(order.id),
                None,
            );
        }
        if order.quantity <= Decimal::ZERO
            || order.filled_quantity < Decimal::ZERO
            || order.filled_quantity > order.quantity
        {
            exception(
                &mut report.exceptions,
                "invalid_order_quantity",
                Some(order.id),
                None,
            );
        }
        if order.price.is_some_and(|price| price <= Decimal::ZERO) {
            exception(
                &mut report.exceptions,
                "invalid_order_price",
                Some(order.id),
                None,
            );
        }
        if order.created_at > order.updated_at {
            exception(
                &mut report.exceptions,
                "order_timestamp_regression",
                Some(order.id),
                None,
            );
        }
    }

    let mut fill_quantity_by_order = BTreeMap::<Uuid, Decimal>::new();
    let mut fill_ids_by_order = BTreeMap::<Uuid, Vec<Uuid>>::new();
    let mut exchange_trade_ids = BTreeMap::<(String, String, String), Uuid>::new();
    for fill in fills {
        hash_row(&mut hash, fill)?;
        let Some(order) = order_by_id.get(&fill.order_id) else {
            exception(
                &mut report.exceptions,
                "orphan_fill_without_order",
                Some(fill.order_id),
                Some(fill.id),
            );
            continue;
        };
        if !matches!(
            fill.venue.as_str(),
            "Sse" | "Szse" | "Hkex" | "Nasdaq" | "Nyse" | "Binance" | "Okx" | "Coinbase"
        ) {
            exception(
                &mut report.exceptions,
                "unknown_fill_venue",
                Some(order.id),
                Some(fill.id),
            );
        }
        if !matches!(fill.side.as_str(), "Buy" | "Sell") {
            exception(
                &mut report.exceptions,
                "unknown_fill_side",
                Some(order.id),
                Some(fill.id),
            );
        }
        if fill.symbol.trim().is_empty() {
            exception(
                &mut report.exceptions,
                "empty_fill_symbol",
                Some(order.id),
                Some(fill.id),
            );
        }
        if fill.symbol != order.symbol || fill.venue != order.venue || fill.side != order.side {
            exception(
                &mut report.exceptions,
                "fill_order_identity_mismatch",
                Some(order.id),
                Some(fill.id),
            );
        }
        if fill.price <= Decimal::ZERO || fill.quantity <= Decimal::ZERO || fill.fee < Decimal::ZERO
        {
            exception(
                &mut report.exceptions,
                "invalid_fill_amount",
                Some(order.id),
                Some(fill.id),
            );
        }
        if fill.fee > Decimal::ZERO {
            match fill
                .fee_currency
                .as_deref()
                .filter(|asset| !asset.is_empty())
            {
                Some(asset) => {
                    let total = report.fees_by_asset.entry(asset.to_owned()).or_default();
                    checked_add(total, fill.fee)?;
                }
                None => {
                    report.unpriced_fee_count += 1;
                    exception(
                        &mut report.exceptions,
                        "positive_fee_without_asset",
                        Some(order.id),
                        Some(fill.id),
                    );
                }
            }
        }
        let key = ExecutionQuantityKey {
            symbol: fill.symbol.clone(),
            side: fill.side.clone(),
        };
        let total = report
            .filled_quantity_by_symbol_side
            .entry(key)
            .or_default();
        checked_add(total, fill.quantity)?;
        let order_total = fill_quantity_by_order.entry(order.id).or_default();
        checked_add(order_total, fill.quantity)?;
        fill_ids_by_order.entry(order.id).or_default().push(fill.id);
        let trade_key = (
            fill.venue.clone(),
            fill.symbol.clone(),
            fill.exchange_trade_id.clone(),
        );
        if let Some(previous_order) = exchange_trade_ids.insert(trade_key, order.id)
            && previous_order != order.id
        {
            exception(
                &mut report.exceptions,
                "duplicate_exchange_trade_identity",
                Some(order.id),
                Some(fill.id),
            );
        }
        if fill.filled_at < order.created_at {
            exception(
                &mut report.exceptions,
                "fill_predates_order_creation",
                Some(order.id),
                Some(fill.id),
            );
        }
    }

    for order in orders {
        if order.reservation_breached {
            let mut fill_ids = fill_ids_by_order.remove(&order.id).unwrap_or_default();
            fill_ids.sort();
            report.reservation_breaches.push(ReservationBreachEvidence {
                order_id: order.id,
                spend_asset: order.reserved_spend_asset.clone(),
                receipt_asset: order.reserved_receipt_asset.clone(),
                reserved_amount: order.reserved_amount,
                owned_quantity: order.reserved_owned_quantity,
                reference_price: order.reserved_reference_price,
                market_buy_cap: order.reserved_market_buy_cap,
                commission_rate: order.reserved_commission_rate,
                commission_observed_at: order.reserved_commission_at,
                discount_asset: order.reserved_discount_asset.clone(),
                discount_amount: order.reserved_discount_amount,
                discount_price: order.reserved_discount_price,
                discount_observed_at: order.reserved_discount_at,
                parent_allocation_id: order.parent_allocation_id,
                fill_ids,
            });
        }
        let filled = fill_quantity_by_order
            .get(&order.id)
            .copied()
            .unwrap_or(Decimal::ZERO);
        if filled != order.filled_quantity {
            exception(
                &mut report.exceptions,
                "order_fill_quantity_mismatch",
                Some(order.id),
                None,
            );
        }
        let status_quantity_valid = match order.status.as_str() {
            "New" => filled == Decimal::ZERO,
            "PartiallyFilled" => filled > Decimal::ZERO && filled < order.quantity,
            "Filled" => filled == order.quantity,
            "Cancelled" | "Rejected" => filled <= order.quantity,
            _ => false,
        };
        if !status_quantity_valid {
            exception(
                &mut report.exceptions,
                "order_status_fill_quantity_mismatch",
                Some(order.id),
                None,
            );
        }
    }

    report.exceptions.sort_by(|left, right| {
        left.order_id
            .cmp(&right.order_id)
            .then_with(|| left.fill_id.cmp(&right.fill_id))
            .then_with(|| left.code.cmp(&right.code))
    });
    report.reconciled = report.exceptions.is_empty();
    report.journal_sha256 = format!("{:x}", hash.finalize());
    Ok(report)
}

impl OrderStore {
    /// Reconcile every durable order and fill in the connected PostgreSQL
    /// schema using one repeatable-read snapshot. The schema currently has no
    /// account key on these tables, so the result is never account-scoped.
    /// Oversized journals refuse rather than returning a misleading prefix.
    pub async fn post_trade_execution_report(&self) -> Result<PostTradeExecutionReport, OmsError> {
        let mut tx = self.pool.begin().await?;
        sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
            .execute(&mut *tx)
            .await?;
        let database: String = sqlx::query_scalar("SELECT current_database()")
            .fetch_one(&mut *tx)
            .await?;
        let schema: String = sqlx::query_scalar("SELECT current_schema()")
            .fetch_one(&mut *tx)
            .await?;
        let order_count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM orders")
            .fetch_one(&mut *tx)
            .await?;
        let fill_count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM fills")
            .fetch_one(&mut *tx)
            .await?;
        if order_count > MAX_EXECUTION_REPORT_ORDERS || fill_count > MAX_EXECUTION_REPORT_FILLS {
            return Err(invalid("OMS execution journal exceeds report row bounds"));
        }
        let text_bytes: i64 = sqlx::query_scalar(
            "SELECT
                COALESCE((SELECT SUM(octet_length(symbol)+octet_length(venue)+octet_length(asset_class)+octet_length(side)+octet_length(order_type)+COALESCE(octet_length(exchange_order_id),0)+octet_length(status)+octet_length(submission_state)+COALESCE(octet_length(margin_mode),0)+COALESCE(octet_length(reserved_spend_asset),0)+COALESCE(octet_length(reserved_receipt_asset),0)+COALESCE(octet_length(reserved_discount_asset),0)) FROM orders),0)
              + COALESCE((SELECT SUM(octet_length(symbol)+octet_length(venue)+octet_length(side)+octet_length(exchange_trade_id)+COALESCE(octet_length(fee_currency),0)) FROM fills),0)",
        )
        .fetch_one(&mut *tx)
        .await?;
        check_report_bounds(order_count, fill_count, text_bytes)?;
        let orders: Vec<OrderJournalRow> = sqlx::query_as(
            "SELECT id, exchange_order_id, symbol, venue, asset_class, side, order_type,
                    quantity, price, leverage, margin_mode, filled_quantity, status,
                    created_at, updated_at, submission_state, reservation_breached,
                    reserved_spend_asset, reserved_receipt_asset, reserved_amount,
                    reserved_owned_quantity, reserved_reference_price, reserved_market_buy_cap,
                    reserved_commission_rate, reserved_commission_at,
                    reserved_discount_asset, reserved_discount_amount, reserved_discount_price,
                    reserved_discount_at, parent_allocation_id, ems_parent_id, ems_dispatch_id
             FROM orders ORDER BY id",
        )
        .fetch_all(&mut *tx)
        .await?;
        let fills: Vec<FillJournalRow> = sqlx::query_as(
            "SELECT id, order_id, exchange_trade_id, symbol, venue, side, price,
                    quantity, fee, fee_currency, filled_at
             FROM fills ORDER BY order_id, venue, symbol, exchange_trade_id, id",
        )
        .fetch_all(&mut *tx)
        .await?;
        let report = build_report(database, schema, &orders, &fills)?;
        tx.commit().await?;
        Ok(report)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeSet;

    fn order(id: Uuid) -> OrderJournalRow {
        let now = Utc::now();
        OrderJournalRow {
            id,
            exchange_order_id: Some(format!("exchange-{id}")),
            symbol: "BTCUSDT".into(),
            venue: "Binance".into(),
            asset_class: "Spot".into(),
            side: "Buy".into(),
            order_type: "Limit".into(),
            quantity: Decimal::from(2),
            price: Some(Decimal::from(100)),
            leverage: None,
            margin_mode: None,
            filled_quantity: Decimal::from(2),
            status: "Filled".into(),
            created_at: now - chrono::Duration::seconds(2),
            updated_at: now,
            submission_state: "Accepted".into(),
            reservation_breached: false,
            reserved_spend_asset: None,
            reserved_receipt_asset: None,
            reserved_amount: None,
            reserved_owned_quantity: None,
            reserved_reference_price: None,
            reserved_market_buy_cap: None,
            reserved_commission_rate: None,
            reserved_commission_at: None,
            reserved_discount_asset: None,
            reserved_discount_amount: None,
            reserved_discount_price: None,
            reserved_discount_at: None,
            parent_allocation_id: None,
            ems_parent_id: None,
            ems_dispatch_id: None,
        }
    }

    fn fill(order: Uuid, id: Uuid, trade: &str, quantity: Decimal) -> FillJournalRow {
        FillJournalRow {
            id,
            order_id: order,
            exchange_trade_id: trade.into(),
            symbol: "BTCUSDT".into(),
            venue: "Binance".into(),
            side: "Buy".into(),
            price: Decimal::from(100),
            quantity,
            fee: Decimal::new(1, 1),
            fee_currency: Some("USDT".into()),
            filled_at: Utc::now(),
        }
    }

    #[test]
    fn report_reconciles_native_fees_and_is_deterministic() {
        let order_id = Uuid::new_v4();
        let orders = vec![order(order_id)];
        let fills = vec![
            fill(order_id, Uuid::new_v4(), "trade-1", Decimal::ONE),
            fill(order_id, Uuid::new_v4(), "trade-2", Decimal::ONE),
        ];
        let first = build_report("oms".into(), "public".into(), &orders, &fills).unwrap();
        let second = build_report("oms".into(), "public".into(), &orders, &fills).unwrap();
        assert!(first.reconciled);
        assert_eq!(first, second);
        assert_eq!(first.order_count, 1);
        assert_eq!(first.fill_count, 2);
        assert_eq!(first.working_orders, 0);
        assert_eq!(
            first.filled_quantity_by_symbol_side.values().next(),
            Some(&Decimal::from(2))
        );
        assert_eq!(first.fees_by_asset["USDT"], Decimal::new(2, 1));
        assert_eq!(first.journal_sha256.len(), 64);
    }

    #[test]
    fn report_surfaces_order_fill_submission_and_reservation_exceptions() {
        let order_id = Uuid::new_v4();
        let mut order = order(order_id);
        order.filled_quantity = Decimal::ONE;
        order.reservation_breached = true;
        order.reserved_spend_asset = Some("USDT".into());
        order.reserved_receipt_asset = Some("BTC".into());
        order.reserved_amount = Some(Decimal::ONE);
        order.reserved_owned_quantity = Some(Decimal::ZERO);
        order.reserved_reference_price = Some(Decimal::from(100));
        order.reserved_market_buy_cap = Some(Decimal::from(90));
        order.reserved_discount_asset = Some("BNB".into());
        order.reserved_discount_amount = Some(Decimal::new(1, 1));
        order.submission_state = "Uncertain".into();
        order.exchange_order_id = None;
        order.status = "PartiallyFilled".into();
        let mut fill = fill(order_id, Uuid::new_v4(), "trade-1", Decimal::from(2));
        let fill_id = fill.id;
        fill.symbol = "ETHUSDT".into();
        fill.venue = "UnknownVenue".into();
        fill.side = "UnknownSide".into();
        fill.fee_currency = None;
        let report = build_report("oms".into(), "public".into(), &[order], &[fill]).unwrap();
        assert!(!report.reconciled);
        assert_eq!(report.reservation_breach_orders, 1);
        assert_eq!(report.reservation_breaches.len(), 1);
        assert_eq!(report.reservation_breaches[0].order_id, order_id);
        assert_eq!(
            report.reservation_breaches[0].spend_asset.as_deref(),
            Some("USDT")
        );
        assert_eq!(
            report.reservation_breaches[0].reserved_amount,
            Some(Decimal::ONE)
        );
        assert_eq!(report.reservation_breaches[0].fill_ids, vec![fill_id]);
        assert_eq!(report.unresolved_submissions, 1);
        assert_eq!(report.unpriced_fee_count, 1);
        let codes: BTreeSet<_> = report.exceptions.iter().map(|e| e.code.as_str()).collect();
        assert!(codes.contains("persisted_reservation_breach"));
        assert!(codes.contains("submission_outcome_unresolved"));
        assert!(codes.contains("fill_order_identity_mismatch"));
        assert!(codes.contains("order_fill_quantity_mismatch"));
        assert!(codes.contains("order_status_fill_quantity_mismatch"));
        assert!(codes.contains("positive_fee_without_asset"));
        assert!(codes.contains("unknown_fill_venue"));
        assert!(codes.contains("unknown_fill_side"));
    }

    #[test]
    fn report_detects_duplicate_exchange_trades_and_orphan_fills() {
        let first_id = Uuid::new_v4();
        let second_id = Uuid::new_v4();
        let orders = vec![order(first_id), order(second_id)];
        let fills = vec![
            fill(first_id, Uuid::new_v4(), "same-trade", Decimal::from(2)),
            fill(second_id, Uuid::new_v4(), "same-trade", Decimal::from(2)),
            fill(Uuid::new_v4(), Uuid::new_v4(), "orphan", Decimal::ONE),
        ];
        let report = build_report("oms".into(), "public".into(), &orders, &fills).unwrap();
        let codes: BTreeSet<_> = report.exceptions.iter().map(|e| e.code.as_str()).collect();
        assert!(codes.contains("duplicate_exchange_trade_identity"));
        assert!(codes.contains("orphan_fill_without_order"));
    }

    #[test]
    fn report_refuses_native_fee_and_quantity_overflow() {
        let first_id = Uuid::new_v4();
        let second_id = Uuid::new_v4();
        let mut first_order = order(first_id);
        let mut second_order = order(second_id);
        first_order.quantity = Decimal::MAX;
        first_order.filled_quantity = Decimal::MAX;
        second_order.quantity = Decimal::MAX;
        second_order.filled_quantity = Decimal::MAX;
        let mut first_fill = fill(first_id, Uuid::new_v4(), "max-a", Decimal::MAX);
        let mut second_fill = fill(second_id, Uuid::new_v4(), "max-b", Decimal::MAX);
        first_fill.fee = Decimal::MAX;
        second_fill.fee = Decimal::MAX;
        assert!(
            build_report(
                "oms".into(),
                "public".into(),
                &[first_order.clone(), second_order.clone()],
                &[first_fill.clone(), second_fill.clone()],
            )
            .is_err()
        );

        first_fill.fee = Decimal::ZERO;
        second_fill.fee = Decimal::ZERO;
        assert!(
            build_report(
                "oms".into(),
                "public".into(),
                &[first_order, second_order],
                &[first_fill, second_fill],
            )
            .is_err()
        );
    }

    #[test]
    fn report_bounds_accept_exact_limits_and_refuse_truncation() {
        assert!(
            check_report_bounds(
                MAX_EXECUTION_REPORT_ORDERS,
                MAX_EXECUTION_REPORT_FILLS,
                MAX_EXECUTION_REPORT_TEXT_BYTES,
            )
            .is_ok()
        );
        assert!(check_report_bounds(MAX_EXECUTION_REPORT_ORDERS + 1, 0, 0).is_err());
        assert!(check_report_bounds(0, MAX_EXECUTION_REPORT_FILLS + 1, 0).is_err());
        assert!(check_report_bounds(0, 0, MAX_EXECUTION_REPORT_TEXT_BYTES + 1).is_err());
        assert!(check_report_bounds(-1, 0, 0).is_err());
    }

    #[test]
    fn report_does_not_claim_account_scope_or_infer_quote_currency() {
        let report = build_report("oms".into(), "public".into(), &[], &[]).unwrap();
        assert_eq!(report.scope, "all_orders_and_fills_in_connected_schema");
        assert!(report.filled_quantity_by_symbol_side.is_empty());
        assert!(report.fees_by_asset.is_empty());
        assert!(report.reconciled);
    }
}
