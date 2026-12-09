//! Read-only reconciliation of the authoritative OMS order and fill tables.
//!
//! The current OMS schema has no account foreign key on orders or fills. This
//! report is therefore explicitly schema-wide; it must never be presented as
//! an account-specific report. Account-scoped native-balance and exposure
//! reporting remains the separate `AccountCapitalStore` contract.

use std::collections::BTreeMap;

use apexes_risk::RiskViolation;
use apexes_strategy::OrderIntent;
use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use sqlx::{Connection, FromRow, PgConnection, Postgres, Transaction, types::Json};
use uuid::Uuid;

use crate::{
    OmsError,
    store::{ConnectedDatabaseIdentity, OrderStore},
};

#[path = "execution_window.rs"]
mod window;
use window::build_window_report;
#[path = "execution_exact_amount.rs"]
mod exact_amount;
use exact_amount::{ExactReportAmount, finish_amounts};
pub use window::{
    ExecutionWindow, PostTradeExecutionWindowReport, WindowExecutionAmounts,
    WindowExecutionQuantity, WindowInstrumentSide,
};

fn is_false(value: &bool) -> bool {
    !*value
}

/// Hard bounds for a complete schema-wide OMS journal snapshot.
pub const MAX_EXECUTION_REPORT_ORDERS: i64 = 10_000;
pub const MAX_EXECUTION_REPORT_FILLS: i64 = 50_000;
pub const MAX_EXECUTION_REPORT_TEXT_BYTES: i64 = 64 * 1024 * 1024;
pub const MAX_EXECUTION_REPORT_RISK_REFUSALS: i64 = 20_000;
pub const MAX_RISK_REFUSAL_VIOLATIONS: usize = 32;
pub const MAX_RISK_REFUSAL_DETAIL_BYTES: usize = 2_048;

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct ExecutionQuantityKey {
    pub symbol: String,
    pub side: String,
}

// JSON object keys cannot encode a composite symbol/side key. Keep the
// native map, but serialize an ordered entry array with unambiguous fields.
mod quantity_entries {
    use super::{BTreeMap, Decimal, ExecutionQuantityKey};
    use serde::{Deserialize, Deserializer, Serialize, Serializer, de::Error};

    #[derive(Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Entry {
        symbol: String,
        side: String,
        quantity: Decimal,
    }

    pub fn serialize<S: Serializer>(
        quantities: &BTreeMap<ExecutionQuantityKey, Decimal>,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        quantities
            .iter()
            .map(|(key, quantity)| Entry {
                symbol: key.symbol.clone(),
                side: key.side.clone(),
                quantity: *quantity,
            })
            .collect::<Vec<_>>()
            .serialize(serializer)
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<BTreeMap<ExecutionQuantityKey, Decimal>, D::Error> {
        let mut quantities = BTreeMap::new();
        for entry in Vec::<Entry>::deserialize(deserializer)? {
            let key = ExecutionQuantityKey {
                symbol: entry.symbol,
                side: entry.side,
            };
            if quantities.insert(key, entry.quantity).is_some() {
                return Err(D::Error::custom("duplicate execution quantity identity"));
            }
        }
        Ok(quantities)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExecutionJournalException {
    pub code: String,
    pub order_id: Option<Uuid>,
    pub fill_id: Option<Uuid>,
}

/// Stable local classification plus the exact human-readable risk violation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PreTradeRiskViolationEvidence {
    pub code: String,
    pub detail: String,
}

/// Immutable snapshot of an intent refused by the configured pre-trade risk
/// checker or a classified managed Spot admission gate. Not an order and
/// never implies exchange submission.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PreTradeRiskRefusalEvidence {
    pub id: Uuid,
    pub occurred_at: DateTime<Utc>,
    pub symbol: String,
    pub venue: String,
    pub asset_class: String,
    pub side: String,
    pub order_type: String,
    pub quantity: Decimal,
    pub price: Option<Decimal>,
    pub stop_price: Option<Decimal>,
    pub leverage: Option<Decimal>,
    pub margin_mode: Option<String>,
    #[serde(default, skip_serializing_if = "is_false")]
    pub reduce_only: bool,
    pub violations: Vec<PreTradeRiskViolationEvidence>,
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
/// no quote currency, account, FX rate or unrecorded risk refusal is inferred.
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
    pub pre_trade_risk_refusal_count: u64,
    pub pre_trade_risk_refusals: Vec<PreTradeRiskRefusalEvidence>,
    pub unresolved_submissions: u64,
    pub unpriced_fee_count: u64,
    pub order_status_counts: BTreeMap<String, u64>,
    pub submission_state_counts: BTreeMap<String, u64>,
    #[serde(with = "quantity_entries")]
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
    #[serde(skip_serializing_if = "is_false")]
    reduce_only: bool,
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
    #[serde(skip_serializing_if = "Option::is_none")]
    submission_refusal_kind: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    submission_refusal_sha256: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    submission_refusal_reason: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    submission_refused_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone, FromRow, Serialize)]
struct RiskRefusalJournalRow {
    id: Uuid,
    occurred_at: DateTime<Utc>,
    symbol: String,
    venue: String,
    asset_class: String,
    side: String,
    order_type: String,
    quantity: Decimal,
    price: Option<Decimal>,
    stop_price: Option<Decimal>,
    leverage: Option<Decimal>,
    margin_mode: Option<String>,
    #[serde(skip_serializing_if = "is_false")]
    reduce_only: bool,
    violations: Json<Vec<PreTradeRiskViolationEvidence>>,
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
    risk_refusals: &[RiskRefusalJournalRow],
) -> Result<PostTradeExecutionReport, OmsError> {
    let mut order_by_id = BTreeMap::new();
    let mut report = PostTradeExecutionReport {
        schema_version: 3,
        scope: "all_oms_execution_and_refusal_evidence_in_connected_schema".into(),
        database: database.clone(),
        schema: schema.clone(),
        order_count: orders.len() as u64,
        fill_count: fills.len() as u64,
        working_orders: 0,
        reservation_breach_orders: 0,
        reservation_breaches: Vec::new(),
        pre_trade_risk_refusal_count: risk_refusals.len() as u64,
        pre_trade_risk_refusals: Vec::with_capacity(risk_refusals.len()),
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
    hash.update(b"apexes-post-trade-execution-report-v2\0");
    hash_row(&mut hash, &database)?;
    hash_row(&mut hash, &schema)?;
    for refusal in risk_refusals {
        if refusal.symbol.trim().is_empty()
            || refusal.quantity <= Decimal::ZERO
            || refusal.violations.0.is_empty()
            || refusal.violations.0.len() > MAX_RISK_REFUSAL_VIOLATIONS
            || refusal.violations.0.iter().any(|item| {
                !is_known_risk_violation_code(&item.code)
                    || crate::managed_refusal::ManagedRefusal::from_code(&item.code)
                        .is_some_and(|code| item.detail != code.detail())
                    || item.detail.is_empty()
                    || item.detail.len() > MAX_RISK_REFUSAL_DETAIL_BYTES
            })
        {
            return Err(invalid("invalid persisted pre-trade risk refusal evidence"));
        }
        hash_row(&mut hash, refusal)?;
        report
            .pre_trade_risk_refusals
            .push(PreTradeRiskRefusalEvidence {
                id: refusal.id,
                occurred_at: refusal.occurred_at,
                symbol: refusal.symbol.clone(),
                venue: refusal.venue.clone(),
                asset_class: refusal.asset_class.clone(),
                side: refusal.side.clone(),
                order_type: refusal.order_type.clone(),
                quantity: refusal.quantity,
                price: refusal.price,
                stop_price: refusal.stop_price,
                leverage: refusal.leverage,
                margin_mode: refusal.margin_mode.clone(),
                reduce_only: refusal.reduce_only,
                violations: refusal.violations.0.clone(),
            });
    }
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
        if !valid_submission_refusal(order) {
            exception(
                &mut report.exceptions,
                "invalid_submission_refusal_evidence",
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

    let mut fill_quantity_by_order = BTreeMap::<Uuid, ExactReportAmount>::new();
    let mut quantities = BTreeMap::<ExecutionQuantityKey, ExactReportAmount>::new();
    let mut fees = BTreeMap::<String, ExactReportAmount>::new();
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
                    fees.entry(asset.to_owned()).or_default().add(fill.fee)?;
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
        quantities.entry(key).or_default().add(fill.quantity)?;
        fill_quantity_by_order
            .entry(order.id)
            .or_default()
            .add(fill.quantity)?;
        fill_ids_by_order.entry(order.id).or_default().push(fill.id);
        let trade_key = (
            fill.venue.clone(),
            fill.symbol.clone(),
            fill.exchange_trade_id.clone(),
        );
        if exchange_trade_ids.insert(trade_key, order.id).is_some() {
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
            .remove(&order.id)
            .map(ExactReportAmount::finish)
            .transpose()?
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

    report.filled_quantity_by_symbol_side = finish_amounts(quantities)?;
    report.fees_by_asset = finish_amounts(fees)?;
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

fn is_known_risk_violation_code(code: &str) -> bool {
    crate::managed_refusal::ManagedRefusal::from_code(code).is_some()
        || matches!(
            code,
            "order_quantity_exceeded"
                | "order_notional_exceeded"
                | "position_limit_exceeded"
                | "equity_floor_breached"
                | "daily_trade_count_exceeded"
                | "daily_volume_exceeded"
                | "symbol_blacklisted"
                | "symbol_not_whitelisted"
                | "venue_blacklisted"
                | "venue_not_whitelisted"
                | "self_trade_risk"
                | "circuit_breaker_open"
                | "margin_ratio_breached"
                | "market_condition_breached"
                | "account_wide_market_condition_breached"
        )
}

fn risk_violation_code(violation: &RiskViolation) -> &'static str {
    match violation {
        RiskViolation::OrderQuantityExceeded { .. } => "order_quantity_exceeded",
        RiskViolation::OrderNotionalExceeded { .. } => "order_notional_exceeded",
        RiskViolation::PositionLimitExceeded { .. } => "position_limit_exceeded",
        RiskViolation::EquityFloorBreached { .. } => "equity_floor_breached",
        RiskViolation::DailyTradeCountExceeded { .. } => "daily_trade_count_exceeded",
        RiskViolation::DailyVolumeExceeded { .. } => "daily_volume_exceeded",
        RiskViolation::SymbolBlacklisted { .. } => "symbol_blacklisted",
        RiskViolation::SymbolNotWhitelisted { .. } => "symbol_not_whitelisted",
        RiskViolation::VenueBlacklisted { .. } => "venue_blacklisted",
        RiskViolation::VenueNotWhitelisted { .. } => "venue_not_whitelisted",
        RiskViolation::SelfTradeRisk { .. } => "self_trade_risk",
        RiskViolation::CircuitBreakerOpen { .. } => "circuit_breaker_open",
        RiskViolation::MarginRatioBreached { .. } => "margin_ratio_breached",
        RiskViolation::MarketConditionBreached { .. } => "market_condition_breached",
        RiskViolation::AccountWideMarketConditionBreached { .. } => {
            "account_wide_market_condition_breached"
        }
    }
}

struct ExecutionSnapshot {
    database: String,
    schema: String,
    orders: Vec<OrderJournalRow>,
    fills: Vec<FillJournalRow>,
    risk_refusals: Vec<RiskRefusalJournalRow>,
}

impl ExecutionSnapshot {
    fn report(&self) -> Result<PostTradeExecutionReport, OmsError> {
        build_report(
            self.database.clone(),
            self.schema.clone(),
            &self.orders,
            &self.fills,
            &self.risk_refusals,
        )
    }
}

impl OrderStore {
    /// Persist the exact order intent and all local pre-trade risk violations
    /// before returning a refusal to the caller. Failure to retain this audit
    /// record is itself a submission refusal; no order is sent to the gateway.
    pub(crate) async fn record_pre_trade_risk_refusal(
        &self,
        intent: &OrderIntent,
        violations: &[RiskViolation],
        occurred_at: DateTime<Utc>,
    ) -> Result<(), OmsError> {
        if violations.is_empty() || violations.len() > MAX_RISK_REFUSAL_VIOLATIONS {
            return Err(invalid("invalid pre-trade risk refusal violation count"));
        }
        let evidence: Vec<PreTradeRiskViolationEvidence> = violations
            .iter()
            .map(|violation| PreTradeRiskViolationEvidence {
                code: risk_violation_code(violation).into(),
                detail: violation.to_string(),
            })
            .collect();
        self.record_refusal_evidence(intent, evidence, occurred_at)
            .await
    }

    pub(crate) async fn record_managed_refusal(
        &self,
        intent: &OrderIntent,
        code: crate::managed_refusal::ManagedRefusal,
        occurred_at: DateTime<Utc>,
    ) -> Result<(), OmsError> {
        // The journal requires positive quantity and nonempty symbol.
        // Malformed requests remain rejected without poisoning reports.
        if intent.symbol.trim().is_empty()
            || intent.symbol.len() > 256
            || intent.quantity <= Decimal::ZERO
        {
            return Ok(());
        }
        self.record_refusal_evidence(
            intent,
            vec![PreTradeRiskViolationEvidence {
                code: code.code().into(),
                detail: code.detail().into(),
            }],
            occurred_at,
        )
        .await
    }

    async fn record_refusal_evidence(
        &self,
        intent: &OrderIntent,
        evidence: Vec<PreTradeRiskViolationEvidence>,
        occurred_at: DateTime<Utc>,
    ) -> Result<(), OmsError> {
        if evidence.is_empty()
            || evidence.len() > MAX_RISK_REFUSAL_VIOLATIONS
            || evidence.iter().any(|item| {
                !is_known_risk_violation_code(&item.code)
                    || item.detail.is_empty()
                    || item.detail.len() > MAX_RISK_REFUSAL_DETAIL_BYTES
            })
        {
            return Err(invalid(
                "pre-trade risk refusal detail exceeds report bounds",
            ));
        }
        let encoded = serde_json::to_vec(&evidence)
            .map_err(|_| invalid("pre-trade risk refusal serialization failed"))?;
        if encoded.len() > 16_384 {
            return Err(invalid(
                "pre-trade risk refusal evidence exceeds storage bounds",
            ));
        }
        sqlx::query(
            "INSERT INTO oms_pre_trade_risk_refusals
                (id,occurred_at,symbol,venue,asset_class,side,order_type,quantity,price,stop_price,leverage,margin_mode,violations,reduce_only)
             VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14)",
        )
        .bind(Uuid::new_v4())
        .bind(occurred_at)
        .bind(&intent.symbol)
        .bind(format!("{:?}", intent.venue))
        .bind(format!("{:?}", intent.asset_class))
        .bind(format!("{:?}", intent.side))
        .bind(format!("{:?}", intent.order_type))
        .bind(intent.quantity)
        .bind(intent.price)
        .bind(intent.stop_price)
        .bind(intent.leverage)
        .bind(intent.margin_mode.map(|mode| format!("{:?}", mode)))
        .bind(Json(evidence))
        .bind(intent.reduce_only)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    /// Reconcile every durable order and fill in the connected PostgreSQL
    /// schema using one repeatable-read snapshot. The schema currently has no
    /// account key on these tables, so the result is never account-scoped.
    /// Oversized journals refuse rather than returning a misleading prefix.
    pub async fn post_trade_execution_report(&self) -> Result<PostTradeExecutionReport, OmsError> {
        self.read_execution_snapshot().await?.report()
    }

    /// Select recorded activity, never historical order status or account balances.
    pub async fn post_trade_execution_window(
        &self,
        window: ExecutionWindow,
    ) -> Result<PostTradeExecutionWindowReport, OmsError> {
        window.validate()?;
        let snapshot = self.read_execution_snapshot().await?;
        let full = snapshot.report()?;
        build_window_report(window, full, &snapshot.orders, &snapshot.fills)
    }

    async fn read_execution_snapshot(&self) -> Result<ExecutionSnapshot, OmsError> {
        let mut tx = self.pool.begin().await?;
        sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
            .execute(&mut *tx)
            .await?;
        let snapshot = read_snapshot(&mut tx).await?;
        tx.commit().await?;
        Ok(snapshot)
    }
}

/// Report-only entry point: no store initialization, migration or runtime lease.
/// Requires a distinct read-only database principal and a preselected identity.
pub async fn export_execution_report(
    connection: &mut PgConnection,
    expected: &ConnectedDatabaseIdentity,
    window: Option<ExecutionWindow>,
) -> Result<ExecutionReportExport, OmsError> {
    if let Some(window) = window {
        window.validate()?;
    }
    let snapshot = read_restricted_snapshot(connection, expected).await?;
    let full = snapshot.report()?;
    let report = match window {
        Some(window) => ExecutionReportBody::Window(build_window_report(
            window,
            full,
            &snapshot.orders,
            &snapshot.fills,
        )?),
        None => ExecutionReportBody::Complete(full),
    };
    Ok(ExecutionReportExport {
        schema_version: 1,
        database_identity_sha256: expected.sha256().to_owned(),
        report,
    })
}

async fn read_restricted_snapshot(
    connection: &mut PgConnection,
    expected: &ConnectedDatabaseIdentity,
) -> Result<ExecutionSnapshot, OmsError> {
    let mut tx = connection.begin().await?;
    sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
        .execute(&mut *tx)
        .await?;
    sqlx::query("SET LOCAL statement_timeout = '30s'")
        .execute(&mut *tx)
        .await?;
    sqlx::query("SET LOCAL lock_timeout = '5s'")
        .execute(&mut *tx)
        .await?;
    expected.verify_connection(&mut tx).await?;
    require_report_relations(&mut tx).await?;
    let snapshot = read_snapshot(&mut tx).await?;
    tx.commit().await?;
    Ok(snapshot)
}

fn valid_submission_refusal(order: &OrderJournalRow) -> bool {
    match (
        order.submission_refusal_kind.as_deref(),
        order.submission_refusal_sha256.as_deref(),
        order.submission_refusal_reason.as_deref(),
        order.submission_refused_at,
    ) {
        (None, None, None, None) => true,
        (Some(kind), digest, reason, Some(at)) => {
            order.status == "Rejected"
                && order.submission_state == "Rejected"
                && order.exchange_order_id.is_none()
                && order.filled_quantity == Decimal::ZERO
                && order.created_at <= at
                && at <= order.updated_at
                && match (kind, digest, reason) {
                    ("local_health_gate", None, None) => true,
                    ("gateway_definite_rejection", Some(hash), reason) => {
                        if ConnectedDatabaseIdentity::from_sha256(hash.to_owned()).is_err() {
                            return false;
                        }
                        match reason {
                            None => true,
                            Some(text) => {
                                let bytes = text.as_bytes();
                                if bytes.is_empty() || bytes.len() > 4096 {
                                    return false;
                                }
                                if bytes.len() < 4096 {
                                    let mut hasher = Sha256::new();
                                    hasher.update(b"apexes-gateway-submission-refusal-v1\0");
                                    hasher.update(bytes);
                                    format!("{:x}", hasher.finalize()) == hash
                                } else {
                                    true
                                }
                            }
                        }
                    }
                    _ => false,
                }
        }
        _ => false,
    }
}

/// Provenance for an order currently recorded as rejected. Legacy rows are
/// explicitly unknown; the reason hash commits to gateway-returned text,
/// not authenticated exchange bytes or an independently verified rejection.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SubmissionRefusalEvidence {
    pub order_id: Uuid,
    pub instrument: WindowInstrumentSide,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    pub refusal_kind: Option<String>,
    pub refused_at: Option<DateTime<Utc>>,
    pub gateway_reason_sha256: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gateway_reason: Option<String>,
}

/// Complete schema-wide projection, never a history of every attempted
/// submission or a statement that rejected orders reached the exchange.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SubmissionRefusalExport {
    pub schema_version: u32,
    pub scope: String,
    pub report: ExecutionReportExport,
    pub rejected_orders: Vec<SubmissionRefusalEvidence>,
}

pub async fn export_submission_refusals(
    connection: &mut PgConnection,
    expected: &ConnectedDatabaseIdentity,
    expected_journal_sha256: &str,
) -> Result<SubmissionRefusalExport, OmsError> {
    ConnectedDatabaseIdentity::from_sha256(expected_journal_sha256.to_owned())?;
    let snapshot = read_restricted_snapshot(connection, expected).await?;
    build_submission_refusal_export(&snapshot, expected, expected_journal_sha256)
}

fn build_submission_refusal_export(
    snapshot: &ExecutionSnapshot,
    expected: &ConnectedDatabaseIdentity,
    expected_journal_sha256: &str,
) -> Result<SubmissionRefusalExport, OmsError> {
    let full = snapshot.report()?;
    if full.journal_sha256 != expected_journal_sha256 {
        return Err(invalid("submission refusal journal differs from selection"));
    }
    if snapshot
        .orders
        .iter()
        .any(|order| !valid_submission_refusal(order))
    {
        return Err(invalid("invalid retained submission refusal evidence"));
    }
    let mut rejected_orders: Vec<_> = snapshot
        .orders
        .iter()
        .filter(|order| order.status == "Rejected")
        .map(|order| SubmissionRefusalEvidence {
            order_id: order.id,
            instrument: WindowInstrumentSide {
                venue: order.venue.clone(),
                asset_class: order.asset_class.clone(),
                symbol: order.symbol.clone(),
                side: order.side.clone(),
            },
            created_at: order.created_at,
            updated_at: order.updated_at,
            refusal_kind: order.submission_refusal_kind.clone(),
            refused_at: order.submission_refused_at,
            gateway_reason_sha256: order.submission_refusal_sha256.clone(),
            gateway_reason: order.submission_refusal_reason.clone(),
        })
        .collect();
    rejected_orders.sort_unstable_by_key(|row| row.order_id);
    if rejected_orders.len() as u64
        != full
            .order_status_counts
            .get("Rejected")
            .copied()
            .unwrap_or(0)
    {
        return Err(invalid("submission refusal projection count mismatch"));
    }
    Ok(SubmissionRefusalExport {
        schema_version: 1,
        scope: "recorded_oms_rejected_orders_in_connected_schema".into(),
        report: ExecutionReportExport {
            schema_version: 1,
            database_identity_sha256: expected.sha256().to_owned(),
            report: ExecutionReportBody::Complete(full),
        },
        rejected_orders,
    })
}

/// A retained fill and its joined order identity, not independently
/// authenticated venue evidence. Native fee asset is optional only for zero fee.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WindowTradeEvidence {
    pub fill_id: Uuid,
    pub order_id: Uuid,
    pub exchange_trade_id: String,
    pub exchange_order_id: String,
    pub instrument: WindowInstrumentSide,
    pub price: Decimal,
    pub quantity: Decimal,
    pub fee: Decimal,
    pub fee_currency: Option<String>,
    pub filled_at: DateTime<Utc>,
}

/// Versioned exact window report plus its selected individual fill evidence.
/// No account ID exists in the underlying journal schema.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WindowTradeEvidenceExport {
    pub schema_version: u32,
    pub scope: String,
    pub report: ExecutionReportExport,
    pub trades: Vec<WindowTradeEvidence>,
}

/// Read report and trade identities from the same restricted repeatable-read
/// snapshot. Requires an independently selected full-journal digest.
pub async fn export_window_trade_evidence(
    connection: &mut PgConnection,
    expected: &ConnectedDatabaseIdentity,
    window: ExecutionWindow,
    expected_journal_sha256: &str,
) -> Result<WindowTradeEvidenceExport, OmsError> {
    window.validate()?;
    // Reuse the existing strict digest admission.
    ConnectedDatabaseIdentity::from_sha256(expected_journal_sha256.to_owned())?;
    let snapshot = read_restricted_snapshot(connection, expected).await?;
    build_window_trade_evidence(&snapshot, expected, window, expected_journal_sha256)
}

fn build_window_trade_evidence(
    snapshot: &ExecutionSnapshot,
    expected: &ConnectedDatabaseIdentity,
    window: ExecutionWindow,
    expected_journal_sha256: &str,
) -> Result<WindowTradeEvidenceExport, OmsError> {
    let full = snapshot.report()?;
    if full.journal_sha256 != expected_journal_sha256 {
        return Err(invalid(
            "trade evidence journal digest differs from selection",
        ));
    }
    let report = build_window_report(window, full, &snapshot.orders, &snapshot.fills)?;
    // Structural/accounting defects anywhere in the underlying journal
    // suppress quantities; never emit a seemingly authoritative fill subset.
    if report.amounts.is_none() {
        return Err(invalid("trade evidence requires available window amounts"));
    }
    let orders: BTreeMap<_, _> = snapshot
        .orders
        .iter()
        .map(|order| (order.id, order))
        .collect();
    let mut trades = Vec::new();
    for fill in snapshot.fills.iter().filter(|fill| {
        window.start_inclusive <= fill.filled_at && fill.filled_at < window.end_exclusive
    }) {
        let order = orders
            .get(&fill.order_id)
            .ok_or_else(|| invalid("trade evidence order missing"))?;
        let exchange_order_id = order
            .exchange_order_id
            .as_ref()
            .filter(|id| !id.trim().is_empty())
            .ok_or_else(|| invalid("trade evidence requires exchange order identity"))?;
        if fill.exchange_trade_id.trim().is_empty()
            || fill.price <= Decimal::ZERO
            || fill.quantity <= Decimal::ZERO
            || fill.fee < Decimal::ZERO
            || (fill.fee > Decimal::ZERO
                && fill
                    .fee_currency
                    .as_ref()
                    .is_none_or(|asset| asset.trim().is_empty()))
        {
            return Err(invalid(
                "trade evidence has invalid native amounts or identity",
            ));
        }
        trades.push(WindowTradeEvidence {
            fill_id: fill.id,
            order_id: fill.order_id,
            exchange_trade_id: fill.exchange_trade_id.clone(),
            exchange_order_id: exchange_order_id.clone(),
            instrument: WindowInstrumentSide {
                venue: fill.venue.clone(),
                asset_class: order.asset_class.clone(),
                symbol: fill.symbol.clone(),
                side: fill.side.clone(),
            },
            price: fill.price,
            quantity: fill.quantity,
            fee: fill.fee,
            fee_currency: fill.fee_currency.clone(),
            filled_at: fill.filled_at,
        });
    }
    trades.sort_unstable_by_key(|trade| trade.fill_id);
    if !trades
        .iter()
        .map(|trade| trade.fill_id)
        .eq(report.fill_ids.iter().copied())
    {
        return Err(invalid(
            "trade evidence differs from selected fill identities",
        ));
    }
    let evidence = WindowTradeEvidenceExport {
        schema_version: 1,
        scope: "recorded_oms_trade_evidence_in_connected_schema_window".into(),
        report: ExecutionReportExport {
            schema_version: 1,
            database_identity_sha256: expected.sha256().to_owned(),
            report: ExecutionReportBody::Window(report),
        },
        trades,
    };
    evidence.validate()?;
    Ok(evidence)
}

impl WindowTradeEvidenceExport {
    /// Recompute the retained projection totals and identity sets. This
    /// verifies internal consistency, not source authenticity or replay of
    /// the full journal. Independently pin the export bytes before review.
    pub fn validate(&self) -> Result<(), OmsError> {
        if self.schema_version != 1
            || self.scope != "recorded_oms_trade_evidence_in_connected_schema_window"
            || self.report.schema_version != 1
            || self.trades.len() > MAX_EXECUTION_REPORT_FILLS as usize
        {
            return Err(invalid("unsupported trade evidence envelope"));
        }
        ConnectedDatabaseIdentity::from_sha256(self.report.database_identity_sha256.clone())?;
        let ExecutionReportBody::Window(report) = &self.report.report else {
            return Err(invalid("trade evidence requires a window report"));
        };
        report.window.validate()?;
        if report.schema_version != 1
            || report.scope != "recorded_oms_activity_in_connected_schema_window"
            || report.snapshot_reconciled != report.snapshot_exceptions.is_empty()
        {
            return Err(invalid("invalid retained window report scope or status"));
        }
        ConnectedDatabaseIdentity::from_sha256(report.snapshot_journal_sha256.clone())?;
        let amounts = report
            .amounts
            .as_ref()
            .ok_or_else(|| invalid("missing window amounts"))?;
        if self.trades.len() > report.snapshot_fill_count as usize
            || !self
                .trades
                .iter()
                .map(|row| row.fill_id)
                .eq(report.fill_ids.iter().copied())
            || self
                .trades
                .windows(2)
                .any(|pair| pair[0].fill_id >= pair[1].fill_id)
        {
            return Err(invalid("invalid retained fill identity sequence"));
        }
        let mut trade_ids = std::collections::BTreeSet::new();
        let mut order_ids = std::collections::BTreeSet::new();
        let mut totals = BTreeMap::<WindowInstrumentSide, (u64, ExactReportAmount)>::new();
        let mut fees = BTreeMap::<String, ExactReportAmount>::new();
        for row in &self.trades {
            let instrument = &row.instrument;
            if row.filled_at < report.window.start_inclusive
                || row.filled_at >= report.window.end_exclusive
                || row.exchange_order_id.trim().is_empty()
                || row.exchange_trade_id.trim().is_empty()
                || instrument.venue.trim().is_empty()
                || instrument.asset_class.trim().is_empty()
                || instrument.symbol.trim().is_empty()
                || !matches!(instrument.side.as_str(), "Buy" | "Sell")
                || row.price <= Decimal::ZERO
                || row.quantity <= Decimal::ZERO
                || row.fee < Decimal::ZERO
                || !trade_ids.insert((
                    &instrument.venue,
                    &instrument.symbol,
                    &row.exchange_trade_id,
                ))
            {
                return Err(invalid("invalid retained trade row"));
            }
            order_ids.insert(row.order_id);
            let (count, quantity) = totals.entry(instrument.clone()).or_default();
            *count += 1;
            quantity.add(row.quantity)?;
            if row.fee > Decimal::ZERO {
                let asset = row
                    .fee_currency
                    .as_ref()
                    .filter(|asset| !asset.trim().is_empty())
                    .ok_or_else(|| invalid("retained trade fee asset missing"))?;
                fees.entry(asset.clone()).or_default().add(row.fee)?;
            }
        }
        let quantities = exact_amount::finish_quantities(totals)?;
        let fees = finish_amounts(fees)?;
        if quantities != amounts.quantities
            || fees != amounts.fees_by_asset
            || !order_ids
                .into_iter()
                .eq(report.filled_order_ids.iter().copied())
        {
            return Err(invalid(
                "trade evidence does not reconcile to retained window projection",
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", content = "value", rename_all = "snake_case")]
pub enum ExecutionReportBody {
    Complete(PostTradeExecutionReport),
    Window(PostTradeExecutionWindowReport),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExecutionReportExport {
    pub schema_version: u32,
    pub database_identity_sha256: String,
    pub report: ExecutionReportBody,
}

impl ExecutionReportExport {
    pub fn journal_sha256(&self) -> &str {
        match &self.report {
            ExecutionReportBody::Complete(report) => &report.journal_sha256,
            ExecutionReportBody::Window(report) => &report.snapshot_journal_sha256,
        }
    }
    pub fn reconciled(&self) -> bool {
        match &self.report {
            ExecutionReportBody::Complete(report) => report.reconciled,
            ExecutionReportBody::Window(report) => report.snapshot_reconciled,
        }
    }
}

async fn require_report_relations(tx: &mut Transaction<'_, Postgres>) -> Result<(), OmsError> {
    // Check effective grants (including inherited/PUBLIC and column grants),
    // not role names. Verify exact physical table resolution before using the
    // existing unqualified journal queries. This is not global DB attestation.
    let principal_ok: bool = sqlx::query_scalar(
        "SELECT current_user = session_user AND NOT (rolsuper OR rolcreaterole OR rolcreatedb OR rolreplication OR rolbypassrls)
         FROM pg_catalog.pg_roles WHERE rolname = current_user"
    ).fetch_one(&mut **tx).await?;
    if !principal_ok {
        return Err(invalid("report requires restricted login principal"));
    }
    for table in ["orders", "fills", "oms_pre_trade_risk_refusals"] {
        let admitted: bool = sqlx::query_scalar(
            "SELECT EXISTS (
               SELECT 1 FROM pg_catalog.pg_class c
               JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
               WHERE c.oid = pg_catalog.to_regclass($1)
                 AND n.nspname = pg_catalog.current_schema()
                 AND c.relkind = 'r' AND NOT c.relrowsecurity
                 AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_inherits i WHERE i.inhparent = c.oid OR i.inhrelid = c.oid)
                 AND pg_catalog.has_table_privilege(c.oid, 'SELECT')
                 AND NOT pg_catalog.has_table_privilege(c.oid, 'INSERT,UPDATE,DELETE,TRUNCATE,REFERENCES,TRIGGER')
                 AND NOT pg_catalog.has_any_column_privilege(c.oid, 'INSERT,UPDATE,REFERENCES')
                 AND NOT pg_catalog.pg_has_role(c.relowner, 'MEMBER')
                 AND NOT pg_catalog.has_schema_privilege(n.oid, 'CREATE')
             )"
        ).bind(table).fetch_one(&mut **tx).await?;
        if !admitted {
            return Err(invalid("report relation or read-only grants refused"));
        }
    }
    Ok(())
}

async fn read_snapshot(tx: &mut Transaction<'_, Postgres>) -> Result<ExecutionSnapshot, OmsError> {
    let database: String = sqlx::query_scalar("SELECT current_database()")
        .fetch_one(&mut **tx)
        .await?;
    let schema: String = sqlx::query_scalar("SELECT current_schema()")
        .fetch_one(&mut **tx)
        .await?;
    let order_count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM orders")
        .fetch_one(&mut **tx)
        .await?;
    let fill_count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM fills")
        .fetch_one(&mut **tx)
        .await?;
    let risk_refusal_count: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM oms_pre_trade_risk_refusals")
            .fetch_one(&mut **tx)
            .await?;
    if order_count > MAX_EXECUTION_REPORT_ORDERS
        || fill_count > MAX_EXECUTION_REPORT_FILLS
        || risk_refusal_count > MAX_EXECUTION_REPORT_RISK_REFUSALS
    {
        return Err(invalid("OMS execution journal exceeds report row bounds"));
    }
    let text_bytes: i64 = sqlx::query_scalar(
            "SELECT
                COALESCE((SELECT SUM(octet_length(symbol)+octet_length(venue)+octet_length(asset_class)+octet_length(side)+octet_length(order_type)+COALESCE(octet_length(exchange_order_id),0)+octet_length(status)+octet_length(submission_state)+COALESCE(octet_length(margin_mode),0)+COALESCE(octet_length(reserved_spend_asset),0)+COALESCE(octet_length(reserved_receipt_asset),0)+COALESCE(octet_length(reserved_discount_asset),0)+COALESCE(octet_length(submission_refusal_kind),0)+COALESCE(octet_length(submission_refusal_sha256),0)+COALESCE(octet_length(submission_refusal_reason),0)) FROM orders),0)
              + COALESCE((SELECT SUM(octet_length(symbol)+octet_length(venue)+octet_length(side)+octet_length(exchange_trade_id)+COALESCE(octet_length(fee_currency),0)) FROM fills),0)
              + COALESCE((SELECT SUM(octet_length(symbol)+octet_length(venue)+octet_length(asset_class)+octet_length(side)+octet_length(order_type)+COALESCE(octet_length(margin_mode),0)+octet_length(violations::text)) FROM oms_pre_trade_risk_refusals),0)",
        )
        .fetch_one(&mut **tx)
        .await?;
    check_report_bounds(order_count, fill_count, text_bytes)?;
    let orders: Vec<OrderJournalRow> = sqlx::query_as(
        "SELECT id, exchange_order_id, symbol, venue, asset_class, side, order_type,
                    quantity, price, leverage, margin_mode, reduce_only, filled_quantity, status,
                    created_at, updated_at, submission_state, reservation_breached,
                    reserved_spend_asset, reserved_receipt_asset, reserved_amount,
                    reserved_owned_quantity, reserved_reference_price, reserved_market_buy_cap,
                    reserved_commission_rate, reserved_commission_at,
                    reserved_discount_asset, reserved_discount_amount, reserved_discount_price,
                    reserved_discount_at, parent_allocation_id, ems_parent_id, ems_dispatch_id,
                    submission_refusal_kind, submission_refusal_sha256, submission_refusal_reason,
                    submission_refused_at
             FROM orders ORDER BY id",
    )
    .fetch_all(&mut **tx)
    .await?;
    let fills: Vec<FillJournalRow> = sqlx::query_as(
        "SELECT id, order_id, exchange_trade_id, symbol, venue, side, price,
                    quantity, fee, fee_currency, filled_at
             FROM fills ORDER BY order_id, venue, symbol, exchange_trade_id, id",
    )
    .fetch_all(&mut **tx)
    .await?;
    let risk_refusals: Vec<RiskRefusalJournalRow> = sqlx::query_as(
        "SELECT id, occurred_at, symbol, venue, asset_class, side, order_type,
                    quantity, price, stop_price, leverage, margin_mode, violations, reduce_only
             FROM oms_pre_trade_risk_refusals ORDER BY occurred_at,id",
    )
    .fetch_all(&mut **tx)
    .await?;
    if orders.len() as i64 != order_count
        || fills.len() as i64 != fill_count
        || risk_refusals.len() as i64 != risk_refusal_count
    {
        return Err(invalid("OMS snapshot row counts changed"));
    }
    Ok(ExecutionSnapshot {
        database,
        schema,
        orders,
        fills,
        risk_refusals,
    })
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
            reduce_only: false,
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
            submission_refusal_kind: None,
            submission_refusal_sha256: None,
            submission_refusal_reason: None,
            submission_refused_at: None,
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

    fn window_at() -> DateTime<Utc> {
        DateTime::from_timestamp(1_800_000_000, 0).unwrap()
    }

    pub(super) fn selected_window() -> ExecutionWindow {
        ExecutionWindow::new(window_at(), window_at() + chrono::Duration::seconds(10)).unwrap()
    }

    pub(super) fn window_order(at: DateTime<Utc>, qty: i64) -> OrderJournalRow {
        let mut row = order(Uuid::new_v4());
        row.created_at = at;
        row.updated_at = window_at() + chrono::Duration::seconds(30);
        row.quantity = Decimal::from(qty);
        row.filled_quantity = row.quantity;
        row
    }

    pub(super) fn window_fill(
        order: &OrderJournalRow,
        trade: &str,
        at: DateTime<Utc>,
    ) -> FillJournalRow {
        let mut row = fill(order.id, Uuid::new_v4(), trade, Decimal::ONE);
        row.symbol = order.symbol.clone();
        row.venue = order.venue.clone();
        row.side = order.side.clone();
        row.filled_at = at;
        row
    }

    pub(super) fn trade_evidence_fixture() -> (
        ExecutionSnapshot,
        ConnectedDatabaseIdentity,
        ExecutionWindow,
    ) {
        let window = selected_window();
        let order = window_order(window.start_inclusive - chrono::Duration::seconds(1), 3);
        let mut fills = vec![
            window_fill(&order, "1", window.start_inclusive),
            window_fill(
                &order,
                "2",
                window.start_inclusive + chrono::Duration::seconds(1),
            ),
            window_fill(&order, "3", window.end_exclusive),
        ];
        fills.sort_by(|a, b| a.exchange_trade_id.cmp(&b.exchange_trade_id));
        let snapshot = ExecutionSnapshot {
            database: "oms".into(),
            schema: "public".into(),
            orders: vec![order],
            fills,
            risk_refusals: vec![],
        };
        let identity = ConnectedDatabaseIdentity::from_sha256("a".repeat(64)).unwrap();
        (snapshot, identity, window)
    }

    #[test]
    fn submission_refusal_projection_keeps_legacy_unknown_and_binds_provenance() {
        let (mut snapshot, identity, _) = trade_evidence_fixture();
        snapshot.fills.clear();
        snapshot.orders.clear();
        for id in [Uuid::from_u128(3), Uuid::from_u128(1), Uuid::from_u128(2)] {
            let mut row = order(id);
            row.status = "Rejected".into();
            row.submission_state = "Rejected".into();
            row.exchange_order_id = None;
            row.filled_quantity = Decimal::ZERO;
            snapshot.orders.push(row);
        }
        snapshot.orders.sort_by_key(|row| row.id);
        let original = snapshot.report().unwrap();
        assert!(original.reconciled);
        let legacy =
            build_submission_refusal_export(&snapshot, &identity, &original.journal_sha256)
                .unwrap();
        assert_eq!(legacy.rejected_orders.len(), 3);
        assert!(
            legacy
                .rejected_orders
                .iter()
                .all(|row| row.refusal_kind.is_none()
                    && row.refused_at.is_none()
                    && row.gateway_reason_sha256.is_none())
        );
        snapshot.orders[1].submission_refusal_kind = Some("local_health_gate".into());
        snapshot.orders[1].submission_refused_at = Some(snapshot.orders[1].updated_at);
        let raw_reason = "Binance API error (-2010): Insufficient balance.";
        let mut reason_hasher = Sha256::new();
        reason_hasher.update(b"apexes-gateway-submission-refusal-v1\0");
        reason_hasher.update(raw_reason.as_bytes());
        let expected_reason_hash = format!("{:x}", reason_hasher.finalize());
        snapshot.orders[2].submission_refusal_kind = Some("gateway_definite_rejection".into());
        snapshot.orders[2].submission_refused_at = Some(snapshot.orders[2].updated_at);
        snapshot.orders[2].submission_refusal_sha256 = Some(expected_reason_hash.clone());
        snapshot.orders[2].submission_refusal_reason = Some(raw_reason.into());
        let current = snapshot.report().unwrap();
        assert!(current.reconciled);
        assert_ne!(original.journal_sha256, current.journal_sha256);
        assert!(
            build_submission_refusal_export(&snapshot, &identity, &original.journal_sha256)
                .is_err()
        );
        let selected =
            build_submission_refusal_export(&snapshot, &identity, &current.journal_sha256).unwrap();
        assert_eq!(selected.rejected_orders[0].order_id, Uuid::from_u128(1));
        assert_eq!(
            selected.rejected_orders[1].refusal_kind.as_deref(),
            Some("local_health_gate")
        );
        assert!(selected.rejected_orders[1].gateway_reason_sha256.is_none());
        assert_eq!(
            selected.rejected_orders[2].gateway_reason_sha256,
            Some(expected_reason_hash)
        );
        assert_eq!(
            selected.rejected_orders[2].gateway_reason.as_deref(),
            Some(raw_reason)
        );
        let roundtrip: SubmissionRefusalExport =
            serde_json::from_slice(&serde_json::to_vec(&selected).unwrap()).unwrap();
        assert_eq!(roundtrip, selected);
    }

    #[test]
    fn submission_refusal_corruption_is_not_admitted() {
        let (mut snapshot, identity, _) = trade_evidence_fixture();
        snapshot.fills.clear();
        let row = &mut snapshot.orders[0];
        row.status = "Rejected".into();
        row.submission_state = "Rejected".into();
        row.filled_quantity = Decimal::ZERO;
        row.exchange_order_id = None;
        row.submission_refusal_kind = Some("gateway_definite_rejection".into());
        row.submission_refused_at = Some(row.updated_at);
        row.submission_refusal_sha256 = Some("a".repeat(64));
        let baseline = row.clone();
        assert!(valid_submission_refusal(&baseline));
        for bad in [
            {
                let mut r = baseline.clone();
                r.submission_refusal_sha256 = None;
                r
            },
            {
                let mut r = baseline.clone();
                r.submission_refusal_sha256 = Some("BAD".into());
                r
            },
            {
                let mut r = baseline.clone();
                r.submission_refusal_kind = None;
                r
            },
            {
                let mut r = baseline.clone();
                r.submission_refusal_kind = Some("local_health_gate".into());
                r
            },
            {
                let mut r = baseline.clone();
                r.submission_refusal_reason = Some("mismatched raw reason".into());
                r
            },
            {
                let mut r = baseline.clone();
                r.submission_refusal_reason = Some(String::new());
                r
            },
            {
                let mut r = baseline.clone();
                r.submission_refusal_reason = Some("x".repeat(4097));
                r
            },
            {
                let mut r = baseline.clone();
                r.submission_refusal_kind = Some("local_health_gate".into());
                r.submission_refusal_sha256 = None;
                r.submission_refusal_reason = Some("unexpected reason".into());
                r
            },
            {
                let mut r = baseline.clone();
                r.submission_refused_at = None;
                r
            },
            {
                let mut r = baseline.clone();
                r.submission_refused_at = Some(r.updated_at + chrono::Duration::seconds(1));
                r
            },
            {
                let mut r = baseline.clone();
                r.exchange_order_id = Some("unknown".into());
                r
            },
            {
                let mut r = baseline.clone();
                r.filled_quantity = Decimal::ONE;
                r
            },
            {
                let mut r = baseline.clone();
                r.submission_state = "Submitting".into();
                r
            },
        ] {
            assert!(!valid_submission_refusal(&bad));
            snapshot.orders[0] = bad;
            let report = snapshot.report().unwrap();
            assert!(!report.reconciled);
            assert!(
                report
                    .exceptions
                    .iter()
                    .any(|e| e.code == "invalid_submission_refusal_evidence")
            );
            assert!(
                build_submission_refusal_export(&snapshot, &identity, &report.journal_sha256)
                    .is_err()
            );
        }
    }

    #[test]
    fn trade_evidence_matches_exact_window_and_roundtrips() {
        let (snapshot, identity, window) = trade_evidence_fixture();
        let full = snapshot.report().unwrap();
        let evidence =
            build_window_trade_evidence(&snapshot, &identity, window, &full.journal_sha256)
                .unwrap();
        assert_eq!(evidence.trades.len(), 2);
        assert_eq!(evidence.report.journal_sha256(), full.journal_sha256);
        assert!(evidence.report.reconciled());
        let ids: std::collections::BTreeSet<_> = evidence
            .trades
            .iter()
            .map(|row| row.exchange_trade_id.as_str())
            .collect();
        assert_eq!(ids, std::collections::BTreeSet::from(["1", "2"]));
        assert!(evidence.trades.iter().all(|row| row.exchange_order_id
            == snapshot.orders[0].exchange_order_id.as_deref().unwrap()
            && row.instrument.asset_class == "Spot"
            && row.fee_currency.as_deref() == Some("USDT")));
        let raw = serde_json::to_vec(&evidence).unwrap();
        let decoded: WindowTradeEvidenceExport = serde_json::from_slice(&raw).unwrap();
        assert_eq!(decoded, evidence);
        decoded.validate().unwrap();
    }

    #[test]
    fn trade_evidence_refuses_changed_digest_and_unavailable_amounts() {
        let (mut snapshot, identity, window) = trade_evidence_fixture();
        assert!(
            build_window_trade_evidence(&snapshot, &identity, window, &"0".repeat(64)).is_err()
        );
        snapshot.fills[0].quantity = Decimal::ZERO;
        let digest = snapshot.report().unwrap().journal_sha256;
        assert!(build_window_trade_evidence(&snapshot, &identity, window, &digest).is_err());
    }

    #[test]
    fn trade_evidence_requires_exchange_order_and_preserves_warning() {
        let (mut snapshot, identity, window) = trade_evidence_fixture();
        snapshot.orders[0].reservation_breached = true;
        let digest = snapshot.report().unwrap().journal_sha256;
        let evidence = build_window_trade_evidence(&snapshot, &identity, window, &digest).unwrap();
        assert!(!evidence.report.reconciled());
        assert_eq!(evidence.trades.len(), 2);
        snapshot.orders[0].exchange_order_id = None;
        let digest = snapshot.report().unwrap().journal_sha256;
        assert!(build_window_trade_evidence(&snapshot, &identity, window, &digest).is_err());
    }

    #[test]
    fn trade_evidence_validation_rejects_tampered_projection() {
        let (snapshot, identity, window) = trade_evidence_fixture();
        let digest = snapshot.report().unwrap().journal_sha256;
        let evidence = build_window_trade_evidence(&snapshot, &identity, window, &digest).unwrap();
        for mutated in [
            {
                let mut e = evidence.clone();
                e.trades[0].quantity += Decimal::ONE;
                e
            },
            {
                let mut e = evidence.clone();
                e.trades[0].fee = Decimal::ZERO;
                e
            },
            {
                let mut e = evidence.clone();
                e.trades[0].filled_at = window.end_exclusive;
                e
            },
            {
                let mut e = evidence.clone();
                e.trades[0].exchange_trade_id = e.trades[1].exchange_trade_id.clone();
                e
            },
            {
                let mut e = evidence.clone();
                e.trades[0].order_id = Uuid::new_v4();
                e
            },
            {
                let mut e = evidence.clone();
                e.trades.reverse();
                e
            },
            {
                let mut e = evidence.clone();
                e.trades.pop();
                e
            },
        ] {
            assert!(mutated.validate().is_err());
        }
    }

    fn window_refusal(at: DateTime<Utc>) -> RiskRefusalJournalRow {
        RiskRefusalJournalRow {
            id: Uuid::new_v4(),
            occurred_at: at,
            symbol: "BTCUSDT".into(),
            venue: "Binance".into(),
            asset_class: "Spot".into(),
            side: "Buy".into(),
            order_type: "Market".into(),
            quantity: Decimal::ONE,
            price: None,
            stop_price: None,
            leverage: None,
            margin_mode: None,
            reduce_only: false,
            violations: Json(vec![PreTradeRiskViolationEvidence {
                code: "symbol_blacklisted".into(),
                detail: "local policy".into(),
            }]),
        }
    }

    fn project_window(
        orders: &[OrderJournalRow],
        fills: &[FillJournalRow],
        refusals: &[RiskRefusalJournalRow],
    ) -> PostTradeExecutionWindowReport {
        let full = build_report("oms".into(), "public".into(), orders, fills, refusals).unwrap();
        build_window_report(selected_window(), full, orders, fills).unwrap()
    }

    #[test]
    fn execution_window_uses_half_open_timestamps_and_complete_order_history() {
        let at = window_at();
        let end = selected_window().end_exclusive;
        let old = window_order(at - chrono::Duration::seconds(10), 3);
        let new = window_order(at, 1);
        let outside = window_order(end, 1);
        let orders = vec![old.clone(), new.clone(), outside.clone()];
        let fills = vec![
            window_fill(&old, "before", at - chrono::Duration::nanoseconds(1)),
            window_fill(&old, "start", at),
            window_fill(&old, "end", end),
            window_fill(&new, "inside", end - chrono::Duration::nanoseconds(1)),
            window_fill(&outside, "outside", end),
        ];
        let report = project_window(&orders, &fills, &[]);
        assert!(report.snapshot_reconciled);
        assert_eq!(report.snapshot_order_count, 3);
        assert_eq!(report.snapshot_fill_count, 5);
        assert_eq!(report.created_order_ids, vec![new.id]);
        assert_eq!(report.fill_ids.len(), 2);
        assert!(report.fill_ids.contains(&fills[1].id));
        assert!(report.fill_ids.contains(&fills[3].id));
        assert_eq!(report.filled_order_ids.len(), 2);
        assert!(report.filled_order_ids.contains(&old.id));
        let amounts = report.amounts.as_ref().unwrap();
        assert_eq!(amounts.quantities.len(), 1);
        assert_eq!(amounts.quantities[0].quantity, Decimal::from(2));
        assert_eq!(amounts.quantities[0].fill_count, 2);
        assert_eq!(amounts.fees_by_asset["USDT"], Decimal::new(2, 1));
        let encoded = serde_json::to_vec(&report).unwrap();
        assert_eq!(
            serde_json::from_slice::<PostTradeExecutionWindowReport>(&encoded).unwrap(),
            report
        );
        assert_eq!(project_window(&orders, &fills, &[]), report);
    }

    #[test]
    fn execution_window_partitions_venue_product_side_and_native_fee_asset() {
        let at = window_at();
        let spot = window_order(at, 1);
        let mut future = window_order(at, 1);
        future.asset_class = "Perpetual".into();
        let mut other = window_order(at, 1);
        other.venue = "Okx".into();
        let mut sell = window_order(at, 1);
        sell.side = "Sell".into();
        let orders = vec![spot, future, other, sell];
        let mut fills: Vec<_> = orders
            .iter()
            .enumerate()
            .map(|(i, order)| window_fill(order, &format!("trade-{i}"), at))
            .collect();
        fills[1].fee_currency = Some("BNB".into());
        fills[2].fee = Decimal::ZERO;
        fills[2].fee_currency = None;
        let report = project_window(&orders, &fills, &[]);
        assert!(report.snapshot_reconciled);
        let amounts = report.amounts.unwrap();
        assert_eq!(amounts.quantities.len(), 4);
        assert!(
            amounts
                .quantities
                .windows(2)
                .all(|pair| pair[0].instrument < pair[1].instrument)
        );
        assert!(
            amounts
                .quantities
                .iter()
                .all(|row| row.fill_count == 1 && row.quantity == Decimal::ONE)
        );
        assert_eq!(amounts.fees_by_asset.len(), 2);
        assert_eq!(amounts.fees_by_asset["USDT"], Decimal::new(2, 1));
        assert_eq!(amounts.fees_by_asset["BNB"], Decimal::new(1, 1));
    }

    #[test]
    fn execution_window_counts_distinct_refused_intents_per_code() {
        let at = window_at();
        let mut inside = window_refusal(at);
        let repeated = inside.violations[0].clone();
        inside.violations.push(repeated);
        let refusals = vec![
            window_refusal(at - chrono::Duration::nanoseconds(1)),
            inside.clone(),
            window_refusal(selected_window().end_exclusive),
        ];
        let report = project_window(&[], &[], &refusals);
        assert!(report.snapshot_reconciled);
        assert_eq!(report.snapshot_refusal_count, 3);
        assert_eq!(report.risk_refusals.len(), 1);
        assert_eq!(report.risk_refusals[0].id, inside.id);
        assert_eq!(report.risk_refusals[0].violations.len(), 2);
        assert_eq!(report.risk_refusal_counts_by_code["symbol_blacklisted"], 1);
        assert!(report.amounts.unwrap().quantities.is_empty());
    }

    #[test]
    fn execution_window_preserves_current_breach_without_timing_it() {
        let at = window_at();
        let mut old = window_order(at - chrono::Duration::seconds(30), 1);
        old.reservation_breached = true;
        let fills = vec![window_fill(&old, "inside", at)];
        let report = project_window(&[old.clone()], &fills, &[]);
        assert!(!report.snapshot_reconciled);
        assert_eq!(report.snapshot_reservation_breaches[0].order_id, old.id);
        assert!(report.created_order_ids.is_empty());
        assert_eq!(report.amounts.unwrap().quantities[0].quantity, Decimal::ONE);
    }

    #[test]
    fn execution_window_does_not_hide_outside_window_accounting_corruption() {
        let at = window_at();
        let old = window_order(at - chrono::Duration::seconds(30), 2);
        let fills = vec![window_fill(&old, "inside", at)];
        let report = project_window(&[old], &fills, &[]);
        assert!(!report.snapshot_reconciled);
        assert_eq!(report.fill_ids.len(), 1);
        assert!(report.amounts.is_none());
        assert!(
            report
                .snapshot_exceptions
                .iter()
                .any(|e| e.code == "order_fill_quantity_mismatch")
        );
    }

    #[test]
    fn execution_window_does_not_infer_missing_fee_asset_or_ignore_orphan() {
        let at = window_at();
        let order = window_order(at, 1);
        let mut broken = window_fill(&order, "inside", at);
        broken.fee_currency = None;
        let report = project_window(std::slice::from_ref(&order), &[broken.clone()], &[]);
        assert!(report.amounts.is_none());
        assert_eq!(report.fill_ids, vec![broken.id]);
        broken.order_id = Uuid::new_v4();
        let report = project_window(&[], &[broken.clone()], &[]);
        assert!(report.amounts.is_none());
        assert_eq!(report.fill_ids, vec![broken.id]);
    }

    #[test]
    fn execution_window_empty_and_invalid_interval_are_distinct() {
        let at = window_at();
        assert!(ExecutionWindow::new(at, at).is_err());
        assert!(ExecutionWindow::new(at, at - chrono::Duration::seconds(1)).is_err());
        let report = project_window(&[], &[], &[]);
        assert!(report.snapshot_reconciled);
        assert!(report.amounts.unwrap().quantities.is_empty());
        assert!(report.created_order_ids.is_empty());
        let full = build_report("oms".into(), "public".into(), &[], &[], &[]).unwrap();
        assert!(
            build_window_report(
                ExecutionWindow {
                    start_inclusive: at,
                    end_exclusive: at
                },
                full,
                &[],
                &[]
            )
            .is_err()
        );
    }

    #[test]
    fn execution_window_snapshot_digest_changes_for_outside_window_rows() {
        let at = window_at();
        let old = window_order(at - chrono::Duration::seconds(30), 1);
        let fill = window_fill(&old, "before", at - chrono::Duration::seconds(1));
        let before = project_window(&[], &[], &[]);
        let after = project_window(&[old], &[fill], &[]);
        assert_eq!(before.amounts, after.amounts);
        assert_ne!(
            before.snapshot_journal_sha256,
            after.snapshot_journal_sha256
        );
    }

    #[test]
    fn execution_window_duplicate_trade_in_same_order_is_not_booked_twice() {
        let at = window_at();
        let order = window_order(at, 2);
        let fills = vec![
            window_fill(&order, "duplicate", at),
            window_fill(&order, "duplicate", at),
        ];
        let report = project_window(&[order], &fills, &[]);
        assert!(report.amounts.is_none());
        assert!(
            report
                .snapshot_exceptions
                .iter()
                .any(|e| e.code == "duplicate_exchange_trade_identity")
        );
    }

    #[test]
    fn report_reconciles_native_fees_and_is_deterministic() {
        let order_id = Uuid::new_v4();
        let orders = vec![order(order_id)];
        let fills = vec![
            fill(order_id, Uuid::new_v4(), "trade-1", Decimal::ONE),
            fill(order_id, Uuid::new_v4(), "trade-2", Decimal::ONE),
        ];
        let first = build_report("oms".into(), "public".into(), &orders, &fills, &[]).unwrap();
        let second = build_report("oms".into(), "public".into(), &orders, &fills, &[]).unwrap();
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
        let wire = serde_json::to_value(&first).unwrap();
        assert_eq!(wire["schema_version"], 3);
        assert_eq!(
            wire["filled_quantity_by_symbol_side"]
                .as_array()
                .unwrap()
                .len(),
            1
        );
        assert_eq!(
            serde_json::from_value::<PostTradeExecutionReport>(wire.clone()).unwrap(),
            first
        );
        let mut duplicate = wire;
        let entries = duplicate["filled_quantity_by_symbol_side"]
            .as_array_mut()
            .unwrap();
        entries.push(entries[0].clone());
        assert!(serde_json::from_value::<PostTradeExecutionReport>(duplicate).is_err());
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
        let report = build_report("oms".into(), "public".into(), &[order], &[fill], &[]).unwrap();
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
    fn report_binds_pre_trade_risk_refusals_and_validates_stable_codes() {
        let refusal = RiskRefusalJournalRow {
            id: Uuid::new_v4(),
            occurred_at: Utc::now(),
            symbol: "BTCUSDT".into(),
            venue: "Binance".into(),
            asset_class: "Spot".into(),
            side: "Buy".into(),
            order_type: "Market".into(),
            quantity: Decimal::ONE,
            price: None,
            stop_price: None,
            leverage: None,
            margin_mode: None,
            reduce_only: false,
            violations: Json(vec![PreTradeRiskViolationEvidence {
                code: "symbol_blacklisted".into(),
                detail: "symbol BTCUSDT is blacklisted".into(),
            }]),
        };
        let report = build_report(
            "oms".into(),
            "public".into(),
            &[],
            &[],
            std::slice::from_ref(&refusal),
        )
        .unwrap();
        assert_eq!(report.schema_version, 3);
        assert_eq!(report.pre_trade_risk_refusal_count, 1);
        assert_eq!(report.pre_trade_risk_refusals.len(), 1);
        assert_eq!(
            report.pre_trade_risk_refusals[0].violations[0].code,
            "symbol_blacklisted"
        );
        assert_eq!(
            report.pre_trade_risk_refusals[0].violations[0].detail,
            "symbol BTCUSDT is blacklisted"
        );
        assert!(report.reconciled);
        let changed = RiskRefusalJournalRow {
            violations: Json(vec![PreTradeRiskViolationEvidence {
                code: "symbol_blacklisted".into(),
                detail: "symbol BTCUSDT is no longer allowed".into(),
            }]),
            ..refusal.clone()
        };
        let changed_report =
            build_report("oms".into(), "public".into(), &[], &[], &[changed]).unwrap();
        assert_ne!(report.journal_sha256, changed_report.journal_sha256);
        let invalid = RiskRefusalJournalRow {
            violations: Json(vec![PreTradeRiskViolationEvidence {
                code: "made_up_reason".into(),
                detail: "unknown".into(),
            }]),
            ..refusal
        };
        assert!(build_report("oms".into(), "public".into(), &[], &[], &[invalid]).is_err());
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
        let report = build_report("oms".into(), "public".into(), &orders, &fills, &[]).unwrap();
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
                &[],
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
                &[],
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
        let report = build_report("oms".into(), "public".into(), &[], &[], &[]).unwrap();
        assert_eq!(
            report.scope,
            "all_oms_execution_and_refusal_evidence_in_connected_schema"
        );
        assert!(report.filled_quantity_by_symbol_side.is_empty());
        assert!(report.fees_by_asset.is_empty());
        assert!(report.reconciled);
    }
}

#[cfg(test)]
#[path = "execution_report/exact_report_tests.rs"]
mod exact_report_tests;
