//! Strict read-only recovery evidence; deliberately no execution methods.
use crate::TerminalOrderEvidence;
use apexes_core::{Instrument, Order, OrderStatus, OrderType, Side};
use async_trait::async_trait;
use rust_decimal::Decimal;
use std::collections::HashMap;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SpotEvidenceBalance {
    pub free: Decimal,
    pub locked: Decimal,
}

/// One complete account-wide open Spot order. `client_order_id` is kept
/// verbatim so manual/foreign orders are visible rather than filtered out.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SpotOpenOrderEvidence {
    pub client_order_id: String,
    pub exchange_order_id: String,
    pub symbol: String,
    pub side: Side,
    pub order_type: OrderType,
    pub original_quantity: Decimal,
    pub executed_quantity: Decimal,
    pub price: Option<Decimal>,
    pub stop_price: Option<Decimal>,
    pub status: OrderStatus,
}

/// One authenticated account trade from the selected Spot instrument scope.
/// The exchange trade ID is symbol-local and is never treated as a global ID.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SpotAccountTradeEvidence {
    pub exchange_trade_id: String,
    pub exchange_order_id: String,
    pub symbol: String,
    pub side: apexes_core::Side,
    pub price: Decimal,
    pub quantity: Decimal,
    pub fee: Decimal,
    pub fee_currency: String,
    pub filled_at: chrono::DateTime<chrono::Utc>,
}

/// Trusted implementation must bind the actual authenticated REST
/// credential and network to the same owner encoding as persistence.
/// A successful result must be complete, not a filtered or truncated page.
/// No defaults: unsupported adapters must not manufacture empty evidence.
#[async_trait]
pub trait SpotEvidenceSource: Send + Sync {
    fn owner_fingerprint(
        &self,
        strategy_ref: &serde_json::Value,
        instruments: &[Instrument],
    ) -> Result<String, String>;
    async fn terminal_order(&self, order: &Order) -> Result<TerminalOrderEvidence, String>;
    /// Count every raw account-wide Spot open-order row, including
    /// unknown client IDs and statuses. Zero is the only accepted result.
    async fn account_open_order_count(&self) -> Result<usize, String>;
    /// Complete account-wide open-order inventory, retaining foreign client
    /// IDs. Adapters without lossless detail must fail rather than return an
    /// empty or filtered list.
    async fn account_open_orders(&self) -> Result<Vec<SpotOpenOrderEvidence>, String> {
        // Compatibility for strict adapters that can prove the account is
        // empty but cannot provide row details. Never synthesize a partial
        // inventory when even one open order exists.
        if self.account_open_order_count().await? == 0 {
            Ok(Vec::new())
        } else {
            Err("account-wide open-order details are unavailable".into())
        }
    }
    /// Complete trade history for every selected symbol, oldest first. A source
    /// must fail closed on pagination limits, truncation, duplicates or invalid
    /// rows; returning a recent-only page is not valid evidence.
    async fn account_trades(
        &self,
        _instruments: &[Instrument],
    ) -> Result<Vec<SpotAccountTradeEvidence>, String> {
        Err("account-wide trade history is unavailable".into())
    }
    /// Complete account-wide free and locked amounts, including zeros.
    async fn account_wallet(&self) -> Result<HashMap<String, SpotEvidenceBalance>, String>;
}
