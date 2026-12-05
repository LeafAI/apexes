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
    /// Complete account-wide free and locked amounts, including zeros.
    async fn account_wallet(&self) -> Result<HashMap<String, SpotEvidenceBalance>, String>;
}
