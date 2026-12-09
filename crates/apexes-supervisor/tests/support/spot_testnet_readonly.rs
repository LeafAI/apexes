//! Read-only exchange-side evidence for the explicitly authorized Spot Testnet drill.
//!
//! The observer has no order or cancel method. It records account permissions,
//! balances, every Spot open order and recent trades for the strategy's exact
//! symbol set. Lifecycle reconciliation accepts only an unchanged Spot account
//! with no open orders or newly observed trade IDs.

use std::collections::{BTreeMap, BTreeSet};

use apexes_core::binance_network::BinanceNetwork;
use apexes_gateway_binance::BinanceGatewayConfig;
use apexes_gateway_binance::rest::{ApiFamily, BinanceRestClient};
use rust_decimal::Decimal;
use serde::Deserialize;

const MAX_CLOCK_BYTES: usize = 4 * 1024;
const MAX_ACCOUNT_BYTES: usize = 1024 * 1024;
const MAX_OPEN_ORDERS_BYTES: usize = 4 * 1024 * 1024;
const MAX_TRADES_BYTES: usize = 4 * 1024 * 1024;
const MAX_BALANCES: usize = 2048;
const MAX_OPEN_ORDERS: usize = 10_000;
const MAX_TRADES_PER_SYMBOL: usize = 1000;
const TRADE_BASELINE_LOOKBACK_MS: i64 = 60_000;
const RECV_WINDOW_MS: u64 = 5_000;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SpotTestnetBalance {
    pub free: Decimal,
    pub locked: Decimal,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SpotTestnetOpenOrder {
    pub symbol: String,
    pub order_id: u64,
    pub client_order_id: String,
    pub status: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SpotTestnetEvidence {
    pub server_time_ms: i64,
    pub trade_window_start_ms: i64,
    pub can_trade: bool,
    pub balances: BTreeMap<String, SpotTestnetBalance>,
    pub open_orders: Vec<SpotTestnetOpenOrder>,
    pub trade_ids: BTreeMap<String, BTreeSet<u64>>,
}

/// Account-scoped, GET-only observer. The production constructor pins the
/// exchange hostname to Binance Spot Testnet; the URL constructor is for local
/// HTTP mocks in this test-only integration support module.
pub struct SpotTestnetReadOnlyClient {
    rest: BinanceRestClient,
    symbols: Vec<String>,
}

impl SpotTestnetReadOnlyClient {
    #[allow(dead_code)] // Used by the explicitly opted-in real lifecycle test.
    pub fn for_testnet(
        api_key: impl Into<String>,
        api_secret: impl Into<String>,
        symbols: impl IntoIterator<Item = String>,
    ) -> Result<Self, String> {
        let endpoint = BinanceNetwork::Testnet.endpoints().spot_rest;
        Self::with_base_url(api_key, api_secret, symbols, endpoint.to_string())
    }

    pub fn with_base_url(
        api_key: impl Into<String>,
        api_secret: impl Into<String>,
        symbols: impl IntoIterator<Item = String>,
        spot_base_url: String,
    ) -> Result<Self, String> {
        if spot_base_url.is_empty() || spot_base_url.len() > 256 {
            return Err("invalid Spot Testnet observation endpoint".into());
        }
        let mut symbols: Vec<String> = symbols.into_iter().collect();
        if symbols.is_empty() || symbols.len() > 64 {
            return Err("Spot Testnet observation requires 1 to 64 configured symbols".into());
        }
        if symbols.iter().any(|symbol| !valid_symbol(symbol)) {
            return Err("invalid configured Spot Testnet symbol".into());
        }
        symbols.sort();
        symbols.dedup();
        let rest = BinanceRestClient::new(BinanceGatewayConfig {
            api_key: api_key.into(),
            api_secret: api_secret.into(),
            spot_base_url,
            futures_base_url: String::new(),
            recv_window_ms: RECV_WINDOW_MS,
        });
        Ok(Self { rest, symbols })
    }

    /// Capture one external exchange checkpoint using GET only. The first
    /// call fixes a 60-second trade-history window; every later checkpoint
    /// must reuse that exact start time to make trade-ID comparisons stable.
    pub async fn observe(
        &self,
        trade_window_start_ms: Option<i64>,
    ) -> Result<SpotTestnetEvidence, String> {
        let time_body = self
            .rest
            .public_get("/api/v3/time", "")
            .await
            .map_err(|_| "Spot Testnet server-time observation failed".to_string())?;
        if time_body.len() > MAX_CLOCK_BYTES {
            return Err("Spot Testnet server-time response exceeded its bound".into());
        }
        let time: ServerTime = serde_json::from_str(&time_body)
            .map_err(|_| "invalid Spot Testnet server-time response".to_string())?;
        if time.server_time <= 0 {
            return Err("invalid Spot Testnet server time".into());
        }
        let trade_window_start_ms = trade_window_start_ms
            .unwrap_or_else(|| time.server_time.saturating_sub(TRADE_BASELINE_LOOKBACK_MS));
        if trade_window_start_ms <= 0 || trade_window_start_ms > time.server_time {
            return Err("invalid Spot Testnet trade-history window".into());
        }

        let account_body = self
            .signed_get(
                "/api/v3/account",
                "omitZeroBalances=false",
                MAX_ACCOUNT_BYTES,
                "account",
            )
            .await?;
        let account: AccountResponse = serde_json::from_str(&account_body)
            .map_err(|_| "invalid Spot Testnet account response".to_string())?;
        if !account.can_trade {
            return Err("dedicated Spot Testnet account does not have trading enabled".into());
        }
        if account.balances.len() > MAX_BALANCES {
            return Err("Spot Testnet account exceeds the balance evidence bound".into());
        }
        let mut balances = BTreeMap::new();
        for entry in account.balances {
            if !valid_asset(&entry.asset)
                || entry.free < Decimal::ZERO
                || entry.locked < Decimal::ZERO
                || balances
                    .insert(
                        entry.asset,
                        SpotTestnetBalance {
                            free: entry.free,
                            locked: entry.locked,
                        },
                    )
                    .is_some()
            {
                return Err("invalid or duplicate Spot Testnet balance entry".into());
            }
        }

        let orders_body = self
            .signed_get(
                "/api/v3/openOrders",
                "",
                MAX_OPEN_ORDERS_BYTES,
                "open-orders",
            )
            .await?;
        let wire_orders: Vec<OpenOrderResponse> = serde_json::from_str(&orders_body)
            .map_err(|_| "invalid Spot Testnet open-orders response".to_string())?;
        if wire_orders.len() > MAX_OPEN_ORDERS {
            return Err("Spot Testnet open-orders response exceeded its bound".into());
        }
        let mut open_orders = Vec::with_capacity(wire_orders.len());
        let mut order_ids = BTreeSet::new();
        for order in wire_orders {
            if !valid_symbol(&order.symbol)
                || order.order_id == 0
                || order.client_order_id.is_empty()
                || order.client_order_id.len() > 64
                || !order
                    .client_order_id
                    .bytes()
                    .all(|byte| byte.is_ascii_graphic())
                || !matches!(
                    order.status.as_str(),
                    "NEW" | "PARTIALLY_FILLED" | "PENDING_CANCEL"
                )
                || !order_ids.insert((order.symbol.clone(), order.order_id))
            {
                return Err("invalid or duplicate Spot Testnet open-order entry".into());
            }
            open_orders.push(SpotTestnetOpenOrder {
                symbol: order.symbol,
                order_id: order.order_id,
                client_order_id: order.client_order_id,
                status: order.status,
            });
        }
        open_orders.sort_by(|left, right| {
            left.symbol
                .cmp(&right.symbol)
                .then(left.order_id.cmp(&right.order_id))
        });

        let mut trade_ids = BTreeMap::new();
        for symbol in &self.symbols {
            let query = format!(
                "symbol={symbol}&startTime={trade_window_start_ms}&endTime={}&limit={MAX_TRADES_PER_SYMBOL}",
                time.server_time
            );
            let body = self
                .signed_get(
                    "/api/v3/myTrades",
                    &query,
                    MAX_TRADES_BYTES,
                    "trade-history",
                )
                .await?;
            let trades: Vec<TradeResponse> = serde_json::from_str(&body)
                .map_err(|_| "invalid Spot Testnet trade-history response".to_string())?;
            if trades.len() >= MAX_TRADES_PER_SYMBOL {
                return Err(
                    "Spot Testnet trade-history page saturated; reconciliation is incomplete"
                        .into(),
                );
            }
            let mut ids = BTreeSet::new();
            for trade in trades {
                if trade.id == 0
                    || trade.time < trade_window_start_ms
                    || trade.time > time.server_time
                    || !ids.insert(trade.id)
                {
                    return Err("invalid or duplicate Spot Testnet trade-history row".into());
                }
            }
            trade_ids.insert(symbol.clone(), ids);
        }

        Ok(SpotTestnetEvidence {
            server_time_ms: time.server_time,
            trade_window_start_ms,
            can_trade: account.can_trade,
            balances,
            open_orders,
            trade_ids,
        })
    }

    async fn signed_get(
        &self,
        path: &str,
        query: &str,
        max_bytes: usize,
        label: &str,
    ) -> Result<String, String> {
        let (status, body) = self
            .rest
            .signed_request("GET", ApiFamily::Spot, path, query)
            .await
            .map_err(|_| format!("Spot Testnet {label} observation failed"))?;
        if !status.is_success() {
            return Err(format!(
                "Spot Testnet {label} observation returned HTTP {}",
                status.as_u16()
            ));
        }
        if body.len() > max_bytes {
            return Err(format!("Spot Testnet {label} response exceeded its bound"));
        }
        Ok(body)
    }
}

/// Reconcile two exchange-side observations around the no-order lifecycle
/// drill. Any balance change, open order, new trade, missing prior trade ID,
/// permission change or clock regression fails closed. No amounts or fees
/// are inferred from IDs.
pub fn assert_spot_testnet_quiescent(
    baseline: &SpotTestnetEvidence,
    current: &SpotTestnetEvidence,
) -> Result<(), String> {
    if !baseline.can_trade || !current.can_trade {
        return Err("Spot Testnet trading permission changed or is unavailable".into());
    }
    if current.server_time_ms < baseline.server_time_ms {
        return Err("Spot Testnet server clock moved backwards during the drill".into());
    }
    if current.trade_window_start_ms != baseline.trade_window_start_ms {
        return Err("Spot Testnet trade-history window changed during reconciliation".into());
    }
    if !baseline.open_orders.is_empty() {
        return Err(format!(
            "dedicated Spot Testnet account started with {} open orders",
            baseline.open_orders.len()
        ));
    }
    if !current.open_orders.is_empty() {
        return Err(format!(
            "Spot Testnet account has {} open orders during the no-order drill",
            current.open_orders.len()
        ));
    }
    if current.balances != baseline.balances {
        return Err("Spot Testnet balances changed during the no-order lifecycle drill".into());
    }
    if current.trade_ids.keys().collect::<Vec<_>>() != baseline.trade_ids.keys().collect::<Vec<_>>()
    {
        return Err("Spot Testnet trade-history symbol coverage changed".into());
    }
    for (symbol, before) in &baseline.trade_ids {
        let after = current
            .trade_ids
            .get(symbol)
            .ok_or_else(|| "Spot Testnet trade-history symbol disappeared".to_string())?;
        if !before.is_subset(after) {
            return Err("Spot Testnet trade-history coverage regressed".into());
        }
        if after.difference(before).next().is_some() {
            return Err(format!(
                "new Spot Testnet {symbol} trades appeared during the no-order drill"
            ));
        }
    }
    Ok(())
}

fn valid_asset(asset: &str) -> bool {
    !asset.is_empty()
        && asset.chars().count() <= 24
        && asset.chars().all(|ch| {
            ch.is_ascii_uppercase()
                || ch.is_ascii_digit()
                || (!ch.is_ascii() && !ch.is_control() && !ch.is_whitespace())
        })
}

fn valid_symbol(symbol: &str) -> bool {
    !symbol.is_empty()
        && symbol.len() <= 24
        && symbol
            .bytes()
            .all(|byte| byte.is_ascii_uppercase() || byte.is_ascii_digit())
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ServerTime {
    server_time: i64,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct AccountResponse {
    can_trade: bool,
    balances: Vec<BalanceResponse>,
}

#[derive(Deserialize)]
struct BalanceResponse {
    asset: String,
    free: Decimal,
    locked: Decimal,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct OpenOrderResponse {
    symbol: String,
    order_id: u64,
    client_order_id: String,
    status: String,
}

#[derive(Deserialize)]
struct TradeResponse {
    id: u64,
    time: i64,
}
