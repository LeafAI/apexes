//! Strict Spot recovery queries. Never use the lossy reconciliation API.
use super::*;
use apexes_core::{Instrument, Side, Venue};
use apexes_oms::{
    RemoteTerminalEvidence, SpotAccountTradeEvidence, SpotEvidenceBalance, SpotEvidenceSource,
    SpotOpenOrderEvidence, TerminalOrderEvidence,
};
use sha2::{Digest, Sha256};

impl BinanceExecutionGateway {
    /// Same stable local owner encoding used by the engine. Refuse
    /// unknown endpoints rather than accepting a caller's network label.
    pub fn spot_inventory_owner(
        &self,
        strategy_ref: &serde_json::Value,
        instruments: &[Instrument],
    ) -> Result<String, String> {
        let network = self
            .rest
            .spot_network()
            .ok_or("unqualified Spot REST endpoint")?;
        if !self.spot_only
            || !strategy_ref.is_object()
            || instruments.is_empty()
            || instruments.len() > 128
            || instruments
                .iter()
                .any(|i| i.venue != Venue::Binance || i.asset_class != AssetClass::Spot)
        {
            return Err("unqualified Spot owner scope".into());
        }
        let mut scope: Vec<_> = instruments
            .iter()
            .map(|i| (&i.symbol, &i.base_currency, &i.quote_currency))
            .collect();
        scope.sort();
        if scope.windows(2).any(|w| w[0].0 == w[1].0) {
            return Err("duplicate Spot instrument".into());
        }
        Ok(serde_json::json!({
            "version": 1, "network": network.to_string(),
            "credential": self.credential_fingerprint(),
            "strategy": strategy_ref, "instruments": scope,
        })
        .to_string())
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct TerminalResponse {
    order_id: i64,
    client_order_id: String,
    symbol: String,
    side: String,
    status: String,
    executed_qty: Decimal,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct StrictTrade {
    id: i64,
    order_id: i64,
    symbol: String,
    is_buyer: bool,
    price: Decimal,
    qty: Decimal,
    commission: Decimal,
    commission_asset: String,
    time: i64,
}

fn parse_terminal(body: &str, order: &Order) -> Result<TerminalResponse, String> {
    let r: TerminalResponse =
        serde_json::from_str(body).map_err(|_| "invalid terminal response")?;
    if r.order_id <= 0
        || r.client_order_id != order.id.0.to_string()
        || r.symbol != order.symbol
        || r.side
            != match order.side {
                Side::Buy => "BUY",
                Side::Sell => "SELL",
            }
        || order
            .exchange_order_id
            .as_ref()
            .is_none_or(|id| *id != r.order_id.to_string())
        || r.executed_qty < Decimal::ZERO
        || !matches!(
            parse_binance_status(&r.status)?,
            OrderStatus::Filled | OrderStatus::Cancelled | OrderStatus::Rejected
        )
    {
        return Err("terminal order identity or state mismatch".into());
    }
    Ok(r)
}

/// Runtime and offline recovery must accept the same exact trade identities.
pub(super) fn parse_selected_trades(
    body: &str,
    order: &Order,
    exchange_id: i64,
) -> Result<(Vec<ExchangeFill>, Decimal), String> {
    let entries: Vec<StrictTrade> =
        serde_json::from_str(body).map_err(|_| "invalid trade response")?;
    // No pagination inference: a saturated response is unqualified.
    if entries.len() >= 1000 {
        return Err("trade page saturated".into());
    }
    let mut total = Decimal::ZERO;
    let mut ids = std::collections::HashSet::new();
    let mut trades = Vec::new();
    for e in entries {
        if e.id < 0
            || !ids.insert(e.id)
            || e.order_id != exchange_id
            || e.symbol != order.symbol
            || e.is_buyer != (order.side == Side::Buy)
            || e.price <= Decimal::ZERO
            || e.qty <= Decimal::ZERO
            || e.commission < Decimal::ZERO
            || e.commission_asset.is_empty()
            || e.commission_asset.len() > 24
            || !e
                .commission_asset
                .bytes()
                .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit())
        {
            return Err("trade identity or amount mismatch".into());
        }
        total = total.checked_add(e.qty).ok_or("trade quantity overflow")?;
        trades.push(ExchangeFill {
            exchange_trade_id: e.id.to_string(),
            price: e.price,
            quantity: e.qty,
            fee: e.commission,
            fee_currency: Some(e.commission_asset),
            filled_at: millis_to_datetime(e.time)?,
        });
    }
    if total > spot_order_response::wire_quantity(order)? {
        return Err("trade quantity exceeds selected order".into());
    }
    Ok((trades, total))
}

fn parse_account_open_order(entry: super::OpenOrderEntry) -> Result<SpotOpenOrderEvidence, String> {
    let symbol = entry.symbol.ok_or("open-order symbol missing")?;
    let side = match entry.side.as_deref() {
        Some("BUY") => Side::Buy,
        Some("SELL") => Side::Sell,
        _ => return Err("open-order side invalid".into()),
    };
    let order_type = match entry.order_type.as_deref() {
        Some("MARKET") => apexes_core::OrderType::Market,
        Some("LIMIT") => apexes_core::OrderType::Limit,
        Some("LIMIT_MAKER") => apexes_core::OrderType::LimitMaker,
        Some("STOP_LOSS" | "TAKE_PROFIT") => apexes_core::OrderType::Stop,
        Some("STOP_LOSS_LIMIT" | "TAKE_PROFIT_LIMIT") => apexes_core::OrderType::StopLimit,
        _ => return Err("open-order type unsupported".into()),
    };
    let original_quantity = entry
        .original_quantity
        .ok_or("open-order quantity missing")?;
    let executed_quantity = entry
        .executed_quantity
        .ok_or("open-order executed quantity missing")?;
    let price = entry.price.filter(|value| !value.is_zero());
    let stop_price = entry.stop_price.filter(|value| !value.is_zero());
    let status = parse_binance_status(&entry.status)?;
    if entry.order_id <= 0
        || entry.client_order_id.is_empty()
        || entry.client_order_id.len() > 36
        || symbol.is_empty()
        || symbol.len() > 24
        || !symbol
            .bytes()
            .all(|byte| byte.is_ascii_uppercase() || byte.is_ascii_digit())
        || original_quantity <= Decimal::ZERO
        || executed_quantity < Decimal::ZERO
        || executed_quantity >= original_quantity
        || !matches!(
            status,
            apexes_core::OrderStatus::New | apexes_core::OrderStatus::PartiallyFilled
        )
        || price.is_some_and(|value| value <= Decimal::ZERO)
        || stop_price.is_some_and(|value| value <= Decimal::ZERO)
    {
        return Err("open-order identity, quantity or state invalid".into());
    }
    let price_shape_valid = match order_type {
        apexes_core::OrderType::Market => price.is_none() && stop_price.is_none(),
        apexes_core::OrderType::Limit | apexes_core::OrderType::LimitMaker => {
            price.is_some() && stop_price.is_none()
        }
        apexes_core::OrderType::Stop => price.is_none() && stop_price.is_some(),
        apexes_core::OrderType::StopLimit => price.is_some() && stop_price.is_some(),
    };
    if !price_shape_valid {
        return Err("open-order price fields do not match order type".into());
    }
    Ok(SpotOpenOrderEvidence {
        client_order_id: entry.client_order_id,
        exchange_order_id: entry.order_id.to_string(),
        symbol,
        side,
        order_type,
        original_quantity,
        executed_quantity,
        price,
        stop_price,
        status,
    })
}

#[async_trait]
impl SpotEvidenceSource for BinanceExecutionGateway {
    fn owner_fingerprint(
        &self,
        strategy_ref: &serde_json::Value,
        instruments: &[Instrument],
    ) -> Result<String, String> {
        Ok(format!(
            "{:x}",
            Sha256::digest(
                self.spot_inventory_owner(strategy_ref, instruments)?
                    .as_bytes()
            )
        ))
    }

    async fn terminal_order(&self, order: &Order) -> Result<TerminalOrderEvidence, String> {
        if order.asset_class != AssetClass::Spot
            || order.venue != Venue::Binance
            || order.id.0.is_nil()
            || order.symbol.is_empty()
            || order.symbol.len() > 128
            || !order
                .symbol
                .bytes()
                .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit())
        {
            return Err("unsupported terminal order scope".into());
        }
        let params = format!("symbol={}&origClientOrderId={}", order.symbol, order.id.0);
        let (status, body) = self
            .rest
            .signed_request("GET", ApiFamily::Spot, "/api/v3/order", &params)
            .await?;
        let remote = if status == reqwest::StatusCode::BAD_REQUEST && is_order_does_not_exist(&body)
        {
            RemoteTerminalEvidence::NotFound
        } else {
            if !status.is_success() {
                return Err("terminal lookup failed".into());
            }
            let parsed = parse_terminal(&body, order)?;
            let params = format!(
                "symbol={}&orderId={}&limit=1000",
                order.symbol, parsed.order_id
            );
            let (status, body) = self
                .rest
                .signed_request("GET", ApiFamily::Spot, "/api/v3/myTrades", &params)
                .await?;
            if !status.is_success() {
                return Err("terminal trades lookup failed".into());
            }
            let (trades, total) = parse_selected_trades(&body, order, parsed.order_id)?;
            if total != parsed.executed_qty {
                return Err("incomplete trade coverage".into());
            }
            RemoteTerminalEvidence::Found {
                exchange_order_id: parsed.order_id.to_string(),
                execution: apexes_oms::OrderExecutionSnapshot {
                    status: parse_binance_status(&parsed.status)?,
                    executed_quantity: parsed.executed_qty,
                },
                trades,
            }
        };
        Ok(TerminalOrderEvidence {
            client_order_id: order.id,
            venue: order.venue,
            asset_class: order.asset_class,
            symbol: order.symbol.clone(),
            side: order.side,
            remote,
        })
    }

    async fn account_open_order_count(&self) -> Result<usize, String> {
        Ok(self.fetch_open_order_entries(AssetClass::Spot).await?.len())
    }

    async fn account_open_orders(&self) -> Result<Vec<SpotOpenOrderEvidence>, String> {
        let entries = self.fetch_open_order_entries(AssetClass::Spot).await?;
        if entries.len() > 1024 {
            return Err("account open-order inventory exceeds evidence capacity".into());
        }
        let mut client_ids = std::collections::HashSet::new();
        let mut exchange_ids = std::collections::HashSet::new();
        let mut orders = Vec::with_capacity(entries.len());
        for entry in entries {
            let evidence = parse_account_open_order(entry)?;
            if !client_ids.insert((evidence.symbol.clone(), evidence.client_order_id.clone()))
                || !exchange_ids
                    .insert((evidence.symbol.clone(), evidence.exchange_order_id.clone()))
            {
                return Err("duplicate account open-order identity".into());
            }
            orders.push(evidence);
        }
        Ok(orders)
    }

    async fn account_trades(
        &self,
        instruments: &[Instrument],
    ) -> Result<Vec<SpotAccountTradeEvidence>, String> {
        const PAGE_SIZE: usize = 1000;
        const MAX_TRADES: usize = 8192;
        if instruments.is_empty() || instruments.len() > 128 {
            return Err("invalid account trade instrument scope".into());
        }
        let mut symbols = std::collections::HashSet::new();
        let mut trades = Vec::new();
        let mut identities = std::collections::HashSet::new();
        for instrument in instruments {
            if instrument.venue != Venue::Binance
                || instrument.asset_class != AssetClass::Spot
                || instrument.symbol.is_empty()
                || instrument.symbol.len() > 24
                || !instrument
                    .symbol
                    .bytes()
                    .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit())
                || !symbols.insert(instrument.symbol.as_str())
            {
                return Err("invalid or duplicate account trade symbol".into());
            }
            let mut from_id = 0_i64;
            loop {
                let params = format!(
                    "symbol={}&fromId={from_id}&limit={PAGE_SIZE}",
                    instrument.symbol
                );
                let (status, body) = self
                    .rest
                    .signed_request("GET", ApiFamily::Spot, "/api/v3/myTrades", &params)
                    .await?;
                if !status.is_success() {
                    return Err("account trade history lookup failed".into());
                }
                let page: Vec<StrictTrade> =
                    serde_json::from_str(&body).map_err(|_| "invalid account trade response")?;
                if page.len() > PAGE_SIZE || trades.len().saturating_add(page.len()) > MAX_TRADES {
                    return Err("account trade history exceeds evidence capacity".into());
                }
                let page_len = page.len();
                let mut previous_id = None;
                for trade in page {
                    if trade.id < from_id
                        || trade.id < 0
                        || trade.order_id <= 0
                        || trade.symbol != instrument.symbol
                        || previous_id.is_some_and(|previous| trade.id <= previous)
                        || !identities.insert((instrument.symbol.clone(), trade.id))
                        || trade.price <= Decimal::ZERO
                        || trade.qty <= Decimal::ZERO
                        || trade.commission < Decimal::ZERO
                        || trade.commission_asset.is_empty()
                        || trade.commission_asset.len() > 24
                        || !trade
                            .commission_asset
                            .bytes()
                            .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit())
                    {
                        return Err("account trade identity or amount invalid".into());
                    }
                    previous_id = Some(trade.id);
                    trades.push(SpotAccountTradeEvidence {
                        exchange_trade_id: trade.id.to_string(),
                        exchange_order_id: trade.order_id.to_string(),
                        symbol: trade.symbol,
                        side: if trade.is_buyer {
                            Side::Buy
                        } else {
                            Side::Sell
                        },
                        price: trade.price,
                        quantity: trade.qty,
                        fee: trade.commission,
                        fee_currency: trade.commission_asset,
                        filled_at: millis_to_datetime(trade.time)?,
                    });
                }
                if page_len < PAGE_SIZE {
                    break;
                }
                let last_id = previous_id.ok_or("saturated empty account trade page")?;
                from_id = last_id.checked_add(1).ok_or("account trade ID overflow")?;
            }
        }
        trades.sort_by(|a, b| {
            a.symbol.cmp(&b.symbol).then_with(|| {
                a.exchange_trade_id
                    .parse::<i64>()
                    .unwrap_or_default()
                    .cmp(&b.exchange_trade_id.parse::<i64>().unwrap_or_default())
            })
        });
        Ok(trades)
    }

    async fn account_wallet(&self) -> Result<HashMap<String, SpotEvidenceBalance>, String> {
        // Explicitly request zero rows too; never synthesize a missing asset.
        let (status, body) = self
            .rest
            .signed_request(
                "GET",
                ApiFamily::Spot,
                "/api/v3/account",
                "omitZeroBalances=false",
            )
            .await?;
        if !status.is_success() {
            return Err("Spot wallet lookup failed".into());
        }
        let parsed: SpotAccountResponse =
            serde_json::from_str(&body).map_err(|_| "invalid Spot wallet response")?;
        if parsed.balances.len() > 1024 {
            return Err("Spot wallet exceeds evidence capacity".into());
        }
        let mut balances = HashMap::new();
        for e in parsed.balances {
            if e.asset.is_empty()
                || e.asset.len() > 24
                || !e
                    .asset
                    .bytes()
                    .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit())
                || e.free < Decimal::ZERO
                || e.locked < Decimal::ZERO
                || balances
                    .insert(
                        e.asset,
                        SpotEvidenceBalance {
                            free: e.free,
                            locked: e.locked,
                        },
                    )
                    .is_some()
            {
                return Err("invalid or duplicate wallet balance".into());
            }
        }
        Ok(balances)
    }
}
