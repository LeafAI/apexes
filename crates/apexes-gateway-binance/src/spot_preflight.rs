//! F02.05: passive conformance and fail-closed validation of managed Spot orders against
//! fresh exchange filters. The exchange remains the final authority.
use super::ApiFamily;
use super::{BinanceExecutionGateway, wire_decimal};
use apexes_core::{AssetClass, OrderType, Side, Venue};
use apexes_oms::{SpotCommission, SpotDiscountBalance, SpotFeeSchedule, SpotPreflight};
use apexes_strategy::OrderIntent;
use rust_decimal::Decimal;
use serde_json::Value;

fn number(filter: &Value, key: &str) -> Result<Decimal, String> {
    filter[key]
        .as_str()
        .and_then(|s| s.parse::<Decimal>().ok())
        .filter(|v| *v >= Decimal::ZERO)
        .ok_or_else(|| format!("missing or invalid trading filter {key}"))
}

fn bounds(value: Decimal, min: Decimal, max: Decimal, step: Decimal) -> Result<(), String> {
    if value <= Decimal::ZERO
        || value < min
        || (max > Decimal::ZERO && value > max)
        || (step > Decimal::ZERO && value.checked_rem(step) != Some(Decimal::ZERO))
    {
        return Err("order violates current exchange bounds or increment".into());
    }
    // Persisted quantity and price must be exactly what goes on the wire.
    if wire_decimal(value)?.parse::<Decimal>().ok() != Some(value) {
        return Err("order exceeds supported wire precision".into());
    }
    Ok(())
}

fn filter<'a>(row: &'a Value, name: &str) -> Result<&'a Value, String> {
    row["filters"]
        .as_array()
        .and_then(|filters| filters.iter().find(|f| f["filterType"] == name))
        .ok_or_else(|| format!("missing required {name} filter"))
}

fn round_step(value: Decimal, step: Decimal, up: bool) -> Result<Decimal, String> {
    if value <= Decimal::ZERO {
        return Err("non-positive order quantity or price".into());
    }
    if step.is_zero() {
        return Ok(value);
    }
    let rem = value.checked_rem(step).ok_or("invalid order increment")?;
    let floor = value.checked_sub(rem).ok_or("order rounding overflow")?;
    if up && !rem.is_zero() {
        floor
            .checked_add(step)
            .ok_or_else(|| "order rounding overflow".into())
    } else {
        Ok(floor)
    }
}

fn conform_shape(intent: &mut OrderIntent, row: &Value) -> Result<(), String> {
    if intent.venue != Venue::Binance
        || intent.asset_class != AssetClass::Spot
        || intent.reduce_only
        || intent.leverage.is_some()
        || intent.margin_mode.is_some()
        || intent.stop_price.is_some()
    {
        return Err("unsupported managed spot intent".into());
    }
    let kind = match (intent.order_type, intent.price) {
        (OrderType::Market, None) => "MARKET",
        (OrderType::Limit, Some(_)) => "LIMIT",
        (OrderType::LimitMaker, Some(_)) => "LIMIT_MAKER",
        _ => return Err(
            "managed spot preflight supports market, limit and post-only LimitMaker orders only"
                .into(),
        ),
    };
    if row["status"] != "TRADING"
        || row["isSpotTradingAllowed"] != true
        || !row["orderTypes"]
            .as_array()
            .is_some_and(|kinds| kinds.iter().any(|k| k == kind))
    {
        return Err("spot symbol or order type is not currently tradable".into());
    }
    let lot = filter(row, "LOT_SIZE")?;
    let mut step = number(lot, "stepSize")?;
    if intent.order_type == OrderType::Market {
        let other = number(filter(row, "MARKET_LOT_SIZE")?, "stepSize")?;
        let (large, small) = (step.max(other), step.min(other));
        if !small.is_zero() && large.checked_rem(small) != Some(Decimal::ZERO) {
            return Err("incompatible market and general lot increments".into());
        }
        step = large;
    }
    intent.quantity = round_step(intent.quantity, step, false)?;
    bounds(
        intent.quantity,
        number(lot, "minQty")?,
        number(lot, "maxQty")?,
        number(lot, "stepSize")?,
    )?;
    if intent.order_type == OrderType::Market {
        // MARKET_LOT_SIZE may disable its increment with zero.
        let lot = filter(row, "MARKET_LOT_SIZE")?;
        bounds(
            intent.quantity,
            number(lot, "minQty")?,
            number(lot, "maxQty")?,
            number(lot, "stepSize")?,
        )?;
    }
    if let Some(price) = intent.price {
        let p = filter(row, "PRICE_FILTER")?;
        let round_up = intent.side == Side::Sell && intent.order_type != OrderType::LimitMaker;
        let price = round_step(price, number(p, "tickSize")?, round_up)?;
        intent.price = Some(price);
        bounds(
            price,
            number(p, "minPrice")?,
            number(p, "maxPrice")?,
            number(p, "tickSize")?,
        )?;
    }
    Ok(())
}

fn notional_limits(row: &Value, market: bool) -> Result<Vec<(Decimal, Decimal, u64)>, String> {
    let filters = row["filters"]
        .as_array()
        .ok_or("missing exchange filters")?;
    let mut limits = Vec::new();
    for f in filters {
        let (min, max) = match f["filterType"].as_str() {
            Some("MIN_NOTIONAL") => {
                let apply = !market
                    || f["applyToMarket"]
                        .as_bool()
                        .ok_or("invalid applyToMarket")?;
                (
                    if apply {
                        number(f, "minNotional")?
                    } else {
                        Decimal::ZERO
                    },
                    Decimal::ZERO,
                )
            }
            Some("NOTIONAL") => {
                let min = !market
                    || f["applyMinToMarket"]
                        .as_bool()
                        .ok_or("invalid applyMinToMarket")?;
                let max = !market
                    || f["applyMaxToMarket"]
                        .as_bool()
                        .ok_or("invalid applyMaxToMarket")?;
                (
                    if min {
                        number(f, "minNotional")?
                    } else {
                        Decimal::ZERO
                    },
                    if max {
                        number(f, "maxNotional")?
                    } else {
                        Decimal::ZERO
                    },
                )
            }
            _ => continue,
        };
        let mins = if market && (min > Decimal::ZERO || max > Decimal::ZERO) {
            f["avgPriceMins"]
                .as_u64()
                .ok_or("invalid market notional averaging window")?
        } else {
            0
        };
        limits.push((min, max, mins));
    }
    if limits.is_empty() {
        return Err("missing exchange notional filter".into());
    }
    Ok(limits)
}

fn percent_price_limits(row: &Value, side: Side) -> Result<Vec<(Decimal, Decimal, u64)>, String> {
    let filters = row["filters"]
        .as_array()
        .ok_or("missing exchange filters")?;
    let mut limits = Vec::new();
    for f in filters {
        let (down, up) = match f["filterType"].as_str() {
            Some("PERCENT_PRICE") => (number(f, "multiplierDown")?, number(f, "multiplierUp")?),
            Some("PERCENT_PRICE_BY_SIDE") => {
                let (up, down) = if side == Side::Buy {
                    ("bidMultiplierUp", "bidMultiplierDown")
                } else {
                    ("askMultiplierUp", "askMultiplierDown")
                };
                (number(f, down)?, number(f, up)?)
            }
            _ => continue,
        };
        if down <= Decimal::ZERO || up < down {
            return Err("invalid exchange percent-price bounds".into());
        }
        let mins = f["avgPriceMins"]
            .as_u64()
            .ok_or("invalid percent-price averaging window")?;
        limits.push((down, up, mins));
    }
    Ok(limits)
}

#[derive(Debug)]
struct SideCommissionRates {
    maker: Decimal,
    taker: Decimal,
    discounted_maker: Decimal,
    discounted_taker: Decimal,
    discount_asset: Option<String>,
}

fn commission_side_rates(
    body: &Value,
    symbol: &str,
    side: Side,
) -> Result<SideCommissionRates, String> {
    if body["symbol"].as_str() != Some(symbol) {
        return Err("commission symbol mismatch".into());
    }
    let side_key = if side == Side::Buy { "buyer" } else { "seller" };
    let mut maker = Decimal::ZERO;
    let mut taker = Decimal::ZERO;
    let mut standard = (Decimal::ZERO, Decimal::ZERO);
    let mut special = (Decimal::ZERO, Decimal::ZERO);
    let mut tax = (Decimal::ZERO, Decimal::ZERO);
    for category in ["standardCommission", "specialCommission", "taxCommission"] {
        let row = &body[category];
        let side_rate = number(row, side_key)?;
        let category_maker = number(row, "maker")?;
        let category_taker = number(row, "taker")?;
        if [side_rate, category_maker, category_taker]
            .into_iter()
            .any(|rate| rate < Decimal::ZERO || rate >= Decimal::ONE)
        {
            return Err("invalid negative or excessive commission component".into());
        }
        let maker_rate = category_maker
            .checked_add(side_rate)
            .ok_or("commission overflow")?;
        let taker_rate = category_taker
            .checked_add(side_rate)
            .ok_or("commission overflow")?;
        maker = maker.checked_add(maker_rate).ok_or("commission overflow")?;
        taker = taker.checked_add(taker_rate).ok_or("commission overflow")?;
        let rates = match category {
            "standardCommission" => &mut standard,
            "specialCommission" => &mut special,
            _ => &mut tax,
        };
        rates.0 = maker_rate;
        rates.1 = taker_rate;
    }
    if maker >= Decimal::ONE || taker >= Decimal::ONE {
        return Err("invalid combined commission rate".into());
    }
    let discount = &body["discount"];
    let account = discount["enabledForAccount"]
        .as_bool()
        .ok_or("missing account fee discount state")?;
    let symbol_enabled = discount["enabledForSymbol"]
        .as_bool()
        .ok_or("missing symbol fee discount state")?;
    let discount_enabled = account && symbol_enabled;
    let (discount_enabled, asset, discount_rate) = if discount_enabled {
        if discount["discountAsset"].is_null() {
            let rate = number(discount, "discount")?;
            if rate < Decimal::ZERO || rate > Decimal::ONE {
                return Err("invalid discount rate".into());
            }
            if rate.is_zero() {
                (false, None, Decimal::ZERO)
            } else {
                return Err(format!(
                    "invalid discount asset for enabled discount (account={account}, symbol={symbol_enabled}, value={:?})",
                    discount["discountAsset"]
                ));
            }
        } else {
            let asset = discount["discountAsset"]
                .as_str()
                .filter(|s| {
                    !s.is_empty()
                        && s.len() <= 24
                        && s.bytes()
                            .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit())
                })
                .ok_or_else(|| {
                    format!(
                        "invalid discount asset for enabled discount (account={account}, symbol={symbol_enabled}, value={:?})",
                        discount["discountAsset"]
                    )
                })?
                .to_owned();
            let rate = number(discount, "discount")?;
            if rate < Decimal::ZERO || rate > Decimal::ONE {
                return Err("invalid discount rate".into());
            }
            (true, Some(asset), rate)
        }
    } else {
        (false, None, Decimal::ZERO)
    };
    let discounted_maker = if discount_enabled {
        standard
            .0
            .checked_mul(discount_rate)
            .and_then(|v| v.checked_add(special.0))
            .and_then(|v| v.checked_add(tax.0))
            .ok_or("discounted commission overflow")?
    } else {
        maker
    };
    let discounted_taker = if discount_enabled {
        standard
            .1
            .checked_mul(discount_rate)
            .and_then(|v| v.checked_add(special.1))
            .and_then(|v| v.checked_add(tax.1))
            .ok_or("discounted commission overflow")?
    } else {
        taker
    };
    Ok(SideCommissionRates {
        maker,
        taker,
        discounted_maker,
        discounted_taker,
        discount_asset: asset,
    })
}

fn commission_evidence(body: &Value, symbol: &str, side: Side) -> Result<SpotCommission, String> {
    let rates = commission_side_rates(body, symbol, side)?;
    Ok(SpotCommission {
        rate: rates.maker.max(rates.taker),
        discounted_rate: rates.discounted_maker.max(rates.discounted_taker),
        observed_at: chrono::Utc::now(),
        discount_asset: rates.discount_asset,
    })
}

// The strategy observation path accepts raw authenticated response bytes so
// serde can reject duplicate required fields before conversion to a JSON Value.
// The existing order-preflight parser is intentionally not changed.
#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct WireCommissionRates {
    maker: String,
    taker: String,
    buyer: String,
    seller: String,
}

impl WireCommissionRates {
    fn validate(&self) -> Result<(), String> {
        for value in [&self.maker, &self.taker, &self.buyer, &self.seller] {
            strict_commission_decimal(value)?;
        }
        Ok(())
    }
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct WireCommissionDiscount {
    enabled_for_account: bool,
    enabled_for_symbol: bool,
    discount_asset: Option<String>,
    discount: Option<String>,
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct WireSpotCommission {
    symbol: String,
    standard_commission: WireCommissionRates,
    special_commission: WireCommissionRates,
    tax_commission: WireCommissionRates,
    discount: WireCommissionDiscount,
}

fn strict_commission_decimal(value: &str) -> Result<Decimal, String> {
    // A string must be exactly representable, not silently rounded to zero
    // or a nearby fee rate by Decimal's general-purpose parser.
    Decimal::from_str_exact(value).map_err(|_| "invalid Spot commission decimal".into())
}

pub(super) fn commission_schedule_evidence(
    body: &str,
    symbol: &str,
    started_at: chrono::DateTime<chrono::Utc>,
    received_at: chrono::DateTime<chrono::Utc>,
    elapsed: std::time::Duration,
) -> Result<SpotFeeSchedule, String> {
    if body.len() > 4096
        || received_at < started_at
        || received_at - started_at > chrono::TimeDelta::seconds(5)
        || elapsed > std::time::Duration::from_secs(5)
    {
        return Err("Spot commission response outside evidence bounds".into());
    }
    let wire: WireSpotCommission =
        serde_json::from_str(body).map_err(|_| "invalid Spot commission response")?;
    if wire.symbol != symbol {
        return Err("commission symbol mismatch".into());
    }
    wire.standard_commission.validate()?;
    wire.special_commission.validate()?;
    wire.tax_commission.validate()?;
    if wire.discount.enabled_for_account && wire.discount.enabled_for_symbol {
        let rate = strict_commission_decimal(
            wire.discount
                .discount
                .as_deref()
                .ok_or("missing discount rate")?,
        )?;
        if wire.discount.discount_asset.is_none() && !rate.is_zero() {
            return Err("missing discount asset".into());
        }
    }
    // A derived struct can also deserialize positional JSON arrays. Require
    // the named-object wire shape; the typed pass above rejects duplicates.
    let value: Value =
        serde_json::from_str(body).map_err(|_| "invalid Spot commission response")?;
    if !value.is_object()
        || [
            "standardCommission",
            "specialCommission",
            "taxCommission",
            "discount",
        ]
        .iter()
        .any(|key| !value[*key].is_object())
    {
        return Err("invalid Spot commission object shape".into());
    }
    let buy = commission_side_rates(&value, symbol, Side::Buy)?;
    let sell = commission_side_rates(&value, symbol, Side::Sell)?;
    if buy.discount_asset != sell.discount_asset {
        return Err("inconsistent Spot fee discount asset across sides".into());
    }
    let schedule = SpotFeeSchedule {
        symbol: symbol.to_owned(),
        maker_rate: buy.maker.max(sell.maker),
        taker_rate: buy.taker.max(sell.taker),
        discounted_maker_rate: buy.discounted_maker.max(sell.discounted_maker),
        discounted_taker_rate: buy.discounted_taker.max(sell.discounted_taker),
        observed_at: received_at,
        discount_asset: buy.discount_asset,
    };
    if !schedule.valid() {
        return Err("invalid authenticated Spot fee schedule".into());
    }
    Ok(schedule)
}

#[cfg(test)]
#[path = "spot_fee_evidence_tests.rs"]
mod spot_fee_evidence_tests;

impl BinanceExecutionGateway {
    async fn average_price(&self, symbol: &str, mins: u64) -> Result<Decimal, String> {
        if mins == 0 {
            return self.last_price(symbol).await;
        }
        let body = self
            .rest
            .public_get("/api/v3/avgPrice", &format!("symbol={symbol}"))
            .await?;
        let average: Value = serde_json::from_str(&body).map_err(|_| "invalid average price")?;
        if average["mins"].as_u64() != Some(mins) {
            return Err("exchange averaging window unavailable".into());
        }
        let close = average["closeTime"]
            .as_i64()
            .ok_or("missing average price time")?;
        let age = chrono::Utc::now().timestamp_millis().saturating_sub(close);
        if !(-5000..=30000).contains(&age) {
            return Err("stale average price".into());
        }
        let price = number(&average, "price")?;
        if price <= Decimal::ZERO {
            return Err("invalid average price".into());
        }
        Ok(price)
    }

    async fn cached_average_price(
        &self,
        symbol: &str,
        mins: u64,
        cache: &mut std::collections::HashMap<u64, Decimal>,
    ) -> Result<Decimal, String> {
        if let Some(price) = cache.get(&mins) {
            return Ok(*price);
        }
        let price = self.average_price(symbol, mins).await?;
        cache.insert(mins, price);
        Ok(price)
    }

    async fn spot_commission(&self, symbol: &str, side: Side) -> Result<SpotCommission, String> {
        let (status, body) = self
            .rest
            .signed_request(
                "GET",
                ApiFamily::Spot,
                "/api/v3/account/commission",
                &format!("symbol={symbol}"),
            )
            .await
            .map_err(|_| "spot commission request failed")?;
        if !status.is_success() {
            return Err("spot commission unavailable".into());
        }
        let value: Value =
            serde_json::from_str(&body).map_err(|_| "invalid commission response")?;
        commission_evidence(&value, symbol, side)
    }

    pub(super) async fn check_spot_intent(
        &self,
        intent: &OrderIntent,
    ) -> Result<SpotPreflight, String> {
        let symbol = &intent.symbol;
        if symbol.is_empty()
            || !symbol
                .bytes()
                .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit())
        {
            return Err("invalid spot symbol".into());
        }
        let body = self
            .rest
            .public_get("/api/v3/exchangeInfo", &format!("symbol={symbol}"))
            .await?;
        let info: Value = serde_json::from_str(&body).map_err(|_| "invalid exchange metadata")?;
        let row = info["symbols"]
            .as_array()
            .and_then(|rows| rows.iter().find(|r| r["symbol"].as_str() == Some(symbol)))
            .ok_or("spot symbol unavailable")?;
        let mut intent = intent.clone();
        conform_shape(&mut intent, row)?;
        let base = row["baseAsset"]
            .as_str()
            .filter(|s| !s.is_empty())
            .ok_or("missing base identity")?;
        let quote = row["quoteAsset"]
            .as_str()
            .filter(|s| !s.is_empty() && *s != base)
            .ok_or("missing quote identity")?;
        let market = intent.order_type == OrderType::Market;
        let reference_price = match intent.price {
            Some(price) => price,
            None => self.last_price(symbol).await?,
        };
        // Preserve base-quantity semantics: a managed market buy is
        // dispatched as a LIMIT IOC at a tick-aligned cap no greater
        // than the observed last price. No price-slippage allowance.
        let market_buy_cap = if market && intent.side == Side::Buy {
            let mut bounded = intent.clone();
            bounded.order_type = OrderType::Limit;
            bounded.price = Some(reference_price);
            conform_shape(&mut bounded, row)?;
            if bounded.quantity != intent.quantity {
                return Err("bounded buy quantity changed after market conformance".into());
            }
            let cap = bounded.price.ok_or("missing bounded buy limit price")?;
            for (min, max, _) in notional_limits(row, false)? {
                let value = intent
                    .quantity
                    .checked_mul(cap)
                    .ok_or("bounded buy notional overflow")?;
                if value < min || (max > Decimal::ZERO && value > max) {
                    return Err("bounded buy violates limit notional bounds".into());
                }
            }
            Some(cap)
        } else {
            None
        };
        let mut average_prices = std::collections::HashMap::new();
        let limits = notional_limits(row, market)?;
        for (min, max, mins) in limits {
            if min.is_zero() && max.is_zero() {
                continue;
            }
            let price = if mins == 0 {
                reference_price
            } else {
                self.cached_average_price(symbol, mins, &mut average_prices)
                    .await?
            };
            let value = intent
                .quantity
                .checked_mul(price)
                .ok_or("notional overflow")?;
            if price <= Decimal::ZERO || value < min || (max > Decimal::ZERO && value > max) {
                return Err("order violates current exchange notional limits".into());
            }
        }
        // Managed MARKET buys are submitted as bounded LIMIT IOC orders,
        // so validate their actual limit price against the same dynamic
        // percentage filters as ordinary LIMIT orders. MARKET sells have no
        // exchange-side price and are deliberately not assigned one here.
        if let Some(order_price) = market_buy_cap.or(intent.price) {
            for (down, up, mins) in percent_price_limits(row, intent.side)? {
                let average = if mins == 0 && intent.price.is_none() {
                    reference_price
                } else {
                    self.cached_average_price(symbol, mins, &mut average_prices)
                        .await?
                };
                let minimum = average
                    .checked_mul(down)
                    .ok_or("percent-price lower bound overflow")?;
                let maximum = average
                    .checked_mul(up)
                    .ok_or("percent-price upper bound overflow")?;
                if order_price < minimum || order_price > maximum {
                    return Err("order violates current exchange percent-price bounds".into());
                }
            }
        }

        let commission = self.spot_commission(symbol, intent.side).await?;
        let discount_pair = commission
            .discount_asset
            .as_deref()
            .filter(|asset| *asset != base && *asset != quote);
        let discount_price = if let Some(asset) = discount_pair {
            let quote_price = self.last_price(&format!("{asset}{quote}")).await?;
            Some((quote_price, chrono::Utc::now()))
        } else {
            None
        };
        // Timestamp the price before reading balances. The earlier timestamp
        // is conservative for both observations and fails closed on slow calls.
        let balances = self.spot_balances().await?;
        let discount_balance =
            discount_pair
                .zip(discount_price)
                .map(|(asset, (quote_price, observed_at))| SpotDiscountBalance {
                    free: balances
                        .get(asset)
                        .map_or(Decimal::ZERO, |balance| balance.free),
                    quote_price,
                    observed_at,
                });
        Ok(SpotPreflight {
            commission,
            base: base.into(),
            quote: quote.into(),
            reference_price: market_buy_cap.unwrap_or(reference_price),
            market_buy_cap,
            quantity: intent.quantity,
            price: intent.price,
            free_base: balances.get(base).map_or(Decimal::ZERO, |b| b.free),
            free_quote: balances.get(quote).map_or(Decimal::ZERO, |b| b.free),
            discount_balance,
        })
    }
}
