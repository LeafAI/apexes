//! Read-only current exchange metadata for selected context qualification.
//! No account credential, order submission, historical provenance or full
//! trading-rule admission is implied by these modeled increments.
use apexes_core::{AssetClass, FuturesFeeSchedule, Instrument};
use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::time::Duration;

pub const MAX_CONTEXT_RULE_BYTES: usize = 8 * 1024 * 1024;
pub const CURRENT_RULE_MAX_AGE_SECS: i64 = 60;
const FETCH_TIMEOUT: Duration = Duration::from_secs(10);
const MAX_SYMBOLS: usize = 10_000;
const MAX_FILTERS: usize = 64;

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum ContextRuleError {
    #[error("unsupported selected instrument")]
    Scope,
    #[error("current public rule source unavailable")]
    Unavailable,
    #[error("current public rule response exceeds capacity")]
    Capacity,
    #[error("invalid or ambiguous current rule metadata")]
    Metadata,
    #[error("current rule metadata does not match selection")]
    Mismatch,
    #[error("current rule observation outside time bound")]
    Time,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct CurrentContextRules {
    pub source: String,
    pub symbol: String,
    pub asset_class: AssetClass,
    pub base_currency: String,
    pub quote_currency: String,
    pub requested_at: DateTime<Utc>,
    pub received_at: DateTime<Utc>,
    pub payload_sha256: String,
    pub price_tick: String,
    pub quantity_step: String,
    pub min_quantity: String,
    pub max_quantity: String,
}

impl CurrentContextRules {
    pub fn fresh_at(&self, now: DateTime<Utc>) -> bool {
        self.requested_at <= self.received_at
            && self.received_at <= now
            && self.received_at - self.requested_at <= chrono::TimeDelta::seconds(10)
            && now - self.requested_at <= chrono::TimeDelta::seconds(CURRENT_RULE_MAX_AGE_SECS)
    }
}

#[derive(Deserialize)]
struct Info {
    symbols: Vec<Row>,
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Row {
    symbol: String,
    status: String,
    base_asset: String,
    quote_asset: String,
    // Do not infer a futures contract from a symbol suffix.
    pair: Option<String>,
    contract_type: Option<String>,
    margin_asset: Option<String>,
    is_spot_trading_allowed: Option<bool>,
    filters: Vec<Filter>,
}

#[derive(Deserialize)]
#[serde(tag = "filterType")]
enum Filter {
    #[serde(rename = "PRICE_FILTER")]
    Price {
        #[serde(rename = "tickSize")]
        tick: String,
    },
    #[serde(rename = "LOT_SIZE")]
    Lot {
        #[serde(rename = "stepSize")]
        step: String,
        #[serde(rename = "minQty")]
        min: String,
        #[serde(rename = "maxQty")]
        max: String,
    },
    #[serde(other)]
    Other,
}

fn positive(raw: &str) -> Result<Decimal, ContextRuleError> {
    let (whole, fraction) = raw
        .split_once('.')
        .map_or((raw, None), |(a, b)| (a, Some(b)));
    if raw.len() > 60
        || whole.is_empty()
        || !whole.bytes().all(|b| b.is_ascii_digit())
        || fraction
            .is_some_and(|f| f.is_empty() || f.len() > 28 || !f.bytes().all(|b| b.is_ascii_digit()))
    {
        return Err(ContextRuleError::Metadata);
    }
    let value = Decimal::from_str_exact(raw).map_err(|_| ContextRuleError::Metadata)?;
    if value <= Decimal::ZERO {
        return Err(ContextRuleError::Metadata);
    }
    Ok(value)
}

fn source(i: &Instrument) -> Result<String, ContextRuleError> {
    match i.asset_class {
        AssetClass::Spot if apexes_core::spot_wallet::wallet_pair(i).is_some() => Ok(format!(
            "{}/api/v3/exchangeInfo",
            apexes_core::binance_network::BinanceNetwork::Mainnet
                .endpoints()
                .spot_rest
        )),
        AssetClass::Perpetual if FuturesFeeSchedule::supports(i) => {
            Ok("https://fapi.binance.com/fapi/v1/exchangeInfo".into())
        }
        _ => Err(ContextRuleError::Scope),
    }
}

/// Recompute exact selected, currently modeled rules from retained bytes.
/// All other filters, market lots, price bands, account permissions, and
/// available capital are explicitly outside this metadata check.
pub fn compare_current_context_rules(
    raw: &[u8],
    i: &Instrument,
    quantity: Decimal,
    requested_at: DateTime<Utc>,
    received_at: DateTime<Utc>,
) -> Result<CurrentContextRules, ContextRuleError> {
    let endpoint = source(i)?;
    if raw.is_empty() || raw.len() > MAX_CONTEXT_RULE_BYTES {
        return Err(ContextRuleError::Capacity);
    }
    if requested_at > received_at || received_at - requested_at > chrono::TimeDelta::seconds(10) {
        return Err(ContextRuleError::Time);
    }
    let info: Info = serde_json::from_slice(raw).map_err(|_| ContextRuleError::Metadata)?;
    if info.symbols.is_empty() || info.symbols.len() > MAX_SYMBOLS {
        return Err(ContextRuleError::Metadata);
    }
    let mut matching = info.symbols.iter().filter(|row| row.symbol == i.symbol);
    let row = matching.next().ok_or(ContextRuleError::Mismatch)?;
    if matching.next().is_some() || row.filters.is_empty() || row.filters.len() > MAX_FILTERS {
        return Err(ContextRuleError::Metadata);
    }
    let same_pair = i.base_currency.as_deref() == Some(&row.base_asset)
        && i.quote_currency.as_deref() == Some(&row.quote_asset);
    let product = match i.asset_class {
        AssetClass::Spot => {
            row.is_spot_trading_allowed == Some(true)
                && row.contract_type.is_none()
                && row.margin_asset.is_none()
                && row.pair.is_none()
        }
        AssetClass::Perpetual => {
            row.contract_type.as_deref() == Some("PERPETUAL")
                && row.pair.as_deref() == Some(i.symbol.as_str())
                && row.margin_asset.as_deref() == Some(row.quote_asset.as_str())
                && row.is_spot_trading_allowed.is_none()
        }
        _ => false,
    };
    if !same_pair || !product || row.status != "TRADING" {
        return Err(ContextRuleError::Mismatch);
    }
    let mut tick = None;
    let mut lot = None;
    for filter in &row.filters {
        match filter {
            Filter::Price { tick: raw } => {
                if tick.replace(positive(raw)?).is_some() {
                    return Err(ContextRuleError::Metadata);
                }
            }
            Filter::Lot { step, min, max } => {
                if lot
                    .replace((positive(step)?, positive(min)?, positive(max)?))
                    .is_some()
                {
                    return Err(ContextRuleError::Metadata);
                }
            }
            Filter::Other => {}
        }
    }
    let tick = tick.ok_or(ContextRuleError::Metadata)?;
    let (step, min, max) = lot.ok_or(ContextRuleError::Metadata)?;
    if min > max || step > max || min.checked_rem(step) != Some(Decimal::ZERO) {
        return Err(ContextRuleError::Metadata);
    }
    if i.tick_size != tick
        || i.lot_size != step
        || quantity < min
        || quantity > max
        || quantity.checked_rem(step) != Some(Decimal::ZERO)
    {
        return Err(ContextRuleError::Mismatch);
    }
    Ok(CurrentContextRules {
        source: endpoint,
        symbol: i.symbol.clone(),
        asset_class: i.asset_class,
        base_currency: row.base_asset.clone(),
        quote_currency: row.quote_asset.clone(),
        requested_at,
        received_at,
        payload_sha256: format!("{:x}", Sha256::digest(raw)),
        price_tick: tick.normalize().to_string(),
        quantity_step: step.normalize().to_string(),
        min_quantity: min.normalize().to_string(),
        max_quantity: max.normalize().to_string(),
    })
}

/// Fetch only the fixed mainnet public product route. Explicitly no redirects,
/// proxy override, credentials or configurable origin. HTTP failures are not
/// retried at another host. Read the body incrementally within a hard cap.
pub async fn fetch_current_context_rules(
    instrument: &Instrument,
    quantity: Decimal,
) -> Result<(CurrentContextRules, Vec<u8>), ContextRuleError> {
    let endpoint = source(instrument)?;
    let client = reqwest::Client::builder()
        .https_only(true)
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(FETCH_TIMEOUT)
        .build()
        .map_err(|_| ContextRuleError::Unavailable)?;
    let requested_at = Utc::now();
    let mut request = client.get(endpoint);
    if instrument.asset_class == AssetClass::Spot {
        request = request.query(&[("symbol", instrument.symbol.as_str())]);
    }
    let mut response = request
        .send()
        .await
        .map_err(|_| ContextRuleError::Unavailable)?;
    if !response.status().is_success() {
        return Err(ContextRuleError::Unavailable);
    }
    if response
        .content_length()
        .is_some_and(|n| n > MAX_CONTEXT_RULE_BYTES as u64)
    {
        return Err(ContextRuleError::Capacity);
    }
    let mut raw = Vec::new();
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(|_| ContextRuleError::Unavailable)?
    {
        if chunk.len() > MAX_CONTEXT_RULE_BYTES - raw.len() {
            return Err(ContextRuleError::Capacity);
        }
        raw.extend_from_slice(&chunk);
    }
    let received_at = Utc::now();
    let receipt =
        compare_current_context_rules(&raw, instrument, quantity, requested_at, received_at)?;
    Ok((receipt, raw))
}

#[cfg(test)]
mod tests;
