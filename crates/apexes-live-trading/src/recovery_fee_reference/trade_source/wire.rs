//! Bounded offline import of independently selected individual Spot @trade
//! messages. No network call, authenticated origin or gap guarantee.
use super::{E, FeeTradeSource, label, valid_trade};
use apexes_core::{Side, TradeEvent, Venue};
use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use serde::Deserialize;
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;

const MAX_WIRE_BYTES: usize = 8 * 1024 * 1024;
const MAX_WIRE_ROWS: usize = 8192 + 256;

/// An independently retained JSON array of original individual trade
/// message objects. The selected hash commits the actual supplied bytes,
/// not a normalization of those bytes. Never infer the exchange network.
#[derive(Clone, Copy)]
pub struct RawSpotWireSelection<'a> {
    pub bytes: &'a [u8],
    pub sha256: &'a str,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawTrade {
    #[serde(rename = "e")]
    kind: String,
    #[serde(rename = "E")]
    event_ms: i64,
    #[serde(rename = "s")]
    symbol: String,
    #[serde(rename = "t")]
    id: u64,
    #[serde(rename = "p")]
    price: String,
    #[serde(rename = "q")]
    quantity: String,
    #[serde(rename = "T")]
    trade_ms: i64,
    #[serde(rename = "m")]
    buyer_maker: bool,
    // Optional documented legacy fields do not affect normalization.
    #[serde(rename = "M", default)]
    _ignore: Option<bool>,
    #[serde(rename = "b", default)]
    _buyer_order: Option<u64>,
    #[serde(rename = "a", default)]
    _seller_order: Option<u64>,
}

fn decimal(s: &str) -> Result<Decimal, E> {
    if s.is_empty() || s.len() > 64 || !s.bytes().all(|b| b.is_ascii_digit() || b == b'.') {
        return Err(E::FeeMismatch);
    }
    let value = Decimal::from_str_exact(s).map_err(|_| E::FeeMismatch)?;
    if value <= Decimal::ZERO {
        return Err(E::FeeMismatch);
    }
    Ok(value)
}

impl RawTrade {
    fn normalize(self) -> Result<TradeEvent, E> {
        if self.kind != "trade"
            || !label(&self.symbol)
            || self.trade_ms < 0
            || self.event_ms < self.trade_ms
        {
            return Err(E::FeeMismatch);
        }
        DateTime::<Utc>::from_timestamp_millis(self.event_ms).ok_or(E::FeeMismatch)?;
        Ok(TradeEvent {
            symbol: self.symbol,
            venue: Venue::Binance,
            price: decimal(&self.price)?,
            quantity: decimal(&self.quantity)?,
            side: Some(if self.buyer_maker {
                Side::Sell
            } else {
                Side::Buy
            }),
            trade_id: Some(self.id.to_string()),
            timestamp: DateTime::<Utc>::from_timestamp_millis(self.trade_ms)
                .ok_or(E::FeeMismatch)?,
        })
    }
}

impl RawSpotWireSelection<'_> {
    /// Decode exact selected bytes; preserve integer IDs and decimal values
    /// without conversion via binary floating point.
    pub fn decode(&self) -> Result<Vec<TradeEvent>, E> {
        if self.bytes.is_empty()
            || self.bytes.len() > MAX_WIRE_BYTES
            || format!("{:x}", Sha256::digest(self.bytes)) != self.sha256
        {
            return Err(E::Identity);
        }
        let raw: Vec<RawTrade> = serde_json::from_slice(self.bytes).map_err(|_| E::FeeMismatch)?;
        if raw.is_empty() || raw.len() > MAX_WIRE_ROWS {
            return Err(E::FeeMismatch);
        }
        raw.into_iter().map(RawTrade::normalize).collect()
    }
}

/// Compare the exact normalized source and both brackets against original
/// wire message payloads. Decimal value equality is intentional: wire
/// formatting may differ from the retained decimal representation.
pub(crate) fn compare_wire(
    source: &FeeTradeSource,
    brackets: &[super::sequence::RawTradeBracket],
    wire: &[TradeEvent],
) -> Result<(), E> {
    let mut actual = BTreeMap::new();
    for t in wire {
        if !valid_trade(t) || actual.insert(super::trade_key(t), t).is_some() {
            return Err(E::FeeMismatch);
        }
    }
    for expected in source
        .trades
        .iter()
        .chain(brackets.iter().flat_map(|b| [&b.before, &b.after]))
    {
        let found = actual
            .remove(&super::trade_key(expected))
            .ok_or(E::FeeMismatch)?;
        if found != expected {
            return Err(E::FeeMismatch);
        }
    }
    if !actual.is_empty() {
        return Err(E::FeeMismatch);
    }
    Ok(())
}
