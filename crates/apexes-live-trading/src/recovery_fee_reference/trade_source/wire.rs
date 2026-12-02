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
        self.decode_bounded(None)
    }

    /// Event creation is not consumer receipt time. Nevertheless a message
    /// claiming to be created after the selected inspection cannot qualify.
    pub(crate) fn decode_through(&self, inspected_at: DateTime<Utc>) -> Result<Vec<TradeEvent>, E> {
        self.decode_bounded(Some(inspected_at))
    }

    fn decode_bounded(&self, inspected_at: Option<DateTime<Utc>>) -> Result<Vec<TradeEvent>, E> {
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
        if let Some(through) = inspected_at
            && raw.iter().any(|r| {
                DateTime::<Utc>::from_timestamp_millis(r.event_ms).is_none_or(|at| at > through)
            })
        {
            return Err(E::Interval);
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

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;
    use serde_json::json;

    fn raw(id: u64) -> serde_json::Value {
        json!({"e":"trade","E":1800000000001_i64,"s":"BNBUSDT","t":id,"p":"123.123456789012345678","q":"0.00100000","T":1800000000000_i64,"m":true,"M":true})
    }
    fn decode(rows: serde_json::Value) -> Result<Vec<TradeEvent>, E> {
        let bytes = serde_json::to_vec(&rows).unwrap();
        let digest = format!("{:x}", Sha256::digest(&bytes));
        RawSpotWireSelection {
            bytes: &bytes,
            sha256: &digest,
        }
        .decode()
    }

    #[test]
    fn exact_wire_values_and_native_identity() {
        let result = decode(json!([raw(u64::MAX)])).unwrap();
        assert_eq!(
            result[0].trade_id.as_deref(),
            Some(u64::MAX.to_string().as_str())
        );
        assert_eq!(result[0].price, dec!(123.123456789012345678));
        assert_eq!(result[0].quantity, dec!(0.001));
        assert_eq!(result[0].side, Some(Side::Sell));
        assert_eq!(result[0].timestamp.timestamp_millis(), 1800000000000);
    }

    #[test]
    fn incompatible_or_malformed_raw_messages_refuse() {
        for (field, value) in [
            ("e", json!("aggTrade")),
            ("t", json!("100")),
            ("p", json!("0")),
            ("p", json!("1e2")),
            ("p", json!("1.123456789012345678901234567890123")),
            ("q", json!("-1")),
            ("E", json!(1799999999999_i64)),
        ] {
            let mut row = raw(100);
            row[field] = value;
            assert!(decode(json!([row])).is_err());
        }
        let bytes = serde_json::to_vec(&json!([raw(100)])).unwrap();
        assert!(
            RawSpotWireSelection {
                bytes: &bytes,
                sha256: &"0".repeat(64)
            }
            .decode()
            .is_err()
        );
        assert!(decode(json!([])).is_err());
    }

    #[test]
    fn paired_source_and_brackets_require_every_selected_wire_payload() {
        use super::super::{
            FeeTradeSourceSelection,
            sequence::{
                RawTradeBracket, RawTradeSequenceCoverage, RawTradeSequenceSelection,
                SequenceQualifiedTradeSelection,
            },
        };
        use apexes_core::{AssetClass, Instrument, MarketType};
        let at = |ms| DateTime::<Utc>::from_timestamp_millis(ms).unwrap();
        let mut boundary = super::super::super::tests::boundary();
        boundary.checkpoint.cursor.observed_at = at(1800000001000);
        let mut predecessor = boundary.checkpoint.clone();
        predecessor.cursor.ordinal = 1;
        predecessor.cursor.observed_at = at(1799999999000);
        let raw_at = |id, ms: i64| {
            let mut row = raw(id);
            row["T"] = json!(ms);
            row["E"] = json!(ms + 1);
            row
        };
        let before = raw_at(99, 1799999999000);
        let inside = raw_at(100, 1800000000000);
        let after = raw_at(101, 1800000002000);
        let source = FeeTradeSource {
            version: 1,
            source_id: "offline-wire-fixture".into(),
            owner_sha256: "e".repeat(64),
            predecessor,
            boundary,
            trades: decode(json!([inside])).unwrap(),
        };
        let source_bytes = source.encode().unwrap();
        let source_digest = format!("{:x}", Sha256::digest(&source_bytes));
        let coverage = RawTradeSequenceCoverage {
            version: 1,
            source_sha256: source_digest.clone(),
            source_id: source.source_id.clone(),
            brackets: vec![RawTradeBracket {
                before: decode(json!([before])).unwrap().remove(0),
                after: decode(json!([after])).unwrap().remove(0),
            }],
        };
        let coverage_bytes = coverage.encode().unwrap();
        let coverage_digest = format!("{:x}", Sha256::digest(&coverage_bytes));
        let pair = SequenceQualifiedTradeSelection {
            source: FeeTradeSourceSelection {
                bytes: &source_bytes,
                sha256: &source_digest,
                source_id: &source.source_id,
            },
            coverage: RawTradeSequenceSelection {
                bytes: &coverage_bytes,
                sha256: &coverage_digest,
            },
        };
        let instruments = [Instrument::new(
            "BNBUSDT",
            MarketType::Crypto,
            Venue::Binance,
            AssetClass::Spot,
            Some("BNB".into()),
            Some("USDT".into()),
            dec!(0.01),
            dec!(0.001),
            dec!(1),
        )
        .unwrap()];
        let verify = |rows: serde_json::Value| {
            let bytes = serde_json::to_vec(&rows).unwrap();
            let digest = format!("{:x}", Sha256::digest(&bytes));
            pair.verify_wire(
                RawSpotWireSelection {
                    bytes: &bytes,
                    sha256: &digest,
                },
                &instruments,
                at(1800000003000),
            )
        };
        verify(json!([after, inside, before])).unwrap();
        assert!(verify(json!([before, after])).is_err());
        assert!(verify(json!([before, inside, after, inside])).is_err());
        let mut changed = inside.clone();
        changed["q"] = json!("0.002");
        assert!(verify(json!([before, changed, after])).is_err());
        let mut future = inside.clone();
        future["E"] = json!(1800000003001_i64);
        assert!(matches!(
            verify(json!([before, future, after])),
            Err(E::Interval)
        ));
        let mut changed = after.clone();
        changed["m"] = json!(false);
        assert!(verify(json!([before, inside, changed])).is_err());
        assert!(verify(json!([before, inside, after, raw_at(102, 1800000003000)])).is_err());
    }
}
