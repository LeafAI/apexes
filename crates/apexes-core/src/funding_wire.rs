//! Strict named-object decoding for retained indicative funding evidence.
//! A digest binds bytes, but does not establish their semantic identity.
use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use serde::{Deserialize, Deserializer, de};
use std::marker::PhantomData;

struct Object<T>(T);

impl<'de, T: Deserialize<'de>> Deserialize<'de> for Object<T> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct ObjectVisitor<T>(PhantomData<T>);
        impl<'de, T: Deserialize<'de>> de::Visitor<'de> for ObjectVisitor<T> {
            type Value = Object<T>;

            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("a named funding evidence object")
            }

            fn visit_map<M: de::MapAccess<'de>>(self, map: M) -> Result<Self::Value, M::Error> {
                T::deserialize(de::value::MapAccessDeserializer::new(map)).map(Object)
            }
        }
        deserializer.deserialize_map(ObjectVisitor(PhantomData))
    }
}

/// No exponent, separator, sign prefix other than minus, or rounding.
/// Preserve ordinary decimal strings with trailing zeros from the venue.
fn amount(value: &str) -> Option<Decimal> {
    let unsigned = value.strip_prefix('-').unwrap_or(value);
    let (whole, fraction) = unsigned.split_once('.').unwrap_or((unsigned, ""));
    if value.len() > 64
        || whole.is_empty()
        || !whole.bytes().all(|b| b.is_ascii_digit())
        || !fraction.bytes().all(|b| b.is_ascii_digit())
        || (unsigned.contains('.') && fraction.is_empty())
    {
        return None;
    }
    Decimal::from_str_exact(value).ok()
}

pub const BINANCE_USDM_MARK_SOURCE: &str = "binance-usdm-mark-price-1s";
pub const MAX_MARK_PAYLOAD_BYTES: usize = 4096;

#[derive(Deserialize)]
struct Envelope {
    stream: String,
    data: Object<WireMark>,
}

#[derive(Deserialize)]
struct WireMark {
    #[serde(rename = "e")]
    event: String,
    #[serde(rename = "E")]
    event_ms: i64,
    #[serde(rename = "s")]
    symbol: String,
    #[serde(rename = "p")]
    price: String,
    #[serde(rename = "r")]
    rate: String,
    #[serde(rename = "T")]
    boundary_ms: i64,
}

/// Exact semantic identity of one retained indicative mark event. This
/// does not verify a digest, receipt clock, instrument or venue signature.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RetainedFundingMark {
    pub symbol: String,
    pub event_time: DateTime<Utc>,
    pub next_funding_time: DateTime<Utc>,
    pub mark_price: Decimal,
    pub rate: Decimal,
}

impl RetainedFundingMark {
    /// Strictly decode the named Binance combined-stream object. Reject
    /// duplicate relevant fields even if their values agree; allow unknown
    /// venue extension fields. Use the same parser for live and archives.
    pub fn decode(payload: &str) -> Option<Self> {
        if payload.len() > MAX_MARK_PAYLOAD_BYTES {
            return None;
        }
        let Object(envelope): Object<Envelope> = serde_json::from_str(payload).ok()?;
        let Object(raw) = envelope.data;
        if raw.event != "markPriceUpdate"
            || raw.symbol.is_empty()
            || raw.symbol.len() > 128
            || !raw
                .symbol
                .bytes()
                .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit())
            || envelope.stream != format!("{}@markPrice@1s", raw.symbol.to_ascii_lowercase())
        {
            return None;
        }
        let event_time = DateTime::from_timestamp_millis(raw.event_ms)?;
        let next_funding_time = DateTime::from_timestamp_millis(raw.boundary_ms)?;
        let mark_price = amount(&raw.price)?;
        let rate = amount(&raw.rate)?;
        if event_time >= next_funding_time
            || next_funding_time.timestamp_subsec_nanos() != 0
            || mark_price <= Decimal::ZERO
            || rate.abs() > Decimal::ONE
        {
            return None;
        }
        Some(Self {
            symbol: raw.symbol,
            event_time,
            next_funding_time,
            mark_price,
            rate,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    #[test]
    fn exact_signed_plain_decimal_values_preserve_zero_and_sign() {
        for (raw, expected) in [
            ("0", dec!(0)),
            ("-0.000", dec!(0)),
            ("1000.00000000", dec!(1000)),
            ("-0.000125", dec!(-0.000125)),
            ("0001.00", dec!(1)),
            ("0.0000000000000000000000000001", Decimal::new(1, 28)),
            ("79228162514264337593543950335", Decimal::MAX),
            ("-79228162514264337593543950335", Decimal::MIN),
        ] {
            assert_eq!(amount(raw), Some(expected), "{raw}");
        }
    }

    #[test]
    fn decimal_shapes_and_unrepresentable_amounts_are_rejected() {
        for raw in [
            "",
            "-",
            "+0",
            "+1",
            " 1",
            "1 ",
            "1\n",
            ".1",
            "1.",
            "-.1",
            "1e0",
            "1E+2",
            "1_000",
            "1,000",
            "1.2.3",
            "--1",
            "NaN",
            "Infinity",
            "0.00000000000000000000000000001",
            "1.00000000000000000000000000001",
            "79228162514264337593543950336",
            "79228162514264337593543950335.1",
            "0.00000000000000000000000000000000000000000000000000000000000000000",
        ] {
            assert_eq!(amount(raw), None, "{raw}");
        }
    }

    #[derive(Deserialize)]
    struct Fixture {
        value: String,
    }

    #[test]
    fn named_map_does_not_discard_duplicate_key_evidence() {
        assert_eq!(
            serde_json::from_str::<Object<Fixture>>(r#"{"value":"1","extra":true}"#)
                .unwrap()
                .0
                .value,
            "1"
        );
        for raw in [
            r#"["1"]"#,
            r#"{"value":"1","value":"1"}"#,
            r#"{"value":1}"#,
            r#"{"value":null}"#,
            r#"{}"#,
            r#"null"#,
            r#"{"value":"1"} {}"#,
        ] {
            assert!(
                serde_json::from_str::<Object<Fixture>>(raw).is_err(),
                "{raw}"
            );
        }
    }
}

#[cfg(test)]
mod mark_tests;
