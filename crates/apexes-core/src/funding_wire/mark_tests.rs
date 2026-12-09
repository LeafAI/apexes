use super::*;
use rust_decimal_macros::dec;

fn raw(price: &str, rate: &str) -> String {
    serde_json::json!({
        "stream":"btcusdt@markPrice@1s",
        "data":{"e":"markPriceUpdate","E":1800000000000i64,"s":"BTCUSDT","p":price,"r":rate,"T":1800000010000i64}
    }).to_string()
}

#[test]
fn signed_and_zero_rates_round_trip_exactly() {
    for (price, rate, expected_price, expected_rate) in [
        (
            "65012.340000",
            "-0.00001250",
            dec!(65012.34),
            dec!(-0.0000125),
        ),
        (
            "0.0000000000000000000000000001",
            "0",
            Decimal::new(1, 28),
            Decimal::ZERO,
        ),
        (
            "79228162514264337593543950335",
            "1",
            Decimal::MAX,
            Decimal::ONE,
        ),
        ("1", "-1", Decimal::ONE, -Decimal::ONE),
    ] {
        let mark = RetainedFundingMark::decode(&raw(price, rate)).unwrap();
        assert_eq!(mark.symbol, "BTCUSDT");
        assert_eq!(mark.event_time.timestamp_millis(), 1800000000000);
        assert_eq!(mark.next_funding_time.timestamp_millis(), 1800000010000);
        assert_eq!(mark.mark_price, expected_price);
        assert_eq!(mark.rate, expected_rate);
    }
}

#[test]
fn duplicate_required_fields_fail_even_when_identical() {
    let canonical = raw("1", "0");
    for key in ["stream", "data", "e", "E", "s", "p", "r", "T"] {
        let value = serde_json::from_str::<serde_json::Value>(&canonical).unwrap();
        let selected = if key == "stream" || key == "data" {
            &value[key]
        } else {
            &value["data"][key]
        };
        let needle = format!("\"{key}\":{selected}");
        let duplicate = canonical.replacen(&needle, &format!("{needle},{needle}"), 1);
        assert_ne!(duplicate, canonical);
        assert!(RetainedFundingMark::decode(&duplicate).is_none(), "{key}");
    }
}

#[test]
fn positional_numeric_null_and_missing_fields_are_refused() {
    let original = raw("1", "0");
    for key in ["e", "E", "s", "p", "r", "T"] {
        let mut val: serde_json::Value = serde_json::from_str(&original).unwrap();
        val["data"].as_object_mut().unwrap().remove(key);
        assert!(RetainedFundingMark::decode(&val.to_string()).is_none());
    }
    for value in [
        serde_json::json!([
            "btcusdt@markPrice@1s",
            [
                "markPriceUpdate",
                1800000000000i64,
                "BTCUSDT",
                "1",
                "0",
                1800000010000i64
            ]
        ]),
        serde_json::json!({"stream":"btcusdt@markPrice@1s","data":["markPriceUpdate",1800000000000i64,"BTCUSDT","1","0",1800000010000i64]}),
        serde_json::Value::Null,
        serde_json::json!({"stream":"btcusdt@markPrice@1s","data":null}),
    ] {
        assert!(RetainedFundingMark::decode(&value.to_string()).is_none());
    }
    for (key, value) in [
        ("p", serde_json::json!(1)),
        ("r", serde_json::json!(0)),
        ("E", serde_json::json!("1800000000000")),
        ("T", serde_json::json!(1800000010000.0)),
    ] {
        let mut val: serde_json::Value = serde_json::from_str(&original).unwrap();
        val["data"][key] = value;
        assert!(RetainedFundingMark::decode(&val.to_string()).is_none());
    }
}

#[test]
fn semantic_scope_and_time_boundaries_are_checked_before_exposure() {
    let canonical = raw("1", "0");
    for (old, new) in [
        ("btcusdt@markPrice@1s", "ethusdt@markPrice@1s"),
        ("markPriceUpdate", "trade"),
        ("BTCUSDT", "btcusdt"),
        ("BTCUSDT", "BTC-USDT"),
        ("1800000010000", "1800000000000"),
        ("1800000010000", "1800000000001"),
        ("1800000010000", "1799999999000"),
        ("1800000000000", "9223372036854775807"),
    ] {
        assert!(
            RetainedFundingMark::decode(&canonical.replace(old, new)).is_none(),
            "{old} -> {new}"
        );
    }
    for rate in [
        "1.0000000000000000000000000001",
        "-1.1",
        "0.00000000000000000000000000001",
        "1e-3",
        "+0",
        "0_0",
    ] {
        assert!(
            RetainedFundingMark::decode(&raw("1", rate)).is_none(),
            "{rate}"
        );
    }
    for price in [
        "0",
        "-1",
        "1.00000000000000000000000000001",
        "79228162514264337593543950336",
        "1_000",
        "1e1",
    ] {
        assert!(
            RetainedFundingMark::decode(&raw(price, "0")).is_none(),
            "{price}"
        );
    }
}

#[test]
fn extensions_and_exact_payload_limit_do_not_change_identity() {
    let canonical = raw("1", "0");
    let expected = RetainedFundingMark::decode(&canonical).unwrap();
    let mut value: serde_json::Value = serde_json::from_str(&canonical).unwrap();
    value["data"]["i"] = serde_json::json!("1");
    value["extension"] = serde_json::json!({"nested":[1,2,3]});
    assert_eq!(
        RetainedFundingMark::decode(&value.to_string()),
        Some(expected.clone())
    );
    let mut padded = canonical.clone();
    padded.extend(std::iter::repeat_n(
        ' ',
        MAX_MARK_PAYLOAD_BYTES - canonical.len(),
    ));
    assert_eq!(RetainedFundingMark::decode(&padded), Some(expected));
    padded.push(' ');
    assert!(RetainedFundingMark::decode(&padded).is_none());
}
