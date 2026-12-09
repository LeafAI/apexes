use super::*;
use rust_decimal_macros::dec;
use serde_json::{Value, json};

const BOUNDARY: i64 = 1_796_083_200_000;
fn row(ms: i64, symbol: &str, rate: &str, price: &str) -> Value {
    json!({"symbol":symbol,"fundingTime":ms,"fundingRate":rate,"markPrice":price,"rateType":"Regular"})
}
fn decode(value: Value) -> Result<Vec<RetainedFundingHistoryRow>, &'static str> {
    RetainedFundingHistoryRow::decode_page(&serde_json::to_vec(&value).unwrap())
}

#[test]
fn exact_history_signed_rate_scaling_and_price_preserve_legacy_scale() {
    for (rate, bps) in [
        ("0.00009087", dec!(0.9087)),
        ("0.00009480", dec!(0.9480)),
        ("-0.000125", dec!(-1.25)),
        ("-0.00000000", Decimal::ZERO),
        ("1", dec!(10000)),
        ("-1", dec!(-10000)),
        ("0.0000000000000000000000000001", Decimal::new(1, 24)),
        ("-0.0000000000000000000000000001", Decimal::new(-1, 24)),
    ] {
        let decoded = decode(json!([row(
            BOUNDARY + 7,
            "BTCUSDT",
            rate,
            "59586.80000000"
        )]))
        .unwrap();
        let r = &decoded[0];
        assert_eq!(r.symbol, "BTCUSDT");
        assert_eq!(r.reported_ms, BOUNDARY + 7);
        assert_eq!(r.boundary.timestamp_millis(), BOUNDARY);
        assert_eq!(r.rate_bps, bps);
        assert_eq!(r.settlement_price, dec!(59586.80000000));
        assert_eq!(r.settlement_price.scale(), 8);
        assert_eq!(
            r.rate_bps.scale(),
            rate.parse::<Decimal>()
                .unwrap()
                .checked_mul(dec!(10000))
                .unwrap()
                .scale()
        );
    }
}

#[test]
fn historical_rows_require_named_objects_exact_strings_and_unique_fields() {
    let good = row(BOUNDARY, "BTCUSDT", "0.001", "100");
    let raw = good.to_string();
    for field in [
        "symbol",
        "fundingTime",
        "fundingRate",
        "markPrice",
        "rateType",
    ] {
        let duplicate = format!(
            "[{},\"{}\":{}}}]",
            &raw[..raw.len() - 1],
            field,
            good[field]
        );
        assert!(
            RetainedFundingHistoryRow::decode_page(duplicate.as_bytes()).is_err(),
            "{field}"
        );
        let mut missing = good.clone();
        missing.as_object_mut().unwrap().remove(field);
        assert!(decode(json!([missing])).is_err());
    }
    assert!(decode(json!([["BTCUSDT", BOUNDARY, "0.001", "100", "Regular"]])).is_err());
    for (field, bad) in [
        ("fundingRate", json!(0.001)),
        ("markPrice", json!(100)),
        ("fundingTime", json!(BOUNDARY.to_string())),
        ("rateType", json!("Unknown")),
        ("extra", json!(true)),
    ] {
        let mut changed = good.clone();
        changed[field] = bad;
        assert!(decode(json!([changed])).is_err(), "{field}");
    }
}

#[test]
fn no_permissive_decimal_forms_or_nonzero_rounding_in_history() {
    for malformed in [
        "",
        "-",
        "+1",
        " 1",
        "1 ",
        ".1",
        "1.",
        "1_0",
        "1e-5",
        "0.00000000000000000000000000001",
        "79228162514264337593543950336",
    ] {
        assert!(
            decode(json!([row(BOUNDARY, "BTCUSDT", malformed, "100")])).is_err(),
            "{malformed}"
        );
        assert!(
            decode(json!([row(BOUNDARY, "BTCUSDT", "0", malformed)])).is_err(),
            "{malformed}"
        );
    }
    for bad_rate in ["1.0000000000000000000000000001", "-1.01"] {
        assert!(decode(json!([row(BOUNDARY, "BTCUSDT", bad_rate, "100")])).is_err());
    }
    for bad_price in ["0", "-0.000", "-1"] {
        assert!(decode(json!([row(BOUNDARY, "BTCUSDT", "0", bad_price)])).is_err());
    }
    assert_eq!(
        decode(json!([row(
            BOUNDARY,
            "BTCUSDT",
            "0",
            "79228162514264337593543950335"
        )]))
        .unwrap()[0]
            .settlement_price,
        Decimal::MAX
    );
}

#[test]
fn timestamp_bounds_are_checked_and_canonical_identity_is_unique() {
    for time in [i64::MIN, -1, i64::MAX, BOUNDARY - 1, BOUNDARY + 1001] {
        assert!(
            decode(json!([row(time, "BTCUSDT", "0", "100")])).is_err(),
            "{time}"
        );
    }
    for time in [BOUNDARY, BOUNDARY + 1000] {
        assert_eq!(
            decode(json!([row(time, "BTCUSDT", "0", "100")])).unwrap()[0]
                .boundary
                .timestamp_millis(),
            BOUNDARY
        );
    }
    let a = row(BOUNDARY, "BTCUSDT", "0", "100");
    let same_boundary = row(BOUNDARY + 1, "BTCUSDT", "0.01", "101");
    assert!(decode(json!([a.clone(), a.clone()])).is_err());
    assert!(decode(json!([a.clone(), same_boundary.clone()])).is_err());
    assert!(decode(json!([same_boundary, a.clone()])).is_err());
    // Interleaving other symbols does not hide a canonical duplicate.
    assert!(
        decode(json!([
            a.clone(),
            row(BOUNDARY, "ETHUSDT", "0", "200"),
            row(BOUNDARY + 1, "BTCUSDT", "0", "100")
        ]))
        .is_err()
    );
    let good = decode(json!([
        a,
        row(BOUNDARY, "ETHUSDT", "0", "200"),
        row(BOUNDARY + 28_800_000, "BTCUSDT", "0", "102")
    ]))
    .unwrap();
    assert_eq!(good.len(), 3);
}

#[test]
fn bounded_page_shape_and_symbol_scope_preserve_existing_contract() {
    for bad in [json!([]), json!({}), json!(null), json!([null])] {
        assert!(decode(bad).is_err());
    }
    assert!(
        RetainedFundingHistoryRow::decode_page(&vec![b' '; MAX_FUNDING_HISTORY_BYTES + 1]).is_err()
    );
    for bad_symbol in ["", "btcUsdt", "BTC/USDT", "BTC USDT", "BTC-USDT"] {
        assert!(decode(json!([row(BOUNDARY, bad_symbol, "0", "100")])).is_err());
    }
    assert!(decode(json!([row(BOUNDARY, &"A".repeat(129), "0", "100")])).is_err());
    assert!(decode(json!([row(BOUNDARY, "BTC_USDT", "0", "100")])).is_ok());
    let rows = (0..4097)
        .map(|i| row(BOUNDARY + i * 28_800_000, "BTCUSDT", "0", "100"))
        .collect::<Vec<_>>();
    assert!(decode(json!(rows)).is_err());
}
