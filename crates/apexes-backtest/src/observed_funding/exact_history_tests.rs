use super::*;
use chrono::TimeDelta;
use rust_decimal_macros::dec;
use serde_json::{Value, json};

const START: i64 = 1_796_083_200_000;
const PERIOD: i64 = 28_800_000;
const END: i64 = START + 86_400_000 - 1;
fn boundary() -> DateTime<Utc> {
    DateTime::from_timestamp_millis(START).unwrap()
}
fn endpoint(limit: u16) -> String {
    format!(
        "https://fapi.binance.com/fapi/v1/fundingRate?symbol=BTCUSDT&startTime={START}&endTime={END}&limit={limit}"
    )
}
fn raw_row(ms: i64, rate: &str, price: &str) -> Value {
    json!({"symbol":"BTCUSDT","fundingTime":ms,"fundingRate":rate,"markPrice":price,"rateType":"Regular"})
}
fn receipt(
    raw: &[u8],
    limit: u16,
) -> Result<(ObservedFundingPolicy, ObservedFundingSourceReceipt), ApexesError> {
    let retrieved = boundary() + TimeDelta::days(2);
    ObservedFundingPolicy::from_binance_funding_rate_response(
        "binance-history",
        endpoint(limit),
        200,
        raw,
        retrieved,
        retrieved + TimeDelta::seconds(1),
    )
}
fn candles() -> Value {
    json!([
        [
            START,
            "99",
            "101",
            "98",
            "100",
            "0",
            START + 59_999,
            "0",
            0,
            "0",
            "0",
            "0"
        ],
        [
            START + 60_000,
            "100",
            "102",
            "99",
            "101",
            "0",
            START + 119_999,
            "0",
            0,
            "0",
            "0",
            "0"
        ]
    ])
}
fn range(rows: Value) -> Result<(Decimal, Decimal), ApexesError> {
    mark_reference_range(&serde_json::to_vec(&rows).unwrap(), boundary())
}

#[test]
fn both_construction_and_reconstruction_bind_page_limit_and_exact_scope() {
    let rows = json!([
        raw_row(START, "0", "100"),
        raw_row(START + PERIOD + 7, "-0.000125", "100.5")
    ]);
    let raw = serde_json::to_vec(&rows).unwrap();
    assert!(receipt(&raw, 1).is_err());
    let (policy, mut receipt) = receipt(&raw, 2).unwrap();
    assert_eq!(policy.observations[1].rate_bps, dec!(-1.25));
    assert_eq!(
        policy.observations[1].boundary.timestamp_millis(),
        START + PERIOD
    );
    assert_eq!(
        policy.observations[1].published_at,
        policy.observations[1].boundary
    );
    assert_eq!(receipt.reconstruct_policy().unwrap(), policy);
    receipt.endpoint = endpoint(1);
    assert!(receipt.reconstruct_policy().is_err());
    receipt.endpoint = endpoint(2).replace("BTCUSDT", "ETHUSDT");
    assert!(receipt.reconstruct_policy().is_err());
    receipt.endpoint = endpoint(2).replace(
        &format!("startTime={START}"),
        &format!("startTime={}", START + 1),
    );
    assert!(receipt.reconstruct_policy().is_err());
}

#[test]
fn receipt_reconstruction_refuses_semantically_invalid_rehashed_raw_bytes() {
    let raw = serde_json::to_vec(&json!([raw_row(START, "0", "100")])).unwrap();
    let (_, original) = receipt(&raw, 2).unwrap();
    // Even a correct raw digest cannot authorize a different wire shape.
    let malformed = [
        json!([["BTCUSDT", START, "0", "100", "Regular"]]),
        json!([raw_row(START, "0.00000000000000000000000000001", "100")]),
        json!([raw_row(START, "0", "100_0")]),
        json!([raw_row(START, "0", "100"), raw_row(START + 1, "0", "100")]),
        json!([raw_row(i64::MIN, "0", "100")]),
    ];
    for rows in malformed {
        let raw = serde_json::to_vec(&rows).unwrap();
        assert!(receipt(&raw, 2).is_err());
        let mut changed = original.clone();
        changed.record_count = rows.as_array().unwrap().len() as u32;
        changed.raw_response = String::from_utf8(raw.clone()).unwrap();
        changed.response_bytes = raw.len() as u64;
        changed.response_sha256 = digest(&raw);
        assert!(changed.reconstruct_policy().is_err());
    }
}

#[test]
fn independent_candle_range_requires_both_complete_exact_ohlc_rows() {
    assert_eq!(range(candles()).unwrap(), (dec!(98), dec!(101)));
    for row in 0..2 {
        for col in 1..=4 {
            for bad in [
                json!(null),
                json!(100),
                json!("100e0"),
                json!("1_00"),
                json!("0.00000000000000000000000000001"),
                json!("0"),
                json!("-1"),
            ] {
                let mut rows = candles();
                rows[row][col] = bad;
                assert!(range(rows).is_err(), "row {row}, column {col}");
            }
        }
        for (col, bad) in [
            (1, "103"),
            (1, "97"),
            (4, "103"),
            (4, "97"),
            (2, "97"),
            (3, "103"),
        ] {
            let mut rows = candles();
            rows[row][col] = json!(bad);
            assert!(range(rows).is_err(), "row {row}, column {col}");
        }
    }
    // The second candle is validation coverage, not a substitute range.
    let mut rows = candles();
    rows[1][2] = json!("1000");
    assert_eq!(range(rows).unwrap(), (dec!(98), dec!(101)));
}

#[test]
fn independent_candle_timestamps_and_cardinality_cannot_be_relabelled() {
    for row in 0..2 {
        for col in [0, 6] {
            let mut rows = candles();
            rows[row][col] = json!(rows[row][col].as_i64().unwrap() + 1);
            assert!(range(rows).is_err());
            let mut rows = candles();
            rows[row][col] = json!(rows[row][col].as_i64().unwrap().to_string());
            assert!(range(rows).is_err());
        }
    }
    let rows = candles();
    assert!(range(json!([rows[0].clone()])).is_err());
    assert!(range(json!([rows[1].clone(), rows[0].clone()])).is_err());
    assert!(range(json!([rows[0].clone(), rows[1].clone(), rows[1].clone()])).is_err());
    assert!(range(json!([[], rows[1].clone()])).is_err());
}

#[test]
fn valid_retained_funding_bytes_and_reference_ranges_still_reconstruct() {
    let bytes = include_bytes!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/binance-funding-2026-12-01/funding-rate.json"
    ));
    let (policy, receipt) = receipt(bytes, 10).unwrap();
    assert_eq!(policy.observations.len(), 3);
    assert_eq!(receipt.reconstruct_policy().unwrap(), policy);
    for (index, raw) in [
        include_bytes!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/fixtures/binance-funding-2026-12-01/mark-price-0000.json"
        ))
        .as_slice(),
        include_bytes!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/fixtures/binance-funding-2026-12-01/mark-price-0800.json"
        ))
        .as_slice(),
        include_bytes!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/fixtures/binance-funding-2026-12-01/mark-price-1600.json"
        ))
        .as_slice(),
    ]
    .into_iter()
    .enumerate()
    {
        let obs = &policy.observations[index];
        let (low, high) = mark_reference_range(raw, obs.boundary).unwrap();
        assert!((low..=high).contains(&obs.settlement_price));
    }
}
