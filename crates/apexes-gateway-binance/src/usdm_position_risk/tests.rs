use super::*;
use apexes_core::{AssetClass, MarketType, Venue};
use rust_decimal_macros::dec;
use serde_json::{Value, json};

fn at() -> DateTime<Utc> {
    DateTime::from_timestamp(1_800_000_000, 0).unwrap()
}

fn instrument() -> Instrument {
    Instrument::new(
        "BTCUSDT",
        MarketType::Crypto,
        Venue::Binance,
        AssetClass::Perpetual,
        Some("BTC".into()),
        Some("USDT".into()),
        dec!(0.1),
        dec!(0.001),
        dec!(1),
    )
    .unwrap()
}

fn row() -> Value {
    json!({"symbol":"BTCUSDT","positionSide":"BOTH","positionAmt":"-0.2",
        "entryPrice":"50000","breakEvenPrice":"49990","markPrice":"50500",
        "notional":"-10100","unRealizedProfit":"-100","liquidationPrice":"60000",
        "leverage":"5","marginType":"isolated","isolatedMargin":"2000",
        "isolatedWallet":"2100","updateTime":at().timestamp_millis()-1000,
        "maxNotionalValue":"1000000","isAutoAddMargin":"false"})
}

fn parse(raw: &str) -> Option<UsdmPositionRiskObservation> {
    parse_observation(raw, &instrument(), at(), at()).ok()
}

#[test]
fn exact_named_response_and_update_time() {
    let result = parse(&json!([row()]).to_string()).unwrap();
    let v = result.row();
    assert_eq!(v.signed_quantity, dec!(-0.2));
    assert_eq!(v.signed_notional, dec!(-10100));
    assert_eq!(v.unrealized_pnl, dec!(-100));
    assert_eq!(v.break_even_price, dec!(49990));
    assert_eq!(v.margin_mode, MarginMode::Isolated);
    assert_eq!(
        v.updated_at.unwrap().timestamp_millis(),
        at().timestamp_millis() - 1000
    );
    let mut flat = row();
    for field in [
        "positionAmt",
        "entryPrice",
        "breakEvenPrice",
        "notional",
        "unRealizedProfit",
    ] {
        flat[field] = json!("0");
    }
    flat["marginType"] = json!("cross");
    flat["updateTime"] = json!(0);
    let result = parse(&json!([flat]).to_string()).unwrap();
    assert!(result.row().signed_quantity.is_zero());
    assert_eq!(result.row().margin_mode, MarginMode::Cross);
    assert_eq!(result.row().updated_at, None);
}

#[test]
fn every_selected_field_required_and_named_rows_only() {
    for field in [
        "symbol",
        "positionSide",
        "positionAmt",
        "entryPrice",
        "breakEvenPrice",
        "markPrice",
        "notional",
        "unRealizedProfit",
        "liquidationPrice",
        "leverage",
        "marginType",
        "isolatedMargin",
        "isolatedWallet",
        "updateTime",
    ] {
        let mut missing = row();
        missing.as_object_mut().unwrap().remove(field);
        assert!(parse(&json!([missing]).to_string()).is_none(), "{field}");
        let mut null = row();
        null[field] = Value::Null;
        assert!(parse(&json!([null]).to_string()).is_none(), "{field}");
    }
    assert!(parse(r#"[["BTCUSDT","BOTH","-0.2","50000","49990","50500","-10100","-100","60000","5","isolated","2000","2100",0]]"#).is_none());
}

#[test]
fn strict_types_signs_and_scope() {
    for (field, invalid) in [
        ("symbol", json!("ETHUSDT")),
        ("positionSide", json!("LONG")),
        ("positionSide", json!("SHORT")),
        ("positionAmt", json!(-0.2)),
        ("markPrice", json!("1e3")),
        ("entryPrice", json!("0")),
        ("unRealizedProfit", json!("+1")),
        ("notional", json!("10100")),
        ("leverage", json!("1.5")),
        ("marginType", json!("CROSSED")),
        ("isolatedMargin", json!("-1")),
        ("isolatedWallet", json!("-1")),
        ("updateTime", json!(-1)),
        ("updateTime", json!("0")),
        ("updateTime", json!(at().timestamp_millis() + 1)),
        ("updateTime", json!(i64::MAX)),
        ("unRealizedProfit", json!("0.00000000000000000000000000001")),
        ("unRealizedProfit", json!("79228162514264337593543950336")),
    ] {
        let mut r = row();
        r[field] = invalid;
        assert!(parse(&json!([r]).to_string()).is_none(), "{field}");
    }
}

#[test]
fn duplicate_extra_and_empty_rows_and_duplicate_keys_refuse() {
    let raw = json!([row()]).to_string();
    let duplicate = raw.replace(
        "\"symbol\":\"BTCUSDT\"",
        "\"symbol\":\"BTCUSDT\",\"symbol\":\"BTCUSDT\"",
    );
    assert_ne!(raw, duplicate);
    assert!(parse(&duplicate).is_none());
    assert!(parse("[]").is_none());
    assert!(parse(&json!([row(), row()]).to_string()).is_none());
    let mut extra = row();
    extra["symbol"] = json!("ETHUSDT");
    assert!(parse(&json!([row(), extra]).to_string()).is_none());
    assert!(parse(r#"{"code":-2015,"msg":"denied"}"#).is_none());
}

#[test]
fn bounded_response_and_request_latency() {
    let raw = json!([row()]).to_string();
    let exact = format!("{raw}{}", " ".repeat(MAX_RESPONSE_BYTES - raw.len()));
    assert!(parse(&exact).is_some());
    assert!(parse(&(exact + " ")).is_none());
    assert!(
        parse_observation(
            &raw,
            &instrument(),
            at(),
            at() + chrono::TimeDelta::seconds(6)
        )
        .is_err()
    );
}

#[test]
fn redacted_refusal_distinguishes_absent_hedge_duplicate_shape_and_values() {
    fn reason(raw: &str) -> &'static str {
        parse_observation(raw, &instrument(), at(), at()).unwrap_err()
    }
    assert_eq!(reason("[]"), "USD-M position risk selected row absent");
    assert_eq!(reason("null"), "invalid USD-M position risk wire shape");
    let mut long = row();
    long["positionSide"] = json!("LONG");
    let mut short = row();
    short["positionSide"] = json!("SHORT");
    assert_eq!(
        reason(&json!([long, short]).to_string()),
        "USD-M position risk hedge mode unsupported"
    );
    assert_eq!(
        reason(&json!([row(), row()]).to_string()),
        "USD-M position risk duplicate rows"
    );
    let mut wrong = row();
    wrong["symbol"] = json!("ETHUSDT");
    assert_eq!(
        reason(&json!([wrong]).to_string()),
        "USD-M position risk symbol mismatch"
    );
    let mut bad = row();
    bad["entryPrice"] = json!("not an amount");
    assert_eq!(
        reason(&json!([bad]).to_string()),
        "invalid USD-M position risk wire fields"
    );
    let mut bad = row();
    bad["entryPrice"] = json!("0");
    assert_eq!(
        reason(&json!([bad]).to_string()),
        "invalid or stale authenticated USD-M position risk observation"
    );
    let mut bad = row();
    bad["positionSide"] = json!("UNKNOWN");
    assert_eq!(
        reason(&json!([bad]).to_string()),
        "USD-M position risk position mode unsupported"
    );
    let oversized = " ".repeat(MAX_RESPONSE_BYTES + 1);
    assert_eq!(
        reason(&oversized),
        "USD-M position risk payload capacity exceeded"
    );
}
