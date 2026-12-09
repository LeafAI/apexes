use super::*;
use chrono::{DateTime, TimeDelta, Utc};
use rust_decimal_macros::dec;
use serde_json::json;
use std::time::Duration;

fn at() -> DateTime<Utc> {
    DateTime::from_timestamp(1_800_000_000, 0).unwrap()
}

fn response() -> Value {
    json!({
        "symbol": "BTCUSDT",
        "standardCommission": {
            "maker": "0.001", "taker": "0.002",
            "buyer": "0.0001", "seller": "0.0003"
        },
        "specialCommission": {
            "maker": "0.0002", "taker": "0.0004",
            "buyer": "0.0001", "seller": "0.0002"
        },
        "taxCommission": {
            "maker": "0.00001", "taker": "0.00003",
            "buyer": "0.00002", "seller": "0.00004"
        },
        "discount": {
            "enabledForAccount": true, "enabledForSymbol": true,
            "discountAsset": "BNB", "discount": "0.75"
        }
    })
}

fn parse(raw: &str) -> Result<SpotFeeSchedule, String> {
    commission_schedule_evidence(raw, "BTCUSDT", at(), at(), Duration::ZERO)
}

#[test]
fn exact_maximum_role_rates_and_receipt_timestamp() {
    let received = at() + TimeDelta::milliseconds(250);
    let schedule = commission_schedule_evidence(
        &response().to_string(),
        "BTCUSDT",
        at(),
        received,
        Duration::from_millis(250),
    )
    .unwrap();
    assert_eq!(schedule.observed_at, received);
    assert_eq!(schedule.symbol, "BTCUSDT");
    assert_eq!(schedule.maker_rate, dec!(0.00175));
    assert_eq!(schedule.taker_rate, dec!(0.00297));
    assert_eq!(schedule.discounted_maker_rate, dec!(0.001425));
    assert_eq!(schedule.discounted_taker_rate, dec!(0.002395));
    assert_eq!(schedule.discount_asset.as_deref(), Some("BNB"));
    assert!(schedule.valid());
}

#[test]
fn rejects_duplicate_required_top_level_fields_including_identical_values() {
    let raw = response().to_string();
    for field in [
        "symbol",
        "standardCommission",
        "specialCommission",
        "taxCommission",
        "discount",
    ] {
        let replacement = format!("\"{field}\":{},", response()[field]);
        let duplicate = format!("{{{replacement}{}", &raw[1..]);
        assert!(parse(&duplicate).is_err(), "{field}");
    }
}

#[test]
fn rejects_duplicates_in_every_rate_category_and_discount_record() {
    let raw = response().to_string();
    for field in ["maker", "taker", "buyer", "seller"] {
        let needle = format!("\"{field}\":");
        let positions: Vec<_> = raw.match_indices(&needle).map(|(i, _)| i).collect();
        assert_eq!(positions.len(), 3);
        for position in positions {
            let duplicate = format!("{}\"{field}\":\"0\",{}", &raw[..position], &raw[position..]);
            assert!(parse(&duplicate).is_err(), "{field} at {position}");
        }
    }
    for (key, value) in [
        ("enabledForAccount", "false"),
        ("enabledForSymbol", "true"),
        ("discountAsset", "\"BNB\""),
        ("discount", "null"),
    ] {
        let needle = format!("\"{key}\":");
        let position = raw.rfind(&needle).unwrap();
        let duplicate = format!("{}\"{key}\":{value},{}", &raw[..position], &raw[position..]);
        assert!(parse(&duplicate).is_err(), "{key}");
    }
}

#[test]
fn escaped_json_member_names_do_not_bypass_duplicate_detection() {
    let raw = response().to_string();
    let duplicate = format!("{{\"sy\\u006dbol\":\"BTCUSDT\",{}", &raw[1..]);
    assert!(parse(&duplicate).is_err());
    let raw = raw.replacen("\"maker\":", "\"ma\\u006ber\":\"0\",\"maker\":", 1);
    assert!(parse(&raw).is_err());
}

#[test]
fn every_required_rate_is_a_present_exact_decimal_string() {
    for category in ["standardCommission", "specialCommission", "taxCommission"] {
        for field in ["maker", "taker", "buyer", "seller"] {
            let mut missing = response();
            missing[category].as_object_mut().unwrap().remove(field);
            assert!(parse(&missing.to_string()).is_err(), "{category}.{field}");
            for invalid in [
                json!(0.0),
                json!(null),
                json!(true),
                json!(""),
                json!("invalid"),
                json!("-0.001"),
                json!("1"),
                json!("0.00000000000000000000000000001"),
                json!("0.123456789012345678901234567891"),
            ] {
                let mut wire = response();
                wire[category][field] = invalid.clone();
                assert!(
                    parse(&wire.to_string()).is_err(),
                    "{category}.{field}: {invalid}"
                );
            }
        }
    }
}

#[test]
fn nonzero_unrepresentable_discount_must_not_be_rounded() {
    for rate in [
        "0.00000000000000000000000000001",
        "0.123456789012345678901234567891",
        "-0.1",
        "1.01",
        "NaN",
    ] {
        let mut wire = response();
        wire["discount"]["discount"] = json!(rate);
        assert!(parse(&wire.to_string()).is_err(), "{rate}");
    }
}

#[test]
fn discount_disabled_never_requires_or_infers_a_discount_asset() {
    for (account, symbol) in [(false, false), (true, false), (false, true)] {
        let mut wire = response();
        wire["discount"] = json!({
            "enabledForAccount": account, "enabledForSymbol": symbol
        });
        let schedule = parse(&wire.to_string()).unwrap();
        assert_eq!(schedule.discount_asset, None);
        assert_eq!(schedule.discounted_maker_rate, schedule.maker_rate);
        assert_eq!(schedule.discounted_taker_rate, schedule.taker_rate);
    }
}

#[test]
fn enabled_discount_requires_asset_and_rate_and_boolean_flags() {
    for key in [
        "discountAsset",
        "discount",
        "enabledForAccount",
        "enabledForSymbol",
    ] {
        let mut wire = response();
        wire["discount"].as_object_mut().unwrap().remove(key);
        assert!(parse(&wire.to_string()).is_err(), "{key}");
    }
    for asset in ["", "bnb", "B NB", "A1234567890123456789012345"] {
        let mut wire = response();
        wire["discount"]["discountAsset"] = json!(asset);
        assert!(parse(&wire.to_string()).is_err(), "{asset}");
    }
    let mut wire = response();
    wire["discount"]["enabledForAccount"] = json!("true");
    assert!(parse(&wire.to_string()).is_err());
}

#[test]
fn receipt_must_fit_both_wall_and_monotonic_request_bounds() {
    let raw = response().to_string();
    for (wall, elapsed) in [
        (TimeDelta::zero(), Duration::ZERO),
        (TimeDelta::seconds(5), Duration::from_secs(5)),
        (TimeDelta::milliseconds(10), Duration::from_secs(4)),
    ] {
        let schedule =
            commission_schedule_evidence(&raw, "BTCUSDT", at(), at() + wall, elapsed).unwrap();
        assert_eq!(schedule.observed_at, at() + wall);
    }
    for (wall, elapsed) in [
        (-TimeDelta::nanoseconds(1), Duration::ZERO),
        (
            TimeDelta::seconds(5) + TimeDelta::nanoseconds(1),
            Duration::ZERO,
        ),
        (
            TimeDelta::zero(),
            Duration::from_secs(5) + Duration::from_nanos(1),
        ),
    ] {
        assert!(commission_schedule_evidence(&raw, "BTCUSDT", at(), at() + wall, elapsed).is_err());
    }
}

#[test]
fn bounded_response_and_complete_json_are_required() {
    let raw = response().to_string();
    let mut exact = raw.clone();
    exact.extend(std::iter::repeat_n(' ', 4096 - raw.len()));
    assert!(parse(&exact).is_ok());
    exact.push(' ');
    assert!(parse(&exact).is_err());
    assert!(parse(&format!("{raw}{{}}")).is_err());
    assert!(parse(&raw[..raw.len() - 1]).is_err());
    assert!(parse("[]").is_err());
}

#[test]
fn wrong_symbol_or_excessive_combined_rate_is_unavailable() {
    let mut wire = response();
    wire["symbol"] = json!("ETHUSDT");
    assert!(parse(&wire.to_string()).is_err());
    let mut wire = response();
    wire["standardCommission"]["maker"] = json!("0.9");
    wire["taxCommission"]["seller"] = json!("0.2");
    assert!(parse(&wire.to_string()).is_err());
}

#[test]
fn zero_and_forward_compatible_unknown_fields_are_not_refused() {
    let mut wire = response();
    for category in ["standardCommission", "specialCommission", "taxCommission"] {
        for field in ["maker", "taker", "buyer", "seller"] {
            wire[category][field] = json!("0");
        }
        wire[category]["futureField"] = json!("ignored");
    }
    wire["futureField"] = json!({"nested":true});
    let schedule = parse(&wire.to_string()).unwrap();
    assert_eq!(schedule.maker_rate, Decimal::ZERO);
    assert_eq!(schedule.taker_rate, Decimal::ZERO);
    assert_eq!(schedule.discounted_maker_rate, Decimal::ZERO);
    assert_eq!(schedule.discounted_taker_rate, Decimal::ZERO);
}

#[test]
fn positional_json_arrays_are_not_commission_records() {
    let mut wire = response();
    wire["standardCommission"] = json!(["0.001", "0.002", "0.0001", "0.0003"]);
    assert!(parse(&wire.to_string()).is_err());
    let mut wire = response();
    wire["discount"] = json!([true, true, "BNB", "0.75"]);
    assert!(parse(&wire.to_string()).is_err());
    let wire = response();
    let positional = json!([
        wire["symbol"],
        wire["standardCommission"],
        wire["specialCommission"],
        wire["taxCommission"],
        wire["discount"]
    ]);
    assert!(parse(&positional.to_string()).is_err());
}

#[test]
fn null_discount_asset_with_zero_discount_is_treated_as_no_discount() {
    let mut wire = response();
    wire["discount"] = json!({
        "enabledForAccount": true,
        "enabledForSymbol": true,
        "discountAsset": null,
        "discount": "0.00000000"
    });
    let schedule = parse(&wire.to_string()).unwrap();
    assert_eq!(schedule.discount_asset, None);
    assert_eq!(schedule.discounted_maker_rate, schedule.maker_rate);
    assert_eq!(schedule.discounted_taker_rate, schedule.taker_rate);
}
