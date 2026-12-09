use super::tests::{at, instrument, rebind, update};
use super::*;
use rust_decimal_macros::dec;
use serde_json::{Value, json};

fn admitted(mark: &MarkPriceUpdate) -> Option<NextFundingContext> {
    NextFundingContext::from_live_mark(mark, &instrument(), at())
}

fn payload(mark: &MarkPriceUpdate) -> Value {
    serde_json::from_str(&mark.funding.as_ref().unwrap().source_payload).unwrap()
}

fn replace_payload(mark: &mut MarkPriceUpdate, raw: String) {
    let funding = mark.funding.as_mut().unwrap();
    funding.source_payload_sha256 = format!("{:x}", Sha256::digest(raw.as_bytes()));
    funding.source_payload = raw;
}

#[test]
fn named_envelope_and_nested_mark_are_required_despite_valid_digest() {
    let original = update(dec!(0.001));
    let raw = payload(&original);
    let data = &raw["data"];
    let positional = json!([
        data["e"], data["E"], data["s"], data["p"], data["r"], data["T"]
    ]);
    for malformed in [
        json!([raw["stream"], data]),
        json!({"stream": raw["stream"], "data": positional}),
        json!([raw["stream"], positional]),
        json!({"stream": raw["stream"], "data": null}),
        json!({"stream": raw["stream"], "data": "not a mark"}),
        json!({"stream": raw["stream"], "data": []}),
    ] {
        let mut mark = original.clone();
        replace_payload(&mut mark, malformed.to_string());
        assert!(admitted(&mark).is_none(), "{malformed}");
    }
    assert!(admitted(&original).is_some());
}

#[test]
fn every_relevant_duplicate_field_refuses_even_when_values_match() {
    let original = update(dec!(0.001));
    let raw = original.funding.as_ref().unwrap().source_payload.clone();
    let value = payload(&original);
    for key in ["stream", "data", "e", "E", "s", "p", "r", "T"] {
        let field = if key == "stream" || key == "data" {
            &value[key]
        } else {
            &value["data"][key]
        };
        let needle = format!("\"{key}\":");
        let replacement = format!("\"{key}\":{field},\"{key}\":");
        let duplicate = raw.replacen(&needle, &replacement, 1);
        assert_ne!(duplicate, raw);
        let mut mark = original.clone();
        replace_payload(&mut mark, duplicate);
        assert!(admitted(&mark).is_none(), "{key}");
    }
}

#[test]
fn equivalent_but_non_plain_or_rounded_prices_do_not_qualify() {
    let original = update(dec!(0.001));
    for malformed in [
        "1_000",
        "+1000",
        "1000.",
        "1000e0",
        "1e3",
        " 1000",
        "1000.000000000000000000000000000001",
        "1000.00000000000000000000000000001",
        "-1000",
        "1000\n",
    ] {
        let mut mark = original.clone();
        let mut raw = payload(&mark);
        raw["data"]["p"] = json!(malformed);
        replace_payload(&mut mark, raw.to_string());
        assert!(admitted(&mark).is_none(), "{malformed}");
    }
    let mut mark = original.clone();
    let mut raw = payload(&mark);
    raw["data"]["p"] = json!("1000.00000000");
    replace_payload(&mut mark, raw.to_string());
    assert!(admitted(&mark).is_some());
}

#[test]
fn overprecision_and_alternate_rate_encodings_are_not_zero_or_exact_rate() {
    for (rate, malformed) in [
        (dec!(0), "0.000000000000000000000000000001"),
        (dec!(0), "-0.000000000000000000000000000001"),
        (dec!(0), "+0"),
        (dec!(0.001), ".001"),
        (dec!(0.001), "1e-3"),
        (dec!(0.001), "0.001000000000000000000000000001"),
        (dec!(-0.001), "-0.001000000000000000000000000001"),
        (dec!(-0.001), "-.001"),
        (dec!(0.001), "0.0_01"),
        (dec!(0.001), "0.001 "),
    ] {
        let mut mark = update(rate);
        let mut raw = payload(&mark);
        raw["data"]["r"] = json!(malformed);
        replace_payload(&mut mark, raw.to_string());
        assert!(admitted(&mark).is_none(), "{malformed}");
    }
    for (rate, valid) in [
        (dec!(0), "-0.00000000"),
        (dec!(-0.001), "-0.00100000"),
        (dec!(0.001), "0.00100000"),
    ] {
        let mut mark = update(rate);
        let mut raw = payload(&mark);
        raw["data"]["r"] = json!(valid);
        replace_payload(&mut mark, raw.to_string());
        assert_eq!(admitted(&mark).unwrap().rate(), rate);
    }
}

#[test]
fn required_fields_have_exact_wire_types_and_unknown_venue_fields_remain_allowed() {
    let original = update(dec!(0.001));
    for (field, invalid) in [
        ("p", json!(1000)),
        ("r", json!(0.001)),
        (
            "E",
            json!(original.timestamp.timestamp_millis().to_string()),
        ),
        (
            "T",
            json!(
                original
                    .funding
                    .as_ref()
                    .unwrap()
                    .next_funding_time
                    .timestamp_millis() as f64
            ),
        ),
        ("s", json!(null)),
        ("e", json!(["markPriceUpdate"])),
    ] {
        let mut mark = original.clone();
        let mut raw = payload(&mark);
        raw["data"][field] = invalid;
        replace_payload(&mut mark, raw.to_string());
        assert!(admitted(&mark).is_none(), "{field}");
    }
    for field in ["e", "E", "s", "p", "r", "T"] {
        let mut mark = original.clone();
        let mut raw = payload(&mark);
        raw["data"].as_object_mut().unwrap().remove(field);
        replace_payload(&mut mark, raw.to_string());
        assert!(admitted(&mark).is_none(), "{field}");
    }
    let mut mark = original.clone();
    let mut raw = payload(&mark);
    raw["data"]["i"] = json!("1000.1");
    raw["data"]["P"] = json!("1000.2");
    raw["extension"] = json!({"future":true});
    replace_payload(&mut mark, raw.to_string());
    assert!(admitted(&mark).is_some());
}

#[test]
fn detached_prospective_payment_refuses_nonzero_rounded_values() {
    let tiny = Decimal::new(1, 28);
    for rate in [dec!(0.5), dec!(-0.5), Decimal::ZERO] {
        let mut mark = update(rate);
        mark.mark_price = dec!(1.5);
        rebind(&mut mark);
        let context = admitted(&mark).unwrap();
        for quantity in [tiny, -tiny] {
            assert!(context.estimate_payment(quantity).is_none());
        }
    }
    let mut mark = update(dec!(0.5));
    mark.mark_price = dec!(3);
    rebind(&mut mark);
    let context = admitted(&mark).unwrap();
    assert!(context.estimate_payment(tiny).is_none());
    assert_eq!(
        context.estimate_payment(tiny * dec!(2)),
        Some(tiny * dec!(3))
    );
}

#[test]
fn rate_bps_preserves_exact_sign_and_known_zero() {
    for rate in [
        Decimal::new(1, 28),
        -Decimal::new(1, 28),
        Decimal::ZERO,
        Decimal::ONE,
        -Decimal::ONE,
    ] {
        let mark = update(rate);
        let context = admitted(&mark).unwrap();
        assert_eq!(context.rate_bps(), Some(rate * dec!(10000)));
    }
}
