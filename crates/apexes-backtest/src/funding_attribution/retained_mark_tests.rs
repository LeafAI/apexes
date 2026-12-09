use super::*;
use chrono::TimeDelta;
use rust_decimal_macros::dec;

fn evidence() -> FundingRateObservationEvidence {
    let event_time = DateTime::from_timestamp(1_800_000_000, 0).unwrap();
    let next_funding_time = event_time + TimeDelta::seconds(60);
    let payload=serde_json::json!({
        "stream":"btcusdt@markPrice@1s",
        "data":{"e":"markPriceUpdate","E":event_time.timestamp_millis(),"s":"BTCUSDT","p":"65012.3400","r":"-0.0001000","T":next_funding_time.timestamp_millis()}
    }).to_string();
    FundingRateObservationEvidence {
        symbol: "BTCUSDT".into(),
        venue: Venue::Binance,
        event_time,
        received_at: event_time + TimeDelta::milliseconds(50),
        next_funding_time,
        mark_price: dec!(65012.34),
        rate: dec!(-0.0001),
        source_id: BINANCE_USDM_MARK_SOURCE.into(),
        source_payload_sha256: format!("{:x}", sha2::Sha256::digest(payload.as_bytes())),
        source_payload: payload,
    }
}

fn replace(
    e: &FundingRateObservationEvidence,
    old: &str,
    new: &str,
) -> FundingRateObservationEvidence {
    let mut changed = e.clone();
    changed.source_payload = changed.source_payload.replacen(old, new, 1);
    assert_ne!(changed.source_payload, e.source_payload);
    changed.source_payload_sha256 = format!(
        "{:x}",
        sha2::Sha256::digest(changed.source_payload.as_bytes())
    );
    changed
}

#[test]
fn archive_round_trip_preserves_original_bytes_and_exact_scope() {
    let e = evidence();
    let scope = [(Venue::Binance, "BTCUSDT".into())];
    assert!(e.validate(Some(&scope)).is_ok());
    let bytes = serde_json::to_vec(&e).unwrap();
    let decoded: FundingRateObservationEvidence = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(decoded, e);
    assert!(decoded.validate(Some(&scope)).is_ok());
    assert!(
        e.validate(Some(&[(Venue::Binance, "ETHUSDT".into())]))
            .is_err()
    );
    assert!(e.validate(Some(&[(Venue::Okx, "BTCUSDT".into())])).is_err());
    assert!(e.validate(Some(&[])).is_err());
}

#[test]
fn recomputed_digest_cannot_authorize_duplicate_relevant_fields() {
    let e = evidence();
    let value: serde_json::Value = serde_json::from_str(&e.source_payload).unwrap();
    for key in ["stream", "data", "e", "E", "s", "p", "r", "T"] {
        let selected = if key == "stream" || key == "data" {
            &value[key]
        } else {
            &value["data"][key]
        };
        let needle = format!("\"{key}\":{selected}");
        let malformed = replace(&e, &needle, &format!("{needle},{needle}"));
        assert!(malformed.validate(None).is_err(), "{key}");
        let mut report = FundingReport::new(None);
        assert!(report.record_rate_observation(malformed).is_err());
        assert!(report.rate_observations.is_empty());
    }
}

#[test]
fn exact_plain_decimal_validation_is_shared_with_strategy() {
    let e = evidence();
    for (old, new) in [
        ("65012.3400", "65012.34000000000000000000000000001"),
        ("65012.3400", "65_012.3400"),
        ("65012.3400", "+65012.3400"),
        ("-0.0001000", "-0.00010000000000000000000000001"),
        ("-0.0001000", "-1e-4"),
    ] {
        assert!(replace(&e, old, new).validate(None).is_err(), "{new}");
    }
    let normalized = replace(&e, "65012.3400", "65012.34");
    assert!(normalized.validate(None).is_ok());
    let mut zero = replace(&e, "-0.0001000", "-0.0000");
    zero.rate = Decimal::ZERO;
    assert!(zero.validate(None).is_ok());
}

#[test]
fn source_scope_receipt_and_semantic_identity_cannot_be_relabelled() {
    let e = evidence();
    let mut variants = Vec::new();
    let mut changed = e.clone();
    changed.received_at = e.event_time - TimeDelta::nanoseconds(1);
    variants.push(changed);
    let mut changed = e.clone();
    changed.rate = dec!(0.0001);
    variants.push(changed);
    let mut changed = e.clone();
    changed.mark_price = dec!(65012.35);
    variants.push(changed);
    let mut changed = e.clone();
    changed.symbol = "ETHUSDT".into();
    variants.push(changed);
    let mut changed = e.clone();
    changed.venue = Venue::Okx;
    variants.push(changed);
    let mut changed = e.clone();
    changed.source_id = "arbitrary".into();
    variants.push(changed);
    let mut changed = e.clone();
    changed.event_time += TimeDelta::milliseconds(1);
    variants.push(changed);
    let mut changed = e.clone();
    changed.next_funding_time += TimeDelta::seconds(1);
    variants.push(changed);
    let mut changed = e.clone();
    changed.source_payload_sha256 = "0".repeat(64);
    variants.push(changed);
    for variant in variants {
        assert!(variant.validate(None).is_err());
    }
    // Archive receipt may be delayed; unlike the live estimate it need
    // not be within the five-second decision budget or before settlement.
    let mut delayed = e.clone();
    delayed.received_at = e.next_funding_time + TimeDelta::seconds(1);
    assert!(delayed.validate(None).is_ok());
    let mut equal = e.clone();
    equal.received_at = e.event_time;
    assert!(equal.validate(None).is_ok());
}

#[test]
fn archive_validates_before_deduplicating_equal_rates() {
    let e = evidence();
    let mut report = FundingReport::new(None);
    report.record_rate_observation(e.clone()).unwrap();
    assert_eq!(report.rate_observations, vec![e.clone()]);
    let malformed = replace(
        &e,
        "\"r\":\"-0.0001000\"",
        "\"r\":\"-0.0001000\",\"r\":\"-0.0001000\"",
    );
    assert!(report.record_rate_observation(malformed).is_err());
    assert_eq!(report.rate_observations, vec![e.clone()]);
    report.record_rate_observation(e.clone()).unwrap();
    assert_eq!(report.rate_observations, vec![e]);
}
