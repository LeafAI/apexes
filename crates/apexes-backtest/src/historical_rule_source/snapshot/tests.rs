use super::*;
use serde_json::{Value, json};

const SELECTION: &[u8] =
    include_bytes!("../../../../../docs/evidence/f0403-wayback-btcusdt-20230129/selection.json");
const CDX: &[u8] =
    include_bytes!("../../../../../docs/evidence/f0403-wayback-btcusdt-20230129/cdx.json");
const RESPONSE: &[u8] = include_bytes!(
    "../../../../../docs/evidence/f0403-wayback-btcusdt-20230129/exchange-info.json"
);
const PIN: &str = "8f16508fc37b70a3cacf2c72528b7761ccfea9bd90bef8676025cc71ff6e9dac";

fn selection() -> Value {
    serde_json::from_slice(SELECTION).unwrap()
}

fn index() -> Value {
    serde_json::from_slice(CDX).unwrap()
}

fn response() -> Value {
    serde_json::from_slice(RESPONSE).unwrap()
}

fn raw(value: &Value) -> Vec<u8> {
    serde_json::to_vec(value).unwrap()
}

// Deliberately re-pin attacker-controlled inputs to exercise the semantic
// predicates separately from the outer selection and byte pins.
fn repinned(
    mut selection: Value,
    index: &[u8],
    body: &[u8],
) -> Result<HistoricalSpotSnapshotReview, String> {
    selection["cdx_sha256"] = json!(sha(index));
    selection["response_sha256"] = json!(sha(body));
    let selected = raw(&selection);
    verify_wayback_spot_snapshot(&selected, &sha(&selected), index, body)
}

fn repinned_body(body: &[u8]) -> Result<HistoricalSpotSnapshotReview, String> {
    let mut cdx = index();
    cdx[1][4] = json!(cdx_digest(body));
    repinned(selection(), &raw(&cdx), body)
}

#[test]
fn actual_independently_archived_2023_btcusdt_capture_matches_all_five_rules() {
    let result = verify_wayback_spot_snapshot(SELECTION, PIN, CDX, RESPONSE).unwrap();
    assert_eq!(
        result.archive_capture_at.to_rfc3339(),
        "2023-01-29T11:56:48+00:00"
    );
    assert_eq!(
        result.archive_payload_sha1_base32,
        "EZMZ62WCFBYILLACBJZUTD6H23P5BJOC"
    );
    assert_eq!(
        result.cdx_sha256,
        "fd2a263a5386a8e8d75ad28835c0fe0cc725bb0ec24db21298c572f5c31271cd"
    );
    assert_eq!(
        result.response_sha256,
        "723a94d5bfea7e4e85ebf976be1dd9b80a68c26d44cd030b0049266bb4fd2616"
    );
    assert_eq!(result.selected_rule.symbol, "BTCUSDT");
    assert_eq!(result.selected_rule.base_asset, "BTC");
    assert_eq!(result.selected_rule.quote_asset, "USDT");
    assert_eq!(result.selected_rule.minimum_notional_filter, "MIN_NOTIONAL");
    let expected: Selection = serde_json::from_slice(SELECTION).unwrap();
    assert_eq!(result.selected_rule.rules, expected.rules);
    assert!(result.archive_record_matches_payload);
    assert!(result.selected_modeled_rules_match);
    assert!(!result.archive_origin_independently_authenticated);
    assert!(!result.publication_time_authenticated);
    assert!(!result.effective_interval_continuity_verified);
    assert!(!result.full_venue_rules_verified);
    assert!(!result.event_coverage_verified);
    assert!(!result.replay_authorized);
    assert!(!result.trading_authorization);
    let json = serde_json::to_value(result).unwrap();
    for field in [
        "published_at",
        "effective_from",
        "effective_until_exclusive",
        "historical_rule_sha256",
    ] {
        assert!(json.get(field).is_none(), "{field}");
    }
}

#[test]
fn independent_pins_and_bounds_reject_changed_bytes_before_review() {
    assert!(verify_wayback_spot_snapshot(SELECTION, &"0".repeat(64), CDX, RESPONSE).is_err());
    for (selected, index, body) in [
        ([SELECTION, b" "].concat(), CDX.to_vec(), RESPONSE.to_vec()),
        (SELECTION.to_vec(), [CDX, b" "].concat(), RESPONSE.to_vec()),
        (SELECTION.to_vec(), CDX.to_vec(), [RESPONSE, b" "].concat()),
        (vec![], CDX.to_vec(), RESPONSE.to_vec()),
        (SELECTION.to_vec(), vec![], RESPONSE.to_vec()),
        (SELECTION.to_vec(), CDX.to_vec(), vec![]),
        (
            vec![b' '; MAX_SNAPSHOT_SELECTION + 1],
            CDX.to_vec(),
            RESPONSE.to_vec(),
        ),
        (
            SELECTION.to_vec(),
            vec![b' '; MAX_CDX_BYTES + 1],
            RESPONSE.to_vec(),
        ),
        (
            SELECTION.to_vec(),
            CDX.to_vec(),
            vec![b' '; MAX_SNAPSHOT_BODY + 1],
        ),
    ] {
        assert!(verify_wayback_spot_snapshot(&selected, PIN, &index, &body).is_err());
    }
}

#[test]
fn independent_cdx_payload_digest_rejects_even_repinned_body() {
    let mut body = response();
    body["serverTime"] = json!(1);
    assert!(repinned(selection(), CDX, &raw(&body)).is_err());
    // If both archive and body are replaced and explicitly repinned,
    // the verifier checks only their consistency; no authenticity claim.
    let review = repinned_body(&raw(&body)).unwrap();
    assert!(!review.archive_origin_independently_authenticated);
    assert!(!review.publication_time_authenticated);
}

#[test]
fn cdx_record_is_exact_timestamp_url_success_type_and_digest() {
    for (column, value) in [
        (0, "20230129115649"),
        (
            1,
            "http://api.binance.com/api/v3/exchangeInfo?symbol=BTCUSDT",
        ),
        (
            1,
            "https://api.binance.com/api/v3/exchangeInfo?symbol=ETHUSDT",
        ),
        (1, "https://api.binance.com/api/v3/exchangeInfo"),
        (
            1,
            "https://api.binance.com/api/v3/exchangeInfo?symbol=BTCUSDT&other=1",
        ),
        (2, "302"),
        (2, "451"),
        (3, "text/html"),
        (4, "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"),
        (4, "ezmz62wcfbyillacbjzutd6h23p5bjoc"),
    ] {
        let mut cdx = index();
        cdx[1][column] = json!(value);
        assert!(
            repinned(selection(), &raw(&cdx), RESPONSE).is_err(),
            "{column} {value}"
        );
    }
    for bad in [
        json!([]),
        json!([index()[0].clone()]),
        json!([index()[0].clone(), index()[1].clone(), index()[1].clone()]),
        json!([index()[0].clone(), ["20230129115648"]]),
        json!([
            ["other", "original", "statuscode", "mimetype", "digest"],
            index()[1].clone()
        ]),
        json!({"timestamp":"20230129115648"}),
    ] {
        assert!(repinned(selection(), &raw(&bad), RESPONSE).is_err());
    }
}

#[test]
fn invalid_capture_and_extra_policy_claims_are_refused() {
    for value in [
        "20230230115648",
        "2023012911566",
        "20230129115648Z",
        "202301291156480",
        "20230129115699",
    ] {
        let mut sel = selection();
        sel["capture_timestamp"] = json!(value);
        let mut cdx = index();
        cdx[1][0] = json!(value);
        assert!(repinned(sel, &raw(&cdx), RESPONSE).is_err(), "{value}");
    }
    for (field, value) in [
        ("schema_version", json!(2)),
        ("kind", json!("historical_rule_policy")),
        ("published_at", json!("2023-01-29T11:56:48Z")),
        ("effective_from", json!("2023-01-29T11:56:48Z")),
        ("effective_until_exclusive", json!("2023-01-30T00:00:00Z")),
        ("replay_authorized", json!(true)),
    ] {
        let mut sel = selection();
        sel[field] = value;
        assert!(repinned(sel, CDX, RESPONSE).is_err(), "{field}");
    }
}

#[test]
fn independent_scope_and_positive_rule_grid_required() {
    for (field, value) in [
        ("asset_class", json!("Perpetual")),
        ("venue", json!("Other")),
        ("market_type", json!("Equity")),
        ("symbol", json!("ETHUSDT")),
        ("base_currency", json!("ETH")),
        ("quote_currency", json!("USDC")),
        ("tick_size", json!("0.1")),
        ("lot_size", json!("0.001")),
        ("multiplier", json!("2")),
    ] {
        let mut sel = selection();
        sel["instrument"][field] = value;
        assert!(repinned(sel, CDX, RESPONSE).is_err(), "{field}");
    }
    for (field, value) in [
        ("price_tick", "0"),
        ("quantity_step", "0"),
        ("min_quantity", "0"),
        ("max_quantity", "0"),
        ("min_notional", "0"),
        ("min_quantity", "0.000011"),
        ("max_quantity", "9000.000001"),
        ("min_quantity", "10000"),
        ("min_notional", "11"),
    ] {
        let mut sel = selection();
        sel["rules"][field] = json!(value);
        assert!(repinned(sel, CDX, RESPONSE).is_err(), "{field} {value}");
    }
}

#[test]
fn archived_response_scope_and_eligibility_fail_closed() {
    for (key, value) in [
        ("symbol", json!("ETHUSDT")),
        ("baseAsset", json!("ETH")),
        ("quoteAsset", json!("USDC")),
        ("status", json!("BREAK")),
        ("isSpotTradingAllowed", json!(false)),
        ("orderTypes", json!(["MARKET"])),
        ("orderTypes", json!(["LIMIT", "LIMIT"])),
    ] {
        let mut body = response();
        body["symbols"][0][key] = value;
        assert!(repinned_body(&raw(&body)).is_err(), "{key}");
    }
    let mut body = response();
    let row = body["symbols"][0].clone();
    body["symbols"] = json!([row.clone(), row]);
    assert!(repinned_body(&raw(&body)).is_err());
    body["symbols"] = json!([]);
    assert!(repinned_body(&raw(&body)).is_err());
}

#[test]
fn all_five_actual_rule_fields_are_required_even_if_new_bytes_are_repinned() {
    for (kind, field, value) in [
        ("PRICE_FILTER", "tickSize", "0.1"),
        ("LOT_SIZE", "stepSize", "0.001"),
        ("LOT_SIZE", "minQty", "0.001"),
        ("LOT_SIZE", "maxQty", "8000"),
        ("MIN_NOTIONAL", "minNotional", "5"),
        ("MIN_NOTIONAL", "minNotional", "NaN"),
        ("MIN_NOTIONAL", "minNotional", "0"),
    ] {
        let mut body = response();
        let filters = body["symbols"][0]["filters"].as_array_mut().unwrap();
        filters
            .iter_mut()
            .find(|f| f["filterType"] == kind)
            .unwrap()[field] = json!(value);
        assert!(
            repinned_body(&raw(&body)).is_err(),
            "{kind} {field} {value}"
        );
    }
    for kind in ["PRICE_FILTER", "LOT_SIZE", "MIN_NOTIONAL"] {
        let mut body = response();
        let filters = body["symbols"][0]["filters"].as_array_mut().unwrap();
        let row = filters
            .iter()
            .find(|f| f["filterType"] == kind)
            .unwrap()
            .clone();
        filters.push(row);
        assert!(repinned_body(&raw(&body)).is_err(), "duplicate {kind}");
        let filters = body["symbols"][0]["filters"].as_array_mut().unwrap();
        filters.retain(|f| f["filterType"] != kind);
        assert!(repinned_body(&raw(&body)).is_err(), "missing {kind}");
    }
}

#[test]
fn truncated_and_duplicate_json_rejected_even_when_digest_matches() {
    let duplicate = String::from_utf8(RESPONSE.to_vec()).unwrap().replace(
        "\"symbol\":\"BTCUSDT\"",
        "\"symbol\":\"BTCUSDT\",\"symbol\":\"BTCUSDT\"",
    );
    assert_ne!(duplicate.as_bytes(), RESPONSE);
    assert!(repinned_body(duplicate.as_bytes()).is_err());
    assert!(repinned_body(&RESPONSE[..RESPONSE.len() - 4]).is_err());
    assert!(repinned_body(b"<!doctype html>archive error").is_err());
}

#[test]
fn base32_matches_known_archive_and_standard_sha1_digest() {
    assert_eq!(cdx_digest(RESPONSE), "EZMZ62WCFBYILLACBJZUTD6H23P5BJOC");
    assert_eq!(cdx_digest(b""), "3I42H3S6NNFQ2MSVX7XZKYAYSCX5QBYJ");
    assert_eq!(cdx_digest(b"abc"), "VGMT4NSHA2AWVOR6EVYXQUGCNSONBWE5");
}
