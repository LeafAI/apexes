use super::*;
use apexes_core::{MarketType, Venue};
use chrono::TimeDelta;
use rust_decimal_macros::dec;
use serde_json::{Value, json};

fn instrument(product: AssetClass) -> Instrument {
    Instrument::new(
        "BTCUSDT",
        MarketType::Crypto,
        Venue::Binance,
        product,
        Some("BTC".into()),
        Some("USDT".into()),
        dec!(0.1),
        dec!(0.001),
        Decimal::ONE,
    )
    .unwrap()
}

fn fixture(product: AssetClass) -> Value {
    let mut row = json!({
        "symbol": "BTCUSDT", "status": "TRADING", "baseAsset": "BTC", "quoteAsset": "USDT",
        "filters": [
            {"filterType":"PRICE_FILTER", "tickSize":"0.10000000"},
            {"filterType":"LOT_SIZE", "stepSize":"0.00100000", "minQty":"0.001", "maxQty":"20"},
            {"filterType":"MARKET_LOT_SIZE", "stepSize":"0"},
            {"filterType":"NEW_FILTER", "arbitrary": true}
        ],
    });
    if product == AssetClass::Spot {
        row["isSpotTradingAllowed"] = json!(true);
    } else {
        row["pair"] = json!("BTCUSDT");
        row["contractType"] = json!("PERPETUAL");
        row["marginAsset"] = json!("USDT");
    }
    json!({"symbols": [row]})
}

fn compare(
    value: &Value,
    i: &Instrument,
    quantity: Decimal,
) -> Result<CurrentContextRules, ContextRuleError> {
    let now = Utc::now();
    compare_current_context_rules(&serde_json::to_vec(value).unwrap(), i, quantity, now, now)
}

#[test]
fn exact_selected_product_sources_and_bytes() {
    for product in [AssetClass::Spot, AssetClass::Perpetual] {
        let i = instrument(product);
        let raw = serde_json::to_vec(&fixture(product)).unwrap();
        let now = Utc::now();
        let evidence = compare_current_context_rules(&raw, &i, dec!(0.001), now, now).unwrap();
        assert_eq!(
            evidence.payload_sha256,
            format!("{:x}", Sha256::digest(&raw))
        );
        assert_eq!(evidence.source, source(&i).unwrap());
        assert_eq!(evidence.asset_class, product);
        assert_eq!(evidence.price_tick, "0.1");
        assert_eq!(evidence.quantity_step, "0.001");
        assert!(evidence.fresh_at(now + TimeDelta::seconds(60)));
        assert!(!evidence.fresh_at(now + TimeDelta::seconds(60) + TimeDelta::nanoseconds(1)));
        assert!(!evidence.fresh_at(now - TimeDelta::nanoseconds(1)));
    }
}

#[test]
fn product_pair_status_and_permissions_are_not_inferred() {
    let spot = instrument(AssetClass::Spot);
    let future = instrument(AssetClass::Perpetual);
    assert!(compare(&fixture(AssetClass::Spot), &future, dec!(1)).is_err());
    assert!(compare(&fixture(AssetClass::Perpetual), &spot, dec!(1)).is_err());
    for (key, bad) in [
        ("symbol", json!("ETHUSDT")),
        ("baseAsset", json!("ETH")),
        ("quoteAsset", json!("USDC")),
        ("status", json!("BREAK")),
        ("isSpotTradingAllowed", json!(false)),
        ("isSpotTradingAllowed", Value::Null),
    ] {
        let mut f = fixture(AssetClass::Spot);
        f["symbols"][0][key] = bad;
        assert!(compare(&f, &spot, dec!(1)).is_err(), "{key}");
    }
    for (key, bad) in [
        ("pair", json!("ETHUSDT")),
        ("contractType", json!("CURRENT_QUARTER")),
        ("marginAsset", json!("BTC")),
        ("status", json!("PENDING_TRADING")),
    ] {
        let mut f = fixture(AssetClass::Perpetual);
        f["symbols"][0][key] = bad;
        assert!(compare(&f, &future, dec!(1)).is_err(), "{key}");
    }
}

#[test]
fn exact_decimal_grid_and_bounds() {
    let i = instrument(AssetClass::Spot);
    let f = fixture(AssetClass::Spot);
    for q in [dec!(0), dec!(0.0001), dec!(1.0001), dec!(20.001)] {
        assert_eq!(compare(&f, &i, q), Err(ContextRuleError::Mismatch));
    }
    assert!(compare(&f, &i, dec!(20)).is_ok());
    let mut changed = i.clone();
    changed.tick_size = dec!(0.01);
    assert_eq!(
        compare(&f, &changed, dec!(1)),
        Err(ContextRuleError::Mismatch)
    );
    changed = i.clone();
    changed.lot_size = dec!(0.0001);
    assert_eq!(
        compare(&f, &changed, dec!(1)),
        Err(ContextRuleError::Mismatch)
    );
    for bad in [
        "0",
        "-0.1",
        "1e-1",
        ".1",
        "0.1.",
        "0.00000000000000000000000000001",
    ] {
        let mut f = f.clone();
        f["symbols"][0]["filters"][0]["tickSize"] = json!(bad);
        assert_eq!(compare(&f, &i, dec!(1)), Err(ContextRuleError::Metadata));
    }
}

#[test]
fn duplicate_symbols_filters_and_fields_refused() {
    let i = instrument(AssetClass::Spot);
    let mut f = fixture(AssetClass::Spot);
    let row = f["symbols"][0].clone();
    f["symbols"].as_array_mut().unwrap().push(row);
    assert_eq!(compare(&f, &i, dec!(1)), Err(ContextRuleError::Metadata));
    for index in [0, 1] {
        let mut f = fixture(AssetClass::Spot);
        let duplicate = f["symbols"][0]["filters"][index].clone();
        f["symbols"][0]["filters"]
            .as_array_mut()
            .unwrap()
            .push(duplicate);
        assert_eq!(compare(&f, &i, dec!(1)), Err(ContextRuleError::Metadata));
    }
    let f = fixture(AssetClass::Spot);
    let raw = serde_json::to_string(&f).unwrap().replace(
        "\"tickSize\":\"0.10000000\"",
        "\"tickSize\":\"0.10000000\",\"tickSize\":\"0.1\"",
    );
    let now = Utc::now();
    assert_eq!(
        compare_current_context_rules(raw.as_bytes(), &i, dec!(1), now, now),
        Err(ContextRuleError::Metadata)
    );
}

#[test]
fn missing_malformed_or_disabled_required_metadata_fails_closed() {
    let i = instrument(AssetClass::Spot);
    for key in ["minQty", "maxQty", "stepSize"] {
        let mut f = fixture(AssetClass::Spot);
        f["symbols"][0]["filters"][1]
            .as_object_mut()
            .unwrap()
            .remove(key);
        assert!(compare(&f, &i, dec!(1)).is_err());
    }
    let mut f = fixture(AssetClass::Spot);
    f["symbols"][0]["filters"][1]["minQty"] = json!("0.0015");
    assert_eq!(compare(&f, &i, dec!(1)), Err(ContextRuleError::Metadata));
    let mut f = fixture(AssetClass::Spot);
    f["symbols"][0]["filters"][1]["maxQty"] = json!("0.0001");
    assert_eq!(compare(&f, &i, dec!(1)), Err(ContextRuleError::Metadata));
    let now = Utc::now();
    assert_eq!(
        compare_current_context_rules(b"{}", &i, dec!(1), now, now),
        Err(ContextRuleError::Metadata)
    );
    assert_eq!(
        compare_current_context_rules(
            &vec![b' '; MAX_CONTEXT_RULE_BYTES + 1],
            &i,
            dec!(1),
            now,
            now
        ),
        Err(ContextRuleError::Capacity)
    );
}

#[test]
fn acquisition_interval_cannot_be_reversed_or_extended() {
    let i = instrument(AssetClass::Perpetual);
    let raw = serde_json::to_vec(&fixture(AssetClass::Perpetual)).unwrap();
    let now = Utc::now();
    for end in [
        now - TimeDelta::nanoseconds(1),
        now + TimeDelta::seconds(10) + TimeDelta::nanoseconds(1),
    ] {
        assert_eq!(
            compare_current_context_rules(&raw, &i, dec!(1), now, end),
            Err(ContextRuleError::Time)
        );
    }
}
