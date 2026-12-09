use super::*;
use crate::historical_rule_evidence::HistoricalRuleEvidence;
use apexes_core::{AssetClass, MarketType, Venue};
use chrono::{TimeDelta, TimeZone};
use rust_decimal_macros::dec;
use serde_json::{Value, json};

struct Fixture {
    selection: HistoricalRuleSelection,
    declaration: ArchivedSpotRuleSource,
    response: Value,
}

impl Fixture {
    fn new() -> Self {
        let start = Utc.with_ymd_and_hms(2026, 1, 1, 0, 0, 0).unwrap();
        let instruments: Vec<_> = [("BTC", "USDT"), ("ETH", "USDC")]
            .into_iter()
            .map(|(base, quote)| {
                Instrument::new(
                    &format!("{base}{quote}"),
                    MarketType::Crypto,
                    Venue::Binance,
                    AssetClass::Spot,
                    Some(base.into()),
                    Some(quote.into()),
                    dec!(0.01),
                    dec!(0.001),
                    Decimal::ONE,
                )
                .unwrap()
            })
            .collect();
        let rules = instruments
            .iter()
            .map(|i| {
                (
                    i.symbol.clone(),
                    SymbolRules {
                        quantity_step: dec!(0.001),
                        min_quantity: dec!(0.001),
                        max_quantity: dec!(100),
                        price_tick: dec!(0.01),
                        min_notional: dec!(5),
                    },
                )
            })
            .collect();
        let evidence = HistoricalRuleEvidence {
            source_id: "independently-retained-fixture".into(),
            published_at: start - TimeDelta::seconds(2),
            effective_from: start,
            effective_until_exclusive: start + TimeDelta::days(1),
            execution: SimulatedExecution::BoundedSpotIoc {
                rules,
                max_reference_age_ms: 1000,
            },
            instrument_scope: None,
        }
        .bind_instrument_scope(&instruments)
        .unwrap();
        let selection = HistoricalRuleSelection {
            expected_sha256: evidence
                .selected_sha256(&instruments, &evidence.execution)
                .unwrap(),
            evidence,
        };
        let declaration = ArchivedSpotRuleSource {
            schema_version: 1,
            kind: "binance_spot_archived_exchange_info".into(),
            network: "mainnet".into(),
            endpoint: "/api/v3/exchangeInfo".into(),
            source_id: selection.evidence.source_id.clone(),
            captured_at: start - TimeDelta::seconds(1),
            declared_published_at: selection.evidence.published_at,
            declared_effective_from: start,
            declared_effective_until_exclusive: selection.evidence.effective_until_exclusive,
            historical_rule_sha256: selection.expected_sha256.clone(),
            response_sha256: String::new(),
        };
        let response = json!({"serverTime": 1, "timezone": "UTC", "symbols": [
            symbol("ETH", "USDC", "MIN_NOTIONAL"), symbol("BTC", "USDT", "NOTIONAL"),
            symbol("SOL", "USDT", "NOTIONAL"),
        ]});
        Self {
            selection,
            declaration,
            response,
        }
    }

    fn raw(&self) -> Vec<u8> {
        serde_json::to_vec(&self.response).unwrap()
    }

    fn declare(&self, response: &[u8]) -> Vec<u8> {
        let mut declaration = self.declaration.clone();
        declaration.response_sha256 = sha(response);
        serde_json::to_vec(&declaration).unwrap()
    }

    fn verify_raw(&self, response: &[u8]) -> Result<HistoricalRuleSourceReview, String> {
        let declaration = self.declare(response);
        verify_archived_spot_rules(
            &self.selection,
            &self.selection.expected_sha256,
            &declaration,
            &sha(&declaration),
            response,
        )
    }

    fn review(&self) -> Result<HistoricalRuleSourceReview, String> {
        self.verify_raw(&self.raw())
    }

    fn change(&mut self, declaration: impl FnOnce(&mut ArchivedSpotRuleSource)) {
        declaration(&mut self.declaration);
    }
}

fn symbol(base: &str, quote: &str, notional_filter: &str) -> Value {
    json!({"symbol": format!("{base}{quote}"), "status": "TRADING",
    "baseAsset": base, "quoteAsset": quote, "isSpotTradingAllowed": true,
    "orderTypes": ["LIMIT", "MARKET"],
    "filters": [
       {"filterType": "LOT_SIZE", "minQty": "0.00100000", "maxQty": "100.00000000", "stepSize": "0.00100000"},
       {"filterType": "PRICE_FILTER", "minPrice": "0.01", "maxPrice": "100000", "tickSize": "0.01000000"},
       {"filterType": notional_filter, "minNotional": "5.00000000", "applyToMarket": true},
       {"filterType": "PERCENT_PRICE_BY_SIDE", "bidMultiplierUp": "2"},
    ]})
}

#[test]
fn exact_selected_modeled_subset_and_nonclaims() {
    let fixture = Fixture::new();
    let review = fixture.review().unwrap();
    assert_eq!(review.archive_symbol_count, 3);
    assert_eq!(review.selected_symbols.len(), 2);
    assert_eq!(review.selected_symbols[0].symbol, "BTCUSDT");
    assert_eq!(review.selected_symbols[1].symbol, "ETHUSDC");
    assert_eq!(
        review.selected_symbols[0].minimum_notional_filter,
        "NOTIONAL"
    );
    assert_eq!(
        review.selected_symbols[1].minimum_notional_filter,
        "MIN_NOTIONAL"
    );
    assert_eq!(review.selected_symbols[1].quote_asset, "USDC");
    assert_eq!(review.selected_symbols[0].rules.min_notional, dec!(5));
    assert_eq!(review.response_sha256, sha(&fixture.raw()));
    assert_eq!(
        review.archive_declaration_sha256,
        sha(&fixture.declare(&fixture.raw()))
    );
    assert_eq!(
        review.historical_rule_sha256,
        fixture.selection.expected_sha256
    );
    assert!(review.selected_modeled_rules_match);
    assert!(!review.independent_external_source_authenticated);
    assert!(!review.publication_time_authenticated);
    assert!(!review.effective_interval_continuity_verified);
    assert!(!review.full_venue_rules_verified);
    assert!(!review.event_coverage_verified);
    assert!(!review.trading_authorization);
    assert_eq!(
        serde_json::from_slice::<HistoricalRuleSourceReview>(&serde_json::to_vec(&review).unwrap())
            .unwrap(),
        review
    );
}

#[test]
fn source_declaration_scope_and_causal_bounds_are_strict() {
    let changes: [fn(&mut ArchivedSpotRuleSource); 11] = [
        |d| d.schema_version = 2,
        |d| d.kind = "other".into(),
        |d| d.network = "testnet".into(),
        |d| d.endpoint = "/fapi/v1/exchangeInfo".into(),
        |d| d.source_id = "different".into(),
        |d| d.declared_published_at -= TimeDelta::seconds(1),
        |d| d.declared_effective_from += TimeDelta::seconds(1),
        |d| d.declared_effective_until_exclusive -= TimeDelta::seconds(1),
        |d| d.captured_at = d.declared_published_at - TimeDelta::nanoseconds(1),
        |d| d.captured_at = d.declared_effective_from + TimeDelta::nanoseconds(1),
        |d| d.historical_rule_sha256 = "f".repeat(64),
    ];
    for change in changes {
        let mut f = Fixture::new();
        f.change(change);
        assert!(f.review().is_err());
    }
    for edge in [true, false] {
        let mut f = Fixture::new();
        f.declaration.captured_at = if edge {
            f.declaration.declared_published_at
        } else {
            f.declaration.declared_effective_from
        };
        assert!(f.review().is_ok());
    }
    let mut f = Fixture::new();
    f.response["serverTime"] = json!(999999999999999i64);
    // Deprecated serverTime is never used to claim publication or coverage.
    let review = f.review().unwrap();
    assert!(!review.publication_time_authenticated);
}

#[test]
fn both_independent_pins_and_exact_response_bytes_required() {
    let mut f = Fixture::new();
    let raw = f.raw();
    let declaration = f.declare(&raw);
    let pin = sha(&declaration);
    let rule = f.selection.expected_sha256.clone();
    assert!(
        verify_archived_spot_rules(&f.selection, &rule, &declaration, &"f".repeat(64), &raw)
            .is_err()
    );
    assert!(
        verify_archived_spot_rules(&f.selection, &"f".repeat(64), &declaration, &pin, &raw)
            .is_err()
    );
    let mut altered = raw.clone();
    altered.push(b' ');
    assert!(verify_archived_spot_rules(&f.selection, &rule, &declaration, &pin, &altered).is_err());
    f.selection.expected_sha256 = "f".repeat(64);
    assert!(f.review().is_err());
    let mut f = Fixture::new();
    f.selection.evidence.instrument_scope = None;
    assert!(f.review().is_err());
}

#[test]
fn selected_rule_changes_even_with_new_valid_selection_pin_refuse() {
    let mut f = Fixture::new();
    let SimulatedExecution::BoundedSpotIoc { rules, .. } = &mut f.selection.evidence.execution
    else {
        unreachable!()
    };
    rules.get_mut("BTCUSDT").unwrap().min_notional = dec!(6);
    let scope = f.selection.evidence.instrument_scope.as_ref().unwrap();
    f.selection.expected_sha256 = f
        .selection
        .evidence
        .selected_sha256(scope, &f.selection.evidence.execution)
        .unwrap();
    f.declaration.historical_rule_sha256 = f.selection.expected_sha256.clone();
    assert!(f.review().is_err());
}

#[test]
fn scope_and_eligibility_fail_closed() {
    for (field, changed) in [
        ("baseAsset", json!("BT")),
        ("quoteAsset", json!("USDC")),
        ("status", json!("BREAK")),
        ("isSpotTradingAllowed", json!(false)),
        ("orderTypes", json!(["MARKET"])),
        ("orderTypes", json!(["LIMIT", "LIMIT"])),
        ("symbol", json!("BTCUSD")),
        ("symbol", json!("btcusdt")),
        ("symbol", json!("ETHUSDC")),
    ] {
        let mut f = Fixture::new();
        f.response["symbols"][1][field] = changed;
        assert!(f.review().is_err(), "{field}");
    }
    let mut f = Fixture::new();
    f.response["symbols"].as_array_mut().unwrap().remove(1);
    assert!(f.review().is_err());
    let mut f = Fixture::new();
    let duplicate = f.response["symbols"][2].clone();
    f.response["symbols"]
        .as_array_mut()
        .unwrap()
        .push(duplicate);
    assert!(f.review().is_err());
}

#[test]
fn all_five_modeled_rule_fields_are_required_and_exact() {
    for (index, field) in [
        (0, "stepSize"),
        (0, "minQty"),
        (0, "maxQty"),
        (1, "tickSize"),
        (2, "minNotional"),
    ] {
        for changed in [
            json!("0"),
            json!("9"),
            json!(1),
            json!("1e-3"),
            json!("+1"),
            json!("0.00000000000000000000000000001"),
            json!("1."),
            json!("-1"),
            json!(null),
        ] {
            let mut f = Fixture::new();
            f.response["symbols"][1]["filters"][index][field] = changed.clone();
            assert!(f.review().is_err(), "{field}: {changed}");
        }
        let mut f = Fixture::new();
        f.response["symbols"][1]["filters"][index]
            .as_object_mut()
            .unwrap()
            .remove(field);
        assert!(f.review().is_err(), "missing {field}");
    }
}

#[test]
fn duplicate_and_ambiguous_filter_types_and_missing_filters_refuse() {
    for index in 0..4 {
        let mut f = Fixture::new();
        let duplicate = f.response["symbols"][1]["filters"][index].clone();
        f.response["symbols"][1]["filters"]
            .as_array_mut()
            .unwrap()
            .push(duplicate);
        assert!(f.review().is_err());
    }
    for index in 0..3 {
        let mut f = Fixture::new();
        f.response["symbols"][1]["filters"]
            .as_array_mut()
            .unwrap()
            .remove(index);
        assert!(f.review().is_err());
    }
    let mut f = Fixture::new();
    f.response["symbols"][1]["filters"]
        .as_array_mut()
        .unwrap()
        .push(json!({"filterType": "MIN_NOTIONAL", "minNotional": "5"}));
    assert!(f.review().is_err());
    let mut f = Fixture::new();
    f.response["symbols"][1]["filters"] = json!([["LOT_SIZE", "1", "2", "3"]]);
    assert!(f.review().is_err());
}

#[test]
fn duplicate_relevant_wire_fields_and_unnamed_objects_refuse() {
    let f = Fixture::new();
    let raw = String::from_utf8(f.raw()).unwrap();
    for (field, injection) in [
        ("\"symbols\":", "\"symbols\":[],\"symbols\":"),
        ("\"baseAsset\":", "\"baseAsset\":\"FAKE\",\"baseAsset\":"),
        ("\"symbol\":", "\"symbol\":\"FAKE\",\"symbol\":"),
        (
            "\"isSpotTradingAllowed\":",
            "\"isSpotTradingAllowed\":false,\"isSpotTradingAllowed\":",
        ),
        ("\"filterType\":", "\"filterType\":\"FAKE\",\"filterType\":"),
        ("\"minQty\":", "\"minQty\":\"9\",\"minQty\":"),
        ("\"minNotional\":", "\"minNotional\":\"9\",\"minNotional\":"),
    ] {
        let modified = raw.replacen(field, injection, 1);
        assert_ne!(modified, raw);
        assert!(f.verify_raw(modified.as_bytes()).is_err(), "{field}");
    }
    for raw in [
        b"[]".as_slice(),
        b"{\"symbols\":[[]]}",
        b"{\"symbols\":[]}",
        b"{}",
    ] {
        assert!(f.verify_raw(raw).is_err());
    }
}

#[test]
fn capacity_and_declaration_unknown_fields_refuse() {
    let f = Fixture::new();
    assert!(
        f.verify_raw(&vec![b' '; MAX_EXCHANGE_INFO_BYTES + 1])
            .is_err()
    );
    let raw = f.raw();
    let large = vec![b' '; MAX_ARCHIVE_DECLARATION_BYTES + 1];
    assert!(
        verify_archived_spot_rules(
            &f.selection,
            &f.selection.expected_sha256,
            &large,
            &sha(&large),
            &raw
        )
        .is_err()
    );
    let mut declaration: Value = serde_json::from_slice(&f.declare(&raw)).unwrap();
    declaration["unknown"] = json!(true);
    let declaration = serde_json::to_vec(&declaration).unwrap();
    assert!(
        verify_archived_spot_rules(
            &f.selection,
            &f.selection.expected_sha256,
            &declaration,
            &sha(&declaration),
            &raw
        )
        .is_err()
    );
    let mut f = Fixture::new();
    f.response["symbols"][1]["filters"] = json!(
        (0..MAX_FILTERS + 1)
            .map(|i| json!({"filterType": format!("EXTRA{i}")}))
            .collect::<Vec<_>>()
    );
    assert!(f.review().is_err());
}
