//! Standalone CLI uses the native selection digest and exact archived bytes.
use apexes_backtest::{
    SimulatedExecution,
    historical_rule_evidence::{HistoricalRuleEvidence, HistoricalRuleSelection},
    historical_rule_source::{ArchivedSpotRuleSource, HistoricalRuleSourceReview},
};
use apexes_core::{AssetClass, Instrument, MarketType, SymbolRules, Venue};
use chrono::{TimeDelta, TimeZone, Utc};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use serde_json::json;
use sha2::{Digest, Sha256};
use std::{collections::BTreeMap, path::PathBuf, process::Command};

fn sha(raw: &[u8]) -> String {
    format!("{:x}", Sha256::digest(raw))
}

struct TempDir(PathBuf);
impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[test]
fn cli_accepts_exact_selected_source_and_refuses_changed_pin_without_output() {
    fixture_and_verify(false);
}

#[test]
#[ignore = "requires Python 3.11+ and OpenSSL Ed25519; executed by Linux CI"]
fn actual_native_archive_dual_role_custody_campaign() {
    fixture_and_verify(true);
}

fn fixture_and_verify(exercise_attestation: bool) {
    let dir =
        TempDir(std::env::temp_dir().join(format!("apexes-rule-source-{}", uuid::Uuid::new_v4())));
    std::fs::create_dir(&dir.0).unwrap();
    let start = Utc.with_ymd_and_hms(2026, 1, 1, 0, 0, 0).unwrap();
    let instrument = Instrument::new(
        "BTCUSDT",
        MarketType::Crypto,
        Venue::Binance,
        AssetClass::Spot,
        Some("BTC".into()),
        Some("USDT".into()),
        dec!(0.01),
        dec!(0.001),
        Decimal::ONE,
    )
    .unwrap();
    let rules = SymbolRules {
        quantity_step: dec!(0.001),
        min_quantity: dec!(0.001),
        max_quantity: dec!(100),
        price_tick: dec!(0.01),
        min_notional: dec!(5),
    };
    let evidence = HistoricalRuleEvidence {
        source_id: "cli-archive-fixture".into(),
        published_at: start,
        effective_from: start,
        effective_until_exclusive: start + TimeDelta::days(1),
        execution: SimulatedExecution::BoundedSpotIoc {
            rules: BTreeMap::from([("BTCUSDT".into(), rules)]),
            max_reference_age_ms: 1000,
        },
        instrument_scope: None,
    }
    .bind_instrument_scope(&[instrument])
    .unwrap();
    let pin = evidence
        .selected_sha256(
            evidence.instrument_scope.as_ref().unwrap(),
            &evidence.execution,
        )
        .unwrap();
    let selection = HistoricalRuleSelection {
        expected_sha256: pin.clone(),
        evidence,
    };
    let raw = serde_json::to_vec(&json!({"symbols": [{
        "symbol": "BTCUSDT", "status": "TRADING", "baseAsset": "BTC", "quoteAsset": "USDT",
        "isSpotTradingAllowed": true, "orderTypes": ["LIMIT"], "filters": [
            {"filterType": "LOT_SIZE", "stepSize": "0.001", "minQty": "0.001", "maxQty": "100"},
            {"filterType": "PRICE_FILTER", "tickSize": "0.01"},
            {"filterType": "NOTIONAL", "minNotional": "5"}
        ]
    }]}))
    .unwrap();
    let declaration = ArchivedSpotRuleSource {
        schema_version: 1,
        kind: "binance_spot_archived_exchange_info".into(),
        network: "mainnet".into(),
        endpoint: "/api/v3/exchangeInfo".into(),
        source_id: selection.evidence.source_id.clone(),
        captured_at: start,
        declared_published_at: start,
        declared_effective_from: start,
        declared_effective_until_exclusive: selection.evidence.effective_until_exclusive,
        historical_rule_sha256: pin.clone(),
        response_sha256: sha(&raw),
    };
    let declaration = serde_json::to_vec(&declaration).unwrap();
    let selection_path = dir.0.join("selection.json");
    let declaration_path = dir.0.join("declaration.json");
    let response_path = dir.0.join("exchange-info.json");
    std::fs::write(&selection_path, serde_json::to_vec(&selection).unwrap()).unwrap();
    std::fs::write(&declaration_path, &declaration).unwrap();
    std::fs::write(&response_path, &raw).unwrap();
    let invoke = |rule: &str, archive: &str| {
        Command::new(env!("CARGO_BIN_EXE_verify-historical-rule-source"))
            .arg(&selection_path)
            .arg(rule)
            .arg(&declaration_path)
            .arg(archive)
            .arg(&response_path)
            .env_clear()
            .output()
            .unwrap()
    };
    let archive_pin = sha(&declaration);
    let good = invoke(&pin, &archive_pin);
    assert!(
        good.status.success(),
        "{}",
        String::from_utf8_lossy(&good.stderr)
    );
    let report: HistoricalRuleSourceReview = serde_json::from_slice(&good.stdout).unwrap();
    assert!(report.selected_modeled_rules_match);
    assert!(!report.independent_external_source_authenticated);
    assert_eq!(report.response_sha256, sha(&raw));
    for bad in [
        invoke(&"f".repeat(64), &archive_pin),
        invoke(&pin, &"f".repeat(64)),
    ] {
        assert!(!bad.status.success());
        assert!(bad.stdout.is_empty());
    }
    if !exercise_attestation {
        check_coverage_cli(
            &dir.0,
            start,
            &selection_path,
            &declaration_path,
            &response_path,
            &pin,
            &archive_pin,
            &raw,
        );
    }
    if exercise_attestation {
        let script = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("../../scripts/test_attest_historical_rule_source.py");
        let campaign = Command::new("python3")
            .arg("-B")
            .arg(script)
            .arg("--native-fixture")
            .arg(&selection_path)
            .arg(&declaration_path)
            .arg(&response_path)
            .arg(&pin)
            .arg(env!("CARGO_BIN_EXE_verify-historical-rule-source"))
            .output()
            .unwrap();
        assert!(
            campaign.status.success(),
            "{}",
            String::from_utf8_lossy(&campaign.stderr)
        );
    }
    let mut changed = raw;
    changed.push(b' ');
    std::fs::write(&response_path, changed).unwrap();
    let bad = invoke(&pin, &archive_pin);
    assert!(!bad.status.success());
    assert!(bad.stdout.is_empty());
    assert_eq!(bad.stderr, b"Historical Spot rule source review refused\n");
}

#[allow(clippy::too_many_arguments)]
fn check_coverage_cli(
    root: &std::path::Path,
    start: chrono::DateTime<Utc>,
    selection_path: &std::path::Path,
    declaration_path: &std::path::Path,
    response_path: &std::path::Path,
    rule_pin: &str,
    archive_pin: &str,
    response: &[u8],
) {
    use apexes_backtest::{
        historical_dataset::{
            DatasetDefinition, DatasetStream, StreamKind, seal_observation_dataset,
        },
        historical_rule_coverage::{CoverageSlicePin, RuleCoverageReport, RuleCoverageSelection},
    };
    use apexes_core::{MarketEvent, TradeEvent};
    let archive_root = root.join("archives");
    let slice = archive_root.join("000");
    std::fs::create_dir_all(&slice).unwrap();
    for (source, name) in [
        (selection_path, "selection.json"),
        (declaration_path, "declaration.json"),
        (response_path, "response.json"),
    ] {
        std::fs::copy(source, slice.join(name)).unwrap();
    }
    let end = start + TimeDelta::days(1);
    let observations = vec![MarketEvent::Trade(TradeEvent {
        symbol: "BTCUSDT".into(),
        venue: Venue::Binance,
        timestamp: start,
        price: dec!(100),
        quantity: Decimal::ONE,
        trade_id: None,
        side: None,
    })];
    let manifest = seal_observation_dataset(
        DatasetDefinition {
            dataset_id: "cli-fixture".into(),
            version: "1".into(),
            source_id: "synthetic".into(),
            start_day: start.date_naive(),
            end_day_exclusive: end.date_naive(),
            streams: vec![DatasetStream {
                venue: Venue::Binance,
                symbol: "BTCUSDT".into(),
                kind: StreamKind::Trade,
            }],
        },
        &observations,
    )
    .unwrap();
    let manifest_path = root.join("manifest.json");
    std::fs::write(&manifest_path, manifest.encode_selected_manifest().unwrap()).unwrap();
    let raw_events = serde_json::to_vec(&observations).unwrap();
    let events_path = root.join("events.json");
    std::fs::write(&events_path, &raw_events).unwrap();
    let selection = RuleCoverageSelection {
        schema_version: 1,
        symbol: "BTCUSDT".into(),
        base_currency: "BTC".into(),
        quote_currency: "USDT".into(),
        from: start,
        until_exclusive: end,
        manifest_sha256: manifest.selected_manifest_sha256().unwrap(),
        events_sha256: sha(&raw_events),
        slices: vec![CoverageSlicePin {
            rule_sha256: rule_pin.into(),
            declaration_sha256: archive_pin.into(),
            response_sha256: sha(response),
        }],
    };
    let selected_raw = serde_json::to_vec(&selection).unwrap();
    let selected_path = root.join("coverage-selection.json");
    std::fs::write(&selected_path, &selected_raw).unwrap();
    let invoke = |pin: &str| {
        Command::new(env!("CARGO_BIN_EXE_verify-historical-rule-coverage"))
            .arg(&selected_path)
            .arg(pin)
            .arg(&manifest_path)
            .arg(&events_path)
            .arg(&archive_root)
            .env_clear()
            .output()
            .unwrap()
    };
    let selected_pin = sha(&selected_raw);
    let good = invoke(&selected_pin);
    assert!(
        good.status.success(),
        "{}",
        String::from_utf8_lossy(&good.stderr)
    );
    let report: RuleCoverageReport = serde_json::from_slice(&good.stdout).unwrap();
    assert_eq!(report.event_count, 1);
    assert!(report.selected_observation_rule_coverage_verified);
    assert!(!report.feature_closure_authorized);
    assert!(!report.upstream_completeness_verified);
    let refused = |output: std::process::Output| {
        assert!(!output.status.success());
        assert!(output.stdout.is_empty());
        assert_eq!(
            output.stderr,
            b"Historical Spot rule observation coverage refused\n"
        );
    };
    refused(invoke(&"f".repeat(64)));
    let mut changed = raw_events.clone();
    changed.push(b' ');
    std::fs::write(&events_path, changed).unwrap();
    refused(invoke(&selected_pin));
    std::fs::write(&events_path, raw_events).unwrap();
    let mut changed = response.to_vec();
    changed.push(b' ');
    std::fs::write(slice.join("response.json"), changed).unwrap();
    refused(invoke(&selected_pin));
}
