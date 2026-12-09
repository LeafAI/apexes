//! The Python custody and observation reviewer must run the actual two
//! binaries built by this Cargo invocation, not synthetic native receipts.
//! All venue inputs are deliberately synthetic; no network is needed.
use apexes_backtest::{
    SimulatedExecution,
    historical_dataset::{DatasetDefinition, DatasetStream, StreamKind, seal_observation_dataset},
    historical_rule_evidence::{HistoricalRuleEvidence, HistoricalRuleSelection},
    historical_rule_source::ArchivedSpotRuleSource,
};
use apexes_core::{
    AssetClass, Instrument, MarketEvent, MarketType, SymbolRules, TradeEvent, Venue,
};
use chrono::{DateTime, TimeDelta, TimeZone, Utc};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use serde_json::json;
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    fs,
    path::{Path, PathBuf},
    process::Command,
};

fn sha(raw: &[u8]) -> String {
    format!("{:x}", Sha256::digest(raw))
}

struct FixtureDirectory(PathBuf);
impl Drop for FixtureDirectory {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn write_archive(root: &Path, from: DateTime<Utc>, until: DateTime<Utc>, tick: Decimal) {
    fs::create_dir_all(root).unwrap();
    let instrument = Instrument::new(
        "BTCUSDT",
        MarketType::Crypto,
        Venue::Binance,
        AssetClass::Spot,
        Some("BTC".into()),
        Some("USDT".into()),
        tick,
        dec!(0.001),
        Decimal::ONE,
    )
    .unwrap();
    let evidence = HistoricalRuleEvidence {
        source_id: "synthetic-native-campaign".into(),
        published_at: from,
        effective_from: from,
        effective_until_exclusive: until,
        execution: SimulatedExecution::BoundedSpotIoc {
            rules: BTreeMap::from([(
                "BTCUSDT".into(),
                SymbolRules {
                    quantity_step: dec!(0.001),
                    min_quantity: dec!(0.001),
                    max_quantity: dec!(100),
                    price_tick: tick,
                    min_notional: dec!(5),
                },
            )]),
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
    let raw = serde_json::to_vec(&json!({"symbols":[{
        "symbol":"BTCUSDT", "status":"TRADING", "baseAsset":"BTC", "quoteAsset":"USDT",
        "isSpotTradingAllowed":true, "orderTypes":["LIMIT"], "filters":[
            {"filterType":"LOT_SIZE","stepSize":"0.001","minQty":"0.001","maxQty":"100"},
            {"filterType":"PRICE_FILTER","tickSize":tick.to_string()},
            {"filterType":"NOTIONAL","minNotional":"5"}
        ]
    }]}))
    .unwrap();
    let declaration = ArchivedSpotRuleSource {
        schema_version: 1,
        kind: "binance_spot_archived_exchange_info".into(),
        network: "mainnet".into(),
        endpoint: "/api/v3/exchangeInfo".into(),
        source_id: evidence.source_id.clone(),
        captured_at: from,
        declared_published_at: from,
        declared_effective_from: from,
        declared_effective_until_exclusive: until,
        historical_rule_sha256: pin.clone(),
        response_sha256: sha(&raw),
    };
    fs::write(root.join("response.json"), raw).unwrap();
    fs::write(
        root.join("declaration.json"),
        serde_json::to_vec(&declaration).unwrap(),
    )
    .unwrap();
    fs::write(
        root.join("selection.json"),
        serde_json::to_vec(&HistoricalRuleSelection {
            expected_sha256: pin,
            evidence,
        })
        .unwrap(),
    )
    .unwrap();
}

fn trade(at: DateTime<Utc>, id: &str) -> MarketEvent {
    MarketEvent::Trade(TradeEvent {
        symbol: "BTCUSDT".into(),
        venue: Venue::Binance,
        timestamp: at,
        price: dec!(100),
        quantity: dec!(1),
        trade_id: Some(id.into()),
        side: None,
    })
}

fn dataset(root: &Path, start: DateTime<Utc>, end: DateTime<Utc>, events: &[MarketEvent]) {
    fs::create_dir_all(root).unwrap();
    let manifest = seal_observation_dataset(
        DatasetDefinition {
            dataset_id: "synthetic-native-campaign".into(),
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
        events,
    )
    .unwrap();
    fs::write(
        root.join("manifest.json"),
        manifest.encode_selected_manifest().unwrap(),
    )
    .unwrap();
    fs::write(
        root.join("manifest.sha256"),
        manifest.selected_manifest_sha256().unwrap(),
    )
    .unwrap();
    let raw = serde_json::to_vec(events).unwrap();
    fs::write(root.join("events.sha256"), sha(&raw)).unwrap();
    fs::write(root.join("events.json"), raw).unwrap();
}

#[test]
#[ignore = "requires Python 3.11+ and OpenSSL Ed25519; executed by Linux CI"]
fn actual_native_signed_context_observation_campaign() {
    let root = FixtureDirectory(std::env::temp_dir().join(format!(
        "apexes-native-observation-{}",
        uuid::Uuid::new_v4()
    )));
    fs::create_dir(&root.0).unwrap();
    let start = Utc.with_ymd_and_hms(2026, 1, 1, 0, 0, 0).unwrap();
    // Three days, with one empty day in the first interval. The exact
    // change boundary belongs to the second selected archive.
    let change = start + TimeDelta::days(2);
    let end = start + TimeDelta::days(3);
    write_archive(&root.0.join("archives/000"), start, change, dec!(0.01));
    write_archive(&root.0.join("archives/001"), change, end, dec!(0.1));
    let events = vec![
        trade(start, "1"),
        trade(start + TimeDelta::hours(1), "2"),
        trade(change, "3"),
        trade(end - TimeDelta::nanoseconds(1), "4"),
    ];
    dataset(&root.0.join("good"), start, end, &events);
    // Valid sealed export, but not a valid coverage partition.
    dataset(&root.0.join("empty-slice"), start, end, &events[..2]);
    let script = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../scripts/qualify_context_observation_native.py");
    let output = Command::new("python3")
        .args(["-B", "-W", "error::ResourceWarning"])
        .arg(script)
        .arg("--fixture")
        .arg(&root.0)
        .arg("--archive-verifier")
        .arg(env!("CARGO_BIN_EXE_verify-historical-rule-source"))
        .arg("--coverage-verifier")
        .arg(env!("CARGO_BIN_EXE_verify-historical-rule-coverage"))
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let result: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(result["native_signed_campaign_verified"], true);
    assert_eq!(result["synthetic_fixture"], true);
    assert_eq!(result["production_qualified"], false);
    assert_eq!(result["negative_cases"], 12);
    assert_eq!(result["event_count"], 4);
    assert_eq!(result["empty_dataset_partitions"], 1);
}
