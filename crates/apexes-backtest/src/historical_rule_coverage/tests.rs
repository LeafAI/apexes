use super::*;
use crate::{
    SimulatedExecution,
    historical_dataset::{DatasetDefinition, DatasetStream, StreamKind, seal_observation_dataset},
    historical_rule_evidence::HistoricalRuleEvidence,
    historical_rule_source::ArchivedSpotRuleSource,
};
use apexes_core::{AssetClass, Bar, BarInterval, MarketType, SymbolRules, TradeEvent, Venue};
use chrono::{TimeDelta, TimeZone};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use serde_json::json;
use std::collections::BTreeMap;

fn sha(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

fn start() -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 1, 1, 0, 0, 0).unwrap()
}

fn event(at: DateTime<Utc>) -> MarketEvent {
    MarketEvent::Trade(TradeEvent {
        symbol: "BTCUSDT".into(),
        venue: Venue::Binance,
        timestamp: at,
        price: dec!(100),
        quantity: dec!(1),
        side: None,
        trade_id: None,
    })
}

struct Slice {
    selection: HistoricalRuleSelection,
    proof: VerifiedHistoricalRuleArchive,
    pin: CoverageSlicePin,
    declaration: Vec<u8>,
    response: Vec<u8>,
}

fn slice(from: DateTime<Utc>, to: DateTime<Utc>, tick: Decimal) -> Slice {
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
    let rules = SymbolRules {
        quantity_step: dec!(0.001),
        min_quantity: dec!(0.001),
        max_quantity: dec!(100),
        price_tick: tick,
        min_notional: dec!(5),
    };
    let evidence = HistoricalRuleEvidence {
        source_id: "coverage-fixture".into(),
        published_at: from,
        effective_from: from,
        effective_until_exclusive: to,
        execution: SimulatedExecution::BoundedSpotIoc {
            rules: BTreeMap::from([("BTCUSDT".into(), rules)]),
            max_reference_age_ms: 1000,
        },
        instrument_scope: None,
    }
    .bind_instrument_scope(&[instrument])
    .unwrap();
    let rule_sha256 = evidence
        .selected_sha256(
            evidence.instrument_scope.as_ref().unwrap(),
            &evidence.execution,
        )
        .unwrap();
    let selection = HistoricalRuleSelection {
        expected_sha256: rule_sha256.clone(),
        evidence,
    };
    let response = serde_json::to_vec(&json!({"symbols": [{
        "symbol": "BTCUSDT", "status": "TRADING", "baseAsset": "BTC", "quoteAsset": "USDT",
        "isSpotTradingAllowed": true, "orderTypes": ["LIMIT"], "filters": [
            {"filterType": "LOT_SIZE", "stepSize": "0.001", "minQty": "0.001", "maxQty": "100"},
            {"filterType": "PRICE_FILTER", "tickSize": tick.to_string()},
            {"filterType": "NOTIONAL", "minNotional": "5"}
        ]
    }]}))
    .unwrap();
    let declaration = serde_json::to_vec(&ArchivedSpotRuleSource {
        schema_version: 1,
        kind: "binance_spot_archived_exchange_info".into(),
        network: "mainnet".into(),
        endpoint: "/api/v3/exchangeInfo".into(),
        source_id: "coverage-fixture".into(),
        captured_at: from,
        declared_published_at: from,
        declared_effective_from: from,
        declared_effective_until_exclusive: to,
        historical_rule_sha256: rule_sha256.clone(),
        response_sha256: sha(&response),
    })
    .unwrap();
    let pin = CoverageSlicePin {
        rule_sha256,
        declaration_sha256: sha(&declaration),
        response_sha256: sha(&response),
    };
    let proof = VerifiedHistoricalRuleArchive::verify(
        &selection,
        &pin.rule_sha256,
        &declaration,
        &pin.declaration_sha256,
        &response,
        &pin.response_sha256,
    )
    .unwrap();
    Slice {
        selection,
        proof,
        pin,
        declaration,
        response,
    }
}

struct Fixture {
    selected: RuleCoverageSelection,
    manifest: DatasetManifest,
    events: Vec<MarketEvent>,
    slices: Vec<Slice>,
}

impl Fixture {
    fn new() -> Self {
        let begin = start();
        let change = begin + TimeDelta::hours(12);
        let end = begin + TimeDelta::days(1);
        let slices = vec![
            slice(begin, change, dec!(0.01)),
            slice(change, end, dec!(0.1)),
        ];
        let events = vec![
            event(begin),
            event(change - TimeDelta::nanoseconds(1)),
            event(change),
            event(end - TimeDelta::nanoseconds(1)),
        ];
        let definition = DatasetDefinition {
            dataset_id: "fixture".into(),
            version: "1".into(),
            source_id: "synthetic".into(),
            start_day: begin.date_naive(),
            end_day_exclusive: end.date_naive(),
            streams: vec![DatasetStream {
                venue: Venue::Binance,
                symbol: "BTCUSDT".into(),
                kind: StreamKind::Trade,
            }],
        };
        let manifest = seal_observation_dataset(definition, &events).unwrap();
        let selected = RuleCoverageSelection {
            schema_version: 1,
            symbol: "BTCUSDT".into(),
            base_currency: "BTC".into(),
            quote_currency: "USDT".into(),
            manifest_sha256: manifest.selected_manifest_sha256().unwrap(),
            events_sha256: sha(&serde_json::to_vec(&events).unwrap()),
            from: begin,
            until_exclusive: end,
            slices: slices.iter().map(|s| s.pin.clone()).collect(),
        };
        Self {
            selected,
            manifest,
            events,
            slices,
        }
    }

    fn raw(&self) -> Vec<u8> {
        serde_json::to_vec(&self.events).unwrap()
    }

    fn reseal(&mut self) {
        self.manifest =
            seal_observation_dataset(self.manifest.definition.clone(), &self.events).unwrap();
        self.selected.manifest_sha256 = self.manifest.selected_manifest_sha256().unwrap();
        self.selected.events_sha256 = sha(&self.raw());
    }

    fn verify_raw(&self, raw: &[u8]) -> Result<RuleCoverageReport, String> {
        let slices: Vec<_> = self
            .slices
            .iter()
            .map(|s| CoverageSlice {
                selection: &s.selection,
                archive: &s.proof,
            })
            .collect();
        verify_rule_coverage(&self.selected, &self.manifest, raw, &slices)
    }

    fn verify(&self) -> Result<RuleCoverageReport, String> {
        self.verify_raw(&self.raw())
    }
}

#[test]
fn exact_partition_covers_observation_order_across_rule_change() {
    let f = Fixture::new();
    let r = f.verify().unwrap();
    assert_eq!(r.event_count, 4);
    assert_eq!(r.slices[0].event_count, 2);
    assert_eq!(r.slices[1].event_count, 2);
    assert_eq!(
        r.slices[0].last_observation_at,
        r.slices[1].from - TimeDelta::nanoseconds(1)
    );
    assert_eq!(r.slices[1].first_observation_at, r.slices[1].from);
    assert_eq!(r.manifest_sha256, f.selected.manifest_sha256);
    assert_eq!(r.events_sha256, f.selected.events_sha256);
    assert!(r.selected_dataset_integrity_verified);
    assert!(r.selected_observation_rule_coverage_verified);
    assert!(r.selected_archive_rule_comparisons_verified);
    assert!(r.declared_interval_partition_verified);
    assert!(!r.upstream_completeness_verified);
    assert!(!r.archive_origin_authenticated);
    assert!(!r.effective_interval_continuity_authenticated);
    assert!(!r.execution_recomputed);
    assert!(!r.feature_closure_authorized);
    assert!(!r.trading_authorization);
    assert_eq!(r, f.verify().unwrap());
}

#[test]
fn event_bytes_and_native_manifest_are_independently_bound() {
    let mut f = Fixture::new();
    let mut raw = f.raw();
    raw.push(b' ');
    assert!(f.verify_raw(&raw).is_err());
    f.events.swap(0, 1);
    f.selected.events_sha256 = sha(&f.raw());
    assert!(f.verify().is_err());
    let mut f = Fixture::new();
    f.selected.manifest_sha256 = "a".repeat(64);
    assert!(f.verify().is_err());
    f.selected.manifest_sha256 = f.manifest.selected_manifest_sha256().unwrap();
    f.events.pop();
    f.selected.events_sha256 = sha(&f.raw());
    assert!(f.verify().is_err());
}

#[test]
fn exact_archive_inputs_are_required() {
    for field in 0..3 {
        let mut f = Fixture::new();
        let pin = &mut f.selected.slices[0];
        match field {
            0 => pin.rule_sha256 = "a".repeat(64),
            1 => pin.declaration_sha256 = "a".repeat(64),
            _ => pin.response_sha256 = "a".repeat(64),
        }
        assert!(f.verify().is_err());
    }
    let mut f = Fixture::new();
    f.slices.swap(0, 1);
    assert!(f.verify().is_err());
    f.selected.slices.swap(0, 1);
    assert!(f.verify().is_err());
    let mut f = Fixture::new();
    f.selected.slices[1] = f.selected.slices[0].clone();
    assert!(f.verify().is_err());
}

#[test]
fn interval_gaps_overlaps_and_uncovered_boundaries_are_refused() {
    let begin = start();
    let change = begin + TimeDelta::hours(12);
    let end = begin + TimeDelta::days(1);
    for delta in [-1, 1] {
        let mut f = Fixture::new();
        f.slices[1] = slice(change + TimeDelta::nanoseconds(delta), end, dec!(0.1));
        f.selected.slices[1] = f.slices[1].pin.clone();
        assert!(f.verify().is_err());
    }
    let mut f = Fixture::new();
    f.selected.from -= TimeDelta::nanoseconds(1);
    assert!(f.verify().is_err());
    let mut f = Fixture::new();
    f.selected.until_exclusive += TimeDelta::nanoseconds(1);
    assert!(f.verify().is_err());
    let mut f = Fixture::new();
    f.events.push(event(end));
    f.manifest.definition.end_day_exclusive += TimeDelta::days(1);
    f.reseal();
    assert!(f.verify().is_err());
}

#[test]
fn empty_slice_and_different_pair_are_not_coverage() {
    let mut f = Fixture::new();
    f.events.truncate(2);
    f.reseal();
    assert!(f.verify().is_err());
    let mut f = Fixture::new();
    f.selected.symbol = "ETHUSDT".into();
    f.selected.base_currency = "ETH".into();
    assert!(f.verify().is_err());
    let mut f = Fixture::new();
    f.selected.symbol = "BTCUSD".into();
    f.selected.quote_currency = "USD".into();
    assert!(f.verify().is_err());
}

#[test]
fn bar_crossing_rule_boundary_is_refused_even_with_sealed_input() {
    let mut f = Fixture::new();
    let change = f.slices[1].selection.evidence.effective_from;
    f.events[2] = MarketEvent::Bar(Bar {
        symbol: "BTCUSDT".into(),
        venue: Venue::Binance,
        open: dec!(100),
        high: dec!(100),
        low: dec!(100),
        close: dec!(100),
        volume: dec!(1),
        interval: BarInterval::OneMinute,
        open_time: change - TimeDelta::seconds(30),
        close_time: change,
    });
    f.manifest.definition.streams.push(DatasetStream {
        venue: Venue::Binance,
        symbol: "BTCUSDT".into(),
        kind: StreamKind::Bar,
    });
    f.reseal();
    assert!(f.verify().unwrap_err().contains("bar crosses"));
    if let MarketEvent::Bar(bar) = &mut f.events[2] {
        bar.open_time = change;
        bar.close_time = change + TimeDelta::seconds(59);
    }
    f.reseal();
    assert!(f.verify().is_ok());
}

#[test]
fn selected_schema_and_capacity_are_strict() {
    let mut f = Fixture::new();
    f.selected.schema_version = 2;
    assert!(f.verify().is_err());
    f.selected.schema_version = 1;
    f.selected.slices.clear();
    assert!(f.verify().is_err());
    f.selected.slices = vec![f.slices[0].pin.clone(); MAX_SLICES + 1];
    assert!(f.verify().is_err());
    let mut f = Fixture::new();
    f.manifest.schema_version = 1;
    f.selected.manifest_sha256 = f.manifest.selected_manifest_sha256().unwrap();
    assert!(f.verify().is_err());
}

#[test]
fn original_archive_response_cannot_be_replaced() {
    let f = Fixture::new();
    let s = &f.slices[0];
    assert!(
        VerifiedHistoricalRuleArchive::verify(
            &s.selection,
            &s.pin.rule_sha256,
            &s.declaration,
            &s.pin.declaration_sha256,
            &f.slices[1].response,
            &s.pin.response_sha256,
        )
        .is_err()
    );
}
