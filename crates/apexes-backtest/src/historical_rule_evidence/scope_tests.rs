use super::tests::{event, fixture};
use super::*;
use apexes_core::{AssetClass, DepthUpdate, MarketType, Venue};
use rust_decimal_macros::dec;

fn bind() -> (Instrument, HistoricalRuleEvidence) {
    let (instrument, evidence) = fixture();
    let bound = evidence
        .bind_instrument_scope(std::slice::from_ref(&instrument))
        .unwrap();
    (instrument, bound)
}

#[test]
fn legacy_bytes_and_commitment_are_unchanged() {
    #[derive(Serialize)]
    struct Legacy<'a> {
        source_id: &'a str,
        published_at: DateTime<Utc>,
        effective_from: DateTime<Utc>,
        effective_until_exclusive: DateTime<Utc>,
        execution: &'a SimulatedExecution,
    }
    let (instrument, evidence) = fixture();
    let scope = [instrument];
    let legacy = Legacy {
        source_id: &evidence.source_id,
        published_at: evidence.published_at,
        effective_from: evidence.effective_from,
        effective_until_exclusive: evidence.effective_until_exclusive,
        execution: &evidence.execution,
    };
    let original_bytes = serde_json::to_vec(&RuleEvidenceEnvelope {
        version: 1,
        evidence: &legacy,
    })
    .unwrap();
    let mut digest = Sha256::new();
    digest.update(b"apexes-historical-rule-evidence-v1\0");
    digest.update(serde_json::to_vec(&legacy).unwrap());
    let expected = format!("{:x}", digest.finalize());
    assert_eq!(
        evidence
            .encode_durable(&scope, &evidence.execution)
            .unwrap(),
        original_bytes
    );
    assert_eq!(
        evidence
            .selected_sha256(&scope, &evidence.execution)
            .unwrap(),
        expected
    );
    let selection = HistoricalRuleSelection::decode_selected(
        &original_bytes,
        &expected,
        &scope,
        &evidence.execution,
    )
    .unwrap();
    assert_eq!(selection.evidence.version(), 1);
    assert!(selection.evidence.instrument_scope.is_none());
}

#[test]
fn v2_canonical_round_trip_is_distinct_and_cannot_downgrade() {
    let (instrument, legacy) = fixture();
    let scope = [instrument];
    let old = legacy.selected_sha256(&scope, &legacy.execution).unwrap();
    let evidence = legacy.bind_instrument_scope(&scope).unwrap();
    let selected = evidence
        .selected_sha256(&scope, &evidence.execution)
        .unwrap();
    assert_ne!(old, selected);
    let bytes = evidence
        .encode_durable(&scope, &evidence.execution)
        .unwrap();
    let decoded =
        HistoricalRuleSelection::decode_selected(&bytes, &selected, &scope, &evidence.execution)
            .unwrap();
    assert_eq!(decoded.evidence, evidence);
    assert_eq!(decoded.evidence.version(), 2);
    assert!(
        HistoricalRuleSelection::decode_selected(&bytes, &old, &scope, &evidence.execution)
            .is_err()
    );
    let mut envelope: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    for version in [0, 1, 3, 99] {
        envelope["version"] = serde_json::json!(version);
        assert!(
            HistoricalRuleSelection::decode_selected(
                &serde_json::to_vec(&envelope).unwrap(),
                &selected,
                &scope,
                &evidence.execution
            )
            .is_err()
        );
    }
    let mut stripped = evidence.clone();
    stripped.instrument_scope = None;
    let downgraded = stripped
        .encode_durable(&scope, &stripped.execution)
        .unwrap();
    assert!(
        HistoricalRuleSelection::decode_selected(
            &downgraded,
            &selected,
            &scope,
            &evidence.execution
        )
        .is_err()
    );
    assert!(evidence.clone().bind_instrument_scope(&scope).is_err());
}

#[test]
fn selected_exact_identity_refuses_changed_config_even_when_policy_matches() {
    let (instrument, evidence) = bind();
    let selected = evidence
        .selected_sha256(std::slice::from_ref(&instrument), &evidence.execution)
        .unwrap();
    for changed in [
        Instrument {
            lot_size: dec!(0.002),
            ..instrument.clone()
        },
        Instrument {
            tick_size: dec!(0.02),
            ..instrument.clone()
        },
        Instrument {
            base_currency: Some("BT".into()),
            quote_currency: Some("CUSDT".into()),
            ..instrument.clone()
        },
        Instrument {
            multiplier: dec!(2),
            ..instrument.clone()
        },
        Instrument {
            base_currency: None,
            ..instrument.clone()
        },
        Instrument {
            market_type: MarketType::UsEquity,
            ..instrument.clone()
        },
        Instrument {
            asset_class: AssetClass::Perpetual,
            ..instrument.clone()
        },
        Instrument {
            venue: Venue::Okx,
            ..instrument.clone()
        },
    ] {
        assert!(
            evidence
                .verify_selected(
                    &selected,
                    &[changed],
                    &evidence.execution,
                    &[event(evidence.effective_from)]
                )
                .is_err()
        );
    }
    let mut split = instrument.clone();
    split.base_currency = Some("BT".into());
    split.quote_currency = Some("CUSDT".into());
    let (_, original) = fixture();
    let other = original
        .bind_instrument_scope(std::slice::from_ref(&split))
        .unwrap();
    assert_ne!(
        other.selected_sha256(&[split], &other.execution).unwrap(),
        selected
    );
}

#[test]
fn canonical_inventory_independent_of_config_order_but_rejects_duplicate_or_missing() {
    let (btc, mut evidence) = fixture();
    let mut eth = btc.clone();
    eth.symbol = "ETHUSDT".into();
    eth.base_currency = Some("ETH".into());
    let SimulatedExecution::BoundedSpotIoc { rules, .. } = &mut evidence.execution else {
        unreachable!()
    };
    rules.insert(eth.symbol.clone(), rules[&btc.symbol].clone());
    let a = vec![btc.clone(), eth.clone()];
    let b = vec![eth.clone(), btc.clone()];
    let first = evidence.clone().bind_instrument_scope(&a).unwrap();
    let second = evidence.clone().bind_instrument_scope(&b).unwrap();
    assert_eq!(first, second);
    assert_eq!(
        first.encode_durable(&a, &first.execution).unwrap(),
        second.encode_durable(&b, &second.execution).unwrap()
    );
    assert!(first.verify_scope(&b, &first.execution).is_ok());
    assert!(
        first
            .verify_scope(&[btc.clone(), btc.clone()], &first.execution)
            .is_err()
    );
    assert!(first.verify_scope(&[eth], &first.execution).is_err());
    let mut noncanonical = first.clone();
    noncanonical.instrument_scope.as_mut().unwrap().reverse();
    assert!(noncanonical.verify_scope(&a, &first.execution).is_err());
    let mut duplicate = first.clone();
    duplicate.instrument_scope = Some(vec![btc.clone(), btc]);
    assert!(duplicate.verify_scope(&a, &first.execution).is_err());
    let mut empty = first.clone();
    empty.instrument_scope = Some(vec![]);
    assert!(empty.verify_scope(&a, &first.execution).is_err());
}

#[test]
fn bound_scope_validates_increments_and_asset_split_at_construction() {
    let (instrument, evidence) = fixture();
    for changed in [
        Instrument {
            tick_size: dec!(0.02),
            ..instrument.clone()
        },
        Instrument {
            lot_size: dec!(0.002),
            ..instrument.clone()
        },
        Instrument {
            multiplier: dec!(10),
            ..instrument.clone()
        },
        Instrument {
            base_currency: Some("ETH".into()),
            ..instrument.clone()
        },
        Instrument {
            quote_currency: Some(" USDT".into()),
            ..instrument.clone()
        },
        Instrument {
            quote_currency: None,
            ..instrument.clone()
        },
    ] {
        assert!(evidence.clone().bind_instrument_scope(&[changed]).is_err());
    }
    assert!(evidence.clone().bind_instrument_scope(&[]).is_err());
    assert!(
        evidence
            .bind_instrument_scope(&vec![instrument; 129])
            .is_err()
    );
}

#[test]
fn v2_depth_product_and_effective_boundaries_are_checked() {
    let (instrument, evidence) = bind();
    let scope = [instrument];
    let start = evidence.effective_from;
    let mut depth = DepthUpdate {
        source: None,
        source_range: None,
        asset_class: Some(AssetClass::Spot),
        symbol: scope[0].symbol.clone(),
        venue: Venue::Binance,
        timestamp: start,
        bids: vec![],
        asks: vec![],
        sequence: None,
        is_snapshot: true,
    };
    let check = |depth: &DepthUpdate| {
        evidence.verify_events(
            &scope,
            &evidence.execution,
            &[MarketEvent::Depth(depth.clone())],
        )
    };
    assert!(check(&depth).is_ok());
    depth.asset_class = None;
    assert!(check(&depth).is_ok()); // unscoped legacy source is not independent product evidence
    depth.asset_class = Some(AssetClass::Perpetual);
    assert!(check(&depth).is_err());
    depth.asset_class = Some(AssetClass::Spot);
    depth.timestamp = evidence.effective_until_exclusive;
    assert!(check(&depth).is_err());
}

#[test]
fn altered_scope_bytes_are_not_admitted_even_with_same_policy() {
    let (instrument, evidence) = bind();
    let mut tampered = evidence.clone();
    let item = &mut tampered.instrument_scope.as_mut().unwrap()[0];
    item.base_currency = Some("BT".into());
    item.quote_currency = Some("CUSDT".into());
    let alternate = tampered.instrument_scope.clone().unwrap();
    let bytes = tampered
        .encode_durable(&alternate, &tampered.execution)
        .unwrap();
    let selected = evidence
        .selected_sha256(&[instrument], &evidence.execution)
        .unwrap();
    assert!(
        HistoricalRuleSelection::decode_selected(
            &bytes,
            &selected,
            &alternate,
            &evidence.execution
        )
        .is_err()
    );
}

#[test]
fn both_versions_refuse_explicit_wrong_product_and_invalid_bar_interval() {
    use apexes_core::{Bar, BarInterval, MarkPriceUpdate};
    let (instrument, legacy) = fixture();
    let scope = [instrument];
    let bound = legacy.clone().bind_instrument_scope(&scope).unwrap();
    for evidence in [legacy, bound] {
        let start = evidence.effective_from;
        let mark = MarketEvent::MarkPrice(MarkPriceUpdate {
            symbol: "BTCUSDT".into(),
            venue: Venue::Binance,
            mark_price: dec!(100),
            timestamp: start,
            funding: None,
        });
        let mut depth = DepthUpdate {
            source: None,
            source_range: None,
            asset_class: Some(AssetClass::Perpetual),
            symbol: "BTCUSDT".into(),
            venue: Venue::Binance,
            timestamp: start,
            bids: vec![],
            asks: vec![],
            sequence: None,
            is_snapshot: true,
        };
        let mut bar = Bar {
            symbol: "BTCUSDT".into(),
            venue: Venue::Binance,
            open: dec!(100),
            high: dec!(100),
            low: dec!(100),
            close: dec!(100),
            volume: dec!(1),
            interval: BarInterval::OneMinute,
            open_time: start + chrono::TimeDelta::seconds(1),
            close_time: start,
        };
        let verify =
            |event: MarketEvent| evidence.verify_events(&scope, &evidence.execution, &[event]);
        assert!(verify(mark).is_err());
        assert!(verify(MarketEvent::Depth(depth.clone())).is_err());
        assert!(verify(MarketEvent::Bar(bar.clone())).is_err());
        depth.asset_class = None;
        assert!(verify(MarketEvent::Depth(depth.clone())).is_ok());
        depth.asset_class = Some(AssetClass::Spot);
        assert!(verify(MarketEvent::Depth(depth)).is_ok());
        bar.open_time = start - chrono::TimeDelta::seconds(60);
        assert!(verify(MarketEvent::Bar(bar.clone())).is_ok());
        bar.close_time = evidence.effective_until_exclusive;
        assert!(verify(MarketEvent::Bar(bar)).is_err());
    }
}

#[test]
fn both_versions_require_consistent_tagged_depth_source_contract() {
    use apexes_core::{DepthSource, DepthSourceRange};
    let (instrument, legacy) = fixture();
    let scope = [instrument];
    let bound = legacy.clone().bind_instrument_scope(&scope).unwrap();
    for evidence in [legacy, bound] {
        let mut depth = DepthUpdate {
            source: Some(DepthSource::BinanceNativeSpotRange),
            source_range: Some(DepthSourceRange {
                first: 9,
                last: 10,
                previous_final: Some(8),
            }),
            asset_class: Some(AssetClass::Spot),
            symbol: "BTCUSDT".into(),
            venue: Venue::Binance,
            timestamp: evidence.effective_from,
            bids: vec![],
            asks: vec![],
            sequence: Some(10),
            is_snapshot: false,
        };
        let check = |depth: &DepthUpdate| {
            evidence.verify_events(
                &scope,
                &evidence.execution,
                &[MarketEvent::Depth(depth.clone())],
            )
        };
        assert!(check(&depth).is_ok());
        depth.asset_class = None;
        assert!(check(&depth).is_err());
        depth.asset_class = Some(AssetClass::Spot);
        depth.source_range = None;
        assert!(check(&depth).is_err());
        depth.source = Some(DepthSource::BinanceBarterFullBook);
        assert!(check(&depth).is_ok());
        depth.source_range = Some(DepthSourceRange {
            first: 9,
            last: 10,
            previous_final: Some(8),
        });
        assert!(check(&depth).is_err());
        depth.source = None;
        assert!(check(&depth).is_ok());
        depth.sequence = Some(11);
        assert!(check(&depth).is_err());
    }
}
