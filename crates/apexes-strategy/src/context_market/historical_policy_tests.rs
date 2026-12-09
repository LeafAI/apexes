use super::*;
use apexes_core::{
    AssetClass, Bar, BarInterval, DepthUpdate, MarkPriceUpdate, MarketType, Tick, TradeEvent, Venue,
};
use chrono::TimeDelta;
use rust_decimal_macros::dec;

fn start() -> DateTime<Utc> {
    DateTime::from_timestamp(1_800_000_000, 0).unwrap()
}

fn instrument(base: &str) -> Instrument {
    Instrument::new(
        format!("{base}USDT"),
        MarketType::Crypto,
        Venue::Binance,
        AssetClass::Spot,
        Some(base.into()),
        Some("USDT".into()),
        dec!(0.01),
        dec!(0.001),
        dec!(1),
    )
    .unwrap()
}

fn rules() -> SymbolRules {
    SymbolRules {
        quantity_step: dec!(0.001),
        min_quantity: dec!(0.001),
        max_quantity: dec!(100),
        price_tick: dec!(0.01),
        min_notional: dec!(5),
    }
}

fn selection(scope: &[Instrument], bound: bool) -> HistoricalRuleContext {
    let mut sorted = scope.to_vec();
    sorted.sort_by(|a, b| a.symbol.cmp(&b.symbol));
    HistoricalRuleContext {
        instrument_scope: bound.then_some(sorted),
        selected_rules: scope.iter().map(|i| (i.symbol.clone(), rules())).collect(),
        max_reference_age_ms: 1000,
        source_id: "selected fixture".into(),
        expected_sha256: "a".repeat(64),
        published_at: start() - TimeDelta::seconds(1),
        effective_from: start(),
        effective_until_exclusive: start() + TimeDelta::seconds(10),
    }
}

fn trade(at: DateTime<Utc>) -> MarketEvent {
    MarketEvent::Trade(TradeEvent {
        symbol: "BTCUSDT".into(),
        venue: Venue::Binance,
        price: dec!(100),
        quantity: dec!(1),
        side: None,
        trade_id: None,
        timestamp: at,
    })
}

fn depth(at: DateTime<Utc>, asset_class: Option<AssetClass>) -> MarketEvent {
    MarketEvent::Depth(DepthUpdate {
        symbol: "BTCUSDT".into(),
        venue: Venue::Binance,
        timestamp: at,
        source: None,
        source_range: None,
        asset_class,
        bids: Vec::new(),
        asks: Vec::new(),
        sequence: None,
        is_snapshot: true,
    })
}

fn bar(open: DateTime<Utc>, close: DateTime<Utc>) -> MarketEvent {
    MarketEvent::Bar(Bar {
        symbol: "BTCUSDT".into(),
        venue: Venue::Binance,
        open: dec!(100),
        high: dec!(101),
        low: dec!(99),
        close: dec!(100),
        volume: dec!(10),
        interval: BarInterval::OneMinute,
        open_time: open,
        close_time: close,
    })
}

#[test]
fn every_rule_value_is_bound_in_legacy_and_inventory_bound_evidence() {
    let btc = instrument("BTC");
    let eth = instrument("ETH");
    let scope = [btc.clone(), eth];
    let baseline = rules();
    for bound in [false, true] {
        let evidence = selection(&scope, bound);
        let event = trade(start());
        let empty = HashMap::new();
        let base = InstrumentContext::for_event(&event, &scope, &empty).unwrap();
        for changed in [
            SymbolRules {
                quantity_step: dec!(0.002),
                ..baseline.clone()
            },
            SymbolRules {
                min_quantity: dec!(0.002),
                ..baseline.clone()
            },
            SymbolRules {
                max_quantity: dec!(101),
                ..baseline.clone()
            },
            SymbolRules {
                price_tick: dec!(0.02),
                ..baseline.clone()
            },
            SymbolRules {
                min_notional: dec!(6),
                ..baseline.clone()
            },
        ] {
            let selected = base
                .with_simulated_ioc_rules(&changed)
                .with_historical_ioc_evidence(&evidence, start());
            assert_eq!(selected.rules(), Some(&changed));
            assert_eq!(
                selected.rules_source(),
                Some(RuleContextSource::SimulatedBoundedSpotIoc)
            );
            assert!(selected.historical_rules().is_none());
        }
        let selected = base
            .with_simulated_ioc_rules(&baseline)
            .with_historical_ioc_evidence(&evidence, start());
        assert_eq!(
            selected.rules_source(),
            Some(RuleContextSource::SelectedHistoricalSimulatedIoc)
        );
        assert_eq!(
            selected
                .historical_rules()
                .unwrap()
                .instrument_scope
                .is_some(),
            bound
        );
        assert_eq!(
            selected.historical_rules().unwrap().max_reference_age_ms,
            1000
        );
    }
}

#[test]
fn missing_duplicate_and_invalid_non_event_rules_cannot_qualify_a_callback() {
    let btc = instrument("BTC");
    let eth = instrument("ETH");
    let scope = [btc.clone(), eth.clone()];
    let baseline = rules();
    for bound in [false, true] {
        let good = selection(&scope, bound);
        assert!(good.matches_rules(&scope, &btc, &baseline));
        assert!(good.matches_rules(&[eth.clone(), btc.clone()], &btc, &baseline));
        assert!(!good.matches_rules(&[btc.clone(), btc.clone()], &btc, &baseline));
        assert!(!good.matches_rules(std::slice::from_ref(&btc), &btc, &baseline));
        let mut wrong = eth.clone();
        wrong.asset_class = AssetClass::Perpetual;
        assert!(!good.matches_rules(&[btc.clone(), wrong], &btc, &baseline));
        let mut missing = good.clone();
        missing.selected_rules.remove("ETHUSDT");
        let mut wrong_key = good.clone();
        let eth_rule = wrong_key.selected_rules.remove("ETHUSDT").unwrap();
        wrong_key
            .selected_rules
            .insert("OTHERUSDT".into(), eth_rule);
        let mut invalid_other = good.clone();
        invalid_other
            .selected_rules
            .get_mut("ETHUSDT")
            .unwrap()
            .min_quantity = dec!(0);
        let mut zero_age = good.clone();
        zero_age.max_reference_age_ms = 0;
        for bad in [missing, wrong_key, invalid_other, zero_age] {
            assert!(!bad.matches_rules(&scope, &btc, &baseline));
        }
        let mut changed = btc.clone();
        changed.tick_size = dec!(0.02);
        // Legacy V1 is still policy-only, not an exact instrument commitment.
        assert_eq!(
            good.matches_rules(&[changed.clone(), eth.clone()], &changed, &baseline),
            !bound
        );
    }
}

#[test]
fn provenance_checks_actual_observation_and_decision_half_open_intervals() {
    let scope = [instrument("BTC")];
    let baseline = rules();
    let evidence = selection(&scope, true);
    let empty = HashMap::new();
    let check = |event: MarketEvent, now: DateTime<Utc>| {
        InstrumentContext::for_event(&event, &scope, &empty)
            .unwrap()
            .with_simulated_ioc_rules(&baseline)
            .with_historical_ioc_evidence(&evidence, now)
            .historical_rules()
            .is_some()
    };
    let end = evidence.effective_until_exclusive;
    let before = start() - TimeDelta::nanoseconds(1);
    let last = end - TimeDelta::nanoseconds(1);
    assert!(!check(trade(before), start()));
    assert!(check(trade(start()), start()));
    assert!(!check(trade(last), start()));
    assert!(check(trade(last), last));
    assert!(!check(trade(start()), end));
    assert!(!check(trade(end), end));
    // Bars are observed at close, not their opening time.
    assert!(check(bar(before, start()), start()));
    assert!(!check(bar(start(), last), start()));
    assert!(!check(bar(last, start()), last));
    assert!(!check(bar(before, before), start()));
    assert!(!check(bar(start(), end), end));
}

#[test]
fn spot_rule_provenance_never_attaches_to_mark_or_explicit_non_spot_depth() {
    let scope = [instrument("BTC")];
    let baseline = rules();
    let empty = HashMap::new();
    let mark = MarketEvent::MarkPrice(MarkPriceUpdate {
        symbol: "BTCUSDT".into(),
        venue: Venue::Binance,
        mark_price: dec!(100),
        timestamp: start(),
        funding: None,
    });
    for bound in [false, true] {
        let evidence = selection(&scope, bound);
        let market = InstrumentContext::for_event(&mark, &scope, &empty)
            .unwrap()
            .with_simulated_ioc_rules(&baseline)
            .with_historical_ioc_evidence(&evidence, start());
        assert!(market.historical_rules().is_none());
        assert_eq!(
            market.rules_source(),
            Some(RuleContextSource::SimulatedBoundedSpotIoc)
        );
        assert!(
            InstrumentContext::for_event(
                &depth(start(), Some(AssetClass::Perpetual)),
                &scope,
                &empty,
            )
            .is_none()
        );
        for event in [
            depth(start(), None),
            depth(start(), Some(AssetClass::Spot)),
            MarketEvent::Tick(Tick {
                symbol: "BTCUSDT".into(),
                venue: Venue::Binance,
                bid_price: dec!(99),
                bid_size: dec!(1),
                ask_price: dec!(100),
                ask_size: dec!(1),
                timestamp: start(),
            }),
        ] {
            assert!(
                InstrumentContext::for_event(&event, &scope, &empty)
                    .unwrap()
                    .with_simulated_ioc_rules(&baseline)
                    .with_historical_ioc_evidence(&evidence, start())
                    .historical_rules()
                    .is_some()
            );
        }
    }
}

#[test]
fn replacement_downgrades_only_provenance_and_session_supplied_rules_keep_precedence() {
    let scope = [instrument("BTC")];
    let baseline = rules();
    let good = selection(&scope, true);
    let mut wrong = good.clone();
    wrong
        .selected_rules
        .get_mut("BTCUSDT")
        .unwrap()
        .min_notional = dec!(99);
    let event = trade(start());
    let empty = HashMap::new();
    let base = InstrumentContext::for_event(&event, &scope, &empty)
        .unwrap()
        .with_simulated_ioc_rules(&baseline);
    let qualified = base.with_historical_ioc_evidence(&good, start());
    assert_eq!(qualified.historical_rules(), Some(&good));
    let downgraded = qualified.with_historical_ioc_evidence(&wrong, start());
    assert_eq!(downgraded.rules(), Some(&baseline));
    assert!(downgraded.historical_rules().is_none());
    assert_eq!(
        downgraded.rules_source(),
        Some(RuleContextSource::SimulatedBoundedSpotIoc)
    );
    let explicit = HashMap::from([("BTCUSDT".into(), baseline.clone())]);
    let session = InstrumentContext::for_event(&event, &scope, &explicit)
        .unwrap()
        .with_simulated_ioc_rules(&baseline)
        .with_historical_ioc_evidence(&good, start());
    assert_eq!(
        session.rules_source(),
        Some(RuleContextSource::SessionSupplied)
    );
    assert!(session.historical_rules().is_none());
}

#[test]
fn full_capacity_policy_uses_every_key_without_order_dependence() {
    let scope: Vec<_> = (0..128)
        .map(|n| instrument(&format!("COIN{n:03}")))
        .collect();
    let baseline = rules();
    for bound in [false, true] {
        let evidence = selection(&scope, bound);
        let mut reversed = scope.clone();
        reversed.reverse();
        assert!(evidence.matches_rules(&reversed, &scope[127], &baseline));
        reversed[0] = reversed[1].clone();
        assert!(!evidence.matches_rules(&reversed, &scope[127], &baseline));
        reversed.push(scope[0].clone());
        assert!(!evidence.matches_rules(&reversed, &scope[0], &baseline));
    }
}
