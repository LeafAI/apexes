//! F04.01: the host admits only causally available observations to opt-in
//! scoped strategies, even if the script never invokes a time gate.
use apexes_core::{
    AssetClass, Bar, BarInterval, DepthUpdate, Instrument, MarkPriceUpdate, MarketEvent,
    MarketType, Side, Tick, TradeEvent, Venue,
};
use apexes_strategy::{
    InstrumentContext, OrderIntent, Strategy, StrategyContext,
    checkpoint::{self, StateCursor, StateIdentity},
    drift_dsl::{DriftScriptStrategy, WarmupError},
};
use chrono::{DateTime, TimeDelta, Utc};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use std::{collections::HashMap, path::PathBuf};

#[derive(Clone, Copy, Debug)]
enum Mode {
    Scoped,
    Global,
}

const MODES: [Mode; 2] = [Mode::Scoped, Mode::Global];

#[derive(Clone, Copy, Debug)]
enum Kind {
    Trade,
    Tick,
    Depth,
    Bar,
    Mark,
}

const KINDS: [Kind; 5] = [Kind::Trade, Kind::Tick, Kind::Depth, Kind::Bar, Kind::Mark];

impl Kind {
    fn param(self) -> &'static str {
        match self {
            Self::Trade => "trade",
            Self::Tick => "tick",
            Self::Depth => "depth",
            Self::Bar => "bar",
            Self::Mark => "mark_price",
        }
    }

    fn event(self, instrument: &Instrument, n: i64, price: Decimal) -> MarketEvent {
        let symbol = instrument.symbol.clone();
        let venue = instrument.venue;
        let timestamp = at(n);
        match self {
            Self::Trade => MarketEvent::Trade(TradeEvent {
                symbol,
                venue,
                timestamp,
                price,
                quantity: Decimal::ONE,
                side: None,
                trade_id: Some(n.to_string()),
            }),
            Self::Tick => MarketEvent::Tick(Tick {
                symbol,
                venue,
                timestamp,
                bid_price: price,
                bid_size: Decimal::ONE,
                ask_price: price + Decimal::ONE,
                ask_size: Decimal::ONE,
            }),
            Self::Depth => MarketEvent::Depth(DepthUpdate {
                symbol,
                venue,
                timestamp,
                bids: vec![],
                asks: vec![],
                sequence: Some(n as u64),
                source_range: None,
                is_snapshot: true,
            }),
            Self::Bar => MarketEvent::Bar(Bar {
                symbol,
                venue,
                open: price,
                high: price,
                low: price,
                close: price,
                volume: Decimal::ONE,
                interval: BarInterval::OneSecond,
                open_time: timestamp - TimeDelta::seconds(1),
                close_time: timestamp,
            }),
            Self::Mark => MarketEvent::MarkPrice(MarkPriceUpdate {
                symbol,
                venue,
                timestamp,
                mark_price: price,
            }),
        }
    }
}

fn instrument(symbol: &str, venue: Venue) -> Instrument {
    Instrument::new(
        symbol,
        MarketType::Crypto,
        venue,
        AssetClass::Spot,
        Some("BTC".into()),
        Some("USDT".into()),
        dec!(0.01),
        dec!(0.001),
        Decimal::ONE,
    )
    .unwrap()
}

fn universe() -> Vec<Instrument> {
    vec![
        instrument("BTCUSDT", Venue::Binance),
        instrument("ETHUSDT", Venue::Binance),
        instrument("BTCUSDT", Venue::Okx),
    ]
}

fn fixture() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/scoped_observation_admission.drift")
}

fn strategy(mode: Mode, instruments: &[Instrument]) -> DriftScriptStrategy {
    match mode {
        Mode::Scoped => DriftScriptStrategy::from_file_with_scoped_checkpoints(
            &fixture(),
            HashMap::new(),
            instruments,
        ),
        Mode::Global => DriftScriptStrategy::from_file_with_scoped_global_checkpoints(
            &fixture(),
            HashMap::new(),
            instruments,
        ),
    }
    .unwrap()
}

fn at(n: i64) -> DateTime<Utc> {
    DateTime::from_timestamp(1_767_225_600, 0).unwrap() + TimeDelta::seconds(n)
}

fn cursor(n: i64) -> StateCursor {
    StateCursor {
        ordinal: n as u64,
        observed_at: at(n),
    }
}

fn identity(s: &DriftScriptStrategy) -> StateIdentity {
    StateIdentity {
        strategy: "scoped-observation-admission".into(),
        revision: "v1".into(),
        config_sha256: s.scoped_config_sha256().unwrap().into(),
        scope: "offline:observation-admission".into(),
        payload_version: s.checkpoint_schema_version().unwrap(),
    }
}

fn snapshot(s: &DriftScriptStrategy, n: i64) -> Vec<u8> {
    checkpoint::capture(s, identity(s), cursor(n)).unwrap()
}

fn step_at(
    s: &mut DriftScriptStrategy,
    event: &MarketEvent,
    metadata: Option<&Instrument>,
    now: DateTime<Utc>,
) -> Vec<OrderIntent> {
    let rules = HashMap::new();
    let market = metadata
        .map(|i| InstrumentContext::for_event(event, std::slice::from_ref(i), &rules).unwrap());
    let ctx = StrategyContext {
        health: None,
        capital: None,
        costs: None,
        book: None,
        market,
        positions: &HashMap::new(),
        balances: &HashMap::new(),
        open_orders: &HashMap::new(),
        open_parent_orders: &HashMap::new(),
        margin_status: &HashMap::new(),
        now,
    };
    s.on_market_event(event, &ctx)
}

fn step(
    s: &mut DriftScriptStrategy,
    event: &MarketEvent,
    metadata: Option<&Instrument>,
    n: i64,
) -> Vec<OrderIntent> {
    step_at(s, event, metadata, at(n))
}

fn assert_intent(intents: &[OrderIntent], i: &Instrument, quantity: Decimal) {
    assert_eq!(intents.len(), 1, "{intents:?}");
    let intent = &intents[0];
    assert_eq!(intent.symbol, i.symbol);
    assert_eq!(intent.venue, i.venue);
    assert_eq!(intent.asset_class, AssetClass::Spot);
    assert_eq!(intent.side, Side::Buy);
    assert_eq!(intent.quantity, quantity);
}

fn compare(a: &[OrderIntent], b: &[OrderIntent]) {
    assert_eq!(a.len(), b.len());
    for (a, b) in a.iter().zip(b) {
        assert_eq!(a.symbol, b.symbol);
        assert_eq!(a.venue, b.venue);
        assert_eq!(a.asset_class, b.asset_class);
        assert_eq!(a.side, b.side);
        assert_eq!(a.order_type, b.order_type);
        assert_eq!(a.quantity, b.quantity);
        assert_eq!(a.price, b.price);
        assert_eq!(a.stop_price, b.stop_price);
        assert_eq!(a.routing, b.routing);
        assert!(a.execution_algo.is_none() && b.execution_algo.is_none());
        assert_eq!(a.leverage, b.leverage);
        assert_eq!(a.margin_mode, b.margin_mode);
    }
}

#[test]
fn every_event_kind_rejects_one_nanosecond_before_availability() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let _guard = rt.enter();
    let u = universe();
    for mode in MODES {
        for kind in KINDS {
            for metadata in [None, Some(&u[0])] {
                let mut s = strategy(mode, &u);
                let before = snapshot(&s, 1);
                let e = kind.event(&u[0], 2, dec!(999));
                assert!(
                    step_at(&mut s, &e, metadata, at(2) - TimeDelta::nanoseconds(1)).is_empty(),
                    "{mode:?} {kind:?}"
                );
                assert_eq!(snapshot(&s, 1), before, "{mode:?} {kind:?}");
                assert!(!s.current_params().contains_key(kind.param()));
                // The exact availability boundary is admitted.
                let e = kind.event(&u[0], 2, dec!(100));
                assert!(step(&mut s, &e, metadata, 2).is_empty());
                assert_eq!(s.current_params()[kind.param()], dec!(2));
                assert_ne!(snapshot(&s, 2), before);
                let e = kind.event(&u[0], 3, dec!(102));
                let expected = match kind {
                    Kind::Depth => dec!(15),
                    _ => dec!(106),
                };
                assert_intent(&step(&mut s, &e, metadata, 3), &u[0], expected);
            }
        }
    }
}

#[test]
fn preavailability_refusal_cannot_emit_intent_after_warmup() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let _guard = rt.enter();
    let u = universe();
    for mode in MODES {
        for kind in KINDS {
            let mut s = strategy(mode, &u);
            let first = Kind::Trade.event(&u[0], 1, dec!(100));
            assert!(step(&mut s, &first, Some(&u[0]), 1).is_empty());
            let before = snapshot(&s, 1);
            let e = kind.event(&u[0], 4, dec!(999));
            assert!(step(&mut s, &e, Some(&u[0]), 3).is_empty());
            assert_eq!(snapshot(&s, 1), before);
            let e = Kind::Trade.event(&u[0], 3, dec!(102));
            assert_intent(&step(&mut s, &e, Some(&u[0]), 3), &u[0], dec!(106));
        }
    }
}

#[test]
fn invalid_bar_duration_never_enters_any_scoped_domain() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let _guard = rt.enter();
    let u = universe();
    for mode in MODES {
        let mut s = strategy(mode, &u);
        let before = snapshot(&s, 1);
        for open in [at(2), at(3)] {
            let mut e = Kind::Bar.event(&u[0], 2, dec!(100));
            if let MarketEvent::Bar(b) = &mut e {
                b.open_time = open;
            }
            assert!(step(&mut s, &e, Some(&u[0]), 4).is_empty());
            assert_eq!(snapshot(&s, 1), before);
            assert_eq!(
                s.warmup_observation(&e, at(4)),
                Err(WarmupError::Observation)
            );
            assert_eq!(snapshot(&s, 1), before);
        }
        let first = Kind::Bar.event(&u[0], 5, dec!(100));
        let second = Kind::Bar.event(&u[0], 6, dec!(102));
        assert!(step(&mut s, &first, Some(&u[0]), 5).is_empty());
        assert_intent(&step(&mut s, &second, Some(&u[0]), 6), &u[0], dec!(106));
    }
}

#[test]
fn mixed_instruments_and_event_kinds_match_unpolluted_reference() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let _guard = rt.enter();
    let u = universe();
    for mode in MODES {
        let mut a = strategy(mode, &u);
        let mut b = strategy(mode, &u);
        for n in 1..=30 {
            let i = &u[n as usize % u.len()];
            let kind = KINDS[n as usize % KINDS.len()];
            let price = Decimal::from(100 + n);
            for wrong in &u {
                let premature = kind.event(wrong, n + 1, dec!(999));
                let before = snapshot(&a, n);
                assert!(step(&mut a, &premature, Some(wrong), n).is_empty());
                assert_eq!(snapshot(&a, n), before);
            }
            let e = kind.event(i, n, price);
            compare(&step(&mut a, &e, Some(i), n), &step(&mut b, &e, Some(i), n));
            assert_eq!(snapshot(&a, n), snapshot(&b, n));
        }
    }
}

#[test]
fn offline_warmup_and_ordinary_admission_have_matching_boundaries() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let _guard = rt.enter();
    let u = universe();
    for mode in MODES {
        let mut warmed = strategy(mode, &u);
        let mut ordinary = strategy(mode, &u);
        for n in 1..=15 {
            let i = &u[n as usize % u.len()];
            let kind = KINDS[n as usize % KINDS.len()];
            let e = kind.event(i, n, Decimal::from(100 + n));
            let early = at(n) - TimeDelta::nanoseconds(1);
            assert_eq!(
                warmed.warmup_observation(&e, early),
                Err(WarmupError::Observation)
            );
            assert!(step_at(&mut ordinary, &e, Some(i), early).is_empty());
            assert_eq!(snapshot(&warmed, n), snapshot(&ordinary, n));
            warmed.warmup_observation(&e, at(n)).unwrap();
            step(&mut ordinary, &e, Some(i), n);
            assert_eq!(snapshot(&warmed, n), snapshot(&ordinary, n));
        }
    }
}

#[test]
fn restore_retains_admission_and_per_venue_independence() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let _guard = rt.enter();
    let u = universe();
    for mode in MODES {
        let mut original = strategy(mode, &u);
        for (index, i) in u.iter().enumerate() {
            let n = index as i64 + 1;
            let price = Decimal::from(100 * n);
            let e = Kind::Trade.event(i, n, price);
            assert!(step(&mut original, &e, Some(i), n).is_empty());
        }
        let saved = snapshot(&original, 3);
        let mut restored = strategy(mode, &u);
        checkpoint::restore(
            &mut restored,
            strategy(mode, &u),
            &saved,
            &identity(&original),
            cursor(3),
        )
        .unwrap();
        assert_eq!(snapshot(&restored, 3), saved);
        for kind in KINDS {
            let e = kind.event(&u[2], 7, dec!(999));
            assert!(step(&mut restored, &e, Some(&u[2]), 6).is_empty());
        }
        assert_eq!(snapshot(&restored, 3), saved);
        for (index, i) in u.iter().enumerate() {
            let n = index as i64 + 4;
            let price = Decimal::from(100 * (index as i64 + 1) + 2);
            let e = Kind::Trade.event(i, n, price);
            let actual = step(&mut restored, &e, Some(i), n);
            let expected = step(&mut original, &e, Some(i), n);
            assert_intent(&actual, i, Decimal::from(100 * (index as i64 + 1) + 6));
            compare(&actual, &expected);
            assert_eq!(snapshot(&restored, n), snapshot(&original, n));
        }
    }
}

#[test]
fn legacy_constructor_does_not_change_observation_admission() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let _guard = rt.enter();
    let u = universe();
    let mut s = DriftScriptStrategy::from_file(&fixture()).unwrap();
    let first = Kind::Trade.event(&u[0], 2, dec!(100));
    let second = Kind::Trade.event(&u[0], 4, dec!(102));
    assert!(step(&mut s, &first, None, 1).is_empty());
    assert_intent(&step(&mut s, &second, None, 3), &u[0], dec!(106));
    assert!(s.scoped_config_sha256().is_none());
}

#[test]
fn delayed_observation_and_equal_decision_clock_remain_supported() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let _guard = rt.enter();
    let u = universe();
    for mode in MODES {
        for kind in KINDS {
            let mut s = strategy(mode, &u);
            // A later decision clock is not a request to discard late data.
            let first = kind.event(&u[0], 1, dec!(100));
            let second = kind.event(&u[0], 2, dec!(102));
            assert!(step(&mut s, &first, Some(&u[0]), 5).is_empty());
            let before = snapshot(&s, 5);
            let future = kind.event(&u[0], 6, dec!(999));
            assert!(step(&mut s, &future, Some(&u[0]), 5).is_empty());
            assert_eq!(snapshot(&s, 5), before);
            let expected = match kind {
                Kind::Depth => dec!(15),
                _ => dec!(106),
            };
            assert_intent(&step(&mut s, &second, Some(&u[0]), 5), &u[0], expected);
        }
    }
}
