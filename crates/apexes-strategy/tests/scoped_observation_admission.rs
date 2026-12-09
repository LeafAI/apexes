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
                source: None,
                asset_class: None,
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

                funding: None,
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

// The causal-admission matrix includes derivative mark-price events. Use
// a derivative universe for that matrix, while the unrelated Spot native
// indicator and capacity fixtures retain their original product.
fn causal_universe() -> Vec<Instrument> {
    universe()
        .into_iter()
        .map(|mut i| {
            i.asset_class = AssetClass::Perpetual;
            i
        })
        .collect()
}

fn fixture() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/scoped_observation_admission.drift")
}

fn strategy(mode: Mode, instruments: &[Instrument]) -> DriftScriptStrategy {
    strategy_from(mode, instruments, &fixture(), HashMap::new())
}

fn strategy_from(
    mode: Mode,
    instruments: &[Instrument],
    path: &std::path::Path,
    params: HashMap<String, Decimal>,
) -> DriftScriptStrategy {
    match mode {
        Mode::Scoped => {
            DriftScriptStrategy::from_file_with_scoped_checkpoints(path, params, instruments)
        }
        Mode::Global => {
            DriftScriptStrategy::from_file_with_scoped_global_checkpoints(path, params, instruments)
        }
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
        depth_book: None,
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
    assert_eq!(intent.asset_class, i.asset_class);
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
    let u = causal_universe();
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
    let u = causal_universe();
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
    let u = causal_universe();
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
    let u = causal_universe();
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
    let u = causal_universe();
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
    let u = causal_universe();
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
    let u = causal_universe();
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
    let u = causal_universe();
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

fn native_fixture() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/scoped_native_admission.drift")
}

fn native_strategy(mode: Mode, indicators: i64, instruments: &[Instrument]) -> DriftScriptStrategy {
    strategy_from(
        mode,
        instruments,
        &native_fixture(),
        HashMap::from([("mode".into(), Decimal::from(indicators))]),
    )
}

fn native_step(
    s: &mut DriftScriptStrategy,
    i: &Instrument,
    n: i64,
    price: Decimal,
) -> Vec<OrderIntent> {
    step(s, &Kind::Trade.event(i, n, price), Some(i), n)
}

fn warm_native(s: &mut DriftScriptStrategy, i: &Instrument, n: i64, price: Decimal) {
    let e = Kind::Trade.event(i, n, price);
    s.warmup_observation(&e, at(n)).unwrap();
}

#[test]
fn cancellation_drift_is_rejected_before_intents_or_state_commit() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let _guard = rt.enter();
    let u = universe();
    for mode in MODES {
        for indicator in 0..=1 {
            let mut s = native_strategy(mode, indicator, &u);
            assert!(native_step(&mut s, &u[0], 1, dec!(1000000000000)).is_empty());
            assert_eq!(native_step(&mut s, &u[0], 2, dec!(0.001)).len(), 1);
            let before = snapshot(&s, 2);
            assert!(
                native_step(&mut s, &u[0], 3, dec!(0.002)).is_empty(),
                "{mode:?} {indicator}"
            );
            // Capture must still succeed. V2 also rolls back lazy params
            // and exported globals; schema V1 never included globals.
            if matches!(mode, Mode::Global) {
                assert_eq!(snapshot(&s, 2), before);
                assert!(!s.current_params().contains_key("candidate_only"));
            } else {
                assert!(checkpoint::capture(&s, identity(&s), cursor(3)).is_ok());
            }
            // A different instrument is unaffected by the refusal.
            assert!(native_step(&mut s, &u[1], 4, dec!(100)).is_empty());
            assert_eq!(native_step(&mut s, &u[1], 5, dec!(101)).len(), 1);
        }
    }
}

#[test]
fn warmup_refuses_the_same_native_transition() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let _guard = rt.enter();
    let u = universe();
    for mode in MODES {
        for indicator in 0..=1 {
            let mut s = native_strategy(mode, indicator, &u);
            warm_native(&mut s, &u[0], 1, dec!(1000000000000));
            warm_native(&mut s, &u[0], 2, dec!(0.001));
            let before = snapshot(&s, 2);
            let e = Kind::Trade.event(&u[0], 3, dec!(0.002));
            assert_eq!(s.warmup_observation(&e, at(3)), Err(WarmupError::State));
            if matches!(mode, Mode::Global) {
                assert_eq!(snapshot(&s, 2), before);
            }
            assert!(checkpoint::capture(&s, identity(&s), cursor(3)).is_ok());
        }
    }
}

fn native_payload(s: &DriftScriptStrategy) -> serde_json::Value {
    serde_json::from_str(&s.checkpoint_payload().unwrap()).unwrap()
}

#[test]
fn refused_native_write_does_not_change_scoped_payload_in_either_schema() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let _guard = rt.enter();
    let u = universe();
    for mode in MODES {
        for indicator in 0..=1 {
            let mut s = native_strategy(mode, indicator, &u);
            native_step(&mut s, &u[0], 1, dec!(1000000000000));
            native_step(&mut s, &u[0], 2, dec!(0.001));
            let before = native_payload(&s);
            for n in 3..=6 {
                assert!(native_step(&mut s, &u[0], n, dec!(0.002)).is_empty());
                let after = native_payload(&s);
                assert_eq!(after["state"], before["state"]);
                if matches!(mode, Mode::Global) {
                    assert_eq!(after, before);
                }
            }
            // The original high-price observation must still be in the
            // rolling window. An admissible transition can resume from it.
            assert_eq!(native_step(&mut s, &u[0], 7, dec!(1000000000000)).len(), 1);
            assert_ne!(native_payload(&s)["state"], before["state"]);
        }
    }
}

#[test]
fn refused_native_write_then_same_clock_valid_write_matches_reference() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let _guard = rt.enter();
    let u = universe();
    for indicator in 0..=1 {
        let mut actual = native_strategy(Mode::Global, indicator, &u);
        let mut reference = native_strategy(Mode::Global, indicator, &u);
        for (n, price) in [(1, dec!(1000000000000)), (2, dec!(0.001))] {
            compare(
                &native_step(&mut actual, &u[0], n, price),
                &native_step(&mut reference, &u[0], n, price),
            );
        }
        assert!(native_step(&mut actual, &u[0], 3, dec!(0.002)).is_empty());
        // Both the sibling SMA update and cooldown reservation preceded
        // the bad indicator. Neither may leak through the refused stage.
        let a = native_step(&mut actual, &u[0], 3, dec!(1000000000000));
        let b = native_step(&mut reference, &u[0], 3, dec!(1000000000000));
        assert_intent(&a, &u[0], dec!(6));
        compare(&a, &b);
        assert_eq!(snapshot(&actual, 3), snapshot(&reference, 3));
        assert!(!actual.current_params().contains_key("candidate_only"));
    }
}

#[test]
fn checkpoint_restore_after_rejection_preserves_retry_and_venue_isolation() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let _guard = rt.enter();
    let u = universe();
    for indicator in 0..=1 {
        let mode = Mode::Global;
        let mut original = native_strategy(mode, indicator, &u);
        native_step(&mut original, &u[0], 1, dec!(1000000000000));
        native_step(&mut original, &u[2], 2, dec!(90));
        native_step(&mut original, &u[0], 3, dec!(0.001));
        assert!(native_step(&mut original, &u[0], 4, dec!(0.002)).is_empty());
        let saved = snapshot(&original, 4);
        let mut restored = native_strategy(mode, indicator, &u);
        checkpoint::restore(
            &mut restored,
            native_strategy(mode, indicator, &u),
            &saved,
            &identity(&original),
            cursor(4),
        )
        .unwrap();
        assert_eq!(snapshot(&restored, 4), saved);
        for (n, index, price) in [
            (5, 2, dec!(92)),
            (6, 0, dec!(0.002)), // both must still refuse
            (7, 0, dec!(1000000000000)),
            (8, 1, dec!(200)),
            (9, 2, dec!(93)),
            (10, 1, dec!(202)),
            (11, 0, dec!(0.001)),
            (12, 0, dec!(0.002)), // repeat the cancellation edge
        ] {
            let a = native_step(&mut original, &u[index], n, price);
            let b = native_step(&mut restored, &u[index], n, price);
            if n == 6 || n == 12 {
                assert!(a.is_empty() && b.is_empty());
            }
            compare(&a, &b);
            assert_eq!(snapshot(&original, n), snapshot(&restored, n));
        }
    }
}

#[test]
fn warmup_and_market_continuations_preserve_identical_native_admission() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let _guard = rt.enter();
    let u = universe();
    for indicator in 0..=1 {
        let mut warmed = native_strategy(Mode::Global, indicator, &u);
        let mut ordinary = native_strategy(Mode::Global, indicator, &u);
        for (n, index, price) in [
            (1, 0, dec!(1000000000000)),
            (2, 2, dec!(90)),
            (3, 0, dec!(0.001)),
            (4, 2, dec!(92)),
        ] {
            warm_native(&mut warmed, &u[index], n, price);
            native_step(&mut ordinary, &u[index], n, price);
            assert_eq!(snapshot(&warmed, n), snapshot(&ordinary, n));
        }
        let e = Kind::Trade.event(&u[0], 5, dec!(0.002));
        assert_eq!(
            warmed.warmup_observation(&e, at(5)),
            Err(WarmupError::State)
        );
        assert!(step(&mut ordinary, &e, Some(&u[0]), 5).is_empty());
        assert_eq!(snapshot(&warmed, 5), snapshot(&ordinary, 5));
        let a = native_step(&mut warmed, &u[0], 6, dec!(1000000000000));
        let b = native_step(&mut ordinary, &u[0], 6, dec!(1000000000000));
        compare(&a, &b);
        assert_eq!(snapshot(&warmed, 6), snapshot(&ordinary, 6));
    }
}

#[test]
fn legacy_unscoped_native_indicator_behavior_is_unchanged() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let _guard = rt.enter();
    let u = universe();
    for indicator in 0..=1 {
        let mut s = DriftScriptStrategy::from_file_with_params(
            &native_fixture(),
            HashMap::from([("mode".into(), Decimal::from(indicator))]),
        )
        .unwrap();
        assert!(native_step(&mut s, &u[0], 1, dec!(1000000000000)).is_empty());
        assert_intent(&native_step(&mut s, &u[0], 2, dec!(0.001)), &u[0], dec!(4));
        // Legacy callers did not opt into native restore admission.
        assert_intent(&native_step(&mut s, &u[0], 3, dec!(0.002)), &u[0], dec!(6));
        assert!(s.checkpoint_schema_version().is_none());
    }
}

fn capacity_fixture() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/scoped_checkpoint_capacity.drift")
}

fn capacity_strategy(mode: Mode, instruments: &[Instrument]) -> DriftScriptStrategy {
    strategy_from(mode, instruments, &capacity_fixture(), HashMap::new())
}

fn capacity_step(
    s: &mut DriftScriptStrategy,
    instrument: &Instrument,
    n: i64,
    price: i64,
) -> Vec<OrderIntent> {
    step(
        s,
        &Kind::Trade.event(instrument, n, Decimal::from(price)),
        Some(instrument),
        n,
    )
}

fn payload_size(s: &DriftScriptStrategy) -> usize {
    s.checkpoint_payload().unwrap().len()
}

const LIMIT: usize = checkpoint::MAX_PAYLOAD_BYTES;

// The single ASCII parameter name is not read by the script. Replacing
// that name with a longer one increases the exact compact JSON byte count
// by its length delta, with no change to the checkpoint identity.
fn padded_capacity(
    instruments: &[Instrument],
    first: bool,
    target_size_with_one_byte_padding: usize,
    extra: usize,
) -> DriftScriptStrategy {
    let mut s = capacity_strategy(Mode::Global, instruments);
    if first {
        assert_intent(
            &capacity_step(&mut s, &instruments[0], 1, 1),
            &instruments[0],
            dec!(1),
        );
    }
    let size = LIMIT - target_size_with_one_byte_padding + 1 + extra;
    s.set_param(&"p".repeat(size), Decimal::ONE).unwrap();
    s
}

#[test]
fn v2_admits_exact_payload_limit_and_rejects_one_byte_more() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let _guard = rt.enter();
    let instruments = universe();
    let mut reference = capacity_strategy(Mode::Global, &instruments);
    reference.set_param("p", Decimal::ONE).unwrap();
    capacity_step(&mut reference, &instruments[0], 1, 1);
    let before_size = payload_size(&reference);
    assert_intent(
        &capacity_step(&mut reference, &instruments[0], 2, 2),
        &instruments[0],
        dec!(2),
    );
    let size = payload_size(&reference);
    assert!(size > before_size + 1);
    for extra in [0, 1] {
        let mut actual = padded_capacity(&instruments, true, size, extra);
        let before = snapshot(&actual, 1);
        let result = capacity_step(&mut actual, &instruments[0], 2, 2);
        if extra == 0 {
            assert_intent(&result, &instruments[0], dec!(2));
            assert_eq!(payload_size(&actual), LIMIT);
            assert!(checkpoint::capture(&actual, identity(&actual), cursor(2)).is_ok());
        } else {
            assert!(result.is_empty());
            assert_eq!(snapshot(&actual, 1), before);
            assert!(!actual.current_params().contains_key("growth_only"));
            // Retry at the same decision clock with a smaller state image:
            // the failed stage must not consume its cooldown or globals.
            assert_intent(
                &capacity_step(&mut actual, &instruments[0], 2, 3),
                &instruments[0],
                dec!(2),
            );
            assert!(payload_size(&actual) < LIMIT);
        }
    }
}

#[test]
fn v2_budget_accounts_for_new_scope_and_replacement_without_double_counting() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let _guard = rt.enter();
    let instruments = universe();
    let mut reference = capacity_strategy(Mode::Global, &instruments);
    reference.set_param("p", Decimal::ONE).unwrap();
    capacity_step(&mut reference, &instruments[0], 1, 1);
    capacity_step(&mut reference, &instruments[1], 2, 2);
    let target = payload_size(&reference);
    let mut actual = padded_capacity(&instruments, true, target, 0);
    assert_intent(
        &capacity_step(&mut actual, &instruments[1], 2, 2),
        &instruments[1],
        dec!(2),
    );
    assert_eq!(payload_size(&actual), LIMIT);
    let full = snapshot(&actual, 2);
    // A third scope cannot fit; existing entries must not be evicted.
    assert!(capacity_step(&mut actual, &instruments[2], 3, 1).is_empty());
    assert_eq!(snapshot(&actual, 2), full);
    assert_intent(
        &capacity_step(&mut actual, &instruments[1], 3, 3),
        &instruments[1],
        dec!(3),
    );
    assert!(payload_size(&actual) < LIMIT);
    assert!(checkpoint::capture(&actual, identity(&actual), cursor(3)).is_ok());
}

#[test]
fn v2_warmup_uses_exact_candidate_budget_and_rolls_back() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let _guard = rt.enter();
    let instruments = universe();
    let mut reference = capacity_strategy(Mode::Global, &instruments);
    reference.set_param("p", Decimal::ONE).unwrap();
    capacity_step(&mut reference, &instruments[0], 1, 1);
    capacity_step(&mut reference, &instruments[0], 2, 2);
    let size = payload_size(&reference);
    for extra in [0, 1] {
        let mut actual = padded_capacity(&instruments, true, size, extra);
        let before = snapshot(&actual, 1);
        let event = Kind::Trade.event(&instruments[0], 2, dec!(2));
        let result = actual.warmup_observation(&event, at(2));
        if extra == 0 {
            assert_eq!(result, Ok(()));
            assert_eq!(payload_size(&actual), LIMIT);
        } else {
            assert_eq!(result, Err(WarmupError::State));
            assert_eq!(snapshot(&actual, 1), before);
            assert!(!actual.current_params().contains_key("growth_only"));
            assert_intent(
                &capacity_step(&mut actual, &instruments[0], 2, 3),
                &instruments[0],
                dec!(2),
            );
        }
    }
}

fn capacity_outcome(s: &mut DriftScriptStrategy, intent: &OrderIntent) {
    use apexes_strategy::{AttemptStage, OrderOutcome, OrderOutcomeKind};
    s.on_order_outcome(&OrderOutcome {
        intent_id: None,
        at: at(2),
        stage: AttemptStage::Decision,
        intent,
        kind: OrderOutcomeKind::Scheduled,
    });
}

#[test]
fn v2_outcome_budget_accounts_for_globals_and_pending_declarations() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let _guard = rt.enter();
    let instruments = universe();
    let mut reference = capacity_strategy(Mode::Global, &instruments);
    reference.set_param("p", Decimal::ONE).unwrap();
    let intent = capacity_step(&mut reference, &instruments[0], 1, 1).remove(0);
    let before_size = payload_size(&reference);
    capacity_outcome(&mut reference, &intent);
    let target = payload_size(&reference);
    assert!(target > before_size);
    for extra in [0, 1] {
        let mut actual = padded_capacity(&instruments, true, target, extra);
        let before = snapshot(&actual, 1);
        capacity_outcome(&mut actual, &intent);
        if extra == 0 {
            assert_eq!(payload_size(&actual), LIMIT);
            assert_eq!(actual.current_params()["outcome_only"], dec!(8));
        } else {
            assert_eq!(snapshot(&actual, 1), before);
            assert!(!actual.current_params().contains_key("outcome_only"));
        }
    }
}

#[test]
fn v2_restore_rebuilds_derived_budget_and_matches_continuation() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let _guard = rt.enter();
    let instruments = universe();
    let mut reference = capacity_strategy(Mode::Global, &instruments);
    reference.set_param("p", Decimal::ONE).unwrap();
    capacity_step(&mut reference, &instruments[0], 1, 1);
    capacity_step(&mut reference, &instruments[1], 2, 2);
    let target = payload_size(&reference);
    let mut original = padded_capacity(&instruments, true, target, 0);
    capacity_step(&mut original, &instruments[1], 2, 2);
    let saved = snapshot(&original, 2);
    let mut restored = capacity_strategy(Mode::Global, &instruments);
    checkpoint::restore(
        &mut restored,
        capacity_strategy(Mode::Global, &instruments),
        &saved,
        &identity(&original),
        cursor(2),
    )
    .unwrap();
    assert_eq!(payload_size(&restored), LIMIT);
    assert_eq!(snapshot(&restored, 2), saved);
    for (n, instrument, price) in [(3, 2, 1), (4, 1, 3), (5, 0, 2), (6, 1, 2)] {
        let a = capacity_step(&mut original, &instruments[instrument], n, price);
        let b = capacity_step(&mut restored, &instruments[instrument], n, price);
        compare(&a, &b);
        assert_eq!(snapshot(&original, n), snapshot(&restored, n));
    }
}

#[test]
fn v2_operator_overrides_use_the_same_exact_budget_and_refuse_without_mutation() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let _guard = rt.enter();
    let instruments = universe();
    let mut reference = capacity_strategy(Mode::Global, &instruments);
    reference.set_param("p", Decimal::ONE).unwrap();
    let target = payload_size(&reference);
    let mut actual = padded_capacity(&instruments, false, target, 0);
    assert_eq!(payload_size(&actual), LIMIT);
    let before = snapshot(&actual, 1);
    assert!(actual.set_param("additional", Decimal::ONE).is_err());
    assert_eq!(snapshot(&actual, 1), before);
    assert!(!actual.current_params().contains_key("additional"));
    let key = "p".repeat(LIMIT - target + 1);
    actual.set_param(&key, dec!(2)).unwrap();
    assert_eq!(payload_size(&actual), LIMIT);
    assert_eq!(actual.current_params()[&key], dec!(2));
    let before = snapshot(&actual, 1);
    assert!(actual.set_param(&key, dec!(22)).is_err());
    assert_eq!(snapshot(&actual, 1), before);
}

#[test]
fn oversized_initial_v2_image_refused_but_v1_remains_unchanged() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let _guard = rt.enter();
    let instruments = universe();
    let params = HashMap::from([("p".repeat(LIMIT), Decimal::ONE)]);
    assert!(matches!(
        DriftScriptStrategy::from_file_with_scoped_global_checkpoints(
            &capacity_fixture(),
            params.clone(),
            &instruments
        ),
        Err(apexes_strategy::StrategyError::Checkpoint(
            checkpoint::CheckpointError::TooLarge
        ))
    ));
    let mut v1 = strategy_from(Mode::Scoped, &instruments, &capacity_fixture(), params);
    assert_eq!(v1.checkpoint_schema_version(), Some(1));
    assert!(payload_size(&v1) > LIMIT);
    assert_intent(
        &capacity_step(&mut v1, &instruments[0], 1, 1),
        &instruments[0],
        dec!(1),
    );
    assert_eq!(
        checkpoint::capture(&v1, identity(&v1), cursor(1)),
        Err(checkpoint::CheckpointError::TooLarge)
    );
}
