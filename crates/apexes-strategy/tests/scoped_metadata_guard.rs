//! Explicit scoped checkpoint metadata is immutable for callback admission.
//! These tests use synthetic intents only, never exchange connections.
use apexes_core::{
    AssetClass, Instrument, MarketEvent, MarketType, OrderType, Side, SymbolRules, TradeEvent,
    Venue,
};
use apexes_strategy::{
    InstrumentContext, OrderIntent, Strategy, StrategyContext,
    checkpoint::{self, StateCursor, StateIdentity},
    drift_dsl::DriftScriptStrategy,
};
use chrono::{DateTime, TimeDelta, Utc};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use std::{collections::HashMap, path::PathBuf};

#[derive(Clone, Copy, Debug)]
enum Mode {
    Scoped,
    ScopedGlobal,
}

const MODES: [Mode; 2] = [Mode::Scoped, Mode::ScopedGlobal];

fn fixture() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/scoped_metadata_guard.drift")
}

fn instrument(symbol: &str, base: &str, venue: Venue) -> Instrument {
    Instrument::new(
        symbol,
        MarketType::Crypto,
        venue,
        AssetClass::Spot,
        Some(base.into()),
        Some("USDT".into()),
        dec!(0.01),
        dec!(0.001),
        Decimal::ONE,
    )
    .unwrap()
}

fn universe() -> Vec<Instrument> {
    vec![
        instrument("BTCUSDT", "BTC", Venue::Binance),
        instrument("ETHUSDT", "ETH", Venue::Binance),
    ]
}

fn strategy(mode: Mode, instruments: &[Instrument]) -> DriftScriptStrategy {
    let path = fixture();
    match mode {
        Mode::Scoped => DriftScriptStrategy::from_file_with_scoped_checkpoints(
            &path,
            HashMap::new(),
            instruments,
        ),
        Mode::ScopedGlobal => DriftScriptStrategy::from_file_with_scoped_global_checkpoints(
            &path,
            HashMap::new(),
            instruments,
        ),
    }
    .unwrap()
}

fn at(n: u64) -> DateTime<Utc> {
    DateTime::from_timestamp(1_767_225_600, 0).unwrap() + TimeDelta::milliseconds(n as i64 * 1000)
}

fn cursor(n: u64) -> StateCursor {
    StateCursor {
        ordinal: n,
        observed_at: at(n),
    }
}

fn trade(instrument: &Instrument, n: u64, price: Decimal) -> MarketEvent {
    MarketEvent::Trade(TradeEvent {
        symbol: instrument.symbol.clone(),
        venue: instrument.venue,
        price,
        quantity: Decimal::ONE,
        side: None,
        trade_id: Some(n.to_string()),
        timestamp: at(n),
    })
}

fn identity(s: &DriftScriptStrategy) -> StateIdentity {
    StateIdentity {
        strategy: "scoped-metadata-guard".into(),
        revision: "v1".into(),
        config_sha256: s.scoped_config_sha256().unwrap().into(),
        scope: "offline:scope-guard".into(),
        payload_version: s.checkpoint_schema_version().unwrap(),
    }
}

fn snapshot(s: &DriftScriptStrategy, n: u64) -> Vec<u8> {
    checkpoint::capture(s, identity(s), cursor(n)).unwrap()
}

fn invoke(
    s: &mut DriftScriptStrategy,
    event: &MarketEvent,
    market: Option<InstrumentContext<'_>>,
    now: DateTime<Utc>,
) -> Vec<OrderIntent> {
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
    n: u64,
) -> Vec<OrderIntent> {
    let rules = HashMap::new();
    let market = metadata
        .map(|i| InstrumentContext::for_event(event, std::slice::from_ref(i), &rules).unwrap());
    invoke(s, event, market, at(n))
}

fn compare(a: &[OrderIntent], b: &[OrderIntent]) {
    assert_eq!(a.len(), b.len(), "{a:?} vs {b:?}");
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

fn assert_intent(intents: &[OrderIntent], instrument: &Instrument, quantity: Decimal) {
    assert_eq!(intents.len(), 1);
    let intent = &intents[0];
    assert_eq!(intent.symbol, instrument.symbol);
    assert_eq!(intent.venue, instrument.venue);
    assert_eq!(intent.side, Side::Buy);
    assert_eq!(intent.order_type, OrderType::Market);
    assert_eq!(intent.quantity, quantity);
}

fn metadata_variants(i: &Instrument) -> Vec<Instrument> {
    let mut changed = Vec::new();
    for case in 0..7 {
        let mut variant = i.clone();
        match case {
            0 => variant.asset_class = AssetClass::Perpetual,
            1 => variant.base_currency = Some("OTHER".into()),
            2 => variant.quote_currency = Some("USDC".into()),
            3 => variant.tick_size = dec!(0.02),
            4 => variant.lot_size = dec!(0.002),
            5 => variant.multiplier = dec!(10),
            6 => variant.base_currency = None,
            _ => unreachable!(),
        }
        changed.push(variant);
    }
    changed
}

#[test]
fn changed_metadata_never_enters_callback_or_populates_checkpoint() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let _guard = rt.enter();
    let instruments = universe();
    let btc = &instruments[0];
    for mode in MODES {
        let mut s = strategy(mode, &instruments);
        let before = snapshot(&s, 1);
        for variant in metadata_variants(btc) {
            assert!(
                step(&mut s, &trade(btc, 1, dec!(999)), Some(&variant), 1).is_empty(),
                "{mode:?}: {variant:?}"
            );
            // Use the same observation cursor: the rejected callback must
            // neither alter the checkpoint bytes nor lazily register params.
            assert_eq!(snapshot(&s, 1), before, "{mode:?}: {variant:?}");
        }
        assert!(step(&mut s, &trade(btc, 2, dec!(100)), Some(btc), 2).is_empty());
        assert_intent(
            &step(&mut s, &trade(btc, 3, dec!(102)), Some(btc), 3),
            btc,
            dec!(106), // 2 scoped calls + 2 exported calls + 101 mean + 1 hot
        );
    }
}

#[test]
fn mismatched_context_identity_and_foreign_event_are_refused() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let _guard = rt.enter();
    let instruments = universe();
    let btc = &instruments[0];
    let eth = &instruments[1];
    let foreign = instrument("BTCUSDT", "BTC", Venue::Okx);
    let rules = HashMap::new();
    for mode in MODES {
        let mut s = strategy(mode, &instruments);
        let before = snapshot(&s, 1);
        for wrong in [eth, &foreign] {
            // Construct a legitimate context for another event and supply
            // it to the BTC callback. It must not be treated as missing.
            let wrong_event = trade(wrong, 1, dec!(100));
            let context =
                InstrumentContext::for_event(&wrong_event, std::slice::from_ref(wrong), &rules)
                    .unwrap();
            assert!(invoke(&mut s, &trade(btc, 1, dec!(100)), Some(context), at(1)).is_empty());
            assert_eq!(snapshot(&s, 1), before);
        }
        assert!(step(&mut s, &trade(&foreign, 1, dec!(100)), Some(&foreign), 1).is_empty());
        assert_eq!(snapshot(&s, 1), before);
    }
}

#[test]
fn interleaved_rejections_do_not_advance_accepted_warmup_or_cooldown() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let _guard = rt.enter();
    let instruments = universe();
    let btc = &instruments[0];
    let eth = &instruments[1];
    let changed = metadata_variants(btc);
    for mode in MODES {
        let mut actual = strategy(mode, &instruments);
        let mut reference = strategy(mode, &instruments);
        for (n, i, price) in [
            (1, btc, dec!(100)),
            (2, eth, dec!(20)),
            (4, btc, dec!(102)),
            (6, eth, dec!(22)),
            (8, btc, dec!(104)),
        ] {
            let event = trade(i, n, price);
            let a = step(&mut actual, &event, Some(i), n);
            let b = step(&mut reference, &event, Some(i), n);
            compare(&a, &b);
            let before = snapshot(&actual, n);
            for variant in &changed {
                let wrong = trade(btc, n, dec!(900));
                assert!(step(&mut actual, &wrong, Some(variant), n).is_empty());
            }
            assert_eq!(snapshot(&actual, n), before);
            assert_eq!(snapshot(&actual, n), snapshot(&reference, n));
        }
    }
}

#[test]
fn optional_metadata_and_numerically_equal_decimal_metadata_remain_supported() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let _guard = rt.enter();
    let instruments = universe();
    let btc = &instruments[0];
    let mut equal = btc.clone();
    equal.tick_size = dec!(0.0100);
    equal.lot_size = dec!(0.00100);
    for mode in MODES {
        let mut s = strategy(mode, &instruments);
        assert!(step(&mut s, &trade(btc, 1, dec!(100)), None, 1).is_empty());
        assert_intent(
            &step(&mut s, &trade(btc, 2, dec!(102)), Some(&equal), 2),
            btc,
            dec!(106),
        );
    }
}

#[test]
fn session_rule_snapshot_changes_do_not_change_configured_instrument_identity() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let _guard = rt.enter();
    let instruments = universe();
    let btc = &instruments[0];
    for mode in MODES {
        let mut s = strategy(mode, &instruments);
        for (n, step_size) in [(1, dec!(0.001)), (2, dec!(0.002))] {
            let event = trade(btc, n, dec!(100));
            let rules = HashMap::from([(
                btc.symbol.clone(),
                SymbolRules {
                    quantity_step: step_size,
                    min_quantity: step_size,
                    max_quantity: dec!(1000),
                    price_tick: dec!(0.01),
                    min_notional: dec!(5),
                },
            )]);
            let market = InstrumentContext::for_event(&event, &instruments, &rules).unwrap();
            let result = invoke(&mut s, &event, Some(market), at(n));
            if n == 1 {
                assert!(result.is_empty());
            } else {
                assert_intent(&result, btc, dec!(105));
            }
        }
    }
}

#[test]
fn legacy_unscoped_constructor_keeps_existing_callback_behavior() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let _guard = rt.enter();
    let instruments = universe();
    let btc = &instruments[0];
    let mut s = DriftScriptStrategy::from_file(&fixture()).unwrap();
    let changed = &metadata_variants(btc)[0];
    assert!(step(&mut s, &trade(btc, 1, dec!(100)), Some(changed), 1).is_empty());
    assert_intent(
        &step(&mut s, &trade(btc, 2, dec!(102)), Some(changed), 2),
        btc,
        dec!(106),
    );
    assert!(s.scoped_config_sha256().is_none());
}

#[test]
fn restored_candidate_preserves_guard_and_committed_state() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let _guard = rt.enter();
    let instruments = universe();
    let btc = &instruments[0];
    // Use exported-global mode so every fixture state domain is captured.
    let mode = Mode::ScopedGlobal;
    let mut reference = strategy(mode, &instruments);
    assert!(step(&mut reference, &trade(btc, 1, dec!(100)), Some(btc), 1).is_empty());
    let selected = snapshot(&reference, 1);
    let id = identity(&reference);
    let mut restored = strategy(mode, &instruments);
    checkpoint::restore(
        &mut restored,
        strategy(mode, &instruments),
        &selected,
        &id,
        cursor(1),
    )
    .unwrap();
    assert_eq!(snapshot(&restored, 1), selected);
    for variant in metadata_variants(btc) {
        assert!(step(&mut restored, &trade(btc, 2, dec!(999)), Some(&variant), 2).is_empty());
    }
    assert_eq!(snapshot(&restored, 1), selected);
    let event = trade(btc, 3, dec!(102));
    compare(
        &step(&mut restored, &event, Some(btc), 3),
        &step(&mut reference, &event, Some(btc), 3),
    );
    assert_eq!(snapshot(&restored, 3), snapshot(&reference, 3));
}

#[test]
fn changed_scope_metadata_cannot_restore_original_identity() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let _guard = rt.enter();
    let instruments = universe();
    for mode in MODES {
        let original = strategy(mode, &instruments);
        let selected = snapshot(&original, 1);
        let id = identity(&original);
        for variant in metadata_variants(&instruments[0]) {
            let changed = [variant, instruments[1].clone()];
            let mut target = strategy(mode, &changed);
            let before = snapshot(&target, 1);
            assert_ne!(identity(&target).config_sha256, id.config_sha256);
            assert!(
                checkpoint::restore(
                    &mut target,
                    strategy(mode, &changed),
                    &selected,
                    &id,
                    cursor(1)
                )
                .is_err()
            );
            assert_eq!(snapshot(&target, 1), before);
        }
    }
}
