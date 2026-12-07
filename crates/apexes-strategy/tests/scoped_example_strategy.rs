//! F04.01: the opt-in example migration preserves the original decision
//! semantics while independent instruments have independent warm-up windows.

use apexes_core::{AssetClass, MarketEvent, OrderType, Side, TradeEvent, Venue};
use apexes_strategy::drift_dsl::DriftScriptStrategy;
use apexes_strategy::{OrderIntent, OrderRouting, Position, Strategy, StrategyContext};
use chrono::{TimeDelta, TimeZone, Utc};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use std::{collections::HashMap, path::PathBuf};

fn load(name: &str) -> DriftScriptStrategy {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../deploy")
        .join(name);
    DriftScriptStrategy::from_file(&path).unwrap()
}

fn trade(symbol: &str, price: Decimal, tick: i64) -> MarketEvent {
    MarketEvent::Trade(TradeEvent {
        symbol: symbol.into(),
        venue: Venue::Binance,
        price,
        quantity: Decimal::ONE,
        side: None,
        trade_id: Some(tick.to_string()),
        timestamp: Utc.with_ymd_and_hms(2026, 1, 1, 0, 0, 0).unwrap() + TimeDelta::seconds(tick),
    })
}

fn step(
    strategy: &mut DriftScriptStrategy,
    event: &MarketEvent,
    positions: &HashMap<String, Position>,
) -> Vec<OrderIntent> {
    let MarketEvent::Trade(trade) = event else {
        unreachable!("trade fixture");
    };
    let ctx = StrategyContext {
        health: None,
        capital: None,
        costs: None,
        book: None,
        depth_book: None,
        market: None,
        positions,
        balances: &HashMap::new(),
        open_orders: &HashMap::new(),
        open_parent_orders: &HashMap::new(),
        margin_status: &HashMap::new(),
        now: trade.timestamp,
    };
    strategy.on_market_event(event, &ctx)
}

fn compare(actual: &[OrderIntent], expected: &[OrderIntent]) {
    assert_eq!(actual.len(), expected.len(), "{actual:?} vs {expected:?}");
    for (a, b) in actual.iter().zip(expected) {
        assert_eq!(a.symbol, b.symbol);
        assert_eq!(a.venue, b.venue);
        assert_eq!(a.asset_class, AssetClass::Spot);
        assert_eq!(a.asset_class, b.asset_class);
        assert_eq!(a.side, b.side);
        assert_eq!(a.order_type, OrderType::Market);
        assert_eq!(a.order_type, b.order_type);
        assert_eq!(a.quantity, b.quantity);
        assert_eq!(a.price, b.price);
        assert_eq!(a.stop_price, b.stop_price);
        assert!(a.execution_algo.is_none() && b.execution_algo.is_none());
        assert_eq!(a.routing, OrderRouting::Fixed);
        assert_eq!(a.routing, b.routing);
        assert_eq!(a.leverage, b.leverage);
        assert_eq!(a.margin_mode, b.margin_mode);
    }
}

fn position(symbol: &str, quantity: Decimal, price: Decimal) -> Position {
    Position {
        symbol: symbol.into(),
        quantity,
        average_entry_price: price,
        leverage: None,
        margin_mode: None,
        allocated_margin: Decimal::ZERO,
    }
}

struct Harness {
    scoped: DriftScriptStrategy,
    btc: DriftScriptStrategy,
    eth: DriftScriptStrategy,
    positions: HashMap<String, Position>,
    tick: i64,
}

impl Harness {
    fn new() -> Self {
        Self {
            scoped: load("strategy.example.scoped.drift"),
            btc: load("strategy.example.drift"),
            eth: load("strategy.example.drift"),
            positions: HashMap::new(),
            tick: 0,
        }
    }

    fn tick(&mut self, symbol: &str, price: Decimal) -> Vec<OrderIntent> {
        self.tick += 1;
        let event = trade(symbol, price, self.tick);
        let legacy = match symbol {
            "BTCUSDT" => &mut self.btc,
            "ETHUSDT" => &mut self.eth,
            _ => unreachable!("fixture symbol"),
        };
        let local: HashMap<_, _> = self
            .positions
            .get(symbol)
            .map(|p| (symbol.to_owned(), p.clone()))
            .into_iter()
            .collect();
        let expected = step(legacy, &event, &local);
        let actual = step(&mut self.scoped, &event, &self.positions);
        compare(&actual, &expected);
        actual
    }

    fn set_param(&mut self, name: &str, value: Decimal) {
        for strategy in [&mut self.scoped, &mut self.btc, &mut self.eth] {
            strategy.set_param(name, value).unwrap();
        }
    }
}

#[test]
fn interleaved_symbols_match_separate_legacy_sessions() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let _guard = rt.enter();
    let mut h = Harness::new();

    // Different price scales and asymmetric event counts. ETH must not
    // borrow BTC's warm-up, and BTC must not borrow ETH's much lower prices.
    for _ in 0..19 {
        assert!(h.tick("BTCUSDT", dec!(1000)).is_empty());
    }
    for _ in 0..5 {
        assert!(h.tick("ETHUSDT", dec!(100)).is_empty());
    }
    let buys = h.tick("BTCUSDT", dec!(2000));
    assert_eq!(buys.len(), 1);
    assert_eq!(buys[0].side, Side::Buy);
    assert_eq!(buys[0].quantity, dec!(0.01));
    h.positions.insert(
        "BTCUSDT".into(),
        position("BTCUSDT", buys[0].quantity, dec!(2000)),
    );

    for _ in 0..14 {
        assert!(h.tick("ETHUSDT", dec!(100)).is_empty());
    }
    let buys = h.tick("ETHUSDT", dec!(200));
    assert_eq!(buys.len(), 1);
    assert_eq!(buys[0].side, Side::Buy);
    assert_eq!(buys[0].quantity, dec!(0.1));
    h.positions.insert(
        "ETHUSDT".into(),
        position("ETHUSDT", buys[0].quantity, dec!(200)),
    );

    let sells = h.tick("BTCUSDT", dec!(500));
    assert_eq!(sells.len(), 1);
    assert_eq!(sells[0].side, Side::Sell);
    assert_eq!(sells[0].quantity, dec!(0.01));
    h.positions.remove("BTCUSDT");

    // Hot disable affects both symbols, without transferring positions.
    h.set_param("enabled", Decimal::ZERO);
    assert!(h.tick("BTCUSDT", dec!(3000)).is_empty());
    let sells = h.tick("ETHUSDT", dec!(300));
    assert_eq!(sells.len(), 1);
    assert_eq!(sells[0].side, Side::Sell);
    assert_eq!(sells[0].quantity, dec!(0.1));
    h.positions.remove("ETHUSDT");

    h.set_param("enabled", Decimal::ONE);
    h.set_param("notional", dec!(40));
    let buys = h.tick("BTCUSDT", dec!(2000));
    assert_eq!(buys.len(), 1);
    assert_eq!(buys[0].quantity, dec!(0.02));
}

#[test]
fn new_scoped_instance_starts_cold_after_interleaved_warmup() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let _guard = rt.enter();
    let mut h = Harness::new();
    for _ in 0..19 {
        assert!(h.tick("BTCUSDT", dec!(1000)).is_empty());
        assert!(h.tick("ETHUSDT", dec!(100)).is_empty());
    }
    assert_eq!(h.tick("BTCUSDT", dec!(2000)).len(), 1);
    assert_eq!(h.tick("ETHUSDT", dec!(200)).len(), 1);

    let mut fresh = Harness::new();
    assert!(fresh.tick("BTCUSDT", dec!(2000)).is_empty());
    assert!(fresh.tick("ETHUSDT", dec!(200)).is_empty());
}
