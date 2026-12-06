use std::collections::HashMap;
use std::path::PathBuf;

use apexes_core::{AssetClass, MarginMode, MarketEvent, OrderType, Side, TradeEvent, Venue};
use apexes_strategy::drift_dsl::DriftScriptStrategy;
use apexes_strategy::{Position, Strategy, StrategyContext};
use chrono::Utc;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;

fn fixture() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/futures_explicit_terms.drift")
}

fn with_runtime<T>(f: impl FnOnce() -> T) -> T {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let _guard = runtime.enter();
    f()
}

fn with_strategy<T>(
    overrides: HashMap<String, Decimal>,
    f: impl FnOnce(&mut DriftScriptStrategy) -> T,
) -> T {
    with_runtime(|| {
        let mut strategy =
            DriftScriptStrategy::from_file_with_params(&fixture(), overrides).unwrap();
        f(&mut strategy)
    })
}

fn event(symbol: &str) -> MarketEvent {
    MarketEvent::Trade(TradeEvent {
        symbol: symbol.into(),
        venue: Venue::Binance,
        price: dec!(100),
        quantity: dec!(1),
        side: Some(Side::Buy),
        trade_id: Some("fixture:1".into()),
        timestamp: Utc::now(),
    })
}

fn intents(
    strategy: &mut DriftScriptStrategy,
    positions: &HashMap<String, Position>,
    event: &MarketEvent,
) -> Vec<apexes_strategy::OrderIntent> {
    strategy.on_market_event(
        event,
        &StrategyContext {
            health: None,
            capital: None,
            costs: None,
            book: None,
            market: None,
            positions,
            balances: &HashMap::new(),
            open_orders: &HashMap::new(),
            open_parent_orders: &HashMap::new(),
            margin_status: &HashMap::new(),
            now: Utc::now(),
        },
    )
}

fn overrides(fields: &[(&str, Decimal)]) -> HashMap<String, Decimal> {
    fields
        .iter()
        .map(|(key, value)| ((*key).to_owned(), *value))
        .collect()
}

#[test]
fn explicit_long_and_short_intents_survive_interpreter_conversion() {
    for (short, side) in [(dec!(0), Side::Buy), (dec!(1), Side::Sell)] {
        with_strategy(overrides(&[("short", short)]), |strategy| {
            let events = intents(strategy, &HashMap::new(), &event("BTCUSDT"));
            assert_eq!(events.len(), 1);
            let order = &events[0];
            assert_eq!(order.symbol, "BTCUSDT");
            assert_eq!(order.asset_class, AssetClass::Perpetual);
            assert_eq!(order.venue, Venue::Binance);
            assert_eq!(order.order_type, OrderType::Market);
            assert_eq!(order.side, side);
            assert_eq!(order.leverage, Some(dec!(2)));
            assert_eq!(order.margin_mode, Some(MarginMode::Isolated));
        });
    }
}

#[test]
fn explicit_cross_and_limit_terms() {
    with_strategy(
        overrides(&[
            ("cross", dec!(1)),
            ("limit_order", dec!(1)),
            ("leverage", dec!(5)),
        ]),
        |strategy| {
            let events = intents(strategy, &HashMap::new(), &event("BTCUSDT"));
            assert_eq!(events.len(), 1);
            assert_eq!(events[0].order_type, OrderType::Limit);
            assert_eq!(events[0].price, Some(dec!(100)));
            assert_eq!(events[0].leverage, Some(dec!(5)));
            assert_eq!(events[0].margin_mode, Some(MarginMode::Cross));
        },
    );
}

#[test]
fn explicit_fractional_or_out_of_policy_leverage_is_refused() {
    for leverage in [dec!(0), dec!(-1), dec!(1.5), dec!(6), dec!(125)] {
        with_strategy(overrides(&[("leverage", leverage)]), |strategy| {
            assert!(intents(strategy, &HashMap::new(), &event("BTCUSDT")).is_empty());
        });
    }
}

#[test]
fn requesting_unimplemented_protection_does_not_create_a_plain_order() {
    with_strategy(overrides(&[("reduce_only", dec!(1))]), |strategy| {
        assert!(intents(strategy, &HashMap::new(), &event("BTCUSDT")).is_empty());
    });
}

#[test]
fn no_opening_intent_when_a_position_exists_in_either_direction() {
    for quantity in [dec!(1), dec!(-1)] {
        let positions = HashMap::from([(
            "BTCUSDT".to_owned(),
            Position {
                symbol: "BTCUSDT".into(),
                quantity,
                average_entry_price: dec!(100),
                leverage: Some(dec!(2)),
                margin_mode: Some(MarginMode::Isolated),
                allocated_margin: dec!(50),
            },
        )]);
        with_strategy(HashMap::new(), |strategy| {
            assert!(intents(strategy, &positions, &event("BTCUSDT")).is_empty());
        });
    }
}

#[test]
fn invalid_symbol_does_not_open_an_order() {
    with_strategy(HashMap::new(), |strategy| {
        assert!(intents(strategy, &HashMap::new(), &event("BTCUSD")).is_empty());
    });
}

#[test]
fn incomplete_explicit_terms_are_not_defaulted() {
    for field in ["omit_margin", "omit_leverage"] {
        with_strategy(overrides(&[(field, dec!(1))]), |strategy| {
            assert!(intents(strategy, &HashMap::new(), &event("BTCUSDT")).is_empty());
        });
    }
}

#[test]
fn legacy_spot_fixture_is_unchanged() {
    with_runtime(|| {
        let mut strategy = DriftScriptStrategy::from_file(
            &PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/always_buy.drift"),
        )
        .unwrap();
        let events = intents(&mut strategy, &HashMap::new(), &event("BTCUSDT"));
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].asset_class, AssetClass::Spot);
        assert_eq!(events[0].leverage, None);
        assert_eq!(events[0].margin_mode, None);
    });
}
