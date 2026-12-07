use sha2::{Digest, Sha256};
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
    intents_with_orders(strategy, positions, event, &HashMap::new())
}

fn intents_with_orders(
    strategy: &mut DriftScriptStrategy,
    positions: &HashMap<String, Position>,
    event: &MarketEvent,
    orders: &HashMap<apexes_core::OrderId, apexes_core::Order>,
) -> Vec<apexes_strategy::OrderIntent> {
    strategy.on_market_event(
        event,
        &StrategyContext {
            health: None,
            capital: None,
            costs: None,
            book: None,
            depth_book: None,
            market: None,
            positions,
            balances: &HashMap::new(),
            open_orders: orders,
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

const DEMO_EXAMPLE: &str = include_str!("../../../deploy/strategy.futures-demo.example.drift");
const REDUCTION: &str = r#"
function on_market_event(event, ctx) {
    let order = {symbol:"BTCUSDT",venue:"binance",asset_class:"perpetual",
        side:"sell",order_type:"market",quantity:0.02,
        leverage:2,margin_mode:"isolated",reduce_only:true};
    return [order];
}
"#;

fn digest(source: &str) -> String {
    format!("{:x}", Sha256::digest(source.as_bytes()))
}

fn demo(source: &str, params: HashMap<String, Decimal>) -> DriftScriptStrategy {
    DriftScriptStrategy::from_verified_futures_demo_source_with_params(
        source,
        params,
        &digest(source),
        "BTCUSDT",
        2,
        MarginMode::Isolated,
    )
    .unwrap()
}

fn positions(quantity: Decimal) -> HashMap<String, Position> {
    HashMap::from([(
        "BTCUSDT".into(),
        Position {
            symbol: "BTCUSDT".into(),
            quantity,
            average_entry_price: dec!(100),
            leverage: Some(dec!(2)),
            margin_mode: Some(MarginMode::Isolated),
            allocated_margin: dec!(10),
        },
    )])
}

#[test]
fn only_explicit_source_verified_demo_constructor_admits_reduction() {
    with_runtime(|| {
        let mut generic = DriftScriptStrategy::from_verified_source_with_params(
            REDUCTION,
            HashMap::new(),
            &digest(REDUCTION),
        )
        .unwrap();
        assert!(intents(&mut generic, &positions(dec!(0.03)), &event("BTCUSDT")).is_empty());
        let mut selected = demo(REDUCTION, HashMap::new());
        let order = intents(&mut selected, &positions(dec!(0.03)), &event("BTCUSDT"));
        assert_eq!(order.len(), 1);
        assert!(order[0].reduce_only);
        assert_eq!(order[0].quantity, dec!(0.02));
        assert_eq!(order[0].side, Side::Sell);
        assert_eq!(order[0].asset_class, AssetClass::Perpetual);
        assert_eq!(order[0].leverage, Some(dec!(2)));
        assert_eq!(order[0].margin_mode, Some(MarginMode::Isolated));
        assert!(selected.checkpoint_schema_version().is_none());
        assert!(
            DriftScriptStrategy::from_verified_futures_demo_source_with_params(
                REDUCTION,
                HashMap::new(),
                &"0".repeat(64),
                "BTCUSDT",
                2,
                MarginMode::Isolated,
            )
            .is_err()
        );
        for (symbol, leverage) in [
            ("BTCUSD", 2),
            ("btcusdt", 2),
            ("BTCUSDT", 0),
            ("BTCUSDT", 6),
        ] {
            assert!(
                DriftScriptStrategy::from_verified_futures_demo_source_with_params(
                    REDUCTION,
                    HashMap::new(),
                    &digest(REDUCTION),
                    symbol,
                    leverage,
                    MarginMode::Isolated,
                )
                .is_err()
            );
        }
    });
}

#[test]
fn demo_reduce_only_short_and_limit_terms_preserved() {
    with_runtime(|| {
        let source = REDUCTION
            .replace(r#"side:"sell""#, r#"side:"buy""#)
            .replace(r#"order_type:"market""#, r#"order_type:"limit",price:100"#);
        let mut selected = demo(&source, HashMap::new());
        let order = intents(&mut selected, &positions(dec!(-0.02)), &event("BTCUSDT"));
        assert_eq!(order.len(), 1);
        assert!(order[0].reduce_only);
        assert_eq!(order[0].side, Side::Buy);
        assert_eq!(order[0].order_type, OrderType::Limit);
        assert_eq!(order[0].price, Some(dec!(100)));
        assert_eq!(order[0].quantity, dec!(0.02));
    });
}

#[test]
fn flat_wrong_direction_and_oversized_reductions_refused() {
    with_runtime(|| {
        let mut selected = demo(REDUCTION, HashMap::new());
        for quantity in [dec!(0), dec!(-0.03), dec!(0.01)] {
            assert!(intents(&mut selected, &positions(quantity), &event("BTCUSDT")).is_empty());
        }
        assert!(intents(&mut selected, &HashMap::new(), &event("BTCUSDT")).is_empty());
    });
}

#[test]
fn reduction_scope_requires_matching_event_position_and_contract_terms() {
    with_runtime(|| {
        let mut selected = demo(REDUCTION, HashMap::new());
        let position = positions(dec!(0.03));
        assert!(intents(&mut selected, &position, &event("ETHUSDT")).is_empty());
        let mut foreign = event("BTCUSDT");
        if let MarketEvent::Trade(trade) = &mut foreign {
            trade.venue = Venue::Okx;
        }
        assert!(intents(&mut selected, &position, &foreign).is_empty());
        let mut changed = position.clone();
        changed.get_mut("BTCUSDT").unwrap().leverage = Some(dec!(3));
        assert!(intents(&mut selected, &changed, &event("BTCUSDT")).is_empty());
        let mut changed = position.clone();
        changed.get_mut("BTCUSDT").unwrap().margin_mode = Some(MarginMode::Cross);
        assert!(intents(&mut selected, &changed, &event("BTCUSDT")).is_empty());
        let mut changed = position.clone();
        changed.get_mut("BTCUSDT").unwrap().allocated_margin = Decimal::ZERO;
        assert!(intents(&mut selected, &changed, &event("BTCUSDT")).is_empty());
        let mut changed = position.clone();
        changed.get_mut("BTCUSDT").unwrap().average_entry_price = Decimal::ZERO;
        assert!(intents(&mut selected, &changed, &event("BTCUSDT")).is_empty());
        let mut changed = position.clone();
        changed.get_mut("BTCUSDT").unwrap().symbol = "ETHUSDT".into();
        assert!(intents(&mut selected, &changed, &event("BTCUSDT")).is_empty());
        let mut changed = position.clone();
        changed.insert("ETHUSDT".into(), changed["BTCUSDT"].clone());
        assert!(intents(&mut selected, &changed, &event("BTCUSDT")).is_empty());
        for source in [
            REDUCTION.replace("BTCUSDT", "ETHUSDT"),
            REDUCTION.replace("leverage:2", "leverage:3"),
            REDUCTION.replace("isolated", "cross"),
        ] {
            let mut wrong = demo(&source, HashMap::new());
            assert!(intents(&mut wrong, &position, &event("BTCUSDT")).is_empty());
        }
    });
}

#[test]
fn noncanonical_protection_flags_and_invalid_asset_terms_refused() {
    with_runtime(|| {
        for (from, to) in [
            ("reduce_only:true", "reduceOnly:true"),
            ("reduce_only:true", "reduce_only:1"),
            ("reduce_only:true", r#"reduce_only:"true""#),
            ("reduce_only:true", "reduce_only:true,reduceOnly:false"),
            ("reduce_only:true", "reduce_only:true,close_position:true"),
            ("reduce_only:true", "reduce_only:true,closePosition:false"),
            (
                "reduce_only:true",
                r#"reduce_only:true,position_side:"BOTH""#,
            ),
            (r#"asset_class:"perpetual""#, r#"asset_class:"spot""#),
            (r#"venue:"binance""#, r#"venue:"okx""#),
            ("leverage:2", "leverage:null"),
            (r#"margin_mode:"isolated""#, "margin_mode:null"),
            (
                r#"order_type:"market""#,
                r#"order_type:"stop",stop_price:99"#,
            ),
            (r#"order_type:"market""#, r#"order_type:"market",price:100"#),
            ("quantity:0.02", "quantity:0"),
        ] {
            let source = REDUCTION.replace(from, to);
            assert_ne!(source, REDUCTION);
            let mut selected = demo(&source, HashMap::new());
            assert!(
                intents(&mut selected, &positions(dec!(0.03)), &event("BTCUSDT")).is_empty(),
                "{from} -> {to}"
            );
        }
    });
}

#[test]
fn reduction_never_mixes_with_other_intents_or_working_orders() {
    with_runtime(|| {
        for replacement in [
            "return [order,order];",
            r#"return [order,{symbol:"BTCUSDT",venue:"binance",asset_class:"perpetual",side:"buy",order_type:"market",quantity:0.01,leverage:2,margin_mode:"isolated"}];"#,
        ] {
            let source = REDUCTION.replace("return [order];", replacement);
            let mut selected = demo(&source, HashMap::new());
            assert!(intents(&mut selected, &positions(dec!(0.03)), &event("BTCUSDT")).is_empty());
        }
        let id = apexes_core::OrderId(uuid::Uuid::new_v4());
        let order = apexes_core::Order {
            id,
            exchange_order_id: Some("42".into()),
            symbol: "BTCUSDT".into(),
            venue: Venue::Binance,
            asset_class: AssetClass::Perpetual,
            side: Side::Sell,
            order_type: OrderType::Market,
            quantity: dec!(0.01),
            price: None,
            stop_price: None,
            leverage: Some(dec!(2)),
            margin_mode: Some(MarginMode::Isolated),
            reduce_only: true,
            filled_quantity: Decimal::ZERO,
            status: apexes_core::OrderStatus::New,
            created_at: Utc::now(),
            updated_at: Utc::now(),
        };
        let mut selected = demo(REDUCTION, HashMap::new());
        assert!(
            intents_with_orders(
                &mut selected,
                &positions(dec!(0.03)),
                &event("BTCUSDT"),
                &HashMap::from([(id, order)])
            )
            .is_empty()
        );
    });
}

#[test]
fn example_is_opt_in_and_round_trip_is_one_shot_in_either_direction() {
    with_runtime(|| {
        let mut disabled = demo(DEMO_EXAMPLE, HashMap::new());
        assert!(intents(&mut disabled, &HashMap::new(), &event("BTCUSDT")).is_empty());
        let mut no_size = demo(
            DEMO_EXAMPLE,
            overrides(&[("enabled", dec!(1)), ("leverage", dec!(2))]),
        );
        assert!(intents(&mut no_size, &HashMap::new(), &event("BTCUSDT")).is_empty());
        for (short, opening, closing, actual) in [
            (Decimal::ZERO, Side::Buy, Side::Sell, dec!(0.015)),
            (Decimal::ONE, Side::Sell, Side::Buy, dec!(-0.015)),
        ] {
            let params = overrides(&[
                ("enabled", dec!(1)),
                ("quantity", dec!(0.02)),
                ("leverage", dec!(2)),
                ("short", short),
            ]);
            let mut selected = demo(DEMO_EXAMPLE, params);
            let opened = intents(&mut selected, &HashMap::new(), &event("BTCUSDT"));
            assert_eq!(opened.len(), 1);
            assert_eq!(opened[0].side, opening);
            assert!(!opened[0].reduce_only);
            assert_eq!(opened[0].quantity, dec!(0.02));
            let close = intents(&mut selected, &positions(actual), &event("BTCUSDT"));
            assert_eq!(close.len(), 1);
            assert_eq!(close[0].side, closing);
            assert!(close[0].reduce_only);
            assert_eq!(close[0].quantity, actual.abs());
            assert!(intents(&mut selected, &positions(actual), &event("BTCUSDT")).is_empty());
            assert!(intents(&mut selected, &HashMap::new(), &event("BTCUSDT")).is_empty());
        }
    });
}

#[test]
fn example_does_not_adopt_an_existing_position_or_retry_zero_fill() {
    with_runtime(|| {
        let params = overrides(&[
            ("enabled", dec!(1)),
            ("quantity", dec!(0.02)),
            ("leverage", dec!(2)),
        ]);
        let mut selected = demo(DEMO_EXAMPLE, params.clone());
        assert!(intents(&mut selected, &positions(dec!(0.02)), &event("BTCUSDT")).is_empty());
        let mut selected = demo(DEMO_EXAMPLE, params);
        assert_eq!(
            intents(&mut selected, &HashMap::new(), &event("BTCUSDT")).len(),
            1
        );
        assert!(intents(&mut selected, &HashMap::new(), &event("BTCUSDT")).is_empty());
    });
}
