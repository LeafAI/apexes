use apexes_core::{MarketEvent, Side, TradeEvent, Venue};
use apexes_strategy::drift_dsl::DriftScriptStrategy;
use apexes_strategy::{Position, Strategy, StrategyContext};
use chrono::Utc;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use std::collections::HashMap;
use std::path::PathBuf;

fn fixture_path(name: &str) -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures")
        .join(name)
}

fn sample_trade_event() -> MarketEvent {
    MarketEvent::Trade(TradeEvent {
        symbol: "BTCUSDT".to_string(),
        venue: Venue::Binance,
        price: dec!(65000),
        quantity: dec!(1),
        side: None,
        trade_id: None,
        timestamp: Utc::now(),
    })
}

type EmptyCtxState = (
    HashMap<String, Position>,
    HashMap<String, rust_decimal::Decimal>,
    HashMap<apexes_core::OrderId, apexes_core::Order>,
    chrono::DateTime<Utc>,
);

fn empty_ctx(now: chrono::DateTime<Utc>) -> EmptyCtxState {
    (HashMap::new(), HashMap::new(), HashMap::new(), now)
}

/// `DriftScriptStrategy` bridges its sync `Strategy` trait methods to the
/// async `Interpreter` via `tokio::runtime::Handle::current().block_on(..)`
/// internally. That call panics if invoked from a thread that is already
/// driving an async task (e.g. inside `#[tokio::test] async fn`), on any
/// runtime flavor -- `block_on` cannot nest inside an async execution
/// context. So these tests run as plain sync `#[test]`s on a thread that
/// has merely `enter()`ed a runtime (giving `Handle::current()` something
/// to find) without itself being polled as a task.
fn with_runtime<T>(f: impl FnOnce() -> T) -> T {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let _guard = rt.enter();
    f()
}

#[test]
fn always_buy_returns_one_buy_intent() {
    with_runtime(|| {
        let mut strategy =
            DriftScriptStrategy::from_file(&fixture_path("always_buy.drift")).unwrap();
        let (positions, balances, open_orders, now) = empty_ctx(Utc::now());
        let ctx = StrategyContext {
            health: None,
            capital: None,
            costs: None,
            book: None,
            depth_book: None,
            market: None,
            positions: &positions,
            balances: &balances,
            open_orders: &open_orders,
            open_parent_orders: &HashMap::new(),
            margin_status: &HashMap::new(),
            now,
        };
        let event = sample_trade_event();

        let intents = strategy.on_market_event(&event, &ctx);

        assert_eq!(intents.len(), 1);
        assert_eq!(intents[0].symbol, "BTCUSDT");
        assert_eq!(intents[0].venue, Venue::Binance);
        assert_eq!(intents[0].side, Side::Buy);
    });
}

#[test]
fn uses_math_binding_computes_average_and_buys() {
    with_runtime(|| {
        let mut strategy =
            DriftScriptStrategy::from_file(&fixture_path("uses_math.drift")).unwrap();
        let (positions, balances, open_orders, now) = empty_ctx(Utc::now());
        let ctx = StrategyContext {
            health: None,
            capital: None,
            costs: None,
            book: None,
            depth_book: None,
            market: None,
            positions: &positions,
            balances: &balances,
            open_orders: &open_orders,
            open_parent_orders: &HashMap::new(),
            margin_status: &HashMap::new(),
            now,
        };
        let event = sample_trade_event();

        let intents = strategy.on_market_event(&event, &ctx);

        assert_eq!(intents.len(), 1);
        assert_eq!(intents[0].quantity, dec!(1));
    });
}

#[test]
fn uses_ctx_position_skips_when_already_long() {
    with_runtime(|| {
        let mut strategy =
            DriftScriptStrategy::from_file(&fixture_path("uses_ctx_position.drift")).unwrap();
        let mut positions = HashMap::new();
        positions.insert(
            "BTCUSDT".to_string(),
            Position {
                symbol: "BTCUSDT".to_string(),
                quantity: dec!(1),
                average_entry_price: dec!(64000),
                leverage: None,
                margin_mode: None,
                allocated_margin: Decimal::ZERO,
            },
        );
        let balances = HashMap::new();
        let open_orders = HashMap::new();
        let ctx = StrategyContext {
            health: None,
            capital: None,
            costs: None,
            book: None,
            depth_book: None,
            market: None,
            positions: &positions,
            balances: &balances,
            open_orders: &open_orders,
            open_parent_orders: &HashMap::new(),
            margin_status: &HashMap::new(),
            now: Utc::now(),
        };
        let event = sample_trade_event();

        let intents = strategy.on_market_event(&event, &ctx);

        assert_eq!(
            intents.len(),
            0,
            "should not buy again when already holding a position"
        );
    });
}

#[test]
fn uses_ctx_position_buys_when_flat_and_no_open_orders() {
    with_runtime(|| {
        let mut strategy =
            DriftScriptStrategy::from_file(&fixture_path("uses_ctx_position.drift")).unwrap();
        let (positions, balances, open_orders, now) = empty_ctx(Utc::now());
        let ctx = StrategyContext {
            health: None,
            capital: None,
            costs: None,
            book: None,
            depth_book: None,
            market: None,
            positions: &positions,
            balances: &balances,
            open_orders: &open_orders,
            open_parent_orders: &HashMap::new(),
            margin_status: &HashMap::new(),
            now,
        };
        let event = sample_trade_event();

        let intents = strategy.on_market_event(&event, &ctx);

        assert_eq!(intents.len(), 1);
        assert_eq!(intents[0].side, Side::Buy);
    });
}

#[test]
fn syntax_error_script_fails_construction() {
    let result = DriftScriptStrategy::from_file(&fixture_path("syntax_error.drift"));
    assert!(result.is_err());
}

#[test]
fn missing_entry_point_fails_construction() {
    with_runtime(|| {
        let path = fixture_path("no_entry_point_temp.drift");
        std::fs::write(&path, "let x = 1;").unwrap();
        let result = DriftScriptStrategy::from_file(&path);
        std::fs::remove_file(&path).ok();
        assert!(matches!(
            result,
            Err(apexes_strategy::StrategyError::MissingEntryPoint)
        ));
    });
}

#[test]
fn runtime_error_script_returns_empty_vec_not_panic() {
    with_runtime(|| {
        let mut strategy =
            DriftScriptStrategy::from_file(&fixture_path("runtime_panic.drift")).unwrap();
        let (positions, balances, open_orders, now) = empty_ctx(Utc::now());
        let ctx = StrategyContext {
            health: None,
            capital: None,
            costs: None,
            book: None,
            depth_book: None,
            market: None,
            positions: &positions,
            balances: &balances,
            open_orders: &open_orders,
            open_parent_orders: &HashMap::new(),
            margin_status: &HashMap::new(),
            now,
        };
        let event = sample_trade_event();

        let intents = strategy.on_market_event(&event, &ctx);

        assert!(
            intents.is_empty(),
            "runtime script error must yield an empty Vec, not panic"
        );
    });
}

#[test]
fn uses_indicators_sma_stays_flat_during_warmup_then_buys() {
    with_runtime(|| {
        let mut strategy =
            DriftScriptStrategy::from_file(&fixture_path("uses_indicators.drift")).unwrap();
        let (positions, balances, open_orders, now) = empty_ctx(Utc::now());
        let ctx = StrategyContext {
            health: None,
            capital: None,
            costs: None,
            book: None,
            depth_book: None,
            market: None,
            positions: &positions,
            balances: &balances,
            open_orders: &open_orders,
            open_parent_orders: &HashMap::new(),
            margin_status: &HashMap::new(),
            now,
        };

        // SMA(3) warm-up: first two calls, regardless of price, must
        // return no orders (sma.update returns null on the script side).
        let first_event = MarketEvent::Trade(TradeEvent {
            symbol: "BTCUSDT".to_string(),
            venue: Venue::Binance,
            price: dec!(10),
            quantity: dec!(1),
            side: None,
            trade_id: None,
            timestamp: Utc::now(),
        });
        assert_eq!(strategy.on_market_event(&first_event, &ctx).len(), 0);

        let second_event = MarketEvent::Trade(TradeEvent {
            symbol: "BTCUSDT".to_string(),
            venue: Venue::Binance,
            price: dec!(11),
            quantity: dec!(1),
            side: None,
            trade_id: None,
            timestamp: Utc::now(),
        });
        assert_eq!(strategy.on_market_event(&second_event, &ctx).len(), 0);

        // Third call: SMA(3) over [10, 11, 12] = 11; price 12 > 11 -> buy.
        let third_event = MarketEvent::Trade(TradeEvent {
            symbol: "BTCUSDT".to_string(),
            venue: Venue::Binance,
            price: dec!(12),
            quantity: dec!(1),
            side: None,
            trade_id: None,
            timestamp: Utc::now(),
        });
        let intents = strategy.on_market_event(&third_event, &ctx);
        assert_eq!(
            intents.len(),
            1,
            "SMA should be warm by the 3rd tick and trigger a buy"
        );
        assert_eq!(intents[0].side, Side::Buy);
    });
}

#[test]
fn uses_indicators_sma_state_is_independent_per_strategy_instance() {
    with_runtime(|| {
        // A second, freshly-constructed DriftScriptStrategy must start
        // its own SMA warm-up from scratch -- proving indicator state is
        // NOT accidentally shared across separate script instances (e.g.
        // via a process-global registry), only within one instance's
        // persistent top-level environment.
        let mut strategy =
            DriftScriptStrategy::from_file(&fixture_path("uses_indicators.drift")).unwrap();
        let (positions, balances, open_orders, now) = empty_ctx(Utc::now());
        let ctx = StrategyContext {
            health: None,
            capital: None,
            costs: None,
            book: None,
            depth_book: None,
            market: None,
            positions: &positions,
            balances: &balances,
            open_orders: &open_orders,
            open_parent_orders: &HashMap::new(),
            margin_status: &HashMap::new(),
            now,
        };
        let event = MarketEvent::Trade(TradeEvent {
            symbol: "BTCUSDT".to_string(),
            venue: Venue::Binance,
            price: dec!(999),
            quantity: dec!(1),
            side: None,
            trade_id: None,
            timestamp: Utc::now(),
        });
        assert_eq!(
            strategy.on_market_event(&event, &ctx).len(),
            0,
            "a brand-new strategy instance must start its own warm-up, not inherit state"
        );
    });
}

#[test]
fn uses_signals_produces_no_order_during_indicator_warmup() {
    with_runtime(|| {
        let mut strategy =
            DriftScriptStrategy::from_file(&fixture_path("uses_signals.drift")).unwrap();
        let (positions, balances, open_orders, now) = empty_ctx(Utc::now());
        let ctx = StrategyContext {
            health: None,
            capital: None,
            costs: None,
            book: None,
            depth_book: None,
            market: None,
            positions: &positions,
            balances: &balances,
            open_orders: &open_orders,
            open_parent_orders: &HashMap::new(),
            margin_status: &HashMap::new(),
            now,
        };
        let event = MarketEvent::Trade(TradeEvent {
            symbol: "BTCUSDT".to_string(),
            venue: Venue::Binance,
            price: dec!(10),
            quantity: dec!(1),
            side: None,
            trade_id: None,
            timestamp: Utc::now(),
        });

        // SMA(3) warm-up: first call must produce no orders.
        let intents = strategy.on_market_event(&event, &ctx);
        assert_eq!(
            intents.len(),
            0,
            "should produce no orders while the SMA is still warming up"
        );
    });
}

#[test]
fn uses_signals_produces_rebalance_order_once_warm() {
    with_runtime(|| {
        let mut strategy =
            DriftScriptStrategy::from_file(&fixture_path("uses_signals.drift")).unwrap();
        let (positions, balances, open_orders, now) = empty_ctx(Utc::now());
        let ctx = StrategyContext {
            health: None,
            capital: None,
            costs: None,
            book: None,
            depth_book: None,
            market: None,
            positions: &positions,
            balances: &balances,
            open_orders: &open_orders,
            open_parent_orders: &HashMap::new(),
            margin_status: &HashMap::new(),
            now,
        };

        // Prices [10, 11, 12]: SMA(3) becomes warm on the 3rd call
        // (average of [10,11,12] = 11), and price (12) > sma (11), so
        // raw_score = 0.8 -> composite = 0.8 -> target_position(0.8, 10,
        // 0.2) = 10*(0.8-0.2)/(1-0.2) = 7.5 -> rebalance_order(7.5, 0,
        // ..., 0.01) -> a single Buy order for quantity 7.5.
        for price in [dec!(10), dec!(11)] {
            let event = MarketEvent::Trade(TradeEvent {
                symbol: "BTCUSDT".to_string(),
                venue: Venue::Binance,
                price,
                quantity: dec!(1),
                side: None,
                trade_id: None,
                timestamp: Utc::now(),
            });
            let intents = strategy.on_market_event(&event, &ctx);
            assert_eq!(intents.len(), 0, "still warming up at price {price}");
        }

        let third_event = MarketEvent::Trade(TradeEvent {
            symbol: "BTCUSDT".to_string(),
            venue: Venue::Binance,
            price: dec!(12),
            quantity: dec!(1),
            side: None,
            trade_id: None,
            timestamp: Utc::now(),
        });
        let intents = strategy.on_market_event(&third_event, &ctx);
        assert_eq!(
            intents.len(),
            1,
            "SMA should be warm by the 3rd tick and trigger a rebalance"
        );
        assert_eq!(intents[0].side, Side::Buy);
        assert!(
            (intents[0].quantity - dec!(7.5)).abs() < dec!(0.0001),
            "expected quantity ~7.5, got {}",
            intents[0].quantity
        );
    });
}

#[test]
fn top_level_param_call_does_not_hot_reload() {
    with_runtime(|| {
        // `x` is bound at the script's TOP LEVEL from `param("x", 1)`,
        // which executes exactly once at construction time (before
        // `set_param` is ever called). Calling `set_param("x", 99)`
        // afterwards updates the shared `ParamStore`, but nothing in the
        // script re-invokes `param(...)` on subsequent ticks -- the
        // top-level `let x = ...` already captured the DriftValue
        // produced by that one call. So `on_market_event`'s behavior
        // (branching on `x > 50`) must stay pinned to the ORIGINAL value
        // (1), never observing 99.
        let mut strategy =
            DriftScriptStrategy::from_file(&fixture_path("top_level_param.drift")).unwrap();
        let (positions, balances, open_orders, now) = empty_ctx(Utc::now());
        let ctx = StrategyContext {
            health: None,
            capital: None,
            costs: None,
            book: None,
            depth_book: None,
            market: None,
            positions: &positions,
            balances: &balances,
            open_orders: &open_orders,
            open_parent_orders: &HashMap::new(),
            margin_status: &HashMap::new(),
            now,
        };
        let event = sample_trade_event();

        // Baseline: x == 1, 1 > 50 is false -> no orders.
        assert_eq!(strategy.on_market_event(&event, &ctx).len(), 0);

        strategy.set_param("x", dec!(99)).unwrap();

        // Even though the store now holds 99, the top-level `let x`
        // binding was already fixed at construction time -- behavior is
        // UNCHANGED.
        assert_eq!(
            strategy.on_market_event(&event, &ctx).len(),
            0,
            "a top-level param() call must NOT hot-reload after set_param"
        );
    });
}

#[test]
fn inside_on_market_event_param_call_does_hot_reload() {
    with_runtime(|| {
        // `hot_reloadable_param.drift` calls `param("threshold", 0.2)`
        // INSIDE `on_market_event`'s body, so it re-reads the shared
        // `ParamStore` on every call -- a `set_param` between two calls
        // must change subsequent behavior.
        let mut strategy =
            DriftScriptStrategy::from_file(&fixture_path("hot_reloadable_param.drift")).unwrap();
        let (positions, balances, open_orders, now) = empty_ctx(Utc::now());
        let ctx = StrategyContext {
            health: None,
            capital: None,
            costs: None,
            book: None,
            depth_book: None,
            market: None,
            positions: &positions,
            balances: &balances,
            open_orders: &open_orders,
            open_parent_orders: &HashMap::new(),
            margin_status: &HashMap::new(),
            now,
        };
        // Price 65000, default threshold 0.2 -> 65000 > 0.2 -> buy.
        let event = sample_trade_event();

        let baseline = strategy.on_market_event(&event, &ctx);
        assert_eq!(baseline.len(), 1, "baseline threshold 0.2 should buy");

        // Raise the threshold above the event's price -- the very next
        // call must observe the new value and stop buying.
        strategy.set_param("threshold", dec!(1_000_000)).unwrap();

        let after_update = strategy.on_market_event(&event, &ctx);
        assert_eq!(
            after_update.len(),
            0,
            "param() called inside on_market_event must hot-reload after set_param"
        );
    });
}

#[test]
fn current_params_reflects_last_set_value() {
    with_runtime(|| {
        let mut strategy =
            DriftScriptStrategy::from_file(&fixture_path("hot_reloadable_param.drift")).unwrap();

        strategy.set_param("threshold", dec!(42)).unwrap();

        let params = strategy.current_params();
        assert_eq!(params.get("threshold"), Some(&dec!(42)));
    });
}

#[test]
fn set_param_on_unknown_name_still_succeeds() {
    with_runtime(|| {
        let mut strategy =
            DriftScriptStrategy::from_file(&fixture_path("hot_reloadable_param.drift")).unwrap();

        let result = strategy.set_param("never_declared_by_the_script", dec!(7));
        assert!(result.is_ok());

        let params = strategy.current_params();
        assert_eq!(params.get("never_declared_by_the_script"), Some(&dec!(7)));
    });
}

#[test]
fn symbol_state_isolates_interleaved_windows_and_rolls_back_failed_callbacks() {
    with_runtime(|| {
        let mut strategy =
            DriftScriptStrategy::from_file(&fixture_path("symbol_state.drift")).unwrap();
        let (positions, balances, open_orders, now) = empty_ctx(Utc::now());
        let ctx = StrategyContext {
            health: None,
            capital: None,
            costs: None,
            book: None,
            depth_book: None,
            market: None,
            positions: &positions,
            balances: &balances,
            open_orders: &open_orders,
            open_parent_orders: &HashMap::new(),
            margin_status: &HashMap::new(),
            now,
        };
        let mut step = |symbol: &str, venue: Venue, price: Decimal| {
            let MarketEvent::Trade(mut trade) = sample_trade_event() else {
                panic!("trade fixture")
            };
            trade.symbol = symbol.into();
            trade.venue = venue;
            trade.price = price;
            strategy.on_market_event(&MarketEvent::Trade(trade), &ctx)
        };
        for (symbol, venue, price) in [
            ("BTCUSDT", Venue::Binance, dec!(10)),
            ("ETHUSDT", Venue::Binance, dec!(100)),
            ("BTCUSDT", Venue::Okx, dec!(1000)),
            ("BTCUSDT", Venue::Binance, dec!(20)),
            ("ETHUSDT", Venue::Binance, dec!(200)),
            ("BTCUSDT", Venue::Okx, dec!(2000)),
            ("BTCUSDT", Venue::Binance, dec!(999)),
            ("BTCUSDT", Venue::Binance, dec!(998)),
        ] {
            assert!(step(symbol, venue, price).is_empty());
        }
        for (symbol, venue, price, expected) in [
            ("BTCUSDT", Venue::Binance, dec!(30), dec!(20)),
            ("ETHUSDT", Venue::Binance, dec!(300), dec!(200)),
            ("BTCUSDT", Venue::Okx, dec!(3000), dec!(2000)),
            ("BTCUSDT", Venue::Binance, dec!(40), dec!(30)),
        ] {
            let intents = step(symbol, venue, price);
            assert_eq!(intents.len(), 1, "{symbol} {venue:?}");
            assert_eq!(intents[0].symbol, symbol);
            assert_eq!(intents[0].venue, venue);
            assert_eq!(intents[0].quantity, expected);
        }
        let mut second =
            DriftScriptStrategy::from_file(&fixture_path("symbol_state.drift")).unwrap();
        assert!(
            second
                .on_market_event(&sample_trade_event(), &ctx)
                .is_empty()
        );
    });
}

#[test]
fn scoped_native_indicators_isolate_warmup_and_rollback() {
    with_runtime(|| {
        let mut strategy =
            DriftScriptStrategy::from_file(&fixture_path("scoped_indicators.drift")).unwrap();
        let (positions, balances, open_orders, now) = empty_ctx(Utc::now());
        let ctx = StrategyContext {
            health: None,
            capital: None,
            costs: None,
            book: None,
            depth_book: None,
            market: None,
            positions: &positions,
            balances: &balances,
            open_orders: &open_orders,
            open_parent_orders: &HashMap::new(),
            margin_status: &HashMap::new(),
            now,
        };
        let mut step = |symbol: &str, venue: Venue, price: Decimal| {
            let MarketEvent::Trade(mut trade) = sample_trade_event() else {
                panic!("trade fixture")
            };
            trade.symbol = symbol.into();
            trade.venue = venue;
            trade.price = price;
            strategy.on_market_event(&MarketEvent::Trade(trade), &ctx)
        };
        for (symbol, venue, price) in [
            ("BTCUSDT", Venue::Binance, dec!(10)),
            ("ETHUSDT", Venue::Binance, dec!(100)),
            ("BTCUSDT", Venue::Okx, dec!(1000)),
            ("BTCUSDT", Venue::Binance, dec!(20)),
            ("ETHUSDT", Venue::Binance, dec!(200)),
            ("BTCUSDT", Venue::Okx, dec!(2000)),
            ("BTCUSDT", Venue::Binance, dec!(999)),
            ("BTCUSDT", Venue::Binance, dec!(998)),
        ] {
            assert!(step(symbol, venue, price).is_empty());
        }
        for (symbol, venue, price, expected) in [
            ("BTCUSDT", Venue::Binance, dec!(30), dec!(20)),
            ("ETHUSDT", Venue::Binance, dec!(300), dec!(200)),
            ("BTCUSDT", Venue::Okx, dec!(3000), dec!(2000)),
            ("BTCUSDT", Venue::Binance, dec!(40), dec!(30)),
        ] {
            let orders = step(symbol, venue, price);
            assert_eq!(orders.len(), 1);
            assert_eq!(orders[0].quantity, expected);
            assert_eq!(orders[0].venue, venue);
            assert_eq!(orders[0].symbol, symbol);
        }
    });
}

#[test]
fn scoped_sma_migration_preserves_single_symbol_strategy_decisions() {
    with_runtime(|| {
        let mut legacy =
            DriftScriptStrategy::from_file(&fixture_path("uses_indicators.drift")).unwrap();
        let mut scoped =
            DriftScriptStrategy::from_file(&fixture_path("uses_scoped_sma.drift")).unwrap();
        let (positions, balances, open_orders, now) = empty_ctx(Utc::now());
        let ctx = StrategyContext {
            health: None,
            capital: None,
            costs: None,
            book: None,
            depth_book: None,
            market: None,
            positions: &positions,
            balances: &balances,
            open_orders: &open_orders,
            open_parent_orders: &HashMap::new(),
            margin_status: &HashMap::new(),
            now,
        };
        let mut triggered = false;
        for price in [dec!(10), dec!(12), dec!(11), dec!(14), dec!(10), dec!(16)] {
            let MarketEvent::Trade(mut trade) = sample_trade_event() else {
                panic!("trade fixture")
            };
            trade.price = price;
            let event = MarketEvent::Trade(trade);
            let a = legacy.on_market_event(&event, &ctx);
            let b = scoped.on_market_event(&event, &ctx);
            triggered |= !a.is_empty();
            assert_eq!(format!("{a:?}"), format!("{b:?}"));
        }
        assert!(triggered);
    });
}

#[test]
fn time_gates_isolate_instruments_and_rollback_failed_grants() {
    with_runtime(|| {
        let mut strategy =
            DriftScriptStrategy::from_file(&fixture_path("time_gates.drift")).unwrap();
        let (positions, balances, open_orders, _) = empty_ctx(Utc::now());
        let start = chrono::DateTime::from_timestamp(1767225600, 0).unwrap();
        let mut step = |symbol: &str, venue: Venue, ms: i64, price: Decimal| {
            let now = start + chrono::TimeDelta::milliseconds(ms);
            let MarketEvent::Trade(mut trade) = sample_trade_event() else {
                panic!("trade fixture")
            };
            trade.symbol = symbol.into();
            trade.venue = venue;
            trade.price = price;
            trade.timestamp = now;
            let ctx = StrategyContext {
                health: None,
                capital: None,
                costs: None,
                book: None,
                depth_book: None,
                market: None,
                positions: &positions,
                balances: &balances,
                open_orders: &open_orders,
                open_parent_orders: &HashMap::new(),
                margin_status: &HashMap::new(),
                now,
            };
            strategy
                .on_market_event(&MarketEvent::Trade(trade), &ctx)
                .len()
        };
        assert_eq!(step("BTCUSDT", Venue::Binance, 0, dec!(1)), 1);
        assert_eq!(step("ETHUSDT", Venue::Binance, 500, dec!(1)), 1);
        assert_eq!(step("BTCUSDT", Venue::Okx, 500, dec!(1)), 1);
        assert_eq!(step("BTCUSDT", Venue::Binance, 999, dec!(1)), 0);
        assert_eq!(step("BTCUSDT", Venue::Binance, 1000, dec!(998)), 0);
        assert_eq!(step("BTCUSDT", Venue::Binance, 1000, dec!(999)), 0);
        assert_eq!(step("BTCUSDT", Venue::Binance, 1000, dec!(1)), 1);
        assert_eq!(step("BTCUSDT", Venue::Binance, 1000, dec!(1)), 0);
        assert_eq!(step("ETHUSDT", Venue::Binance, 1499, dec!(1)), 0);
        assert_eq!(step("ETHUSDT", Venue::Binance, 1500, dec!(1)), 1);
        assert_eq!(step("BTCUSDT", Venue::Okx, 1500, dec!(1)), 1);
        assert_eq!(step("BTCUSDT", Venue::Binance, 900, dec!(1)), 0);
        assert_eq!(step("BTCUSDT", Venue::Binance, 2000, dec!(1)), 1);
    });
}

#[test]
fn market_context_uses_unique_event_instrument_and_distinguishes_missing_balances() {
    use apexes_core::{AssetClass, Instrument, MarketType, SymbolRules};
    use apexes_strategy::InstrumentContext;
    with_runtime(|| {
        let mut strategy =
            DriftScriptStrategy::from_file(&fixture_path("market_context.drift")).unwrap();
        let event = sample_trade_event();
        let instrument = Instrument::new(
            "BTCUSDT",
            MarketType::Crypto,
            Venue::Binance,
            AssetClass::Spot,
            Some("BTC".into()),
            Some("USDT".into()),
            dec!(0.01),
            dec!(0.001),
            dec!(1),
        )
        .unwrap();
        let rules = HashMap::from([(
            "BTCUSDT".into(),
            SymbolRules {
                quantity_step: dec!(0.01),
                min_quantity: dec!(0.02),
                max_quantity: dec!(10),
                price_tick: dec!(0.05),
                min_notional: dec!(5),
            },
        )]);
        let balances = HashMap::from([("BTC".into(), dec!(0)), ("USDT".into(), dec!(100))]);
        let single = [instrument.clone()];
        let mut ctx = StrategyContext {
            health: None,
            capital: None,
            costs: None,
            book: None,
            depth_book: None,
            market: InstrumentContext::for_event(&event, &single, &rules),
            positions: &HashMap::new(),
            balances: &balances,
            open_orders: &HashMap::new(),
            open_parent_orders: &HashMap::new(),
            margin_status: &HashMap::new(),
            now: Utc::now(),
        };
        assert_eq!(
            ctx.market.unwrap().rules_source(),
            Some(apexes_strategy::RuleContextSource::SessionSupplied)
        );
        assert_eq!(ctx.ledger_balance("BTC"), Some(Decimal::ZERO));
        assert_eq!(ctx.ledger_balance("missing"), None);
        let intents = strategy.on_market_event(&event, &ctx);
        assert_eq!(intents.len(), 1);
        assert_eq!(intents[0].quantity, dec!(0.02));
        let mut modeled = rules["BTCUSDT"].clone();
        modeled.min_quantity = dec!(1);
        let preserved = ctx.market.unwrap().with_simulated_ioc_rules(&modeled);
        assert_eq!(preserved.rules(), rules.get("BTCUSDT"));
        assert_eq!(
            preserved.rules_source(),
            Some(apexes_strategy::RuleContextSource::SessionSupplied)
        );
        ctx.market = Some(preserved);
        assert_eq!(
            strategy.on_market_event(&event, &ctx)[0].quantity,
            dec!(0.02)
        );
        let empty_rules = HashMap::new();
        ctx.market = InstrumentContext::for_event(&event, &single, &empty_rules);
        assert!(ctx.market.unwrap().rules().is_none());
        assert!(ctx.market.unwrap().rules_source().is_none());
        assert!(strategy.on_market_event(&event, &ctx).is_empty());
        let mut other = instrument;
        other.asset_class = AssetClass::Perpetual;
        let perpetual = [other.clone()];
        let unsupported = InstrumentContext::for_event(&event, &perpetual, &empty_rules)
            .unwrap()
            .with_simulated_ioc_rules(&modeled);
        assert!(unsupported.rules().is_none());
        assert!(unsupported.rules_source().is_none());
        let ambiguous = [single[0].clone(), other];
        assert!(InstrumentContext::for_event(&event, &ambiguous, &rules).is_none());
        ctx.market = None;
        assert!(strategy.on_market_event(&event, &ctx).is_empty());
        ctx.market = InstrumentContext::for_event(&event, &single, &rules);
        let MarketEvent::Trade(mut wrong) = event.clone() else {
            panic!("trade fixture")
        };
        wrong.venue = Venue::Okx;
        let wrong = MarketEvent::Trade(wrong);
        assert!(InstrumentContext::for_event(&wrong, &single, &rules).is_none());
        // Even a caller accidentally reusing another venue's context cannot
        // expose those rules to a Drift callback for this event.
        assert!(strategy.on_market_event(&wrong, &ctx).is_empty());
        let absent = HashMap::from([("USDT".into(), dec!(100))]);
        ctx.balances = &absent;
        assert!(strategy.on_market_event(&event, &ctx).is_empty());
    });
}

#[test]
fn health_context_drift_distinguishes_unknown_unmanaged_and_managed_phases() {
    use apexes_strategy::{HealthObservation, HealthPhase};
    with_runtime(|| {
        let mut strategy =
            DriftScriptStrategy::from_file(&fixture_path("health_context.drift")).unwrap();
        let mut readiness =
            DriftScriptStrategy::from_file(&fixture_path("managed_gate_readiness.drift")).unwrap();
        let event = sample_trade_event();
        let mut ctx = StrategyContext {
            health: None,
            capital: None,
            costs: None,
            book: None,
            depth_book: None,
            market: None,
            positions: &HashMap::new(),
            balances: &HashMap::new(),
            open_orders: &HashMap::new(),
            open_parent_orders: &HashMap::new(),
            margin_status: &HashMap::new(),
            now: Utc::now(),
        };
        assert!(strategy.on_market_event(&event, &ctx).is_empty());
        assert!(readiness.on_market_event(&event, &ctx).is_empty());
        for (phase, engaged, blocked) in [
            (None, false, false),
            (None, true, true),
            (Some(HealthPhase::Initializing), false, true),
            (Some(HealthPhase::Reconciling), false, true),
            (Some(HealthPhase::Running), false, false),
            (Some(HealthPhase::Running), true, true),
            (Some(HealthPhase::Degraded), true, true),
            (Some(HealthPhase::Halted), true, true),
        ] {
            ctx.health = Some(HealthObservation {
                phase,
                kill_switch_engaged: engaged,
                blocks_submissions: blocked,
                open_order_queries: None,
                order_status_queries: None,
                client_id_queries: None,
                protective_identity_queries: None,
                execution_snapshot_queries: None,
                fill_history_queries: None,
                foreign_open_order_queries: None,
                account_wallet_queries: None,
                account_commission_queries: None,
                user_streams: None,
            });
            assert_eq!(
                strategy.on_market_event(&event, &ctx).len(),
                usize::from(phase == Some(HealthPhase::Running) && !engaged && !blocked)
            );
            assert_eq!(readiness.on_market_event(&event, &ctx).len(), 1);
        }
    });
}

#[test]
fn optional_outcome_callback_validates_entry_point_and_isolates_runtime_errors() {
    use apexes_strategy::{AttemptStage, OrderOutcome, OrderOutcomeKind};
    with_runtime(|| {
        assert!(matches!(
            DriftScriptStrategy::from_file(&fixture_path("invalid_outcome_callback.drift")),
            Err(apexes_strategy::error::StrategyError::OrderOutcomeNotCallable)
        ));
        let mut strategy =
            DriftScriptStrategy::from_file(&fixture_path("error_outcome_callback.drift")).unwrap();
        let event = sample_trade_event();
        let ctx = StrategyContext {
            health: None,
            capital: None,
            costs: None,
            book: None,
            depth_book: None,
            market: None,
            positions: &HashMap::new(),
            balances: &HashMap::new(),
            open_orders: &HashMap::new(),
            open_parent_orders: &HashMap::new(),
            margin_status: &HashMap::new(),
            now: Utc::now(),
        };
        let intents = strategy.on_market_event(&event, &ctx);
        assert_eq!(intents.len(), 1);
        strategy.on_order_outcome(&OrderOutcome {
            intent_id: None,
            at: ctx.now,
            stage: AttemptStage::Decision,
            intent: &intents[0],
            kind: OrderOutcomeKind::Rejected {
                code: "risk_rejected",
            },
        });
        assert_eq!(strategy.on_market_event(&event, &ctx).len(), 1);
        // Existing script with no callback remains valid.
        let mut legacy = DriftScriptStrategy::from_file(&fixture_path("always_buy.drift")).unwrap();
        legacy.on_order_outcome(&OrderOutcome {
            intent_id: None,
            at: ctx.now,
            stage: AttemptStage::Decision,
            intent: &intents[0],
            kind: OrderOutcomeKind::Rejected {
                code: "risk_rejected",
            },
        });
        assert_eq!(legacy.on_market_event(&event, &ctx).len(), 1);
    });
}

#[test]
fn parent_callback_distinguishes_submission_status_failure_and_missing() {
    use apexes_strategy::{ParentOrderId, ParentOutcome, ParentOutcomeKind, ParentPhase};
    with_runtime(|| {
        let mut strategy =
            DriftScriptStrategy::from_file(&fixture_path("parent_outcome.drift")).unwrap();
        let mut donor = DriftScriptStrategy::from_file(&fixture_path("always_buy.drift")).unwrap();
        let event = sample_trade_event();
        let ctx = StrategyContext {
            health: None,
            capital: None,
            costs: None,
            book: None,
            depth_book: None,
            market: None,
            positions: &HashMap::new(),
            balances: &HashMap::new(),
            open_orders: &HashMap::new(),
            open_parent_orders: &HashMap::new(),
            margin_status: &HashMap::new(),
            now: Utc::now(),
        };
        let mut intents = donor.on_market_event(&event, &ctx);
        let mut intent = intents.remove(0);
        intent.execution_algo = Some(apexes_strategy::ExecutionAlgoSpec::Twap {
            duration: std::time::Duration::from_secs(1),
            slices: 1,
        });
        let id = ParentOrderId(uuid::Uuid::from_u128(1));
        let other = ParentOrderId(uuid::Uuid::from_u128(2));
        let outcomes = [
            ParentOutcomeKind::Submitted {
                id,
                intent: &intent,
            },
            ParentOutcomeKind::StatusChanged {
                id,
                previous: ParentPhase::Scheduling,
                current: ParentPhase::Completed,
            },
            ParentOutcomeKind::StatusChanged {
                id: other,
                previous: ParentPhase::Scheduling,
                current: ParentPhase::Failed,
            },
            ParentOutcomeKind::Unavailable { id },
            ParentOutcomeKind::SubmissionFailed { intent: &intent },
        ];
        for (index, kind) in outcomes.into_iter().enumerate() {
            strategy.on_parent_outcome(&ParentOutcome {
                intent_id: None,
                at: ctx.now,
                kind,
            });
            assert_eq!(
                strategy.on_market_event(&event, &ctx).len(),
                usize::from(index == 4)
            );
        }
    });
}

#[path = "checkpoint_scoped/mod.rs"]
mod checkpoint_scoped;

#[test]
fn event_margin_context_preserves_scope_and_optional_ledger_status() {
    use apexes_core::{AssetClass, Instrument, MarginMode, MarketType};
    use apexes_strategy::{InstrumentContext, Position, PositionMarginStatus};
    with_runtime(|| {
        let mut strategy =
            DriftScriptStrategy::from_file(&fixture_path("event_margin_context.drift")).unwrap();
        let event = sample_trade_event();
        let instrument = Instrument::new(
            "BTCUSDT",
            MarketType::Crypto,
            Venue::Binance,
            AssetClass::Perpetual,
            Some("BTC".into()),
            Some("USDT".into()),
            dec!(0.01),
            dec!(0.001),
            dec!(1),
        )
        .unwrap();
        let scope = [instrument.clone()];
        let rules = HashMap::new();
        let position = Position {
            symbol: "BTCUSDT".into(),
            quantity: dec!(1),
            average_entry_price: dec!(100),
            leverage: Some(dec!(5)),
            margin_mode: Some(MarginMode::Isolated),
            allocated_margin: dec!(20),
        };
        let positions = HashMap::from([(position.symbol.clone(), position.clone())]);
        let statuses = HashMap::from([(
            position.symbol.clone(),
            PositionMarginStatus {
                margin_ratio: Some(dec!(2)),
                liquidation_price: Some(dec!(80)),
            },
        )]);
        let mut ctx = StrategyContext {
            health: None,
            capital: None,
            costs: None,
            book: None,
            depth_book: None,
            market: InstrumentContext::for_event(&event, &scope, &rules),
            positions: &positions,
            balances: &HashMap::new(),
            open_orders: &HashMap::new(),
            open_parent_orders: &HashMap::new(),
            margin_status: &statuses,
            now: Utc::now(),
        };
        let isolated = ctx.event_margin(&event).unwrap();
        assert_eq!(isolated.margin_ratio, Some(dec!(2)));
        assert_eq!(isolated.liquidation_price, Some(dec!(80)));
        assert_eq!(strategy.on_market_event(&event, &ctx)[0].quantity, dec!(1));
        let mut cross = position.clone();
        cross.margin_mode = Some(MarginMode::Cross);
        let cross_positions = HashMap::from([(cross.symbol.clone(), cross)]);
        let cross_status = HashMap::from([(
            position.symbol.clone(),
            PositionMarginStatus {
                margin_ratio: None,
                liquidation_price: Some(dec!(80)),
            },
        )]);
        ctx.positions = &cross_positions;
        ctx.margin_status = &cross_status;
        let observed = ctx.event_margin(&event).unwrap();
        assert_eq!(observed.margin_ratio, None);
        assert_eq!(observed.liquidation_price, None);
        assert_eq!(strategy.on_market_event(&event, &ctx)[0].quantity, dec!(2));
        let empty = HashMap::new();
        ctx.margin_status = &empty;
        assert!(ctx.event_margin(&event).is_none());
        assert!(strategy.on_market_event(&event, &ctx).is_empty());
        ctx.margin_status = &statuses;
        let mut flat = position.clone();
        flat.quantity = Decimal::ZERO;
        let mut invalid_leverage = position.clone();
        invalid_leverage.leverage = Some(Decimal::ZERO);
        let mut invalid_allocation = position.clone();
        invalid_allocation.allocated_margin = dec!(-1);
        let mut wrong_symbol = position.clone();
        wrong_symbol.symbol = "OTHER".into();
        let mut missing_mode = position.clone();
        missing_mode.margin_mode = None;
        let invalid_positions = [
            flat,
            invalid_leverage,
            invalid_allocation,
            wrong_symbol,
            missing_mode,
        ]
        .map(|p| HashMap::from([("BTCUSDT".into(), p)]));
        for invalid in &invalid_positions {
            ctx.positions = invalid;
            assert!(ctx.event_margin(&event).is_none());
            assert!(strategy.on_market_event(&event, &ctx).is_empty());
        }
        ctx.positions = &positions;
        let MarketEvent::Trade(mut wrong_venue) = event.clone() else {
            panic!("trade fixture")
        };
        wrong_venue.venue = Venue::Okx;
        let wrong_venue = MarketEvent::Trade(wrong_venue);
        assert!(ctx.event_margin(&wrong_venue).is_none());
        assert!(strategy.on_market_event(&wrong_venue, &ctx).is_empty());
        let mut spot = instrument.clone();
        spot.asset_class = AssetClass::Spot;
        let spot_scope = [spot.clone()];
        ctx.market = InstrumentContext::for_event(&event, &spot_scope, &rules);
        assert!(ctx.event_margin(&event).is_none());
        let ambiguous = [instrument, spot];
        ctx.market = InstrumentContext::for_event(&event, &ambiguous, &rules);
        assert!(ctx.event_margin(&event).is_none());
        assert!(strategy.on_market_event(&event, &ctx).is_empty());
    });
}

#[path = "checkpoint_globals/mod.rs"]
mod checkpoint_globals;
