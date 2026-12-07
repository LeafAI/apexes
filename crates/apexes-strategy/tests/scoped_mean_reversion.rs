//! F04.01: 600-trade mean-reversion intent parity and scoped checkpoint
//! continuation. Synthetic callbacks only, with no real order submission.

use apexes_core::{
    AssetClass, Bar, BarInterval, Instrument, MarketEvent, MarketType, Order, OrderId, OrderStatus,
    OrderType, Side, TradeEvent, Venue,
};
use apexes_strategy::{
    InstrumentContext, OrderIntent, OrderRouting, Position, Strategy, StrategyContext,
    checkpoint::{self, StateCursor, StateIdentity},
    drift_dsl::DriftScriptStrategy,
};
use chrono::{DateTime, TimeDelta, Utc};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use std::{collections::HashMap, path::PathBuf};

const BTC: usize = 0;
const ETH: usize = 1;

fn instruments() -> Vec<Instrument> {
    [("BTCUSDT", "BTC"), ("ETHUSDT", "ETH")]
        .into_iter()
        .map(|(symbol, base)| {
            Instrument::new(
                symbol,
                MarketType::Crypto,
                Venue::Binance,
                AssetClass::Spot,
                Some(base.into()),
                Some("USDT".into()),
                dec!(0.01),
                dec!(0.0001),
                Decimal::ONE,
            )
            .unwrap()
        })
        .collect()
}

fn path(scoped: bool) -> PathBuf {
    let file = if scoped {
        "../../research/strategies/mean_reversion_scoped.drift"
    } else {
        "../../deploy/strategy.mean_reversion.drift"
    };
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(file)
}

fn legacy() -> DriftScriptStrategy {
    DriftScriptStrategy::from_file(&path(false)).unwrap()
}

fn scoped(instruments: &[Instrument]) -> DriftScriptStrategy {
    DriftScriptStrategy::from_file_with_scoped_checkpoints(&path(true), HashMap::new(), instruments)
        .unwrap()
}

fn instant(n: i64) -> DateTime<Utc> {
    DateTime::from_timestamp(1_767_225_600, 0).unwrap() + TimeDelta::seconds(n)
}

fn trade(instrument: &Instrument, n: i64, price: Decimal) -> MarketEvent {
    MarketEvent::Trade(TradeEvent {
        symbol: instrument.symbol.clone(),
        venue: instrument.venue,
        price,
        quantity: Decimal::ONE,
        side: None,
        trade_id: Some(n.to_string()),
        timestamp: instant(n),
    })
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

#[derive(Default)]
struct Account {
    positions: HashMap<String, Position>,
    orders: HashMap<OrderId, Order>,
}

impl Account {
    fn hold(&mut self, instrument: &Instrument, quantity: Decimal, price: Decimal) {
        self.positions.insert(
            instrument.symbol.clone(),
            Position {
                symbol: instrument.symbol.clone(),
                quantity,
                average_entry_price: price,
                leverage: None,
                margin_mode: None,
                allocated_margin: Decimal::ZERO,
            },
        );
    }

    fn working(&mut self, instrument: &Instrument) {
        let id = OrderId(uuid::Uuid::new_v4());
        self.orders.insert(
            id,
            Order {
                reduce_only: false,
                id,
                exchange_order_id: None,
                symbol: instrument.symbol.clone(),
                venue: instrument.venue,
                asset_class: AssetClass::Spot,
                side: Side::Buy,
                order_type: OrderType::Market,
                quantity: dec!(0.1),
                price: None,
                stop_price: None,
                leverage: None,
                margin_mode: None,
                filled_quantity: Decimal::ZERO,
                status: OrderStatus::New,
                created_at: instant(0),
                updated_at: instant(0),
            },
        );
    }

    fn local(&self, symbol: &str) -> Self {
        Self {
            positions: self
                .positions
                .iter()
                .filter(|(key, _)| key.as_str() == symbol)
                .map(|(key, value)| (key.clone(), value.clone()))
                .collect(),
            orders: self
                .orders
                .iter()
                .filter(|(_, order)| order.symbol == symbol)
                .map(|(key, value)| (*key, value.clone()))
                .collect(),
        }
    }

    fn apply(&mut self, instrument: &Instrument, intent: &OrderIntent, price: Decimal) {
        match intent.side {
            Side::Buy => self.hold(instrument, intent.quantity, price),
            Side::Sell => {
                self.positions.remove(&instrument.symbol);
            }
        }
    }
}

fn evaluate(
    strategy: &mut DriftScriptStrategy,
    instruments: &[Instrument],
    event: &MarketEvent,
    now: DateTime<Utc>,
    account: &Account,
) -> Vec<OrderIntent> {
    let rules = HashMap::new();
    let market = InstrumentContext::for_event(event, instruments, &rules);
    let ctx = StrategyContext {
        health: None,
        capital: None,
        costs: None,
        book: None,
        depth_book: None,
        market,
        positions: &account.positions,
        balances: &HashMap::new(),
        open_orders: &account.orders,
        open_parent_orders: &HashMap::new(),
        margin_status: &HashMap::new(),
        now,
    };
    strategy.on_market_event(event, &ctx)
}

struct Harness {
    instruments: Vec<Instrument>,
    migrated: DriftScriptStrategy,
    reference: [DriftScriptStrategy; 2],
    account: Account,
}

impl Harness {
    fn new() -> Self {
        let instruments = instruments();
        Self {
            migrated: scoped(&instruments),
            reference: [legacy(), legacy()],
            instruments,
            account: Account::default(),
        }
    }

    fn tick(&mut self, index: usize, n: i64, price: Decimal) -> Vec<OrderIntent> {
        let instrument = &self.instruments[index];
        let event = trade(instrument, n, price);
        let expected = evaluate(
            &mut self.reference[index],
            std::slice::from_ref(instrument),
            &event,
            instant(n),
            &self.account.local(&instrument.symbol),
        );
        let actual = evaluate(
            &mut self.migrated,
            &self.instruments,
            &event,
            instant(n),
            &self.account,
        );
        compare(&actual, &expected);
        actual
    }

    fn fill(&mut self, index: usize, intents: &[OrderIntent], price: Decimal) {
        for intent in intents {
            self.account.apply(&self.instruments[index], intent, price);
        }
    }

    fn param(&mut self, name: &str, value: Decimal) {
        self.migrated.set_param(name, value).unwrap();
        for strategy in &mut self.reference {
            strategy.set_param(name, value).unwrap();
        }
    }
}

fn identity(strategy: &DriftScriptStrategy) -> StateIdentity {
    StateIdentity {
        strategy: "mean-reversion-scoped".into(),
        revision: "v1".into(),
        config_sha256: strategy.scoped_config_sha256().unwrap().into(),
        scope: "offline:btc-eth".into(),
        payload_version: 1,
    }
}

fn cursor(n: i64) -> StateCursor {
    StateCursor {
        ordinal: n as u64,
        observed_at: instant(n),
    }
}

fn assert_side(intents: &[OrderIntent], side: Side) {
    assert_eq!(intents.len(), 1, "{intents:?}");
    assert_eq!(intents[0].side, side);
}

#[test]
fn unsupported_observations_do_not_populate_state() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let _guard = rt.enter();
    let mut h = Harness::new();
    let before = h.migrated.checkpoint_payload().unwrap();
    let instrument = &h.instruments[BTC];
    let event = MarketEvent::Bar(Bar {
        symbol: instrument.symbol.clone(),
        venue: instrument.venue,
        open: dec!(1000),
        high: dec!(1000),
        low: dec!(1000),
        close: dec!(1000),
        volume: Decimal::ONE,
        interval: BarInterval::OneMinute,
        open_time: instant(0),
        close_time: instant(60),
    });
    assert!(
        evaluate(
            &mut h.migrated,
            &h.instruments,
            &event,
            instant(60),
            &h.account
        )
        .is_empty()
    );
    let event = trade(instrument, 61, dec!(1000));
    assert!(evaluate(&mut h.migrated, &[], &event, instant(61), &h.account).is_empty());
    let event = trade(instrument, 62, Decimal::ZERO);
    assert!(
        evaluate(
            &mut h.migrated,
            &h.instruments,
            &event,
            instant(62),
            &h.account
        )
        .is_empty()
    );
    assert_eq!(h.migrated.checkpoint_payload().unwrap(), before);
}

fn warm(h: &mut Harness, index: usize, ordinal: &mut i64, price: Decimal, count: usize) {
    for _ in 0..count {
        *ordinal += 1;
        assert!(h.tick(index, *ordinal, price).is_empty());
    }
}

#[test]
fn original_600_trade_window_is_preserved_per_symbol() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let _guard = rt.enter();
    let mut h = Harness::new();
    let mut n = 0;
    warm(&mut h, BTC, &mut n, dec!(1000), 598);
    warm(&mut h, ETH, &mut n, dec!(100), 599);
    // The first dip is BTC's 599th accepted trade, so it cannot enter.
    n += 1;
    assert!(h.tick(BTC, n, dec!(995)).is_empty());
    n += 1;
    let eth = h.tick(ETH, n, dec!(99.5));
    assert_side(&eth, Side::Buy);
    h.fill(ETH, &eth, dec!(99.5));
    n += 1;
    let btc = h.tick(BTC, n, dec!(995));
    assert_side(&btc, Side::Buy);
    h.fill(BTC, &btc, dec!(995));
    // Warm-up and order spacing count only accepted trades for that symbol.
    warm(&mut h, ETH, &mut n, dec!(99.5), 4);
    n += 1;
    let eth_exit = h.tick(ETH, n, dec!(100));
    assert_side(&eth_exit, Side::Sell);
    h.fill(ETH, &eth_exit, dec!(100));
    n += 1;
    assert!(h.tick(BTC, n, dec!(1000)).is_empty());
}

#[test]
fn rejected_prints_and_resync_are_local_and_do_not_shorten_warmup() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let _guard = rt.enter();
    let mut h = Harness::new();
    let mut n = 0;
    h.param("guard_resync", dec!(3));
    warm(&mut h, BTC, &mut n, dec!(1000), 598);
    warm(&mut h, ETH, &mut n, dec!(100), 598);
    // Two outliers on each symbol are rejected, not four on one symbol.
    for _ in 0..2 {
        warm(&mut h, BTC, &mut n, dec!(500), 1);
        warm(&mut h, ETH, &mut n, dec!(50), 1);
    }
    // Third BTC outlier reanchors and is accepted as trade 599.
    warm(&mut h, BTC, &mut n, dec!(500), 1);
    // Returning to ETH's previous anchor clears its own rejected streak.
    warm(&mut h, ETH, &mut n, dec!(100), 1);
    n += 1;
    let eth = h.tick(ETH, n, dec!(99.5));
    assert_side(&eth, Side::Buy);
    // BTC is still independently anchored at 500. No cross-symbol warm-up.
    n += 1;
    let btc = h.tick(BTC, n, dec!(500));
    assert_side(&btc, Side::Buy);
}

#[test]
fn working_order_and_disabled_gates_keep_accepted_windows_warm() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let _guard = rt.enter();
    let mut h = Harness::new();
    let mut n = 0;
    h.param("enabled", Decimal::ZERO);
    h.account.working(&h.instruments[BTC]);
    warm(&mut h, BTC, &mut n, dec!(1000), 600);
    warm(&mut h, ETH, &mut n, dec!(100), 599);
    h.param("enabled", Decimal::ONE);
    n += 1;
    assert!(h.tick(BTC, n, dec!(995)).is_empty());
    h.account.orders.clear();
    n += 1;
    assert_side(&h.tick(BTC, n, dec!(995)), Side::Buy);
    n += 1;
    assert_side(&h.tick(ETH, n, dec!(99.5)), Side::Buy);
}

#[test]
fn entry_caps_cooldown_and_hot_notional_are_independent() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let _guard = rt.enter();
    let mut h = Harness::new();
    let mut n = 0;
    h.param("max_entries", Decimal::ONE);
    h.param("order_gap", Decimal::ONE);
    h.param("cooldown", dec!(2));
    warm(&mut h, BTC, &mut n, dec!(1000), 599);
    warm(&mut h, ETH, &mut n, dec!(100), 599);
    n += 1;
    let btc = h.tick(BTC, n, dec!(995));
    assert_side(&btc, Side::Buy);
    h.fill(BTC, &btc, dec!(995));
    n += 1;
    let exit = h.tick(BTC, n, dec!(1000));
    assert_side(&exit, Side::Sell);
    h.fill(BTC, &exit, dec!(1000));
    h.param("notional", dec!(75));
    n += 1;
    let eth = h.tick(ETH, n, dec!(99.5));
    assert_side(&eth, Side::Buy);
    assert_eq!(eth[0].quantity, dec!(0.7537));
    // BTC's entry cap remains spent even after cooldown.
    warm(&mut h, BTC, &mut n, dec!(995), 4);
}

#[test]
fn restored_full_windows_guard_streak_and_intent_state_match_continuation() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let _guard = rt.enter();
    let mut h = Harness::new();
    let mut n = 0;
    h.param("guard_resync", dec!(3));
    warm(&mut h, BTC, &mut n, dec!(1000), 599);
    warm(&mut h, ETH, &mut n, dec!(100), 599);
    n += 1;
    let btc = h.tick(BTC, n, dec!(995));
    assert_side(&btc, Side::Buy);
    h.fill(BTC, &btc, dec!(995));
    warm(&mut h, ETH, &mut n, dec!(50), 2);
    let id = identity(&h.migrated);
    let bytes = checkpoint::capture(&h.migrated, id.clone(), cursor(n)).unwrap();
    let candidate = || {
        let mut s = scoped(&h.instruments);
        s.set_param("guard_resync", dec!(3)).unwrap();
        s
    };
    let mut restored = candidate();
    checkpoint::restore(&mut restored, candidate(), &bytes, &id, cursor(n)).unwrap();
    assert_eq!(
        checkpoint::capture(&restored, id.clone(), cursor(n)).unwrap(),
        bytes
    );
    for (index, price) in [
        (ETH, dec!(50)),
        (BTC, dec!(1000)),
        (ETH, dec!(50)),
        (BTC, dec!(1000)),
        (BTC, dec!(1000)),
        (BTC, dec!(1000)),
        (BTC, dec!(1000)),
    ] {
        n += 1;
        let event = trade(&h.instruments[index], n, price);
        let actual = evaluate(
            &mut restored,
            &h.instruments,
            &event,
            instant(n),
            &h.account,
        );
        let expected = h.tick(index, n, price);
        compare(&actual, &expected);
        assert_eq!(
            checkpoint::capture(&restored, id.clone(), cursor(n)).unwrap(),
            checkpoint::capture(&h.migrated, id.clone(), cursor(n)).unwrap()
        );
        if index == ETH && price == dec!(50) && !actual.is_empty() {
            h.fill(ETH, &actual, price);
        }
    }
}
