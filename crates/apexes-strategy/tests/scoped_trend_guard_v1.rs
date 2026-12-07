//! F04.01: independent trade-based V1 intent parity and scoped checkpoint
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
        "../../research/strategies/trend_guard_v1_scoped.drift"
    } else {
        "../../deploy/strategy.trend_guard.drift"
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
        strategy: "trend-guard-v1-scoped".into(),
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
fn asymmetric_warmup_and_trade_count_pacing_match_legacy() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let _guard = rt.enter();
    let mut h = Harness::new();
    let mut ordinal = 0;
    // BTC gets 119 independent observations before ETH gets its 60th.
    for n in 1..=119 {
        ordinal += 1;
        assert!(h.tick(BTC, ordinal, dec!(1000)).is_empty());
        if n <= 59 {
            ordinal += 1;
            assert!(h.tick(ETH, ordinal, dec!(100)).is_empty());
        }
    }
    ordinal += 1;
    let btc = h.tick(BTC, ordinal, dec!(1100));
    assert_side(&btc, Side::Buy);
    h.fill(BTC, &btc, dec!(1100));
    ordinal += 1;
    assert!(h.tick(ETH, ordinal, dec!(110)).is_empty());
    for _ in 61..=119 {
        ordinal += 1;
        assert!(h.tick(ETH, ordinal, dec!(100)).is_empty());
    }
    ordinal += 1;
    let eth = h.tick(ETH, ordinal, dec!(110));
    assert_side(&eth, Side::Buy);
    h.fill(ETH, &eth, dec!(110));
    // A stop is not blocked by the recent entry's order gap.
    ordinal += 1;
    let exit = h.tick(BTC, ordinal, dec!(1000));
    assert_side(&exit, Side::Sell);
    h.fill(BTC, &exit, dec!(1000));
    ordinal += 1;
    assert!(h.tick(ETH, ordinal, dec!(110)).is_empty());
    h.param("enabled", Decimal::ZERO);
    ordinal += 1;
    let exit = h.tick(ETH, ordinal, dec!(110));
    assert_side(&exit, Side::Sell);
}

#[test]
fn cold_exit_retry_counts_only_own_trades_and_respects_working_order() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let _guard = rt.enter();
    let mut h = Harness::new();
    h.account.hold(&h.instruments[BTC], dec!(0.1), dec!(1000));
    h.account.hold(&h.instruments[ETH], dec!(0.4), dec!(100));
    h.account.working(&h.instruments[BTC]);
    assert!(h.tick(BTC, 1, dec!(900)).is_empty());
    let eth = h.tick(ETH, 2, dec!(90));
    assert_side(&eth, Side::Sell);
    assert_eq!(eth[0].quantity, dec!(0.4));
    h.account.orders.clear();
    let btc = h.tick(BTC, 3, dec!(900));
    assert_side(&btc, Side::Sell);
    // Neither intent is filled. ETH ticks cannot accelerate BTC retry.
    for n in 4..=18 {
        let _ = h.tick(ETH, n, dec!(90));
    }
    for n in 19..=22 {
        assert!(h.tick(BTC, n, dec!(900)).is_empty());
    }
    assert_side(&h.tick(BTC, 23, dec!(900)), Side::Sell);
}

#[test]
fn independent_entry_caps_and_hot_notional_match_legacy() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let _guard = rt.enter();
    let mut h = Harness::new();
    h.param("max_entries", dec!(2));
    h.param("order_gap_trades", dec!(3));
    let mut counts = [0; 2];
    for n in 1..=155 {
        if n == 121 {
            h.param("notional", dec!(100));
        }
        for index in [BTC, ETH] {
            let scale = if index == BTC { dec!(10) } else { Decimal::ONE };
            let price = (dec!(100) + Decimal::from(n)) * scale;
            let intents = h.tick(index, n * 2 + index as i64, price);
            assert!(intents.iter().all(|intent| intent.side == Side::Buy));
            if n < 120 {
                assert!(intents.is_empty());
            }
            if n == 120 {
                assert_side(&intents, Side::Buy);
            }
            if n == 123 {
                assert_side(&intents, Side::Buy);
                let expected = (dec!(100) / price / dec!(0.0001)).floor() * dec!(0.0001);
                assert_eq!(intents[0].quantity, expected);
            }
            counts[index] += intents.len();
        }
    }
    // No simulated fills; sending an intent consumes the legacy budget.
    assert_eq!(counts, [2, 2]);
}

#[test]
fn blocked_trades_still_warm_indicators_for_only_their_symbol() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let _guard = rt.enter();
    let mut h = Harness::new();
    h.account.working(&h.instruments[BTC]);
    h.param("enabled", Decimal::ZERO);
    for n in 1..=120 {
        assert!(h.tick(BTC, n, dec!(1000) + Decimal::from(n)).is_empty());
    }
    h.param("enabled", Decimal::ONE);
    assert!(h.tick(BTC, 121, dec!(1300)).is_empty());
    h.account.orders.clear();
    assert_side(&h.tick(BTC, 122, dec!(1310)), Side::Buy);
    assert!(h.tick(ETH, 123, dec!(100)).is_empty());
}

#[test]
fn stop_cooldown_is_local_and_measured_in_trades() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let _guard = rt.enter();
    let mut h = Harness::new();
    h.param("cooldown_trades", dec!(3));
    h.param("order_gap_trades", Decimal::ONE);
    h.param("entry_pct", dec!(0.01));
    for n in 1..=119 {
        assert!(h.tick(BTC, n * 2, dec!(1000)).is_empty());
        assert!(h.tick(ETH, n * 2 + 1, dec!(100)).is_empty());
    }
    let buy = h.tick(BTC, 240, dec!(1100));
    assert_side(&buy, Side::Buy);
    h.fill(BTC, &buy, dec!(1100));
    let stop = h.tick(BTC, 241, dec!(1000));
    assert_side(&stop, Side::Sell);
    h.fill(BTC, &stop, dec!(1000));
    let eth = h.tick(ETH, 242, dec!(110));
    assert_side(&eth, Side::Buy);
    for n in 1..=8 {
        assert!(
            h.tick(BTC, 242 + n, dec!(1300) + Decimal::from(n))
                .is_empty()
        );
    }
    assert_side(&h.tick(BTC, 251, dec!(1350)), Side::Buy);
}

#[test]
fn checkpoint_preserves_per_symbol_indicators_counters_and_retry() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let _guard = rt.enter();
    let mut h = Harness::new();
    for n in 1..=119 {
        assert!(h.tick(BTC, n * 2, dec!(1000)).is_empty());
        assert!(h.tick(ETH, n * 2 + 1, dec!(100)).is_empty());
    }
    let btc = h.tick(BTC, 240, dec!(1100));
    assert_side(&btc, Side::Buy);
    h.fill(BTC, &btc, dec!(1100));
    let exit = h.tick(BTC, 241, dec!(1000));
    assert_side(&exit, Side::Sell);
    // Deliberately leave BTC held; the retry counter must survive restore.
    let id = identity(&h.migrated);
    let bytes = checkpoint::capture(&h.migrated, id.clone(), cursor(241)).unwrap();
    let mut restored = scoped(&h.instruments);
    checkpoint::restore(
        &mut restored,
        scoped(&h.instruments),
        &bytes,
        &id,
        cursor(241),
    )
    .unwrap();
    assert_eq!(
        checkpoint::capture(&restored, id.clone(), cursor(241)).unwrap(),
        bytes
    );
    for n in 242..=262 {
        let index = if n % 2 == 0 { ETH } else { BTC };
        let price = if index == ETH { dec!(110) } else { dec!(1000) };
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
        if n == 242 {
            assert_side(&actual, Side::Buy);
        }
        if n == 243 {
            assert!(actual.is_empty());
        }
        if n == 251 {
            assert_side(&actual, Side::Sell);
        }
        assert_eq!(
            checkpoint::capture(&restored, id.clone(), cursor(n)).unwrap(),
            checkpoint::capture(&h.migrated, id.clone(), cursor(n)).unwrap(),
        );
    }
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
