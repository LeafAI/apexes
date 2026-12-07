//! F04.01: compare three opt-in research migrations against independent
//! single-symbol reference interpreters. Synthetic callbacks only.

use apexes_core::{
    AssetClass, Bar, BarInterval, Instrument, MarketEvent, MarketType, Order, OrderId, OrderStatus,
    OrderType, Side, TradeEvent, Venue,
};
use apexes_strategy::{
    CostObservation, InstrumentContext, OrderIntent, OrderRouting, Position, Strategy,
    StrategyContext,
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

#[derive(Clone, Copy, Debug)]
enum Kind {
    Trend,
    MeanReversion,
    Breakout,
}

const KINDS: [Kind; 3] = [Kind::Trend, Kind::MeanReversion, Kind::Breakout];

impl Kind {
    fn stem(self) -> &'static str {
        match self {
            Self::Trend => "reference_trend",
            Self::MeanReversion => "reference_mean_reversion",
            Self::Breakout => "reference_breakout",
        }
    }

    fn entry_price(self, base: Decimal) -> Decimal {
        match self {
            Self::MeanReversion => base * dec!(0.98),
            _ => base * dec!(1.02),
        }
    }

    fn trend_price(self, n: i64) -> Decimal {
        match self {
            Self::MeanReversion => dec!(300) - Decimal::from(n),
            _ => dec!(100) + Decimal::from(n),
        }
    }
}

fn path(kind: Kind, scoped: bool) -> PathBuf {
    let suffix = if scoped { "_scoped.drift" } else { ".drift" };
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../research/strategies")
        .join(format!("{}{suffix}", kind.stem()))
}

fn legacy(kind: Kind, instrument: &Instrument) -> DriftScriptStrategy {
    use sha2::{Digest, Sha256};
    let source = std::fs::read_to_string(path(kind, false)).unwrap();
    // Only substitute the hard-coded symbol, not the decision logic.
    let guard = "event.symbol != \"ETHUSDT\"";
    assert_eq!(source.matches(guard).count(), 1);
    let source = source.replace(guard, &format!("event.symbol != \"{}\"", instrument.symbol));
    let digest = format!("{:x}", Sha256::digest(source.as_bytes()));
    DriftScriptStrategy::from_verified_source(&source, &digest).unwrap()
}

fn scoped(kind: Kind, instruments: &[Instrument]) -> DriftScriptStrategy {
    DriftScriptStrategy::from_file_with_scoped_checkpoints(
        &path(kind, true),
        HashMap::new(),
        instruments,
    )
    .unwrap()
}

fn minute(n: i64) -> DateTime<Utc> {
    DateTime::from_timestamp(1_767_225_600, 0).unwrap() + TimeDelta::minutes(n)
}

fn bar(instrument: &Instrument, n: i64, price: Decimal) -> MarketEvent {
    MarketEvent::Bar(Bar {
        symbol: instrument.symbol.clone(),
        venue: instrument.venue,
        open: price,
        high: price,
        low: price,
        close: price,
        volume: dec!(30),
        interval: BarInterval::OneMinute,
        open_time: minute(n - 1),
        close_time: minute(n),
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
                created_at: minute(0),
                updated_at: minute(0),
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
    fee: Option<Decimal>,
    account: &Account,
) -> Vec<OrderIntent> {
    let rules = HashMap::new();
    let market = InstrumentContext::for_event(event, instruments, &rules);
    let costs = market.and_then(|market| {
        CostObservation::from_frozen_rates(market.instrument(), Decimal::ZERO, fee?)
    });
    let ctx = StrategyContext {
        health: None,
        capital: None,
        costs,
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
    fn new(kind: Kind) -> Self {
        let instruments = instruments();
        Self {
            migrated: scoped(kind, &instruments),
            reference: [
                legacy(kind, &instruments[BTC]),
                legacy(kind, &instruments[ETH]),
            ],
            instruments,
            account: Account::default(),
        }
    }

    fn tick(
        &mut self,
        index: usize,
        n: i64,
        price: Decimal,
        fee: Option<Decimal>,
    ) -> Vec<OrderIntent> {
        let instrument = &self.instruments[index];
        let event = bar(instrument, n, price);
        let expected = evaluate(
            &mut self.reference[index],
            std::slice::from_ref(instrument),
            &event,
            minute(n),
            fee,
            &self.account.local(&instrument.symbol),
        );
        let actual = evaluate(
            &mut self.migrated,
            &self.instruments,
            &event,
            minute(n),
            fee,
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

    fn enable(&mut self, enabled: bool) {
        let value = if enabled { Decimal::ONE } else { Decimal::ZERO };
        self.migrated.set_param("enabled", value).unwrap();
        for strategy in &mut self.reference {
            strategy.set_param("enabled", value).unwrap();
        }
    }
}

const FEE: Option<Decimal> = Some(dec!(10));

#[test]
fn asymmetric_warmup_and_fee_independent_exits_match_legacy() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let _guard = rt.enter();
    for kind in KINDS {
        let mut h = Harness::new(kind);
        // Independent flat histories with different scales and event counts.
        for n in 1..=8 {
            assert!(h.tick(BTC, n, dec!(1000), FEE).is_empty());
            if n <= 2 {
                assert!(h.tick(ETH, n, dec!(100), FEE).is_empty());
            }
        }
        let entry = kind.entry_price(dec!(1000));
        let buy = h.tick(BTC, 9, entry, FEE);
        assert_eq!(buy.len(), 1, "{kind:?}");
        assert_eq!(buy[0].side, Side::Buy);
        h.fill(BTC, &buy, entry);
        for n in 3..=8 {
            assert!(h.tick(ETH, n, dec!(100), FEE).is_empty());
        }
        let entry = kind.entry_price(dec!(100));
        let buy = h.tick(ETH, 9, entry, FEE);
        assert_eq!(buy.len(), 1, "{kind:?}");
        assert_eq!(buy[0].side, Side::Buy);
        h.fill(ETH, &buy, entry);

        // Explicit disable is an exit even when fee evidence is missing.
        h.enable(false);
        let sell = h.tick(BTC, 10, dec!(1000), None);
        assert_eq!(sell.len(), 1);
        assert_eq!(sell[0].side, Side::Sell);
        h.fill(BTC, &sell, dec!(1000));
        assert!(h.account.positions.contains_key("ETHUSDT"));
        let sell = h.tick(ETH, 10, dec!(100), None);
        assert_eq!(sell.len(), 1);
        assert_eq!(sell[0].side, Side::Sell);
        h.fill(ETH, &sell, dec!(100));
        assert!(h.account.positions.is_empty());
    }
}

#[test]
fn working_order_and_fee_gates_remain_instrument_local() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let _guard = rt.enter();
    for kind in KINDS {
        let mut h = Harness::new(kind);
        for n in 1..=8 {
            assert!(h.tick(BTC, n, dec!(1000), FEE).is_empty());
            assert!(h.tick(ETH, n, dec!(100), FEE).is_empty());
        }
        h.account.working(&h.instruments[BTC]);
        assert!(h.tick(BTC, 9, kind.entry_price(dec!(1000)), FEE).is_empty());
        assert!(
            h.tick(ETH, 9, kind.entry_price(dec!(100)), Some(dec!(100)))
                .is_empty()
        );
        let eth = h.tick(ETH, 10, kind.entry_price(kind.entry_price(dec!(100))), FEE);
        assert_eq!(eth.len(), 1, "{kind:?}");
        assert_eq!(eth[0].side, Side::Buy);
        assert!(
            h.tick(BTC, 10, kind.entry_price(kind.entry_price(dec!(1000))), FEE)
                .is_empty()
        );
        h.account.orders.clear();
        let btc = h.tick(
            BTC,
            11,
            kind.entry_price(kind.entry_price(kind.entry_price(dec!(1000)))),
            FEE,
        );
        assert_eq!(btc.len(), 1, "{kind:?}");
        assert_eq!(btc[0].side, Side::Buy);
    }
}

#[test]
fn per_instrument_entry_budget_and_cooldown_match_independent_references() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let _guard = rt.enter();
    for kind in KINDS {
        let mut h = Harness::new(kind);
        let mut counts = [0; 2];
        let mut previous = [None; 2];
        // No fills: the reference counts submitted intents, not executions.
        for n in 1..=100 {
            for index in [BTC, ETH] {
                let base = kind.trend_price(n);
                let price = if index == BTC { base * dec!(10) } else { base };
                let intents = h.tick(index, n, price, FEE);
                assert!(intents.iter().all(|intent| intent.side == Side::Buy));
                if !intents.is_empty() {
                    assert_eq!(intents.len(), 1);
                    if let Some(last) = previous[index] {
                        assert!(n - last >= 3);
                    }
                    previous[index] = Some(n);
                    counts[index] += 1;
                }
            }
        }
        assert_eq!(counts, [15, 15], "{kind:?}");
    }
}

#[test]
fn duplicate_early_and_non_bar_events_do_not_change_scoped_checkpoint() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let _guard = rt.enter();
    for kind in KINDS {
        let mut h = Harness::new(kind);
        for n in 1..=8 {
            assert!(h.tick(BTC, n, dec!(1000), FEE).is_empty());
            assert!(h.tick(ETH, n, dec!(100), FEE).is_empty());
            let before = h.migrated.checkpoint_payload().unwrap();
            assert!(h.tick(ETH, n, dec!(100), FEE).is_empty());
            assert_eq!(h.migrated.checkpoint_payload().unwrap(), before);
        }
        let event = bar(&h.instruments[ETH], 9, kind.entry_price(dec!(100)));
        let before = h.migrated.checkpoint_payload().unwrap();
        assert!(
            evaluate(
                &mut h.migrated,
                &h.instruments,
                &event,
                minute(8),
                FEE,
                &h.account
            )
            .is_empty()
        );
        let trade = MarketEvent::Trade(TradeEvent {
            symbol: "ETHUSDT".into(),
            venue: Venue::Binance,
            price: dec!(100),
            quantity: Decimal::ONE,
            side: None,
            trade_id: None,
            timestamp: minute(9),
        });
        assert!(
            evaluate(
                &mut h.migrated,
                &h.instruments,
                &trade,
                minute(9),
                FEE,
                &h.account
            )
            .is_empty()
        );
        assert_eq!(h.migrated.checkpoint_payload().unwrap(), before);
        assert_eq!(h.tick(ETH, 9, kind.entry_price(dec!(100)), FEE).len(), 1);
    }
}

fn identity(kind: Kind, strategy: &DriftScriptStrategy) -> StateIdentity {
    StateIdentity {
        strategy: format!("{}-scoped", kind.stem()),
        revision: "v1".into(),
        config_sha256: strategy.scoped_config_sha256().unwrap().into(),
        scope: "offline:btc-eth".into(),
        payload_version: 1,
    }
}

fn cursor(n: i64) -> StateCursor {
    StateCursor {
        ordinal: (n * 2) as u64,
        observed_at: minute(n),
    }
}

#[test]
fn checkpoint_restores_indicators_prior_prices_counters_and_time_gates() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let _guard = rt.enter();
    for kind in KINDS {
        let mut h = Harness::new(kind);
        for n in 1..=8 {
            assert!(h.tick(BTC, n, dec!(1000), FEE).is_empty());
            assert!(h.tick(ETH, n, dec!(100), FEE).is_empty());
        }
        for (index, base) in [(BTC, dec!(1000)), (ETH, dec!(100))] {
            let price = kind.entry_price(base);
            let buy = h.tick(index, 9, price, FEE);
            assert_eq!(buy.len(), 1);
            h.fill(index, &buy, price);
        }
        let id = identity(kind, &h.migrated);
        let bytes = checkpoint::capture(&h.migrated, id.clone(), cursor(9)).unwrap();
        let mut restored = scoped(kind, &h.instruments);
        checkpoint::restore(
            &mut restored,
            scoped(kind, &h.instruments),
            &bytes,
            &id,
            cursor(9),
        )
        .unwrap();
        assert_eq!(
            checkpoint::capture(&restored, id.clone(), cursor(9)).unwrap(),
            bytes
        );
        let mut emitted = 0;
        for n in 10..=30 {
            for index in [BTC, ETH] {
                let base = kind.trend_price(n);
                let price = if index == BTC { base * dec!(10) } else { base };
                let event = bar(&h.instruments[index], n, price);
                let actual = evaluate(
                    &mut restored,
                    &h.instruments,
                    &event,
                    minute(n),
                    FEE,
                    &h.account,
                );
                let expected = h.tick(index, n, price, FEE);
                compare(&actual, &expected);
                emitted += actual.len();
                h.fill(index, &expected, price);
            }
            assert_eq!(
                checkpoint::capture(&restored, id.clone(), cursor(n)).unwrap(),
                checkpoint::capture(&h.migrated, id.clone(), cursor(n)).unwrap(),
            );
        }
        assert!(emitted > 0, "{kind:?}");
    }
}

#[test]
fn fresh_session_has_no_warmup_or_entry_history() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let _guard = rt.enter();
    for kind in KINDS {
        let mut h = Harness::new(kind);
        for n in 1..=8 {
            assert!(h.tick(BTC, n, dec!(1000), FEE).is_empty());
            assert!(h.tick(ETH, n, dec!(100), FEE).is_empty());
        }
        assert_eq!(h.tick(BTC, 9, kind.entry_price(dec!(1000)), FEE).len(), 1);
        let mut fresh = Harness::new(kind);
        assert!(
            fresh
                .tick(BTC, 9, kind.entry_price(dec!(1000)), FEE)
                .is_empty()
        );
        assert!(
            fresh
                .tick(ETH, 9, kind.entry_price(dec!(100)), FEE)
                .is_empty()
        );
    }
}

#[path = "scoped_reference/relative_strength.rs"]
mod relative_strength;

#[path = "scoped_reference/recovery.rs"]
mod recovery;
