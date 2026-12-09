use super::*;
use crate::{
    CapitalSnapshot, HealthObservation, InstrumentContext, ParentOrderId, ParentOrderStatus,
};
use apexes_core::{
    AssetClass, Instrument, MarketType, Order, OrderId, OrderStatus, OrderType, Side,
    SpotWalletSnapshot, Tick, Venue,
};
use chrono::TimeDelta;
use rust_decimal_macros::dec;
use std::collections::HashMap;
use uuid::Uuid;

fn at() -> DateTime<Utc> {
    DateTime::from_timestamp(1_800_000_000, 0).unwrap()
}

fn instrument() -> Instrument {
    Instrument::new(
        "BTCUSDT",
        MarketType::Crypto,
        Venue::Binance,
        AssetClass::Spot,
        Some("BTC".into()),
        Some("USDT".into()),
        dec!(0.01),
        dec!(0.001),
        Decimal::ONE,
    )
    .unwrap()
}

fn event(i: &Instrument) -> MarketEvent {
    MarketEvent::Tick(Tick {
        symbol: i.symbol.clone(),
        venue: i.venue,
        timestamp: at(),
        bid_price: dec!(99),
        ask_price: dec!(101),
        bid_size: dec!(1),
        ask_size: dec!(1),
    })
}

fn ready() -> HealthObservation {
    HealthObservation {
        phase: Some(HealthPhase::Running),
        kill_switch_engaged: false,
        blocks_submissions: false,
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
    }
}

struct Fixture {
    instrument: Instrument,
    balances: HashMap<String, Decimal>,
    capital: Option<CapitalSnapshot>,
    wallet: Option<SpotWalletSnapshot>,
    health: Option<HealthObservation>,
    orders: HashMap<OrderId, Order>,
    parents: HashMap<ParentOrderId, ParentOrderStatus>,
    now: DateTime<Utc>,
}

impl Fixture {
    fn new() -> Self {
        Self {
            instrument: instrument(),
            balances: HashMap::from([("BTC".into(), dec!(2)), ("USDT".into(), dec!(1000))]),
            capital: Some(CapitalSnapshot::managed_oms(HashMap::from([
                (
                    "BTC".into(),
                    CapitalObservation::from_balances(dec!(2), Decimal::ZERO).unwrap(),
                ),
                (
                    "USDT".into(),
                    CapitalObservation::from_balances(dec!(1000), Decimal::ZERO).unwrap(),
                ),
            ]))),
            wallet: Some(Self::wallet(
                dec!(2),
                Decimal::ZERO,
                dec!(1000),
                Decimal::ZERO,
            )),
            health: Some(ready()),
            orders: HashMap::new(),
            parents: HashMap::new(),
            now: at(),
        }
    }

    fn wallet(
        base: Decimal,
        base_locked: Decimal,
        quote: Decimal,
        quote_locked: Decimal,
    ) -> SpotWalletSnapshot {
        SpotWalletSnapshot::new(
            at() - TimeDelta::milliseconds(10),
            at(),
            [
                (
                    "BTC".into(),
                    SpotWalletBalance {
                        free: base,
                        locked: base_locked,
                    },
                ),
                (
                    "USDT".into(),
                    SpotWalletBalance {
                        free: quote,
                        locked: quote_locked,
                    },
                ),
                (
                    "OTHER".into(),
                    SpotWalletBalance {
                        free: dec!(1),
                        locked: dec!(1),
                    },
                ),
            ],
        )
        .unwrap()
    }

    fn set_local(&mut self, asset: &str, balance: Decimal, reserved: Decimal) {
        self.balances.insert(asset.into(), balance);
        let mut rows = self.capital.as_ref().unwrap().rows().clone();
        rows.insert(
            asset.into(),
            CapitalObservation::from_balances(balance, reserved).unwrap(),
        );
        self.capital = Some(CapitalSnapshot::managed_oms(rows));
    }

    fn observe(&self) -> Option<SpotCapitalComparison> {
        self.observe_event(&event(&self.instrument))
    }

    fn observe_event(&self, actual: &MarketEvent) -> Option<SpotCapitalComparison> {
        let positions = HashMap::new();
        let margin_status = HashMap::new();
        let rules = HashMap::new();
        let selected = event(&self.instrument);
        let market =
            InstrumentContext::for_event(&selected, std::slice::from_ref(&self.instrument), &rules)
                .map(|m| {
                    m.with_spot_wallet(
                        self.wallet
                            .as_ref()
                            .and_then(|s| s.observation(&self.instrument, self.now)),
                        self.now,
                    )
                });
        let ctx = StrategyContext {
            positions: &positions,
            balances: &self.balances,
            open_orders: &self.orders,
            open_parent_orders: &self.parents,
            margin_status: &margin_status,
            now: self.now,
            market,
            book: None,
            depth_book: None,
            costs: None,
            capital: self.capital.clone(),
            health: self.health,
        };
        ctx.spot_capital_comparison(actual)
    }
}

#[test]
fn equal_explicit_amounts_retain_independent_wallet_interval() {
    let f = Fixture::new();
    let result = f.observe().unwrap();
    assert_eq!(result.base_currency, "BTC");
    assert_eq!(result.quote_currency, "USDT");
    assert_eq!(
        result.wallet_requested_at,
        at() - TimeDelta::milliseconds(10)
    );
    assert_eq!(result.wallet_received_at, at());
    assert_eq!(result.decision_at, at());
    assert!(result.amounts_match());
    for row in [result.base, result.quote] {
        assert_eq!(row.difference, CapitalDifference::Equal);
        assert_eq!(row.absolute_difference, Decimal::ZERO);
    }
}

#[test]
fn detects_both_directions_without_netted_or_clamped_differences() {
    let mut f = Fixture::new();
    f.wallet = Some(Fixture::wallet(
        dec!(1.99),
        Decimal::ZERO,
        dec!(1000.01),
        Decimal::ZERO,
    ));
    let result = f.observe().unwrap();
    assert!(!result.amounts_match());
    assert_eq!(result.base.difference, CapitalDifference::LocalExcess);
    assert_eq!(result.base.absolute_difference, dec!(0.01));
    assert_eq!(result.quote.difference, CapitalDifference::VenueExcess);
    assert_eq!(result.quote.absolute_difference, dec!(0.01));
}

#[test]
fn explicit_zero_is_known_but_absent_or_stale_local_rows_are_unknown() {
    let mut f = Fixture::new();
    f.set_local("BTC", Decimal::ZERO, Decimal::ZERO);
    f.wallet = Some(Fixture::wallet(
        Decimal::ZERO,
        Decimal::ZERO,
        dec!(1000),
        Decimal::ZERO,
    ));
    assert!(f.observe().unwrap().amounts_match());
    f.balances.remove("BTC");
    assert!(f.observe().is_none());
    f.balances.insert("BTC".into(), dec!(1));
    assert!(f.observe().is_none());
    let mut rows = f.capital.as_ref().unwrap().rows().clone();
    rows.remove("BTC");
    f.capital = Some(CapitalSnapshot::managed_oms(rows));
    assert!(f.observe().is_none());
}

#[test]
fn simulated_unmanaged_and_unhealthy_snapshots_never_compare() {
    let mut f = Fixture::new();
    f.capital = Some(CapitalSnapshot::simulated(
        f.capital.as_ref().unwrap().rows().clone(),
    ));
    assert!(f.observe().is_none());
    f.capital = None;
    assert!(f.observe().is_none());
    for phase in [
        None,
        Some(HealthPhase::Initializing),
        Some(HealthPhase::Reconciling),
        Some(HealthPhase::Degraded),
        Some(HealthPhase::Halted),
    ] {
        let mut f = Fixture::new();
        f.health.as_mut().unwrap().phase = phase;
        assert!(f.observe().is_none());
    }
    let mut f = Fixture::new();
    f.health.as_mut().unwrap().blocks_submissions = true;
    assert!(f.observe().is_none());
    f.health.as_mut().unwrap().blocks_submissions = false;
    f.health.as_mut().unwrap().kill_switch_engaged = true;
    assert!(f.observe().is_none());
    f.health = None;
    assert!(f.observe().is_none());
}

#[test]
fn every_relevant_hold_and_locked_balance_refuses_quiescence() {
    for asset in ["BTC", "USDT"] {
        let mut f = Fixture::new();
        let balance = f.balances[asset];
        f.set_local(asset, balance, dec!(0.001));
        assert!(f.observe().is_none());
        f.set_local(asset, balance, balance + dec!(1));
        assert!(f.observe().is_none());
    }
    for (base, quote) in [(dec!(0.1), Decimal::ZERO), (Decimal::ZERO, dec!(0.1))] {
        let mut f = Fixture::new();
        f.wallet = Some(Fixture::wallet(
            dec!(2) - base,
            base,
            dec!(1000) - quote,
            quote,
        ));
        assert!(f.observe().is_none());
    }
}

#[test]
fn tracked_orders_or_parents_refuse_even_if_selected_amounts_match() {
    let mut f = Fixture::new();
    f.parents
        .insert(ParentOrderId(Uuid::new_v4()), ParentOrderStatus::Scheduling);
    assert!(f.observe().is_none());
    f.parents.clear();
    let id = OrderId(Uuid::new_v4());
    f.orders.insert(
        id,
        Order {
            id,
            exchange_order_id: Some("fixture".into()),
            symbol: "ETHUSDT".into(),
            venue: Venue::Binance,
            asset_class: AssetClass::Spot,
            side: Side::Buy,
            order_type: OrderType::Limit,
            quantity: dec!(1),
            price: Some(dec!(100)),
            stop_price: None,
            leverage: None,
            margin_mode: None,
            reduce_only: false,
            filled_quantity: Decimal::ZERO,
            status: OrderStatus::New,
            created_at: at(),
            updated_at: at(),
        },
    );
    assert!(f.observe().is_none());
}

#[test]
fn missing_future_stale_or_wrong_scope_wallet_is_not_zero() {
    let mut f = Fixture::new();
    f.now = at() + TimeDelta::seconds(30);
    assert!(f.observe().is_none()); // request preceded receipt by ten ms
    f.now = at() - TimeDelta::nanoseconds(1);
    assert!(f.observe().is_none());
    f.now = at();
    f.wallet = None;
    assert!(f.observe().is_none());
    f.wallet = Some(
        SpotWalletSnapshot::new(
            at(),
            at(),
            [(
                "BTC".into(),
                SpotWalletBalance {
                    free: dec!(2),
                    locked: Decimal::ZERO,
                },
            )],
        )
        .unwrap(),
    );
    assert!(f.observe().is_none());
    f.wallet = Some(Fixture::wallet(
        dec!(2),
        Decimal::ZERO,
        dec!(1000),
        Decimal::ZERO,
    ));
    let mut other = instrument();
    other.symbol = "ETHUSDT".into();
    assert!(f.observe_event(&event(&other)).is_none());
    other.symbol = f.instrument.symbol.clone();
    other.venue = Venue::Okx;
    assert!(f.observe_event(&event(&other)).is_none());
}

#[test]
fn exact_unrepresentable_difference_refuses_instead_of_rounding() {
    let mut f = Fixture::new();
    f.set_local("USDT", dec!(10), Decimal::ZERO);
    f.wallet = Some(Fixture::wallet(
        dec!(2),
        Decimal::ZERO,
        Decimal::new(1, 28),
        Decimal::ZERO,
    ));
    assert!(f.observe().is_none());
    f.set_local("USDT", dec!(2), Decimal::ZERO);
    let result = f.observe().unwrap();
    assert_eq!(
        result.quote.absolute_difference,
        dec!(1.9999999999999999999999999999)
    );
}
