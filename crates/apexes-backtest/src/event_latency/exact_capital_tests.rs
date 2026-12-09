use super::*;
use apexes_core::{AssetClass, Instrument, MarketType, OrderStatus, OrderType, Side};
use apexes_strategy::CapitalObservation;
use rust_decimal_macros::dec;
use uuid::Uuid;

fn instrument(symbol: &str, base: &str, quote: &str) -> Instrument {
    Instrument::new(
        symbol,
        MarketType::Crypto,
        Venue::Binance,
        AssetClass::Spot,
        Some(base.into()),
        Some(quote.into()),
        Decimal::ONE,
        Decimal::ONE,
        Decimal::ONE,
    )
    .unwrap()
}
fn scope() -> Vec<Instrument> {
    vec![
        instrument("BTCUSDT", "BTC", "USDT"),
        instrument("ETHUSDT", "ETH", "USDT"),
        instrument("ETHBTC", "ETH", "BTC"),
    ]
}
fn queue() -> ArrivalQueue {
    ArrivalQueue::new(EventLatencyPolicy { delay_ms: 500 })
}
fn hold(asset: &str, amount: Decimal) -> CapitalHold {
    CapitalHold::plain(asset.into(), amount)
}
fn intent(symbol: &str) -> OrderIntent {
    OrderIntent {
        reduce_only: false,
        symbol: symbol.into(),
        venue: Venue::Binance,
        asset_class: AssetClass::Spot,
        side: Side::Buy,
        order_type: OrderType::Limit,
        quantity: Decimal::ONE,
        price: Some(Decimal::ONE),
        stop_price: None,
        leverage: None,
        margin_mode: None,
        execution_algo: None,
        routing: apexes_strategy::OrderRouting::Fixed,
    }
}
fn resting(symbol: &str) -> Order {
    let at = Utc::now();
    Order {
        reduce_only: false,
        id: OrderId(Uuid::new_v4()),
        exchange_order_id: None,
        symbol: symbol.into(),
        venue: Venue::Binance,
        asset_class: AssetClass::Spot,
        side: Side::Buy,
        order_type: OrderType::Limit,
        quantity: Decimal::ONE,
        price: Some(Decimal::ONE),
        stop_price: None,
        leverage: None,
        margin_mode: None,
        filled_quantity: Decimal::ZERO,
        status: OrderStatus::New,
        created_at: at,
        updated_at: at,
    }
}
fn snapshot(
    q: &ArrivalQueue,
    balances: &HashMap<String, Decimal>,
) -> HashMap<String, CapitalObservation> {
    q.capital_snapshot(&scope(), &HashMap::new(), balances)
        .unwrap()
}
fn add(q: &mut ArrivalQueue, amounts: [Decimal; 3]) -> (OrderIntent, ParentOrderId, Order) {
    let transit = intent("BTCUSDT");
    q.schedule(Utc::now(), transit.clone(), Some(hold("USDT", amounts[0])))
        .unwrap();
    let parent = ParentOrderId(Uuid::new_v4());
    q.reserve_parent(parent, &intent("ETHUSDT"), hold("USDT", amounts[1]));
    let order = resting("ETHUSDT");
    // Use exact retained remainder directly: this test targets observation
    // of recorded holds, not the separate admission/remainder arithmetic.
    q.resting.insert(
        order.id,
        RestingCapital {
            symbol: order.symbol.clone(),
            hold: hold("USDT", amounts[2]),
            remaining: Decimal::ONE,
        },
    );
    (transit, parent, order)
}

#[test]
fn precision_losing_asset_is_omitted_without_poisoning_other_assets() {
    let mut q = queue();
    add(&mut q, [dec!(10), Decimal::new(1, 28), Decimal::ZERO]);
    let balances = HashMap::from([
        ("USDT".into(), dec!(100)),
        ("BTC".into(), Decimal::ZERO),
        ("ETH".into(), dec!(2)),
        ("UNKNOWN".into(), dec!(5)),
    ]);
    let before = q.report.clone();
    for _ in 0..8 {
        let view = snapshot(&q, &balances);
        assert!(!view.contains_key("USDT"));
        assert!(!view.contains_key("UNKNOWN"));
        assert_eq!(view["BTC"].reserved, Decimal::ZERO);
        assert_eq!(view["BTC"].unreserved, Decimal::ZERO);
        assert_eq!(view["ETH"].unreserved, dec!(2));
    }
    assert_eq!(q.report.scheduled, before.scheduled);
    assert_eq!(q.holds.len(), 1);
    assert_eq!(q.parents.len(), 1);
    assert_eq!(q.resting.len(), 1);
}

#[test]
fn exact_sum_normalizes_across_all_hold_kinds_regardless_of_partition() {
    let large = dec!(7922816251426433759354395033.5);
    let a = dec!(0.1);
    let b = dec!(0.4);
    let total = dec!(7922816251426433759354395034);
    let balances = HashMap::from([("USDT".into(), total)]);
    for amounts in [
        [large, a, b],
        [large, b, a],
        [a, large, b],
        [a, b, large],
        [b, large, a],
        [b, a, large],
    ] {
        let mut q = queue();
        add(&mut q, amounts);
        let view = snapshot(&q, &balances);
        assert_eq!(view["USDT"].reserved, total);
        assert_eq!(view["USDT"].unreserved, Decimal::ZERO);
        assert_eq!(view["USDT"].reservation_shortfall(), Some(Decimal::ZERO));
    }
}

#[test]
fn invalid_negative_or_leveraged_hold_never_looks_like_plain_spot_capital() {
    let balances = HashMap::from([("USDT".into(), dec!(100)), ("BTC".into(), dec!(1))]);
    for amounts in [
        [dec!(-1), dec!(10), dec!(2)],
        [dec!(10), dec!(-1), dec!(2)],
        [dec!(10), dec!(2), dec!(-1)],
    ] {
        let mut q = queue();
        add(&mut q, amounts);
        assert!(!snapshot(&q, &balances).contains_key("USDT"));
        assert_eq!(snapshot(&q, &balances)["BTC"].unreserved, dec!(1));
    }
    let mut q = queue();
    let (_, parent, _) = add(&mut q, [dec!(10), dec!(20), dec!(5)]);
    q.parents.get_mut(&parent).unwrap().hold.margin = Some(MarginAllocation {
        closing: Decimal::ZERO,
        unit_margin: dec!(20),
        unit_fee: Decimal::ZERO,
    });
    assert!(!snapshot(&q, &balances).contains_key("USDT"));
    assert_eq!(snapshot(&q, &balances)["BTC"].unreserved, dec!(1));
}

#[test]
fn transit_parent_and_resting_release_are_reflected_without_modifying_holds() {
    let mut q = queue();
    let (transit, parent, order) = add(&mut q, [dec!(0.125), dec!(0.25), dec!(0.5)]);
    let balances = HashMap::from([("USDT".into(), dec!(0.8))]);
    let row = snapshot(&q, &balances)["USDT"];
    assert_eq!(row.reserved, dec!(0.875));
    assert_eq!(row.reservation_shortfall(), Some(dec!(0.075)));
    q.reconcile_parents(&HashMap::new());
    assert_eq!(snapshot(&q, &balances)["USDT"], row);
    q.release(&transit);
    assert_eq!(snapshot(&q, &balances)["USDT"].reserved, dec!(0.75));
    q.reconcile_parents(&HashMap::from([(parent, ParentOrderStatus::Cancelled)]));
    assert_eq!(snapshot(&q, &balances)["USDT"].reserved, dec!(0.5));
    q.reconcile_resting(&HashMap::from([(order.id, order)]));
    assert_eq!(snapshot(&q, &balances)["USDT"].reserved, dec!(0.5));
    // The caller supplies only its currently open inventory.
    q.reconcile_resting(&HashMap::new());
    assert_eq!(snapshot(&q, &balances)["USDT"].reserved, Decimal::ZERO);
    assert_eq!(snapshot(&q, &balances)["USDT"].unreserved, dec!(0.8));
}

#[test]
fn distinct_assets_and_missing_ledger_rows_are_not_combined() {
    let mut q = queue();
    add(&mut q, [dec!(10), dec!(20), dec!(5)]);
    q.holds
        .insert((Venue::Binance, "ETHBTC".into()), hold("BTC", dec!(0.125)));
    let balances = HashMap::from([("USDT".into(), dec!(100)), ("BTC".into(), dec!(1))]);
    let view = snapshot(&q, &balances);
    assert_eq!(view["USDT"].reserved, dec!(35));
    assert_eq!(view["BTC"].reserved, dec!(0.125));
    assert_eq!(view["BTC"].unreserved, dec!(0.875));
    assert!(!view.contains_key("ETH"));
    assert!(!snapshot(&q, &HashMap::new()).contains_key("USDT"));
}

#[test]
fn admission_legacy_sum_contract_is_not_replaced_by_observation() {
    let mut q = queue();
    let (_, parent, _) = add(&mut q, [dec!(10), dec!(20), dec!(5)]);
    let balances = HashMap::from([("USDT".into(), dec!(100))]);
    assert_eq!(q.reserved("USDT", None), Some(dec!(35)));
    assert_eq!(q.reserved("USDT", Some(parent)), Some(dec!(15)));
    assert!(q.check_capital(&hold("USDT", dec!(65)), &balances));
    assert!(!q.check_capital(&hold("USDT", dec!(65.001)), &balances));
    let row = snapshot(&q, &balances)["USDT"];
    assert_eq!(row.unreserved, dec!(65));
    assert_eq!(q.reserved("USDT", Some(parent)), Some(dec!(15)));
}

#[test]
fn all_spot_scope_still_refuses_mixed_duplicate_or_invalid_instruments() {
    let q = queue();
    let balances = HashMap::from([("USDT".into(), dec!(100))]);
    let mut variants = Vec::new();
    let mut s = scope();
    s[0].asset_class = AssetClass::Perpetual;
    variants.push(s);
    let mut s = scope();
    s[0].multiplier = dec!(2);
    variants.push(s);
    let mut s = scope();
    s[0].quote_currency = None;
    variants.push(s);
    let mut s = scope();
    s.push(s[0].clone());
    variants.push(s);
    variants.push(vec![]);
    for variant in variants {
        assert!(
            q.capital_snapshot(&variant, &HashMap::new(), &balances)
                .is_none()
        );
    }
}
