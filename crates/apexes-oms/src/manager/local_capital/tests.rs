use super::*;
use apexes_core::{MarketType, OrderType};
use chrono::Utc;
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
        dec!(0.01),
        dec!(0.001),
        Decimal::ONE,
    )
    .unwrap()
}

fn scope() -> Vec<Instrument> {
    vec![
        instrument("BTCUSDT", "BTC", "USDT"),
        instrument("ETHUSDT", "ETH", "USDT"),
    ]
}

fn balances() -> HashMap<String, Decimal> {
    [
        ("BTC", dec!(2)),
        ("ETH", dec!(10)),
        ("USDT", dec!(1000)),
        ("BNB", dec!(1)),
        ("OTHER", dec!(100)),
    ]
    .into_iter()
    .map(|(asset, amount)| (asset.into(), amount))
    .collect()
}

fn order(symbol: &str, side: Side) -> Order {
    let at = Utc::now();
    Order {
        reduce_only: false,
        id: OrderId(Uuid::new_v4()),
        exchange_order_id: Some("fixture".into()),
        symbol: symbol.into(),
        venue: Venue::Binance,
        asset_class: AssetClass::Spot,
        side,
        order_type: OrderType::Limit,
        quantity: dec!(1),
        price: Some(dec!(100)),
        stop_price: None,
        leverage: None,
        margin_mode: None,
        filled_quantity: Decimal::ZERO,
        status: OrderStatus::New,
        created_at: at,
        updated_at: at,
    }
}

fn reservation(spend: &str, receipt: &str, amount: Decimal) -> SpotReservation {
    SpotReservation {
        spend_asset: spend.into(),
        receipt_asset: receipt.into(),
        amount,
        owned_quantity: Decimal::ZERO,
        reference_price: dec!(100),
        market_buy_cap: None,
        commission: Some(crate::SpotCommission {
            rate: dec!(0.001),
            discounted_rate: dec!(0.00075),
            observed_at: Utc::now(),
            discount_asset: None,
        }),
        discount_fee_amount: None,
        discount_fee_price: None,
        discount_fee_at: None,
    }
}

type Fixture = (HashMap<OrderId, Order>, HashMap<OrderId, SpotReservation>);

fn working() -> Fixture {
    let first = order("BTCUSDT", Side::Buy);
    let second = order("ETHUSDT", Side::Buy);
    let third = order("BTCUSDT", Side::Sell);
    let reservations = HashMap::from([
        (first.id, reservation("USDT", "BTC", dec!(100.1))),
        (second.id, reservation("USDT", "ETH", dec!(200.2))),
        (third.id, reservation("BTC", "USDT", dec!(1))),
    ]);
    (
        HashMap::from([(first.id, first), (second.id, second), (third.id, third)]),
        reservations,
    )
}

#[test]
fn shared_quote_reservations_are_exact_and_separate_from_base_holds() {
    let (orders, reservations) = working();
    let rows = project(&scope(), &balances(), &orders, &reservations).unwrap();
    assert_eq!(rows["USDT"].ledger_balance, dec!(1000));
    assert_eq!(rows["USDT"].reserved, dec!(300.3));
    assert_eq!(rows["USDT"].unreserved, dec!(699.7));
    assert_eq!(rows["BTC"].reserved, dec!(1));
    assert_eq!(rows["BTC"].unreserved, dec!(1));
    assert_eq!(rows["ETH"].reserved, Decimal::ZERO);
    assert!(!rows.contains_key("BNB"));
    assert!(!rows.contains_key("OTHER"));
}

#[test]
fn partial_fill_keeps_full_original_hold_and_shortfall_visible() {
    let (mut orders, reservations) = working();
    let first = orders
        .values_mut()
        .find(|o| o.symbol == "BTCUSDT" && o.side == Side::Buy)
        .unwrap();
    first.status = OrderStatus::PartiallyFilled;
    first.filled_quantity = dec!(0.9);
    let mut wallet = balances();
    wallet.insert("USDT".into(), dec!(200));
    let rows = project(&scope(), &wallet, &orders, &reservations).unwrap();
    assert_eq!(rows["USDT"].reserved, dec!(300.3));
    assert_eq!(rows["USDT"].unreserved, Decimal::ZERO);
    assert_eq!(rows["USDT"].reservation_shortfall(), Some(dec!(100.3)));
}

#[test]
fn third_asset_fee_holds_are_counted_once_across_shared_wallet() {
    let (orders, mut reservations) = working();
    for r in reservations.values_mut() {
        r.commission.as_mut().unwrap().discount_asset = Some("BNB".into());
        r.discount_fee_amount = Some(dec!(0.01));
        r.discount_fee_price = Some(dec!(600));
        r.discount_fee_at = Some(Utc::now());
    }
    let rows = project(&scope(), &balances(), &orders, &reservations).unwrap();
    assert_eq!(rows["BNB"].reserved, dec!(0.03));
    assert_eq!(rows["BNB"].unreserved, dec!(0.97));
    assert_eq!(rows["USDT"].reserved, dec!(300.3));
    let mut absent = balances();
    absent.remove("BNB");
    let rows = project(&scope(), &absent, &orders, &reservations).unwrap();
    assert!(!rows.contains_key("BNB"));
    reservations
        .values_mut()
        .next()
        .unwrap()
        .discount_fee_amount = None;
    assert!(project(&scope(), &balances(), &orders, &reservations).is_none());
}

#[test]
fn missing_reservations_or_unmatched_order_ids_never_become_zero_holds() {
    let (orders, mut reservations) = working();
    let id = *reservations.keys().next().unwrap();
    let removed = reservations.remove(&id).unwrap();
    assert!(project(&scope(), &balances(), &orders, &reservations).is_none());
    reservations.insert(OrderId(Uuid::new_v4()), removed);
    assert!(project(&scope(), &balances(), &orders, &reservations).is_none());
    let (mut orders, reservations) = working();
    orders.values_mut().next().unwrap().id = OrderId(Uuid::new_v4());
    assert!(project(&scope(), &balances(), &orders, &reservations).is_none());
}

#[test]
fn invalid_reservation_identity_and_evidence_fail_closed() {
    for mode in [
        "spend",
        "receipt",
        "negative",
        "zero",
        "price",
        "owned",
        "commission",
        "discount",
    ] {
        let (orders, mut reservations) = working();
        let r = reservations.values_mut().next().unwrap();
        match mode {
            "spend" => r.spend_asset = "OTHER".into(),
            "receipt" => r.receipt_asset = "OTHER".into(),
            "negative" => r.amount = dec!(-1),
            "zero" => r.amount = Decimal::ZERO,
            "price" => r.reference_price = Decimal::ZERO,
            "owned" => r.owned_quantity = dec!(-1),
            "commission" => r.commission = None,
            "discount" => r.discount_fee_amount = Some(dec!(0.1)),
            _ => unreachable!(),
        }
        assert!(
            project(&scope(), &balances(), &orders, &reservations).is_none(),
            "{mode}"
        );
    }
}

#[test]
fn unsupported_or_terminal_orders_and_ambiguous_scope_are_not_qualified() {
    for mode in [
        "terminal", "asset", "leverage", "reduce", "symbol", "overfill", "quantity",
    ] {
        let (mut orders, reservations) = working();
        let o = orders.values_mut().next().unwrap();
        match mode {
            "terminal" => o.status = OrderStatus::Filled,
            "asset" => o.asset_class = AssetClass::Perpetual,
            "leverage" => o.leverage = Some(dec!(2)),
            "reduce" => o.reduce_only = true,
            "symbol" => o.symbol = "BNBUSDT".into(),
            "overfill" => o.filled_quantity = o.quantity,
            "quantity" => o.quantity = Decimal::ZERO,
            _ => unreachable!(),
        }
        assert!(
            project(&scope(), &balances(), &orders, &reservations).is_none(),
            "{mode}"
        );
    }
    let (orders, reservations) = working();
    let mut duplicate = scope();
    duplicate.push(duplicate[0].clone());
    assert!(project(&duplicate, &balances(), &orders, &reservations).is_none());
    assert!(project(&[], &balances(), &orders, &reservations).is_none());
    let mut mixed = scope();
    mixed[0].asset_class = AssetClass::Perpetual;
    assert!(project(&mixed, &balances(), &orders, &reservations).is_none());
}

#[test]
fn absent_and_explicit_zero_ledger_rows_remain_distinct() {
    let mut wallet = balances();
    wallet.remove("BTC");
    wallet.insert("ETH".into(), Decimal::ZERO);
    let rows = project(&scope(), &wallet, &HashMap::new(), &HashMap::new()).unwrap();
    assert!(!rows.contains_key("BTC"));
    assert_eq!(rows["ETH"].ledger_balance, Decimal::ZERO);
    assert_eq!(rows["ETH"].reserved, Decimal::ZERO);
    assert_eq!(rows["ETH"].unreserved, Decimal::ZERO);
    assert!(project(&scope(), &HashMap::new(), &HashMap::new(), &HashMap::new()).is_none());
    wallet.insert("USDT".into(), dec!(-1));
    assert!(project(&scope(), &wallet, &HashMap::new(), &HashMap::new()).is_none());
}

#[test]
fn nonrepresentable_sum_or_subtraction_is_unknown_not_rounded() {
    let (orders, mut reservations) = working();
    let quote: Vec<_> = reservations
        .iter_mut()
        .filter(|(_, r)| r.spend_asset == "USDT")
        .collect();
    for (_, r) in quote {
        r.amount = Decimal::MAX;
    }
    assert!(project(&scope(), &balances(), &orders, &reservations).is_none());
    let first = order("BTCUSDT", Side::Buy);
    let orders = HashMap::from([(first.id, first.clone())]);
    let reservations = HashMap::from([(first.id, reservation("USDT", "BTC", Decimal::new(1, 28)))]);
    let mut wallet = balances();
    wallet.insert("USDT".into(), dec!(10));
    assert!(project(&scope(), &wallet, &orders, &reservations).is_none());
}
