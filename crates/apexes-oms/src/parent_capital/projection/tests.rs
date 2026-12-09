use super::*;
use apexes_core::{AssetClass, MarketType, OrderType, Venue};
use chrono::Utc;
use rust_decimal_macros::dec;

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
        instrument("ETHUSDC", "ETH", "USDC"),
    ]
}

fn parent() -> Allocation {
    Allocation {
        id: Uuid::new_v4(),
        symbol: "BTCUSDT".into(),
        side: "Buy".into(),
        total_quantity: dec!(10),
        allocated_quantity: dec!(0),
        budget: dec!(1001),
        allocated_amount: dec!(0),
        spend_asset: "USDT".into(),
        receipt_asset: "BTC".into(),
        discount_asset: Some("BNB".into()),
        discount_budget: dec!(0.1),
        allocated_discount_amount: dec!(0),
        release_requested: false,
    }
}

fn child(p: &Allocation) -> Child {
    Child {
        id: Uuid::new_v4(),
        parent_allocation_id: p.id,
        symbol: p.symbol.clone(),
        side: p.side.clone(),
        status: "New".into(),
        quantity: dec!(2),
        filled_quantity: dec!(0),
        reserved_spend_asset: Some(p.spend_asset.clone()),
        reserved_receipt_asset: Some(p.receipt_asset.clone()),
        reserved_amount: Some(dec!(200.2)),
        reserved_discount_asset: p.discount_asset.clone(),
        reserved_discount_amount: Some(dec!(0.02)),
        parent_budget_settled: false,
        parent_consumed_quantity: None,
        parent_consumed_amount: None,
        parent_consumed_discount_amount: None,
    }
}

fn terminal(p: &Allocation) -> Child {
    let mut c = child(p);
    c.status = "Cancelled".into();
    c.filled_quantity = dec!(1);
    c.parent_budget_settled = true;
    c.parent_consumed_quantity = Some(dec!(2));
    c.parent_consumed_amount = Some(dec!(100.1));
    c.parent_consumed_discount_amount = Some(dec!(0.01));
    c
}

fn fixture() -> (Allocation, Vec<Child>) {
    let mut p = parent();
    let children = vec![child(&p), terminal(&p)];
    p.allocated_quantity = dec!(4);
    p.allocated_amount = dec!(300.3);
    p.allocated_discount_amount = dec!(0.03);
    (p, children)
}

fn working(c: &Child) -> (Order, SpotReservation) {
    let at = Utc::now();
    let order = Order {
        reduce_only: false,
        id: OrderId(c.id),
        exchange_order_id: Some("fixture".into()),
        symbol: c.symbol.clone(),
        venue: Venue::Binance,
        asset_class: AssetClass::Spot,
        side: if c.side == "Buy" {
            Side::Buy
        } else {
            Side::Sell
        },
        order_type: OrderType::Limit,
        quantity: c.quantity,
        price: Some(dec!(100)),
        stop_price: None,
        leverage: None,
        margin_mode: None,
        filled_quantity: c.filled_quantity,
        status: if c.status == "New" {
            OrderStatus::New
        } else {
            OrderStatus::PartiallyFilled
        },
        created_at: at,
        updated_at: at,
    };
    let reservation = SpotReservation {
        spend_asset: c.reserved_spend_asset.clone().unwrap(),
        receipt_asset: c.reserved_receipt_asset.clone().unwrap(),
        amount: c.reserved_amount.unwrap(),
        owned_quantity: Decimal::ZERO,
        reference_price: dec!(100),
        market_buy_cap: None,
        commission: Some(crate::SpotCommission {
            rate: dec!(0.001),
            discounted_rate: dec!(0.00075),
            observed_at: at,
            discount_asset: c.reserved_discount_asset.clone(),
        }),
        discount_fee_amount: c.reserved_discount_amount,
        discount_fee_price: Some(dec!(600)),
        discount_fee_at: Some(at),
    };
    (order, reservation)
}

#[test]
fn full_parent_budget_is_reserved_before_children_exist() {
    let p = parent();
    let result = project(&[p], vec![], &scope()).unwrap();
    assert_eq!(result.additional["USDT"], [dec!(1001)]);
    assert_eq!(result.additional["BNB"], [dec!(0.1)]);
    assert!(result.working.is_empty());
}

#[test]
fn settled_spend_and_working_child_are_not_double_counted() {
    let (p, children) = fixture();
    let (order, reservation) = working(&children[0]);
    let id = order.id;
    let result = project(&[p], children, &scope()).unwrap();
    let orders = HashMap::from([(id, order)]);
    let reservations = HashMap::from([(id, reservation)]);
    let additional = result.additional_holds(&orders, &reservations).unwrap();
    assert_eq!(additional["USDT"], [dec!(700.7)]);
    assert_eq!(additional["BNB"], [dec!(0.07)]);
    assert_eq!(
        exact_sum(
            additional["USDT"]
                .iter()
                .copied()
                .chain([reservations[&id].amount])
        ),
        Some(dec!(900.9))
    );
    assert_eq!(
        exact_sum(
            additional["BNB"]
                .iter()
                .copied()
                .chain([reservations[&id].discount_fee_amount.unwrap()])
        ),
        Some(dec!(0.09))
    );
}

#[test]
fn release_keeps_working_child_but_no_unallocated_budget() {
    let (mut p, children) = fixture();
    p.release_requested = true;
    let (order, reservation) = working(&children[0]);
    let id = order.id;
    let result = project(&[p], children, &scope()).unwrap();
    assert!(
        result
            .additional_holds(
                &HashMap::from([(id, order)]),
                &HashMap::from([(id, reservation)])
            )
            .unwrap()
            .is_empty()
    );
    assert_eq!(result.working.len(), 1);
    let mut p = parent();
    p.release_requested = true;
    assert!(project(&[p], vec![], &scope()).is_none());
}

#[test]
fn inconsistent_parent_allocated_totals_and_scope_refuse() {
    for case in [
        "quantity",
        "spend",
        "discount",
        "symbol",
        "side",
        "receipt",
        "budget",
        "negative",
        "discount_asset",
        "duplicate",
    ] {
        let (mut p, children) = fixture();
        match case {
            "quantity" => p.allocated_quantity -= dec!(1),
            "spend" => p.allocated_amount += dec!(0.1),
            "discount" => p.allocated_discount_amount -= dec!(0.01),
            "symbol" => p.symbol = "OTHER".into(),
            "side" => p.side = "Sell".into(),
            "receipt" => p.receipt_asset = "ETH".into(),
            "budget" => p.budget = dec!(300),
            "negative" => p.discount_budget = dec!(-1),
            "discount_asset" => p.discount_asset = Some("BTC".into()),
            "duplicate" => {
                assert!(project(&[parent(), parent()], vec![], &scope()).is_none());
                continue;
            }
            _ => unreachable!(),
        }
        assert!(project(&[p], children, &scope()).is_none(), "{case}");
    }
}

#[test]
fn corrupt_or_unsettled_children_cannot_be_hidden_by_parent_release() {
    for case in [
        "unknown",
        "wrong_parent",
        "wrong_symbol",
        "wrong_spend",
        "overfill",
        "missing_reservation",
        "unsettled",
        "bad_consumed",
        "missing_consumed",
        "bad_discount",
        "duplicate",
    ] {
        let (mut p, mut children) = fixture();
        p.release_requested = true;
        let c = &mut children[1];
        match case {
            "unknown" => c.status = "Unknown".into(),
            "wrong_parent" => c.parent_allocation_id = Uuid::new_v4(),
            "wrong_symbol" => c.symbol = "ETHUSDC".into(),
            "wrong_spend" => c.reserved_spend_asset = Some("BTC".into()),
            "overfill" => c.filled_quantity = dec!(3),
            "missing_reservation" => c.reserved_amount = None,
            "unsettled" => c.parent_budget_settled = false,
            "bad_consumed" => c.parent_consumed_amount = Some(dec!(201)),
            "missing_consumed" => c.parent_consumed_quantity = None,
            "bad_discount" => c.parent_consumed_discount_amount = Some(dec!(0.03)),
            "duplicate" => children.push(children[0].clone()),
            _ => unreachable!(),
        }
        assert!(project(&[p], children, &scope()).is_none(), "{case}");
    }
}

#[test]
fn working_child_snapshot_must_match_the_in_process_order_and_hold() {
    let (p, children) = fixture();
    let (order, reservation) = working(&children[0]);
    let id = order.id;
    let result = project(&[p], children, &scope()).unwrap();
    let mut orders = HashMap::from([(id, order)]);
    let mut holds = HashMap::from([(id, reservation)]);
    assert!(result.additional_holds(&HashMap::new(), &holds).is_none());
    assert!(result.additional_holds(&orders, &HashMap::new()).is_none());
    orders.get_mut(&id).unwrap().filled_quantity = dec!(0.1);
    assert!(result.additional_holds(&orders, &holds).is_none());
    orders.get_mut(&id).unwrap().filled_quantity = Decimal::ZERO;
    holds.get_mut(&id).unwrap().amount += dec!(0.1);
    assert!(result.additional_holds(&orders, &holds).is_none());
    holds.get_mut(&id).unwrap().amount -= dec!(0.1);
    assert!(result.additional_holds(&orders, &holds).is_some());
}

#[test]
fn direct_reservations_cannot_overlap_any_exclusive_parent_asset() {
    let (p, children) = fixture();
    let (order, reservation) = working(&children[0]);
    let id = order.id;
    let result = project(&[p], children, &scope()).unwrap();
    let orders = HashMap::from([(id, order)]);
    for asset in ["USDT", "BTC", "BNB", "USDC"] {
        let mut direct = reservation.clone();
        direct.spend_asset = asset.into();
        direct.receipt_asset = "ETH".into();
        direct.commission.as_mut().unwrap().discount_asset = None;
        direct.discount_fee_amount = None;
        let holds = HashMap::from([(id, reservation.clone()), (OrderId(Uuid::new_v4()), direct)]);
        assert_eq!(
            result.additional_holds(&orders, &holds).is_some(),
            asset == "USDC"
        );
    }
}

#[test]
fn disjoint_parents_and_no_discount_asset_are_supported() {
    let p = parent();
    let mut second = parent();
    second.symbol = "ETHUSDC".into();
    second.spend_asset = "ETH".into();
    second.receipt_asset = "USDC".into();
    second.side = "Sell".into();
    second.discount_asset = None;
    second.discount_budget = Decimal::ZERO;
    let result = project(&[p, second], vec![], &scope()).unwrap();
    assert_eq!(result.additional["ETH"], [dec!(1001)]);
    assert_eq!(result.additional["USDT"], [dec!(1001)]);
    assert_eq!(result.additional["BNB"], [dec!(0.1)]);
}

#[test]
fn exact_arithmetic_refuses_unrepresentable_aggregate_and_remainder() {
    assert!(exact_sum([Decimal::MAX, Decimal::ONE]).is_none());
    assert!(remainder(dec!(10), Decimal::new(1, 28)).is_none());
    let (mut p, mut children) = fixture();
    p.allocated_amount = Decimal::MAX;
    p.budget = Decimal::MAX;
    children[0].reserved_amount = Some(Decimal::MAX);
    assert!(project(&[p], children, &scope()).is_none());
}

#[test]
fn callback_parent_ids_and_phases_must_match_unreleased_durable_allocations() {
    use apexes_strategy::{ParentOrderId, ParentOrderStatus};
    let (p, children) = fixture();
    let id = ParentOrderId(p.id);
    let map = HashMap::from([(id, ParentOrderStatus::Scheduling)]);
    let result = project(&[p], children, &scope()).unwrap();
    assert!(result.matches_parents(&map));
    assert!(!result.matches_parents(&HashMap::new()));
    for status in [
        ParentOrderStatus::Completed,
        ParentOrderStatus::Cancelled,
        ParentOrderStatus::Failed {
            reason: "fixture".into(),
        },
    ] {
        assert!(!result.matches_parents(&HashMap::from([(id, status)])));
    }
    assert!(!result.matches_parents(&HashMap::from([(
        ParentOrderId(Uuid::new_v4()),
        ParentOrderStatus::Scheduling
    )])));
    let (mut released, children) = fixture();
    released.release_requested = true;
    let id = ParentOrderId(released.id);
    let result = project(&[released], children, &scope()).unwrap();
    assert!(result.matches_parents(&HashMap::new()));
    assert!(!result.matches_parents(&HashMap::from([(id, ParentOrderStatus::Scheduling)])));
}
