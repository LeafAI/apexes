// Exercises the real matcher, not only the bounded identity ledger.
fn identified_print(
    id: &str,
    at: DateTime<Utc>,
    price: Decimal,
    quantity: Decimal,
) -> apexes_core::TradeEvent {
    let mut trade = trade_event("BTCUSDT", price, quantity);
    trade.timestamp = at;
    trade.trade_id = Some(id.into());
    trade.side = Some(Side::Sell);
    trade
}

fn limit_buy(quantity: Decimal, price: Decimal) -> OrderIntent {
    let mut intent = buy_intent("BTCUSDT", quantity);
    intent.order_type = OrderType::Limit;
    intent.price = Some(price);
    intent
}

#[test]
fn duplicate_print_cannot_spend_external_queue_credit_twice() {
    let at = Utc::now();
    let mut engine = no_fee_engine();
    let mut book = snapshot(
        "BTCUSDT",
        vec![level(dec!(100), dec!(4))],
        vec![level(dec!(101), dec!(4))],
    );
    book.timestamp = at;
    engine.on_depth_update(&book);
    let order = engine
        .submit_limit_order(&limit_buy(dec!(2), dec!(100)), at)
        .unwrap();
    let a = identified_print("a", at, dec!(100), dec!(1));
    assert!(engine.on_trade_event(&a, at).is_empty());
    assert!(engine.on_trade_event(&a, at).is_empty());
    let b = identified_print("b", at, dec!(100), dec!(1));
    assert!(engine.on_trade_event(&b, at).is_empty());
    let c = identified_print("c", at, dec!(100), dec!(1));
    let result = engine.on_trade_event(&c, at);
    assert_eq!(result[0].0, order.id);
    assert_eq!(result[0].1[0].quantity, dec!(1));
    assert!(engine.on_trade_event(&c, at).is_empty());
    assert!(engine.is_working(order.id));
    let result = engine.on_trade_event(&identified_print("d", at, dec!(100), dec!(1)), at);
    assert_eq!(result[0].1[0].quantity, dec!(1));
    assert!(!engine.is_working(order.id));
    assert_eq!(engine.trade_print_admission_report().duplicate_refused, 2);
}

#[test]
fn duplicate_print_seen_before_order_admission_cannot_fill_new_order() {
    let at = Utc::now();
    let mut engine = no_fee_engine();
    let first = identified_print("before", at, dec!(100), dec!(2));
    assert!(engine.on_trade_event(&first, at).is_empty());
    let order = engine
        .submit_limit_order(&limit_buy(dec!(2), dec!(100)), at)
        .unwrap();
    assert!(engine.on_trade_event(&first, at).is_empty());
    assert!(engine.is_working(order.id));
    let result = engine.on_trade_event(&identified_print("after", at, dec!(100), dec!(2)), at);
    assert_eq!(result[0].1[0].quantity, dec!(2));
    assert!(!engine.is_working(order.id));
}

#[test]
fn duplicate_print_does_not_replace_trade_reference_with_changed_payload() {
    let at = Utc::now();
    let mut engine = no_fee_engine();
    let first = identified_print("reference", at, dec!(100), dec!(1));
    engine.on_trade_event(&first, at);
    let later = at + chrono::TimeDelta::seconds(1);
    engine.on_trade_event(
        &identified_print("reference", later, dec!(500), dec!(10)),
        later,
    );
    assert_eq!(
        engine
            .trade_references
            .get(&(Venue::Binance, "BTCUSDT".into())),
        Some(&(at, dec!(100)))
    );
    engine.on_trade_event(&identified_print("new", later, dec!(101), dec!(1)), later);
    assert_eq!(
        engine
            .trade_references
            .get(&(Venue::Binance, "BTCUSDT".into())),
        Some(&(later, dec!(101)))
    );
}

#[test]
fn duplicate_print_cannot_trigger_a_stop_admitted_after_first_observation() {
    let at = Utc::now();
    let mut engine = no_fee_engine();
    let mut book = snapshot(
        "BTCUSDT",
        vec![level(dec!(100), dec!(4))],
        vec![level(dec!(110), dec!(4))],
    );
    book.timestamp = at;
    engine.on_depth_update(&book);
    let print = identified_print("trigger", at, dec!(110), dec!(1));
    engine.on_trade_event(&print, at);
    let mut intent = buy_intent("BTCUSDT", dec!(1));
    intent.order_type = OrderType::Stop;
    intent.stop_price = Some(dec!(105));
    let order = engine.submit_stop_order(&intent, at).unwrap();
    assert!(engine.on_trade_event(&print, at).is_empty());
    assert!(engine.is_working(order.id));
    let result = engine.on_trade_event(
        &identified_print("fresh-trigger", at, dec!(110), dec!(1)),
        at,
    );
    assert_eq!(result[0].0, order.id);
    assert_eq!(result[0].1[0].quantity, dec!(1));
    assert!(!engine.is_working(order.id));
}

#[test]
fn identified_print_with_evicted_original_timestamp_cannot_fill_a_later_order() {
    let at = Utc::now();
    let mut engine = no_fee_engine();
    let first = identified_print("old", at, dec!(100), dec!(1));
    engine.on_trade_event(&first, at);
    let later = at + chrono::TimeDelta::seconds(61);
    engine.advance_time(later);
    // Keep the order's creation time equal to the print to isolate
    // the replay admission check from the existing creation-time gate.
    let order = engine
        .submit_limit_order(&limit_buy(dec!(1), dec!(100)), at)
        .unwrap();
    assert!(engine.on_trade_event(&first, later).is_empty());
    assert!(engine.is_working(order.id));
    assert_eq!(
        engine.trade_print_admission_report().outside_window_refused,
        1
    );
}

#[test]
fn same_id_in_distinct_venue_and_symbol_can_spend_its_own_budget() {
    let at = Utc::now();
    let mut engine = no_fee_engine();
    let a = engine
        .submit_limit_order(&limit_buy(dec!(1), dec!(100)), at)
        .unwrap();
    let mut other = limit_buy(dec!(1), dec!(100));
    other.venue = Venue::Okx;
    let b = engine.submit_limit_order(&other, at).unwrap();
    other.venue = Venue::Binance;
    other.symbol = "ETHUSDT".into();
    let c = engine.submit_limit_order(&other, at).unwrap();
    let mut print = identified_print("shared", at, dec!(100), dec!(1));
    assert_eq!(engine.on_trade_event(&print, at)[0].0, a.id);
    print.venue = Venue::Okx;
    assert_eq!(engine.on_trade_event(&print, at)[0].0, b.id);
    print.venue = Venue::Binance;
    print.symbol = "ETHUSDT".into();
    assert_eq!(engine.on_trade_event(&print, at)[0].0, c.id);
    assert_eq!(engine.trade_print_admission_report().identified_admitted, 3);
}

#[test]
fn anonymous_equal_prints_remain_distinct_and_reported_as_unidentified() {
    let at = Utc::now();
    let mut engine = no_fee_engine();
    let order = engine
        .submit_limit_order(&limit_buy(dec!(2), dec!(100)), at)
        .unwrap();
    let mut print = identified_print("unused", at, dec!(100), dec!(1));
    print.trade_id = None;
    for _ in 0..2 {
        assert_eq!(engine.on_trade_event(&print, at)[0].1[0].quantity, dec!(1));
    }
    assert!(!engine.is_working(order.id));
    assert_eq!(engine.trade_print_admission_report().anonymous_admitted, 2);
}
