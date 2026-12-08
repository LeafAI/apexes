use super::*;
use apexes_core::Tick;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;

fn at(ms: i64) -> DateTime<Utc> {
    DateTime::from_timestamp(1_800_000_000, 0).unwrap() + TimeDelta::milliseconds(ms)
}
fn tick(symbol: &str, time: i64) -> MarketEvent {
    MarketEvent::Tick(Tick {
        symbol: symbol.into(),
        venue: Venue::Binance,
        timestamp: at(time),
        bid_price: dec!(99),
        bid_size: dec!(2),
        ask_price: dec!(101),
        ask_size: dec!(3),
    })
}
fn observe(
    fence: &mut LiveTickerFence,
    event: &MarketEvent,
    decision: i64,
    wall: i64,
    mono: Instant,
) -> Option<BookObservation> {
    fence.observe(event, at(decision), at(wall), mono)
}
fn changed(event: &MarketEvent, bid: Decimal, ask: Decimal) -> MarketEvent {
    let MarketEvent::Tick(mut value) = event.clone() else {
        panic!("tick fixture")
    };
    value.bid_price = bid;
    value.ask_price = ask;
    MarketEvent::Tick(value)
}

#[test]
fn exact_wall_and_decision_boundaries_preserve_current_quote_only() {
    let mut fence = LiveTickerFence::default();
    let mono = Instant::now();
    let event = tick("BTCUSDT", 0);
    let view = observe(&mut fence, &event, 1000, 1000, mono).unwrap();
    assert_eq!(view.decision_at, at(1000));
    assert_eq!(view.observed_at, at(0));
    assert_eq!(view.best_bid.unwrap().price, dec!(99));
    assert_eq!(view.sequence, None);
    assert!(
        fence
            .observe(
                &event,
                at(1000),
                at(1000) + TimeDelta::nanoseconds(1),
                mono + Duration::from_nanos(1)
            )
            .is_none()
    );
}

#[test]
fn same_timestamp_updates_do_not_extend_monotonic_expiry() {
    let mut fence = LiveTickerFence::default();
    let mono = Instant::now();
    let event = tick("BTCUSDT", 0);
    assert!(observe(&mut fence, &event, 100, 100, mono).is_some());
    let newer_quote = changed(&event, dec!(98), dec!(102));
    let view = observe(
        &mut fence,
        &newer_quote,
        200,
        200,
        mono + Duration::from_millis(500),
    )
    .unwrap();
    assert_eq!(view.best_bid.unwrap().price, dec!(98));
    assert_eq!(view.best_ask.unwrap().price, dec!(102));
    assert!(
        observe(
            &mut fence,
            &event,
            200,
            200,
            mono + Duration::from_millis(900)
        )
        .is_some()
    );
    assert!(
        observe(
            &mut fence,
            &event,
            200,
            200,
            mono + Duration::from_millis(900) + Duration::from_nanos(1)
        )
        .is_none()
    );
    assert!(
        observe(
            &mut fence,
            &event,
            201,
            201,
            mono + Duration::from_millis(901)
        )
        .is_none()
    );
    assert!(
        observe(
            &mut fence,
            &tick("BTCUSDT", 201),
            201,
            201,
            mono + Duration::from_millis(902)
        )
        .is_some()
    );
}

#[test]
fn rollback_revokes_all_symbols_and_requires_strictly_new_source_timestamp() {
    let mut fence = LiveTickerFence::default();
    let mono = Instant::now();
    let btc = tick("BTCUSDT", 100);
    let eth = tick("ETHUSDT", 100);
    assert!(observe(&mut fence, &btc, 100, 100, mono).is_some());
    assert!(observe(&mut fence, &eth, 100, 110, mono + Duration::from_millis(10)).is_some());
    assert!(observe(&mut fence, &btc, 105, 105, mono + Duration::from_millis(11)).is_none());
    assert!(fence.slots.is_empty());
    assert!(observe(&mut fence, &eth, 110, 110, mono + Duration::from_millis(12)).is_none());
    assert!(
        observe(
            &mut fence,
            &tick("BTCUSDT", 110),
            110,
            110,
            mono + Duration::from_millis(13)
        )
        .is_none()
    );
    assert!(
        observe(
            &mut fence,
            &tick("BTCUSDT", 111),
            111,
            111,
            mono + Duration::from_millis(14)
        )
        .is_some()
    );
}

#[test]
fn monotonic_regression_fences_all_scopes_even_when_wall_advances() {
    let mut fence = LiveTickerFence::default();
    let mono = Instant::now();
    let event = tick("BTCUSDT", 100);
    assert!(
        observe(
            &mut fence,
            &event,
            100,
            100,
            mono + Duration::from_millis(10)
        )
        .is_some()
    );
    assert!(observe(&mut fence, &tick("ETHUSDT", 101), 101, 101, mono).is_none());
    assert!(
        observe(
            &mut fence,
            &event,
            101,
            101,
            mono + Duration::from_millis(11)
        )
        .is_none()
    );
    assert!(
        observe(
            &mut fence,
            &tick("ETHUSDT", 102),
            102,
            102,
            mono + Duration::from_millis(12)
        )
        .is_some()
    );
}

#[test]
fn expired_and_pruned_quote_cannot_reappear_after_rollback() {
    let mut fence = LiveTickerFence::default();
    let mono = Instant::now();
    let event = tick("BTCUSDT", 0);
    assert!(observe(&mut fence, &event, 0, 0, mono).is_some());
    assert!(
        observe(
            &mut fence,
            &tick("ETHUSDT", 1001),
            1001,
            1001,
            mono + Duration::from_millis(1001)
        )
        .is_some()
    );
    assert!(
        !fence
            .slots
            .contains_key(&(Venue::Binance, "BTCUSDT".into()))
    );
    assert!(observe(&mut fence, &event, 1, 1, mono + Duration::from_millis(1002)).is_none());
    assert!(
        observe(
            &mut fence,
            &event,
            1001,
            1001,
            mono + Duration::from_millis(1003)
        )
        .is_none()
    );
    assert!(
        observe(
            &mut fence,
            &tick("BTCUSDT", 1002),
            1002,
            1002,
            mono + Duration::from_millis(1004)
        )
        .is_some()
    );
}

#[test]
fn invalid_quote_revokes_timestamp_but_never_invents_cached_book() {
    let mut fence = LiveTickerFence::default();
    let mono = Instant::now();
    let event = tick("BTCUSDT", 0);
    assert!(observe(&mut fence, &event, 0, 0, mono).is_some());
    let invalid = changed(&event, dec!(101), dec!(101));
    assert!(observe(&mut fence, &invalid, 1, 1, mono).is_none());
    assert!(observe(&mut fence, &event, 2, 2, mono).is_none());
    assert!(observe(&mut fence, &tick("BTCUSDT", 3), 3, 3, mono).is_some());
}

#[test]
fn older_quote_revokes_selected_symbol_but_not_unrelated_symbol() {
    let mut fence = LiveTickerFence::default();
    let mono = Instant::now();
    let btc = tick("BTCUSDT", 10);
    let eth = tick("ETHUSDT", 10);
    assert!(observe(&mut fence, &btc, 10, 10, mono).is_some());
    assert!(observe(&mut fence, &eth, 10, 10, mono).is_some());
    assert!(observe(&mut fence, &tick("BTCUSDT", 9), 11, 11, mono).is_none());
    assert!(observe(&mut fence, &btc, 12, 12, mono).is_none());
    assert!(observe(&mut fence, &eth, 12, 12, mono).is_some());
    assert!(observe(&mut fence, &tick("BTCUSDT", 13), 13, 13, mono).is_some());
}

#[test]
fn regressed_decision_cannot_use_newer_source_timestamp() {
    let mut fence = LiveTickerFence::default();
    let mono = Instant::now();
    assert!(observe(&mut fence, &tick("BTCUSDT", 10), 20, 20, mono).is_some());
    assert!(observe(&mut fence, &tick("BTCUSDT", 11), 19, 21, mono).is_none());
    assert!(observe(&mut fence, &tick("BTCUSDT", 11), 21, 21, mono).is_none());
    assert!(observe(&mut fence, &tick("BTCUSDT", 12), 22, 22, mono).is_some());
}

#[test]
fn future_decision_or_source_timestamp_cannot_revive_at_equal_wall() {
    let mut fence = LiveTickerFence::default();
    let mono = Instant::now();
    assert!(observe(&mut fence, &tick("BTCUSDT", 100), 100, 10, mono).is_none());
    assert!(observe(&mut fence, &tick("BTCUSDT", 10), 10, 10, mono).is_none());
    assert!(observe(&mut fence, &tick("BTCUSDT", 11), 11, 11, mono).is_some());
    assert!(observe(&mut fence, &tick("BTCUSDT", 12), 100, 12, mono).is_none());
    assert!(observe(&mut fence, &tick("BTCUSDT", 12), 12, 12, mono).is_none());
    assert!(observe(&mut fence, &tick("BTCUSDT", 13), 13, 13, mono).is_some());
}

#[test]
fn exact_capacity_without_eviction_and_delayed_new_scope_fenced() {
    let mut fence = LiveTickerFence::default();
    let mono = Instant::now();
    for n in 0..MAX_SCOPES {
        assert!(observe(&mut fence, &tick(&format!("TOKEN{n}USDT"), 0), 0, 0, mono).is_some());
    }
    let extra = tick("EXTRAUSDT", 900);
    assert!(observe(&mut fence, &extra, 900, 900, mono).is_none());
    assert_eq!(fence.slots.len(), MAX_SCOPES);
    assert!(observe(&mut fence, &tick("TOKEN0USDT", 901), 901, 901, mono).is_some());
    assert!(observe(&mut fence, &extra, 1001, 1001, mono).is_none());
    assert_eq!(fence.slots.len(), 1);
    assert!(observe(&mut fence, &tick("EXTRAUSDT", 1002), 1002, 1002, mono).is_some());
}

#[test]
fn monotonic_expired_tombstones_remain_bounded_when_wall_stalls() {
    let mut fence = LiveTickerFence::default();
    let mono = Instant::now();
    for n in 0..MAX_SCOPES {
        assert!(observe(&mut fence, &tick(&format!("TOKEN{n}USDT"), 0), 0, 0, mono).is_some());
    }
    let later = mono + MAX_AGE + Duration::from_nanos(1);
    assert!(observe(&mut fence, &tick("EXTRAUSDT", 0), 0, 0, later).is_none());
    assert!(observe(&mut fence, &tick("TOKEN0USDT", 0), 0, 0, later).is_none());
    assert!(fence.slots.values().all(|slot| slot.revoked));
    assert_eq!(fence.slots.len(), MAX_SCOPES);
    assert!(
        observe(
            &mut fence,
            &tick("TOKEN0USDT", 1),
            1,
            1,
            later + Duration::from_millis(1)
        )
        .is_some()
    );
}

#[test]
fn invalid_symbol_refused_without_allocating_slots() {
    let mut fence = LiveTickerFence::default();
    let mono = Instant::now();
    for symbol in ["".to_string(), "BTC\nUSDT".to_string(), "X".repeat(129)] {
        assert!(observe(&mut fence, &tick(&symbol, 0), 0, 0, mono).is_none());
    }
    assert!(fence.slots.is_empty());
    assert!(observe(&mut fence, &tick("BTC-USDT", 0), 0, 0, mono).is_some());
}

#[test]
fn venue_is_part_of_timestamp_scope() {
    let mut fence = LiveTickerFence::default();
    let mono = Instant::now();
    let binance = tick("BTCUSDT", 10);
    let MarketEvent::Tick(mut other) = tick("BTCUSDT", 9) else {
        panic!("tick")
    };
    other.venue = Venue::Okx;
    let other = MarketEvent::Tick(other);
    assert!(observe(&mut fence, &binance, 10, 10, mono).is_some());
    assert!(observe(&mut fence, &other, 10, 10, mono).is_some());
    assert!(observe(&mut fence, &tick("BTCUSDT", 8), 11, 11, mono).is_none());
    assert!(observe(&mut fence, &other, 12, 12, mono).is_some());
}

#[test]
fn non_tick_callbacks_do_not_reuse_quote_but_detect_clock_regression() {
    let mut fence = LiveTickerFence::default();
    let mono = Instant::now();
    let event = tick("BTCUSDT", 10);
    let depth = MarketEvent::Depth(apexes_core::DepthUpdate {
        source: None,
        asset_class: None,
        symbol: "BTCUSDT".into(),
        venue: Venue::Binance,
        bids: vec![],
        asks: vec![],
        sequence: None,
        source_range: None,
        is_snapshot: false,
        timestamp: at(10),
    });
    assert!(observe(&mut fence, &event, 10, 10, mono).is_some());
    assert!(observe(&mut fence, &depth, 20, 20, mono).is_none());
    assert!(observe(&mut fence, &event, 20, 20, mono).is_some());
    assert!(observe(&mut fence, &depth, 19, 19, mono).is_none());
    assert!(observe(&mut fence, &event, 20, 20, mono).is_none());
}
