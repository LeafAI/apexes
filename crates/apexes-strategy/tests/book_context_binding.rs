//! F04.03: verify the native and Drift context boundaries for live quotes.
//! Returned intents are synthetic test observations and are never submitted.
use apexes_core::{
    AssetClass, DepthUpdate, Instrument, MarketEvent, MarketType, PriceLevel, Side, Tick,
    TradeEvent, Venue,
};
use apexes_strategy::{
    BookIntegrity, BookObservation, BookSource, InstrumentContext, Strategy, StrategyContext,
    drift_dsl::DriftScriptStrategy,
};
use chrono::{DateTime, TimeDelta, Utc};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use sha2::{Digest, Sha256};
use std::collections::HashMap;

fn at() -> DateTime<Utc> {
    DateTime::from_timestamp(1_800_000_000, 123_456_789).unwrap()
}

fn tick() -> Tick {
    Tick {
        symbol: "BTCUSDT".into(),
        venue: Venue::Binance,
        bid_price: dec!(99),
        bid_size: dec!(2),
        ask_price: dec!(101),
        ask_size: dec!(3),
        timestamp: at(),
    }
}

fn quote() -> (MarketEvent, BookObservation) {
    let event = MarketEvent::Tick(tick());
    let book = BookObservation::from_live_tick(&event, at()).unwrap();
    (event, book)
}

fn instrument(symbol: &str, venue: Venue) -> Instrument {
    Instrument::new(
        symbol,
        MarketType::Crypto,
        venue,
        AssetClass::Spot,
        Some("BTC".into()),
        Some("USDT".into()),
        dec!(0.01),
        dec!(0.001),
        Decimal::ONE,
    )
    .unwrap()
}

fn trade() -> MarketEvent {
    MarketEvent::Trade(TradeEvent {
        symbol: "BTCUSDT".into(),
        venue: Venue::Binance,
        price: dec!(100),
        quantity: dec!(1),
        side: None,
        trade_id: None,
        timestamp: at(),
    })
}

fn depth(snapshot: bool) -> MarketEvent {
    MarketEvent::Depth(DepthUpdate {
        source: None,
        asset_class: None,
        symbol: "BTCUSDT".into(),
        venue: Venue::Binance,
        bids: vec![PriceLevel {
            price: dec!(99),
            quantity: dec!(2),
        }],
        asks: vec![PriceLevel {
            price: dec!(101),
            quantity: dec!(3),
        }],
        sequence: Some(42),
        source_range: None,
        is_snapshot: snapshot,
        timestamp: at(),
    })
}

#[test]
fn native_constructor_preserves_every_quote_field_and_exact_freshness_boundary() {
    let event = MarketEvent::Tick(tick());
    for delay in [
        TimeDelta::zero(),
        TimeDelta::nanoseconds(1),
        TimeDelta::milliseconds(500),
        TimeDelta::seconds(1),
    ] {
        let now = at() + delay;
        let book = BookObservation::from_live_tick(&event, now).unwrap();
        assert_eq!(book.symbol, "BTCUSDT");
        assert_eq!(book.venue, Venue::Binance);
        assert_eq!(book.observed_at, at());
        assert_eq!(book.decision_at, now);
        assert_eq!(book.max_age_ms, 1000);
        assert_eq!(book.age_ms(), delay.num_milliseconds());
        assert_eq!(book.source, BookSource::LiveTopOfBookTicker);
        assert_eq!(book.integrity, BookIntegrity::TopOfBookQuote);
        assert_eq!(book.sequence, None);
        assert_eq!(
            book.best_bid,
            Some(PriceLevel {
                price: dec!(99),
                quantity: dec!(2)
            })
        );
        assert_eq!(
            book.best_ask,
            Some(PriceLevel {
                price: dec!(101),
                quantity: dec!(3)
            })
        );
        assert!(book.matches_at(&event, now));
        assert!(!book.matches_at(&event, now + TimeDelta::nanoseconds(1)));
    }
    for delay in [
        TimeDelta::nanoseconds(-1),
        TimeDelta::seconds(1) + TimeDelta::nanoseconds(1),
    ] {
        assert!(BookObservation::from_live_tick(&event, at() + delay).is_none());
    }
}

#[test]
fn native_constructor_refuses_invalid_quote_values_and_non_tick_events() {
    for (bid, ask, bid_size, ask_size) in [
        (dec!(0), dec!(101), dec!(2), dec!(3)),
        (dec!(-1), dec!(101), dec!(2), dec!(3)),
        (dec!(99), dec!(0), dec!(2), dec!(3)),
        (dec!(99), dec!(99), dec!(2), dec!(3)),
        (dec!(102), dec!(101), dec!(2), dec!(3)),
        (dec!(99), dec!(101), dec!(0), dec!(3)),
        (dec!(99), dec!(101), dec!(2), dec!(0)),
        (dec!(99), dec!(101), dec!(-2), dec!(3)),
        (dec!(99), dec!(101), dec!(2), dec!(-3)),
    ] {
        let event = MarketEvent::Tick(Tick {
            bid_price: bid,
            ask_price: ask,
            bid_size,
            ask_size,
            ..tick()
        });
        assert!(
            BookObservation::from_live_tick(&event, at()).is_none(),
            "{event:?}"
        );
    }
    let empty = MarketEvent::Tick(Tick {
        symbol: String::new(),
        ..tick()
    });
    assert!(BookObservation::from_live_tick(&empty, at()).is_none());
    for event in [trade(), depth(true), depth(false)] {
        assert!(BookObservation::from_live_tick(&event, at()).is_none());
    }
}

#[test]
fn a_live_quote_cannot_be_reused_for_a_different_tick_even_at_same_callback_time() {
    let (event, book) = quote();
    assert!(book.matches_at(&event, at()));
    for changed in [
        Tick {
            symbol: "ETHUSDT".into(),
            ..tick()
        },
        Tick {
            venue: Venue::Okx,
            ..tick()
        },
        Tick {
            timestamp: at() - TimeDelta::nanoseconds(1),
            ..tick()
        },
        Tick {
            bid_price: dec!(98),
            ..tick()
        },
        Tick {
            ask_price: dec!(102),
            ..tick()
        },
        Tick {
            bid_size: dec!(4),
            ..tick()
        },
        Tick {
            ask_size: dec!(4),
            ..tick()
        },
    ] {
        assert!(!book.matches_at(&MarketEvent::Tick(changed), at()));
    }
    for other in [trade(), depth(true), depth(false)] {
        assert!(!book.matches_at(&other, at()));
    }
}

fn malformed_live(book: &BookObservation) -> Vec<BookObservation> {
    vec![
        BookObservation {
            integrity: BookIntegrity::SnapshotOnly,
            ..book.clone()
        },
        BookObservation {
            integrity: BookIntegrity::Contiguous,
            ..book.clone()
        },
        BookObservation {
            integrity: BookIntegrity::VerifiedRanges,
            ..book.clone()
        },
        BookObservation {
            source: BookSource::SimulatedRemainingDepth,
            ..book.clone()
        },
        BookObservation {
            sequence: Some(0),
            ..book.clone()
        },
        BookObservation {
            sequence: Some(u64::MAX),
            ..book.clone()
        },
        BookObservation {
            max_age_ms: 1,
            ..book.clone()
        },
        BookObservation {
            max_age_ms: 1001,
            ..book.clone()
        },
        BookObservation {
            best_bid: None,
            ..book.clone()
        },
        BookObservation {
            best_ask: None,
            ..book.clone()
        },
        BookObservation {
            best_bid: None,
            best_ask: None,
            ..book.clone()
        },
    ]
}

#[test]
fn contradictory_source_integrity_sequence_and_budget_are_unavailable() {
    let (event, book) = quote();
    for invalid in malformed_live(&book) {
        assert!(!invalid.is_fresh_and_valid(), "{invalid:?}");
        assert!(!invalid.matches_at(&event, at()));
        assert_eq!(invalid.spread(), None);
        for side in [Side::Buy, Side::Sell] {
            assert_eq!(
                invalid.estimate_top_of_book_crossing_cost(side, Decimal::ONE),
                None
            );
            assert_eq!(
                invalid.estimate_top_of_book_slippage_bps(side, Decimal::ONE),
                None
            );
        }
    }
}

fn simulated(
    book: &BookObservation,
    integrity: BookIntegrity,
    sequence: Option<u64>,
) -> BookObservation {
    BookObservation {
        source: BookSource::SimulatedRemainingDepth,
        integrity,
        sequence,
        observed_at: at() - TimeDelta::milliseconds(20),
        max_age_ms: 50,
        ..book.clone()
    }
}

#[test]
fn simulated_remaining_depth_preserves_optional_levels_and_sequence_rules() {
    let (_, book) = quote();
    let event = trade();
    for (integrity, sequence) in [
        (BookIntegrity::SnapshotOnly, None),
        (BookIntegrity::SnapshotOnly, Some(42)),
        (BookIntegrity::Contiguous, Some(42)),
        (BookIntegrity::VerifiedRanges, Some(u64::MAX)),
    ] {
        let mut b = simulated(&book, integrity, sequence);
        assert!(b.matches_at(&event, at()));
        assert_eq!(b.spread(), Some(dec!(2)));
        b.best_ask = None;
        assert!(b.matches_at(&event, at()));
        assert_eq!(b.spread(), None);
        b.best_bid = None;
        assert!(b.matches_at(&event, at()));
    }
    for integrity in [BookIntegrity::Contiguous, BookIntegrity::VerifiedRanges] {
        let b = simulated(&book, integrity, None);
        assert!(!b.is_fresh_and_valid());
        assert!(!b.matches_at(&event, at()));
    }
}

const PROBE: &str = r#"
function on_market_event(event, ctx) {
  let observed = 1;
  if (ctx.book != null) {
    observed = 2;
    if (ctx.book.source == "live_top_of_book_ticker" &&
        ctx.book.integrity == "top_of_book_quote" && ctx.book.sequence == null &&
        ctx.book.best_bid.price == 99 && ctx.book.best_bid.quantity == 2 &&
        ctx.book.best_ask.price == 101 && ctx.book.best_ask.quantity == 3 &&
        ctx.book.spread == 2 && ctx.book.max_age_ms == 1000 &&
        ctx.book.estimate_top_of_book_crossing_cost("buy", 3) == 3 &&
        ctx.book.estimate_top_of_book_crossing_cost("sell", 2) == 2 &&
        ctx.book.estimate_top_of_book_crossing_cost("buy", 4) == null &&
        ctx.book.estimate_top_of_book_slippage_bps("sell", 2) == 100 &&
        ctx.book.estimate_top_of_book_slippage_bps("sell", 3) == null) {
      observed = 3;
    }
  }
  return [{
    symbol: event.symbol, venue: event.venue, asset_class: "spot",
    side: "buy", order_type: "market", quantity: observed,
  }];
}
"#;

fn load(source: &str) -> DriftScriptStrategy {
    let digest = format!("{:x}", Sha256::digest(source.as_bytes()));
    DriftScriptStrategy::from_verified_source(source, &digest).unwrap()
}

fn callback(
    strategy: &mut DriftScriptStrategy,
    event: &MarketEvent,
    now: DateTime<Utc>,
    book: Option<BookObservation>,
    instruments: &[Instrument],
) -> Decimal {
    let rules = HashMap::new();
    let ctx = StrategyContext {
        positions: &HashMap::new(),
        balances: &HashMap::new(),
        open_orders: &HashMap::new(),
        open_parent_orders: &HashMap::new(),
        margin_status: &HashMap::new(),
        now,
        market: InstrumentContext::for_event(event, instruments, &rules),
        book,
        depth_book: None,
        costs: None,
        capital: None,
        health: None,
    };
    let result = strategy.on_market_event(event, &ctx);
    assert_eq!(result.len(), 1, "synthetic probe result: {result:?}");
    result[0].quantity
}

#[test]
fn drift_receives_exact_live_quote_and_hypothetical_capacity_limited_estimators() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let _guard = runtime.enter();
    let mut strategy = load(PROBE);
    let instruments = [instrument("BTCUSDT", Venue::Binance)];
    let (event, book) = quote();
    assert_eq!(
        callback(
            &mut strategy,
            &event,
            at(),
            Some(book.clone()),
            &instruments
        ),
        dec!(3)
    );
    assert_eq!(
        callback(&mut strategy, &event, at(), None, &instruments),
        dec!(1)
    );
    for invalid in malformed_live(&book) {
        assert_eq!(
            callback(&mut strategy, &event, at(), Some(invalid), &instruments),
            dec!(1)
        );
    }
    let changed = MarketEvent::Tick(Tick {
        ask_size: dec!(4),
        ..tick()
    });
    assert_eq!(
        callback(
            &mut strategy,
            &changed,
            at(),
            Some(book.clone()),
            &instruments
        ),
        dec!(1)
    );
    assert_eq!(
        callback(
            &mut strategy,
            &trade(),
            at(),
            Some(book.clone()),
            &instruments
        ),
        dec!(1)
    );
    assert_eq!(
        callback(
            &mut strategy,
            &event,
            at() + TimeDelta::nanoseconds(1),
            Some(book),
            &instruments
        ),
        dec!(1)
    );
}

#[test]
fn drift_requires_unique_matching_instrument_and_does_not_latch_a_quote() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let _guard = runtime.enter();
    let mut strategy = load(PROBE);
    let (event, book) = quote();
    let correct = [instrument("BTCUSDT", Venue::Binance)];
    assert_eq!(
        callback(&mut strategy, &event, at(), Some(book.clone()), &correct),
        dec!(3)
    );
    for instruments in [
        vec![],
        vec![instrument("ETHUSDT", Venue::Binance)],
        vec![instrument("BTCUSDT", Venue::Okx)],
        vec![
            instrument("BTCUSDT", Venue::Binance),
            instrument("BTCUSDT", Venue::Binance),
        ],
    ] {
        assert_eq!(
            callback(
                &mut strategy,
                &event,
                at(),
                Some(book.clone()),
                &instruments
            ),
            dec!(1)
        );
    }
    assert_eq!(
        callback(&mut strategy, &event, at(), None, &correct),
        dec!(1)
    );
    assert_eq!(
        callback(&mut strategy, &event, at(), Some(book), &correct),
        dec!(3)
    );
}

#[test]
fn drift_accepts_simulated_remaining_depth_without_confusing_it_with_a_live_quote() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let _guard = runtime.enter();
    let mut strategy = load(PROBE);
    let instruments = [instrument("BTCUSDT", Venue::Binance)];
    let (_, book) = quote();
    let event = trade();
    for integrity in [
        BookIntegrity::SnapshotOnly,
        BookIntegrity::Contiguous,
        BookIntegrity::VerifiedRanges,
    ] {
        let mut b = simulated(&book, integrity, Some(42));
        assert_eq!(
            callback(&mut strategy, &event, at(), Some(b.clone()), &instruments),
            dec!(2)
        );
        b.best_ask = None;
        assert_eq!(
            callback(&mut strategy, &event, at(), Some(b.clone()), &instruments),
            dec!(2)
        );
        b.best_bid = None;
        assert_eq!(
            callback(&mut strategy, &event, at(), Some(b), &instruments),
            dec!(2)
        );
    }
}

const CROSSING_PROBE: &str = r#"
function on_market_event(event, ctx) {
  let observed = 1;
  if (ctx.modeled_crossing != null) {
    observed = 2;
    let c = ctx.modeled_crossing;
    let buy = c.estimate("buy", 3);
    let sell = c.estimate("sell", 2);
    if (c.source == "simulated_top_of_book_and_frozen_taker_fee" &&
        c.symbol == "BTCUSDT" && c.quote_currency == "USDT" &&
        c.taker_fee_bps == 10 &&
        buy.quantity == 3 && buy.fill_price == 101 && buy.quote_notional == 303 &&
        buy.midpoint_crossing_cost == 3 && buy.taker_fee == 0.303 &&
        buy.combined_cost == 3.303 &&
        sell.quantity == 2 && sell.fill_price == 99 && sell.quote_notional == 198 &&
        sell.midpoint_crossing_cost == 2 && sell.taker_fee == 0.198 &&
        sell.combined_cost == 2.198 &&
        c.estimate("buy", 3.01) == null &&
        c.estimate("sell", 2.01) == null &&
        c.estimate("buy", 0) == null && c.estimate("sell", -1) == null) {
      observed = 3;
    }
    if (c.taker_fee_bps == 0 && buy.taker_fee == 0 && buy.combined_cost == 3) {
      observed = 4;
    }
  }
  return [{
    symbol: event.symbol, venue: event.venue, asset_class: "spot",
    side: "buy", order_type: "market", quantity: observed,
  }];
}
"#;

fn crossing_callback(
    strategy: &mut DriftScriptStrategy,
    event: &MarketEvent,
    now: DateTime<Utc>,
    book: Option<BookObservation>,
    costs: Option<apexes_strategy::CostObservation>,
    instruments: &[Instrument],
) -> Decimal {
    let rules = HashMap::new();
    let ctx = StrategyContext {
        positions: &HashMap::new(),
        balances: &HashMap::new(),
        open_orders: &HashMap::new(),
        open_parent_orders: &HashMap::new(),
        margin_status: &HashMap::new(),
        now,
        market: InstrumentContext::for_event(event, instruments, &rules),
        book,
        depth_book: None,
        costs,
        capital: None,
        health: None,
    };
    let result = strategy.on_market_event(event, &ctx);
    assert_eq!(result.len(), 1, "synthetic probe: {result:?}");
    result[0].quantity
}

#[test]
fn drift_modeled_crossing_uses_fill_side_and_frozen_taker_rate() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let _guard = runtime.enter();
    let mut strategy = load(CROSSING_PROBE);
    let instruments = [instrument("BTCUSDT", Venue::Binance)];
    let (_, book) = quote();
    let book = simulated(&book, BookIntegrity::VerifiedRanges, Some(42));
    let event = trade();
    for (fee, expected) in [(dec!(10), dec!(3)), (Decimal::ZERO, dec!(4))] {
        let costs =
            apexes_strategy::CostObservation::from_frozen_rates(&instruments[0], dec!(1), fee)
                .unwrap();
        assert_eq!(
            crossing_callback(
                &mut strategy,
                &event,
                at(),
                Some(book.clone()),
                Some(costs),
                &instruments
            ),
            expected
        );
    }
}

#[test]
fn drift_modeled_crossing_never_combines_live_missing_or_mismatched_inputs() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let _guard = runtime.enter();
    let mut strategy = load(CROSSING_PROBE);
    let instruments = [instrument("BTCUSDT", Venue::Binance)];
    let costs =
        apexes_strategy::CostObservation::from_frozen_rates(&instruments[0], dec!(1), dec!(10))
            .unwrap();
    let (tick, live) = quote();
    let book = simulated(&live, BookIntegrity::VerifiedRanges, Some(42));
    let event = trade();
    let other = instrument("ETHUSDT", Venue::Binance);
    let wrong_costs =
        apexes_strategy::CostObservation::from_frozen_rates(&other, dec!(1), dec!(10)).unwrap();
    let cases = [
        (&tick, at(), Some(live), Some(costs.clone())),
        (&event, at(), None, Some(costs.clone())),
        (&event, at(), Some(book.clone()), None),
        (&event, at(), Some(book.clone()), Some(wrong_costs)),
        (
            &event,
            at() + TimeDelta::nanoseconds(1),
            Some(book.clone()),
            Some(costs.clone()),
        ),
        (
            &event,
            at(),
            Some(BookObservation {
                best_ask: None,
                ..book.clone()
            }),
            Some(costs.clone()),
        ),
    ];
    for (e, now, b, c) in cases {
        assert_eq!(
            crossing_callback(&mut strategy, e, now, b, c, &instruments),
            dec!(1)
        );
    }
    assert_eq!(
        crossing_callback(
            &mut strategy,
            &event,
            at(),
            Some(book.clone()),
            Some(costs.clone()),
            &instruments
        ),
        dec!(3)
    );
    assert_eq!(
        crossing_callback(
            &mut strategy,
            &event,
            at(),
            Some(book.clone()),
            Some(costs.clone()),
            &[]
        ),
        dec!(1)
    );
    assert_eq!(
        crossing_callback(&mut strategy, &event, at(), Some(book), None, &instruments),
        dec!(1)
    );
}
