use super::*;
use crate::{
    BookObservation, DepthBookIntegrity, DepthBookSource, depth_book_context::LIVE_DEPTH_MAX_LEVELS,
};
use apexes_core::{DepthSource, DepthSourceRange, DepthUpdate, PriceLevel, Tick};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;

fn at(ms: i64) -> DateTime<Utc> {
    DateTime::from_timestamp(1_800_000_000, 0).unwrap() + TimeDelta::milliseconds(ms)
}

fn snapshot(symbol: &str, product: Option<AssetClass>, millis: i64) -> DepthUpdate {
    DepthUpdate {
        source: product.map(|_| DepthSource::BinanceBarterFullBook),
        asset_class: product,
        symbol: symbol.into(),
        venue: Venue::Binance,
        bids: vec![PriceLevel {
            price: dec!(100),
            quantity: dec!(2),
        }],
        asks: vec![PriceLevel {
            price: dec!(101),
            quantity: dec!(3),
        }],
        sequence: Some(10),
        source_range: None,
        is_snapshot: true,
        timestamp: at(millis),
    }
}

fn native(millis: i64) -> DepthUpdate {
    let mut update = snapshot("BTCUSDT", Some(AssetClass::Spot), millis);
    update.source = Some(DepthSource::BinanceNativeSpotRange);
    update
}

fn delta(millis: i64, first: u64, last: u64, prior: u64) -> DepthUpdate {
    let mut update = native(millis);
    update.is_snapshot = false;
    update.sequence = Some(last);
    update.source_range = Some(DepthSourceRange {
        first,
        last,
        previous_final: Some(prior),
    });
    update.bids.clear();
    update.asks[0].quantity = dec!(4);
    update
}

fn invalidate(mut update: DepthUpdate, millis: i64) -> DepthUpdate {
    update.timestamp = at(millis);
    update.is_snapshot = true;
    update.sequence = None;
    update.source_range = None;
    update.bids.clear();
    update.asks.clear();
    update
}

fn tick(symbol: &str, millis: i64) -> MarketEvent {
    MarketEvent::Tick(Tick {
        symbol: symbol.into(),
        venue: Venue::Binance,
        timestamp: at(millis),
        bid_price: dec!(100),
        bid_size: dec!(2),
        ask_price: dec!(101),
        ask_size: dec!(3),
    })
}

fn observe(
    cache: &mut LiveDepthCache,
    update: &DepthUpdate,
    decision: i64,
    wall: i64,
) -> Option<DepthBookObservation> {
    cache.observe(&MarketEvent::Depth(update.clone()), at(decision), at(wall))
}

#[test]
fn wall_boundary_is_exact_even_when_callback_clock_lags() {
    let mut cache = LiveDepthCache::default();
    let initial = native(0);
    let book = observe(&mut cache, &initial, 10, 1000).unwrap();
    assert_eq!(book.observed_at, at(0));
    assert_eq!(book.decision_at, at(10));
    assert_eq!(
        cache
            .observe(&tick("BTCUSDT", 11), at(11), at(1000))
            .unwrap()
            .sequence,
        10
    );
    assert!(
        cache
            .observe(
                &tick("BTCUSDT", 12),
                at(12),
                at(1000) + TimeDelta::nanoseconds(1)
            )
            .is_none()
    );
    assert!(observe(&mut cache, &initial, 13, 1001).is_none());
    assert!(observe(&mut cache, &delta(1002, 11, 11, 10), 1002, 1002).is_none());
    let mut reset = native(1003);
    reset.sequence = Some(20);
    assert_eq!(
        observe(&mut cache, &reset, 1003, 1003).unwrap().sequence,
        20
    );
}

#[test]
fn stale_or_future_inputs_do_not_revive_chain_on_newer_callbacks() {
    let mut cache = LiveDepthCache::default();
    assert!(observe(&mut cache, &native(0), 0, 0).is_some());
    assert!(observe(&mut cache, &delta(500, 11, 11, 10), 10, 10).is_none());
    assert!(
        cache
            .observe(&tick("BTCUSDT", 20), at(20), at(20))
            .is_none()
    );
    assert!(observe(&mut cache, &native(0), 20, 20).is_none());
    assert!(observe(&mut cache, &native(21), 21, 20).is_none());
    assert!(observe(&mut cache, &native(21), 21, 21).is_some());
    let stale = native(21);
    assert!(observe(&mut cache, &stale, 1022, 1022).is_none());
}

#[test]
fn wall_regression_revokes_all_scopes_and_requires_new_snapshot() {
    let mut cache = LiveDepthCache::default();
    let btc = native(100);
    let eth = snapshot("ETHUSDT", Some(AssetClass::Spot), 100);
    observe(&mut cache, &btc, 100, 100).unwrap();
    observe(&mut cache, &eth, 100, 101).unwrap();
    assert!(
        cache
            .observe(&tick("BTCUSDT", 100), at(100), at(99))
            .is_none()
    );
    assert!(
        cache
            .observe(&tick("ETHUSDT", 100), at(100), at(100))
            .is_none()
    );
    assert!(observe(&mut cache, &btc, 101, 101).is_none());
    assert!(observe(&mut cache, &delta(102, 11, 11, 10), 102, 102).is_none());
    assert!(observe(&mut cache, &native(103), 103, 103).is_some());
    assert!(
        cache
            .observe(&tick("ETHUSDT", 103), at(103), at(103))
            .is_none()
    );
    let new_eth = snapshot("ETHUSDT", Some(AssetClass::Spot), 104);
    assert!(observe(&mut cache, &new_eth, 104, 104).is_some());
}

#[test]
fn callback_regression_revokes_only_selected_symbol() {
    let mut cache = LiveDepthCache::default();
    observe(&mut cache, &native(0), 50, 50).unwrap();
    observe(
        &mut cache,
        &snapshot("ETHUSDT", Some(AssetClass::Spot), 1),
        1,
        50,
    )
    .unwrap();
    assert!(
        cache
            .observe(&tick("BTCUSDT", 40), at(40), at(51))
            .is_none()
    );
    assert!(
        cache
            .observe(&tick("ETHUSDT", 52), at(52), at(52))
            .is_some()
    );
    assert!(observe(&mut cache, &native(1), 40, 52).is_none());
    assert!(observe(&mut cache, &native(2), 53, 53).is_some());
}

#[test]
fn invalidation_tombstone_refuses_equal_and_older_snapshots_and_deltas() {
    let mut cache = LiveDepthCache::default();
    let initial = native(0);
    observe(&mut cache, &initial, 0, 0).unwrap();
    let invalid = invalidate(initial.clone(), 10);
    assert!(observe(&mut cache, &invalid, 10, 10).is_none());
    for millis in [0, 9, 10] {
        assert!(observe(&mut cache, &native(millis), 11, 11).is_none());
    }
    assert!(observe(&mut cache, &delta(12, 11, 11, 10), 12, 12).is_none());
    assert!(observe(&mut cache, &native(12), 12, 12).is_none());
    let reset = native(13);
    assert_eq!(
        observe(&mut cache, &reset, 13, 13).unwrap().integrity,
        DepthBookIntegrity::SnapshotOnly
    );
}

#[test]
fn same_timestamp_advancing_ranges_are_valid_but_repeated_sequences_revoke() {
    let mut cache = LiveDepthCache::default();
    observe(&mut cache, &native(0), 0, 0).unwrap();
    let first = delta(0, 11, 12, 10);
    assert_eq!(
        observe(&mut cache, &first, 0, 0).unwrap().integrity,
        DepthBookIntegrity::VerifiedRanges
    );
    let second = delta(0, 13, 14, 12);
    assert_eq!(observe(&mut cache, &second, 1, 1).unwrap().sequence, 14);
    assert!(observe(&mut cache, &second, 2, 2).is_none());
    assert!(observe(&mut cache, &native(0), 2, 2).is_none());
    assert!(observe(&mut cache, &native(3), 3, 3).is_some());
}

#[test]
fn snapshot_sequence_regression_does_not_replace_active_chain() {
    let mut cache = LiveDepthCache::default();
    observe(&mut cache, &native(0), 0, 0).unwrap();
    let mut repeated = native(1);
    repeated.sequence = Some(9);
    assert!(observe(&mut cache, &repeated, 1, 1).is_none());
    assert!(cache.observe(&tick("BTCUSDT", 2), at(2), at(2)).is_none());
    assert!(observe(&mut cache, &repeated, 2, 2).is_none());
    repeated.timestamp = at(3);
    assert!(observe(&mut cache, &repeated, 3, 3).is_some());
}

#[test]
fn invalidated_other_product_prevents_ambiguous_tick_fallback() {
    let mut cache = LiveDepthCache::default();
    let spot = native(0);
    let perp = snapshot("BTCUSDT", Some(AssetClass::Perpetual), 0);
    observe(&mut cache, &spot, 0, 0).unwrap();
    observe(&mut cache, &perp, 0, 0).unwrap();
    assert!(cache.observe(&tick("BTCUSDT", 1), at(1), at(1)).is_none());
    assert!(observe(&mut cache, &invalidate(perp, 2), 2, 2).is_none());
    assert!(cache.observe(&tick("BTCUSDT", 3), at(3), at(3)).is_none());
    assert!(observe(&mut cache, &delta(4, 11, 11, 10), 4, 4).is_some());
    // The tombstone eventually ages out independently of the active Spot book.
    let fresh = delta(1003, 12, 12, 11);
    observe(&mut cache, &fresh, 1003, 1003).unwrap();
    assert_eq!(
        cache
            .observe(&tick("BTCUSDT", 1004), at(1004), at(1004))
            .unwrap()
            .asset_class,
        Some(AssetClass::Spot)
    );
}

#[test]
fn unscoped_invalidation_revokes_all_products_and_fences_new_scoped_snapshot() {
    let mut cache = LiveDepthCache::default();
    let spot = native(0);
    let perp = snapshot("BTCUSDT", Some(AssetClass::Perpetual), 0);
    observe(&mut cache, &spot, 0, 0).unwrap();
    observe(
        &mut cache,
        &invalidate(snapshot("BTCUSDT", None, 0), 10),
        10,
        10,
    );
    assert!(observe(&mut cache, &perp, 11, 11).is_none());
    assert!(observe(&mut cache, &native(10), 11, 11).is_none());
    assert!(observe(&mut cache, &native(12), 12, 12).is_some());
    assert!(
        cache
            .observe(&tick("BTCUSDT", 12), at(12), at(12))
            .is_none()
    );
}

#[test]
fn scoped_invalidation_suppresses_legacy_fallback() {
    let mut cache = LiveDepthCache::default();
    let legacy = snapshot("BTCUSDT", None, 0);
    assert!(observe(&mut cache, &legacy, 0, 0).is_some());
    assert!(observe(&mut cache, &invalidate(native(0), 1), 1, 1).is_none());
    assert!(observe(&mut cache, &snapshot("BTCUSDT", None, 2), 2, 2).is_none());
    assert!(cache.observe(&tick("BTCUSDT", 3), at(3), at(3)).is_none());
    assert!(observe(&mut cache, &native(4), 4, 4).is_some());
}

#[test]
fn bounded_capacity_never_evicts_fresh_books_or_forgets_saturated_boundary() {
    let mut cache = LiveDepthCache::default();
    for index in 0..MAX_SCOPES {
        let symbol = format!("COIN{index}USDT");
        assert!(
            observe(
                &mut cache,
                &snapshot(&symbol, Some(AssetClass::Spot), 0),
                0,
                0
            )
            .is_some()
        );
    }
    let overflow = snapshot("EXTRAUSDT", Some(AssetClass::Spot), 100);
    assert!(observe(&mut cache, &overflow, 100, 100).is_none());
    assert_eq!(cache.slots.len(), MAX_SCOPES);
    assert!(
        cache
            .observe(&tick("COIN0USDT", 100), at(100), at(100))
            .is_some()
    );
    assert!(observe(&mut cache, &overflow, 1001, 1001).is_none());
    assert_eq!(cache.slots.len(), 0);
    assert!(
        observe(
            &mut cache,
            &snapshot("EXTRAUSDT", Some(AssetClass::Spot), 1001),
            1001,
            1001
        )
        .is_some()
    );
}

#[test]
fn native_overflow_refuses_rather_than_losing_deeper_levels() {
    let mut cache = LiveDepthCache::default();
    let mut initial = native(0);
    initial.bids = (0..LIVE_DEPTH_MAX_LEVELS)
        .map(|i| PriceLevel {
            price: Decimal::from(2000 - i),
            quantity: Decimal::ONE,
        })
        .collect();
    initial.asks[0].price = dec!(3000);
    assert_eq!(
        observe(&mut cache, &initial, 0, 0).unwrap().bids.len(),
        LIVE_DEPTH_MAX_LEVELS
    );
    let mut addition = delta(1, 11, 11, 10);
    addition.bids = vec![PriceLevel {
        price: dec!(2500),
        quantity: Decimal::ONE,
    }];
    addition.asks.clear();
    assert!(observe(&mut cache, &addition, 1, 1).is_none());
    assert!(cache.observe(&tick("BTCUSDT", 2), at(2), at(2)).is_none());
    assert!(observe(&mut cache, &native(3), 3, 3).is_some());
}

#[test]
fn wall_clock_ticker_guard_does_not_convert_delayed_ticker_into_depth() {
    let event = tick("BTCUSDT", 0);
    let book = BookObservation::from_live_tick_with_wall_clock(&event, at(10), at(1000)).unwrap();
    assert_eq!(book.observed_at, at(0));
    assert_eq!(book.decision_at, at(10));
    assert!(
        BookObservation::from_live_tick_with_wall_clock(
            &event,
            at(10),
            at(1000) + TimeDelta::nanoseconds(1)
        )
        .is_none()
    );
    assert!(BookObservation::from_live_tick_with_wall_clock(&event, at(20), at(19)).is_none());
    assert!(
        BookObservation::from_live_tick_with_wall_clock(
            &MarketEvent::Depth(native(0)),
            at(0),
            at(0)
        )
        .is_none()
    );
}

#[test]
fn selected_sources_can_switch_only_via_fresh_snapshot() {
    let mut cache = LiveDepthCache::default();
    let first = observe(&mut cache, &native(0), 0, 0).unwrap();
    assert_eq!(first.source, DepthBookSource::BinanceNativeRangeL2);
    let mut barter = snapshot("BTCUSDT", Some(AssetClass::Spot), 1);
    barter.is_snapshot = false;
    barter.sequence = Some(11);
    assert!(observe(&mut cache, &barter, 1, 1).is_none());
    barter.is_snapshot = true;
    barter.timestamp = at(2);
    assert_eq!(
        observe(&mut cache, &barter, 2, 2).unwrap().source,
        DepthBookSource::BinanceBarterSynchronizedL2
    );
}

#[test]
fn invalidation_callback_boundary_survives_delayed_snapshot() {
    let mut cache = LiveDepthCache::default();
    observe(&mut cache, &native(0), 0, 0).unwrap();
    let invalid = invalidate(native(0), 10);
    assert!(observe(&mut cache, &invalid, 50, 50).is_none());
    // Newer source timestamp alone cannot bypass the callback watermark.
    assert!(observe(&mut cache, &native(11), 40, 51).is_none());
    assert!(observe(&mut cache, &native(12), 51, 51).is_some());
}
