use super::*;
use crate::{
    BookObservation, DepthBookIntegrity, DepthBookSource,
    depth_book_context::{LIVE_DEPTH_MAX_LEVELS, LIVE_DEPTH_MAX_RETAINED_LEVELS},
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
fn native_growth_preserves_deeper_levels_until_the_retention_bound() {
    let mut cache = LiveDepthCache::default();
    let mut initial = native(0);
    initial.bids = (0..LIVE_DEPTH_MAX_LEVELS)
        .map(|i| PriceLevel {
            price: Decimal::from(30_000 - i),
            quantity: Decimal::ONE,
        })
        .collect();
    initial.asks[0].price = dec!(40_000);
    assert_eq!(
        observe(&mut cache, &initial, 0, 0).unwrap().bids.len(),
        LIVE_DEPTH_MAX_LEVELS
    );
    let mut addition = delta(1, 11, 11, 10);
    addition.bids = vec![PriceLevel {
        price: dec!(35_000),
        quantity: Decimal::ONE,
    }];
    addition.asks.clear();
    let view = observe(&mut cache, &addition, 1, 1).unwrap();
    assert_eq!(view.integrity, DepthBookIntegrity::VerifiedRanges);
    assert_eq!(view.bids.len(), LIVE_DEPTH_MAX_LEVELS);
    assert_eq!(view.bids[0].price, dec!(35_000));
    // Delete the new best level: the hidden, still-retained last level
    // must return without manufacturing a new snapshot or losing the chain.
    let mut removal = delta(2, 12, 12, 11);
    removal.bids = vec![PriceLevel {
        price: dec!(35_000),
        quantity: Decimal::ZERO,
    }];
    removal.asks.clear();
    let view = observe(&mut cache, &removal, 2, 2).unwrap();
    assert_eq!(view.bids.last().unwrap().price, dec!(29_001));
    assert_eq!(view.sequence, 12);
    // Grow to the actual internal hard bound with nonoverlapping prices.
    let mut grow = delta(3, 13, 13, 12);
    grow.bids = (0..(LIVE_DEPTH_MAX_RETAINED_LEVELS - LIVE_DEPTH_MAX_LEVELS))
        .map(|i| PriceLevel {
            price: Decimal::from(29_000 - i),
            quantity: Decimal::ONE,
        })
        .collect();
    grow.asks.clear();
    assert!(observe(&mut cache, &grow, 3, 3).is_some());
    let mut overflow = delta(4, 14, 14, 13);
    overflow.bids = vec![PriceLevel {
        price: dec!(35_000),
        quantity: Decimal::ONE,
    }];
    overflow.asks.clear();
    assert!(observe(&mut cache, &overflow, 4, 4).is_none());
    assert!(cache.observe(&tick("BTCUSDT", 5), at(5), at(5)).is_none());
    assert!(observe(&mut cache, &native(6), 6, 6).is_some());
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

fn fill_remaining_slots(cache: &mut LiveDepthCache, timestamp: i64) {
    for index in 0..MAX_SCOPES - 1 {
        let symbol = format!("FILL{index}USDT");
        assert!(
            observe(
                cache,
                &snapshot(&symbol, Some(AssetClass::Spot), timestamp),
                timestamp,
                timestamp
            )
            .is_some()
        );
    }
    assert_eq!(cache.slots.len(), MAX_SCOPES);
}

#[test]
fn saturated_conflicting_product_fences_only_its_symbol_and_preserves_explicit_chain() {
    let mut cache = LiveDepthCache::default();
    assert!(observe(&mut cache, &native(0), 0, 0).is_some());
    fill_remaining_slots(&mut cache, 0);
    let other = snapshot("BTCUSDT", Some(AssetClass::Perpetual), 100);
    assert!(observe(&mut cache, &other, 100, 100).is_none());
    assert_eq!(cache.slots.len(), MAX_SCOPES);
    assert!(
        cache
            .observe(&tick("BTCUSDT", 101), at(101), at(101))
            .is_none()
    );
    assert!(
        cache
            .observe(&tick("FILL0USDT", 101), at(101), at(101))
            .is_some()
    );
    let book = observe(&mut cache, &delta(102, 11, 11, 10), 102, 102).unwrap();
    assert_eq!(book.asset_class, Some(AssetClass::Spot));
    assert_eq!(book.sequence, 11);
    assert!(
        cache
            .observe(&tick("BTCUSDT", 103), at(103), at(103))
            .is_none()
    );
}

#[test]
fn untracked_fence_survives_original_book_expiry_and_exact_wall_boundary() {
    let mut cache = LiveDepthCache::default();
    observe(&mut cache, &native(0), 0, 0).unwrap();
    fill_remaining_slots(&mut cache, 0);
    let other = snapshot("BTCUSDT", Some(AssetClass::Perpetual), 900);
    assert!(observe(&mut cache, &other, 900, 900).is_none());
    // Original source expires even though its identity fence remains.
    assert!(
        cache
            .observe(&tick("BTCUSDT", 1001), at(1001), at(1001))
            .is_none()
    );
    assert_eq!(cache.slots.len(), 1);
    assert!(observe(&mut cache, &delta(1002, 11, 11, 10), 1002, 1002).is_none());
    let reset = native(1003);
    assert!(observe(&mut cache, &reset, 1003, 1003).is_some());
    assert!(
        cache
            .observe(&tick("BTCUSDT", 1900), at(1900), at(1900))
            .is_none()
    );
    let book = cache.observe(
        &tick("BTCUSDT", 1901),
        at(1901),
        at(1900) + TimeDelta::nanoseconds(1),
    );
    // Decision cannot be ahead of wall, even at the ambiguity boundary.
    assert!(book.is_none());
    assert!(observe(&mut cache, &native(1902), 1902, 1902).is_some());
    assert!(
        cache
            .observe(&tick("BTCUSDT", 1903), at(1903), at(1903))
            .is_some()
    );
}

#[test]
fn untracked_fence_expires_one_nanosecond_after_inclusive_limit() {
    let mut cache = LiveDepthCache::default();
    observe(&mut cache, &native(0), 0, 0).unwrap();
    fill_remaining_slots(&mut cache, 0);
    assert!(
        observe(
            &mut cache,
            &snapshot("BTCUSDT", Some(AssetClass::Perpetual), 900),
            900,
            900
        )
        .is_none()
    );
    assert!(observe(&mut cache, &delta(950, 11, 11, 10), 950, 950).is_some());
    assert!(
        cache
            .observe(&tick("BTCUSDT", 1900), at(1900), at(1900))
            .is_none()
    );
    let after = at(1900) + TimeDelta::nanoseconds(1);
    let book = cache
        .observe(&tick("BTCUSDT", 1900), at(1900), after)
        .unwrap();
    assert_eq!(book.sequence, 11);
    assert_eq!(book.observed_at, at(950));
    assert_eq!(cache.slots.len(), 1);
}

#[test]
fn capacity_fence_rejection_after_slot_frees_still_blocks_matching_symbol() {
    let mut cache = LiveDepthCache::default();
    observe(&mut cache, &native(0), 0, 0).unwrap();
    fill_remaining_slots(&mut cache, 0);
    assert!(
        observe(
            &mut cache,
            &snapshot("EXTRAUSDT", Some(AssetClass::Spot), 900),
            900,
            900
        )
        .is_none()
    );
    observe(&mut cache, &delta(901, 11, 11, 10), 901, 901).unwrap();
    let other = snapshot("BTCUSDT", Some(AssetClass::Perpetual), 900);
    assert!(observe(&mut cache, &other, 1001, 1001).is_none());
    assert_eq!(cache.slots.len(), 1);
    assert!(
        cache
            .observe(&tick("BTCUSDT", 1002), at(1002), at(1002))
            .is_none()
    );
    assert!(observe(&mut cache, &delta(1003, 12, 12, 11), 1003, 1003).is_some());
}

#[test]
fn rejected_unscoped_invalidation_at_capacity_revokes_all_matching_scopes() {
    let mut cache = LiveDepthCache::default();
    observe(&mut cache, &native(0), 0, 0).unwrap();
    let perp = snapshot("BTCUSDT", Some(AssetClass::Perpetual), 0);
    observe(&mut cache, &perp, 0, 0).unwrap();
    for index in 0..MAX_SCOPES - 2 {
        let symbol = format!("FILL{index}USDT");
        observe(
            &mut cache,
            &snapshot(&symbol, Some(AssetClass::Spot), 0),
            0,
            0,
        )
        .unwrap();
    }
    let invalid = invalidate(snapshot("BTCUSDT", None, 1), 1);
    assert!(observe(&mut cache, &invalid, 1, 1).is_none());
    assert_eq!(cache.slots.len(), MAX_SCOPES);
    assert!(cache.observe(&tick("BTCUSDT", 2), at(2), at(2)).is_none());
    assert!(observe(&mut cache, &delta(2, 11, 11, 10), 2, 2).is_none());
    assert!(observe(&mut cache, &native(3), 3, 3).is_some());
    assert!(cache.observe(&tick("BTCUSDT", 4), at(4), at(4)).is_none());
}

#[test]
fn explicit_product_discovery_retires_legacy_without_blocking_same_time_delta() {
    let mut cache = LiveDepthCache::default();
    let legacy = snapshot("BTCUSDT", None, 0);
    observe(&mut cache, &legacy, 0, 0).unwrap();
    // First valid explicit snapshot retires the ambiguous legacy chain.
    assert!(observe(&mut cache, &native(1), 1, 1).is_some());
    assert!(observe(&mut cache, &delta(1, 11, 11, 10), 1, 1).is_some());
    let key = (Venue::Binance, "BTCUSDT".to_string(), None);
    assert!(!cache.slots.get(&key).unwrap().active);
    assert!(cache.observe(&tick("BTCUSDT", 2), at(2), at(2)).is_none());
    assert!(observe(&mut cache, &snapshot("BTCUSDT", None, 3), 3, 3).is_none());
    assert!(!cache.slots.get(&key).unwrap().active);
}

#[test]
fn saturation_retires_legacy_even_if_scoped_snapshot_was_not_admitted() {
    let mut cache = LiveDepthCache::default();
    observe(&mut cache, &snapshot("BTCUSDT", None, 0), 0, 0).unwrap();
    fill_remaining_slots(&mut cache, 0);
    assert!(observe(&mut cache, &native(100), 100, 100).is_none());
    assert!(
        cache
            .observe(&tick("BTCUSDT", 101), at(101), at(101))
            .is_none()
    );
    assert!(observe(&mut cache, &snapshot("BTCUSDT", None, 102), 102, 102).is_none());
    // Once the last conflicting receipt ages out, a new legacy snapshot
    // may be displayed; the old legacy chain was never restored.
    assert!(observe(&mut cache, &snapshot("BTCUSDT", None, 1101), 1101, 1101).is_some());
}

#[test]
fn delayed_conflicting_scope_retains_identity_from_receipt_not_source_time() {
    let mut cache = LiveDepthCache::default();
    observe(&mut cache, &native(0), 0, 0).unwrap();
    let delayed = snapshot("BTCUSDT", Some(AssetClass::Perpetual), 1);
    observe(&mut cache, &delayed, 900, 900).unwrap();
    observe(&mut cache, &delta(901, 11, 11, 10), 901, 901).unwrap();
    // The delayed perpetual book has expired, but the recent product
    // identity still prevents guessing between Spot and perpetual.
    assert!(
        cache
            .observe(&tick("BTCUSDT", 1002), at(1002), at(1002))
            .is_none()
    );
    assert!(observe(&mut cache, &delta(1003, 12, 12, 11), 1003, 1003).is_some());
    assert!(
        cache
            .observe(&tick("BTCUSDT", 1900), at(1900), at(1900))
            .is_none()
    );
    assert!(
        cache
            .observe(&tick("BTCUSDT", 1901), at(1901), at(1901))
            .is_some()
    );
}

#[test]
fn stale_conflicting_receipt_retains_identity_but_never_book() {
    let mut cache = LiveDepthCache::default();
    observe(&mut cache, &native(1000), 1000, 1000).unwrap();
    let stale = snapshot("BTCUSDT", Some(AssetClass::Perpetual), 0);
    assert!(observe(&mut cache, &stale, 1001, 1001).is_none());
    assert!(
        cache
            .observe(&tick("BTCUSDT", 1002), at(1002), at(1002))
            .is_none()
    );
    assert!(observe(&mut cache, &delta(1500, 11, 11, 10), 1500, 1500).is_some());
    assert!(
        cache
            .observe(&tick("BTCUSDT", 2001), at(2001), at(2001))
            .is_none()
    );
    assert!(
        cache
            .observe(&tick("BTCUSDT", 2002), at(2002), at(2002))
            .is_some()
    );
}

#[test]
fn ambiguous_callback_advances_decision_fence_even_without_a_result() {
    let mut cache = LiveDepthCache::default();
    observe(&mut cache, &native(0), 0, 0).unwrap();
    observe(
        &mut cache,
        &snapshot("BTCUSDT", Some(AssetClass::Perpetual), 0),
        0,
        0,
    )
    .unwrap();
    assert!(
        cache
            .observe(&tick("BTCUSDT", 900), at(900), at(900))
            .is_none()
    );
    // Earlier explicit update is a regressed decision, not a new admissible
    // chain just because the earlier callback returned no observation.
    assert!(observe(&mut cache, &delta(901, 11, 11, 10), 899, 901).is_none());
    assert!(observe(&mut cache, &native(902), 902, 902).is_some());
    assert!(
        cache
            .observe(&tick("BTCUSDT", 1001), at(1001), at(1001))
            .is_some()
    );
}

#[test]
fn regressed_ambiguous_callback_revokes_both_scopes_deterministically() {
    let mut cache = LiveDepthCache::default();
    observe(&mut cache, &native(0), 0, 0).unwrap();
    observe(
        &mut cache,
        &snapshot("BTCUSDT", Some(AssetClass::Perpetual), 0),
        0,
        0,
    )
    .unwrap();
    assert!(
        cache
            .observe(&tick("BTCUSDT", 10), at(10), at(10))
            .is_none()
    );
    assert!(cache.observe(&tick("BTCUSDT", 9), at(9), at(11)).is_none());
    assert!(cache.slots.values().all(|s| !s.active));
    assert!(observe(&mut cache, &delta(12, 11, 11, 10), 12, 12).is_none());
    assert!(observe(&mut cache, &native(13), 13, 13).is_some());
}

#[test]
fn repeated_saturated_receipts_refresh_only_same_symbol_fence() {
    let mut cache = LiveDepthCache::default();
    observe(&mut cache, &native(0), 0, 0).unwrap();
    fill_remaining_slots(&mut cache, 0);
    for time in [100, 900] {
        assert!(
            observe(
                &mut cache,
                &snapshot("BTCUSDT", Some(AssetClass::Perpetual), time),
                time,
                time
            )
            .is_none()
        );
    }
    assert!(observe(&mut cache, &delta(901, 11, 11, 10), 901, 901).is_some());
    assert!(
        cache
            .observe(&tick("FILL0USDT", 999), at(999), at(999))
            .is_some()
    );
    assert!(
        cache
            .observe(&tick("BTCUSDT", 1101), at(1101), at(1101))
            .is_none()
    );
    assert!(
        cache
            .observe(&tick("BTCUSDT", 1901), at(1901), at(1901))
            .is_some()
    );
}

#[test]
fn newly_admitted_scope_inherits_recent_global_overflow_without_harming_old_symbols() {
    let mut cache = LiveDepthCache::default();
    observe(&mut cache, &native(0), 0, 0).unwrap();
    fill_remaining_slots(&mut cache, 0);
    let unknown = snapshot("UNKNOWNUSDT", Some(AssetClass::Perpetual), 900);
    assert!(observe(&mut cache, &unknown, 900, 900).is_none());
    assert!(
        cache
            .observe(&tick("BTCUSDT", 901), at(901), at(901))
            .is_some()
    );
    let admitted = snapshot("UNKNOWNUSDT", Some(AssetClass::Spot), 1001);
    assert!(observe(&mut cache, &admitted, 1001, 1001).is_some());
    assert_eq!(cache.slots.len(), 1);
    assert!(
        cache
            .observe(&tick("UNKNOWNUSDT", 1002), at(1002), at(1002))
            .is_none()
    );
    assert!(
        cache
            .observe(&tick("UNKNOWNUSDT", 1900), at(1900), at(1900))
            .is_none()
    );
    let book = cache
        .observe(
            &tick("UNKNOWNUSDT", 1900),
            at(1900),
            at(1900) + TimeDelta::nanoseconds(1),
        )
        .unwrap();
    assert_eq!(book.asset_class, Some(AssetClass::Spot));
}

#[test]
fn new_legacy_scope_cannot_guess_product_during_global_overflow_horizon() {
    let mut cache = LiveDepthCache::default();
    observe(&mut cache, &native(0), 0, 0).unwrap();
    fill_remaining_slots(&mut cache, 0);
    let unknown = snapshot("UNKNOWNUSDT", Some(AssetClass::Perpetual), 900);
    assert!(observe(&mut cache, &unknown, 900, 900).is_none());
    let legacy = snapshot("UNKNOWNUSDT", None, 1001);
    assert!(observe(&mut cache, &legacy, 1001, 1001).is_none());
    assert!(
        cache
            .observe(&tick("UNKNOWNUSDT", 1002), at(1002), at(1002))
            .is_none()
    );
    assert!(observe(&mut cache, &snapshot("UNKNOWNUSDT", None, 1900), 1900, 1900).is_none());
    assert!(observe(&mut cache, &snapshot("UNKNOWNUSDT", None, 1901), 1901, 1901).is_some());
}

mod elapsed {
    use super::*;
    use std::time::Duration;

    fn depth(
        cache: &mut LiveDepthCache,
        update: &DepthUpdate,
        decision: i64,
        wall: i64,
        mono: Instant,
    ) -> Option<DepthBookObservation> {
        cache.observe_with_clocks(
            &MarketEvent::Depth(update.clone()),
            at(decision),
            at(wall),
            mono,
        )
    }

    fn callback(
        cache: &mut LiveDepthCache,
        symbol: &str,
        decision: i64,
        wall: i64,
        mono: Instant,
    ) -> Option<DepthBookObservation> {
        cache.observe_with_clocks(&tick(symbol, decision), at(decision), at(wall), mono)
    }

    #[test]
    fn elapsed_age_boundary_includes_source_lag_and_drops_depth() {
        let mut cache = LiveDepthCache::default();
        let start = Instant::now();
        let book = depth(&mut cache, &native(0), 100, 100, start).unwrap();
        assert_eq!(book.observed_at, at(0));
        let boundary = start + Duration::from_millis(900);
        let retained = callback(&mut cache, "BTCUSDT", 100, 100, boundary).unwrap();
        assert_eq!(retained.observed_at, book.observed_at);
        assert_eq!(retained.sequence, book.sequence);
        assert!(
            callback(
                &mut cache,
                "BTCUSDT",
                100,
                100,
                boundary + Duration::from_nanos(1)
            )
            .is_none()
        );
        assert_eq!(cache.slots.len(), 1);
        assert!(cache.slots.values().all(|slot| !slot.active));
        assert!(
            depth(
                &mut cache,
                &native(0),
                100,
                100,
                boundary + Duration::from_millis(1)
            )
            .is_none()
        );
    }

    #[test]
    fn new_frame_cannot_reset_elapsed_clock_after_expiry() {
        let mut cache = LiveDepthCache::default();
        let start = Instant::now();
        assert!(depth(&mut cache, &native(0), 0, 0, start).is_some());
        let late = start + Duration::from_millis(1100);
        assert!(depth(&mut cache, &delta(1, 11, 11, 10), 1, 1, late).is_none());
        assert!(depth(&mut cache, &native(2), 2, 2, late).is_none());
        assert!(callback(&mut cache, "BTCUSDT", 2, 2, late).is_none());
        assert!(
            depth(
                &mut cache,
                &native(1101),
                1101,
                1101,
                late + Duration::from_millis(1)
            )
            .is_some()
        );
    }

    #[test]
    fn same_timestamp_delta_advances_sequence_but_not_elapsed_age() {
        let mut cache = LiveDepthCache::default();
        let start = Instant::now();
        assert!(depth(&mut cache, &native(0), 0, 0, start).is_some());
        let first = depth(
            &mut cache,
            &delta(0, 11, 11, 10),
            0,
            0,
            start + Duration::from_millis(900),
        )
        .unwrap();
        assert_eq!(first.sequence, 11);
        let boundary = start + Duration::from_millis(1000);
        assert!(depth(&mut cache, &delta(0, 12, 12, 11), 0, 0, boundary).is_some());
        assert!(
            depth(
                &mut cache,
                &delta(0, 13, 13, 12),
                0,
                0,
                boundary + Duration::from_nanos(1)
            )
            .is_none()
        );
        assert!(
            callback(
                &mut cache,
                "BTCUSDT",
                0,
                0,
                boundary + Duration::from_nanos(2)
            )
            .is_none()
        );
    }

    #[test]
    fn wall_forward_jump_is_retained_by_elapsed_projection() {
        let mut cache = LiveDepthCache::default();
        let start = Instant::now();
        assert!(depth(&mut cache, &native(0), 0, 0, start).is_some());
        assert!(
            depth(
                &mut cache,
                &delta(500, 11, 11, 10),
                500,
                500,
                start + Duration::from_millis(1)
            )
            .is_some()
        );
        let limit = start + Duration::from_millis(1001);
        assert!(callback(&mut cache, "BTCUSDT", 500, 500, limit).is_some());
        assert!(
            callback(
                &mut cache,
                "BTCUSDT",
                500,
                500,
                limit + Duration::from_nanos(1)
            )
            .is_none()
        );
    }

    #[test]
    fn elapsed_expiry_cannot_seed_unseen_product_with_delayed_frame() {
        let mut cache = LiveDepthCache::default();
        let start = Instant::now();
        assert!(depth(&mut cache, &native(0), 0, 0, start).is_some());
        let late = start + Duration::from_millis(1200);
        let other = snapshot("ETHUSDT", Some(AssetClass::Perpetual), 10);
        assert!(depth(&mut cache, &other, 10, 10, late).is_none());
        assert!(callback(&mut cache, "BTCUSDT", 10, 10, late).is_none());
        let fresh = snapshot("ETHUSDT", Some(AssetClass::Perpetual), 1201);
        assert!(
            depth(
                &mut cache,
                &fresh,
                1201,
                1201,
                late + Duration::from_millis(1)
            )
            .is_some()
        );
    }

    #[test]
    fn rollback_revokes_known_and_fences_unseen_scopes_at_effective_watermark() {
        let mut cache = LiveDepthCache::default();
        let start = Instant::now();
        assert!(depth(&mut cache, &native(0), 0, 0, start).is_some());
        let other = snapshot("ETHUSDT", Some(AssetClass::Perpetual), 0);
        assert!(depth(&mut cache, &other, 0, 0, start).is_some());
        assert!(
            callback(
                &mut cache,
                "BTCUSDT",
                100,
                100,
                start + Duration::from_millis(500)
            )
            .is_some()
        );
        assert!(
            callback(
                &mut cache,
                "BTCUSDT",
                99,
                99,
                start + Duration::from_millis(501)
            )
            .is_none()
        );
        assert_eq!(cache.recovery_after, Some(at(500)));
        assert!(cache.slots.values().all(|slot| !slot.active));
        let next = start + Duration::from_millis(502);
        assert!(depth(&mut cache, &native(500), 500, 500, next).is_none());
        let unseen = snapshot("SOLUSDT", Some(AssetClass::Spot), 500);
        assert!(depth(&mut cache, &unseen, 500, 500, next).is_none());
        let recovered = snapshot("SOLUSDT", Some(AssetClass::Spot), 501);
        assert!(depth(&mut cache, &recovered, 501, 501, next).is_some());
        assert!(callback(&mut cache, "ETHUSDT", 501, 501, next).is_none());
    }

    #[test]
    fn monotonic_regression_fences_even_when_wall_increases() {
        let mut cache = LiveDepthCache::default();
        let start = Instant::now();
        let first = start + Duration::from_millis(10);
        assert!(depth(&mut cache, &native(0), 0, 0, first).is_some());
        assert!(callback(&mut cache, "BTCUSDT", 1, 1, start).is_none());
        assert!(depth(&mut cache, &native(0), 1, 1, first).is_none());
        assert!(depth(&mut cache, &native(1), 1, 1, first).is_some());
    }

    #[test]
    fn elapsed_expiry_keeps_recent_product_identity_and_ambiguity() {
        let mut cache = LiveDepthCache::default();
        let start = Instant::now();
        assert!(depth(&mut cache, &native(0), 0, 0, start).is_some());
        assert!(
            depth(
                &mut cache,
                &snapshot("BTCUSDT", Some(AssetClass::Perpetual), 0),
                0,
                0,
                start
            )
            .is_some()
        );
        let late = start + Duration::from_millis(1001);
        assert!(callback(&mut cache, "BTCUSDT", 0, 0, late).is_none());
        assert_eq!(cache.slots.len(), 2);
        assert!(cache.slots.values().all(|slot| !slot.active));
        // A fresh source can recover its explicitly selected product,
        // but a product-less callback must not choose between live receipts.
        assert!(depth(&mut cache, &native(500), 500, 500, late).is_some());
        assert!(callback(&mut cache, "BTCUSDT", 500, 500, late).is_none());
        assert!(callback(&mut cache, "BTCUSDT", 1001, 1001, late).is_some());
    }

    #[test]
    fn elapsed_expired_slots_keep_bound_and_fence_unknown_product() {
        let mut cache = LiveDepthCache::default();
        let start = Instant::now();
        assert!(depth(&mut cache, &native(0), 0, 0, start).is_some());
        for n in 1..MAX_SCOPES {
            let other = snapshot(&format!("TOKEN{n}USDT"), Some(AssetClass::Spot), 0);
            assert!(depth(&mut cache, &other, 0, 0, start).is_some());
        }
        let late = start + Duration::from_millis(1100);
        let overflow = snapshot("BTCUSDT", Some(AssetClass::Perpetual), 500);
        assert!(depth(&mut cache, &overflow, 500, 500, late).is_none());
        assert_eq!(cache.slots.len(), MAX_SCOPES);
        assert!(cache.slots.values().all(|slot| !slot.active));
        assert_eq!(cache.new_scope_after, Some(at(1100)));
        // An existing chain may recover without allowing the unknown
        // product to seed after the wall-based capacity becomes available.
        assert!(depth(&mut cache, &native(600), 600, 600, late).is_some());
        assert!(callback(&mut cache, "BTCUSDT", 1001, 1001, late).is_none());
        let old = snapshot("BTCUSDT", Some(AssetClass::Perpetual), 1100);
        assert!(depth(&mut cache, &old, 1100, 1100, late).is_none());
        let fresh = snapshot("BTCUSDT", Some(AssetClass::Perpetual), 1101);
        assert!(depth(&mut cache, &fresh, 1101, 1101, late).is_some());
        assert!(callback(&mut cache, "BTCUSDT", 1101, 1101, late).is_none());
    }

    #[test]
    fn future_decision_fence_uses_elapsed_boundary_not_future_callback() {
        let mut cache = LiveDepthCache::default();
        let start = Instant::now();
        assert!(depth(&mut cache, &native(0), 0, 0, start).is_some());
        let late = start + Duration::from_millis(500);
        assert!(callback(&mut cache, "BTCUSDT", 10000, 100, late).is_none());
        assert_eq!(cache.new_scope_after, Some(at(500)));
        let other = snapshot("ETHUSDT", Some(AssetClass::Spot), 500);
        assert!(depth(&mut cache, &other, 500, 500, late).is_none());
        let fresh = snapshot("ETHUSDT", Some(AssetClass::Spot), 501);
        assert!(depth(&mut cache, &fresh, 501, 501, late).is_some());
        assert!(callback(&mut cache, "BTCUSDT", 501, 501, late).is_none());
    }

    #[test]
    fn invalidation_after_elapsed_expiry_never_recovers_from_delta() {
        let mut cache = LiveDepthCache::default();
        let start = Instant::now();
        assert!(depth(&mut cache, &native(0), 0, 0, start).is_some());
        let late = start + Duration::from_millis(1001);
        assert!(depth(&mut cache, &invalidate(native(100), 100), 100, 100, late).is_none());
        assert!(depth(&mut cache, &delta(101, 11, 11, 10), 101, 101, late).is_none());
        assert!(depth(&mut cache, &native(102), 102, 102, late).is_some());
        assert!(depth(&mut cache, &delta(103, 11, 11, 10), 103, 103, late).is_some());
    }
}
