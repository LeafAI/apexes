use super::*;
use apexes_core::{
    AssetClass, MarketType, SpotWalletBalance, Venue, spot_wallet::SPOT_WALLET_MAX_AGE,
};
use chrono::TimeDelta;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;

fn at() -> DateTime<Utc> {
    DateTime::from_timestamp(1_800_000_000, 0).unwrap()
}

fn pair(base: &str, quote: &str) -> Instrument {
    Instrument::new(
        format!("{base}{quote}"),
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

fn balances(free: Decimal) -> SpotWalletBalance {
    SpotWalletBalance {
        free,
        locked: dec!(2),
    }
}

fn snapshot(
    requested: DateTime<Utc>,
    received: DateTime<Utc>,
    assets: &[(&str, Decimal)],
) -> SpotWalletSnapshot {
    SpotWalletSnapshot::new(
        requested,
        received,
        assets
            .iter()
            .map(|(name, value)| (name.to_string(), balances(*value))),
    )
    .unwrap()
}

fn btc_snapshot(time: DateTime<Utc>, free: Decimal) -> SpotWalletSnapshot {
    snapshot(time, time, &[("BTC", free), ("USDT", dec!(100))])
}

fn seed(cache: &LiveWalletCache, instrument: &Instrument) {
    assert!(
        cache
            .begin(std::slice::from_ref(instrument), at())
            .unwrap()
            .finish(Some(btc_snapshot(at(), dec!(1))), at())
    );
}

#[test]
fn missing_observation_is_not_zero_and_only_selected_assets_are_retained() {
    let cache = LiveWalletCache::default();
    let btc = pair("BTC", "USDT");
    let eth = pair("ETH", "USDT");
    assert!(cache.observation(&btc, at(), at()).is_none());
    let evidence = snapshot(
        at(),
        at(),
        &[("BTC", dec!(0)), ("USDT", dec!(100)), ("ETH", dec!(9))],
    );
    assert!(
        cache
            .begin(std::slice::from_ref(&btc), at())
            .unwrap()
            .finish(Some(evidence), at())
    );
    let view = cache.observation(&btc, at(), at()).unwrap();
    assert_eq!(view.base().free, Decimal::ZERO);
    assert_eq!(view.base().locked, dec!(2));
    assert_eq!(view.quote().free, dec!(100));
    assert!(cache.observation(&eth, at(), at()).is_none());
    let state = cache.state.read().unwrap();
    assert_eq!(state.projection.as_ref().unwrap().pairs.len(), 1);
}

#[test]
fn exact_instrument_scope_including_increments_is_required() {
    let cache = LiveWalletCache::default();
    let btc = pair("BTC", "USDT");
    seed(&cache, &btc);
    let mut changed = btc.clone();
    changed.tick_size = dec!(0.02);
    assert!(cache.observation(&changed, at(), at()).is_none());
    let later = at() + TimeDelta::seconds(1);
    let refresh = cache.begin(std::slice::from_ref(&changed), later).unwrap();
    assert!(cache.observation(&btc, later, later).is_none());
    assert!(refresh.finish(Some(btc_snapshot(later, dec!(2))), later));
    assert!(cache.observation(&btc, later, later).is_none());
    assert_eq!(
        cache
            .observation(&changed, later, later)
            .unwrap()
            .base()
            .free,
        dec!(2)
    );
}

#[test]
fn normalized_scope_is_order_independent_and_single_flight() {
    let cache = LiveWalletCache::default();
    let btc = pair("BTC", "USDT");
    let eth = pair("ETH", "USDT");
    let selected = [btc.clone(), eth.clone()];
    let first = cache.begin(&selected, at()).unwrap();
    assert!(cache.begin(&[eth.clone(), btc.clone()], at()).is_none());
    assert!(first.finish(
        Some(snapshot(
            at(),
            at(),
            &[("BTC", dec!(1)), ("ETH", dec!(2)), ("USDT", dec!(100)),]
        )),
        at()
    ));
    let later = at() + TimeDelta::seconds(1);
    let next = cache.begin(&[eth.clone(), btc.clone()], later).unwrap();
    assert!(cache.observation(&btc, later, later).is_some());
    assert!(cache.begin(&selected, later).is_none());
    assert!(next.finish(
        Some(snapshot(
            later,
            later,
            &[("BTC", dec!(3)), ("ETH", dec!(4)), ("USDT", dec!(100)),]
        )),
        later
    ));
    assert_eq!(
        cache.observation(&eth, later, later).unwrap().base().free,
        dec!(4)
    );
}

#[test]
fn conflicting_concurrent_scope_revokes_previous_ticket_without_new_query() {
    let cache = LiveWalletCache::default();
    let btc = pair("BTC", "USDT");
    let eth = pair("ETH", "USDT");
    seed(&cache, &btc);
    let later = at() + TimeDelta::seconds(1);
    let old = cache.begin(std::slice::from_ref(&btc), later).unwrap();
    assert!(cache.observation(&btc, later, later).is_some());
    assert!(cache.begin(std::slice::from_ref(&eth), later).is_none());
    assert!(cache.observation(&btc, later, later).is_none());
    assert!(cache.begin(std::slice::from_ref(&btc), later).is_none());
    assert!(!old.finish(Some(btc_snapshot(later, dec!(3))), later));
    assert!(cache.observation(&btc, later, later).is_none());
    let next = cache.begin(std::slice::from_ref(&eth), later).unwrap();
    assert!(next.finish(
        Some(snapshot(
            later,
            later,
            &[("ETH", dec!(5)), ("USDT", dec!(100)),]
        )),
        later
    ));
    assert!(cache.observation(&btc, later, later).is_none());
    assert_eq!(
        cache.observation(&eth, later, later).unwrap().base().free,
        dec!(5)
    );
}

#[test]
fn dropping_active_refresh_clears_amounts_and_releases_slot() {
    let cache = LiveWalletCache::default();
    let btc = pair("BTC", "USDT");
    seed(&cache, &btc);
    let later = at() + TimeDelta::seconds(1);
    let refresh = cache.begin(std::slice::from_ref(&btc), later).unwrap();
    assert!(cache.observation(&btc, later, later).is_some());
    drop(refresh);
    assert!(cache.observation(&btc, later, later).is_none());
    let next = cache.begin(std::slice::from_ref(&btc), later).unwrap();
    assert!(next.finish(Some(btc_snapshot(later, dec!(4))), later));
    assert_eq!(
        cache.observation(&btc, later, later).unwrap().base().free,
        dec!(4)
    );
}

#[test]
fn cancelled_obsolete_ticket_cannot_restore_old_scope() {
    let cache = LiveWalletCache::default();
    let btc = pair("BTC", "USDT");
    let eth = pair("ETH", "USDT");
    seed(&cache, &btc);
    let later = at() + TimeDelta::seconds(1);
    let refresh = cache.begin(std::slice::from_ref(&btc), later).unwrap();
    assert!(cache.begin(std::slice::from_ref(&eth), later).is_none());
    drop(refresh);
    let next = cache.begin(std::slice::from_ref(&eth), later).unwrap();
    assert!(next.finish(
        Some(snapshot(
            later,
            later,
            &[("ETH", dec!(5)), ("USDT", dec!(100)),]
        )),
        later
    ));
    assert!(cache.observation(&btc, later, later).is_none());
    assert!(cache.observation(&eth, later, later).is_some());
}

#[test]
fn failed_refresh_cannot_reuse_previous_request_timestamp() {
    let cache = LiveWalletCache::default();
    let btc = pair("BTC", "USDT");
    seed(&cache, &btc);
    let later = at() + TimeDelta::seconds(1);
    assert!(
        !cache
            .begin(std::slice::from_ref(&btc), later)
            .unwrap()
            .finish(None, later)
    );
    assert!(cache.observation(&btc, later, later).is_none());
    // Even a backward wall-clock jump and a new scope cannot reset the
    // last accepted account snapshot watermark.
    assert!(cache.begin(&[], at()).is_none());
    assert!(cache.begin(std::slice::from_ref(&btc), at()).is_none());
    assert!(cache.observation(&btc, later, later).is_none());
    let recovered = later + TimeDelta::nanoseconds(1);
    assert!(
        cache
            .begin(std::slice::from_ref(&btc), recovered)
            .unwrap()
            .finish(Some(btc_snapshot(recovered, dec!(3))), recovered)
    );
}

#[test]
fn response_must_have_started_within_this_refresh() {
    let cache = LiveWalletCache::default();
    let btc = pair("BTC", "USDT");
    let later = at() + TimeDelta::seconds(1);
    let old = snapshot(at(), later, &[("BTC", dec!(1)), ("USDT", dec!(100))]);
    assert!(
        !cache
            .begin(std::slice::from_ref(&btc), later)
            .unwrap()
            .finish(Some(old), later)
    );
    assert!(cache.observation(&btc, later, later).is_none());
}

#[test]
fn received_watermark_cannot_move_backwards() {
    let cache = LiveWalletCache::default();
    let btc = pair("BTC", "USDT");
    let received = at() + TimeDelta::seconds(3);
    let first = snapshot(at(), received, &[("BTC", dec!(1)), ("USDT", dec!(100))]);
    assert!(
        cache
            .begin(std::slice::from_ref(&btc), at())
            .unwrap()
            .finish(Some(first), received)
    );
    let later = at() + TimeDelta::seconds(1);
    assert!(cache.begin(std::slice::from_ref(&btc), later).is_none());
    assert!(cache.observation(&btc, received, received).is_none());
}

#[test]
fn partial_wallet_refresh_never_carries_forward_missing_balances() {
    let cache = LiveWalletCache::default();
    let btc = pair("BTC", "USDT");
    let eth = pair("ETH", "USDT");
    let selected = [btc.clone(), eth.clone()];
    assert!(cache.begin(&selected, at()).unwrap().finish(
        Some(snapshot(
            at(),
            at(),
            &[("BTC", dec!(1)), ("ETH", dec!(2)), ("USDT", dec!(100)),]
        )),
        at()
    ));
    let later = at() + TimeDelta::seconds(1);
    assert!(
        cache
            .begin(&selected, later)
            .unwrap()
            .finish(Some(btc_snapshot(later, dec!(3))), later)
    );
    assert_eq!(
        cache.observation(&btc, later, later).unwrap().base().free,
        dec!(3)
    );
    assert!(cache.observation(&eth, later, later).is_none());
    let next = later + TimeDelta::seconds(1);
    assert!(
        !cache
            .begin(&selected, next)
            .unwrap()
            .finish(Some(snapshot(next, next, &[("USDT", dec!(100))])), next)
    );
    assert!(cache.observation(&btc, next, next).is_none());
}

#[test]
fn both_clocks_enforce_exact_causal_boundaries() {
    let cache = LiveWalletCache::default();
    let btc = pair("BTC", "USDT");
    let received = at() + TimeDelta::seconds(5);
    assert!(
        cache
            .begin(std::slice::from_ref(&btc), at())
            .unwrap()
            .finish(
                Some(snapshot(
                    at(),
                    received,
                    &[("BTC", dec!(1)), ("USDT", dec!(100))],
                )),
                received
            )
    );
    let early = received - TimeDelta::nanoseconds(1);
    assert!(cache.observation(&btc, early, received).is_none());
    let bound = at() + SPOT_WALLET_MAX_AGE;
    assert!(cache.observation(&btc, bound, bound).is_some());
    let stale = bound + TimeDelta::nanoseconds(1);
    assert!(cache.observation(&btc, stale, bound).is_none());
    assert!(cache.observation(&btc, bound, stale).is_none());
}

#[test]
fn future_or_expired_response_is_not_published() {
    let cache = LiveWalletCache::default();
    let btc = pair("BTC", "USDT");
    let future = at() + TimeDelta::nanoseconds(1);
    assert!(
        !cache
            .begin(std::slice::from_ref(&btc), at())
            .unwrap()
            .finish(Some(btc_snapshot(future, dec!(1))), at())
    );
    let expired = at() + SPOT_WALLET_MAX_AGE + TimeDelta::nanoseconds(1);
    assert!(
        !cache
            .begin(std::slice::from_ref(&btc), at())
            .unwrap()
            .finish(Some(btc_snapshot(at(), dec!(1))), expired)
    );
    assert!(cache.observation(&btc, at(), at()).is_none());
}

#[test]
fn invalid_scope_revokes_active_request_and_cached_amounts() {
    let cache = LiveWalletCache::default();
    let btc = pair("BTC", "USDT");
    seed(&cache, &btc);
    let later = at() + TimeDelta::seconds(1);
    let old = cache.begin(std::slice::from_ref(&btc), later).unwrap();
    let mut perpetual = btc.clone();
    perpetual.asset_class = AssetClass::Perpetual;
    for bad in [
        vec![],
        vec![btc.clone(), btc.clone()],
        vec![btc.clone(), perpetual],
    ] {
        assert!(cache.begin(&bad, later).is_none());
        assert!(cache.observation(&btc, later, later).is_none());
    }
    assert!(!old.finish(Some(btc_snapshot(later, dec!(2))), later));
}

#[test]
fn scope_capacity_bound_admits_exact_limit_and_refuses_overflow() {
    let cache = LiveWalletCache::default();
    let mut selected: Vec<_> = (0..MAX_SCOPE)
        .map(|index| pair(&format!("T{index}"), "USDT"))
        .collect();
    let current = cache.begin(&selected, at()).unwrap();
    assert_eq!(current.scope().len(), MAX_SCOPE);
    selected.push(pair("EXTRA", "USDT"));
    assert!(cache.begin(&selected, at()).is_none());
    assert!(!current.finish(
        Some(snapshot(
            at(),
            at(),
            &[("T0", dec!(1)), ("USDT", dec!(100))]
        )),
        at()
    ));
    selected.pop();
    assert!(cache.begin(&selected, at()).unwrap().finish(
        Some(snapshot(
            at(),
            at(),
            &[("T0", dec!(1)), ("USDT", dec!(100)),]
        )),
        at()
    ));
    assert!(cache.observation(&selected[0], at(), at()).is_some());
    assert!(cache.observation(&selected[1], at(), at()).is_none());
}

#[test]
fn readers_never_wait_for_writer_and_no_amounts_survive_restart() {
    let cache = LiveWalletCache::default();
    let btc = pair("BTC", "USDT");
    seed(&cache, &btc);
    let writer = cache.state.write().unwrap();
    assert!(cache.observation(&btc, at(), at()).is_none());
    drop(writer);
    assert!(cache.observation(&btc, at(), at()).is_some());
    assert!(
        LiveWalletCache::default()
            .observation(&btc, at(), at())
            .is_none()
    );
}

#[test]
fn ambiguous_asset_split_cannot_attach_to_another_pair() {
    let cache = LiveWalletCache::default();
    let btc = pair("BTC", "USDT");
    let ambiguous = pair("BT", "CUSDT");
    seed(&cache, &btc);
    assert!(cache.observation(&ambiguous, at(), at()).is_none());
    assert!(cache.begin(&[btc.clone(), ambiguous], at()).is_none());
    assert!(cache.observation(&btc, at(), at()).is_none());
}

fn seed_with_clock(
    cache: &LiveWalletCache,
    scope: &[Instrument],
    wall: DateTime<Utc>,
    mono: Instant,
) {
    assert!(
        cache
            .begin_with_clock(scope, || (wall, mono))
            .unwrap()
            .finish_with_clock(
                Some(snapshot(
                    wall,
                    wall,
                    &[("BTC", dec!(1)), ("ETH", dec!(2)), ("USDT", dec!(100))]
                )),
                || (wall, mono)
            )
    );
}

#[test]
fn monotonic_expiry_is_inclusive_and_never_restores_amounts() {
    let cache = LiveWalletCache::default();
    let btc = pair("BTC", "USDT");
    let scope = std::slice::from_ref(&btc);
    let mono = Instant::now();
    seed_with_clock(&cache, scope, at(), mono);
    let wall = at() + TimeDelta::seconds(20);
    let bound = mono + MAX_AGE;
    assert!(
        cache
            .observation_with_clock(&btc, wall, || (wall, bound))
            .is_some()
    );
    assert!(
        cache
            .observation_with_clock(&btc, wall, || (wall, bound + Duration::from_nanos(1)))
            .is_none()
    );
    let state = cache.state.read().unwrap();
    assert!(
        state.projection.is_none(),
        "expired financial amounts must be dropped"
    );
    assert_eq!(state.watermark, Some((at(), at())));
    drop(state);
    let new_wall = wall + TimeDelta::seconds(1);
    assert!(
        cache
            .observation_with_clock(&btc, new_wall, || (
                new_wall,
                bound + Duration::from_secs(1)
            ))
            .is_none()
    );
    let refresh = cache
        .begin_with_clock(scope, || (new_wall, bound + Duration::from_secs(2)))
        .unwrap();
    assert!(
        !refresh.finish_with_clock(Some(btc_snapshot(at(), dec!(99))), || (
            new_wall,
            bound + Duration::from_secs(3)
        ))
    );
    assert!(
        cache
            .observation_with_clock(&btc, new_wall, || (
                new_wall,
                bound + Duration::from_secs(4)
            ))
            .is_none()
    );
}

#[test]
fn wall_rollback_revokes_all_pairs_and_requires_newer_request_after_recovery() {
    let cache = LiveWalletCache::default();
    let btc = pair("BTC", "USDT");
    let eth = pair("ETH", "USDT");
    let scope = [btc.clone(), eth.clone()];
    let mono = Instant::now();
    seed_with_clock(&cache, &scope, at(), mono);
    let before = at() + TimeDelta::seconds(10);
    assert!(
        cache
            .observation_with_clock(&btc, before, || (before, mono + Duration::from_secs(10)))
            .is_some()
    );
    let regressed = before - TimeDelta::nanoseconds(1);
    assert!(
        cache
            .observation_with_clock(&btc, regressed, || (
                regressed,
                mono + Duration::from_secs(11)
            ))
            .is_none()
    );
    assert!(
        cache
            .observation_with_clock(&eth, before, || (before, mono + Duration::from_secs(12)))
            .is_none()
    );
    let equal = cache
        .begin_with_clock(&scope, || (before, mono + Duration::from_secs(13)))
        .unwrap();
    assert!(
        !equal.finish_with_clock(Some(btc_snapshot(before, dec!(2))), || (
            before,
            mono + Duration::from_secs(14)
        ))
    );
    let after = before + TimeDelta::nanoseconds(1);
    let fresh = cache
        .begin_with_clock(&scope, || (after, mono + Duration::from_secs(15)))
        .unwrap();
    assert!(
        fresh.finish_with_clock(Some(btc_snapshot(after, dec!(3))), || (
            after,
            mono + Duration::from_secs(16)
        ))
    );
    assert_eq!(
        cache
            .observation_with_clock(&btc, after, || (after, mono + Duration::from_secs(17)))
            .unwrap()
            .base()
            .free,
        dec!(3)
    );
    assert!(
        cache
            .observation_with_clock(&eth, after, || (after, mono + Duration::from_secs(18)))
            .is_none()
    );
}

#[test]
fn pending_generation_cannot_publish_after_clock_recovers() {
    let cache = LiveWalletCache::default();
    let btc = pair("BTC", "USDT");
    let scope = std::slice::from_ref(&btc);
    let mono = Instant::now();
    seed_with_clock(&cache, scope, at(), mono);
    let before = at() + TimeDelta::seconds(5);
    let pending = cache
        .begin_with_clock(scope, || (before, mono + Duration::from_secs(5)))
        .unwrap();
    assert!(
        cache
            .observation_with_clock(&btc, before, || (before, mono + Duration::from_secs(6)))
            .is_some()
    );
    assert!(
        cache
            .observation_with_clock(&btc, at(), || (at(), mono + Duration::from_secs(7)))
            .is_none()
    );
    let after = before + TimeDelta::seconds(1);
    assert!(
        cache
            .begin_with_clock(scope, || (after, mono + Duration::from_secs(8)))
            .is_none()
    );
    assert!(
        !pending.finish_with_clock(Some(btc_snapshot(after, dec!(4))), || (
            after,
            mono + Duration::from_secs(9)
        ))
    );
    assert!(
        cache
            .observation_with_clock(&btc, after, || (after, mono + Duration::from_secs(10)))
            .is_none()
    );
    let next = after + TimeDelta::seconds(1);
    let fresh = cache
        .begin_with_clock(scope, || (next, mono + Duration::from_secs(11)))
        .unwrap();
    assert!(
        fresh.finish_with_clock(Some(btc_snapshot(next, dec!(5))), || (
            next,
            mono + Duration::from_secs(12)
        ))
    );
    assert_eq!(
        cache
            .observation_with_clock(&btc, next, || (next, mono + Duration::from_secs(13)))
            .unwrap()
            .base()
            .free,
        dec!(5)
    );
}

#[test]
fn monotonic_regression_during_completion_revokes_pending_and_old_projection() {
    let cache = LiveWalletCache::default();
    let btc = pair("BTC", "USDT");
    let scope = std::slice::from_ref(&btc);
    let mono = Instant::now();
    seed_with_clock(&cache, scope, at(), mono + Duration::from_secs(5));
    let later = at() + TimeDelta::seconds(1);
    let pending = cache
        .begin_with_clock(scope, || (later, mono + Duration::from_secs(6)))
        .unwrap();
    assert!(!pending.finish_with_clock(Some(btc_snapshot(later, dec!(9))), || (later, mono)));
    assert!(
        cache
            .observation_with_clock(&btc, later, || (later, mono + Duration::from_secs(7)))
            .is_none()
    );
    assert!(cache.state.read().unwrap().projection.is_none());
}

#[test]
fn total_refresh_age_includes_time_before_gateway_dispatch() {
    let cache = LiveWalletCache::default();
    let btc = pair("BTC", "USDT");
    let scope = std::slice::from_ref(&btc);
    let mono = Instant::now();
    let ticket = cache.begin_with_clock(scope, || (at(), mono)).unwrap();
    let request = at() + TimeDelta::seconds(3);
    let response = request + TimeDelta::seconds(2);
    let evidence = snapshot(request, response, &[("BTC", dec!(1)), ("USDT", dec!(100))]);
    // Wall timestamps are causal but the actual ticket has exceeded its
    // monotonic freshness budget before the result is published.
    assert!(!ticket.finish_with_clock(Some(evidence), || (
        response,
        mono + MAX_AGE + Duration::from_nanos(1)
    )));
    assert!(
        cache
            .observation_with_clock(&btc, response, || (
                response,
                mono + MAX_AGE + Duration::from_secs(1)
            ))
            .is_none()
    );
}

#[test]
fn future_decision_is_unavailable_without_destroying_causal_wallet() {
    let cache = LiveWalletCache::default();
    let btc = pair("BTC", "USDT");
    seed(&cache, &btc);
    let wall = at() + TimeDelta::seconds(1);
    assert!(
        cache
            .observation(&btc, wall + TimeDelta::nanoseconds(1), wall)
            .is_none()
    );
    assert!(
        cache
            .observation(&btc, at() - TimeDelta::nanoseconds(1), wall)
            .is_none()
    );
    assert!(cache.observation(&btc, wall, wall).is_some());
}

#[test]
fn new_scope_cannot_reset_clock_fence_or_reuse_an_old_account_response() {
    let cache = LiveWalletCache::default();
    let btc = pair("BTC", "USDT");
    let eth = pair("ETH", "USDT");
    seed(&cache, &btc);
    let later = at() + TimeDelta::seconds(10);
    assert!(cache.observation(&btc, later, later).is_some());
    assert!(cache.begin(std::slice::from_ref(&eth), at()).is_none());
    assert!(cache.observation(&btc, later, later).is_none());
    let next = cache.begin(std::slice::from_ref(&eth), later).unwrap();
    assert!(!next.finish(
        Some(snapshot(
            later,
            later,
            &[("ETH", dec!(2)), ("USDT", dec!(100))]
        )),
        later
    ));
    let recovered = later + TimeDelta::nanoseconds(1);
    let next = cache.begin(std::slice::from_ref(&eth), recovered).unwrap();
    assert!(next.finish(
        Some(snapshot(
            recovered,
            recovered,
            &[("ETH", dec!(3)), ("USDT", dec!(100))]
        )),
        recovered
    ));
    assert!(cache.observation(&btc, recovered, recovered).is_none());
    assert_eq!(
        cache
            .observation(&eth, recovered, recovered)
            .unwrap()
            .base()
            .free,
        dec!(3)
    );
}

#[test]
fn invalid_increments_refuse_scope_and_clear_prior_projection() {
    let cache = LiveWalletCache::default();
    let btc = pair("BTC", "USDT");
    seed(&cache, &btc);
    let invalid = Instrument {
        tick_size: Decimal::ZERO,
        ..btc.clone()
    };
    assert!(cache.begin(&[invalid], at()).is_none());
    assert!(cache.observation(&btc, at(), at()).is_none());
    let invalid = Instrument {
        lot_size: dec!(-1),
        ..btc.clone()
    };
    assert!(cache.begin(&[invalid], at()).is_none());
    assert!(cache.observation(&btc, at(), at()).is_none());
}

#[test]
fn clock_is_sampled_only_after_successful_nonblocking_lock() {
    let cache = LiveWalletCache::default();
    let btc = pair("BTC", "USDT");
    seed(&cache, &btc);
    let writer = cache.state.write().unwrap();
    assert!(
        cache
            .observation_with_clock(&btc, at(), || panic!("must not sample while locked"))
            .is_none()
    );
    drop(writer);
    assert!(cache.observation(&btc, at(), at()).is_some());
}

#[test]
fn scope_replacement_cannot_reset_effective_wallet_age() {
    let btc = pair("BTC", "USDT");
    let eth = pair("ETH", "USDT");
    let mono = Instant::now();
    for cleared in [vec![], vec![btc.clone(), btc.clone()]] {
        let cache = LiveWalletCache::default();
        seed_with_clock(&cache, std::slice::from_ref(&btc), at(), mono);
        let lagged = at() + TimeDelta::milliseconds(1);
        let m = mono + Duration::from_secs(31);
        assert!(cache.begin_with_clock(&cleared, || (lagged, m)).is_none());
        assert!(cache.state.read().unwrap().projection.is_none());
        let ticket = cache
            .begin_with_clock(std::slice::from_ref(&eth), || (lagged, m))
            .unwrap();
        assert!(!ticket.finish_with_clock(
            Some(snapshot(
                lagged,
                lagged,
                &[("ETH", dec!(2)), ("USDT", dec!(100))]
            )),
            || (lagged, m)
        ));
        assert!(
            cache
                .observation_with_clock(&eth, lagged, || (lagged, m))
                .is_none()
        );
        let recovered = at() + TimeDelta::seconds(32);
        let m = mono + Duration::from_secs(32);
        let ticket = cache
            .begin_with_clock(std::slice::from_ref(&eth), || (recovered, m))
            .unwrap();
        assert!(ticket.finish_with_clock(
            Some(snapshot(
                recovered,
                recovered,
                &[("ETH", dec!(3)), ("USDT", dec!(100))]
            )),
            || (recovered, m)
        ));
        assert_eq!(
            cache
                .observation_with_clock(&eth, recovered, || (recovered, m))
                .unwrap()
                .base()
                .free,
            dec!(3)
        );
        assert!(
            cache
                .observation_with_clock(&btc, recovered, || (recovered, m))
                .is_none()
        );
    }
}

#[test]
fn jump_then_stall_retires_projection_at_inclusive_effective_boundary() {
    let cache = LiveWalletCache::default();
    let btc = pair("BTC", "USDT");
    let mono = Instant::now();
    seed_with_clock(&cache, std::slice::from_ref(&btc), at(), mono);
    let wall = at() + TimeDelta::seconds(20);
    let first = mono + Duration::from_secs(1);
    assert!(
        cache
            .observation_with_clock(&btc, wall, || (wall, first))
            .is_some()
    );
    let edge = first + Duration::from_secs(10);
    assert!(
        cache
            .observation_with_clock(&btc, wall, || (wall, edge))
            .is_some()
    );
    assert!(
        cache
            .observation_with_clock(&btc, wall, || (wall, edge + Duration::from_nanos(1)))
            .is_none()
    );
    let state = cache.state.read().unwrap();
    assert!(state.projection.is_none());
    assert_eq!(state.watermark, Some((at(), at())));
}

#[test]
fn delayed_dispatch_does_not_restart_effective_request_budget() {
    let cache = LiveWalletCache::default();
    let btc = pair("BTC", "USDT");
    let mono = Instant::now();
    let ticket = cache
        .begin_with_clock(std::slice::from_ref(&btc), || (at(), mono))
        .unwrap();
    let request = at() + TimeDelta::seconds(20);
    assert!(
        cache
            .observation_with_clock(&btc, request, || (request, mono + Duration::from_secs(1)))
            .is_none()
    );
    let received = request + TimeDelta::milliseconds(1);
    assert!(!ticket.finish_with_clock(
        Some(snapshot(
            request,
            received,
            &[("BTC", dec!(2)), ("USDT", dec!(100))]
        )),
        || (
            received,
            mono + Duration::from_secs(11) + Duration::from_nanos(1)
        )
    ));
    assert!(cache.state.read().unwrap().projection.is_none());
}

#[test]
fn rollback_boundary_tracks_projected_clock_not_stalled_wall() {
    let cache = LiveWalletCache::default();
    let btc = pair("BTC", "USDT");
    let eth = pair("ETH", "USDT");
    let mono = Instant::now();
    seed_with_clock(&cache, std::slice::from_ref(&btc), at(), mono);
    let lagged = at() + TimeDelta::seconds(1);
    assert!(
        cache
            .observation_with_clock(&btc, lagged, || (lagged, mono + Duration::from_secs(10)))
            .is_some()
    );
    let pending = cache
        .begin_with_clock(std::slice::from_ref(&btc), || {
            (lagged, mono + Duration::from_secs(11))
        })
        .unwrap();
    assert!(
        cache
            .observation_with_clock(&btc, at(), || (at(), mono + Duration::from_secs(12)))
            .is_none()
    );
    let boundary = at() + TimeDelta::seconds(11);
    let m = mono + Duration::from_secs(13);
    assert!(!pending.finish_with_clock(Some(btc_snapshot(boundary, dec!(9))), || (boundary, m)));
    let next = cache
        .begin_with_clock(std::slice::from_ref(&eth), || (boundary, m))
        .unwrap();
    assert!(!next.finish_with_clock(
        Some(snapshot(
            boundary,
            boundary,
            &[("ETH", dec!(7)), ("USDT", dec!(100))]
        )),
        || (boundary, m)
    ));
    let after = boundary + TimeDelta::nanoseconds(1);
    let next = cache
        .begin_with_clock(std::slice::from_ref(&eth), || (after, m))
        .unwrap();
    assert!(next.finish_with_clock(
        Some(snapshot(
            after,
            after,
            &[("ETH", dec!(8)), ("USDT", dec!(100))]
        )),
        || (after, m)
    ));
    assert_eq!(
        cache
            .observation_with_clock(&eth, after, || (after, m))
            .unwrap()
            .base()
            .free,
        dec!(8)
    );
    assert!(
        cache
            .observation_with_clock(&btc, after, || (after, m))
            .is_none()
    );
}

#[test]
fn projected_time_does_not_authorize_future_response_or_decision() {
    let cache = LiveWalletCache::default();
    let btc = pair("BTC", "USDT");
    let mono = Instant::now();
    let ticket = cache
        .begin_with_clock(std::slice::from_ref(&btc), || (at(), mono))
        .unwrap();
    let wall = at() + TimeDelta::seconds(1);
    let future = at() + TimeDelta::seconds(2);
    let m = mono + Duration::from_secs(3);
    assert!(!ticket.finish_with_clock(
        Some(snapshot(
            at(),
            future,
            &[("BTC", dec!(1)), ("USDT", dec!(100))]
        )),
        || (wall, m)
    ));
    let next = cache
        .begin_with_clock(std::slice::from_ref(&btc), || (wall, m))
        .unwrap();
    assert!(next.finish_with_clock(Some(btc_snapshot(wall, dec!(2))), || (wall, m)));
    assert!(
        cache
            .observation_with_clock(&btc, future, || (wall, m))
            .is_none()
    );
    assert!(
        cache
            .observation_with_clock(&btc, wall, || (wall, m))
            .is_some()
    );
}

#[test]
fn exact_totals_are_immutable_across_cache_projection_and_failed_refresh() {
    let cache = LiveWalletCache::default();
    let btc = pair("BTC", "USDT");
    let eth = pair("ETH", "USDT");
    let scope = [btc.clone(), eth.clone()];
    let now = at();
    let snapshot = SpotWalletSnapshot::new(
        now,
        now,
        [
            (
                "BTC".into(),
                SpotWalletBalance {
                    free: dec!(0),
                    locked: dec!(0.125),
                },
            ),
            (
                "ETH".into(),
                SpotWalletBalance {
                    free: dec!(1),
                    locked: Decimal::new(1, 28),
                },
            ),
            (
                "USDT".into(),
                SpotWalletBalance {
                    free: dec!(7922816251426433759354395033.5),
                    locked: dec!(0.5),
                },
            ),
        ],
    )
    .unwrap();
    assert!(
        cache
            .begin(&scope, now)
            .unwrap()
            .finish(Some(snapshot), now)
    );
    let btc_view = cache.observation(&btc, now, now).unwrap();
    let eth_view = cache.observation(&eth, now, now).unwrap();
    assert_eq!(btc_view.base().total(), Some(dec!(0.125)));
    assert_eq!(
        eth_view.base().total(),
        Some(dec!(1.0000000000000000000000000001))
    );
    assert_eq!(btc_view.quote(), eth_view.quote());
    assert_eq!(
        btc_view.quote().total(),
        Some(dec!(7922816251426433759354395034))
    );
    let mut detached = btc_view.quote();
    detached.free = Decimal::ZERO;
    assert_eq!(detached.total(), Some(dec!(0.5)));
    assert_eq!(cache.observation(&btc, now, now).unwrap(), btc_view);
    let later = now + TimeDelta::seconds(1);
    let invalid = SpotWalletSnapshot::new(
        later,
        later,
        [
            ("BTC".into(), balances(dec!(1))),
            (
                "USDT".into(),
                SpotWalletBalance {
                    free: dec!(10),
                    locked: Decimal::new(1, 28),
                },
            ),
        ],
    );
    assert!(invalid.is_none());
    assert!(!cache.begin(&scope, later).unwrap().finish(invalid, later));
    // A failed refresh revokes the previous projection for both pairs.
    assert!(cache.observation(&btc, later, later).is_none());
    assert!(cache.observation(&eth, later, later).is_none());
    assert!(
        cache
            .observation(
                &btc,
                now + SPOT_WALLET_MAX_AGE + TimeDelta::nanoseconds(1),
                now + SPOT_WALLET_MAX_AGE + TimeDelta::nanoseconds(1)
            )
            .is_none()
    );
}
