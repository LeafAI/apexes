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
    assert_eq!(view.base.free, Decimal::ZERO);
    assert_eq!(view.base.locked, dec!(2));
    assert_eq!(view.quote.free, dec!(100));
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
        cache.observation(&changed, later, later).unwrap().base.free,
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
        cache.observation(&eth, later, later).unwrap().base.free,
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
        cache.observation(&eth, later, later).unwrap().base.free,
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
        cache.observation(&btc, later, later).unwrap().base.free,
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
    assert!(
        !cache
            .begin(std::slice::from_ref(&btc), at())
            .unwrap()
            .finish(Some(btc_snapshot(at(), dec!(1))), later)
    );
    assert!(cache.observation(&btc, later, later).is_none());
    assert!(
        cache
            .begin(std::slice::from_ref(&btc), later)
            .unwrap()
            .finish(Some(btc_snapshot(later, dec!(3))), later)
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
    assert!(
        !cache
            .begin(std::slice::from_ref(&btc), later)
            .unwrap()
            .finish(Some(btc_snapshot(later, dec!(2))), received)
    );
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
        cache.observation(&btc, later, later).unwrap().base.free,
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
    assert!(cache.observation(&btc, received, early).is_none());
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
