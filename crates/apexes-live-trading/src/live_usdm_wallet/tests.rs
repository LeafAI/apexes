use super::*;
use std::time::Instant;

trait TestCache {
    fn begin_at(&self, t: Stamp) -> Option<Refresh<'_>>;
    fn observation_at(
        &self,
        i: &Instrument,
        decision: DateTime<Utc>,
        t: Stamp,
    ) -> Option<UsdmWalletObservation>;
}
impl TestCache for LiveUsdmWallet {
    fn begin_at(&self, t: Stamp) -> Option<Refresh<'_>> {
        self.begin(|| t)
    }
    fn observation_at(
        &self,
        i: &Instrument,
        decision: DateTime<Utc>,
        t: Stamp,
    ) -> Option<UsdmWalletObservation> {
        self.observation(i, decision, || t)
    }
}
impl Refresh<'_> {
    fn finish_at(self, snapshot: Option<UsdmWalletSnapshot>, t: Stamp) -> bool {
        self.finish(snapshot, || t)
    }
}
use apexes_core::{AssetClass, MarketType, UsdmWalletBalance, Venue};
use chrono::TimeDelta;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;

fn start() -> Stamp {
    Stamp {
        wall: DateTime::from_timestamp(1_800_000_000, 0).unwrap(),
        mono: Instant::now(),
    }
}
fn at(base: Stamp, ms: i64) -> Stamp {
    Stamp {
        wall: base.wall + TimeDelta::milliseconds(ms),
        mono: base.mono + Duration::from_millis(ms.try_into().unwrap()),
    }
}
fn instrument(base: &str, quote: &str) -> Instrument {
    Instrument::new(
        format!("{base}{quote}"),
        MarketType::Crypto,
        Venue::Binance,
        AssetClass::Perpetual,
        Some(base.into()),
        Some(quote.into()),
        dec!(0.1),
        dec!(0.001),
        Decimal::ONE,
    )
    .unwrap()
}
fn balance(value: Decimal) -> UsdmWalletBalance {
    UsdmWalletBalance {
        wallet: value,
        cross_wallet: value,
        cross_unrealized_pnl: dec!(-1),
        available: value,
        max_withdraw: Decimal::ZERO,
        margin_available: false,
        updated_at: None,
    }
}
fn snapshot(request: Stamp, receipt: Stamp, rows: &[(&str, Decimal)]) -> UsdmWalletSnapshot {
    UsdmWalletSnapshot::new(
        request.wall,
        receipt.wall,
        rows.iter()
            .map(|(asset, amount)| (asset.to_string(), balance(*amount))),
    )
    .unwrap()
}
fn install(cache: &LiveUsdmWallet, t: Stamp, rows: &[(&str, Decimal)]) {
    let end = at(t, 1);
    assert!(
        cache
            .begin_at(t)
            .unwrap()
            .finish_at(Some(snapshot(t, end, rows)), end)
    );
}
fn view(cache: &LiveUsdmWallet, i: &Instrument, t: Stamp) -> Option<UsdmWalletObservation> {
    cache.observation_at(i, t.wall, t)
}

#[test]
fn immutable_scope_requires_all_supported_unique_instruments() {
    let btc = instrument("BTC", "USDT");
    assert!(supported_scope(std::slice::from_ref(&btc)));
    assert!(!supported_scope(&[]));
    assert!(!supported_scope(&[btc.clone(), btc.clone()]));
    let mut spot = btc.clone();
    spot.asset_class = AssetClass::Spot;
    assert!(!supported_scope(&[btc.clone(), spot]));
    let mut wrong = btc.clone();
    wrong.tick_size = Decimal::ZERO;
    assert!(!supported_scope(&[wrong]));
    let rows: Vec<_> = (0..33)
        .map(|n| instrument(&format!("COIN{n}"), "USDT"))
        .collect();
    assert!(supported_scope(&rows[..32]));
    assert!(!supported_scope(&rows));
    assert!(!LiveUsdmWallet::for_scope(&rows).enabled());
    assert!(LiveUsdmWallet::default().begin_at(start()).is_none());
}
#[test]
fn partial_refresh_never_infers_or_carries_forward_missing_quote() {
    let btc = instrument("BTC", "USDT");
    let eth = instrument("ETH", "USDC");
    let cache = LiveUsdmWallet::for_scope(&[btc.clone(), eth.clone()]);
    let t = start();
    install(&cache, t, &[("USDT", dec!(20)), ("USDC", dec!(90))]);
    assert_eq!(
        view(&cache, &btc, at(t, 2)).unwrap().balance().wallet,
        dec!(20)
    );
    assert_eq!(
        view(&cache, &eth, at(t, 2)).unwrap().balance().wallet,
        dec!(90)
    );
    install(&cache, at(t, 1000), &[("USDT", dec!(0))]);
    assert_eq!(
        view(&cache, &btc, at(t, 1002)).unwrap().balance().wallet,
        Decimal::ZERO
    );
    assert!(view(&cache, &eth, at(t, 1002)).is_none());
    assert!(view(&cache, &instrument("ETH", "USDT"), at(t, 1002)).is_none());
}
#[test]
fn multiple_same_quote_observations_are_individually_bound() {
    let btc = instrument("BTC", "USDT");
    let eth = instrument("ETH", "USDT");
    let cache = LiveUsdmWallet::for_scope(&[btc.clone(), eth.clone()]);
    let t = start();
    install(&cache, t, &[("USDT", dec!(-5))]);
    let now = at(t, 2);
    let a = view(&cache, &btc, now).unwrap();
    let b = view(&cache, &eth, now).unwrap();
    assert_eq!(a.balance(), b.balance());
    assert!(!a.matches_at(&eth, now.wall));
    let mut changed = btc.clone();
    changed.lot_size = dec!(0.01);
    assert!(view(&cache, &changed, now).is_none());
}
#[test]
fn new_refresh_withdraws_old_and_single_flight_does_not_cancel_active() {
    let btc = instrument("BTC", "USDT");
    let cache = LiveUsdmWallet::for_scope(std::slice::from_ref(&btc));
    let t = start();
    install(&cache, t, &[("USDT", dec!(20))]);
    let req = cache.begin_at(at(t, 10)).unwrap();
    assert!(view(&cache, &btc, at(t, 11)).is_none());
    assert!(cache.begin_at(at(t, 12)).is_none());
    assert!(req.finish_at(
        Some(snapshot(at(t, 10), at(t, 13), &[("USDT", dec!(50))])),
        at(t, 14)
    ));
    assert_eq!(
        view(&cache, &btc, at(t, 15)).unwrap().balance().wallet,
        dec!(50)
    );
}
#[test]
fn cancelled_or_failed_refresh_revokes_and_frees_ticket() {
    let btc = instrument("BTC", "USDT");
    let cache = LiveUsdmWallet::for_scope(std::slice::from_ref(&btc));
    let t = start();
    install(&cache, t, &[("USDT", dec!(1))]);
    drop(cache.begin_at(at(t, 10)).unwrap());
    assert!(view(&cache, &btc, at(t, 11)).is_none());
    assert!(
        !cache
            .begin_at(at(t, 12))
            .unwrap()
            .finish_at(None, at(t, 13))
    );
    assert!(view(&cache, &btc, at(t, 14)).is_none());
    install(&cache, at(t, 15), &[("USDT", dec!(2))]);
    assert!(view(&cache, &btc, at(t, 17)).is_some());
}
#[test]
fn old_response_cannot_be_reused_after_failure() {
    let btc = instrument("BTC", "USDT");
    let cache = LiveUsdmWallet::for_scope(std::slice::from_ref(&btc));
    let t = start();
    let old = snapshot(t, at(t, 1), &[("USDT", dec!(1))]);
    assert!(
        cache
            .begin_at(t)
            .unwrap()
            .finish_at(Some(old.clone()), at(t, 1))
    );
    assert!(
        !cache
            .begin_at(at(t, 10))
            .unwrap()
            .finish_at(None, at(t, 11))
    );
    assert!(
        !cache
            .begin_at(at(t, 12))
            .unwrap()
            .finish_at(Some(old), at(t, 13))
    );
    assert!(view(&cache, &btc, at(t, 14)).is_none());
}
#[test]
fn exact_dual_clock_expiry_and_causal_decision() {
    let btc = instrument("BTC", "USDT");
    let cache = LiveUsdmWallet::for_scope(std::slice::from_ref(&btc));
    let t = start();
    install(&cache, t, &[("USDT", dec!(1))]);
    let now = at(t, 2);
    assert!(cache.observation_at(&btc, t.wall, now).is_none());
    assert!(cache.observation_at(&btc, at(t, 3).wall, now).is_none());
    assert!(view(&cache, &btc, at(t, 30_000)).is_some());
    let expired = Stamp {
        wall: at(t, 30_000).wall,
        mono: t.mono + MAX_AGE + Duration::from_nanos(1),
    };
    assert!(view(&cache, &btc, expired).is_none());
}
#[test]
fn wall_regression_revokes_and_cannot_resurrect_after_recovery() {
    let btc = instrument("BTC", "USDT");
    let cache = LiveUsdmWallet::for_scope(std::slice::from_ref(&btc));
    let t = start();
    install(&cache, t, &[("USDT", dec!(1))]);
    assert!(view(&cache, &btc, at(t, 10)).is_some());
    let regressed = Stamp {
        wall: at(t, 9).wall,
        mono: at(t, 11).mono,
    };
    assert!(view(&cache, &btc, regressed).is_none());
    assert!(cache.begin_at(regressed).is_none());
    assert!(view(&cache, &btc, at(t, 12)).is_none());
    install(&cache, at(t, 13), &[("USDT", dec!(2))]);
    assert_eq!(
        view(&cache, &btc, at(t, 15)).unwrap().balance().wallet,
        dec!(2)
    );
}
#[test]
fn clock_regression_during_pending_request_revokes_even_if_clock_recovers() {
    let btc = instrument("BTC", "USDT");
    let cache = LiveUsdmWallet::for_scope(std::slice::from_ref(&btc));
    let t = start();
    let req = cache.begin_at(t).unwrap();
    assert!(view(&cache, &btc, at(t, 10)).is_none());
    let regressed = Stamp {
        wall: at(t, 9).wall,
        mono: at(t, 11).mono,
    };
    assert!(view(&cache, &btc, regressed).is_none());
    assert!(!req.finish_at(Some(snapshot(t, at(t, 1), &[("USDT", dec!(1))])), at(t, 12)));
    assert!(view(&cache, &btc, at(t, 13)).is_none());
}
#[test]
fn callback_never_waits_for_cache_lock() {
    let btc = instrument("BTC", "USDT");
    let cache = LiveUsdmWallet::for_scope(std::slice::from_ref(&btc));
    let t = start();
    install(&cache, t, &[("USDT", dec!(1))]);
    let lock = cache.state.lock().unwrap();
    assert!(view(&cache, &btc, at(t, 2)).is_none());
    drop(lock);
    assert!(view(&cache, &btc, at(t, 3)).is_some());
}

fn skewed(t: Stamp, wall_ms: i64, mono_ms: u64) -> Stamp {
    Stamp {
        wall: t.wall + TimeDelta::milliseconds(wall_ms),
        mono: t.mono + Duration::from_millis(mono_ms),
    }
}

#[test]
fn slow_wall_refuses_new_request_with_expired_effective_age() {
    let btc = instrument("BTC", "USDT");
    let cache = LiveUsdmWallet::for_scope(std::slice::from_ref(&btc));
    let t = start();
    install(&cache, t, &[("USDT", dec!(1))]);
    let lagged = skewed(t, 10, 30_011);
    assert!(view(&cache, &btc, lagged).is_none());
    assert!(cache.state.lock().unwrap().projection.is_none());
    let next = skewed(t, 11, 30_012);
    let receipt = skewed(t, 12, 30_013);
    assert!(
        !cache
            .begin_at(next)
            .unwrap()
            .finish_at(Some(snapshot(next, receipt, &[("USDT", dec!(2))])), receipt)
    );
    let recovered = skewed(t, 31_000, 31_000);
    install(&cache, recovered, &[("USDT", dec!(3))]);
    assert_eq!(
        view(&cache, &btc, at(recovered, 2))
            .unwrap()
            .balance()
            .wallet,
        dec!(3)
    );
}

#[test]
fn jump_then_stall_expires_even_when_individual_wall_and_monotonic_ages_fit() {
    let btc = instrument("BTC", "USDT");
    let cache = LiveUsdmWallet::for_scope(std::slice::from_ref(&btc));
    let t = start();
    install(&cache, t, &[("USDT", dec!(1))]);
    let jump = skewed(t, 20_000, 2);
    assert!(view(&cache, &btc, jump).is_some());
    let edge = skewed(t, 20_000, 10_002);
    assert!(view(&cache, &btc, edge).is_some());
    let expired = Stamp {
        mono: edge.mono + Duration::from_nanos(1),
        ..edge
    };
    assert!(view(&cache, &btc, expired).is_none());
    assert!(cache.state.lock().unwrap().projection.is_none());
    assert!(view(&cache, &btc, skewed(t, 20_001, 10_003)).is_none());
}

#[test]
fn rollback_requires_request_strictly_after_effective_boundary_across_quotes() {
    let btc = instrument("BTC", "USDT");
    let eth = instrument("ETH", "USDC");
    let cache = LiveUsdmWallet::for_scope(&[btc.clone(), eth.clone()]);
    let t = start();
    install(&cache, t, &[("USDT", dec!(1)), ("USDC", dec!(2))]);
    assert!(view(&cache, &btc, skewed(t, 10, 10_000)).is_some());
    let pending = cache.begin_at(skewed(t, 11, 10_001)).unwrap();
    assert!(view(&cache, &eth, skewed(t, 9, 10_002)).is_none());
    let boundary = skewed(t, 10_001, 10_003);
    assert!(!pending.finish_at(
        Some(snapshot(boundary, boundary, &[("USDC", dec!(3))])),
        boundary
    ));
    let equal = cache.begin_at(boundary).unwrap();
    assert!(!equal.finish_at(
        Some(snapshot(boundary, boundary, &[("USDC", dec!(4))])),
        boundary
    ));
    assert!(view(&cache, &btc, boundary).is_none());
    assert!(view(&cache, &eth, boundary).is_none());
    let fresh = skewed(t, 10_002, 10_004);
    install(&cache, fresh, &[("USDC", dec!(5))]);
    assert!(view(&cache, &btc, at(fresh, 2)).is_none());
    assert_eq!(
        view(&cache, &eth, at(fresh, 2)).unwrap().balance().wallet,
        dec!(5)
    );
}

#[test]
fn delayed_gateway_dispatch_cannot_hide_effective_ticket_expiry() {
    let btc = instrument("BTC", "USDT");
    let cache = LiveUsdmWallet::for_scope(std::slice::from_ref(&btc));
    let t = start();
    let pending = cache.begin_at(t).unwrap();
    let request = skewed(t, 20_000, 1);
    assert!(view(&cache, &btc, request).is_none());
    let receipt = skewed(t, 20_001, 10_002);
    assert!(!pending.finish_at(
        Some(snapshot(request, receipt, &[("USDT", dec!(7))])),
        receipt
    ));
    assert!(view(&cache, &btc, receipt).is_none());
}

#[test]
fn monotonic_regression_during_pending_request_fences_equal_boundary() {
    let btc = instrument("BTC", "USDT");
    let cache = LiveUsdmWallet::for_scope(std::slice::from_ref(&btc));
    let t = start();
    let pending = cache.begin_at(skewed(t, 1, 10)).unwrap();
    let later = skewed(t, 20, 5);
    assert!(!pending.finish_at(Some(snapshot(later, later, &[("USDT", dec!(1))])), later));
    let equal = skewed(t, 1, 11);
    assert!(
        !cache
            .begin_at(equal)
            .unwrap()
            .finish_at(Some(snapshot(equal, equal, &[("USDT", dec!(2))])), equal)
    );
    let fresh = skewed(t, 2, 12);
    install(&cache, fresh, &[("USDT", dec!(3))]);
    assert_eq!(
        view(&cache, &btc, at(fresh, 2)).unwrap().balance().wallet,
        dec!(3)
    );
}

#[test]
fn future_receipt_is_refused_even_if_projected_clock_has_reached_it() {
    let btc = instrument("BTC", "USDT");
    let cache = LiveUsdmWallet::for_scope(std::slice::from_ref(&btc));
    let t = start();
    let req = cache.begin_at(t).unwrap();
    let receipt = skewed(t, 2_000, 2_000);
    let now = skewed(t, 1_000, 3_000);
    assert!(!req.finish_at(Some(snapshot(t, receipt, &[("USDT", dec!(1))])), now));
    assert!(view(&cache, &btc, now).is_none());
}
