use super::*;
use apexes_core::{MarketType, SpotFeeSchedule, Venue};
use chrono::TimeDelta;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;

fn at() -> DateTime<Utc> {
    DateTime::from_timestamp(1_800_000_000, 0).unwrap()
}

fn instrument(symbol: &str, asset_class: AssetClass) -> Instrument {
    Instrument::new(
        symbol,
        MarketType::Crypto,
        Venue::Binance,
        asset_class,
        Some(symbol.strip_suffix("USDT").unwrap().into()),
        Some("USDT".into()),
        dec!(0.01),
        dec!(0.001),
        Decimal::ONE,
    )
    .unwrap()
}

fn spot() -> Instrument {
    instrument("BTCUSDT", AssetClass::Spot)
}

fn spot_cost(
    instrument: &Instrument,
    observed_at: DateTime<Utc>,
    rate: Decimal,
) -> CostObservation {
    CostObservation::from_live_spot_fee_schedule(
        instrument,
        &SpotFeeSchedule {
            symbol: instrument.symbol.clone(),
            maker_rate: rate,
            taker_rate: rate,
            discounted_maker_rate: rate,
            discounted_taker_rate: rate,
            discount_asset: None,
            observed_at,
        },
    )
    .unwrap()
}

fn futures_cost(instrument: &Instrument, observed_at: DateTime<Utc>) -> CostObservation {
    CostObservation::from_live_futures_fee_schedule(
        instrument,
        &FuturesFeeSchedule {
            symbol: instrument.symbol.clone(),
            maker_rate: dec!(0.0002),
            taker_rate: dec!(0.0004),
            observed_at,
        },
    )
    .unwrap()
}

fn success(
    instrument: &Instrument,
    cost: CostObservation,
) -> (String, Result<CostObservation, String>) {
    (instrument.symbol.clone(), Ok(cost))
}

fn failure(instrument: &Instrument) -> (String, Result<CostObservation, String>) {
    (instrument.symbol.clone(), Err("gateway refused".into()))
}

fn seed(cache: &LiveFeeCache, instrument: &Instrument) -> CostObservation {
    let cost = spot_cost(instrument, at(), dec!(0.001));
    assert_eq!(
        cache
            .begin(std::slice::from_ref(instrument))
            .unwrap()
            .finish(vec![success(instrument, cost.clone())], at()),
        1
    );
    cost
}

#[test]
fn absent_scope_is_not_zero_and_refresh_is_exactly_scoped() {
    let cache = LiveFeeCache::default();
    let i = spot();
    assert!(cache.observation(&i, at()).is_none());
    let cost = seed(&cache, &i);
    assert_eq!(cache.observation(&i, at()), Some(cost));
    let mut modified = i.clone();
    modified.tick_size = dec!(0.02);
    assert!(cache.observation(&modified, at()).is_none());
    let refresh = cache.begin(&[modified.clone()]).unwrap();
    assert!(cache.observation(&i, at()).is_none());
    assert!(cache.observation(&modified, at()).is_none());
    assert_eq!(
        refresh.finish(
            vec![success(&modified, spot_cost(&modified, at(), dec!(0.002)))],
            at(),
        ),
        1
    );
    assert!(cache.observation(&modified, at()).is_some());
}

#[test]
fn freshest_result_is_visible_and_previous_generation_cannot_restore_it() {
    let cache = LiveFeeCache::default();
    let i = spot();
    let first = cache.begin(std::slice::from_ref(&i)).unwrap();
    let second = cache.begin(std::slice::from_ref(&i)).unwrap();
    let later = at() + TimeDelta::seconds(1);
    let newer = spot_cost(&i, later, dec!(0.002));
    assert_eq!(second.finish(vec![success(&i, newer.clone())], later), 1);
    assert_eq!(
        first.finish(vec![success(&i, spot_cost(&i, at(), dec!(0.001)))], later),
        0
    );
    assert_eq!(cache.observation(&i, later), Some(newer));
}

#[test]
fn older_cancellation_does_not_clear_newer_publication() {
    let cache = LiveFeeCache::default();
    let i = spot();
    let first = cache.begin(std::slice::from_ref(&i)).unwrap();
    let second = cache.begin(std::slice::from_ref(&i)).unwrap();
    let newer = spot_cost(&i, at(), dec!(0.002));
    assert_eq!(second.finish(vec![success(&i, newer.clone())], at()), 1);
    drop(first);
    assert_eq!(cache.observation(&i, at()), Some(newer));
}

#[test]
fn newer_failure_cannot_be_overwritten_by_older_success() {
    let cache = LiveFeeCache::default();
    let i = spot();
    seed(&cache, &i);
    let first = cache.begin(std::slice::from_ref(&i)).unwrap();
    let second = cache.begin(std::slice::from_ref(&i)).unwrap();
    assert!(cache.observation(&i, at()).is_some());
    assert_eq!(second.finish(vec![failure(&i)], at()), 0);
    let later = at() + TimeDelta::seconds(1);
    assert_eq!(
        first.finish(vec![success(&i, spot_cost(&i, later, dec!(0.002)))], later),
        0
    );
    assert!(cache.observation(&i, later).is_none());
}

#[test]
fn active_cancellation_invalidates_evidence_but_retains_watermark() {
    let cache = LiveFeeCache::default();
    let i = spot();
    let old = seed(&cache, &i);
    let refresh = cache.begin(std::slice::from_ref(&i)).unwrap();
    assert_eq!(cache.observation(&i, at()), Some(old.clone()));
    drop(refresh);
    assert!(cache.observation(&i, at()).is_none());
    assert_eq!(
        cache
            .begin(std::slice::from_ref(&i))
            .unwrap()
            .finish(vec![success(&i, old)], at()),
        0
    );
    let later = at() + TimeDelta::seconds(1);
    let fresh = spot_cost(&i, later, dec!(0.002));
    assert_eq!(
        cache
            .begin(std::slice::from_ref(&i))
            .unwrap()
            .finish(vec![success(&i, fresh.clone())], later),
        1
    );
    assert_eq!(cache.observation(&i, later), Some(fresh));
}

#[test]
fn partial_refresh_replaces_successes_and_removes_refused_or_missing_slots() {
    let cache = LiveFeeCache::default();
    let instruments = [
        spot(),
        instrument("ETHUSDT", AssetClass::Spot),
        instrument("SOLUSDT", AssetClass::Spot),
    ];
    let initial = instruments
        .iter()
        .map(|i| success(i, spot_cost(i, at(), dec!(0.001))))
        .collect();
    assert_eq!(cache.begin(&instruments).unwrap().finish(initial, at()), 3);
    let later = at() + TimeDelta::seconds(1);
    let fresh = spot_cost(&instruments[0], later, dec!(0.002));
    assert_eq!(
        cache.begin(&instruments).unwrap().finish(
            vec![
                success(&instruments[0], fresh.clone()),
                failure(&instruments[1])
            ],
            later,
        ),
        1
    );
    assert_eq!(cache.observation(&instruments[0], later), Some(fresh));
    assert!(cache.observation(&instruments[1], later).is_none());
    assert!(cache.observation(&instruments[2], later).is_none());
}

#[test]
fn older_observation_refuses_and_same_timestamp_conflict_is_not_rehabilitated() {
    let cache = LiveFeeCache::default();
    let i = spot();
    let old = seed(&cache, &i);
    let prior = spot_cost(&i, at() - TimeDelta::seconds(1), dec!(0.001));
    assert_eq!(
        cache
            .begin(std::slice::from_ref(&i))
            .unwrap()
            .finish(vec![success(&i, prior)], at()),
        0
    );
    assert!(cache.observation(&i, at()).is_none());
    let later = at() + TimeDelta::seconds(1);
    let fresh = spot_cost(&i, later, dec!(0.002));
    for cost in [fresh.clone(), fresh.clone()] {
        assert_eq!(
            cache
                .begin(std::slice::from_ref(&i))
                .unwrap()
                .finish(vec![success(&i, cost)], later),
            1
        );
    }
    let conflicting = spot_cost(&i, later, dec!(0.003));
    assert_eq!(
        cache
            .begin(std::slice::from_ref(&i))
            .unwrap()
            .finish(vec![success(&i, conflicting)], later),
        0
    );
    for cost in [old, fresh] {
        assert_eq!(
            cache
                .begin(std::slice::from_ref(&i))
                .unwrap()
                .finish(vec![success(&i, cost)], later),
            0
        );
        assert!(cache.observation(&i, later).is_none());
    }
}

#[test]
fn future_or_expired_observations_refuse_even_when_authenticated() {
    let cache = LiveFeeCache::default();
    let i = spot();
    for time in [
        at() + TimeDelta::nanoseconds(1),
        at() - CostObservation::LIVE_FEE_MAX_AGE - TimeDelta::nanoseconds(1),
    ] {
        assert_eq!(
            cache
                .begin(std::slice::from_ref(&i))
                .unwrap()
                .finish(vec![success(&i, spot_cost(&i, time, dec!(0.001)))], at()),
            0
        );
    }
    let fresh = seed(&cache, &i);
    assert_eq!(
        cache.observation(&i, at() + CostObservation::LIVE_FEE_MAX_AGE),
        Some(fresh)
    );
    assert!(
        cache
            .observation(
                &i,
                at() + CostObservation::LIVE_FEE_MAX_AGE + TimeDelta::nanoseconds(1)
            )
            .is_none()
    );
}

#[test]
fn zero_rates_are_evidence_not_absence() {
    let cache = LiveFeeCache::default();
    let i = spot();
    let zero = spot_cost(&i, at(), Decimal::ZERO);
    assert_eq!(
        cache
            .begin(std::slice::from_ref(&i))
            .unwrap()
            .finish(vec![success(&i, zero.clone())], at()),
        1
    );
    assert_eq!(cache.observation(&i, at()), Some(zero));
}

#[test]
fn mixed_product_symbol_refuses_and_does_not_reappear_from_old_ticket() {
    let cache = LiveFeeCache::default();
    let spot = spot();
    let perpetual = instrument("BTCUSDT", AssetClass::Perpetual);
    let cost = seed(&cache, &spot);
    let old = cache.begin(std::slice::from_ref(&spot)).unwrap();
    let ambiguous = cache.begin(&[spot.clone(), perpetual.clone()]).unwrap();
    assert!(ambiguous.scope().is_empty());
    assert_eq!(ambiguous.finish(vec![], at()), 0);
    assert_eq!(old.finish(vec![success(&spot, cost)], at()), 0);
    assert!(cache.observation(&spot, at()).is_none());
    assert_eq!(
        cache
            .begin(std::slice::from_ref(&perpetual))
            .unwrap()
            .finish(
                vec![success(&perpetual, futures_cost(&perpetual, at()))],
                at()
            ),
        1
    );
    assert!(cache.observation(&spot, at()).is_none());
    assert_eq!(
        cache.observation(&perpetual, at()).unwrap().taker_fee_bps(),
        dec!(4)
    );
}

#[test]
fn frozen_wrong_instrument_and_duplicate_results_are_not_admitted() {
    let cache = LiveFeeCache::default();
    let i = spot();
    let other = instrument("ETHUSDT", AssetClass::Spot);
    let fake = CostObservation::from_frozen_rates(&i, dec!(1), dec!(2)).unwrap();
    for cost in [fake, spot_cost(&other, at(), dec!(0.001))] {
        assert_eq!(
            cache
                .begin(std::slice::from_ref(&i))
                .unwrap()
                .finish(vec![success(&i, cost)], at()),
            0
        );
    }
    let cost = spot_cost(&i, at(), dec!(0.001));
    assert_eq!(
        cache
            .begin(std::slice::from_ref(&i))
            .unwrap()
            .finish(vec![success(&i, cost.clone()), success(&i, cost)], at()),
        0
    );
    assert!(cache.observation(&i, at()).is_none());
}

#[test]
fn oversized_scope_invalidates_previous_generation_and_exact_limit_works() {
    let cache = LiveFeeCache::default();
    let i = spot();
    let old = seed(&cache, &i);
    let active = cache.begin(std::slice::from_ref(&i)).unwrap();
    let mut scope = vec![i.clone()];
    for index in 1..=MAX_SYMBOLS {
        scope.push(instrument(&format!("TOKEN{index}USDT"), AssetClass::Spot));
    }
    assert!(cache.begin(&scope).is_none());
    assert_eq!(active.finish(vec![success(&i, old)], at()), 0);
    assert!(cache.observation(&i, at()).is_none());
    scope.pop();
    let refresh = cache.begin(&scope).unwrap();
    assert_eq!(refresh.scope().len(), MAX_SYMBOLS);
    let results = scope
        .iter()
        .map(|i| success(i, spot_cost(i, at(), dec!(0.001))))
        .collect();
    assert_eq!(refresh.finish(results, at()), MAX_SYMBOLS);
}

#[test]
fn unsupported_duplicate_also_invalidates_scope() {
    let cache = LiveFeeCache::default();
    let i = spot();
    seed(&cache, &i);
    let mut unsupported = i.clone();
    unsupported.venue = Venue::Okx;
    let refresh = cache.begin(&[i.clone(), unsupported]).unwrap();
    assert!(refresh.scope().is_empty());
    assert_eq!(refresh.finish(vec![], at()), 0);
    assert!(cache.observation(&i, at()).is_none());
}

#[test]
fn readers_never_wait_behind_cache_writer() {
    let cache = LiveFeeCache::default();
    let i = spot();
    seed(&cache, &i);
    let writer = cache.state.write().unwrap();
    assert!(cache.observation(&i, at()).is_none());
    drop(writer);
    assert!(cache.observation(&i, at()).is_some());
}

#[test]
fn detached_observation_cannot_cross_changed_instrument_metadata() {
    let original = spot();
    let cost = spot_cost(&original, at(), dec!(0.001));
    for modified in [
        Instrument {
            tick_size: dec!(0.02),
            ..original.clone()
        },
        Instrument {
            lot_size: dec!(0.002),
            ..original.clone()
        },
    ] {
        let cache = LiveFeeCache::default();
        assert!(!cost.matches_instrument(&modified));
        assert_eq!(
            cache
                .begin(std::slice::from_ref(&modified))
                .unwrap()
                .finish(vec![success(&modified, cost.clone())], at()),
            0
        );
        assert!(cache.observation(&modified, at()).is_none());
        let actual = spot_cost(&modified, at(), dec!(0.002));
        assert_eq!(
            cache
                .begin(std::slice::from_ref(&modified))
                .unwrap()
                .finish(vec![success(&modified, actual.clone())], at()),
            1
        );
        assert_eq!(cache.observation(&modified, at()), Some(actual));
    }
}

#[test]
fn wall_rollback_revokes_all_products_and_fences_pending_generation() {
    let cache = LiveFeeCache::default();
    let spot = spot();
    let futures = instrument("ETHUSDT", AssetClass::Perpetual);
    let scope = [spot.clone(), futures.clone()];
    let mono = Instant::now();
    let later = at() + TimeDelta::seconds(10);
    let original = spot_cost(&spot, at(), dec!(0.001));
    assert_eq!(
        cache.begin(&scope).unwrap().finish_with_clock(
            vec![
                success(&spot, original.clone()),
                success(&futures, futures_cost(&futures, at()))
            ],
            || (at(), mono)
        ),
        2
    );
    let pending = cache.begin(&scope).unwrap();
    assert!(
        cache
            .observation_with_clock(&spot, || (later, mono + std::time::Duration::from_secs(10)))
            .is_some()
    );
    assert!(
        cache
            .observation_with_clock(&spot, || (at(), mono + std::time::Duration::from_secs(11)))
            .is_none()
    );
    assert!(
        cache
            .observation_with_clock(&futures, || (
                later,
                mono + std::time::Duration::from_secs(12)
            ))
            .is_none()
    );
    let after = later + TimeDelta::seconds(1);
    assert_eq!(
        pending.finish_with_clock(
            vec![success(&spot, spot_cost(&spot, after, dec!(0.002)))],
            || (after, mono + std::time::Duration::from_secs(13))
        ),
        0
    );
    assert_eq!(
        cache.begin(&scope).unwrap().finish_with_clock(
            vec![
                success(&spot, original),
                success(&futures, futures_cost(&futures, later))
            ],
            || (after, mono + std::time::Duration::from_secs(14))
        ),
        0
    );
    let fresh = spot_cost(&spot, after, dec!(0.003));
    assert_eq!(
        cache
            .begin(&scope)
            .unwrap()
            .finish_with_clock(vec![success(&spot, fresh.clone())], || (
                after,
                mono + std::time::Duration::from_secs(15)
            )),
        1
    );
    assert_eq!(
        cache.observation_with_clock(&spot, || (after, mono + std::time::Duration::from_secs(16))),
        Some(fresh)
    );
}

#[test]
fn monotonic_expiry_counts_age_at_admission_and_identical_repeat_never_refreshes() {
    let cache = LiveFeeCache::default();
    let i = spot();
    let mono = Instant::now();
    let cost = spot_cost(&i, at() - TimeDelta::seconds(100), dec!(0.001));
    let result = || vec![success(&i, cost.clone())];
    let elapsed = |s| mono + std::time::Duration::from_secs(s);
    assert_eq!(
        cache
            .begin(std::slice::from_ref(&i))
            .unwrap()
            .finish_with_clock(result(), || (at(), mono)),
        1
    );
    assert_eq!(
        cache
            .begin(std::slice::from_ref(&i))
            .unwrap()
            .finish_with_clock(result(), || (at(), elapsed(150))),
        1
    );
    assert_eq!(
        cache.observation_with_clock(&i, || (at(), elapsed(200))),
        Some(cost.clone())
    );
    assert!(
        cache
            .observation_with_clock(&i, || (
                at(),
                elapsed(200) + std::time::Duration::from_nanos(1)
            ))
            .is_none()
    );
    assert_eq!(
        cache
            .begin(std::slice::from_ref(&i))
            .unwrap()
            .finish_with_clock(result(), || (at(), elapsed(201))),
        0
    );
}

#[test]
fn observed_monotonic_regression_refuses_pending_generation_even_when_wall_advances() {
    let cache = LiveFeeCache::default();
    let i = spot();
    let mono = Instant::now();
    let cost = spot_cost(&i, at(), dec!(0.001));
    assert_eq!(
        cache
            .begin(std::slice::from_ref(&i))
            .unwrap()
            .finish_with_clock(vec![success(&i, cost)], || (
                at(),
                mono + std::time::Duration::from_secs(5)
            )),
        1
    );
    let pending = cache.begin(std::slice::from_ref(&i)).unwrap();
    let later = at() + TimeDelta::seconds(1);
    assert!(cache.observation_with_clock(&i, || (later, mono)).is_none());
    assert_eq!(
        pending.finish_with_clock(vec![success(&i, spot_cost(&i, later, dec!(0.002)))], || (
            later,
            mono + std::time::Duration::from_secs(6)
        )),
        0
    );
}

#[test]
fn wall_expiry_irreversibly_removes_sample_before_backward_clock_read() {
    let cache = LiveFeeCache::default();
    let i = spot();
    seed(&cache, &i);
    let expired = at() + CostObservation::LIVE_FEE_MAX_AGE + TimeDelta::nanoseconds(1);
    assert!(cache.observation(&i, expired).is_none());
    assert!(
        cache
            .observation(&i, at() + TimeDelta::seconds(1))
            .is_none()
    );
    assert!(cache.observation(&i, expired).is_none());
    assert_eq!(
        cache.begin(std::slice::from_ref(&i)).unwrap().finish(
            vec![success(&i, spot_cost(&i, expired, dec!(0.002)))],
            expired
        ),
        0
    );
    let after = expired + TimeDelta::nanoseconds(1);
    assert_eq!(
        cache
            .begin(std::slice::from_ref(&i))
            .unwrap()
            .finish(vec![success(&i, spot_cost(&i, after, dec!(0.002)))], after),
        1
    );
}

#[test]
fn invalid_live_instrument_metadata_cannot_enter_scope() {
    let i = spot();
    let invalid = [
        Instrument {
            tick_size: Decimal::ZERO,
            ..i.clone()
        },
        Instrument {
            lot_size: dec!(-1),
            ..i.clone()
        },
        Instrument {
            base_currency: Some("ETH".into()),
            ..i.clone()
        },
        Instrument {
            market_type: MarketType::UsEquity,
            ..i.clone()
        },
    ];
    for bad in invalid {
        assert!(!fee_supported(&bad));
        assert!(select(&[i.clone(), bad]).unwrap().is_empty());
    }
}

#[test]
fn superseded_completion_cannot_regress_clock_watermark() {
    let cache = LiveFeeCache::default();
    let i = spot();
    let older = cache.begin(std::slice::from_ref(&i)).unwrap();
    let newer = cache.begin(std::slice::from_ref(&i)).unwrap();
    let later = at() + TimeDelta::seconds(10);
    let fresh = spot_cost(&i, later, dec!(0.002));
    assert_eq!(newer.finish(vec![success(&i, fresh.clone())], later), 1);
    assert_eq!(
        older.finish(vec![success(&i, spot_cost(&i, at(), dec!(0.001)))], at()),
        0
    );
    assert_eq!(cache.observation(&i, later), Some(fresh));
}

#[test]
fn slow_wall_does_not_reset_age_for_newer_commission_evidence() {
    let cache = LiveFeeCache::default();
    let i = spot();
    let mono = Instant::now();
    let elapsed = |seconds| mono + std::time::Duration::from_secs(seconds);
    let later = at() + TimeDelta::seconds(1);
    assert_eq!(
        cache
            .begin(std::slice::from_ref(&i))
            .unwrap()
            .finish_with_clock(vec![success(&i, spot_cost(&i, at(), dec!(0.001)))], || (
                at(),
                mono
            )),
        1
    );
    assert_eq!(
        cache
            .begin(std::slice::from_ref(&i))
            .unwrap()
            .finish_with_clock(vec![success(&i, spot_cost(&i, later, dec!(0.002)))], || (
                later,
                elapsed(302)
            )),
        0
    );
    assert!(
        cache
            .observation_with_clock(&i, || (later, elapsed(302)))
            .is_none()
    );
    let recovered = at() + TimeDelta::seconds(303);
    let cost = spot_cost(&i, recovered, dec!(0.003));
    assert_eq!(
        cache
            .begin(std::slice::from_ref(&i))
            .unwrap()
            .finish_with_clock(vec![success(&i, cost.clone())], || (
                recovered,
                elapsed(303)
            )),
        1
    );
    assert_eq!(
        cache.observation_with_clock(&i, || (recovered, elapsed(303))),
        Some(cost)
    );
}

#[test]
fn effective_time_survives_empty_ambiguous_and_oversized_scope() {
    let i = spot();
    let derivative = instrument("BTCUSDT", AssetClass::Perpetual);
    let other = instrument("ETHUSDT", AssetClass::Perpetual);
    let mono = Instant::now();
    let elapsed = |seconds| mono + std::time::Duration::from_secs(seconds);
    let mut oversized = vec![i.clone()];
    for index in 1..=MAX_SYMBOLS {
        oversized.push(instrument(&format!("TOKEN{index}USDT"), AssetClass::Spot));
    }
    for scope in [vec![], vec![i.clone(), derivative.clone()], oversized] {
        let cache = LiveFeeCache::default();
        assert_eq!(
            cache
                .begin(std::slice::from_ref(&i))
                .unwrap()
                .finish_with_clock(vec![success(&i, spot_cost(&i, at(), dec!(0.001)))], || (
                    at(),
                    mono
                )),
            1
        );
        if let Some(refresh) = cache.begin(&scope) {
            assert!(refresh.scope().is_empty());
            assert_eq!(
                refresh.finish_with_clock(vec![], || (at(), elapsed(310))),
                0
            );
        }
        let later = at() + TimeDelta::seconds(1);
        assert_eq!(
            cache
                .begin(std::slice::from_ref(&other))
                .unwrap()
                .finish_with_clock(vec![success(&other, futures_cost(&other, later))], || (
                    later,
                    elapsed(311)
                )),
            0
        );
        assert!(
            cache
                .observation_with_clock(&other, || (later, elapsed(311)))
                .is_none()
        );
    }
}

#[test]
fn exact_effective_age_boundary_is_shared_across_both_products() {
    let cache = LiveFeeCache::default();
    let i = spot();
    let f = instrument("ETHUSDT", AssetClass::Perpetual);
    let scope = [i.clone(), f.clone()];
    let mono = Instant::now();
    let elapsed = |seconds| mono + std::time::Duration::from_secs(seconds);
    assert!(cache.observation_with_clock(&i, || (at(), mono)).is_none());
    let later = at() + TimeDelta::seconds(10);
    let spot_cost = spot_cost(&i, later, dec!(0.002));
    let future_cost = futures_cost(&f, later);
    let result = || {
        vec![
            success(&i, spot_cost.clone()),
            success(&f, future_cost.clone()),
        ]
    };
    assert_eq!(
        cache
            .begin(&scope)
            .unwrap()
            .finish_with_clock(result(), || (later, elapsed(310))),
        2
    );
    assert_eq!(
        cache.observation_with_clock(&i, || (later, elapsed(310))),
        Some(spot_cost.clone())
    );
    assert_eq!(
        cache.observation_with_clock(&f, || (later, elapsed(310))),
        Some(future_cost.clone())
    );
    let expired = elapsed(310) + std::time::Duration::from_nanos(1);
    assert!(
        cache
            .observation_with_clock(&i, || (later, expired))
            .is_none()
    );
    assert!(
        cache
            .observation_with_clock(&f, || (later, expired))
            .is_none()
    );
    assert_eq!(
        cache
            .begin(&scope)
            .unwrap()
            .finish_with_clock(result(), || (later, expired)),
        0
    );
}

#[test]
fn rollback_recovery_uses_effective_not_raw_wall_boundary_for_unseen_symbol() {
    let cache = LiveFeeCache::default();
    let i = spot();
    let f = instrument("ETHUSDT", AssetClass::Perpetual);
    let mono = Instant::now();
    let elapsed = |seconds| mono + std::time::Duration::from_secs(seconds);
    let later = at() + TimeDelta::seconds(1);
    assert_eq!(
        cache
            .begin(std::slice::from_ref(&i))
            .unwrap()
            .finish_with_clock(vec![success(&i, spot_cost(&i, at(), dec!(0.001)))], || (
                at(),
                mono
            )),
        1
    );
    assert!(
        cache
            .observation_with_clock(&i, || (later, elapsed(30)))
            .is_some()
    );
    let pending = cache.begin(std::slice::from_ref(&f)).unwrap();
    assert!(
        cache
            .observation_with_clock(&f, || (at(), elapsed(31)))
            .is_none()
    );
    let boundary = at() + TimeDelta::seconds(30);
    assert_eq!(
        pending.finish_with_clock(vec![success(&f, futures_cost(&f, boundary))], || (
            boundary,
            elapsed(32)
        )),
        0
    );
    for sample in [later, boundary] {
        assert_eq!(
            cache
                .begin(std::slice::from_ref(&f))
                .unwrap()
                .finish_with_clock(vec![success(&f, futures_cost(&f, sample))], || (
                    boundary,
                    elapsed(33)
                )),
            0
        );
    }
    let recovered = boundary + TimeDelta::nanoseconds(1);
    let evidence = futures_cost(&f, recovered);
    assert_eq!(
        cache
            .begin(std::slice::from_ref(&f))
            .unwrap()
            .finish_with_clock(vec![success(&f, evidence.clone())], || (
                recovered,
                elapsed(34)
            )),
        1
    );
    assert_eq!(
        cache.observation_with_clock(&f, || (recovered, elapsed(34))),
        Some(evidence)
    );
}

#[test]
fn fast_wall_followed_by_stall_accumulates_elapsed_after_wall_jump() {
    let cache = LiveFeeCache::default();
    let i = spot();
    let mono = Instant::now();
    let elapsed = |seconds| mono + std::time::Duration::from_secs(seconds);
    let jump = at() + TimeDelta::seconds(1_000);
    assert!(cache.observation_with_clock(&i, || (at(), mono)).is_none());
    let sample = spot_cost(&i, jump, dec!(0.001));
    assert_eq!(
        cache
            .begin(std::slice::from_ref(&i))
            .unwrap()
            .finish_with_clock(vec![success(&i, sample.clone())], || (jump, elapsed(1))),
        1
    );
    assert_eq!(
        cache.observation_with_clock(&i, || (jump, elapsed(301))),
        Some(sample)
    );
    let newer = jump + TimeDelta::seconds(1);
    assert_eq!(
        cache
            .begin(std::slice::from_ref(&i))
            .unwrap()
            .finish_with_clock(vec![success(&i, spot_cost(&i, newer, dec!(0.002)))], || (
                newer,
                elapsed(303)
            )),
        0
    );
}

#[test]
fn effective_clock_never_admits_future_receipt_even_if_projection_covers_it() {
    let cache = LiveFeeCache::default();
    let i = spot();
    let mono = Instant::now();
    assert!(cache.observation_with_clock(&i, || (at(), mono)).is_none());
    let future = at() + TimeDelta::seconds(10);
    assert_eq!(
        cache
            .begin(std::slice::from_ref(&i))
            .unwrap()
            .finish_with_clock(
                vec![success(&i, spot_cost(&i, future, dec!(0.001)))],
                || (at(), mono + std::time::Duration::from_secs(20))
            ),
        0
    );
    assert!(
        cache
            .observation_with_clock(&i, || (at(), mono + std::time::Duration::from_secs(20)))
            .is_none()
    );
}

#[test]
fn superseded_completion_cannot_advance_effective_time_for_active_generation() {
    let cache = LiveFeeCache::default();
    let i = spot();
    let mono = Instant::now();
    let stale = cache.begin(std::slice::from_ref(&i)).unwrap();
    let active = cache.begin(std::slice::from_ref(&i)).unwrap();
    let cost = spot_cost(&i, at(), dec!(0.001));
    assert_eq!(
        stale.finish_with_clock(vec![success(&i, cost.clone())], || (
            at(),
            mono + std::time::Duration::from_secs(999)
        )),
        0
    );
    assert_eq!(
        active.finish_with_clock(vec![success(&i, cost.clone())], || (at(), mono)),
        1
    );
    assert_eq!(
        cache.observation_with_clock(&i, || (at(), mono)),
        Some(cost)
    );
}

#[test]
fn projection_overflow_invalidates_instead_of_wrapping_time() {
    let mut state = State::default();
    let mono = Instant::now();
    let end = DateTime::<Utc>::MAX_UTC;
    assert_eq!(state.advance(end, mono), Some(end));
    assert_eq!(
        state.advance(end, mono + std::time::Duration::from_nanos(1)),
        None
    );
    assert!(state.clock_refused);
    assert_eq!(state.recovery_after, Some(end));
    assert_eq!(state.effective_wall, Some(end));
}
