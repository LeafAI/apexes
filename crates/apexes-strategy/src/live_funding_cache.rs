//! Live-only bounded prospective funding continuity. No replay carry-forward,
//! no inferred payment at settlement, no network or trading side effects.
use crate::NextFundingContext;
use apexes_core::{FuturesFeeSchedule, Instrument, MarketEvent, Venue};
use chrono::{DateTime, TimeDelta, Utc};
use std::collections::HashMap;
use std::time::Instant;

const MAX_SYMBOLS: usize = 32;
const MAX_AGE: TimeDelta = TimeDelta::seconds(5);

#[derive(Debug)]
struct Slot {
    // Keep the latest causal mark timestamp even after an invalidation.
    // A missing/invalid or older mark must not resurrect old evidence.
    watermark: Option<DateTime<Utc>>,
    last_decision: DateTime<Utc>,
    last_mark_wall: DateTime<Utc>,
    instrument: Instrument,
    snapshot: Option<NextFundingContext>,
}

#[derive(Debug, Default)]
pub struct LiveFundingCache {
    slots: HashMap<(Venue, String), Slot>,
    // Never let wall clock regression resurrect an expired, evicted slot.
    // The fence is one scalar, independent of symbol churn.
    wall_watermark: Option<DateTime<Utc>>,
    monotonic_watermark: Option<Instant>,
    effective_wall: Option<DateTime<Utc>>,
    recovery_after: Option<DateTime<Utc>>,
    new_scope_after: Option<DateTime<Utc>>,
}

impl LiveFundingCache {
    /// Deterministic single-clock admission, retained for controlled
    /// callers. The live executor supplies an independent wall clock.
    pub fn observe(
        &mut self,
        event: &MarketEvent,
        instrument: &Instrument,
        now: DateTime<Utc>,
    ) -> Option<NextFundingContext> {
        self.observe_with_wall_clock(event, instrument, now, now)
    }

    /// Admit only fresh evidence at both callback and wall clock time.
    /// A non-mark callback never refreshes the source timestamp.
    pub fn observe_with_wall_clock(
        &mut self,
        event: &MarketEvent,
        instrument: &Instrument,
        now: DateTime<Utc>,
        wall: DateTime<Utc>,
    ) -> Option<NextFundingContext> {
        let mono = self.monotonic_watermark.unwrap_or_else(Instant::now);
        self.observe_with_clocks(event, instrument, now, wall, mono)
    }

    /// The live adapter supplies both independent clocks, sampled under
    /// its cache lock. Monotonic elapsed time also bounds settlement.
    pub fn observe_with_clocks(
        &mut self,
        event: &MarketEvent,
        instrument: &Instrument,
        now: DateTime<Utc>,
        wall: DateTime<Utc>,
        mono: Instant,
    ) -> Option<NextFundingContext> {
        if self.wall_watermark.is_some_and(|last| wall < last)
            || self.monotonic_watermark.is_some_and(|last| mono < last)
        {
            // A regressed session clock cannot make old evidence young.
            // Preserve both per-slot watermarks and the global wall fence.
            for slot in self.slots.values_mut() {
                slot.snapshot = None;
            }
            self.recovery_after = self.effective_wall.or(self.wall_watermark);
            return None;
        }
        // Keep a conservative elapsed-time projection of UTC. Unlike a
        // per-mark timer, this cannot reset when a different mark arrives
        // while the wall clock is stalled, including at settlement.
        let effective = match (self.effective_wall, self.monotonic_watermark) {
            (Some(previous), Some(start)) => {
                let projected = mono
                    .checked_duration_since(start)
                    .and_then(|elapsed| TimeDelta::from_std(elapsed).ok())
                    .and_then(|elapsed| previous.checked_add_signed(elapsed));
                let Some(projected) = projected else {
                    for slot in self.slots.values_mut() {
                        slot.snapshot = None;
                    }
                    return None;
                };
                wall.max(projected)
            }
            _ => wall,
        };
        self.wall_watermark = Some(wall);
        self.monotonic_watermark = Some(mono);
        self.effective_wall = Some(effective);
        self.slots
            .retain(|_, slot| wall - slot.last_mark_wall <= MAX_AGE);
        for slot in self.slots.values_mut() {
            if slot
                .snapshot
                .as_ref()
                .is_some_and(|s| !s.fresh_at(effective))
            {
                slot.snapshot = None;
            }
        }
        if !FuturesFeeSchedule::supports(instrument)
            || instrument.tick_size <= rust_decimal::Decimal::ZERO
            || instrument.lot_size <= rust_decimal::Decimal::ZERO
            || event.symbol() != instrument.symbol
            || event.venue() != instrument.venue
            || matches!(event, MarketEvent::Depth(update) if update.asset_class.is_some_and(|product| product != instrument.asset_class))
        {
            return None;
        }
        let key = (instrument.venue, instrument.symbol.clone());
        if now > wall {
            if let Some(slot) = self.slots.get_mut(&key) {
                slot.snapshot = None;
            }
            return None;
        }
        if !self.slots.contains_key(&key) {
            let MarketEvent::MarkPrice(mark) = event else {
                return None;
            };
            if self.slots.len() >= MAX_SYMBOLS {
                self.new_scope_after = Some(effective);
                return None;
            }
            if self.new_scope_after.is_some_and(|at| mark.timestamp <= at)
                || self.recovery_after.is_some_and(|at| mark.timestamp <= at)
                || mark.timestamp > now
                || effective - mark.timestamp > MAX_AGE
            {
                return None;
            }
            self.slots.insert(
                key.clone(),
                Slot {
                    watermark: None,
                    last_decision: now,
                    last_mark_wall: wall,
                    instrument: instrument.clone(),
                    snapshot: None,
                },
            );
        }
        let slot = self.slots.get_mut(&key)?;
        if now < slot.last_decision {
            slot.snapshot = None;
            return None;
        }
        slot.last_decision = now;
        // Even when the native symbol is unchanged, changed configured
        // increments cannot inherit a detached observation. Retain the
        // prior event watermark so reverting scope cannot replay a frame.
        if slot.instrument != *instrument {
            slot.instrument = instrument.clone();
            slot.snapshot = None;
        }
        if let MarketEvent::MarkPrice(mark) = event {
            // Future and stale frames must not extend slot lifetime.
            // A causal missing/malformed newer frame still fences older
            // valid observations and is retained as a bounded tombstone.
            if self.recovery_after.is_some_and(|at| mark.timestamp <= at)
                || mark.timestamp > now
                || effective - mark.timestamp > MAX_AGE
                || slot.watermark.is_some_and(|last| mark.timestamp <= last)
            {
                slot.snapshot = None;
                return None;
            }
            slot.last_mark_wall = wall;
            slot.watermark = Some(mark.timestamp);
            slot.snapshot = NextFundingContext::from_live_mark(mark, instrument, now)
                .filter(|snapshot| snapshot.fresh_at(effective));
        }
        let result = slot
            .snapshot
            .as_ref()
            .filter(|snapshot| snapshot.fresh_at(effective))
            .and_then(|snapshot| snapshot.at_decision(instrument, now));
        if result.is_none() {
            slot.snapshot = None;
        }
        result
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::next_funding_context::tests::{at, instrument, rebind, update};
    use apexes_core::{AssetClass, MarkPriceUpdate, Tick};
    use rust_decimal::Decimal;
    use rust_decimal_macros::dec;

    fn mark(rate: Decimal, event_at: DateTime<Utc>) -> MarkPriceUpdate {
        let mut mark = update(rate);
        mark.timestamp = event_at;
        mark.funding.as_mut().unwrap().received_at = event_at;
        rebind(&mut mark);
        mark
    }

    fn tick(symbol: &str) -> MarketEvent {
        MarketEvent::Tick(Tick {
            symbol: symbol.into(),
            venue: Venue::Binance,
            bid_price: dec!(999),
            bid_size: Decimal::ONE,
            ask_price: dec!(1001),
            ask_size: Decimal::ONE,
            timestamp: at(),
        })
    }

    #[test]
    fn retains_exact_mark_until_original_age_boundary_without_refresh() {
        let mut cache = LiveFundingCache::default();
        let instrument = instrument();
        let observed = at() - TimeDelta::milliseconds(100);
        let event = MarketEvent::MarkPrice(mark(dec!(0.001), observed));
        let first = cache.observe(&event, &instrument, at()).unwrap();
        let boundary = observed + MAX_AGE;
        let retained = cache
            .observe(&tick("BTCUSDT"), &instrument, boundary)
            .unwrap();
        assert_eq!(retained.event_at(), first.event_at());
        assert_eq!(retained.received_at(), first.received_at());
        assert_eq!(retained.payload_sha256(), first.payload_sha256());
        assert_eq!(retained.decision_at(), boundary);
        assert_eq!(retained.estimate_payment(dec!(2)), Some(dec!(2)));
        assert!(
            cache
                .observe(
                    &tick("BTCUSDT"),
                    &instrument,
                    boundary + TimeDelta::nanoseconds(1)
                )
                .is_none()
        );
        assert!(
            cache
                .observe(
                    &tick("BTCUSDT"),
                    &instrument,
                    boundary + TimeDelta::seconds(1)
                )
                .is_none()
        );
    }

    #[test]
    fn missing_newer_rate_invalidates_and_older_mark_cannot_resurrect() {
        let mut cache = LiveFundingCache::default();
        let instrument = instrument();
        let first = mark(dec!(0.001), at());
        let old = MarketEvent::MarkPrice(first);
        assert!(cache.observe(&old, &instrument, at()).is_some());
        let time = at() + TimeDelta::milliseconds(100);
        let mut missing = mark(Decimal::ZERO, time);
        missing.funding = None;
        assert!(
            cache
                .observe(&MarketEvent::MarkPrice(missing), &instrument, time)
                .is_none()
        );
        assert!(cache.observe(&tick("BTCUSDT"), &instrument, time).is_none());
        assert!(cache.observe(&old, &instrument, time).is_none());
        let newer = time + TimeDelta::milliseconds(1);
        let known_zero = cache
            .observe(
                &MarketEvent::MarkPrice(mark(Decimal::ZERO, newer)),
                &instrument,
                newer,
            )
            .unwrap();
        assert_eq!(
            known_zero.estimate_payment(Decimal::ONE),
            Some(Decimal::ZERO)
        );
    }

    #[test]
    fn malformed_and_duplicate_mark_clear_preexisting_snapshot() {
        let mut cache = LiveFundingCache::default();
        let instrument = instrument();
        let original = MarketEvent::MarkPrice(mark(dec!(0.001), at()));
        assert!(cache.observe(&original, &instrument, at()).is_some());
        assert!(cache.observe(&original, &instrument, at()).is_none());
        assert!(cache.observe(&tick("BTCUSDT"), &instrument, at()).is_none());
        let time = at() + TimeDelta::milliseconds(1);
        let good = MarketEvent::MarkPrice(mark(dec!(-0.001), time));
        assert!(cache.observe(&good, &instrument, time).is_some());
        let later = time + TimeDelta::milliseconds(1);
        let mut bad = mark(dec!(0.001), later);
        bad.funding.as_mut().unwrap().source_payload_sha256 = "f".repeat(64);
        assert!(
            cache
                .observe(&MarketEvent::MarkPrice(bad), &instrument, later)
                .is_none()
        );
        assert!(
            cache
                .observe(&tick("BTCUSDT"), &instrument, later)
                .is_none()
        );
        assert!(cache.observe(&good, &instrument, later).is_none());
    }

    #[test]
    fn no_funding_is_exposed_at_or_after_advertised_boundary() {
        let mut cache = LiveFundingCache::default();
        let instrument = instrument();
        let mut first = mark(dec!(0.001), at());
        let boundary = at() + TimeDelta::seconds(1);
        first.funding.as_mut().unwrap().next_funding_time = boundary;
        rebind(&mut first);
        assert!(
            cache
                .observe(&MarketEvent::MarkPrice(first), &instrument, at())
                .is_some()
        );
        assert!(
            cache
                .observe(
                    &tick("BTCUSDT"),
                    &instrument,
                    boundary - TimeDelta::nanoseconds(1)
                )
                .is_some()
        );
        assert!(
            cache
                .observe(&tick("BTCUSDT"), &instrument, boundary)
                .is_none()
        );
        assert!(
            cache
                .observe(
                    &tick("BTCUSDT"),
                    &instrument,
                    boundary + TimeDelta::milliseconds(1)
                )
                .is_none()
        );
    }

    #[test]
    fn future_or_clock_regressed_frames_refuse_without_future_watermark() {
        let mut cache = LiveFundingCache::default();
        let instrument = instrument();
        assert!(
            cache
                .observe(
                    &MarketEvent::MarkPrice(mark(dec!(0.001), at())),
                    &instrument,
                    at()
                )
                .is_some()
        );
        let future = at() + TimeDelta::seconds(1);
        assert!(
            cache
                .observe(
                    &MarketEvent::MarkPrice(mark(dec!(0.001), future)),
                    &instrument,
                    at()
                )
                .is_none()
        );
        assert!(cache.observe(&tick("BTCUSDT"), &instrument, at()).is_none());
        let next = at() + TimeDelta::milliseconds(10);
        assert!(
            cache
                .observe(
                    &MarketEvent::MarkPrice(mark(dec!(0.001), next)),
                    &instrument,
                    next
                )
                .is_some()
        );
        assert!(cache.observe(&tick("BTCUSDT"), &instrument, at()).is_none());
        assert!(cache.observe(&tick("BTCUSDT"), &instrument, next).is_none());
    }

    #[test]
    fn non_mark_decision_advances_watermark_but_does_not_extend_retention() {
        let mut cache = LiveFundingCache::default();
        let instrument = instrument();
        let event = MarketEvent::MarkPrice(mark(dec!(0.001), at()));
        assert!(cache.observe(&event, &instrument, at()).is_some());
        let later = at() + TimeDelta::seconds(2);
        assert!(
            cache
                .observe(&tick("BTCUSDT"), &instrument, later)
                .is_some()
        );
        assert!(
            cache
                .observe(&tick("BTCUSDT"), &instrument, later - TimeDelta::seconds(1))
                .is_none()
        );
        assert!(
            cache
                .observe(&tick("BTCUSDT"), &instrument, later)
                .is_none()
        );
        assert!(
            cache
                .observe(
                    &tick("BTCUSDT"),
                    &instrument,
                    at() + MAX_AGE + TimeDelta::nanoseconds(1)
                )
                .is_none()
        );
        assert!(cache.slots.is_empty());
    }

    fn alternate(index: usize) -> (Instrument, MarketEvent) {
        let base = format!("TEST{index}");
        let symbol = format!("{base}USDT");
        let mut instrument = instrument();
        instrument.base_currency = Some(base);
        instrument.symbol.clone_from(&symbol);
        let mut mark = mark(dec!(0.001), at());
        mark.symbol = symbol;
        rebind(&mut mark);
        (instrument, MarketEvent::MarkPrice(mark))
    }

    #[test]
    fn symbol_capacity_never_evicts_valid_evidence_or_admits_unseen_ticks() {
        let mut cache = LiveFundingCache::default();
        assert!(
            cache
                .observe(&tick("BTCUSDT"), &instrument(), at())
                .is_none()
        );
        assert!(cache.slots.is_empty());
        for i in 0..MAX_SYMBOLS {
            let (instrument, event) = alternate(i);
            assert!(cache.observe(&event, &instrument, at()).is_some());
        }
        let (extra, event) = alternate(MAX_SYMBOLS);
        assert!(cache.observe(&event, &extra, at()).is_none());
        assert_eq!(cache.slots.len(), MAX_SYMBOLS);
        let (first, _) = alternate(0);
        assert!(cache.observe(&tick(&first.symbol), &first, at()).is_some());
        let later = at() + MAX_AGE + TimeDelta::milliseconds(1);
        let MarketEvent::MarkPrice(mut mark) = event else {
            unreachable!()
        };
        mark.timestamp = later;
        mark.funding.as_mut().unwrap().received_at = later;
        rebind(&mut mark);
        assert!(
            cache
                .observe(&MarketEvent::MarkPrice(mark), &extra, later)
                .is_some()
        );
        assert_eq!(cache.slots.len(), 1);
    }

    #[test]
    fn event_and_product_scope_remain_exact() {
        let mut cache = LiveFundingCache::default();
        let instrument = instrument();
        let event = MarketEvent::MarkPrice(mark(dec!(0.001), at()));
        let mut spot = instrument.clone();
        spot.asset_class = AssetClass::Spot;
        assert!(cache.observe(&event, &spot, at()).is_none());
        assert!(cache.slots.is_empty());
        assert!(cache.observe(&event, &instrument, at()).is_some());
        assert!(cache.observe(&tick("BTCUSDT"), &spot, at()).is_none());
        assert!(cache.observe(&tick("ETHUSDT"), &instrument, at()).is_none());
        let mut foreign = tick("BTCUSDT");
        if let MarketEvent::Tick(tick) = &mut foreign {
            tick.venue = Venue::Okx;
        }
        assert!(cache.observe(&foreign, &instrument, at()).is_none());
        assert!(cache.observe(&tick("BTCUSDT"), &instrument, at()).is_some());
    }

    #[test]
    fn invalidated_slots_count_against_bound_and_prevent_replay() {
        let mut cache = LiveFundingCache::default();
        let instrument = instrument();
        let event = MarketEvent::MarkPrice(mark(dec!(0.001), at()));
        assert!(cache.observe(&event, &instrument, at()).is_some());
        let newer = at() + TimeDelta::milliseconds(1);
        let mut bad = mark(dec!(0.001), newer);
        bad.funding = None;
        assert!(
            cache
                .observe(&MarketEvent::MarkPrice(bad), &instrument, newer)
                .is_none()
        );
        assert_eq!(cache.slots.len(), 1);
        assert!(
            cache
                .observe(
                    &event,
                    &instrument,
                    newer + MAX_AGE - TimeDelta::milliseconds(1)
                )
                .is_none()
        );
        assert_eq!(cache.slots.len(), 1);
    }
}

#[cfg(test)]
mod wall_tests {
    use super::*;
    use crate::next_funding_context::tests::{at, instrument, rebind, update};
    use apexes_core::Tick;
    use rust_decimal::Decimal;
    use rust_decimal_macros::dec;

    fn mark(event_at: DateTime<Utc>, received: DateTime<Utc>, rate: Decimal) -> MarketEvent {
        let mut value = update(rate);
        value.timestamp = event_at;
        value.funding.as_mut().unwrap().received_at = received;
        rebind(&mut value);
        MarketEvent::MarkPrice(value)
    }

    fn tick(instrument: &Instrument, time: DateTime<Utc>) -> MarketEvent {
        MarketEvent::Tick(Tick {
            symbol: instrument.symbol.clone(),
            venue: instrument.venue,
            bid_price: dec!(999),
            bid_size: Decimal::ONE,
            ask_price: dec!(1001),
            ask_size: Decimal::ONE,
            timestamp: time,
        })
    }

    fn seed(cache: &mut LiveFundingCache, instrument: &Instrument) -> NextFundingContext {
        cache
            .observe_with_wall_clock(&mark(at(), at(), dec!(0.001)), instrument, at(), at())
            .unwrap()
    }

    fn mark_for(instrument: &Instrument, time: DateTime<Utc>) -> MarketEvent {
        let MarketEvent::MarkPrice(mut value) = mark(time, time, dec!(0.001)) else {
            unreachable!()
        };
        value.symbol.clone_from(&instrument.symbol);
        rebind(&mut value);
        MarketEvent::MarkPrice(value)
    }

    fn assert_missing(
        cache: &mut LiveFundingCache,
        instrument: &Instrument,
        decision: DateTime<Utc>,
        wall: DateTime<Utc>,
    ) {
        assert!(
            cache
                .observe_with_wall_clock(&tick(instrument, decision), instrument, decision, wall)
                .is_none()
        );
    }

    #[test]
    fn lagged_callback_cannot_extend_wall_age() {
        let mut cache = LiveFundingCache::default();
        let instrument = instrument();
        let first = seed(&mut cache, &instrument);
        let wall = at() + MAX_AGE;
        let decision = at() + TimeDelta::seconds(1);
        let view = cache
            .observe_with_wall_clock(&tick(&instrument, decision), &instrument, decision, wall)
            .unwrap();
        assert_eq!(view.event_at(), first.event_at());
        assert_eq!(view.received_at(), first.received_at());
        assert_eq!(view.payload_sha256(), first.payload_sha256());
        assert_eq!(view.decision_at(), decision);
        assert_missing(
            &mut cache,
            &instrument,
            decision,
            wall + TimeDelta::nanoseconds(1),
        );
        assert!(cache.slots.is_empty());
    }

    #[test]
    fn delayed_mark_refused_even_with_fresh_callback_clock() {
        let mut cache = LiveFundingCache::default();
        let instrument = instrument();
        let old = mark(at(), at(), dec!(0.001));
        let late = at() + MAX_AGE + TimeDelta::nanoseconds(1);
        assert!(
            cache
                .observe_with_wall_clock(&old, &instrument, at(), late)
                .is_none()
        );
        assert!(cache.slots.is_empty());
        let newer = late + TimeDelta::milliseconds(1);
        let newer = DateTime::from_timestamp_millis(newer.timestamp_millis()).unwrap();
        let current = mark(newer, newer, Decimal::ZERO);
        assert_eq!(
            cache
                .observe_with_wall_clock(&current, &instrument, newer, newer)
                .unwrap()
                .estimate_payment(Decimal::ONE),
            Some(Decimal::ZERO)
        );
    }

    #[test]
    fn expired_tombstone_cannot_be_recreated_after_wall_regression() {
        let mut cache = LiveFundingCache::default();
        let instrument = instrument();
        let old = mark(at(), at(), dec!(0.001));
        seed(&mut cache, &instrument);
        let high = at() + MAX_AGE + TimeDelta::nanoseconds(1);
        assert_missing(&mut cache, &instrument, at(), high);
        assert!(cache.slots.is_empty());
        assert!(
            cache
                .observe_with_wall_clock(&old, &instrument, at(), at())
                .is_none()
        );
        assert!(cache.slots.is_empty());
        assert_eq!(cache.wall_watermark, Some(high));
        assert!(
            cache
                .observe_with_wall_clock(&old, &instrument, at(), high)
                .is_none()
        );
        let later = at() + TimeDelta::seconds(6);
        let fresh = mark(later, later, dec!(0.002));
        assert_eq!(
            cache
                .observe_with_wall_clock(&fresh, &instrument, later, later)
                .unwrap()
                .rate(),
            dec!(0.002)
        );
    }

    #[test]
    fn wall_regression_invalidates_other_symbol_snapshots_without_erasing_watermarks() {
        let mut cache = LiveFundingCache::default();
        let btc = instrument();
        let mut eth = btc.clone();
        eth.symbol = "ETHUSDT".into();
        eth.base_currency = Some("ETH".into());
        seed(&mut cache, &btc);
        let second = at() + TimeDelta::milliseconds(1);
        let event = mark_for(&eth, second);
        assert!(
            cache
                .observe_with_wall_clock(&event, &eth, second, second)
                .is_some()
        );
        assert_missing(&mut cache, &btc, at(), at());
        assert_eq!(cache.slots.len(), 2);
        assert!(cache.slots.values().all(|slot| slot.snapshot.is_none()));
        assert_missing(&mut cache, &eth, second, second);
        assert!(
            cache
                .observe_with_wall_clock(&event, &eth, second, second)
                .is_none()
        );
        let next = second + TimeDelta::milliseconds(1);
        assert!(
            cache
                .observe_with_wall_clock(&mark_for(&eth, next), &eth, next, next)
                .is_some()
        );
        assert_missing(&mut cache, &btc, next, next);
    }

    #[test]
    fn decision_time_after_wall_refuses_and_cannot_refresh_age() {
        let mut cache = LiveFundingCache::default();
        let instrument = instrument();
        seed(&mut cache, &instrument);
        let next = at() + TimeDelta::milliseconds(1);
        assert_missing(&mut cache, &instrument, next, at());
        assert_missing(&mut cache, &instrument, at(), at());
        assert!(
            cache
                .observe_with_wall_clock(&mark(next, next, dec!(0.001)), &instrument, next, at())
                .is_none()
        );
        assert!(
            cache
                .observe_with_wall_clock(&mark(next, next, dec!(0.001)), &instrument, next, next)
                .is_some()
        );
    }

    #[test]
    fn settlement_boundary_uses_wall_clock_even_for_lagged_callback() {
        let mut cache = LiveFundingCache::default();
        let instrument = instrument();
        let MarketEvent::MarkPrice(mut value) = mark(at(), at(), dec!(0.001)) else {
            unreachable!()
        };
        let boundary = at() + TimeDelta::seconds(1);
        value.funding.as_mut().unwrap().next_funding_time = boundary;
        rebind(&mut value);
        assert!(
            cache
                .observe_with_wall_clock(&MarketEvent::MarkPrice(value), &instrument, at(), at())
                .is_some()
        );
        assert!(
            cache
                .observe_with_wall_clock(
                    &tick(&instrument, at()),
                    &instrument,
                    at(),
                    boundary - TimeDelta::nanoseconds(1)
                )
                .is_some()
        );
        assert_missing(&mut cache, &instrument, at(), boundary);
        assert_missing(
            &mut cache,
            &instrument,
            at(),
            boundary - TimeDelta::nanoseconds(1),
        );
    }

    #[test]
    fn changed_increment_scope_does_not_inherit_or_replay_detached_context() {
        let mut cache = LiveFundingCache::default();
        let instrument = instrument();
        let original = seed(&mut cache, &instrument);
        let mut changed = instrument.clone();
        changed.lot_size = dec!(0.01);
        assert!(!original.matches_at(&changed, at()));
        let next = at() + TimeDelta::milliseconds(1);
        assert_missing(&mut cache, &changed, next, next);
        assert_missing(&mut cache, &instrument, next, next);
        assert!(
            cache
                .observe_with_wall_clock(&mark(at(), at(), dec!(0.001)), &changed, next, next)
                .is_none()
        );
        let fresh = cache
            .observe_with_wall_clock(&mark(next, next, dec!(0.002)), &changed, next, next)
            .unwrap();
        assert!(fresh.matches_at(&changed, next));
        assert!(!fresh.matches_at(&instrument, next));
        assert_missing(&mut cache, &instrument, next, next);
    }

    #[test]
    fn malformed_newer_mark_is_tombstoned_but_future_mark_is_not() {
        let mut cache = LiveFundingCache::default();
        let instrument = instrument();
        seed(&mut cache, &instrument);
        let next = at() + TimeDelta::milliseconds(1);
        let future = at() + TimeDelta::seconds(10);
        assert!(
            cache
                .observe_with_wall_clock(
                    &mark(future, future, dec!(0.001)),
                    &instrument,
                    next,
                    next
                )
                .is_none()
        );
        let MarketEvent::MarkPrice(mut invalid) = mark(next, next, dec!(0.001)) else {
            unreachable!()
        };
        invalid.funding = None;
        assert!(
            cache
                .observe_with_wall_clock(&MarketEvent::MarkPrice(invalid), &instrument, next, next)
                .is_none()
        );
        assert!(
            cache
                .observe_with_wall_clock(&mark(next, next, dec!(0.001)), &instrument, next, next)
                .is_none()
        );
        let later = next + TimeDelta::milliseconds(1);
        assert!(
            cache
                .observe_with_wall_clock(
                    &mark(later, later, dec!(0.001)),
                    &instrument,
                    later,
                    later
                )
                .is_some()
        );
    }

    #[test]
    fn stale_and_duplicate_marks_cannot_extend_tombstone_lifetime() {
        let mut cache = LiveFundingCache::default();
        let instrument = instrument();
        seed(&mut cache, &instrument);
        let boundary = at() + MAX_AGE;
        assert!(
            cache
                .observe_with_wall_clock(
                    &mark(at(), at(), dec!(0.001)),
                    &instrument,
                    boundary,
                    boundary
                )
                .is_none()
        );
        let slot = cache.slots.values().next().unwrap();
        assert_eq!(slot.last_mark_wall, at());
        let late = boundary + TimeDelta::nanoseconds(1);
        assert!(
            cache
                .observe_with_wall_clock(
                    &mark(at(), at(), dec!(0.001)),
                    &instrument,
                    boundary,
                    late
                )
                .is_none()
        );
        assert!(cache.slots.is_empty());
    }

    #[test]
    fn delayed_callback_decision_regression_clears_selected_scope_only() {
        let mut cache = LiveFundingCache::default();
        let btc = instrument();
        seed(&mut cache, &btc);
        let mut eth = btc.clone();
        eth.symbol = "ETHUSDT".into();
        eth.base_currency = Some("ETH".into());
        let second = at() + TimeDelta::seconds(1);
        assert!(
            cache
                .observe_with_wall_clock(&mark_for(&eth, second), &eth, second, second)
                .is_some()
        );
        assert!(
            cache
                .observe_with_wall_clock(&tick(&btc, second), &btc, second, second)
                .is_some()
        );
        let wall = second + TimeDelta::milliseconds(1);
        assert_missing(&mut cache, &btc, at(), wall);
        assert_missing(&mut cache, &btc, second, wall);
        assert!(
            cache
                .observe_with_wall_clock(&tick(&eth, second), &eth, second, wall)
                .is_some()
        );
    }

    #[test]
    fn retained_context_cannot_be_rebound_to_other_tick_increment() {
        let mut cache = LiveFundingCache::default();
        let instrument = instrument();
        let admitted = seed(&mut cache, &instrument);
        let mut changed = instrument.clone();
        changed.tick_size = dec!(0.02);
        assert!(admitted.at_decision(&changed, at()).is_none());
        assert!(admitted.at_decision(&instrument, at()).is_some());
        let MarketEvent::MarkPrice(value) = mark(at(), at(), dec!(0.001)) else {
            unreachable!()
        };
        let historical = NextFundingContext::from_live_mark(&value, &instrument, at()).unwrap();
        assert!(!historical.matches_at(&changed, at()));
    }

    #[test]
    fn future_receipt_refuses_without_qualifying_later_callback() {
        let mut cache = LiveFundingCache::default();
        let instrument = instrument();
        let receipt = at() + TimeDelta::milliseconds(5);
        assert!(
            cache
                .observe_with_wall_clock(
                    &mark(at(), receipt, dec!(0.001)),
                    &instrument,
                    at(),
                    receipt
                )
                .is_none()
        );
        assert_missing(&mut cache, &instrument, receipt, receipt);
        assert!(
            cache
                .observe_with_wall_clock(
                    &mark(at(), receipt, dec!(0.001)),
                    &instrument,
                    receipt,
                    receipt
                )
                .is_none()
        );
    }
}

#[cfg(test)]
mod elapsed_tests {
    use super::*;
    use crate::next_funding_context::tests::{at, instrument, rebind, update};
    use apexes_core::{AssetClass, DepthUpdate, Tick};
    use rust_decimal::Decimal;
    use rust_decimal_macros::dec;
    use std::time::Duration;

    fn time(ms: i64) -> DateTime<Utc> {
        at() + TimeDelta::milliseconds(ms)
    }

    fn pair(base: &str) -> Instrument {
        let mut instrument = instrument();
        instrument.symbol = format!("{base}USDT");
        instrument.base_currency = Some(base.into());
        instrument
    }

    fn mark(i: &Instrument, ms: i64, settlement_ms: i64) -> MarketEvent {
        let mut mark = update(dec!(0.001));
        mark.symbol.clone_from(&i.symbol);
        mark.timestamp = time(ms);
        let funding = mark.funding.as_mut().unwrap();
        funding.received_at = time(ms);
        funding.next_funding_time = time(settlement_ms);
        rebind(&mut mark);
        MarketEvent::MarkPrice(mark)
    }

    fn tick(i: &Instrument, ms: i64) -> MarketEvent {
        MarketEvent::Tick(Tick {
            symbol: i.symbol.clone(),
            venue: i.venue,
            bid_price: dec!(99),
            bid_size: Decimal::ONE,
            ask_price: dec!(101),
            ask_size: Decimal::ONE,
            timestamp: time(ms),
        })
    }

    fn observe(
        cache: &mut LiveFundingCache,
        i: &Instrument,
        event: &MarketEvent,
        decision: i64,
        wall: i64,
        mono: Instant,
    ) -> Option<NextFundingContext> {
        cache.observe_with_clocks(event, i, time(decision), time(wall), mono)
    }

    #[test]
    fn monotonic_age_includes_initial_source_lag_and_exact_boundary() {
        let mut cache = LiveFundingCache::default();
        let i = instrument();
        let mono = Instant::now();
        let first = observe(&mut cache, &i, &mark(&i, 0, 60_000), 100, 100, mono).unwrap();
        let later = mono + Duration::from_millis(4900);
        let view = observe(&mut cache, &i, &tick(&i, 100), 100, 100, later).unwrap();
        assert_eq!(view.event_at(), first.event_at());
        assert_eq!(view.payload_sha256(), first.payload_sha256());
        assert!(
            observe(
                &mut cache,
                &i,
                &tick(&i, 100),
                100,
                100,
                later + Duration::from_nanos(1)
            )
            .is_none()
        );
        assert!(cache.slots.values().all(|slot| slot.snapshot.is_none()));
        assert!(
            observe(
                &mut cache,
                &i,
                &mark(&i, 0, 60_000),
                100,
                100,
                later + Duration::from_millis(1)
            )
            .is_none()
        );
    }

    #[test]
    fn settlement_is_exclusive_even_if_wall_clock_stalls() {
        let mut cache = LiveFundingCache::default();
        let i = instrument();
        let mono = Instant::now();
        assert!(observe(&mut cache, &i, &mark(&i, 0, 1000), 0, 0, mono).is_some());
        assert!(
            observe(
                &mut cache,
                &i,
                &tick(&i, 0),
                0,
                0,
                mono + Duration::from_secs(1) - Duration::from_nanos(1)
            )
            .is_some()
        );
        assert!(
            observe(
                &mut cache,
                &i,
                &tick(&i, 0),
                0,
                0,
                mono + Duration::from_secs(1)
            )
            .is_none()
        );
        assert!(
            observe(
                &mut cache,
                &i,
                &tick(&i, 1),
                1,
                1,
                mono + Duration::from_secs(1)
            )
            .is_none()
        );
    }

    #[test]
    fn newer_mark_cannot_reintroduce_already_crossed_settlement() {
        let mut cache = LiveFundingCache::default();
        let i = instrument();
        let mono = Instant::now();
        assert!(observe(&mut cache, &i, &mark(&i, 0, 1000), 0, 0, mono).is_some());
        assert!(
            observe(
                &mut cache,
                &i,
                &mark(&i, 100, 1000),
                100,
                100,
                mono + Duration::from_secs(1)
            )
            .is_none()
        );
        assert!(
            observe(
                &mut cache,
                &i,
                &tick(&i, 100),
                100,
                100,
                mono + Duration::from_secs(1)
            )
            .is_none()
        );
        assert!(
            observe(
                &mut cache,
                &i,
                &mark(&i, 1100, 2000),
                1100,
                1100,
                mono + Duration::from_millis(1100)
            )
            .is_some()
        );
    }

    #[test]
    fn delayed_new_scope_cannot_reset_elapsed_time_budget() {
        let mut cache = LiveFundingCache::default();
        let btc = instrument();
        let eth = pair("ETH");
        let mono = Instant::now();
        assert!(observe(&mut cache, &btc, &mark(&btc, 0, 60_000), 0, 0, mono).is_some());
        assert!(
            observe(
                &mut cache,
                &eth,
                &mark(&eth, 1, 60_000),
                1,
                1,
                mono + Duration::from_secs(6)
            )
            .is_none()
        );
        assert!(
            observe(
                &mut cache,
                &btc,
                &tick(&btc, 1),
                1,
                1,
                mono + Duration::from_secs(6)
            )
            .is_none()
        );
        assert!(
            observe(
                &mut cache,
                &eth,
                &mark(&eth, 6001, 60_000),
                6001,
                6001,
                mono + Duration::from_millis(6001)
            )
            .is_some()
        );
    }

    #[test]
    fn wall_forward_jump_is_not_lost_when_elapsed_projection_advances() {
        let mut cache = LiveFundingCache::default();
        let i = instrument();
        let mono = Instant::now();
        assert!(observe(&mut cache, &i, &mark(&i, 0, 60_000), 0, 0, mono).is_some());
        assert!(
            observe(
                &mut cache,
                &i,
                &mark(&i, 4000, 60_000),
                4000,
                4000,
                mono + Duration::from_millis(1)
            )
            .is_some()
        );
        assert!(
            observe(
                &mut cache,
                &i,
                &tick(&i, 4000),
                4000,
                4000,
                mono + Duration::from_millis(5001)
            )
            .is_some()
        );
        assert!(
            observe(
                &mut cache,
                &i,
                &tick(&i, 4000),
                4000,
                4000,
                mono + Duration::from_millis(5001) + Duration::from_nanos(1)
            )
            .is_none()
        );
    }

    #[test]
    fn rollback_fences_unseen_and_previously_seen_symbols_after_recovery() {
        let mut cache = LiveFundingCache::default();
        let btc = instrument();
        let eth = pair("ETH");
        let mono = Instant::now();
        assert!(observe(&mut cache, &btc, &mark(&btc, 0, 60_000), 0, 0, mono).is_some());
        assert!(
            observe(
                &mut cache,
                &btc,
                &tick(&btc, 100),
                100,
                100,
                mono + Duration::from_millis(500)
            )
            .is_some()
        );
        assert!(
            observe(
                &mut cache,
                &btc,
                &tick(&btc, 99),
                99,
                99,
                mono + Duration::from_millis(501)
            )
            .is_none()
        );
        assert_eq!(cache.recovery_after, Some(time(500)));
        assert!(
            observe(
                &mut cache,
                &eth,
                &mark(&eth, 400, 60_000),
                500,
                500,
                mono + Duration::from_millis(502)
            )
            .is_none()
        );
        assert!(
            observe(
                &mut cache,
                &btc,
                &mark(&btc, 500, 60_000),
                500,
                500,
                mono + Duration::from_millis(503)
            )
            .is_none()
        );
        assert!(
            observe(
                &mut cache,
                &eth,
                &mark(&eth, 501, 60_000),
                501,
                501,
                mono + Duration::from_millis(504)
            )
            .is_some()
        );
    }

    #[test]
    fn monotonic_regression_revokes_every_symbol_and_rejects_equal_recovery_boundary() {
        let mut cache = LiveFundingCache::default();
        let btc = instrument();
        let eth = pair("ETH");
        let mono = Instant::now();
        let initial = mono + Duration::from_millis(10);
        assert!(observe(&mut cache, &btc, &mark(&btc, 0, 60_000), 0, 0, initial).is_some());
        assert!(observe(&mut cache, &eth, &mark(&eth, 0, 60_000), 0, 0, initial).is_some());
        assert!(observe(&mut cache, &btc, &tick(&btc, 1), 1, 1, mono).is_none());
        assert!(cache.slots.values().all(|slot| slot.snapshot.is_none()));
        assert!(observe(&mut cache, &eth, &mark(&eth, 0, 60_000), 1, 1, initial).is_none());
        assert!(observe(&mut cache, &eth, &mark(&eth, 1, 60_000), 1, 1, initial).is_some());
    }

    #[test]
    fn invalid_instrument_callback_still_detects_global_clock_regression() {
        let mut cache = LiveFundingCache::default();
        let i = instrument();
        let mut spot = i.clone();
        spot.asset_class = AssetClass::Spot;
        let mono = Instant::now();
        assert!(observe(&mut cache, &i, &mark(&i, 10, 60_000), 10, 10, mono).is_some());
        assert!(
            observe(
                &mut cache,
                &spot,
                &tick(&spot, 9),
                9,
                9,
                mono + Duration::from_millis(1)
            )
            .is_none()
        );
        assert!(
            observe(
                &mut cache,
                &i,
                &tick(&i, 10),
                10,
                10,
                mono + Duration::from_millis(2)
            )
            .is_none()
        );
    }

    #[test]
    fn nonpositive_increments_and_explicit_foreign_product_are_unavailable() {
        let mut cache = LiveFundingCache::default();
        let i = instrument();
        let mono = Instant::now();
        let event = mark(&i, 0, 60_000);
        let mut invalid = i.clone();
        invalid.tick_size = Decimal::ZERO;
        assert!(observe(&mut cache, &invalid, &event, 0, 0, mono).is_none());
        invalid = i.clone();
        invalid.lot_size = dec!(-1);
        assert!(observe(&mut cache, &invalid, &event, 0, 0, mono).is_none());
        assert!(cache.slots.is_empty());
        assert!(observe(&mut cache, &i, &event, 0, 0, mono).is_some());
        let depth = MarketEvent::Depth(DepthUpdate {
            source: None,
            asset_class: Some(AssetClass::Spot),
            symbol: i.symbol.clone(),
            venue: i.venue,
            bids: vec![],
            asks: vec![],
            sequence: None,
            source_range: None,
            is_snapshot: true,
            timestamp: time(1),
        });
        assert!(observe(&mut cache, &i, &depth, 1, 1, mono).is_none());
        assert!(observe(&mut cache, &i, &tick(&i, 1), 1, 1, mono).is_some());
    }

    #[test]
    fn capacity_refusal_fences_delayed_unknown_symbol_after_other_slots_expire() {
        let mut cache = LiveFundingCache::default();
        let mono = Instant::now();
        for n in 0..MAX_SYMBOLS {
            let i = pair(&format!("T{n}"));
            assert!(observe(&mut cache, &i, &mark(&i, 0, 60_000), 0, 0, mono).is_some());
        }
        let extra = pair("EXTRA");
        assert!(
            observe(
                &mut cache,
                &extra,
                &mark(&extra, 4000, 60_000),
                4000,
                4000,
                mono
            )
            .is_none()
        );
        assert_eq!(cache.slots.len(), MAX_SYMBOLS);
        let first = pair("T0");
        assert!(
            observe(
                &mut cache,
                &first,
                &mark(&first, 4001, 60_000),
                4001,
                4001,
                mono
            )
            .is_some()
        );
        assert!(
            observe(
                &mut cache,
                &extra,
                &mark(&extra, 4000, 60_000),
                5001,
                5001,
                mono
            )
            .is_none()
        );
        assert_eq!(cache.slots.len(), 1);
        assert!(
            observe(
                &mut cache,
                &extra,
                &mark(&extra, 5002, 60_000),
                5002,
                5002,
                mono
            )
            .is_some()
        );
    }

    #[test]
    fn elapsed_expiry_drops_snapshots_without_unbounded_scope_growth() {
        let mut cache = LiveFundingCache::default();
        let mono = Instant::now();
        for n in 0..MAX_SYMBOLS {
            let i = pair(&format!("T{n}"));
            assert!(observe(&mut cache, &i, &mark(&i, 0, 60_000), 0, 0, mono).is_some());
        }
        let extra = pair("EXTRA");
        let later = mono + Duration::from_secs(6);
        assert!(observe(&mut cache, &extra, &mark(&extra, 0, 60_000), 0, 0, later).is_none());
        assert_eq!(cache.slots.len(), MAX_SYMBOLS);
        assert!(cache.slots.values().all(|slot| slot.snapshot.is_none()));
        assert!(
            observe(
                &mut cache,
                &extra,
                &mark(&extra, 6001, 60_000),
                6001,
                6001,
                later + Duration::from_millis(1)
            )
            .is_some()
        );
        assert_eq!(cache.slots.len(), 1);
    }
}
