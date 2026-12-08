//! Live-only bounded prospective funding continuity. No replay carry-forward,
//! no inferred payment at settlement, no network or trading side effects.
use crate::NextFundingContext;
use apexes_core::{FuturesFeeSchedule, Instrument, MarketEvent, Venue};
use chrono::{DateTime, TimeDelta, Utc};
use std::collections::HashMap;

const MAX_SYMBOLS: usize = 32;
const MAX_AGE: TimeDelta = TimeDelta::seconds(5);

#[derive(Debug)]
struct Slot {
    // Keep the latest causal mark timestamp even after an invalidation.
    // A missing/invalid or older mark must not resurrect old evidence.
    watermark: Option<DateTime<Utc>>,
    last_decision: DateTime<Utc>,
    last_mark_decision: DateTime<Utc>,
    snapshot: Option<NextFundingContext>,
}

#[derive(Debug, Default)]
pub struct LiveFundingCache {
    slots: HashMap<(Venue, String), Slot>,
}

impl LiveFundingCache {
    /// This API is called only from the owned live executor and uses the
    /// callback decision clock. A non-mark callback does not refresh age.
    pub fn observe(
        &mut self,
        event: &MarketEvent,
        instrument: &Instrument,
        now: DateTime<Utc>,
    ) -> Option<NextFundingContext> {
        if !FuturesFeeSchedule::supports(instrument)
            || event.symbol() != instrument.symbol
            || event.venue() != instrument.venue
        {
            return None;
        }
        // Expired tombstones may be removed: any earlier mark would itself
        // now violate the causal freshness window. Never evict a fresh slot
        // merely to admit a different symbol.
        self.slots
            .retain(|_, slot| now < slot.last_decision || now - slot.last_mark_decision <= MAX_AGE);
        let key = (instrument.venue, instrument.symbol.clone());
        if !self.slots.contains_key(&key) {
            if !matches!(event, MarketEvent::MarkPrice(_)) || self.slots.len() >= MAX_SYMBOLS {
                return None;
            }
            self.slots.insert(
                key.clone(),
                Slot {
                    watermark: None,
                    last_decision: now,
                    last_mark_decision: now,
                    snapshot: None,
                },
            );
        }
        let slot = self.slots.get_mut(&key)?;
        if now < slot.last_decision {
            // The session clock regressed. Preserve the watermark while
            // clearing the estimate; a new causal mark is required.
            slot.snapshot = None;
            return None;
        }
        slot.last_decision = now;
        if let MarketEvent::MarkPrice(mark) = event {
            slot.last_mark_decision = now;
            // Never set a future watermark. Refuse duplicate and reordered
            // frames, even when the payload would be valid on its own.
            if mark.timestamp > now || slot.watermark.is_some_and(|last| mark.timestamp <= last) {
                slot.snapshot = None;
                return None;
            }
            slot.watermark = Some(mark.timestamp);
            slot.snapshot = NextFundingContext::from_live_mark(mark, instrument, now);
        }
        // A mark must precede its advertised boundary; no use at or after
        // settlement. The next valid newer frame may re-establish context.
        let result = slot
            .snapshot
            .as_ref()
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
