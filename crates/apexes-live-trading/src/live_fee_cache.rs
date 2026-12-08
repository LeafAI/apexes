//! F04.03 — bounded read-only authenticated live commission observations.
//! Generation fencing prevents stale concurrent refreshes from restoring
//! superseded scope or evidence. No order admission authority.
use apexes_core::{AssetClass, FuturesFeeSchedule, Instrument};
use apexes_strategy::{CostObservation, CostSource};
use chrono::{DateTime, TimeDelta, Utc};
use std::collections::HashMap;
use std::sync::RwLock;
use std::time::Instant;

const MAX_SYMBOLS: usize = 32;

pub(crate) fn fee_supported(instrument: &Instrument) -> bool {
    (apexes_core::spot_wallet::wallet_pair(instrument).is_some()
        || FuturesFeeSchedule::supports(instrument))
        && instrument.tick_size > rust_decimal::Decimal::ZERO
        && instrument.lot_size > rust_decimal::Decimal::ZERO
}

#[derive(Debug)]
struct Slot {
    instrument: Instrument,
    // Keep the latest accepted observation as a watermark even when a
    // request fails. A stale response cannot resurrect a refused sample.
    latest: Option<CostObservation>,
    available: bool,
}

impl Slot {
    fn invalidate(&mut self) {
        self.available = false;
    }

    fn admit(
        &mut self,
        cost: CostObservation,
        now: DateTime<Utc>,
        effective: DateTime<Utc>,
    ) -> bool {
        let expected = match self.instrument.asset_class {
            AssetClass::Spot => CostSource::LiveBinanceAccountCommission,
            AssetClass::Perpetual => CostSource::LiveBinanceUsdmCommission,
            _ => return false,
        };
        if cost.source() != expected
            || !cost.matches_instrument(&self.instrument)
            || !cost.is_fresh_at(now)
            || !cost.is_fresh_at(effective)
        {
            self.invalidate();
            return false;
        }
        if let Some(previous) = &self.latest
            && (cost.observed_at() < previous.observed_at()
                || (cost.observed_at() == previous.observed_at()
                    && (!self.available || &cost != previous)))
        {
            self.invalidate();
            return false;
        }
        self.latest = Some(cost);
        self.available = true;
        true
    }

    fn expire(&mut self, effective: DateTime<Utc>) {
        if self.available
            && !self
                .latest
                .as_ref()
                .is_some_and(|cost| cost.is_fresh_at(effective))
        {
            self.invalidate();
        }
    }

    fn observation(&self, instrument: &Instrument) -> Option<CostObservation> {
        if !self.available || &self.instrument != instrument {
            return None;
        }
        self.latest.clone()
    }
}

#[derive(Default)]
struct State {
    generation: u64,
    slots: HashMap<String, Slot>,
    wall: Option<DateTime<Utc>>,
    monotonic: Option<Instant>,
    effective_wall: Option<DateTime<Utc>>,
    clock_refused: bool,
    recovery_after: Option<DateTime<Utc>>,
}

impl State {
    fn refuse_clock(&mut self) {
        self.recovery_after = self.effective_wall.or(self.wall);
        self.clock_refused = true;
        for slot in self.slots.values_mut() {
            slot.invalidate();
        }
    }

    fn advance(&mut self, now: DateTime<Utc>, mono: Instant) -> Option<DateTime<Utc>> {
        if self.wall.is_some_and(|wall| now < wall)
            || self.monotonic.is_some_and(|previous| mono < previous)
        {
            self.refuse_clock();
            return None;
        }
        // A session-wide clock floor survives scope churn and new fee receipts.
        // A per-slot timer alone can be reset by a newer but already-old receipt
        // when the wall clock is stalled or slower than monotonic elapsed time.
        let effective = match (self.effective_wall, self.monotonic) {
            (Some(previous), Some(start)) => {
                let projected = mono
                    .checked_duration_since(start)
                    .and_then(|elapsed| TimeDelta::from_std(elapsed).ok())
                    .and_then(|elapsed| previous.checked_add_signed(elapsed));
                let Some(projected) = projected else {
                    self.refuse_clock();
                    return None;
                };
                now.max(projected)
            }
            _ => now,
        };
        self.wall = Some(now);
        self.monotonic = Some(mono);
        self.effective_wall = Some(effective);
        for slot in self.slots.values_mut() {
            slot.expire(effective);
        }
        Some(effective)
    }
}

/// Readers never wait on a refresh or the OMS manager lock.
#[derive(Default)]
pub(crate) struct LiveFeeCache {
    state: RwLock<State>,
}

fn select(instruments: &[Instrument]) -> Option<Vec<Instrument>> {
    let mut selected = Vec::new();
    for instrument in instruments.iter().filter(|i| fee_supported(i)) {
        if selected.len() == MAX_SYMBOLS {
            return None;
        }
        selected.push(instrument);
    }
    // The strategy callback is symbol keyed. An unsupported instrument with
    // the same symbol is also ambiguity, not permission to select one.
    let mut counts: HashMap<&str, usize> = selected
        .iter()
        .map(|instrument| (instrument.symbol.as_str(), 0))
        .collect();
    for instrument in instruments {
        if let Some(count) = counts.get_mut(instrument.symbol.as_str()) {
            *count = (*count + 1).min(2);
        }
    }
    Some(
        selected
            .into_iter()
            .filter(|i| counts.get(i.symbol.as_str()) == Some(&1))
            .cloned()
            .collect(),
    )
}

impl LiveFeeCache {
    pub(crate) fn begin(&self, instruments: &[Instrument]) -> Option<Refresh<'_>> {
        let scope = select(instruments);
        let mut state = self.state.write().ok()?;
        let Some(generation) = state.generation.checked_add(1) else {
            state.slots.clear();
            return None;
        };
        state.generation = generation;
        state.clock_refused = false;
        let Some(scope) = scope else {
            // An oversized new configuration invalidates previous scope.
            state.slots.clear();
            return None;
        };
        let mut previous = std::mem::take(&mut state.slots);
        for instrument in &scope {
            let slot = previous
                .remove(&instrument.symbol)
                .filter(|slot| slot.instrument == *instrument)
                .unwrap_or_else(|| Slot {
                    instrument: instrument.clone(),
                    latest: None,
                    available: false,
                });
            state.slots.insert(instrument.symbol.clone(), slot);
        }
        Some(Refresh {
            cache: self,
            generation,
            scope,
            finished: false,
        })
    }

    pub(crate) fn observation_with_clock(
        &self,
        instrument: &Instrument,
        clock: impl FnOnce() -> (DateTime<Utc>, Instant),
    ) -> Option<CostObservation> {
        let mut state = self.state.try_write().ok()?;
        let (now, mono) = clock();
        state.advance(now, mono)?;
        state.slots.get(&instrument.symbol)?.observation(instrument)
    }

    #[cfg(test)]
    fn observation(&self, instrument: &Instrument, now: DateTime<Utc>) -> Option<CostObservation> {
        self.observation_with_clock(instrument, || (now, Instant::now()))
    }
}

/// Drop invalidates the active generation on cancellation, panic or request
/// acquisition failure. An older ticket can never clear a newer generation.
pub(crate) struct Refresh<'a> {
    cache: &'a LiveFeeCache,
    generation: u64,
    scope: Vec<Instrument>,
    finished: bool,
}

impl Refresh<'_> {
    pub(crate) fn scope(&self) -> &[Instrument] {
        &self.scope
    }

    pub(crate) fn finish_with_clock(
        mut self,
        results: Vec<(String, Result<CostObservation, String>)>,
        clock: impl FnOnce() -> (DateTime<Utc>, Instant),
    ) -> usize {
        self.finished = true;
        let Ok(mut state) = self.cache.state.write() else {
            return 0;
        };
        if state.generation != self.generation {
            return 0;
        }
        let (now, mono) = clock();
        let Some(effective) = state.advance(now, mono) else {
            return 0;
        };
        if state.clock_refused {
            return 0;
        }
        let recovery_after = state.recovery_after;
        // Collect without selecting an arbitrary duplicate. Missing results
        // (including failed join tasks) are treated as explicit unavailability.
        let mut by_symbol = HashMap::new();
        for (symbol, result) in results {
            if !state.slots.contains_key(&symbol) {
                continue;
            }
            let observation = result.ok();
            by_symbol
                .entry(symbol)
                .and_modify(|value| *value = None)
                .or_insert(observation);
        }
        let mut admitted = 0;
        for (symbol, slot) in &mut state.slots {
            if let Some(cost) = by_symbol.remove(symbol).flatten() {
                if recovery_after
                    .is_some_and(|boundary| cost.observed_at().is_none_or(|at| at <= boundary))
                {
                    slot.invalidate();
                    continue;
                }
                if slot.admit(cost, now, effective) {
                    admitted += 1;
                }
            } else {
                slot.invalidate();
            }
        }
        admitted
    }

    #[cfg(test)]
    fn finish(
        self,
        results: Vec<(String, Result<CostObservation, String>)>,
        now: DateTime<Utc>,
    ) -> usize {
        self.finish_with_clock(results, || (now, Instant::now()))
    }
}

impl Drop for Refresh<'_> {
    fn drop(&mut self) {
        if self.finished {
            return;
        }
        if let Ok(mut state) = self.cache.state.write()
            && state.generation == self.generation
        {
            for slot in state.slots.values_mut() {
                slot.invalidate();
            }
        }
    }
}

#[cfg(test)]
mod tests;
