//! F04.03 — bounded read-only authenticated live commission observations.
//! Generation fencing prevents stale concurrent refreshes from restoring
//! superseded scope or evidence. No order admission authority.
use apexes_core::{AssetClass, FuturesFeeSchedule, Instrument, Venue};
use apexes_strategy::{CostObservation, CostSource};
use chrono::{DateTime, Utc};
use std::collections::HashMap;
use std::sync::RwLock;

const MAX_SYMBOLS: usize = 32;

pub(crate) fn fee_supported(instrument: &Instrument) -> bool {
    (instrument.venue == Venue::Binance
        && instrument.asset_class == AssetClass::Spot
        && instrument.multiplier == rust_decimal::Decimal::ONE)
        || FuturesFeeSchedule::supports(instrument)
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

    fn admit(&mut self, cost: CostObservation, now: DateTime<Utc>) -> bool {
        let expected = match self.instrument.asset_class {
            AssetClass::Spot => CostSource::LiveBinanceAccountCommission,
            AssetClass::Perpetual => CostSource::LiveBinanceUsdmCommission,
            _ => return false,
        };
        if cost.source() != expected
            || !cost.matches_instrument(&self.instrument)
            || !cost.is_fresh_at(now)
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

    fn observation(&self, instrument: &Instrument, now: DateTime<Utc>) -> Option<CostObservation> {
        if !self.available || &self.instrument != instrument {
            return None;
        }
        self.latest
            .as_ref()
            .filter(|cost| cost.is_fresh_at(now))
            .cloned()
    }
}

#[derive(Default)]
struct State {
    generation: u64,
    slots: HashMap<String, Slot>,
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

    pub(crate) fn observation(
        &self,
        instrument: &Instrument,
        now: DateTime<Utc>,
    ) -> Option<CostObservation> {
        self.state
            .try_read()
            .ok()?
            .slots
            .get(&instrument.symbol)?
            .observation(instrument, now)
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

    pub(crate) fn finish(
        mut self,
        results: Vec<(String, Result<CostObservation, String>)>,
        now: DateTime<Utc>,
    ) -> usize {
        self.finished = true;
        let Ok(mut state) = self.cache.state.write() else {
            return 0;
        };
        if state.generation != self.generation {
            return 0;
        }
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
                if slot.admit(cost, now) {
                    admitted += 1;
                }
            } else {
                slot.invalidate();
            }
        }
        admitted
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
