//! Owned, all-or-none USD-M position-risk observations. No manager or
//! cache lock is held during transport; this is not an admission gate.
use crate::wallet_clock::{Stamp, WalletClock, within_budget};
use apexes_core::{Instrument, UsdmPositionRiskObservation};
use chrono::{DateTime, Utc};
use std::collections::HashMap;
use std::sync::Mutex;
use std::time::Duration;

const MAX_AGE: Duration = Duration::from_secs(30);
pub(crate) const REFRESH_TIMEOUT: Duration = Duration::from_secs(25);
pub(crate) const MAX_CONCURRENT_READS: usize = 8;

type Times = (DateTime<Utc>, DateTime<Utc>);

struct Projection {
    started: Stamp,
    views: HashMap<String, UsdmPositionRiskObservation>,
}

#[derive(Default)]
struct State {
    active: bool,
    revoked: bool,
    clock: WalletClock,
    accepted: HashMap<String, Times>,
    projection: Option<Projection>,
}

impl State {
    fn advance(&mut self, stamp: Stamp) -> Option<DateTime<Utc>> {
        let Some(effective) = self.clock.advance(stamp) else {
            self.projection = None;
            self.revoked |= self.active;
            return None;
        };
        if self
            .projection
            .as_ref()
            .is_some_and(|p| !within_budget(stamp, effective, p.started, MAX_AGE))
        {
            self.projection = None;
        }
        Some(effective)
    }
}

/// No dynamic scope expansion or inference of missing position rows.
#[derive(Default)]
pub(crate) struct LiveUsdmPositionRisk {
    scope: Vec<Instrument>,
    state: Mutex<State>,
}

impl LiveUsdmPositionRisk {
    pub(crate) fn for_scope(instruments: &[Instrument]) -> Self {
        Self {
            scope: if crate::live_usdm_wallet::supported_scope(instruments) {
                instruments.to_vec()
            } else {
                Vec::new()
            },
            state: Mutex::new(State::default()),
        }
    }

    pub(crate) fn begin(&self, clock: impl FnOnce() -> Stamp) -> Option<Refresh<'_>> {
        if self.scope.is_empty() {
            return None;
        }
        let mut state = self.state.lock().ok()?;
        let started = clock();
        state.advance(started)?;
        if state.active {
            return None;
        }
        state.active = true;
        state.revoked = false;
        state.projection = None;
        Some(Refresh {
            cache: self,
            started,
            finished: false,
        })
    }

    pub(crate) fn observation(
        &self,
        instrument: &Instrument,
        decision: DateTime<Utc>,
        clock: impl FnOnce() -> Stamp,
    ) -> Option<UsdmPositionRiskObservation> {
        let mut state = self.state.try_lock().ok()?;
        let now = clock();
        let effective = state.advance(now)?;
        let projection = state.projection.as_ref()?;
        if decision > now.wall {
            return None;
        }
        let observation = projection.views.get(&instrument.symbol)?;
        (observation.matches_at(instrument, decision)
            && observation.matches_at(instrument, now.wall)
            && observation.matches_at(instrument, effective))
        .then(|| observation.clone())
    }
}

pub(crate) struct Refresh<'a> {
    cache: &'a LiveUsdmPositionRisk,
    started: Stamp,
    finished: bool,
}

impl Refresh<'_> {
    pub(crate) fn scope(&self) -> &[Instrument] {
        &self.cache.scope
    }

    pub(crate) fn finish(
        mut self,
        observations: Option<Vec<UsdmPositionRiskObservation>>,
        clock: impl FnOnce() -> Stamp,
    ) -> bool {
        let Ok(mut state) = self.cache.state.lock() else {
            return false;
        };
        let now = clock();
        self.finished = true;
        let effective = state.advance(now);
        state.active = false;
        let Some(effective) = effective else {
            return false;
        };
        if state.revoked || !within_budget(now, effective, self.started, REFRESH_TIMEOUT) {
            return false;
        }
        let Some(observations) = observations else {
            return false;
        };
        if observations.len() != self.scope().len() {
            return false;
        }
        let mut views = HashMap::with_capacity(observations.len());
        for observation in observations {
            let instrument = observation.instrument();
            if !self.scope().iter().any(|i| i == instrument)
                || !observation.matches_at(instrument, now.wall)
                || !observation.matches_at(instrument, effective)
            {
                return false;
            }
            let requested = observation.requested_at();
            let received = observation.received_at();
            if requested < self.started.wall
                || !state.clock.permits_request(requested)
                || state.accepted.get(&instrument.symbol).is_some_and(
                    |(old_request, old_receipt)| {
                        requested <= *old_request || received < *old_receipt
                    },
                )
            {
                return false;
            }
            if views
                .insert(instrument.symbol.clone(), observation)
                .is_some()
            {
                return false;
            }
        }
        state.accepted = views
            .iter()
            .map(|(symbol, value)| (symbol.clone(), (value.requested_at(), value.received_at())))
            .collect();
        state.projection = Some(Projection {
            started: self.started,
            views,
        });
        true
    }
}

impl Drop for Refresh<'_> {
    fn drop(&mut self) {
        if !self.finished
            && let Ok(mut state) = self.cache.state.lock()
        {
            state.active = false;
            state.projection = None;
        }
    }
}

#[cfg(test)]
pub(crate) mod tests;
