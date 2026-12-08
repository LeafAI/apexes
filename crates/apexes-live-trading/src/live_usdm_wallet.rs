//! Owned session USD-M wallet view. No lock is held across gateway I/O.
use apexes_core::{FuturesFeeSchedule, Instrument, UsdmWalletObservation, UsdmWalletSnapshot};
use chrono::{DateTime, Utc};
use std::collections::{HashMap, HashSet};
use std::sync::Mutex;
use std::time::{Duration, Instant};

const MAX_SCOPE: usize = 32;
const MAX_AGE: Duration = Duration::from_secs(30);

#[derive(Clone, Copy)]
pub(crate) struct Stamp {
    wall: DateTime<Utc>,
    mono: Instant,
}
impl Stamp {
    pub(crate) fn now() -> Self {
        Self {
            wall: Utc::now(),
            mono: Instant::now(),
        }
    }

    fn age(self, earlier: Self) -> Option<Duration> {
        Some(
            (self.wall - earlier.wall)
                .to_std()
                .ok()?
                .max(self.mono.checked_duration_since(earlier.mono)?),
        )
    }
}

pub(crate) fn supported_scope(instruments: &[Instrument]) -> bool {
    !instruments.is_empty() && instruments.len() <= MAX_SCOPE && {
        let mut symbols = HashSet::new();
        instruments.iter().all(|i| {
            FuturesFeeSchedule::supports(i)
                && i.tick_size > rust_decimal::Decimal::ZERO
                && i.lot_size > rust_decimal::Decimal::ZERO
                && symbols.insert(i.symbol.as_str())
        })
    }
}

struct Projection {
    started: Stamp,
    views: HashMap<String, UsdmWalletObservation>,
}

#[derive(Default)]
struct State {
    active: bool,
    revoked: bool,
    projection: Option<Projection>,
    clock: Option<Stamp>,
    accepted: Option<(DateTime<Utc>, DateTime<Utc>)>,
}

impl State {
    fn advance(&mut self, stamp: Stamp) -> bool {
        if self
            .clock
            .is_some_and(|previous| stamp.age(previous).is_none())
        {
            self.projection = None;
            self.revoked |= self.active;
            return false;
        }
        self.clock = Some(stamp);
        true
    }
}

/// Immutable all-USD-M session inventory, not a caller-selected arbitrary pair.
#[derive(Default)]
pub(crate) struct LiveUsdmWallet {
    scope: Vec<Instrument>,
    state: Mutex<State>,
}
impl LiveUsdmWallet {
    pub(crate) fn for_scope(instruments: &[Instrument]) -> Self {
        Self {
            scope: if supported_scope(instruments) {
                instruments.to_vec()
            } else {
                Vec::new()
            },
            state: Mutex::new(State::default()),
        }
    }

    pub(crate) fn enabled(&self) -> bool {
        !self.scope.is_empty()
    }

    pub(crate) fn begin(&self, clock: impl FnOnce() -> Stamp) -> Option<Refresh<'_>> {
        if !self.enabled() {
            return None;
        }
        let mut state = self.state.lock().ok()?;
        let started = clock();
        if !state.advance(started) || state.active {
            return None;
        }
        // Starting a new request explicitly withdraws previous evidence.
        state.projection = None;
        state.active = true;
        state.revoked = false;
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
    ) -> Option<UsdmWalletObservation> {
        let mut state = self.state.try_lock().ok()?;
        let now = clock();
        if !state.advance(now) {
            return None;
        }
        let projection = state.projection.as_ref()?;
        if now.age(projection.started).is_none_or(|age| age > MAX_AGE) {
            state.projection = None;
            return None;
        }
        if decision > now.wall {
            return None;
        }
        let view = projection.views.get(&instrument.symbol)?;
        (view.matches_at(instrument, decision) && view.matches_at(instrument, now.wall))
            .then(|| view.clone())
    }
}

pub(crate) struct Refresh<'a> {
    cache: &'a LiveUsdmWallet,
    started: Stamp,
    finished: bool,
}

impl Refresh<'_> {
    pub(crate) fn scope(&self) -> &[Instrument] {
        &self.cache.scope
    }

    pub(crate) fn finish(
        mut self,
        snapshot: Option<UsdmWalletSnapshot>,
        clock: impl FnOnce() -> Stamp,
    ) -> bool {
        let mut state = match self.cache.state.lock() {
            Ok(state) => state,
            Err(_) => return false,
        };
        let now = clock();
        self.finished = true;
        let valid_clock = state.advance(now);
        state.active = false;
        if !valid_clock || state.revoked || now.age(self.started).is_none_or(|age| age > MAX_AGE) {
            return false;
        }
        let Some(snapshot) = snapshot else {
            return false;
        };
        let views: HashMap<_, _> = self
            .scope()
            .iter()
            .filter_map(|instrument| {
                let observation = snapshot.observation(instrument, now.wall)?;
                Some((instrument.symbol.clone(), observation))
            })
            .collect();
        let Some(first) = views.values().next() else {
            return false;
        };
        let requested = first.requested_at();
        let received = first.received_at();
        if requested < self.started.wall
            || state
                .accepted
                .is_some_and(|(r, c)| requested <= r || received < c)
        {
            return false;
        }
        state.accepted = Some((requested, received));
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
mod tests;
