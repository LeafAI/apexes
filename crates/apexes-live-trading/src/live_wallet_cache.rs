//! F04.03 — session-local read-only Spot wallet observations.
//! Single-flight refresh, exact configured scope, causal observation
//! admission, and fail-closed cancellation. No order-admission authority.
use apexes_core::{
    Instrument, SpotWalletObservation, SpotWalletSnapshot, spot_wallet::wallet_pair,
};
use chrono::{DateTime, Utc};
use std::collections::{HashMap, HashSet};
use std::sync::RwLock;
use std::time::{Duration, Instant};

const MAX_SCOPE: usize = 32;
const MAX_AGE: Duration = Duration::from_secs(30);

#[derive(Debug, Clone, Copy)]
struct Clock {
    wall: DateTime<Utc>,
    mono: Instant,
}

impl Clock {
    fn elapsed(self, earlier: Self) -> Option<Duration> {
        Some(
            (self.wall - earlier.wall)
                .to_std()
                .ok()?
                .max(self.mono.checked_duration_since(earlier.mono)?),
        )
    }
}

fn normalized_scope(instruments: &[Instrument]) -> Option<Vec<Instrument>> {
    if instruments.is_empty() || instruments.len() > MAX_SCOPE {
        return None;
    }
    let mut symbols = HashSet::new();
    if instruments.iter().any(|instrument| {
        wallet_pair(instrument).is_none() || !symbols.insert(instrument.symbol.as_str())
    }) {
        return None;
    }
    let mut scope = instruments.to_vec();
    scope.sort_unstable_by(|left, right| left.symbol.cmp(&right.symbol));
    Some(scope)
}

#[derive(Debug)]
struct Projection {
    requested_at: DateTime<Utc>,
    received_at: DateTime<Utc>,
    started: Clock,
    // Do not retain unrelated account assets after a refresh. Missing
    // explicit balances leave that pair unavailable, not zero.
    pairs: HashMap<String, SpotWalletObservation>,
}

impl Projection {
    fn new(
        scope: &[Instrument],
        snapshot: &SpotWalletSnapshot,
        started: Clock,
        now: Clock,
    ) -> Option<Self> {
        if now.elapsed(started)? > MAX_AGE {
            return None;
        }
        let pairs: HashMap<_, _> = scope
            .iter()
            .filter_map(|instrument| {
                let view = snapshot.observation(instrument, now.wall)?;
                Some((instrument.symbol.clone(), view))
            })
            .collect();
        let first = pairs.values().next()?;
        // A response from before this refresh's request cannot be replayed
        // as fresh gateway evidence, even if still within the age limit.
        if first.requested_at < started.wall {
            return None;
        }
        Some(Self {
            requested_at: first.requested_at,
            received_at: first.received_at,
            started,
            pairs,
        })
    }
}

#[derive(Default)]
struct State {
    scope: Vec<Instrument>,
    projection: Option<Projection>,
    // Retain only time watermarks, not stale financial amounts.
    watermark: Option<(DateTime<Utc>, DateTime<Utc>)>,
    active: bool,
    obsolete: bool,
    clock: Option<Clock>,
    recovery_after: Option<DateTime<Utc>>,
}

impl State {
    fn advance(&mut self, now: Clock) -> bool {
        if let Some(previous) = self.clock
            && now.elapsed(previous).is_none()
        {
            self.recovery_after = Some(previous.wall);
            self.invalidate();
            self.obsolete |= self.active;
            return false;
        }
        self.clock = Some(now);
        if self.projection.as_ref().is_some_and(|p| {
            now.elapsed(p.started).is_none_or(|age| age > MAX_AGE)
                || now.wall - p.requested_at > apexes_core::spot_wallet::SPOT_WALLET_MAX_AGE
        }) {
            self.invalidate();
        }
        true
    }

    fn invalidate(&mut self) {
        self.projection = None;
    }

    fn replace_scope(&mut self, scope: Vec<Instrument>) {
        if self.scope != scope {
            self.scope = scope;
            self.invalidate();
            self.obsolete |= self.active;
        }
    }

    fn accept(&mut self, projection: Projection) -> bool {
        if self
            .recovery_after
            .is_some_and(|at| projection.requested_at <= at)
            || self.watermark.is_some_and(|(requested, received)| {
                projection.requested_at <= requested || projection.received_at < received
            })
        {
            self.invalidate();
            return false;
        }
        self.watermark = Some((projection.requested_at, projection.received_at));
        self.projection = Some(projection);
        true
    }
}

#[derive(Default)]
pub(crate) struct LiveWalletCache {
    state: RwLock<State>,
}

impl LiveWalletCache {
    /// Do not run multiple account requests concurrently. A duplicate
    /// request for the same scope is skipped; a conflicting request revokes
    /// the old ticket and observations without starting another query.
    pub(crate) fn begin_with_clock(
        &self,
        instruments: &[Instrument],
        clock: impl FnOnce() -> (DateTime<Utc>, Instant),
    ) -> Option<WalletRefresh<'_>> {
        let scope = normalized_scope(instruments);
        let mut state = self.state.write().ok()?;
        let (wall, mono) = clock();
        let started = Clock { wall, mono };
        if !state.advance(started) {
            return None;
        }
        let Some(scope) = scope else {
            state.replace_scope(Vec::new());
            state.invalidate();
            return None;
        };
        state.replace_scope(scope);
        if state.active {
            return None;
        }
        state.active = true;
        state.obsolete = false;
        Some(WalletRefresh {
            cache: self,
            scope: state.scope.clone(),
            started,
            finished: false,
        })
    }

    pub(crate) fn observation_with_clock(
        &self,
        instrument: &Instrument,
        decision: DateTime<Utc>,
        clock: impl FnOnce() -> (DateTime<Utc>, Instant),
    ) -> Option<SpotWalletObservation> {
        let mut state = self.state.try_write().ok()?;
        let (wall, mono) = clock();
        if !state.advance(Clock { wall, mono }) || decision > wall {
            return None;
        }
        if !state.scope.iter().any(|selected| selected == instrument) {
            return None;
        }
        let view = *state.projection.as_ref()?.pairs.get(&instrument.symbol)?;
        (view.matches_at(instrument, decision) && view.valid_at(wall)).then_some(view)
    }

    #[cfg(test)]
    pub(crate) fn begin(
        &self,
        instruments: &[Instrument],
        started: DateTime<Utc>,
    ) -> Option<WalletRefresh<'_>> {
        self.begin_with_clock(instruments, || (started, Instant::now()))
    }

    #[cfg(test)]
    pub(crate) fn observation(
        &self,
        instrument: &Instrument,
        decision: DateTime<Utc>,
        wall: DateTime<Utc>,
    ) -> Option<SpotWalletObservation> {
        self.observation_with_clock(instrument, decision, || (wall, Instant::now()))
    }
}

/// The sole outstanding request owns this ticket. Dropping it on
/// cancellation or panic invalidates the cached observation and frees
/// the slot. It never holds a lock across network work.
pub(crate) struct WalletRefresh<'a> {
    cache: &'a LiveWalletCache,
    scope: Vec<Instrument>,
    started: Clock,
    finished: bool,
}

impl WalletRefresh<'_> {
    pub(crate) fn scope(&self) -> &[Instrument] {
        &self.scope
    }

    pub(crate) fn finish_with_clock(
        mut self,
        snapshot: Option<SpotWalletSnapshot>,
        clock: impl FnOnce() -> (DateTime<Utc>, Instant),
    ) -> bool {
        self.finished = true;
        let Ok(mut state) = self.cache.state.write() else {
            return false;
        };
        let (wall, mono) = clock();
        let now = Clock { wall, mono };
        let valid = state.advance(now);
        state.active = false;
        if !valid || state.obsolete || state.scope != self.scope {
            state.invalidate();
            return false;
        }
        if let Some(projection) =
            snapshot.and_then(|snapshot| Projection::new(&self.scope, &snapshot, self.started, now))
        {
            state.accept(projection)
        } else {
            state.invalidate();
            false
        }
    }

    #[cfg(test)]
    pub(crate) fn finish(self, snapshot: Option<SpotWalletSnapshot>, now: DateTime<Utc>) -> bool {
        self.finish_with_clock(snapshot, || (now, Instant::now()))
    }
}

impl Drop for WalletRefresh<'_> {
    fn drop(&mut self) {
        if !self.finished
            && let Ok(mut state) = self.cache.state.write()
        {
            state.active = false;
            state.invalidate();
        }
    }
}

#[cfg(test)]
mod tests;
