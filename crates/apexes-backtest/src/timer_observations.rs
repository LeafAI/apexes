//! Versioned notification-only timer/market transcript. Each turn preserves
//! the complete due batch, followed by an optional market observation.
//! Runtime capture and offline replay retain timing evidence only, not
//! proof of source completeness. Legacy market-only receipts are unchanged.

use apexes_core::{ApexesError, MarketEvent, Venue};
use apexes_strategy::{
    Strategy,
    timer::{MAX_EVIDENCE_TIMERS, TimerObservation, TimerScheduleState},
};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::HashSet;

const MAX_TURNS: usize = 8192;
const MAX_TIMERS: usize = MAX_EVIDENCE_TIMERS;
const MAX_TURN_BYTES: usize = 1024 * 1024;
const MAX_BYTES: usize = 64 * 1024 * 1024;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TimerTurn {
    pub ordinal: u64,
    pub observed_at: DateTime<Utc>,
    pub due: Vec<TimerObservation>,
    pub market: Option<MarketEvent>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TimerReceipt {
    pub version: u32,
    pub started_at: DateTime<Utc>,
    pub capacity: usize,
    pub turns: usize,
    pub sha256: String,
}

#[derive(Debug)]
pub enum TimerReplayError {
    Capacity,
    Order,
    Scope,
    Encoding,
    Receipt,
    Schedule,
    Callback(ApexesError),
}

impl std::fmt::Display for TimerReplayError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Capacity => f.write_str("timer transcript exceeds capacity or is empty"),
            Self::Order => f.write_str("invalid timer transcript order or time"),
            Self::Scope => f.write_str("invalid market scope or shape"),
            Self::Encoding => f.write_str("timer transcript encoding failed"),
            Self::Receipt => f.write_str("timer transcript does not match the selected receipt"),
            Self::Schedule => f.write_str("strategy timer capability or due batch differs"),
            Self::Callback(error) => write!(f, "strategy callback refused: {error}"),
        }
    }
}
impl std::error::Error for TimerReplayError {}
impl From<ApexesError> for TimerReplayError {
    fn from(error: ApexesError) -> Self {
        Self::Callback(error)
    }
}

fn encode_turn(turn: &TimerTurn, previous_bytes: usize) -> Result<Vec<u8>, TimerReplayError> {
    crate::bounded_evidence_json::encode(
        turn,
        MAX_TURN_BYTES.min(MAX_BYTES.saturating_sub(previous_bytes)),
    )
    .map_err(|error| match error {
        crate::bounded_evidence_json::EncodeError::Capacity => TimerReplayError::Capacity,
        crate::bounded_evidence_json::EncodeError::Encoding => TimerReplayError::Encoding,
    })
}

fn valid_sha256(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

impl TimerReceipt {
    /// Cheap independent receipt preflight before loading the capture.
    pub fn validate_metadata(&self) -> Result<(), TimerReplayError> {
        if self.version != 1
            || self.capacity == 0
            || self.capacity > MAX_TIMERS
            || self.turns == 0
            || self.turns > MAX_TURNS
            || !valid_sha256(&self.sha256)
        {
            return Err(TimerReplayError::Receipt);
        }
        Ok(())
    }

    /// Scope, start time and capacity are committed along with exact turn order.
    pub fn build(
        started_at: DateTime<Utc>,
        capacity: usize,
        scope: &[(Venue, String)],
        turns: &[TimerTurn],
    ) -> Result<Self, TimerReplayError> {
        use TimerReplayError as E;
        if capacity == 0 || capacity > MAX_TIMERS || turns.is_empty() || turns.len() > MAX_TURNS {
            return Err(E::Capacity);
        }
        if scope.is_empty()
            || scope.len() > 128
            || scope
                .iter()
                .any(|(_, s)| s.is_empty() || s.len() > 128 || s.chars().any(char::is_control))
        {
            return Err(E::Scope);
        }
        let allowed: HashSet<_> = scope.iter().map(|(v, s)| (*v, s.as_str())).collect();
        if allowed.len() != scope.len() {
            return Err(E::Scope);
        }
        let mut sorted = scope.to_vec();
        sorted.sort_by_key(|(venue, symbol)| (format!("{venue:?}"), symbol.clone()));
        let mut hash = Sha256::new();
        hash.update(b"apexes-timer-market-turns-v1\0");
        let header =
            serde_json::to_vec(&(started_at, capacity, sorted)).map_err(|_| E::Encoding)?;
        hash.update((header.len() as u64).to_be_bytes());
        hash.update(header);
        let mut previous = started_at;
        let mut seen = HashSet::new();
        let mut total = 0usize;
        for (index, turn) in turns.iter().enumerate() {
            if turn.ordinal != index as u64 + 1
                || turn.observed_at < previous
                || (turn.due.is_empty() && turn.market.is_none())
                || (!turn.due.is_empty() && turn.observed_at == previous)
            {
                return Err(E::Order);
            }
            if turn.due.len() > capacity {
                return Err(E::Capacity);
            }
            let mut prior = None;
            for timer in &turn.due {
                let key = (timer.scheduled_at, timer.id);
                if timer.observed_at != turn.observed_at
                    || timer.scheduled_at <= previous
                    || timer.scheduled_at > turn.observed_at
                    || prior.is_some_and(|p| key <= p)
                    || !seen.insert(timer.id)
                {
                    return Err(E::Order);
                }
                prior = Some(key);
            }
            if let Some(event) = &turn.market {
                if !allowed.contains(&(event.venue(), event.symbol()))
                    || matches!(event, MarketEvent::Bar(b) if b.close_time <= b.open_time)
                    || matches!(event, MarketEvent::Depth(d) if d.bids.len() > 4096 || d.asks.len() > 4096 || d.validate_source_range().is_err())
                    || matches!(event, MarketEvent::Trade(t) if t.trade_id.as_ref().is_some_and(|id| id.len() > 256))
                {
                    return Err(E::Scope);
                }
                if crate::market_data_source::observation_timestamp(event) > turn.observed_at {
                    return Err(E::Order);
                }
            }
            let bytes = encode_turn(turn, total)?;
            total = total.checked_add(bytes.len()).ok_or(E::Capacity)?;
            hash.update((bytes.len() as u64).to_be_bytes());
            hash.update(bytes);
            previous = turn.observed_at;
        }
        Ok(Self {
            version: 1,
            started_at,
            capacity,
            turns: turns.len(),
            sha256: format!("{:x}", hash.finalize()),
        })
    }

    pub fn verify(
        &self,
        scope: &[(Venue, String)],
        turns: &[TimerTurn],
    ) -> Result<(), TimerReplayError> {
        self.validate_metadata()?;
        if self.turns != turns.len()
            || &Self::build(self.started_at, self.capacity, scope, turns)? != self
        {
            return Err(TimerReplayError::Receipt);
        }
        Ok(())
    }
}

/// Independently selected receipt for the exact pending schedule at the
/// end of a verified timing transcript. A structurally valid snapshot is
/// not necessarily the schedule generated by the strategy; replay must
/// qualify that equality separately. This is not a managed checkpoint.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PendingTimerReceipt {
    pub version: u32,
    pub transcript_sha256: String,
    pub sha256: String,
}

impl PendingTimerReceipt {
    /// Cheap structural check; the actual state and receipt still need verification.
    pub fn validate_metadata(&self) -> Result<(), TimerReplayError> {
        if self.version != 1
            || !valid_sha256(&self.transcript_sha256)
            || !valid_sha256(&self.sha256)
        {
            return Err(TimerReplayError::Receipt);
        }
        Ok(())
    }

    pub fn build(
        receipt: &TimerReceipt,
        scope: &[(Venue, String)],
        turns: &[TimerTurn],
        state: &TimerScheduleState,
    ) -> Result<Self, TimerReplayError> {
        receipt.verify(scope, turns)?;
        state.validate().map_err(|_| TimerReplayError::Schedule)?;
        let last = turns.last().ok_or(TimerReplayError::Capacity)?;
        if state.watermark != last.observed_at || state.capacity != receipt.capacity {
            return Err(TimerReplayError::Schedule);
        }
        let pending: HashSet<_> = state.pending.iter().map(|t| t.id).collect();
        if turns
            .iter()
            .flat_map(|turn| &turn.due)
            .any(|t| t.id.get() == 0 || t.id.get() > state.last_id || pending.contains(&t.id))
        {
            return Err(TimerReplayError::Schedule);
        }
        let bytes =
            serde_json::to_vec(&(receipt, state)).map_err(|_| TimerReplayError::Encoding)?;
        let mut hash = Sha256::new();
        hash.update(b"apexes-pending-timer-state-v1\0");
        hash.update((bytes.len() as u64).to_be_bytes());
        hash.update(bytes);
        Ok(Self {
            version: 1,
            transcript_sha256: receipt.sha256.clone(),
            sha256: format!("{:x}", hash.finalize()),
        })
    }

    pub fn verify(
        &self,
        receipt: &TimerReceipt,
        scope: &[(Venue, String)],
        turns: &[TimerTurn],
        state: &TimerScheduleState,
    ) -> Result<(), TimerReplayError> {
        self.validate_metadata()?;
        if &Self::build(receipt, scope, turns, state)? != self {
            return Err(TimerReplayError::Receipt);
        }
        Ok(())
    }
}

/// Actual completed runtime turns. The receipt covers timing observations
/// only, not fills, strategy state, pending timers or a recoverable checkpoint.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CapturedTimerTurns {
    pub receipt: TimerReceipt,
    pub turns: Vec<TimerTurn>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct DurableTimerEnvelope {
    version: u32,
    capture: CapturedTimerTurns,
}

impl CapturedTimerTurns {
    /// Maximum canonical envelope size, including JSON delimiters and header.
    pub const MAX_DURABLE_BYTES: usize = MAX_BYTES + MAX_TURNS + 4096;

    /// Canonical versioned timing-only evidence. Scope is selected separately,
    /// and must match the receipt. This is not a recovery checkpoint.
    pub fn encode_durable(&self, scope: &[(Venue, String)]) -> Result<Vec<u8>, TimerReplayError> {
        self.receipt.verify(scope, &self.turns)?;
        #[derive(Serialize)]
        struct Envelope<'a> {
            version: u32,
            capture: &'a CapturedTimerTurns,
        }
        crate::bounded_evidence_json::encode(
            &Envelope {
                version: 1,
                capture: self,
            },
            Self::MAX_DURABLE_BYTES,
        )
        .map_err(|error| match error {
            crate::bounded_evidence_json::EncodeError::Capacity => TimerReplayError::Capacity,
            crate::bounded_evidence_json::EncodeError::Encoding => TimerReplayError::Encoding,
        })
    }

    /// Refuse noncanonical or altered bytes and mismatched independent receipt.
    pub fn decode_verified(
        bytes: &[u8],
        expected: &TimerReceipt,
        scope: &[(Venue, String)],
    ) -> Result<Self, TimerReplayError> {
        if bytes.is_empty() || bytes.len() > Self::MAX_DURABLE_BYTES {
            return Err(TimerReplayError::Capacity);
        }
        let envelope: DurableTimerEnvelope =
            serde_json::from_slice(bytes).map_err(|_| TimerReplayError::Encoding)?;
        if envelope.version != 1 {
            return Err(TimerReplayError::Encoding);
        }
        if &envelope.capture.receipt != expected {
            return Err(TimerReplayError::Receipt);
        }
        if envelope.capture.encode_durable(scope)? != bytes {
            return Err(TimerReplayError::Encoding);
        }
        Ok(envelope.capture)
    }

    /// Verify before creating an exclusive new file and sync file/directory.
    /// Failure is not acknowledgement; a partial new file may remain.
    pub fn retain_verified_new(
        &self,
        path: &std::path::Path,
        expected: &TimerReceipt,
        scope: &[(Venue, String)],
    ) -> std::io::Result<()> {
        use std::io;
        if &self.receipt != expected {
            return Err(io::Error::other(TimerReplayError::Receipt));
        }
        let bytes = self.encode_durable(scope).map_err(io::Error::other)?;
        retain_new_bytes(path, &bytes)
    }
}

/// Completed explicit-stop timing and actual closing pending schedule.
/// The receipt binds both; it does not authenticate a stop request, cover
/// execution callbacks or grant checkpoint recovery authority.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CapturedPendingTimers {
    pub version: u32,
    pub capture: CapturedTimerTurns,
    pub pending: TimerScheduleState,
    pub receipt: PendingTimerReceipt,
}

impl CapturedPendingTimers {
    pub const MAX_DURABLE_BYTES: usize = CapturedTimerTurns::MAX_DURABLE_BYTES + 256 * 1024;

    pub fn verify(
        &self,
        expected: &PendingTimerReceipt,
        scope: &[(Venue, String)],
    ) -> Result<(), TimerReplayError> {
        if self.version != 1 || &self.receipt != expected {
            return Err(TimerReplayError::Receipt);
        }
        expected.verify(
            &self.capture.receipt,
            scope,
            &self.capture.turns,
            &self.pending,
        )
    }

    pub fn encode_durable(&self, scope: &[(Venue, String)]) -> Result<Vec<u8>, TimerReplayError> {
        self.verify(&self.receipt, scope)?;
        crate::bounded_evidence_json::encode(self, Self::MAX_DURABLE_BYTES).map_err(|error| {
            match error {
                crate::bounded_evidence_json::EncodeError::Capacity => TimerReplayError::Capacity,
                crate::bounded_evidence_json::EncodeError::Encoding => TimerReplayError::Encoding,
            }
        })
    }

    pub fn decode_verified(
        bytes: &[u8],
        expected: &PendingTimerReceipt,
        scope: &[(Venue, String)],
    ) -> Result<Self, TimerReplayError> {
        if bytes.is_empty() || bytes.len() > Self::MAX_DURABLE_BYTES {
            return Err(TimerReplayError::Capacity);
        }
        let evidence: Self =
            serde_json::from_slice(bytes).map_err(|_| TimerReplayError::Encoding)?;
        evidence.verify(expected, scope)?;
        if serde_json::to_vec(&evidence).map_err(|_| TimerReplayError::Encoding)? != bytes {
            return Err(TimerReplayError::Encoding);
        }
        Ok(evidence)
    }

    /// Exclusive new private file, synced together with its directory.
    /// A partial file after I/O failure is not acknowledged evidence.
    pub fn retain_verified_new(
        &self,
        path: &std::path::Path,
        expected: &PendingTimerReceipt,
        scope: &[(Venue, String)],
    ) -> std::io::Result<()> {
        self.verify(expected, scope)
            .map_err(std::io::Error::other)?;
        let bytes = self.encode_durable(scope).map_err(std::io::Error::other)?;
        retain_new_bytes(path, &bytes)
    }
}

pub(crate) fn retain_new_bytes(path: &std::path::Path, bytes: &[u8]) -> std::io::Result<()> {
    use std::io::Write;
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| std::path::Path::new("."));
    let directory = std::fs::File::open(parent)?;
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let mut output = options.open(path)?;
    output.write_all(bytes)?;
    output.sync_all()?;
    directory.sync_all()
}

pub(crate) struct TimerCapture {
    started_at: DateTime<Utc>,
    capacity: usize,
    scope: Vec<(Venue, String)>,
    turns: Vec<TimerTurn>,
    bytes: usize,
}

impl TimerCapture {
    pub(crate) fn new(
        started_at: DateTime<Utc>,
        capacity: usize,
        scope: Vec<(Venue, String)>,
    ) -> Self {
        Self {
            started_at,
            capacity,
            scope,
            turns: Vec::new(),
            bytes: 0,
        }
    }

    pub(crate) fn completed_turns(&self) -> usize {
        self.turns.len()
    }

    pub(crate) fn record(
        &mut self,
        observed_at: DateTime<Utc>,
        due: Vec<TimerObservation>,
        market: Option<MarketEvent>,
    ) -> Result<(), TimerReplayError> {
        if self.turns.len() >= MAX_TURNS || due.len() > self.capacity {
            return Err(TimerReplayError::Capacity);
        }
        let turn = TimerTurn {
            ordinal: self.turns.len() as u64 + 1,
            observed_at,
            due,
            market,
        };
        // The completed turn is serialized once for the incremental bound.
        let bytes = encode_turn(&turn, self.bytes)?.len();
        let total = self
            .bytes
            .checked_add(bytes)
            .ok_or(TimerReplayError::Capacity)?;
        self.bytes = total;
        self.turns.push(turn);
        Ok(())
    }

    pub(crate) fn finish_pending(
        self,
        schedule: &apexes_strategy::timer::TimerSchedule,
    ) -> Result<CapturedPendingTimers, TimerReplayError> {
        let pending = schedule
            .snapshot()
            .map_err(|_| TimerReplayError::Schedule)?;
        let receipt =
            TimerReceipt::build(self.started_at, self.capacity, &self.scope, &self.turns)?;
        let pending_receipt =
            PendingTimerReceipt::build(&receipt, &self.scope, &self.turns, &pending)?;
        Ok(CapturedPendingTimers {
            version: 1,
            capture: CapturedTimerTurns {
                receipt,
                turns: self.turns,
            },
            pending,
            receipt: pending_receipt,
        })
    }

    pub(crate) fn finish(self) -> Result<CapturedTimerTurns, TimerReplayError> {
        let receipt =
            TimerReceipt::build(self.started_at, self.capacity, &self.scope, &self.turns)?;
        Ok(CapturedTimerTurns {
            receipt,
            turns: self.turns,
        })
    }
}

pub(crate) fn capture_error(error: TimerReplayError) -> ApexesError {
    ApexesError::InvalidBacktestConfig {
        reason: format!("timer observation capture refused: {error}"),
    }
}

/// Verify the complete transcript against an independently selected receipt
/// before initializing a fresh isolated strategy. Replay uses recorded logical
/// times, never the host clock. The caller supplies the market decision path
/// and must discard the candidate on failure. A successful replay verifies
/// due batches, not market decisions, orders, or checkpoint state.
pub fn replay_timer_turns<S: Strategy>(
    receipt: &TimerReceipt,
    scope: &[(Venue, String)],
    turns: &[TimerTurn],
    strategy: &mut S,
    market: impl FnMut(&mut S, &MarketEvent, DateTime<Utc>) -> Result<(), ApexesError>,
) -> Result<(), TimerReplayError> {
    replay_timer_turns_with_schedule(receipt, scope, turns, strategy, market).map(|_| ())
}

/// Regenerate the final pending set and ID high watermark from a verified
/// transcript. Caller-supplied market callback path must match the strategy.
pub fn replay_timer_turns_with_schedule<S: Strategy>(
    receipt: &TimerReceipt,
    scope: &[(Venue, String)],
    turns: &[TimerTurn],
    strategy: &mut S,
    mut market: impl FnMut(&mut S, &MarketEvent, DateTime<Utc>) -> Result<(), ApexesError>,
) -> Result<TimerScheduleState, TimerReplayError> {
    receipt.verify(scope, turns)?;
    if strategy.timer_capacity() != Some(receipt.capacity) {
        return Err(TimerReplayError::Schedule);
    }
    let mut schedule =
        crate::timer_dispatch::initialize(strategy, receipt.capacity, receipt.started_at)?;
    for turn in turns {
        replay_one_timer_turn(strategy, &mut schedule, turn, &mut market)?;
    }
    schedule.snapshot().map_err(|_| TimerReplayError::Schedule)
}

pub(crate) fn replay_one_timer_turn<S: Strategy>(
    strategy: &mut S,
    schedule: &mut apexes_strategy::timer::TimerSchedule,
    turn: &TimerTurn,
    market: &mut impl FnMut(&mut S, &MarketEvent, DateTime<Utc>) -> Result<(), ApexesError>,
) -> Result<(), TimerReplayError> {
    let due = schedule
        .advance(turn.observed_at)
        .map_err(crate::timer_dispatch::timer_error)?;
    if due != turn.due {
        return Err(TimerReplayError::Schedule);
    }
    for timer in due {
        strategy
            .on_timer(timer, &mut schedule.registration())
            .map_err(crate::timer_dispatch::timer_error)?;
    }
    if let Some(event) = &turn.market {
        market(strategy, event, turn.observed_at)?;
        strategy
            .update_timers(event, &mut schedule.registration())
            .map_err(crate::timer_dispatch::timer_error)?;
    }
    Ok(())
}

/// Verify the independently selected pending receipt before any callback,
/// then compare the complete replayed schedule. Discard candidate on failure.
pub fn qualify_pending_timer_replay<S: Strategy>(
    expected: &PendingTimerReceipt,
    capture: &CapturedTimerTurns,
    scope: &[(Venue, String)],
    state: &TimerScheduleState,
    strategy: &mut S,
    market: impl FnMut(&mut S, &MarketEvent, DateTime<Utc>) -> Result<(), ApexesError>,
) -> Result<(), TimerReplayError> {
    expected.verify(&capture.receipt, scope, &capture.turns, state)?;
    let regenerated = replay_timer_turns_with_schedule(
        &capture.receipt,
        scope,
        &capture.turns,
        strategy,
        market,
    )?;
    if &regenerated != state {
        return Err(TimerReplayError::Schedule);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use apexes_core::{TradeEvent, Venue};
    use apexes_strategy::{
        OrderIntent, StrategyContext,
        timer::{TimerError, TimerRegistration},
    };
    use rust_decimal::Decimal;

    fn at(second: i64) -> DateTime<Utc> {
        DateTime::from_timestamp(second, 0).unwrap()
    }
    fn trade(second: i64) -> MarketEvent {
        MarketEvent::Trade(TradeEvent {
            symbol: "BTCUSDT".into(),
            venue: Venue::Binance,
            price: Decimal::ONE,
            quantity: Decimal::ONE,
            side: None,
            trade_id: None,
            timestamp: at(second),
        })
    }
    fn scope() -> Vec<(Venue, String)> {
        vec![(Venue::Binance, "BTCUSDT".into())]
    }

    #[derive(Default)]
    struct Fixture {
        trace: Vec<(&'static str, DateTime<Utc>)>,
    }
    impl Strategy for Fixture {
        fn timer_capacity(&self) -> Option<usize> {
            Some(3)
        }
        fn initialize_timers(&mut self, r: &mut TimerRegistration<'_>) -> Result<(), TimerError> {
            r.schedule(at(2))?;
            r.schedule(at(2))?;
            Ok(())
        }
        fn on_timer(
            &mut self,
            t: TimerObservation,
            r: &mut TimerRegistration<'_>,
        ) -> Result<(), TimerError> {
            self.trace.push(("timer", t.observed_at));
            if self.trace.len() == 1 {
                r.schedule(at(6))?;
            }
            Ok(())
        }
        fn on_market_event(&mut self, _: &MarketEvent, _: &StrategyContext) -> Vec<OrderIntent> {
            Vec::new()
        }
    }
    fn sample() -> Vec<TimerTurn> {
        let mut schedule = apexes_strategy::timer::TimerSchedule::new(at(0), 3).unwrap();
        schedule.schedule(at(2)).unwrap();
        schedule.schedule(at(2)).unwrap();
        let first = schedule.advance(at(3)).unwrap();
        schedule.schedule(at(6)).unwrap();
        vec![
            TimerTurn {
                ordinal: 1,
                observed_at: at(3),
                due: first,
                market: Some(trade(1)),
            },
            TimerTurn {
                ordinal: 2,
                observed_at: at(3),
                due: vec![],
                market: Some(trade(3)),
            },
            TimerTurn {
                ordinal: 3,
                observed_at: at(7),
                due: schedule.advance(at(7)).unwrap(),
                market: None,
            },
        ]
    }
    fn market(s: &mut Fixture, _: &MarketEvent, now: DateTime<Utc>) -> Result<(), ApexesError> {
        s.trace.push(("market", now));
        Ok(())
    }

    #[test]
    fn pending_timer_receipt_qualifies_exact_replay_and_rejects_divergence() {
        let mut turns = sample();
        turns.truncate(2);
        let receipt = TimerReceipt::build(at(0), 3, &scope(), &turns).unwrap();
        let capture = CapturedTimerTurns { receipt, turns };
        let mut schedule = apexes_strategy::timer::TimerSchedule::new(at(0), 3).unwrap();
        let fired = schedule.schedule(at(2)).unwrap();
        schedule.schedule(at(2)).unwrap();
        schedule.advance(at(3)).unwrap();
        schedule.schedule(at(6)).unwrap();
        let state = schedule.snapshot().unwrap();
        let expected =
            PendingTimerReceipt::build(&capture.receipt, &scope(), &capture.turns, &state).unwrap();
        let mut candidate = Fixture::default();
        qualify_pending_timer_replay(
            &expected,
            &capture,
            &scope(),
            &state,
            &mut candidate,
            market,
        )
        .unwrap();
        assert_eq!(candidate.trace.len(), 4);

        // Tampering, including cancelled-ID high watermark, must be
        // refused before callbacks against the independent receipt.
        let mut changed = state.clone();
        changed.last_id += 1;
        let mut candidate = Fixture::default();
        assert!(matches!(
            qualify_pending_timer_replay(
                &expected,
                &capture,
                &scope(),
                &changed,
                &mut candidate,
                market
            ),
            Err(TimerReplayError::Receipt)
        ));
        assert!(candidate.trace.is_empty());
        // A newly computed, structurally valid receipt does not establish
        // semantic equality with strategy registration/cancellation.
        let rebuilt =
            PendingTimerReceipt::build(&capture.receipt, &scope(), &capture.turns, &changed)
                .unwrap();
        assert!(matches!(
            qualify_pending_timer_replay(
                &rebuilt,
                &capture,
                &scope(),
                &changed,
                &mut candidate,
                market
            ),
            Err(TimerReplayError::Schedule)
        ));
        let mut changed = state.clone();
        changed.pending[0].id = fired;
        assert!(
            PendingTimerReceipt::build(&capture.receipt, &scope(), &capture.turns, &changed)
                .is_err()
        );
        let mut changed = state.clone();
        changed.watermark = at(4);
        assert!(
            PendingTimerReceipt::build(&capture.receipt, &scope(), &capture.turns, &changed)
                .is_err()
        );
    }

    #[test]
    fn durable_timer_capture_requires_exact_receipt_scope_and_canonical_bytes() {
        let turns = sample();
        let receipt = TimerReceipt::build(at(0), 3, &scope(), &turns).unwrap();
        let capture = CapturedTimerTurns {
            receipt: receipt.clone(),
            turns,
        };
        let bytes = capture.encode_durable(&scope()).unwrap();
        assert_eq!(
            CapturedTimerTurns::decode_verified(&bytes, &receipt, &scope()).unwrap(),
            capture
        );
        let mut wrong = receipt.clone();
        wrong.sha256 = "a".repeat(64);
        assert!(CapturedTimerTurns::decode_verified(&bytes, &wrong, &scope()).is_err());
        assert!(
            CapturedTimerTurns::decode_verified(
                &bytes,
                &receipt,
                &[(Venue::Binance, "ETHUSDT".into())]
            )
            .is_err()
        );
        let mut noncanonical = bytes.clone();
        noncanonical.push(b'\n');
        assert!(CapturedTimerTurns::decode_verified(&noncanonical, &receipt, &scope()).is_err());
        let mut altered = capture.clone();
        altered.turns[0].due.pop();
        assert!(altered.encode_durable(&scope()).is_err());
        let altered_bytes =
            serde_json::to_vec(&serde_json::json!({"version":1,"capture":altered})).unwrap();
        assert!(CapturedTimerTurns::decode_verified(&altered_bytes, &receipt, &scope()).is_err());
    }

    #[test]
    fn timer_market_transcript_replays_late_batch_ties_and_quiet_wake() {
        let turns = sample();
        let receipt = TimerReceipt::build(at(0), 3, &scope(), &turns).unwrap();
        let encoded = serde_json::to_vec(&turns).unwrap();
        let decoded: Vec<TimerTurn> = serde_json::from_slice(&encoded).unwrap();
        let mut strategy = Fixture::default();
        replay_timer_turns(&receipt, &scope(), &decoded, &mut strategy, market).unwrap();
        assert_eq!(
            strategy.trace,
            vec![
                ("timer", at(3)),
                ("timer", at(3)),
                ("market", at(3)),
                ("market", at(3)),
                ("timer", at(7))
            ]
        );
    }

    #[test]
    fn timer_market_transcript_rejects_tampering_before_callback() {
        let mut turns = sample();
        let receipt = TimerReceipt::build(at(0), 3, &scope(), &turns).unwrap();
        turns[1].market = Some(trade(2));
        let mut strategy = Fixture::default();
        assert!(matches!(
            replay_timer_turns(&receipt, &scope(), &turns, &mut strategy, market),
            Err(TimerReplayError::Receipt)
        ));
        assert!(strategy.trace.is_empty());
        turns[0].due.swap(0, 1);
        assert!(matches!(
            TimerReceipt::build(at(0), 3, &scope(), &turns),
            Err(TimerReplayError::Order)
        ));
    }

    #[test]
    fn timer_market_transcript_rejects_missing_due_even_with_rebuilt_receipt() {
        let mut turns = sample();
        turns[0].due.pop();
        let receipt = TimerReceipt::build(at(0), 3, &scope(), &turns).unwrap();
        let mut strategy = Fixture::default();
        assert!(matches!(
            replay_timer_turns(&receipt, &scope(), &turns, &mut strategy, market),
            Err(TimerReplayError::Schedule)
        ));
        assert!(strategy.trace.is_empty());
    }

    #[test]
    fn timer_market_transcript_rejects_future_market_and_duplicate_turns() {
        let mut turns = sample();
        turns[0].market = Some(trade(4));
        assert!(matches!(
            TimerReceipt::build(at(0), 3, &scope(), &turns),
            Err(TimerReplayError::Order)
        ));
        let mut turns = sample();
        turns[1].ordinal = 1;
        assert!(matches!(
            TimerReceipt::build(at(0), 3, &scope(), &turns),
            Err(TimerReplayError::Order)
        ));
    }
    #[test]
    fn timer_receipt_preflight_refuses_invalid_scope_and_selection_metadata() {
        let turns = sample();
        let receipt = TimerReceipt::build(at(0), 3, &scope(), &turns).unwrap();
        let mut maximum = scope();
        maximum.extend((0..127).map(|i| (Venue::Binance, format!("SYMBOL{i}"))));
        assert!(TimerReceipt::build(at(0), 3, &maximum, &turns).is_ok());
        maximum.push((Venue::Binance, "EXCESS".into()));
        for invalid in [
            maximum,
            vec![],
            vec![(Venue::Binance, "X".repeat(129))],
            vec![(Venue::Binance, "X\n".into())],
            vec![scope()[0].clone(), scope()[0].clone()],
        ] {
            assert!(matches!(
                TimerReceipt::build(at(0), 3, &invalid, &turns),
                Err(TimerReplayError::Scope)
            ));
        }
        let mut invalid_turns = turns.clone();
        invalid_turns[0].ordinal = 0;
        for digest in [
            String::new(),
            "a".repeat(63),
            "A".repeat(64),
            "g".repeat(64),
        ] {
            let mut invalid = receipt.clone();
            invalid.sha256 = digest;
            assert!(matches!(
                invalid.verify(&scope(), &invalid_turns),
                Err(TimerReplayError::Receipt)
            ));
        }
        let mut invalid = receipt.clone();
        invalid.turns += 1;
        assert!(matches!(
            invalid.verify(&scope(), &invalid_turns),
            Err(TimerReplayError::Receipt)
        ));
        assert!(receipt.verify(&scope(), &turns).is_ok());
    }
    #[test]
    fn turn_encoding_preserves_canonical_bytes_and_refuses_exhausted_budget() {
        let turn = sample().remove(0);
        let canonical = serde_json::to_vec(&turn).unwrap();
        assert_eq!(
            encode_turn(&turn, MAX_BYTES - canonical.len()).unwrap(),
            canonical
        );
        assert!(matches!(
            encode_turn(&turn, MAX_BYTES - canonical.len() + 1),
            Err(TimerReplayError::Capacity)
        ));
        let mut capture = TimerCapture::new(at(0), 3, scope());
        capture.bytes = MAX_BYTES - canonical.len() + 1;
        assert!(matches!(
            capture.record(turn.observed_at, turn.due.clone(), turn.market.clone()),
            Err(TimerReplayError::Capacity)
        ));
        assert_eq!(capture.completed_turns(), 0);
        assert_eq!(capture.bytes, MAX_BYTES - canonical.len() + 1);
        capture.bytes -= 1;
        capture
            .record(turn.observed_at, turn.due, turn.market)
            .unwrap();
        assert_eq!(capture.completed_turns(), 1);
        assert_eq!(capture.bytes, MAX_BYTES);
    }
}
