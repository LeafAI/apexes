//! F04.02: execution-disabled continuation of a previously qualified
//! strategy checkpoint and timer schedule using the actual shared loop.
//! This is a diagnostic, not OMS admission or permission to trade.
use crate::{
    clock::{BacktestClock, LiveObservationPolicy},
    observation_receipt::CapturedObservations,
    supplemental_timer_evidence::{CapturedSupplementalTimers, SupplementalTimerReceipt},
    timer_continuation::TimerContinuationReceipt,
    unified_loop::UnifiedLoopConfig,
};
use apexes_core::{ApexesError, Fill, MarketEvent, Order, OrderId, Venue};
use apexes_ems::{AlgoOrderRequest, Ems, EmsError};
use apexes_strategy::{
    LiquidationPolicy, LiquidationReason, OrderExecutor, OrderIntent, ParentOrderId,
    ParentOrderStatus, Position, Strategy, checkpoint::CheckpointReceipt, timer::TimerSchedule,
};
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use futures::Stream;
use rust_decimal::Decimal;
use std::collections::{HashMap, HashSet};

fn refused(error: impl std::fmt::Display) -> ApexesError {
    ApexesError::InvalidBacktestConfig {
        reason: format!("continued timer diagnostic: {error}"),
    }
}

pub struct ContinuedTimerOpening<'a> {
    pub checkpoint: &'a CheckpointReceipt,
    pub expected: &'a SupplementalTimerReceipt,
    pub previous: &'a CapturedSupplementalTimers,
    pub scope: &'a [(Venue, String)],
}

impl ContinuedTimerOpening<'_> {
    /// Common preflight for runtime and detached execution-free verification.
    /// Call before reading a candidate capture; this does not authenticate the
    /// checkpoint or grant recovery authority.
    pub fn validate(&self) -> Result<(), ApexesError> {
        self.checkpoint.validate_metadata().map_err(refused)?;
        self.expected.validate_metadata().map_err(refused)?;
        self.previous
            .verify(self.expected, self.scope)
            .map_err(refused)?;
        if !self.previous.rows.is_empty() {
            return Err(refused("execution-bearing opening is unsupported"));
        }
        if self.previous.pending.pending.watermark < self.checkpoint.cursor.observed_at {
            return Err(refused("opening schedule or clock mismatch"));
        }
        Ok(())
    }

    pub(crate) fn schedule(
        &self,
        capacity: usize,
        now: DateTime<Utc>,
    ) -> Result<TimerSchedule, ApexesError> {
        self.validate()?;
        let state = &self.previous.pending.pending;
        if state.capacity != capacity || now < state.watermark {
            return Err(refused("opening schedule or clock mismatch"));
        }
        TimerSchedule::from_snapshot(state).map_err(refused)
    }
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ContinuedTimerCapture {
    pub predecessor: CheckpointReceipt,
    pub closing: CheckpointReceipt,
    pub envelope: Vec<u8>,
    pub market: CapturedObservations,
    pub timers: CapturedSupplementalTimers,
    pub link: TimerContinuationReceipt,
}

impl ContinuedTimerCapture {
    pub(crate) fn build(
        opening: &ContinuedTimerOpening<'_>,
        closing: CheckpointReceipt,
        envelope: Vec<u8>,
        market: CapturedObservations,
        timers: CapturedSupplementalTimers,
    ) -> Result<Self, ApexesError> {
        let link = TimerContinuationReceipt::build(opening.previous, &timers, opening.scope)
            .map_err(refused)?;
        if !timers.rows.is_empty() || market.fill_observation_prefixes.as_deref() != Some(&[]) {
            return Err(refused("nonempty execution evidence"));
        }
        let capture = Self {
            predecessor: opening.checkpoint.clone(),
            closing,
            envelope,
            market,
            timers,
            link,
        };
        capture.verify(opening)?;
        Ok(capture)
    }

    /// Verify against independently selected opening evidence, not fields
    /// recovered from the continuation capture itself.
    pub fn verify(&self, opening: &ContinuedTimerOpening<'_>) -> Result<(), ApexesError> {
        opening.validate()?;
        self.link
            .verify(opening.previous, &self.timers, opening.scope)
            .map_err(refused)?;
        if crate::timer_history::advance_market_cursor(
            opening.checkpoint.cursor,
            &self.timers.pending.capture.turns,
        )
        .map_err(refused)?
            != self.closing.cursor
        {
            return Err(refused("continuation timer cursor mismatch"));
        }
        let actual = apexes_strategy::checkpoint::verify_checkpoint(
            &self.envelope,
            &self.closing.identity,
            self.closing.cursor,
        )
        .map_err(refused)?;
        if &self.predecessor != opening.checkpoint
            || actual != self.closing
            || self.closing.identity != self.predecessor.identity
            || self.closing.cursor.ordinal <= self.predecessor.cursor.ordinal
            || self.market.receipt.predecessor != self.predecessor.cursor
            || self.market.receipt.through != self.closing.cursor
            || self.market.receipt.clock
                != crate::observation_receipt::ObservationClock::ConsumerUtc
            || !self.timers.rows.is_empty()
            || self.market.fill_observation_prefixes.as_deref() != Some(&[])
        {
            return Err(refused(
                "continuation checkpoint or execution evidence mismatch",
            ));
        }
        // Runtime configuration explicitly excludes registered risk, market
        // monitors and margin tiers. A self-consistent detached capture
        // cannot claim a policy which this diagnostic cannot run.
        if self.market.registered_risk.is_some()
            || self.market.market_monitor.is_some()
            || self.market.market_monitor_unqualified
            || self.market.margin_tiers.is_some()
            || self.market.margin_monitor_unqualified
            || self
                .market
                .opening_risk
                .as_ref()
                .is_some_and(|risk| risk.registered_risk.is_some() || risk.market_monitor.is_some())
            || self
                .market
                .order_acceptances
                .as_ref()
                .is_some_and(|rows| !rows.is_empty())
            || self
                .market
                .risk_fill_observations
                .as_ref()
                .is_some_and(|rows| !rows.is_empty())
        {
            return Err(refused("unsupported diagnostic policy evidence"));
        }
        let scope: HashSet<_> = opening.scope.iter().collect();
        if scope.len() != opening.scope.len()
            || self.market.scope.len() != scope.len()
            || self.market.scope.iter().collect::<HashSet<_>>() != scope
        {
            return Err(refused("continuation market scope mismatch"));
        }
        self.market.encode_durable().map_err(refused)?;
        let mut market = self.market.records.iter();
        for turn in &self.timers.pending.capture.turns {
            if let Some(event) = &turn.market {
                let record = market
                    .next()
                    .ok_or_else(|| refused("missing market projection"))?;
                if &record.event != event || record.cursor.observed_at != turn.observed_at {
                    return Err(refused("market projection mismatch"));
                }
            }
        }
        if market.next().is_some() {
            return Err(refused("extra market projection"));
        }
        Ok(())
    }

    /// Bounded canonical file bytes, selected independently by SHA-256.
    pub const MAX_DURABLE_BYTES: usize = 68 * 1024 * 1024;

    pub fn encode_durable(
        &self,
        opening: &ContinuedTimerOpening<'_>,
    ) -> Result<Vec<u8>, ApexesError> {
        self.verify(opening)?;
        crate::bounded_evidence_json::encode(self, Self::MAX_DURABLE_BYTES).map_err(|error| {
            match error {
                crate::bounded_evidence_json::EncodeError::Capacity => {
                    refused("continuation capacity exceeded")
                }
                crate::bounded_evidence_json::EncodeError::Encoding => {
                    refused("continuation encoding failed")
                }
            }
        })
    }

    pub fn decode_verified(
        bytes: &[u8],
        expected_sha256: &str,
        opening: &ContinuedTimerOpening<'_>,
    ) -> Result<Self, ApexesError> {
        use sha2::{Digest, Sha256};
        if bytes.is_empty()
            || bytes.len() > Self::MAX_DURABLE_BYTES
            || format!("{:x}", Sha256::digest(bytes)) != expected_sha256
        {
            return Err(refused("continuation size or selected digest mismatch"));
        }
        let capture: Self = serde_json::from_slice(bytes).map_err(refused)?;
        if capture.encode_durable(opening)? != bytes {
            return Err(refused("noncanonical continuation"));
        }
        Ok(capture)
    }

    /// Exclusive private file creation and sync; not a committed checkpoint.
    pub fn retain_new(
        &self,
        path: &std::path::Path,
        opening: &ContinuedTimerOpening<'_>,
    ) -> Result<String, ApexesError> {
        use sha2::{Digest, Sha256};
        let bytes = self.encode_durable(opening)?;
        let digest = format!("{:x}", Sha256::digest(&bytes));
        crate::timer_observations::retain_new_bytes(path, &bytes).map_err(refused)?;
        Ok(digest)
    }
}

/// Validate the execution-disabled configuration before replaying any
/// strategy callbacks. Does not establish the original ledger or state.
pub fn validate_continued_timer_config(
    config: &UnifiedLoopConfig,
    scope: &[(Venue, String)],
) -> Result<(), ApexesError> {
    if config.control.is_some()
        || config.risk_checker.is_some()
        || config.market_condition_config.is_some()
        || !config.initial_positions.is_empty()
        || config.funding_rate_bps.is_some()
        || !config.margin_tiers.is_empty()
        || config.instruments.len() != scope.len()
        || config
            .instruments
            .iter()
            .map(|i| (&i.venue, &i.symbol))
            .collect::<HashSet<_>>()
            .len()
            != scope.len()
        || config.instruments.iter().any(|i| {
            i.asset_class != apexes_core::AssetClass::Spot
                || !scope.contains(&(i.venue, i.symbol.clone()))
        })
    {
        return Err(refused("unsupported diagnostic policy or scope"));
    }
    Ok(())
}

/// Caller must independently qualify the opening state and exact pending
/// receipt. The runtime cannot access an exchange or real OMS/EMS; any
/// generated execution intent aborts. Market input must be newer than the
/// selected checkpoint. Stream exhaustion/dropped stop do not acknowledge.
pub async fn capture_continued_timer_diagnostic(
    config: UnifiedLoopConfig,
    market_events: impl Stream<Item = MarketEvent> + Unpin,
    strategy: impl Strategy,
    opening: ContinuedTimerOpening<'_>,
    stop_signal: tokio::sync::oneshot::Receiver<()>,
) -> Result<ContinuedTimerCapture, ApexesError> {
    validate_continued_timer_config(&config, opening.scope)?;
    opening.validate()?;
    let through = opening.checkpoint.cursor.observed_at;
    // Unlike the normal live subscription, this diagnostic requires the
    // caller to supply an exact continuation stream. Silently filtering
    // stale or foreign observations would conceal a broken boundary.
    let invalid = std::sync::atomic::AtomicBool::new(false);
    let invalid_input = &invalid;
    let scope = opening.scope;
    let market_events = futures::StreamExt::take_while(market_events, move |event| {
        let valid = crate::market_data_source::observation_timestamp(event) > through
            && scope
                .iter()
                .any(|(venue, symbol)| *venue == event.venue() && symbol == event.symbol());
        if !valid {
            invalid_input.store(true, std::sync::atomic::Ordering::Relaxed);
        }
        futures::future::ready(valid)
    });
    let mut output = None;
    let result = Box::pin(crate::unified_loop::run_continued_timer_loop(
        config,
        market_events,
        BacktestClock::live_observations(LiveObservationPolicy::ConsumerUtc),
        strategy,
        stop_signal,
        &opening,
        &mut output,
    ))
    .await;
    if invalid.load(std::sync::atomic::Ordering::Relaxed) {
        return Err(refused("stale or foreign continuation observation"));
    }
    result?;
    output.ok_or_else(|| refused("missing acknowledged explicit stop"))
}

pub(crate) struct NoExecution;

#[async_trait]
impl OrderExecutor for NoExecution {
    async fn submit(
        &self,
        _: &OrderIntent,
        _: &HashMap<String, Position>,
        _: &HashMap<String, Decimal>,
        _: DateTime<Utc>,
    ) -> Result<(Order, Vec<Fill>), ApexesError> {
        Err(refused("execution disabled"))
    }
    fn on_market_event(&self, _: &MarketEvent) -> Vec<(OrderId, Vec<Fill>)> {
        vec![]
    }
    async fn open_orders(&self) -> HashMap<OrderId, Order> {
        HashMap::new()
    }
}

#[async_trait]
impl Ems for NoExecution {
    async fn submit_algo_order(&self, _: AlgoOrderRequest) -> Result<ParentOrderId, EmsError> {
        Err(EmsError::SchedulingSuspended)
    }
    async fn parent_order_status(
        &self,
        _: ParentOrderId,
    ) -> Result<Option<ParentOrderStatus>, EmsError> {
        Ok(None)
    }
    async fn cancel_parent_order(&self, _: ParentOrderId) -> Result<(), EmsError> {
        Err(EmsError::SchedulingSuspended)
    }
    async fn on_market_event(&self, _: &MarketEvent) -> Result<Vec<Fill>, EmsError> {
        Ok(vec![])
    }
}

impl LiquidationPolicy for NoExecution {
    fn should_auto_execute(&self, _: LiquidationReason) -> bool {
        false
    }
}
