//! [`OrderManagerExecutor`]/[`LiveLiquidationPolicy`]/
//! [`LiveSupplementalFillSource`]: adapt `apexes_oms::OrderManager` and
//! today's live-trading auto-liquidation behavior to the three
//! `apexes_strategy` traits (`OrderExecutor`/`LiquidationPolicy`/
//! `SupplementalFillSource`) a future unified event-loop core drives,
//! abstracting over live trading (this module) vs. backtest/paper (the
//! sibling adapter in `apexes-backtest::order_executor_adapter`).
//!
//! NOT wired into `run_live_trading` yet -- a later plan task builds the
//! unified loop and switches `run_live_trading` over to it. This module
//! has zero behavioral impact on any existing code path today.

use crate::live_fee_cache::LiveFeeCache;
use crate::live_usdm_position_risk::{LiveUsdmPositionRisk, MAX_CONCURRENT_READS, REFRESH_TIMEOUT};
use crate::live_usdm_wallet::{LiveUsdmWallet, Stamp};
use crate::live_wallet_cache::LiveWalletCache;
use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use apexes_core::{ApexesError, AssetClass, Fill, Instrument, MarketEvent, Order, OrderId};
use apexes_oms::{ExchangeUpdate, OrderManager};
use apexes_strategy::{
    BookObservation, CostObservation, DepthBookObservation, LiquidationPolicy, LiquidationReason,
    LiveDepthCache, LiveTickerFence, OrderExecutor, OrderIntent, ParentCallbackCheckpoint,
    Position, SupplementalFillSource,
};
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use futures::{Stream, StreamExt};
use rust_decimal::Decimal;

type LiveFeeRequest =
    Pin<Box<dyn Future<Output = Result<CostObservation, String>> + Send + 'static>>;

async fn resolve_fee_schedule(
    instrument: Instrument,
    request: LiveFeeRequest,
) -> (String, Result<CostObservation, String>) {
    let result = tokio::time::timeout(Duration::from_secs(5), request)
        .await
        .map_err(|_| "live fee schedule request timed out".to_owned())
        .and_then(|result| result);
    (instrument.symbol, result)
}

// Give the request future an explicit owned, static type. Avoid a
// borrowed async stream closure escaping into the spawned refresh task.
async fn resolve_position_risk(
    request: apexes_oms::manager::UsdmPositionRiskRequest,
) -> Result<apexes_core::UsdmPositionRiskObservation, String> {
    tokio::time::timeout(Duration::from_secs(5), request)
        .await
        .map_err(|_| "USD-M position risk request timed out".to_owned())?
}

async fn resolve_position_risk_batch(
    requests: Vec<apexes_oms::manager::UsdmPositionRiskRequest>,
) -> Result<Vec<apexes_core::UsdmPositionRiskObservation>, String> {
    let mut pending = requests.into_iter();
    let mut tasks = tokio::task::JoinSet::new();
    for request in pending.by_ref().take(MAX_CONCURRENT_READS) {
        tasks.spawn(resolve_position_risk(request));
    }
    let mut observations = Vec::new();
    while let Some(result) = tasks.join_next().await {
        observations.push(result.map_err(|_| "USD-M position risk task failed".to_owned())??);
        if let Some(request) = pending.next() {
            tasks.spawn(resolve_position_risk(request));
        }
    }
    Ok(observations)
}

/// Internal, single-run opt-in and acknowledged stop receipt.
pub(crate) struct StopCheckpoint {
    pub(crate) previous: apexes_strategy::checkpoint::CheckpointReceipt,
    pub(crate) previous_boundary: Option<apexes_oms::CoherentCheckpointReceipt>,
    pub(crate) published: std::sync::Mutex<Option<apexes_oms::CoherentCheckpointReceipt>>,
    pub(crate) opening_risk_handoff:
        std::sync::Mutex<Option<(crate::RecoverySelection, crate::OpeningRiskHandoff)>>,
}

/// Adapts `OrderManager` (live trading's real, asynchronous order
/// submission/tracking backend) to `OrderExecutor`. Wraps the SAME
/// `Arc<tokio::sync::Mutex<OrderManager>>` `run_live_trading` already
/// constructs and shares with `apexes-ems`'s `OrderManagerChildOrderSink`
/// -- exactly the shared-instance precedent
/// `apexes-backtest::MatchingEngineOrderExecutor` follows for its own
/// shared `MatchingEngine`.
pub struct OrderManagerExecutor {
    order_manager: Arc<tokio::sync::Mutex<OrderManager>>,
    submission_gate: Option<Arc<apexes_oms::KillSwitch>>,
    intent_scope: uuid::Uuid,
    /// The open orders as of the last time the manager's lock was obtained.
    /// Served when the lock is busy, so the trading loop never stalls behind a
    /// slow exchange query (see [`OrderManagerExecutor::open_orders`]).
    last_open_orders: std::sync::Mutex<HashMap<OrderId, Order>>,
    spot_wallet: LiveWalletCache,
    usdm_wallet: LiveUsdmWallet,
    usdm_position_risk: LiveUsdmPositionRisk,
    live_costs: LiveFeeCache,
    live_depth_books: std::sync::Mutex<LiveDepthCache>,
    live_ticker_fence: std::sync::Mutex<LiveTickerFence>,
    live_funding: std::sync::Mutex<apexes_strategy::LiveFundingCache>,
    stop_checkpoint: Option<Arc<StopCheckpoint>>,
    recovered_parent_callbacks: Vec<ParentCallbackCheckpoint>,
    recovered_last_intent: u64,
}

/// How long the loop waits for the order manager before using its last known
/// view of the open orders. Uncontended acquisition is immediate; this only
/// bites while a reconcile or submission is talking to the exchange.
const OPEN_ORDERS_LOCK_WAIT: Duration = Duration::from_millis(50);

impl OrderManagerExecutor {
    async fn publish_checkpoint_attachment(
        &self,
        previous: &apexes_strategy::checkpoint::CheckpointReceipt,
        cursor: apexes_strategy::checkpoint::StateCursor,
        last_intent: u64,
        envelope: &[u8],
        capture: Option<&[u8]>,
        parents: &[apexes_strategy::ParentCallbackCheckpoint],
    ) -> Result<(), ApexesError> {
        let failure = |reason: String| ApexesError::InvalidBacktestConfig { reason };
        let request = self
            .stop_checkpoint
            .as_ref()
            .filter(|r| &r.previous == previous)
            .ok_or_else(|| failure("missing explicit stop checkpoint request".into()))?;
        let mut manager = tokio::time::timeout(Duration::from_secs(2), self.order_manager.lock())
            .await
            .map_err(|_| failure("checkpoint boundary could not obtain the OMS lease".into()))?;
        let receipt = if let Some(previous_boundary) = request.previous_boundary.as_ref() {
            manager
                .publish_coherent_strategy_checkpoint_after_restore(
                    previous,
                    previous_boundary,
                    cursor,
                    self.intent_scope,
                    last_intent,
                    envelope,
                    capture,
                    parents,
                )
                .await
        } else {
            manager
                .publish_coherent_strategy_checkpoint_with_capture_and_parent_callbacks(
                    previous,
                    cursor,
                    self.intent_scope,
                    last_intent,
                    envelope,
                    capture,
                    parents,
                )
                .await
        }
        .map_err(|error| failure(format!("coherent strategy checkpoint: {error}")))?;
        *request
            .published
            .lock()
            .map_err(|_| failure("checkpoint receipt lock poisoned".into()))? = Some(receipt);
        Ok(())
    }

    // Sample the clock only after acquiring the cache lock. A clock provider
    // also lets the adapter contract test exercise exact boundaries without
    // relying on real time advancing by a particular number of milliseconds.
    fn book_with_clock(
        &self,
        event: &MarketEvent,
        now: DateTime<Utc>,
        clock: impl FnOnce() -> (DateTime<Utc>, std::time::Instant),
    ) -> Option<BookObservation> {
        let mut fence = self.live_ticker_fence.try_lock().ok()?;
        let (wall, mono) = clock();
        fence.observe(event, now, wall, mono)
    }

    fn depth_book_with_clocks(
        &self,
        event: &MarketEvent,
        now: DateTime<Utc>,
        clock: impl FnOnce() -> (DateTime<Utc>, std::time::Instant),
    ) -> Option<DepthBookObservation> {
        let mut cache = self.live_depth_books.try_lock().ok()?;
        let (wall, mono) = clock();
        cache.observe_with_clocks(event, now, wall, mono)
    }

    #[cfg(test)]
    fn depth_book_with_clock(
        &self,
        event: &MarketEvent,
        now: DateTime<Utc>,
        clock: impl FnOnce() -> DateTime<Utc>,
    ) -> Option<DepthBookObservation> {
        self.live_depth_books
            .lock()
            .ok()?
            .observe(event, now, clock())
    }

    pub fn new(order_manager: Arc<tokio::sync::Mutex<OrderManager>>) -> Self {
        let submission_gate = order_manager
            .try_lock()
            .ok()
            .and_then(|manager| manager.submission_gate());
        Self {
            order_manager,
            submission_gate,
            intent_scope: uuid::Uuid::new_v4(),
            last_open_orders: std::sync::Mutex::new(HashMap::new()),
            spot_wallet: LiveWalletCache::default(),
            usdm_wallet: LiveUsdmWallet::default(),
            usdm_position_risk: LiveUsdmPositionRisk::default(),
            live_costs: LiveFeeCache::default(),
            live_depth_books: std::sync::Mutex::new(LiveDepthCache::default()),
            live_ticker_fence: std::sync::Mutex::new(LiveTickerFence::default()),
            live_funding: std::sync::Mutex::new(apexes_strategy::LiveFundingCache::default()),
            stop_checkpoint: None,
            recovered_parent_callbacks: Vec::new(),
            recovered_last_intent: 0,
        }
    }

    pub(crate) fn with_usdm_wallet_scope(mut self, instruments: &[Instrument]) -> Self {
        self.usdm_wallet = LiveUsdmWallet::for_scope(instruments);
        self
    }

    pub(crate) fn with_usdm_position_risk_scope(mut self, instruments: &[Instrument]) -> Self {
        self.usdm_position_risk = LiveUsdmPositionRisk::for_scope(instruments);
        self
    }

    pub(crate) async fn refresh_usdm_position_risk(&self) -> bool {
        let Some(refresh) = self.usdm_position_risk.begin(Stamp::now) else {
            return false;
        };
        let scope = refresh.scope().to_vec();
        let manager = Arc::clone(&self.order_manager);
        let requests = tokio::time::timeout(Duration::from_secs(2), async move {
            let manager = manager.lock().await;
            scope
                .into_iter()
                .map(|instrument| manager.usdm_position_risk_request(instrument))
                .collect::<Option<Vec<apexes_oms::manager::UsdmPositionRiskRequest>>>()
        })
        .await
        .ok()
        .flatten();
        let result = match requests {
            Some(requests) => tokio::time::timeout(
                REFRESH_TIMEOUT - Duration::from_secs(2),
                resolve_position_risk_batch(requests),
            )
            .await
            .ok()
            .and_then(Result::ok),
            None => None,
        };
        let result = result.filter(|_| {
            self.submission_gate
                .as_ref()
                .is_some_and(|gate| !gate.blocks_submissions())
        });
        refresh.finish(result, Stamp::now)
    }

    pub(crate) async fn refresh_usdm_wallet(&self) -> bool {
        let Some(refresh) = self.usdm_wallet.begin(Stamp::now) else {
            return false;
        };
        let request = tokio::time::timeout(Duration::from_secs(2), async {
            self.order_manager
                .lock()
                .await
                .usdm_wallet_request(refresh.scope())
        })
        .await
        .ok()
        .flatten();
        let result = match request {
            Some(request) => tokio::time::timeout(Duration::from_secs(5), request)
                .await
                .ok()
                .and_then(Result::ok),
            None => None,
        };
        refresh.finish(result, Stamp::now)
    }

    /// Refresh one bounded Spot-only account snapshot, independently of fee
    /// refresh. Any failed refresh removes the old observation. No callback
    /// waits for the network or obtains a manager lock to read the cache.
    pub async fn refresh_spot_wallet(&self, instruments: &[Instrument]) -> bool {
        let Some(refresh) = self
            .spot_wallet
            .begin_with_clock(instruments, || (Utc::now(), std::time::Instant::now()))
        else {
            return false;
        };
        let request = tokio::time::timeout(Duration::from_secs(2), async {
            self.order_manager
                .lock()
                .await
                .spot_wallet_request(refresh.scope())
        })
        .await
        .ok()
        .flatten();
        let result = match request {
            Some(request) => tokio::time::timeout(Duration::from_secs(5), request)
                .await
                .ok()
                .and_then(Result::ok),
            None => None,
        };
        refresh.finish_with_clock(result, || (Utc::now(), std::time::Instant::now()))
    }

    /// Refresh the bounded live Spot/USD-M fee cache from authenticated gateway
    /// observations. Network calls run outside the OMS lock and are bounded
    /// so a slow exchange cannot stall order submission or the market loop.
    pub async fn refresh_live_cost_observations(&self, instruments: &[Instrument]) -> usize {
        const MAX_PARALLEL: usize = 4;
        let Some(refresh) = self.live_costs.begin(instruments) else {
            tracing::warn!("live fee context scope refused");
            return 0;
        };
        if refresh.scope().is_empty() {
            return refresh
                .finish_with_clock(Vec::new(), || (Utc::now(), std::time::Instant::now()));
        }
        let requests = match tokio::time::timeout(Duration::from_secs(2), async {
            let manager = self.order_manager.lock().await;
            refresh
                .scope()
                .iter()
                .cloned()
                .map(|instrument| {
                    let selected = instrument.clone();
                    let request: LiveFeeRequest = if instrument.asset_class == AssetClass::Spot {
                        let request = manager.spot_fee_schedule_request(instrument.clone());
                        Box::pin(async move {
                            let schedule = request.await?;
                            CostObservation::from_live_spot_fee_schedule(&selected, &schedule)
                                .ok_or_else(|| "invalid authenticated Spot fee evidence".into())
                        })
                    } else {
                        let request = manager.futures_fee_schedule_request(instrument.clone());
                        Box::pin(async move {
                            let schedule = request.await?;
                            CostObservation::from_live_futures_fee_schedule(&selected, &schedule)
                                .ok_or_else(|| "invalid authenticated USD-M fee evidence".into())
                        })
                    };
                    (instrument, request)
                })
                .collect::<Vec<_>>()
        })
        .await
        {
            Ok(requests) => requests,
            Err(_) => {
                tracing::warn!("live fee context could not obtain OMS request handles");
                return 0;
            }
        };
        let mut pending = requests.into_iter();
        let mut tasks = tokio::task::JoinSet::new();
        for _ in 0..MAX_PARALLEL {
            if let Some((instrument, request)) = pending.next() {
                tasks.spawn(resolve_fee_schedule(instrument, request));
            }
        }
        let mut results = Vec::new();
        while let Some(joined) = tasks.join_next().await {
            match joined {
                Ok(result) => results.push(result),
                Err(error) => tracing::warn!(%error, "live fee context task failed"),
            }
            if let Some((instrument, request)) = pending.next() {
                tasks.spawn(resolve_fee_schedule(instrument, request));
            }
        }
        for (symbol, result) in &results {
            if let Err(reason) = result {
                tracing::warn!(%symbol, %reason, "live fee context unavailable");
            }
        }
        refresh.finish_with_clock(results, || (Utc::now(), std::time::Instant::now()))
    }

    pub(crate) fn with_stop_checkpoint(mut self, checkpoint: Option<Arc<StopCheckpoint>>) -> Self {
        self.stop_checkpoint = checkpoint;
        self
    }

    pub(crate) fn with_recovered_lifecycle(
        mut self,
        callbacks: Vec<ParentCallbackCheckpoint>,
        last_intent: u64,
        run_scope: Option<uuid::Uuid>,
    ) -> Self {
        self.recovered_parent_callbacks = callbacks;
        self.recovered_last_intent = last_intent;
        if let Some(run_scope) = run_scope {
            self.intent_scope = run_scope;
        }
        self
    }

    /// Scope of the live executor's session-local strategy intent ordinals.
    pub fn intent_scope(&self) -> uuid::Uuid {
        self.intent_scope
    }

    /// Construct before the manager is shared with async exchange tasks,
    /// ensuring the executor sees the actual OMS gate without lock contention.
    pub(crate) fn with_submission_gate(
        order_manager: Arc<tokio::sync::Mutex<OrderManager>>,
        submission_gate: Option<Arc<apexes_oms::KillSwitch>>,
    ) -> Self {
        Self {
            order_manager,
            submission_gate,
            intent_scope: uuid::Uuid::new_v4(),
            last_open_orders: std::sync::Mutex::new(HashMap::new()),
            spot_wallet: LiveWalletCache::default(),
            usdm_wallet: LiveUsdmWallet::default(),
            usdm_position_risk: LiveUsdmPositionRisk::default(),
            live_costs: LiveFeeCache::default(),
            live_depth_books: std::sync::Mutex::new(LiveDepthCache::default()),
            live_ticker_fence: std::sync::Mutex::new(LiveTickerFence::default()),
            live_funding: std::sync::Mutex::new(apexes_strategy::LiveFundingCache::default()),
            stop_checkpoint: None,
            recovered_parent_callbacks: Vec::new(),
            recovered_last_intent: 0,
        }
    }
}

/// Runs `future` as its own task and waits for its result.
///
/// For work that holds the order manager's lock across network calls. Inside
/// a stream polled only when the trading loop takes a turn, such a future is
/// suspended mid-call while STILL HOLDING the lock whenever the loop does
/// something else, and the loop's next need for the lock deadlocks against it
/// (found on the real testnet: the engine froze after a reconcile, the
/// stale-data halt fired, and it never logged again). As a task it keeps
/// running to completion whether or not anyone is polling, so the lock is
/// always released. It also finishes if the waiting side is dropped, rather
/// than being cancelled half way through a reconcile.
async fn run_detached<T, F>(in_flight: &Arc<tokio::sync::Semaphore>, future: F) -> Option<T>
where
    T: Send + 'static,
    F: std::future::Future<Output = T> + Send + 'static,
{
    // Acquire before spawning, not inside the detached task: a stop can
    // otherwise race with a task that has not yet been scheduled.
    let permit = in_flight.clone().acquire_owned().await.ok()?;
    match tokio::spawn(async move {
        let _permit = permit;
        future.await
    })
    .await
    {
        Ok(value) => Some(value),
        Err(error) => {
            tracing::error!(?error, "order-manager task failed");
            None
        }
    }
}

/// Live callbacks expose only the validated quote carried by the current
/// live market-data Tick event. A ticker is not a synchronized depth book,
/// so no depth levels or sequence guarantees are inferred from it.
#[cfg(test)]
fn live_book_observation(event: &MarketEvent, now: DateTime<Utc>) -> Option<BookObservation> {
    BookObservation::from_live_tick(event, now)
}

#[async_trait]
impl OrderExecutor for OrderManagerExecutor {
    fn supports_operator_controls(&self) -> bool {
        true
    }

    async fn submit_manual(
        &self,
        intent: &OrderIntent,
        positions: &HashMap<String, Position>,
        balances: &HashMap<String, Decimal>,
        now: DateTime<Utc>,
    ) -> Result<(Order, Vec<Fill>), ApexesError> {
        self.submit(intent, positions, balances, now).await
    }

    async fn cancel_manual(&self, order_id: OrderId) -> Result<(), ApexesError> {
        self.order_manager
            .lock()
            .await
            .cancel_order(order_id)
            .await
            .map_err(|error| ApexesError::OrderRejected {
                reason: format!("manual cancellation refused: {error}"),
            })
    }

    fn checkpoint_predecessor(&self) -> Option<apexes_strategy::checkpoint::CheckpointReceipt> {
        self.stop_checkpoint
            .as_ref()
            .map(|request| request.previous.clone())
    }

    fn retain_opening_risk_snapshot(&self, snapshot: &[u8]) -> Result<(), ApexesError> {
        let Some(request) = &self.stop_checkpoint else {
            return Ok(());
        };
        let handoff = request
            .opening_risk_handoff
            .lock()
            .map_err(|_| ApexesError::InvalidBacktestConfig {
                reason: "opening risk handoff lock poisoned".into(),
            })?
            .take();
        if let Some((selection, handoff)) = handoff {
            crate::OpeningRiskReceipt::retain(&selection, self.intent_scope, snapshot, handoff)
                .map_err(|error| ApexesError::InvalidBacktestConfig {
                    reason: format!("opening risk handoff refused: {error}"),
                })?;
        }
        Ok(())
    }

    async fn inspect_periodic_candidate_prefix(
        &self,
        previous: &apexes_strategy::checkpoint::CheckpointReceipt,
        cursor: apexes_strategy::checkpoint::StateCursor,
        last_intent: u64,
        envelope: &[u8],
    ) -> Option<apexes_strategy::PeriodicExecutionPrefix> {
        self.stop_checkpoint
            .as_ref()
            .filter(|r| &r.previous == previous)?;
        let mut manager = self.order_manager.try_lock().ok()?;
        tokio::time::timeout(
            Duration::from_millis(250),
            manager.inspect_periodic_candidate_prefix(
                previous,
                cursor,
                self.intent_scope,
                last_intent,
                envelope,
            ),
        )
        .await
        .ok()?
        .ok()
    }

    async fn inspect_periodic_candidate_prefix_with_parent_callbacks(
        &self,
        previous: &apexes_strategy::checkpoint::CheckpointReceipt,
        cursor: apexes_strategy::checkpoint::StateCursor,
        last_intent: u64,
        envelope: &[u8],
        parents: &[apexes_strategy::ParentCallbackCheckpoint],
    ) -> Option<apexes_strategy::PeriodicExecutionPrefix> {
        self.stop_checkpoint
            .as_ref()
            .filter(|r| &r.previous == previous)?;
        let mut manager = self.order_manager.try_lock().ok()?;
        tokio::time::timeout(
            Duration::from_millis(250),
            manager.inspect_periodic_candidate_prefix_with_parent_callbacks(
                previous,
                cursor,
                self.intent_scope,
                last_intent,
                envelope,
                parents,
            ),
        )
        .await
        .ok()?
        .ok()
    }

    async fn publish_completed_checkpoint(
        &self,
        previous: &apexes_strategy::checkpoint::CheckpointReceipt,
        cursor: apexes_strategy::checkpoint::StateCursor,
        last_intent: u64,
        envelope: &[u8],
    ) -> Result<(), ApexesError> {
        self.publish_checkpoint_attachment(previous, cursor, last_intent, envelope, None, &[])
            .await
    }

    async fn publish_completed_checkpoint_with_capture(
        &self,
        previous: &apexes_strategy::checkpoint::CheckpointReceipt,
        cursor: apexes_strategy::checkpoint::StateCursor,
        last_intent: u64,
        envelope: &[u8],
        capture: &[u8],
    ) -> Result<(), ApexesError> {
        self.publish_checkpoint_attachment(
            previous,
            cursor,
            last_intent,
            envelope,
            Some(capture),
            &[],
        )
        .await
    }

    async fn publish_completed_checkpoint_with_parent_callbacks(
        &self,
        previous: &apexes_strategy::checkpoint::CheckpointReceipt,
        cursor: apexes_strategy::checkpoint::StateCursor,
        last_intent: u64,
        envelope: &[u8],
        parents: &[apexes_strategy::ParentCallbackCheckpoint],
    ) -> Result<(), ApexesError> {
        self.publish_checkpoint_attachment(previous, cursor, last_intent, envelope, None, parents)
            .await
    }

    async fn publish_completed_checkpoint_with_capture_and_parent_callbacks(
        &self,
        previous: &apexes_strategy::checkpoint::CheckpointReceipt,
        cursor: apexes_strategy::checkpoint::StateCursor,
        last_intent: u64,
        envelope: &[u8],
        capture: &[u8],
        parents: &[apexes_strategy::ParentCallbackCheckpoint],
    ) -> Result<(), ApexesError> {
        self.publish_checkpoint_attachment(
            previous,
            cursor,
            last_intent,
            envelope,
            Some(capture),
            parents,
        )
        .await
    }

    fn intent_run_scope(&self) -> Option<uuid::Uuid> {
        Some(self.intent_scope)
    }

    fn recovered_parent_callbacks(&self) -> Vec<ParentCallbackCheckpoint> {
        self.recovered_parent_callbacks.clone()
    }

    fn recovered_last_intent(&self) -> u64 {
        self.recovered_last_intent
    }
    fn spot_wallet_observation(
        &self,
        instrument: &Instrument,
        now: DateTime<Utc>,
    ) -> Option<apexes_core::SpotWalletObservation> {
        self.spot_wallet
            .observation_with_clock(instrument, now, || (Utc::now(), std::time::Instant::now()))
    }

    fn usdm_wallet_observation(
        &self,
        instrument: &Instrument,
        now: DateTime<Utc>,
    ) -> Option<apexes_core::UsdmWalletObservation> {
        let gate = self.submission_gate.as_ref()?;
        if gate.blocks_submissions() {
            return None;
        }
        self.usdm_wallet.observation(instrument, now, Stamp::now)
    }

    fn usdm_position_risk_observation(
        &self,
        instrument: &Instrument,
        now: DateTime<Utc>,
    ) -> Option<apexes_core::UsdmPositionRiskObservation> {
        let gate = self.submission_gate.as_ref()?;
        if gate.blocks_submissions() {
            return None;
        }
        let observation = self
            .usdm_position_risk
            .observation(instrument, now, Stamp::now)?;
        (!gate.blocks_submissions()).then_some(observation)
    }

    fn cost_observation(&self, instrument: &Instrument) -> Option<CostObservation> {
        self.live_costs
            .observation_with_clock(instrument, || (Utc::now(), std::time::Instant::now()))
    }

    fn health_observation(&self) -> Option<apexes_strategy::HealthObservation> {
        if let Some(gate) = &self.submission_gate {
            return Some(gate.health_observation());
        }
        // Standalone adapter callers may have constructed the executor
        // while the manager was locked. Never wait on a network-held lock.
        self.order_manager
            .try_lock()
            .ok()
            .and_then(|manager| manager.submission_gate())
            .map(|gate| gate.health_observation())
    }

    fn book_observation(&self, event: &MarketEvent, now: DateTime<Utc>) -> Option<BookObservation> {
        self.book_with_clock(event, now, || (Utc::now(), std::time::Instant::now()))
    }

    fn live_next_funding_observation(
        &self,
        event: &MarketEvent,
        instrument: &Instrument,
        now: DateTime<Utc>,
    ) -> Option<Option<apexes_strategy::NextFundingContext>> {
        Some(self.live_funding.try_lock().ok().and_then(|mut cache| {
            cache.observe_with_clocks(
                event,
                instrument,
                now,
                Utc::now(),
                std::time::Instant::now(),
            )
        }))
    }

    fn depth_book_observation(
        &self,
        event: &MarketEvent,
        now: DateTime<Utc>,
    ) -> Option<DepthBookObservation> {
        self.depth_book_with_clocks(event, now, || (Utc::now(), std::time::Instant::now()))
    }

    async fn submit(
        &self,
        intent: &OrderIntent,
        positions: &HashMap<String, Position>,
        balances: &HashMap<String, Decimal>,
        now: DateTime<Utc>,
    ) -> Result<(Order, Vec<Fill>), ApexesError> {
        self.submit_correlated(intent, positions, balances, now, None)
            .await
    }

    async fn submit_correlated(
        &self,
        intent: &OrderIntent,
        positions: &HashMap<String, Position>,
        balances: &HashMap<String, Decimal>,
        _now: DateTime<Utc>,
        intent_id: Option<apexes_strategy::IntentId>,
    ) -> Result<(Order, Vec<Fill>), ApexesError> {
        // `now` is unused: `OrderManager::submit_order` stamps its own
        // `Order::created_at`/`updated_at` via `Utc::now()` internally
        // -- unlike `MatchingEngine`, which needs a caller-supplied
        // simulation clock, live trading always means "right now".
        let mut manager = self.order_manager.lock().await;
        let order_id = match intent_id {
            Some(intent_id) => {
                manager
                    .submit_correlated_order(
                        intent.clone(),
                        positions,
                        balances,
                        apexes_oms::IntentLink {
                            run_scope: self.intent_scope,
                            intent_id,
                        },
                    )
                    .await
            }
            None => {
                manager
                    .submit_order(intent.clone(), positions, balances)
                    .await
            }
        }
        .map_err(|error| ApexesError::OrderRejected {
            reason: error.to_string(),
        })?;

        // `OrderManager::submit_order` returns only `OrderId`, but the
        // trait needs the full `Order` -- look up the just-inserted
        // order while still holding the same lock guard (avoids a
        // second lock acquisition and any TOCTOU window against a
        // concurrent `cancel_order`/`apply_exchange_update` call).
        let order = manager
            .open_orders()
            .get(&order_id)
            .cloned()
            .ok_or_else(|| ApexesError::OrderRejected {
                reason: format!(
                    "order {order_id:?} not found in open_orders immediately after submission"
                ),
            })?;

        // Real fills never arrive synchronously in live trading -- they
        // surface later via `LiveSupplementalFillSource`'s merged
        // `exchange_updates`/`reconcile()` stream.
        Ok((order, Vec::new()))
    }

    async fn acknowledge_supplemental_fills(&self, fills: &[Fill], applied: bool) {
        let ids: Vec<_> = fills.iter().map(|fill| fill.id).collect();
        self.order_manager
            .lock()
            .await
            .acknowledge_fill_batch(&ids, applied)
            .await;
    }

    async fn persisted_supplemental_fill_links(
        &self,
        fills: &[Fill],
    ) -> Option<Vec<apexes_strategy::PersistedFillLink>> {
        use apexes_strategy::PersistedFillLink;
        let manager = self.order_manager.lock().await;
        // Standalone/unmanaged adapters retain their existing correlation.
        manager.fill_delivery_progress()?;
        let ids: Vec<_> = fills.iter().map(|fill| fill.id).collect();
        let result =
            tokio::time::timeout(Duration::from_secs(2), manager.fill_identities(&ids)).await;
        let Ok(Ok(identities)) = result else {
            return Some(vec![PersistedFillLink::Unavailable; fills.len()]);
        };
        Some(
            fills
                .iter()
                .zip(identities)
                .map(|(fill, identity)| {
                    let Some(identity) = identity.filter(|e| e.fill == *fill) else {
                        return PersistedFillLink::Unavailable;
                    };
                    match (identity.intent_link, identity.child_link) {
                        (Some(link), None) => PersistedFillLink::Direct {
                            run_scope: link.run_scope,
                            intent_id: link.intent_id,
                        },
                        (None, Some(link)) => PersistedFillLink::Child {
                            parent_id: link.parent_id,
                            dispatch_id: link.dispatch_id,
                        },
                        (None, None) => PersistedFillLink::Unlinked,
                        _ => PersistedFillLink::Unavailable,
                    }
                })
                .collect(),
        )
    }

    fn report_live_fill_attribution_fault(&self) {
        if let Some(gate) = &self.submission_gate {
            gate.fault("live fill attribution unavailable or contradictory");
        } else if let Ok(manager) = self.order_manager.try_lock() {
            manager.report_health_fault("live fill attribution unavailable or contradictory");
        }
    }

    async fn acknowledge_supplemental_notifications(&self, fills: &[Fill], returned: bool) {
        let ids: Vec<_> = fills.iter().map(|fill| fill.id).collect();
        self.order_manager
            .lock()
            .await
            .acknowledge_fill_notifications(&ids, returned);
    }

    async fn ready_live_terminals(&self) -> Vec<apexes_strategy::LiveTerminalEvidence> {
        use apexes_core::OrderStatus;
        use apexes_strategy::{LiveTerminalEvidence, LiveTerminalStatus, PersistedFillLink};
        let mut manager = self.order_manager.lock().await;
        manager
            .ready_terminal_batch()
            .await
            .into_iter()
            .filter_map(|e| {
                let status = match e.order.status {
                    OrderStatus::Filled => LiveTerminalStatus::Filled,
                    OrderStatus::Cancelled => LiveTerminalStatus::Cancelled,
                    OrderStatus::Rejected => LiveTerminalStatus::Rejected,
                    _ => return None,
                };
                let link = match (e.intent_link, e.child_link) {
                    (Some(link), None) => PersistedFillLink::Direct {
                        run_scope: link.run_scope,
                        intent_id: link.intent_id,
                    },
                    (None, Some(link)) => PersistedFillLink::Child {
                        parent_id: link.parent_id,
                        dispatch_id: link.dispatch_id,
                    },
                    (None, None) => PersistedFillLink::Unlinked,
                    _ => PersistedFillLink::Unavailable,
                };
                Some(LiveTerminalEvidence {
                    order: e.order,
                    status,
                    link,
                })
            })
            .collect()
    }

    async fn acknowledge_live_terminals(&self, ids: &[OrderId]) {
        self.order_manager
            .lock()
            .await
            .acknowledge_terminal_batch(ids);
    }

    fn on_market_event(&self, _event: &MarketEvent) -> Vec<(OrderId, Vec<Fill>)> {
        // Live trading holds no local resting-order simulation to react
        // to market data with -- all fills come from the exchange via
        // `LiveSupplementalFillSource`.
        Vec::new()
    }

    /// Waits at most [`OPEN_ORDERS_LOCK_WAIT`] for the order manager. While
    /// it is busy (a reconcile or a submission waiting on the exchange) the
    /// last known open orders are returned instead.
    ///
    /// Blocking here would stall market-event processing for as long as the
    /// exchange takes to answer, and the stale-data watchdog would then halt a
    /// session whose feed is fine. The cost of the shortcut is a view that can
    /// lag by one exchange round trip: the strategy might not yet see an order
    /// it just had accepted, which `submit` itself still guards (it takes the
    /// real lock).
    async fn open_orders(&self) -> HashMap<OrderId, Order> {
        match tokio::time::timeout(OPEN_ORDERS_LOCK_WAIT, self.order_manager.lock()).await {
            Ok(manager) => {
                let fresh = manager.open_orders().clone();
                if let Ok(mut cache) = self.last_open_orders.lock() {
                    *cache = fresh.clone();
                }
                fresh
            }
            Err(_) => self
                .last_open_orders
                .lock()
                .map(|cache| cache.clone())
                .unwrap_or_default(),
        }
    }

    async fn callback_order_state(
        &self,
        instruments: &[Instrument],
        balances: &HashMap<String, Decimal>,
        parents: &HashMap<apexes_strategy::ParentOrderId, apexes_strategy::ParentOrderStatus>,
    ) -> apexes_strategy::CallbackOrderState {
        // Do not perform an extra manager lock acquisition after reading
        // orders. A cached fallback carries orders only, never capital.
        match tokio::time::timeout(OPEN_ORDERS_LOCK_WAIT, self.order_manager.lock()).await {
            Ok(mut manager) => {
                let open_orders = manager.open_orders().clone();
                if let Ok(mut cache) = self.last_open_orders.lock() {
                    *cache = open_orders.clone();
                }
                apexes_strategy::CallbackOrderState {
                    open_orders,
                    local_capital: manager
                        .callback_local_capital(instruments, balances, parents)
                        .await
                        .map(apexes_strategy::CapitalSnapshot::managed_oms),
                }
            }
            Err(_) => apexes_strategy::CallbackOrderState {
                open_orders: self
                    .last_open_orders
                    .lock()
                    .map(|cache| cache.clone())
                    .unwrap_or_default(),
                local_capital: None,
            },
        }
    }
}

/// Matches today's live-trading behavior (see the margin/de-risking
/// blocks in `runner.rs`'s `run_live_trading`): margin-breach
/// liquidations are NEVER auto-executed regardless of configuration --
/// real liquidation is the exchange's own responsibility, and this
/// system only logs loudly and relies on `MarginMonitor`'s
/// `PreTradeCheck` to block new orders for the affected symbol.
/// Extreme-market de-risking orders follow `auto_derisk_live`: `false`
/// (the default) means monitor-only, matching the margin-breach
/// precedent; `true` means actually submit the partial close through
/// the exchange, same as backtest/paper.
#[derive(Debug, Clone, Copy)]
pub struct LiveLiquidationPolicy {
    auto_derisk_live: bool,
}

impl LiveLiquidationPolicy {
    /// `auto_derisk_live`: copied from `LiveTradingConfig::auto_derisk_live`
    /// at construction time.
    pub fn new(auto_derisk_live: bool) -> Self {
        Self { auto_derisk_live }
    }
}

impl LiquidationPolicy for LiveLiquidationPolicy {
    fn should_auto_execute(&self, reason: LiquidationReason) -> bool {
        match reason {
            // Unconditional -- deliberately does NOT read
            // `self.auto_derisk_live` for this arm. This is a real-money
            // safety property: real liquidation is the exchange's own
            // responsibility, and no configuration is allowed to make
            // this system auto-submit a margin-breach liquidation order.
            LiquidationReason::MarginBreach => false,
            LiquidationReason::ExtremeMarketCondition => self.auto_derisk_live,
        }
    }
}

/// One `reconcile()` as its own task (see [`run_detached`]); the fills it
/// found, or none (with a warning) if it failed.
async fn reconcile_detached(
    order_manager: &Arc<tokio::sync::Mutex<OrderManager>>,
    why: &'static str,
    in_flight: &Arc<tokio::sync::Semaphore>,
) -> Vec<Fill> {
    let order_manager = Arc::clone(order_manager);
    run_detached(in_flight, async move {
        order_manager.lock().await.reconcile().await
    })
    .await
    .and_then(|result| {
        result
            .map(|changes| changes.into_iter().flat_map(|(_, fills)| fills).collect())
            .map_err(|error| {
                tracing::warn!(
                    ?error,
                    why,
                    "LiveSupplementalFillSource: reconcile() failed"
                );
            })
            .ok()
    })
    .unwrap_or_default()
}

/// Adapts live trading's real fill sources -- the exchange's push-based
/// `exchange_updates` stream plus a periodic `OrderManager::reconcile()`
/// poll -- to `SupplementalFillSource`, merging both into one
/// `Stream<Item = Vec<Fill>>` via a `tokio::select!`-driven
/// `futures::stream::unfold` wrapper (`tokio-stream` is not a workspace
/// dependency, so no merge combinator from that crate is used).
///
/// Callers MUST pass an `exchange_updates` stream that is already
/// `.chain(futures::stream::pending())`-guarded (as `run_live_trading`'s
/// existing construction site already does) -- this adapter does not
/// re-apply that guard itself, to avoid double-guarding. If the
/// supplied stream unexpectedly ends anyway, this adapter's merged
/// stream ends too (rather than risk busy-looping), which is a
/// defensive fallback, not the expected steady-state path.
///
/// Empty batches are yielded only as an explicit managed terminal
/// notification wake. They never add an equity point or synthesize a fill.
pub struct LiveSupplementalFillSource<S> {
    order_manager: Arc<tokio::sync::Mutex<OrderManager>>,
    exchange_updates: S,
    reconcile_interval: tokio::time::Interval,
    /// Optional "the push stream just (re)connected" signal: triggers an
    /// immediate `reconcile()` instead of waiting for the next tick.
    resync: Option<Arc<tokio::sync::Notify>>,
    terminal_wakeup: Option<Arc<tokio::sync::Notify>>,
    in_flight: Arc<tokio::sync::Semaphore>,
}

impl<S> LiveSupplementalFillSource<S>
where
    S: Stream<Item = ExchangeUpdate> + Unpin + Send,
{
    pub fn new(
        order_manager: Arc<tokio::sync::Mutex<OrderManager>>,
        exchange_updates: S,
        reconcile_interval: Duration,
    ) -> Self {
        Self {
            order_manager,
            exchange_updates,
            reconcile_interval: tokio::time::interval(reconcile_interval),
            resync: None,
            terminal_wakeup: None,
            in_flight: Arc::new(tokio::sync::Semaphore::new(1)),
        }
    }

    /// Wake for committed terminal evidence from OMS/background tasks.
    pub fn with_terminal_wakeup(mut self, wakeup: Arc<tokio::sync::Notify>) -> Self {
        self.terminal_wakeup = Some(wakeup);
        self
    }

    /// Reconcile immediately whenever `resync` is notified (see
    /// `UserDataStreamHandle::resync_notifier`).
    pub fn with_resync(mut self, resync: Arc<tokio::sync::Notify>) -> Self {
        self.resync = Some(resync);
        self
    }
}

impl<S> SupplementalFillSource for LiveSupplementalFillSource<S>
where
    S: Stream<Item = ExchangeUpdate> + Unpin + Send,
{
    async fn quiesce_for_checkpoint(&mut self) -> Result<(), ApexesError> {
        // The stream is already dropped, so it cannot spawn new work.
        // Do not cancel a reconciliation halfway through a durable write.
        let _permit = tokio::time::timeout(Duration::from_secs(5), self.in_flight.acquire())
            .await
            .map_err(|_| ApexesError::InvalidBacktestConfig {
                reason: "checkpoint supplemental work did not quiesce".into(),
            })?
            .map_err(|_| ApexesError::InvalidBacktestConfig {
                reason: "checkpoint supplemental work tracker closed".into(),
            })?;
        Ok(())
    }

    fn stream(&mut self) -> impl Stream<Item = Vec<Fill>> + Unpin + '_ {
        let state = (
            Arc::clone(&self.order_manager),
            &mut self.exchange_updates,
            &mut self.reconcile_interval,
            self.resync.clone(),
            self.terminal_wakeup.clone(),
            self.in_flight.clone(),
        );

        // Boxed so the resulting stream is unconditionally `Unpin`
        // (an `async` block driving `tokio::select!` internally is
        // generally `!Unpin`; `Pin<Box<_>>` is `Unpin` regardless of
        // the boxed value, satisfying this trait method's signature).
        Box::pin(futures::stream::unfold(
            state,
            |(
                order_manager,
                exchange_updates,
                reconcile_interval,
                resync,
                terminal_wakeup,
                in_flight,
            )| async move {
                loop {
                    let legacy_fills = tokio::select! {
                        update = exchange_updates.next() => {
                            let update = update?;
                            run_detached(&in_flight, {
                                let order_manager = Arc::clone(&order_manager);
                                async move {
                                    order_manager.lock().await.apply_exchange_update(
                                        update.client_order_id, update.exchange_order_id, update.status,
                                    ).await
                                }
                            }).await.and_then(|result| {
                                result.map_err(|_| {
                                    tracing::warn!("live exchange update reconciliation failed");
                                }).ok()
                            }).unwrap_or_default()
                        }
                        _ = async {
                            match &resync {
                                Some(notify) => notify.notified().await,
                                None => futures::future::pending::<()>().await,
                            }
                        } => {
                            reconcile_detached(&order_manager, "resync", &in_flight).await
                        }
                        _ = async {
                            match &terminal_wakeup {
                                Some(notify) => notify.notified().await,
                                None => futures::future::pending::<()>().await,
                            }
                        } => Vec::new(),
                        _ = reconcile_interval.tick() => {
                            reconcile_detached(&order_manager, "periodic", &in_flight).await
                        }
                    };
                    // Managed sessions recover committed executions even
                    // if the writer was a cancel sweep or a reconciliation
                    // task which subsequently failed.
                    let durable = run_detached(&in_flight, {
                        let order_manager = Arc::clone(&order_manager);
                        async move { order_manager.lock().await.durable_fill_batch().await }
                    })
                    .await;
                    let fills = match durable {
                        Some(Some(fills)) => fills,
                        Some(None) => legacy_fills,
                        None => Vec::new(),
                    };
                    if fills.is_empty() {
                        let ready =
                            run_detached(&in_flight, {
                                let order_manager = Arc::clone(&order_manager);
                                async move {
                                    order_manager.lock().await.has_ready_terminal_batch().await
                                }
                            })
                            .await
                            .unwrap_or(false);
                        if !ready {
                            continue;
                        }
                    }
                    return Some((
                        fills,
                        (
                            order_manager,
                            exchange_updates,
                            reconcile_interval,
                            resync,
                            terminal_wakeup,
                            in_flight,
                        ),
                    ));
                }
            },
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use apexes_core::registry::Registry;
    use apexes_core::{
        AssetClass, Instrument, MarketType, OrderStatus, OrderType, PriceLevel, Side,
        SpotFeeSchedule, TradeEvent, Venue,
    };
    use apexes_oms::{ExchangeFill, ExecutionGateway, MockExecutionGateway, OrderStore};
    use apexes_strategy::{BookIntegrity, BookSource, OrderRouting};
    use rust_decimal_macros::dec;

    const POSTGRES_URL: &str = "postgres://apexes:apexes@localhost:5432/apexes";

    fn live_tick(timestamp: DateTime<Utc>) -> MarketEvent {
        MarketEvent::Tick(apexes_core::Tick {
            symbol: "BTCUSDT".into(),
            venue: apexes_core::Venue::Binance,
            bid_price: dec!(100),
            bid_size: dec!(2),
            ask_price: dec!(101),
            ask_size: dec!(3),
            timestamp,
        })
    }

    #[test]
    fn wallet_cache_refuses_unselected_and_noncausal_observations() {
        use apexes_core::{SpotWalletBalance, SpotWalletSnapshot};
        let pair = Instrument::new(
            "BTCUSDT",
            MarketType::Crypto,
            Venue::Binance,
            AssetClass::Spot,
            Some("BTC".into()),
            Some("USDT".into()),
            dec!(0.01),
            dec!(0.001),
            Decimal::ONE,
        )
        .unwrap();
        let at = Utc::now();
        let snapshot = SpotWalletSnapshot::new(
            at,
            at,
            [
                (
                    "BTC".into(),
                    SpotWalletBalance {
                        free: dec!(0),
                        locked: dec!(2),
                    },
                ),
                (
                    "USDT".into(),
                    SpotWalletBalance {
                        free: dec!(100),
                        locked: dec!(3),
                    },
                ),
                (
                    "ETH".into(),
                    SpotWalletBalance {
                        free: dec!(5),
                        locked: dec!(0),
                    },
                ),
            ],
        )
        .unwrap();
        let cache = LiveWalletCache::default();
        assert!(
            cache
                .begin(std::slice::from_ref(&pair), at)
                .unwrap()
                .finish(Some(snapshot), at)
        );
        let view = cache.observation(&pair, at, at).unwrap();
        assert_eq!(view.base().free, Decimal::ZERO);
        assert_eq!(view.base().locked, dec!(2));
        assert_eq!(view.quote().free, dec!(100));
        assert!(
            cache
                .observation(&pair, at - chrono::TimeDelta::nanoseconds(1), at)
                .is_none()
        );
        assert!(
            cache
                .observation(&pair, at, at + chrono::TimeDelta::seconds(31))
                .is_none()
        );
        let mut other = pair.clone();
        other.symbol = "ETHUSDT".into();
        other.base_currency = Some("ETH".into());
        assert!(cache.observation(&other, at, at).is_none());
        other = pair.clone();
        other.tick_size = dec!(0.02);
        assert!(cache.observation(&other, at, at).is_none());
    }

    #[test]
    fn live_context_exposes_only_fresh_valid_top_of_book_quotes() {
        let at = DateTime::from_timestamp(1_800_000_000, 0).unwrap();
        let event = live_tick(at);
        let now = at + chrono::TimeDelta::milliseconds(250);
        let book = live_book_observation(&event, now).expect("fresh ticker quote");
        assert_eq!(book.source, BookSource::LiveTopOfBookTicker);
        assert_eq!(book.integrity, BookIntegrity::TopOfBookQuote);
        assert_eq!(book.sequence, None);
        assert_eq!(book.age_ms(), 250);
        assert_eq!(book.spread(), Some(dec!(1)));
        assert!(book.matches_at(&event, now));
        assert_eq!(
            book.estimate_top_of_book_slippage_bps(apexes_core::Side::Buy, dec!(2))
                .map(|value| value.round_dp(8)),
            Some(dec!(49.75124378))
        );
    }

    #[test]
    fn live_context_refuses_stale_future_crossed_locked_and_empty_quotes() {
        let at = DateTime::from_timestamp(1_800_000_000, 0).unwrap();
        assert!(
            live_book_observation(&live_tick(at), at + chrono::TimeDelta::milliseconds(1_001))
                .is_none()
        );
        assert!(
            live_book_observation(&live_tick(at + chrono::TimeDelta::milliseconds(1)), at)
                .is_none()
        );

        for (bid, bid_size, ask, ask_size) in [
            (dec!(102), dec!(1), dec!(101), dec!(1)),
            (dec!(101), dec!(1), dec!(101), dec!(1)),
            (dec!(100), dec!(0), dec!(101), dec!(1)),
            (dec!(100), dec!(1), dec!(101), dec!(0)),
            (Decimal::ZERO, dec!(1), dec!(101), dec!(1)),
        ] {
            let MarketEvent::Tick(mut tick) = live_tick(at) else {
                unreachable!()
            };
            tick.bid_price = bid;
            tick.bid_size = bid_size;
            tick.ask_price = ask;
            tick.ask_size = ask_size;
            assert!(live_book_observation(&MarketEvent::Tick(tick), at).is_none());
        }
    }

    #[test]
    fn live_context_never_treats_mark_price_or_unbuilt_depth_as_a_book() {
        let at = DateTime::from_timestamp(1_800_000_000, 0).unwrap();
        let mark = MarketEvent::MarkPrice(apexes_core::MarkPriceUpdate {
            symbol: "BTCUSDT".into(),
            venue: apexes_core::Venue::Binance,
            mark_price: dec!(100),
            timestamp: at,
            funding: None,
        });
        let depth_delta = MarketEvent::Depth(apexes_core::DepthUpdate {
            source: None,
            asset_class: None,
            symbol: "BTCUSDT".into(),
            venue: apexes_core::Venue::Binance,
            bids: vec![PriceLevel {
                price: dec!(100),
                quantity: dec!(2),
            }],
            asks: vec![PriceLevel {
                price: dec!(101),
                quantity: dec!(3),
            }],
            sequence: Some(2),
            source_range: Some(apexes_core::DepthSourceRange {
                first: 2,
                last: 2,
                previous_final: Some(1),
            }),
            is_snapshot: false,
            timestamp: at,
        });
        assert!(live_book_observation(&mark, at).is_none());
        assert!(live_book_observation(&depth_delta, at).is_none());
    }

    #[tokio::test]
    async fn dropped_stream_waiter_keeps_detached_work_tracked_until_completion() {
        let tracker = Arc::new(tokio::sync::Semaphore::new(1));
        let (started, running) = tokio::sync::oneshot::channel();
        let (finish, release) = tokio::sync::oneshot::channel();
        let (completed, done) = tokio::sync::oneshot::channel();
        let mut waiter = Box::pin(run_detached(&tracker, async move {
            let _ = started.send(());
            release.await.unwrap();
            let _ = completed.send(());
        }));
        // Poll the caller until the worker has started, then abandon the
        // caller as a select loop does when the market stream stops.
        tokio::select! {
            result = &mut waiter => panic!("worker unexpectedly finished: {result:?}"),
            result = running => result.unwrap(),
        }
        drop(waiter);
        assert!(tracker.try_acquire().is_err());
        finish.send(()).unwrap();
        let permit = tokio::time::timeout(Duration::from_secs(2), tracker.acquire())
            .await
            .unwrap()
            .unwrap();
        done.await.unwrap();
        drop(permit);
        assert!(tracker.try_acquire().is_ok());
    }

    /// Mirrors `apexes-oms::manager`'s and
    /// `live_trading_integration.rs`'s existing test-isolation pattern:
    /// each test constructs its OWN `Registry::new()` (never the
    /// process-wide global one) so its `MockExecutionGateway`
    /// registration can't collide with another test's.
    fn registry_with_gateway(gateway: Arc<dyn ExecutionGateway>) -> Registry {
        let registry = Registry::new();
        registry
            .register::<Arc<dyn ExecutionGateway>, ()>((), gateway)
            .unwrap();
        registry
    }

    /// Truncates both tables before a test runs so tests sharing one
    /// live PostgreSQL database don't see leftover state from earlier
    /// tests -- same rationale as `apexes-oms::manager`'s own
    /// `clean_db` helper.
    async fn clean_db() {
        let pool = sqlx::PgPool::connect(POSTGRES_URL).await.unwrap();
        sqlx::query("TRUNCATE fills, orders")
            .execute(&pool)
            .await
            .unwrap();
    }

    async fn fresh_order_manager(gateway: Arc<dyn ExecutionGateway>) -> OrderManager {
        clean_db().await;
        let store = OrderStore::new(POSTGRES_URL).await.unwrap();
        let registry = registry_with_gateway(gateway);
        OrderManager::new(store, &registry).await.unwrap()
    }

    fn sample_intent() -> OrderIntent {
        OrderIntent {
            reduce_only: false,
            symbol: "BTCUSDT".to_string(),
            venue: Venue::Binance,
            asset_class: AssetClass::Spot,
            side: Side::Buy,
            order_type: OrderType::Market,
            quantity: dec!(1),
            price: None,
            stop_price: None,
            execution_algo: None,
            routing: OrderRouting::Fixed,
            leverage: None,
            margin_mode: None,
        }
    }

    #[tokio::test]
    #[ignore = "requires isolated PostgreSQL"]
    async fn strategy_submission_adapter_persists_run_scoped_identity() {
        let gateway = Arc::new(MockExecutionGateway::new());
        // Use the existing isolation fixture on CI's shared database.
        // Explicit URLs must point at an empty, disposable database.
        let manager = if let Ok(url) = std::env::var("APEXES_INTENT_TEST_PG_URL") {
            let registry = registry_with_gateway(gateway.clone());
            OrderManager::new(OrderStore::new(&url).await.unwrap(), &registry)
                .await
                .unwrap()
        } else {
            fresh_order_manager(gateway.clone()).await
        };
        let shared = Arc::new(tokio::sync::Mutex::new(manager));
        let executor = OrderManagerExecutor::new(shared.clone());
        let scope = executor.intent_scope();
        let second = OrderManagerExecutor::new(shared.clone());
        assert_ne!(scope, second.intent_scope());
        let ordinal = apexes_strategy::IntentId(5);
        let positions = HashMap::new();
        let balances = HashMap::new();
        let (order, fills) = executor
            .submit_correlated(
                &sample_intent(),
                &positions,
                &balances,
                Utc::now(),
                Some(ordinal),
            )
            .await
            .unwrap();
        assert!(fills.is_empty());
        let link = apexes_oms::IntentLink {
            run_scope: scope,
            intent_id: ordinal,
        };
        let evidence = shared
            .lock()
            .await
            .inspect_client_identity(order.id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(evidence.intent_link, Some(link));
        assert_eq!(
            shared
                .lock()
                .await
                .client_order_for_intent(link)
                .await
                .unwrap(),
            Some(order.id)
        );
        let (legacy, _) = executor
            .submit(&sample_intent(), &positions, &balances, Utc::now())
            .await
            .unwrap();
        assert_eq!(
            shared
                .lock()
                .await
                .inspect_client_identity(legacy.id)
                .await
                .unwrap()
                .unwrap()
                .intent_link,
            None
        );
    }

    // Controlled gateway proves that the owned refresh is independent of
    // the manager lock. No exchange traffic or order dispatch is performed.
    struct UsdmWalletFixture {
        gateway: MockExecutionGateway,
        entered: tokio::sync::Notify,
        release: tokio::sync::Notify,
    }

    #[async_trait::async_trait]
    impl ExecutionGateway for UsdmWalletFixture {
        async fn submit_order(&self, order: &Order) -> apexes_oms::GatewayOutcome {
            self.gateway.submit_order(order).await
        }
        async fn cancel_order(&self, order: &Order) -> apexes_oms::GatewayOutcome {
            self.gateway.cancel_order(order).await
        }
        async fn query_order_status(&self, order: &Order) -> Result<Option<OrderStatus>, String> {
            self.gateway.query_order_status(order).await
        }
        async fn query_all_open_orders(
            &self,
            asset: AssetClass,
        ) -> Result<Vec<(OrderId, Option<String>, OrderStatus)>, String> {
            self.gateway.query_all_open_orders(asset).await
        }
        async fn query_fills_for_order(
            &self,
            order: &Order,
        ) -> Result<Vec<apexes_oms::ExchangeFill>, String> {
            self.gateway.query_fills_for_order(order).await
        }
        fn supports_usdm_position_risk(&self, instrument: &Instrument) -> bool {
            apexes_core::UsdmPositionRiskObservation::supports(instrument)
        }
        async fn usdm_position_risk(
            &self,
            instrument: &Instrument,
        ) -> Result<apexes_core::UsdmPositionRiskObservation, String> {
            let requested = Utc::now();
            self.entered.notify_one();
            self.release.notified().await;
            Ok(crate::live_usdm_position_risk::tests::fixture(
                instrument,
                requested,
                Utc::now(),
            ))
        }
        async fn usdm_wallet_snapshot(&self) -> Result<apexes_core::UsdmWalletSnapshot, String> {
            let requested = Utc::now();
            self.entered.notify_one();
            self.release.notified().await;
            apexes_core::UsdmWalletSnapshot::new(
                requested,
                Utc::now(),
                [(
                    "USDT".into(),
                    apexes_core::UsdmWalletBalance {
                        wallet: dec!(100),
                        cross_wallet: dec!(90),
                        cross_unrealized_pnl: dec!(-5),
                        available: dec!(75),
                        max_withdraw: dec!(60),
                        margin_available: true,
                        updated_at: None,
                    },
                )],
            )
            .ok_or_else(|| "fixture wallet invalid".into())
        }
    }

    #[tokio::test]
    async fn position_risk_batch_limits_concurrency_and_returns_every_owned_result() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let instrument = Instrument::new(
            "BTCUSDT",
            MarketType::Crypto,
            Venue::Binance,
            AssetClass::Perpetual,
            Some("BTC".into()),
            Some("USDT".into()),
            dec!(0.1),
            dec!(0.001),
            Decimal::ONE,
        )
        .unwrap();
        let started = Arc::new(AtomicUsize::new(0));
        let release = Arc::new(tokio::sync::Semaphore::new(0));
        let mut requests: Vec<apexes_oms::manager::UsdmPositionRiskRequest> = Vec::new();
        for _ in 0..MAX_CONCURRENT_READS + 1 {
            let started = started.clone();
            let release = release.clone();
            let instrument = instrument.clone();
            requests.push(Box::pin(async move {
                started.fetch_add(1, Ordering::SeqCst);
                let permit = release.acquire().await.unwrap();
                permit.forget();
                let now = Utc::now();
                Ok(crate::live_usdm_position_risk::tests::fixture(
                    &instrument,
                    now,
                    now,
                ))
            }));
        }
        let task = tokio::spawn(resolve_position_risk_batch(requests));
        tokio::time::timeout(Duration::from_secs(2), async {
            while started.load(Ordering::SeqCst) < MAX_CONCURRENT_READS {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert_eq!(started.load(Ordering::SeqCst), MAX_CONCURRENT_READS);
        release.add_permits(MAX_CONCURRENT_READS + 1);
        let observations = task.await.unwrap().unwrap();
        assert_eq!(observations.len(), MAX_CONCURRENT_READS + 1);
        assert_eq!(started.load(Ordering::SeqCst), MAX_CONCURRENT_READS + 1);
    }

    #[tokio::test]
    async fn position_risk_batch_failure_aborts_sibling_requests() {
        // Owned request futures contain a drop witness, so aborting a
        // pending sibling must release its future rather than detach it.
        let (dropped, witness) = tokio::sync::oneshot::channel::<()>();
        let (ready, entered) = tokio::sync::oneshot::channel::<()>();
        let requests: Vec<apexes_oms::manager::UsdmPositionRiskRequest> = vec![
            Box::pin(async move {
                let _witness = dropped;
                ready.send(()).unwrap();
                std::future::pending::<Result<apexes_core::UsdmPositionRiskObservation, String>>()
                    .await
            }),
            Box::pin(async move {
                entered.await.unwrap();
                Err("fixture read failure".into())
            }),
        ];
        assert!(resolve_position_risk_batch(requests).await.is_err());
        assert!(
            tokio::time::timeout(Duration::from_secs(2), witness)
                .await
                .unwrap()
                .is_err()
        );
    }

    #[tokio::test]
    #[ignore = "requires isolated PostgreSQL"]
    async fn managed_position_risk_refresh_releases_manager_lock_revokes_and_halts() {
        let gateway = Arc::new(UsdmWalletFixture {
            gateway: MockExecutionGateway::new(),
            entered: tokio::sync::Notify::new(),
            release: tokio::sync::Notify::new(),
        });
        let manager = if let Ok(url) = std::env::var("APEXES_USDM_WALLET_TEST_POSTGRES_URL") {
            let pool = sqlx::PgPool::connect(&url).await.unwrap();
            let private: bool = sqlx::query_scalar("SELECT pg_catalog.inet_server_addr() IS NULL AND pg_catalog.current_setting('listen_addresses') = '' AND current_user = 'qualification' AND pg_catalog.current_database() = 'postgres'")
                .fetch_one(&pool).await.unwrap();
            assert!(
                private,
                "requires private socket-only qualification cluster"
            );
            OrderManager::new(
                OrderStore::new(&url).await.unwrap(),
                &registry_with_gateway(gateway.clone()),
            )
            .await
            .unwrap()
        } else {
            fresh_order_manager(gateway.clone()).await
        };
        let gate = Arc::new(apexes_oms::KillSwitch::managed());
        let instrument = Instrument::new(
            "BTCUSDT",
            MarketType::Crypto,
            Venue::Binance,
            AssetClass::Perpetual,
            Some("BTC".into()),
            Some("USDT".into()),
            dec!(0.1),
            dec!(0.001),
            Decimal::ONE,
        )
        .unwrap();
        let shared = Arc::new(tokio::sync::Mutex::new(
            manager.with_kill_switch(gate.clone()),
        ));
        let executor =
            OrderManagerExecutor::with_submission_gate(shared.clone(), Some(gate.clone()))
                .with_usdm_position_risk_scope(std::slice::from_ref(&instrument));
        assert!(!executor.refresh_usdm_position_risk().await);
        gate.begin_reconciliation();
        gate.startup_ready();
        {
            let refresh = executor.refresh_usdm_position_risk();
            tokio::pin!(refresh);
            tokio::select! {
                _ = &mut refresh => panic!("fixture request completed before release"),
                _ = gateway.entered.notified() => {}
            }
            let locked = shared.try_lock().unwrap();
            assert!(
                executor
                    .usdm_position_risk_observation(&instrument, Utc::now())
                    .is_none()
            );
            gateway.release.notify_one();
            assert!(refresh.await);
            let view = executor
                .usdm_position_risk_observation(&instrument, Utc::now())
                .unwrap();
            assert_eq!(view.row().unwrap().signed_quantity, dec!(-2));
            drop(locked);
        }
        {
            let refresh = executor.refresh_usdm_position_risk();
            tokio::pin!(refresh);
            tokio::select! {
                _ = &mut refresh => panic!("fixture request completed before release"),
                _ = gateway.entered.notified() => {}
            }
            assert!(
                executor
                    .usdm_position_risk_observation(&instrument, Utc::now())
                    .is_none()
            );
        }
        assert!(
            executor
                .usdm_position_risk_observation(&instrument, Utc::now())
                .is_none()
        );
        {
            let refresh = executor.refresh_usdm_position_risk();
            tokio::pin!(refresh);
            tokio::select! {
                _ = &mut refresh => panic!("fixture request completed before release"),
                _ = gateway.entered.notified() => {}
            }
            gate.fault("fixture");
            gateway.release.notify_one();
            assert!(!refresh.await);
        }
        assert!(
            executor
                .usdm_position_risk_observation(&instrument, Utc::now())
                .is_none()
        );
        assert!(!executor.refresh_usdm_position_risk().await);
    }

    #[tokio::test]
    #[ignore = "requires isolated PostgreSQL"]
    async fn managed_usdm_wallet_refresh_releases_manager_lock_and_revokes_on_cancel() {
        let gateway = Arc::new(UsdmWalletFixture {
            gateway: MockExecutionGateway::new(),
            entered: tokio::sync::Notify::new(),
            release: tokio::sync::Notify::new(),
        });
        let manager = if let Ok(url) = std::env::var("APEXES_USDM_WALLET_TEST_POSTGRES_URL") {
            let pool = sqlx::PgPool::connect(&url).await.unwrap();
            let private: bool = sqlx::query_scalar("SELECT pg_catalog.inet_server_addr() IS NULL AND pg_catalog.current_setting('listen_addresses') = '' AND current_user = 'qualification' AND pg_catalog.current_database() = 'postgres'")
                .fetch_one(&pool).await.unwrap();
            assert!(
                private,
                "requires private socket-only qualification cluster"
            );
            let store = OrderStore::new(&url).await.unwrap();
            OrderManager::new(store, &registry_with_gateway(gateway.clone()))
                .await
                .unwrap()
        } else {
            fresh_order_manager(gateway.clone()).await
        };
        let gate = Arc::new(apexes_oms::KillSwitch::managed());
        let instrument = Instrument::new(
            "BTCUSDT",
            MarketType::Crypto,
            Venue::Binance,
            AssetClass::Perpetual,
            Some("BTC".into()),
            Some("USDT".into()),
            dec!(0.1),
            dec!(0.001),
            Decimal::ONE,
        )
        .unwrap();
        let scope = std::slice::from_ref(&instrument);
        assert!(manager.usdm_wallet_request(scope).is_none());
        let manager = manager.with_kill_switch(gate.clone());
        let shared = Arc::new(tokio::sync::Mutex::new(manager));
        let executor =
            OrderManagerExecutor::with_submission_gate(shared.clone(), Some(gate.clone()))
                .with_usdm_wallet_scope(scope);
        assert!(!executor.refresh_usdm_wallet().await);
        assert!(
            executor
                .usdm_wallet_observation(&instrument, Utc::now())
                .is_none()
        );
        gate.begin_reconciliation();
        gate.startup_ready();
        let mut spot = instrument.clone();
        spot.asset_class = AssetClass::Spot;
        assert!(shared.lock().await.usdm_wallet_request(&[spot]).is_none());
        {
            let refresh = executor.refresh_usdm_wallet();
            tokio::pin!(refresh);
            tokio::select! {
                _ = &mut refresh => panic!("fixture request completed before release"),
                _ = gateway.entered.notified() => {}
            }
            let locked = shared.try_lock().unwrap();
            assert!(
                executor
                    .usdm_wallet_observation(&instrument, Utc::now())
                    .is_none()
            );
            gateway.release.notify_one();
            assert!(refresh.await);
            let view = executor
                .usdm_wallet_observation(&instrument, Utc::now())
                .unwrap();
            assert_eq!(view.balance().available, dec!(75));
            drop(locked);
        }
        {
            let refresh = executor.refresh_usdm_wallet();
            tokio::pin!(refresh);
            tokio::select! {
                _ = &mut refresh => panic!("fixture request completed before release"),
                _ = gateway.entered.notified() => {}
            }
            assert!(!executor.refresh_usdm_wallet().await);
            assert!(
                executor
                    .usdm_wallet_observation(&instrument, Utc::now())
                    .is_none()
            );
        }
        assert!(
            executor
                .usdm_wallet_observation(&instrument, Utc::now())
                .is_none()
        );
        {
            let refresh = executor.refresh_usdm_wallet();
            tokio::pin!(refresh);
            tokio::select! {
                _ = &mut refresh => panic!("fixture request completed before release"),
                _ = gateway.entered.notified() => {}
            }
            gateway.release.notify_one();
            assert!(refresh.await);
        }
        gate.engage("fixture halt");
        assert!(
            executor
                .usdm_wallet_observation(&instrument, Utc::now())
                .is_none()
        );
        assert!(!executor.refresh_usdm_wallet().await);
    }

    #[tokio::test]
    #[ignore = "requires isolated PostgreSQL"]
    async fn health_observation_uses_actual_oms_gate_even_while_manager_locked() {
        use apexes_strategy::HealthPhase;
        let gate = Arc::new(apexes_oms::KillSwitch::managed());
        let manager = fresh_order_manager(Arc::new(MockExecutionGateway::new()))
            .await
            .with_kill_switch(gate.clone());
        let captured = manager.submission_gate();
        let shared = Arc::new(tokio::sync::Mutex::new(manager));
        let executor = OrderManagerExecutor::with_submission_gate(shared.clone(), captured);
        let locked = shared.lock().await;
        assert_eq!(
            executor.health_observation().unwrap().phase,
            Some(HealthPhase::Initializing)
        );
        gate.begin_reconciliation();
        gate.startup_ready();
        assert!(!executor.health_observation().unwrap().blocks_submissions);
        gate.fault("test fault");
        assert!(executor.health_observation().unwrap().blocks_submissions);
        gate.cancel_sweep_complete();
        assert_eq!(
            executor.health_observation().unwrap().phase,
            Some(HealthPhase::Halted)
        );
        drop(locked);
        assert!(
            executor
                .submit(
                    &sample_intent(),
                    &HashMap::new(),
                    &HashMap::new(),
                    Utc::now()
                )
                .await
                .is_err()
        );
    }

    // These read-only fee tests need no truncation when using a fresh,
    // private qualification database. Never migrate a shared live database.
    async fn fresh_fee_order_manager(gateway: Arc<dyn ExecutionGateway>) -> OrderManager {
        if let Ok(url) = std::env::var("APEXES_FEE_TEST_POSTGRES_URL") {
            let pool = sqlx::PgPool::connect(&url).await.unwrap();
            let private: bool = sqlx::query_scalar(
                "SELECT pg_catalog.inet_server_addr() IS NULL AND pg_catalog.current_setting('listen_addresses') = '' AND current_user = 'qualification' AND pg_catalog.current_database() = 'postgres'",
            )
            .fetch_one(&pool)
            .await
            .unwrap();
            assert!(
                private,
                "requires private socket-only qualification cluster"
            );
            let store = OrderStore::new(&url).await.unwrap();
            OrderManager::new(store, &registry_with_gateway(gateway))
                .await
                .unwrap()
        } else {
            fresh_order_manager(gateway).await
        }
    }

    #[tokio::test]
    async fn live_fee_context_refresh_uses_authenticated_gateway_schedule_only() {
        let gateway = Arc::new(MockExecutionGateway::new());
        let observed_at = Utc::now();
        gateway.set_spot_fee_schedule(SpotFeeSchedule {
            symbol: "BTCUSDT".into(),
            maker_rate: dec!(0.001),
            taker_rate: dec!(0.0012),
            discounted_maker_rate: dec!(0.00075),
            discounted_taker_rate: dec!(0.0009),
            observed_at,
            discount_asset: Some("BNB".into()),
        });
        let manager = fresh_fee_order_manager(gateway).await;
        let executor = OrderManagerExecutor::new(Arc::new(tokio::sync::Mutex::new(manager)));
        let instrument = Instrument::new(
            "BTCUSDT",
            MarketType::Crypto,
            Venue::Binance,
            AssetClass::Spot,
            Some("BTC".into()),
            Some("USDT".into()),
            dec!(0.01),
            dec!(0.001),
            Decimal::ONE,
        )
        .unwrap();
        assert_eq!(
            executor
                .refresh_live_cost_observations(std::slice::from_ref(&instrument))
                .await,
            1
        );
        let costs = executor
            .cost_observation(&instrument)
            .expect("observed live fee schedule");
        assert_eq!(
            costs.source(),
            apexes_strategy::CostSource::LiveBinanceAccountCommission
        );
        assert_eq!(costs.maker_fee_bps(), dec!(10));
        assert_eq!(costs.taker_fee_bps(), dec!(12));
        assert_eq!(costs.discount_asset(), Some("BNB"));
        assert!(costs.is_fresh_at(Utc::now()));

        let mut perpetual = instrument;
        perpetual.asset_class = AssetClass::Perpetual;
        assert!(executor.cost_observation(&perpetual).is_none());
    }

    #[tokio::test]
    async fn live_usdm_fee_context_refresh_does_not_mix_spot_and_perpetual_roles() {
        let gateway = Arc::new(MockExecutionGateway::new());
        gateway.set_futures_fee_schedule(apexes_core::FuturesFeeSchedule {
            symbol: "BTCUSDT".into(),
            maker_rate: dec!(0.0002),
            taker_rate: dec!(0.0004),
            observed_at: Utc::now(),
        });
        let manager = fresh_fee_order_manager(gateway).await;
        let executor = OrderManagerExecutor::new(Arc::new(tokio::sync::Mutex::new(manager)));
        let perpetual = Instrument::new(
            "BTCUSDT",
            MarketType::Crypto,
            Venue::Binance,
            AssetClass::Perpetual,
            Some("BTC".into()),
            Some("USDT".into()),
            dec!(0.01),
            dec!(0.001),
            Decimal::ONE,
        )
        .unwrap();
        let spot = Instrument {
            asset_class: AssetClass::Spot,
            ..perpetual.clone()
        };
        assert_eq!(
            executor
                .refresh_live_cost_observations(&[spot.clone(), perpetual.clone()])
                .await,
            0
        );
        assert!(executor.cost_observation(&perpetual).is_none());
        assert_eq!(
            executor
                .refresh_live_cost_observations(std::slice::from_ref(&perpetual))
                .await,
            1
        );
        let costs = executor.cost_observation(&perpetual).unwrap();
        assert_eq!(
            costs.source(),
            apexes_strategy::CostSource::LiveBinanceUsdmCommission
        );
        assert_eq!(costs.maker_fee_bps(), dec!(2));
        assert_eq!(costs.taker_fee_bps(), dec!(4));
        assert!(executor.cost_observation(&spot).is_none());
        assert_eq!(
            executor
                .refresh_live_cost_observations(&[spot.clone(), perpetual.clone()])
                .await,
            0
        );
        assert!(executor.cost_observation(&perpetual).is_none());
        assert!(
            executor
                .cost_observation(&Instrument {
                    multiplier: dec!(2),
                    ..perpetual
                })
                .is_none()
        );
    }

    #[tokio::test]
    async fn unavailable_live_fee_schedule_remains_unavailable_not_zero() {
        let gateway = Arc::new(MockExecutionGateway::new());
        let manager = fresh_fee_order_manager(gateway).await;
        let executor = OrderManagerExecutor::new(Arc::new(tokio::sync::Mutex::new(manager)));
        let instrument = Instrument::new(
            "BTCUSDT",
            MarketType::Crypto,
            Venue::Binance,
            AssetClass::Spot,
            Some("BTC".into()),
            Some("USDT".into()),
            dec!(0.01),
            dec!(0.001),
            Decimal::ONE,
        )
        .unwrap();
        assert_eq!(
            executor
                .refresh_live_cost_observations(std::slice::from_ref(&instrument))
                .await,
            0
        );
        assert!(executor.cost_observation(&instrument).is_none());
    }

    #[tokio::test]
    async fn order_manager_executor_submit_always_returns_empty_fills() {
        let gateway = Arc::new(MockExecutionGateway::new());
        let order_manager = fresh_order_manager(gateway).await;
        let executor = OrderManagerExecutor::new(Arc::new(tokio::sync::Mutex::new(order_manager)));

        let (order, fills) = executor
            .submit(
                &sample_intent(),
                &HashMap::new(),
                &HashMap::new(),
                Utc::now(),
            )
            .await
            .unwrap();

        assert!(
            fills.is_empty(),
            "live submission must never return synchronous fills"
        );
        assert_eq!(order.status, OrderStatus::New);
    }

    #[tokio::test]
    async fn order_manager_executor_open_orders_reflects_submitted_orders() {
        let gateway = Arc::new(MockExecutionGateway::new());
        let order_manager = fresh_order_manager(gateway).await;
        let executor = OrderManagerExecutor::new(Arc::new(tokio::sync::Mutex::new(order_manager)));

        let (order_one, _) = executor
            .submit(
                &sample_intent(),
                &HashMap::new(),
                &HashMap::new(),
                Utc::now(),
            )
            .await
            .unwrap();
        let (order_two, _) = executor
            .submit(
                &sample_intent(),
                &HashMap::new(),
                &HashMap::new(),
                Utc::now(),
            )
            .await
            .unwrap();

        let open_orders = executor.open_orders().await;
        assert!(open_orders.contains_key(&order_one.id));
        assert!(open_orders.contains_key(&order_two.id));
        assert_eq!(open_orders.len(), 2);
    }

    #[tokio::test]
    async fn order_manager_executor_exposes_only_fresh_synchronized_depth() {
        let gateway = Arc::new(MockExecutionGateway::new());
        // Allow this test alone to run against a disposable private cluster;
        // it submits no orders and does not need to truncate existing tables.
        let manager = if let Ok(url) = std::env::var("APEXES_DEPTH_TEST_POSTGRES_URL") {
            let store = OrderStore::new(&url).await.unwrap();
            OrderManager::new(store, &registry_with_gateway(gateway))
                .await
                .unwrap()
        } else {
            fresh_order_manager(gateway).await
        };
        let manager = Arc::new(tokio::sync::Mutex::new(manager));
        let executor = OrderManagerExecutor::new(manager.clone());
        let at = DateTime::from_timestamp(1_800_000_000, 0).unwrap();
        let snapshot = MarketEvent::Depth(apexes_core::DepthUpdate {
            source: None,
            asset_class: None,
            symbol: "BTCUSDT".into(),
            venue: Venue::Binance,
            bids: vec![
                apexes_core::PriceLevel {
                    price: dec!(100),
                    quantity: dec!(2),
                },
                apexes_core::PriceLevel {
                    price: dec!(99),
                    quantity: dec!(3),
                },
            ],
            asks: vec![
                apexes_core::PriceLevel {
                    price: dec!(101),
                    quantity: dec!(2),
                },
                apexes_core::PriceLevel {
                    price: dec!(102),
                    quantity: dec!(3),
                },
            ],
            sequence: Some(10),
            source_range: None,
            is_snapshot: true,
            timestamp: at,
        });
        let first = executor
            .depth_book_with_clock(&snapshot, at + chrono::TimeDelta::milliseconds(1), || {
                at + chrono::TimeDelta::milliseconds(2)
            })
            .expect("synchronized snapshot");
        assert_eq!(
            first.integrity,
            apexes_strategy::DepthBookIntegrity::SnapshotOnly
        );
        assert_eq!(
            first.source,
            apexes_strategy::DepthBookSource::BinanceBarterSynchronizedL2
        );

        // Barter sends a fully materialized current book, not raw deltas. The
        // adapter must replace both sides so the removed 100 bid disappears.
        let update = MarketEvent::Depth(apexes_core::DepthUpdate {
            source: None,
            asset_class: None,
            symbol: "BTCUSDT".into(),
            venue: Venue::Binance,
            bids: vec![apexes_core::PriceLevel {
                price: dec!(99),
                quantity: dec!(3),
            }],
            asks: vec![
                apexes_core::PriceLevel {
                    price: dec!(101),
                    quantity: dec!(2),
                },
                apexes_core::PriceLevel {
                    price: dec!(102),
                    quantity: dec!(3),
                },
            ],
            sequence: Some(12),
            source_range: None,
            is_snapshot: false,
            timestamp: at + chrono::TimeDelta::milliseconds(10),
        });
        let current = executor
            .depth_book_with_clock(&update, at + chrono::TimeDelta::milliseconds(11), || {
                at + chrono::TimeDelta::milliseconds(12)
            })
            .expect("contiguous Barter update");
        assert_eq!(
            current.integrity,
            apexes_strategy::DepthBookIntegrity::Contiguous
        );
        assert_eq!(current.bids.len(), 1);
        assert_eq!(current.bids[0].price, dec!(99));
        assert_eq!(
            current.estimate_walk_quote_notional(Side::Buy, dec!(3)),
            Some(dec!(304))
        );

        let invalidation = MarketEvent::Depth(apexes_core::DepthUpdate {
            source: None,
            asset_class: None,
            symbol: "BTCUSDT".into(),
            venue: Venue::Binance,
            bids: vec![],
            asks: vec![],
            sequence: None,
            source_range: None,
            is_snapshot: true,
            timestamp: at + chrono::TimeDelta::milliseconds(12),
        });
        assert!(
            executor
                .depth_book_with_clock(
                    &invalidation,
                    at + chrono::TimeDelta::milliseconds(13),
                    || at + chrono::TimeDelta::milliseconds(14)
                )
                .is_none()
        );
        // Exercise the same nonblocking dual-clock entry point used by the
        // production trait, with an isolated executor and synthetic clocks.
        let elapsed = OrderManagerExecutor::new(manager.clone());
        let mono = std::time::Instant::now();
        let delayed_decision = at + chrono::TimeDelta::milliseconds(100);
        assert!(
            elapsed
                .depth_book_with_clocks(&snapshot, delayed_decision, || (delayed_decision, mono))
                .is_some()
        );
        {
            let _locked = elapsed.live_depth_books.lock().unwrap();
            assert!(
                elapsed
                    .depth_book_with_clocks(&snapshot, delayed_decision, || {
                        panic!("must not sample clock with contended cache")
                    })
                    .is_none()
            );
        }
        let event = live_tick(delayed_decision);
        let bound = mono + Duration::from_millis(900);
        let book = elapsed
            .depth_book_with_clocks(&event, delayed_decision, || (delayed_decision, bound))
            .expect("inclusive age boundary");
        assert_eq!(book.observed_at, at);
        assert!(
            elapsed
                .depth_book_with_clocks(&event, delayed_decision, || {
                    (delayed_decision, bound + Duration::from_nanos(1))
                })
                .is_none()
        );
        assert!(
            elapsed
                .depth_book_with_clocks(&snapshot, delayed_decision, || {
                    (delayed_decision, bound + Duration::from_nanos(2))
                })
                .is_none()
        );
        let recovery = at + chrono::TimeDelta::milliseconds(1001);
        let MarketEvent::Depth(mut fresh) = snapshot.clone() else {
            unreachable!()
        };
        fresh.timestamp = recovery;
        fresh.sequence = Some(20);
        let fresh = MarketEvent::Depth(fresh);
        assert!(
            elapsed
                .depth_book_with_clocks(&fresh, recovery, || {
                    (recovery, bound + Duration::from_millis(1))
                })
                .is_some()
        );
        assert!(
            elapsed
                .depth_book_with_clocks(&live_tick(at), at, || {
                    (at, bound + Duration::from_millis(2))
                })
                .is_none()
        );
        assert!(
            elapsed
                .depth_book_with_clocks(&fresh, recovery, || {
                    (recovery, bound + Duration::from_millis(3))
                })
                .is_none()
        );
        let recovered_at = recovery + chrono::TimeDelta::milliseconds(1);
        let MarketEvent::Depth(mut recovered) = fresh else {
            unreachable!()
        };
        recovered.timestamp = recovered_at;
        recovered.sequence = Some(21);
        assert!(
            elapsed
                .depth_book_with_clocks(&MarketEvent::Depth(recovered), recovered_at, || {
                    (recovered_at, bound + Duration::from_millis(4))
                })
                .is_some()
        );

        // The ticker fence is exercised through the actual adapter, while
        // its independent depth state remains available to depth callbacks.
        let mono = std::time::Instant::now();
        let tick = live_tick(at);
        assert!(executor.book_with_clock(&tick, at, || (at, mono)).is_some());
        {
            let _busy = executor.live_ticker_fence.lock().unwrap();
            assert!(
                executor
                    .book_with_clock(&tick, at, || panic!("must not sample a locked cache"))
                    .is_none()
            );
        }
        let later = at + chrono::TimeDelta::milliseconds(500);
        assert!(
            executor
                .book_with_clock(&tick, later, || (later, mono + Duration::from_millis(500)))
                .is_some()
        );
        assert!(
            executor
                .book_with_clock(&tick, at, || (at, mono + Duration::from_millis(501)))
                .is_none()
        );
        assert!(
            executor
                .book_with_clock(&tick, later, || (later, mono + Duration::from_millis(502)))
                .is_none()
        );
        let recovered = later + chrono::TimeDelta::milliseconds(1);
        assert!(
            executor
                .book_with_clock(&live_tick(recovered), recovered, || (
                    recovered,
                    mono + Duration::from_millis(503)
                ))
                .is_some()
        );

        // Production trait dispatch must sample actual wall time rather than
        // reuse the callback's deliberately delayed decision clock.
        let live = OrderManagerExecutor::new(manager);
        let stale_at = Utc::now() - chrono::TimeDelta::seconds(3);
        let MarketEvent::Depth(mut delayed) = snapshot else {
            unreachable!()
        };
        delayed.timestamp = stale_at;
        assert!(
            live.depth_book_observation(&MarketEvent::Depth(delayed), stale_at)
                .is_none()
        );
        assert!(
            live.book_observation(&live_tick(stale_at), stale_at)
                .is_none()
        );
    }

    #[tokio::test]
    async fn order_manager_executor_on_market_event_always_returns_empty() {
        let gateway = Arc::new(MockExecutionGateway::new());
        let order_manager = fresh_order_manager(gateway).await;
        let executor = OrderManagerExecutor::new(Arc::new(tokio::sync::Mutex::new(order_manager)));

        let event = MarketEvent::Trade(TradeEvent {
            symbol: "BTCUSDT".to_string(),
            venue: Venue::Binance,
            price: dec!(100),
            quantity: dec!(1),
            side: None,
            trade_id: None,
            timestamp: Utc::now(),
        });

        assert!(executor.on_market_event(&event).is_empty());
    }

    #[test]
    fn live_liquidation_policy_margin_breach_always_false_regardless_of_auto_derisk_live() {
        let policy_auto_derisk_true = LiveLiquidationPolicy::new(true);
        let policy_auto_derisk_false = LiveLiquidationPolicy::new(false);

        assert!(
            !policy_auto_derisk_true.should_auto_execute(LiquidationReason::MarginBreach),
            "MarginBreach must never auto-execute, even with auto_derisk_live=true"
        );
        assert!(
            !policy_auto_derisk_false.should_auto_execute(LiquidationReason::MarginBreach),
            "MarginBreach must never auto-execute, even with auto_derisk_live=false"
        );
    }

    #[test]
    fn live_liquidation_policy_extreme_market_condition_follows_auto_derisk_live() {
        let policy_auto_derisk_true = LiveLiquidationPolicy::new(true);
        let policy_auto_derisk_false = LiveLiquidationPolicy::new(false);

        assert!(
            policy_auto_derisk_true.should_auto_execute(LiquidationReason::ExtremeMarketCondition)
        );
        assert!(
            !policy_auto_derisk_false
                .should_auto_execute(LiquidationReason::ExtremeMarketCondition)
        );
    }

    #[tokio::test]
    async fn live_supplemental_fill_source_merges_exchange_updates_and_reconcile() {
        let gateway = Arc::new(MockExecutionGateway::new());
        let mut order_manager =
            fresh_order_manager(Arc::clone(&gateway) as Arc<dyn ExecutionGateway>).await;

        // Submit one order directly (bypassing the executor) so we have
        // a known `OrderId` to push an `ExchangeUpdate` for.
        let order_id = order_manager
            .submit_order(sample_intent(), &HashMap::new(), &HashMap::new())
            .await
            .unwrap();

        gateway.set_fills_for_order(
            order_id,
            vec![ExchangeFill {
                exchange_trade_id: "T1".to_string(),
                price: dec!(100),
                quantity: dec!(1),
                fee: dec!(0),
                fee_currency: None,
                filled_at: Utc::now(),
            }],
        );

        let exchange_order_id = order_manager
            .open_orders()
            .get(&order_id)
            .unwrap()
            .exchange_order_id
            .clone();

        let order_manager = Arc::new(tokio::sync::Mutex::new(order_manager));

        let update = ExchangeUpdate {
            client_order_id: order_id,
            exchange_order_id,
            status: OrderStatus::Filled,
        };
        // A long reconcile interval so this test's assertion is about
        // the push-update path; the merge loop's empty-yield filtering
        // (see `stream`'s doc comment) means the immediate first
        // `reconcile_interval.tick()` -- `tokio::time::interval`'s first
        // tick always resolves right away -- cannot smuggle a spurious
        // empty result into this test's single awaited item, since
        // empty results are skipped internally rather than yielded.
        let exchange_updates =
            futures::stream::iter(vec![update]).chain(futures::stream::pending());

        let mut source = LiveSupplementalFillSource::new(
            Arc::clone(&order_manager),
            exchange_updates,
            Duration::from_secs(3600),
        );

        let fills = tokio::time::timeout(Duration::from_millis(2000), source.stream().next())
            .await
            .expect("merged stream must yield within the timeout")
            .expect("merged stream must not end");

        assert_eq!(
            fills.len(),
            1,
            "OrderId-preservation requires exactly one fill"
        );
        assert_eq!(
            fills[0].order_id, order_id,
            "OrderId must be preserved through the reconcile/exchange-update flattening"
        );
    }

    #[tokio::test]
    async fn resync_notification_triggers_an_immediate_reconcile() {
        let gateway = Arc::new(MockExecutionGateway::new());
        let mut order_manager =
            fresh_order_manager(Arc::clone(&gateway) as Arc<dyn ExecutionGateway>).await;
        let order_id = order_manager
            .submit_order(sample_intent(), &HashMap::new(), &HashMap::new())
            .await
            .unwrap();
        let order_manager = Arc::new(tokio::sync::Mutex::new(order_manager));

        let resync = Arc::new(tokio::sync::Notify::new());
        // No push updates and a one-hour reconcile interval: only the
        // resync signal can cause a reconcile after the first tick.
        let mut source = LiveSupplementalFillSource::new(
            Arc::clone(&order_manager),
            futures::stream::pending::<ExchangeUpdate>(),
            Duration::from_secs(3600),
        )
        .with_resync(Arc::clone(&resync));

        // Consume interval's immediate first tick (reconciles nothing).
        assert!(
            tokio::time::timeout(Duration::from_millis(200), source.stream().next())
                .await
                .is_err()
        );

        // While "disconnected" the order fills on the exchange.
        gateway.set_exchange_state(order_id, OrderStatus::Filled);
        gateway.set_fills_for_order(
            order_id,
            vec![ExchangeFill {
                exchange_trade_id: "T-resync".to_string(),
                price: dec!(100),
                quantity: dec!(1),
                fee: dec!(0),
                fee_currency: None,
                filled_at: Utc::now(),
            }],
        );
        resync.notify_one();

        let fills = tokio::time::timeout(Duration::from_millis(2000), source.stream().next())
            .await
            .expect("resync must trigger a reconcile promptly")
            .expect("stream must not end");
        assert_eq!(fills.len(), 1);
        assert_eq!(fills[0].order_id, order_id);
    }
}
