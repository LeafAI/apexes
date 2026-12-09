// crates/apexes-strategy/src/order_executor.rs (new file)
//! Three pluggable traits letting a single unified event-loop core
//! (see `apexes-backtest`'s unified loop, added by a later plan task)
//! drive either simulated (backtest/paper) or real (live-trading)
//! order execution without knowing which. See design spec
//! `docs/superpowers/specs/2026-08-06-apexes-trading-loop-unification-design.md`
//! §二 for full rationale.

use std::collections::HashMap;

use apexes_core::{ApexesError, Fill, MarketEvent, Order, OrderId};
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use futures::Stream;
use rust_decimal::Decimal;

use crate::{OrderIntent, ParentOrderId, ParentPhase, Position};

/// Owned order/capital observation from one executor access. A stale
/// order-cache fallback can never carry local reservation evidence.
#[derive(Debug, Default)]
pub struct CallbackOrderState {
    pub open_orders: HashMap<OrderId, Order>,
    pub local_capital: Option<HashMap<String, crate::CapitalObservation>>,
}

/// Parent lifecycle state captured only after its synchronous strategy
/// callback has returned at the completed live stop boundary.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ParentCallbackCheckpoint {
    pub parent_id: ParentOrderId,
    pub intent_id: crate::IntentId,
    pub phase: ParentPhase,
}

/// Exact EMS lifecycle prefix observed alongside a detached periodic OMS
/// candidate. The database witness authenticates these counts, journal digest
/// and terminal callback records under the same transaction as OMS rows.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PeriodicEmsParentCallback {
    pub parent_id: uuid::Uuid,
    pub intent_ordinal: u64,
    pub phase: String,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PeriodicEmsPrefix {
    pub parent_count: i64,
    pub child_count: i64,
    pub allocation_count: i64,
    pub journal_sha256: String,
    pub parent_callbacks: Vec<PeriodicEmsParentCallback>,
}

/// Submits non-algo-routed `OrderIntent`s (Market/Limit/Stop/StopLimit)
/// and answers "what's currently open" — the execution backend a
/// unified event loop drives, abstracting over
/// `apexes-backtest::MatchingEngine` (synchronous simulated fills) and
/// `apexes-oms::OrderManager` (asynchronous, fills-arrive-later real
/// submission).
/// Pre-commit guard for simulated resting fills. The last flag indicates
/// terminal execution (including a triggered market stop's IOC remainder).
pub type SimulatedRestingCheck<'a> =
    dyn FnMut(OrderId, &[Fill], bool) -> Result<(), String> + Send + 'a;

/// Simulation-only direct execution guard; quantity is the working remainder.
pub type SimulatedDirectCheck<'a> = dyn FnMut(&[Fill], Decimal) -> Result<(), String> + Send + 'a;

#[async_trait]
pub trait OrderExecutor: Send + Sync {
    /// Whether this executor represents a live OMS with an authenticated
    /// operator-control surface. Simulated executors remain read-only.
    fn supports_operator_controls(&self) -> bool {
        false
    }

    /// Submits `intent`, returning the accepted `Order` plus any fills
    /// that happened immediately as a direct result of this call.
    /// `Vec::new()` is a completely normal, expected return (a resting
    /// Limit/Stop order in backtest that didn't cross the book yet;
    /// EVERY live-trading submission, since real fills always arrive
    /// later via `SupplementalFillSource` or `on_market_event`).
    ///
    /// `positions`/`balances`: required by `OrderManager::submit_order`
    /// (live trading) for its own `risk_checker` pre-trade check — a
    /// SECOND, independent check from the one the unified loop already
    /// performs directly, matching today's exact behavior (not new).
    /// `MatchingEngineOrderExecutor` (backtest) ignores both parameters
    /// entirely — `MatchingEngine` performs no risk checking of its
    /// own.
    async fn submit(
        &self,
        intent: &OrderIntent,
        positions: &HashMap<String, Position>,
        balances: &HashMap<String, Decimal>,
        now: DateTime<Utc>,
    ) -> Result<(Order, Vec<Fill>), ApexesError>;

    /// Operator-authored order entry. Simulated executors refuse by default;
    /// only the live OMS adapter opts in, so a client cannot turn a paper or
    /// backtest session into an unintended manual execution surface.
    async fn submit_manual(
        &self,
        _intent: &OrderIntent,
        _positions: &HashMap<String, Position>,
        _balances: &HashMap<String, Decimal>,
        _now: DateTime<Utc>,
    ) -> Result<(Order, Vec<Fill>), ApexesError> {
        Err(ApexesError::OrderRejected {
            reason: "manual order entry is only available for live OMS sessions".into(),
        })
    }

    /// Cancel one working order from the live OMS. Simulated executors refuse
    /// by default rather than pretending a cancel reached an exchange.
    async fn cancel_manual(&self, _order_id: OrderId) -> Result<(), ApexesError> {
        Err(ApexesError::OrderRejected {
            reason: "operator order cancellation is only available for live OMS sessions".into(),
        })
    }

    /// Optional strategy correlation at the actual submission boundary.
    /// Legacy/simulated executors retain the original submission path.
    fn intent_run_scope(&self) -> Option<uuid::Uuid> {
        None
    }

    /// Callback receipts already incorporated into a coherently restored
    /// strategy checkpoint. They seed lifecycle correlation and must not be
    /// delivered to the strategy again.
    fn recovered_parent_callbacks(&self) -> Vec<ParentCallbackCheckpoint> {
        Vec::new()
    }

    /// Highest strategy intent ordinal represented by the restored checkpoint.
    /// New intents continue after this value rather than reusing old IDs.
    fn recovered_last_intent(&self) -> u64 {
        0
    }

    /// Optional pre-event handoff of canonical opening risk evidence.
    /// Executors without an explicit handoff retain their existing behavior.
    fn retain_opening_risk_snapshot(&self, _snapshot: &[u8]) -> Result<(), ApexesError> {
        Ok(())
    }

    async fn submit_correlated(
        &self,
        intent: &OrderIntent,
        positions: &HashMap<String, Position>,
        balances: &HashMap<String, Decimal>,
        now: DateTime<Utc>,
        _intent_id: Option<crate::IntentId>,
    ) -> Result<(Order, Vec<Fill>), ApexesError> {
        self.submit(intent, positions, balances, now).await
    }

    async fn submit_simulated_checked(
        &self,
        intent: &OrderIntent,
        positions: &HashMap<String, Position>,
        balances: &HashMap<String, Decimal>,
        now: DateTime<Utc>,
        _check: &mut SimulatedDirectCheck<'_>,
    ) -> Result<(Order, Vec<Fill>), ApexesError> {
        self.submit(intent, positions, balances, now).await
    }

    fn simulated_margin_rates(
        &self,
        _intent: &OrderIntent,
        _now: DateTime<Utc>,
    ) -> Result<(Decimal, Decimal), ApexesError> {
        Err(ApexesError::OrderRejected {
            reason: "simulated margin budget unavailable".into(),
        })
    }

    /// Read-only simulated Spot buy budget, including modeled execution fees.
    /// Live executors do not participate in event-time capital reservation.
    fn simulated_buy_budget(
        &self,
        _intent: &OrderIntent,
        _now: DateTime<Utc>,
    ) -> Result<Decimal, ApexesError> {
        Err(ApexesError::OrderRejected {
            reason: "simulated buy budget unavailable".into(),
        })
    }

    /// Read-only validated book observation. No assumption of live
    /// exchange depth or of integrity in legacy simulation.
    fn book_observation(
        &self,
        _event: &MarketEvent,
        _now: DateTime<Utc>,
    ) -> Option<crate::BookObservation> {
        None
    }

    /// Strict simulator-only multi-level remaining depth plus frozen fees.
    fn modeled_depth_cost_observation(
        &self,
        _event: &MarketEvent,
        _instrument: &apexes_core::Instrument,
        _now: DateTime<Utc>,
    ) -> Option<crate::ModeledDepthCostContext> {
        None
    }

    /// Read-only synchronized live L2 depth. Simulated executors and live
    /// sources without validated depth continuity return unavailable.
    fn depth_book_observation(
        &self,
        _event: &MarketEvent,
        _now: DateTime<Utc>,
    ) -> Option<crate::DepthBookObservation> {
        None
    }

    /// None means not a live funding provider. Some(None) is an explicit
    /// unavailable observation, including invalidated or stale evidence.
    fn live_next_funding_observation(
        &self,
        _event: &MarketEvent,
        _instrument: &apexes_core::Instrument,
        _now: DateTime<Utc>,
    ) -> Option<Option<crate::NextFundingContext>> {
        None
    }

    /// Authenticated account-level Spot wallet observation, not strategy
    /// allocation or permission to trade. Unsupported sources are unavailable.
    fn spot_wallet_observation(
        &self,
        _instrument: &apexes_core::Instrument,
        _now: DateTime<Utc>,
    ) -> Option<apexes_core::SpotWalletObservation> {
        None
    }

    /// Separate authenticated USD-M wallet, not strategy allocation.
    fn usdm_wallet_observation(
        &self,
        _instrument: &apexes_core::Instrument,
        _now: DateTime<Utc>,
    ) -> Option<apexes_core::UsdmWalletObservation> {
        None
    }

    /// Separate scoped venue position-risk evidence, never inferred from
    /// local positions, paper/backtest simulation, or wallet balances.
    fn usdm_position_risk_observation(
        &self,
        _instrument: &apexes_core::Instrument,
        _now: DateTime<Utc>,
    ) -> Option<apexes_core::UsdmPositionRiskObservation> {
        None
    }

    /// Read-only simulated or authenticated live fee observations. Unknown
    /// routes and unavailable live fee sources do not imply a zero rate.
    fn cost_observation(
        &self,
        _instrument: &apexes_core::Instrument,
    ) -> Option<crate::CostObservation> {
        None
    }

    /// Read-only configured simulated IOC rules, not live exchange rules.
    fn simulated_ioc_rules(
        &self,
        _instrument: &apexes_core::Instrument,
    ) -> Option<apexes_core::SymbolRules> {
        None
    }

    /// Optional independently selected, verified historical simulated rules.
    /// Ordinary simulation and live executors expose no such evidence.
    fn historical_ioc_rule_context(&self) -> Option<&crate::HistoricalRuleContext> {
        None
    }

    /// Optional snapshot of a real OMS submission gate. Simulation and
    /// unsupported executors do not imply a healthy live session.
    fn health_observation(&self) -> Option<crate::HealthObservation> {
        None
    }

    /// Cancel all local simulated working orders before emergency execution.
    /// Never dispatches a live cancellation by default.
    fn cancel_simulated_working(&self) -> Result<Vec<OrderId>, ApexesError> {
        Err(ApexesError::OrderRejected {
            reason: "simulated cancellation unavailable".into(),
        })
    }

    fn on_market_event_checked(
        &self,
        event: &MarketEvent,
        _check: &mut SimulatedRestingCheck<'_>,
    ) -> Vec<(OrderId, Vec<Fill>)> {
        self.on_market_event(event)
    }

    /// Gives this executor's local resting-order book a chance to react
    /// to a new `MarketEvent` on the SAME primary market-data stream the
    /// unified loop is already iterating (not an independent stream —
    /// see `SupplementalFillSource` for that). Returns any fills this
    /// produced, grouped by the original `OrderId`.
    ///
    /// Backtest: forwards to `MatchingEngine::on_trade_event`/
    /// `on_depth_update` depending on `event`'s variant.
    /// Live trading: always returns `Vec::new()` — live trading holds
    /// no local resting-order simulation to react to market data with.
    fn on_market_event(&self, event: &MarketEvent) -> Vec<(OrderId, Vec<Fill>)>;

    /// Consume explicit completion evidence from the last market-event
    /// processing pass, after its fills have been applied. Unsupported
    /// backends never infer completion from open-order disappearance.
    fn take_simulated_completions(&self) -> Vec<Order> {
        Vec::new()
    }

    /// Consume explicit failed-conversion/IOC-remainder evidence from the
    /// last simulated event. No evidence is inferred from absent orders.
    fn take_simulated_trigger_terminals(&self) -> Vec<crate::SimulatedTriggerTerminal> {
        Vec::new()
    }

    /// Every currently open (unfilled or partially-filled) order,
    /// keyed by `OrderId` — feeds `StrategyContext::open_orders`.
    /// Returns an owned `HashMap` (a clone each call); see this
    /// plan's Global Constraints for why that's a deliberate tradeoff,
    /// not a gap. `async fn` (not synchronous): `OrderManager::open_orders()`
    /// requires `.await`ing a `tokio::sync::Mutex` guard; the backtest
    /// implementation (a `std::sync::Mutex`) simply locks/clones/returns
    /// synchronously inside the `async fn` body without ever actually
    /// crossing an `.await` point.
    async fn open_orders(&self) -> HashMap<OrderId, Order>;

    /// Read callback orders and, when supported, an exact local reservation
    /// projection against the same callback ledger. Legacy/simulated
    /// executors keep their existing order snapshot and no live projection.
    async fn callback_order_state(
        &self,
        _instruments: &[apexes_core::Instrument],
        _balances: &HashMap<String, Decimal>,
        _parents: &HashMap<ParentOrderId, crate::ParentOrderStatus>,
    ) -> CallbackOrderState {
        CallbackOrderState {
            open_orders: self.open_orders().await,
            local_capital: None,
        }
    }

    /// Acknowledge a supplemental batch only after the ledger processed it.
    /// Simulated executors need no acknowledgement.
    async fn acknowledge_supplemental_fills(&self, _fills: &[Fill], _applied: bool) {}

    /// Managed live executors return durable OMS linkage aligned to the
    /// actual applied fill batch. None preserves the legacy/simulated path.
    async fn persisted_supplemental_fill_links(
        &self,
        _fills: &[Fill],
    ) -> Option<Vec<crate::PersistedFillLink>> {
        None
    }

    /// A contradictory or unavailable managed attribution is not evidence
    /// of non-execution. The ledger still receives the authoritative fill.
    fn report_live_fill_attribution_fault(&self) {}

    /// Only managed live executors supply positively reconciled terminal
    /// snapshots. Empty means no evidence ready, not a terminal inference.
    async fn ready_live_terminals(&self) -> Vec<crate::LiveTerminalEvidence> {
        Vec::new()
    }

    /// Advance the current-process receipt only after callbacks return.
    async fn acknowledge_live_terminals(&self, _ids: &[OrderId]) {}

    /// Explicit, opt-in publication at the completed unified-loop stop
    /// boundary. Legacy/simulated backends never request a checkpoint.
    fn checkpoint_predecessor(&self) -> Option<crate::checkpoint::CheckpointReceipt> {
        None
    }

    /// Detached inspection only; never publishes or consumes a claim.
    /// Unsupported backends refuse rather than infer callback completion.
    async fn inspect_periodic_candidate_prefix(
        &self,
        _previous: &crate::checkpoint::CheckpointReceipt,
        _cursor: crate::checkpoint::StateCursor,
        _last_intent: u64,
        _envelope: &[u8],
    ) -> Option<PeriodicExecutionPrefix> {
        None
    }

    /// Callback-aware periodic inspection. Backends that cannot authenticate
    /// EMS callback state must refuse non-empty callback prefixes rather than
    /// silently downgrade them to a direct-only candidate.
    async fn inspect_periodic_candidate_prefix_with_parent_callbacks(
        &self,
        previous: &crate::checkpoint::CheckpointReceipt,
        cursor: crate::checkpoint::StateCursor,
        last_intent: u64,
        envelope: &[u8],
        parents: &[ParentCallbackCheckpoint],
    ) -> Option<PeriodicExecutionPrefix> {
        if parents.is_empty() {
            self.inspect_periodic_candidate_prefix(previous, cursor, last_intent, envelope)
                .await
        } else {
            None
        }
    }

    /// The loop calls this only after all synchronous callbacks for its
    /// completed observations and supplemental batches returned. The
    /// backend must independently verify the durable execution prefix.
    async fn publish_completed_checkpoint(
        &self,
        _previous: &crate::checkpoint::CheckpointReceipt,
        _cursor: crate::checkpoint::StateCursor,
        _last_intent: u64,
        _envelope: &[u8],
    ) -> Result<(), ApexesError> {
        Err(ApexesError::InvalidBacktestConfig {
            reason: "checkpoint publication backend is unsupported".into(),
        })
    }

    /// Optional durable inspection attachment. Backends must explicitly
    /// support this, rather than silently dropping requested evidence.
    async fn publish_completed_checkpoint_with_capture(
        &self,
        _previous: &crate::checkpoint::CheckpointReceipt,
        _cursor: crate::checkpoint::StateCursor,
        _last_intent: u64,
        _envelope: &[u8],
        _capture: &[u8],
    ) -> Result<(), ApexesError> {
        Err(ApexesError::InvalidBacktestConfig {
            reason: "durable checkpoint capture backend is unsupported".into(),
        })
    }

    /// Stop publication with the complete current-run EMS parent callback
    /// prefix. Legacy/simulated executors keep their existing behavior; the
    /// managed live executor verifies these callbacks against locked EMS rows.
    async fn publish_completed_checkpoint_with_parent_callbacks(
        &self,
        previous: &crate::checkpoint::CheckpointReceipt,
        cursor: crate::checkpoint::StateCursor,
        last_intent: u64,
        envelope: &[u8],
        _parents: &[ParentCallbackCheckpoint],
    ) -> Result<(), ApexesError> {
        self.publish_completed_checkpoint(previous, cursor, last_intent, envelope)
            .await
    }

    /// Capture variant of the parent-aware stop boundary.
    async fn publish_completed_checkpoint_with_capture_and_parent_callbacks(
        &self,
        previous: &crate::checkpoint::CheckpointReceipt,
        cursor: crate::checkpoint::StateCursor,
        last_intent: u64,
        envelope: &[u8],
        capture: &[u8],
        _parents: &[ParentCallbackCheckpoint],
    ) -> Result<(), ApexesError> {
        self.publish_completed_checkpoint_with_capture(
            previous,
            cursor,
            last_intent,
            envelope,
            capture,
        )
        .await
    }

    /// Observe returns from the callbacks for a fully applied supplemental batch.
    /// This does not persist strategy state or replay callbacks after restart.
    async fn acknowledge_supplemental_notifications(&self, _fills: &[Fill], _returned: bool) {}
}

/// Current-process durable execution-prefix inspection, not a committed
/// checkpoint receipt or startup authority.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PeriodicExecutionPrefix {
    pub owner_sha256: String,
    pub rows: crate::periodic_journal::PeriodicJournalRows,
    pub run_scope: uuid::Uuid,
    pub last_intent: u64,
    pub fill_sequence: i64,
    pub terminal_sequence: i64,
    pub order_count: i64,
    pub fill_count: i64,
    pub journal_sha256: String,
    /// Omitted for legacy direct-only candidates, preserving their bytes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ems: Option<PeriodicEmsPrefix>,
}

/// Distinguishes why a position is being force/partially-closed, since
/// live trading's auto-execution policy differs by reason (see
/// `LiquidationPolicy::should_auto_execute`'s doc comment).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LiquidationReason {
    /// A single leveraged position's margin ratio breached its
    /// maintenance-margin threshold (`docs/FEATURES.md` row `6.4`).
    MarginBreach,
    /// Extreme market conditions triggered a proportional de-risking
    /// partial close (`docs/FEATURES.md` row `6.5`).
    ExtremeMarketCondition,
}

/// Decides whether a computed liquidation/de-risking order should
/// actually be submitted automatically, or merely logged
/// (monitor-only) for an operator to act on.
pub trait LiquidationPolicy: Send + Sync {
    fn should_auto_execute(&self, reason: LiquidationReason) -> bool;
}

/// A source of fills that is genuinely independent of the primary
/// market-event stream the unified loop iterates — e.g. live trading's
/// exchange push-update channel plus its periodic `reconcile()` poll,
/// merged into one stream. Backtest/paper have no such independent
/// source (all their fills come from `OrderExecutor::submit`'s return
/// value or `OrderExecutor::on_market_event`), so their implementation
/// is a stream that never yields.
pub trait SupplementalFillSource: Send {
    fn stream(&mut self) -> impl Stream<Item = Vec<Fill>> + Unpin + '_;

    /// After dropping the stream, await any work detached from its polling
    /// before the opt-in stop checkpoint. Ordinary sources have no such work.
    fn quiesce_for_checkpoint(
        &mut self,
    ) -> impl std::future::Future<Output = Result<(), ApexesError>> + Send {
        async { Ok(()) }
    }
}
