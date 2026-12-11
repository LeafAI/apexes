//! Apexes strategy SDK: the shared `Strategy` trait interface (implemented
//! identically by the backtest engine and all future live-trading
//! sub-projects, per the project's non-negotiable backtest/live logic-parity
//! requirement), plus `DriftScriptStrategy`, a `Strategy` implementation
//! that runs a user-authored Drift Script (`.drift`) file as the strategy's
//! decision logic.

pub mod drift_dsl;
pub mod error;
pub mod margin_context;
pub mod margin_tier;
pub use margin_context::{
    LocalMarginAllocation, MarginCapitalObservation, MarginInputCoverage, MarginLedgerSource,
    MarginObservation,
};
pub mod mark_price_provider;
pub mod order_executor;
pub mod periodic_journal;
pub mod strategy;
pub mod venue_scorer;

pub use apexes_core::MarginMode;
pub use error::StrategyError;
pub use margin_tier::{MarginTier, MarginTierTable, PositionMarginStatus};
pub use mark_price_provider::MarkPriceProvider;
pub use order_executor::{
    CallbackOrderState, LiquidationPolicy, LiquidationReason, OrderExecutor,
    ParentCallbackCheckpoint, PeriodicEmsParentCallback, PeriodicEmsPrefix,
    PeriodicExecutionPrefix, SupplementalFillSource,
};
pub use strategy::{
    ExecutionAlgoSpec, OrderIntent, OrderRouting, ParentOrderId, ParentOrderStatus, Position,
    Strategy, StrategyContext,
};
pub use venue_scorer::{PriceAndFeeScorer, VenueMarketState, VenueScorer};

pub mod symbol_state;

pub mod event_time;

pub mod context_market;
pub use context_market::{
    HistoricalRuleArchiveContext, HistoricalRuleContext, InstrumentContext, RuleContextSource,
};

pub mod book_context;
pub mod live_ticker_fence;
pub use book_context::{BookIntegrity, BookObservation, BookSource};
pub use live_ticker_fence::LiveTickerFence;
mod depth_arithmetic;
pub mod depth_book_context;
mod depth_walk;
pub mod live_depth_cache;
pub use depth_book_context::{
    DepthBookIntegrity, DepthBookObservation, DepthBookSource, LiveDepthBook,
};
pub use live_depth_cache::LiveDepthCache;

mod funding_arithmetic;
pub mod funding_context;
pub use funding_context::ObservedFundingContext;
mod live_funding_cache;
pub mod next_funding_context;
pub use live_funding_cache::LiveFundingCache;
pub use next_funding_context::NextFundingContext;

pub mod cost_context;
pub use cost_context::{CostObservation, CostSource, FeeRole};

pub mod live_depth_cost;
pub use live_depth_cost::{LiveDepthCostContext, LiveDepthCostEstimate};
pub mod usdm_cost_scenario;
pub use usdm_cost_scenario::{UsdmCostScenario, UsdmCostScenarioEstimate};
pub mod usdm_working_exposure;
pub use usdm_working_exposure::{UsdmWorkingExposure, UsdmWorkingExposureMark};

pub mod crossing_context;
pub mod modeled_depth_cost;
pub use crossing_context::{ModeledCrossingContext, ModeledCrossingEstimate};
pub use modeled_depth_cost::{ModeledDepthCostContext, ModeledDepthCostEstimate};

pub mod demo_account_context;
pub use demo_account_context::{DemoAccountAmounts, DemoAccountObservation, DemoAccountSource};

pub mod capital_context;
pub use capital_context::{
    CapitalObservation, CapitalSnapshot, CapitalSource, SpotCapitalObservation,
};
mod capital_comparison;
pub use capital_comparison::{CapitalAmountComparison, CapitalDifference, SpotCapitalComparison};

pub mod health_context;
pub use health_context::{
    HealthObservation, HealthPhase, OPEN_ORDER_QUERY_MAX_AGE_MS, OpenOrderQueryHealth,
    OpenOrderQueryObservation, OpenOrderQueryOutcome, USER_STREAM_MAX_AGE_MS, UserStreamHealth,
    UserStreamObservation, UserStreamState,
};

pub mod order_outcome;
pub use order_outcome::{AttemptStage, OrderOutcome, OrderOutcomeKind};

pub mod fill_outcome;
pub use fill_outcome::{FillOutcome, FillSource, PersistedFillLink};

pub mod terminal_outcome;
pub use terminal_outcome::{
    LiveTerminalEvidence, LiveTerminalStatus, SimulatedTriggerTerminal, TerminalKind,
    TerminalOutcome, TriggerTerminalReason,
};

pub mod parent_outcome;
pub use parent_outcome::{ParentOutcome, ParentOutcomeKind, ParentPhase};

/// Session-local decision ordinal; never an exchange id or cross-session key.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct IntentId(pub u64);

pub mod checkpoint;

pub mod timer;

pub mod demo_momentum;
