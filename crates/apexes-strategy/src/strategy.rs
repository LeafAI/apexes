use crate::margin_tier::PositionMarginStatus;
use apexes_core::{AssetClass, MarginMode, Order, OrderId, OrderType, Side, Venue};
use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::time::Duration;
use uuid::Uuid;

/// The shared strategy interface implemented by both the backtest engine
/// (`apexes-backtest`) and all future live-trading sub-projects (#6 Paper
/// Trading, #7 OMS, #8 live crypto gateway), per the project's
/// non-negotiable backtest/live logic-parity requirement. A `Strategy`
/// implementation never needs to know whether it is running in backtest
/// or live mode.
pub trait Strategy: Send {
    /// Called once per incoming `MarketEvent`, in timestamp order.
    fn on_market_event(
        &mut self,
        event: &apexes_core::MarketEvent,
        ctx: &StrategyContext,
    ) -> Vec<OrderIntent>;

    /// Explicit opt-in to session-local, notification-only timers.
    /// Unsupported runner configurations must reject this capability.
    fn timer_capacity(&self) -> Option<usize> {
        None
    }

    /// Register initial timers against the supplied session watermark.
    fn initialize_timers(
        &mut self,
        _schedule: &mut crate::timer::TimerRegistration<'_>,
    ) -> Result<(), crate::timer::TimerError> {
        Ok(())
    }

    /// Observe a due timer without producing order intents. All timers due
    /// at the current watermark have already been removed from the queue.
    fn on_timer(
        &mut self,
        _observation: crate::timer::TimerObservation,
        _schedule: &mut crate::timer::TimerRegistration<'_>,
    ) -> Result<(), crate::timer::TimerError> {
        Ok(())
    }

    /// Optionally register or cancel timers after a market decision.
    fn update_timers(
        &mut self,
        _event: &apexes_core::MarketEvent,
        _schedule: &mut crate::timer::TimerRegistration<'_>,
    ) -> Result<(), crate::timer::TimerError> {
        Ok(())
    }

    /// Optional explicit motive for an intent, captured once at decision time by
    /// historical attribution. Never inferred from order type, price or P&L.
    /// Existing strategies and order literals remain source-compatible.
    fn exit_motive(&self, _intent: &OrderIntent) -> apexes_core::order::ExitMotive {
        apexes_core::order::ExitMotive::Unknown
    }

    /// Optional notification of a direct strategy order attempt.
    /// Return no new intents; this is not a recursive decision callback.
    fn on_order_outcome(&mut self, _outcome: &crate::OrderOutcome<'_>) {}

    /// Notification of a locally applied execution. No recursive orders.
    fn on_fill(&mut self, _outcome: &crate::FillOutcome<'_>) {}

    /// Notification-only explicit simulated terminal evidence.
    fn on_order_terminal(&mut self, _outcome: &crate::TerminalOutcome<'_>) {}

    /// Notification-only EMS parent submission and observed phase changes.
    fn on_parent_outcome(&mut self, _outcome: &crate::ParentOutcome<'_>) {}

    /// Schema version owned by the strategy. None means checkpointing is unsupported.
    fn checkpoint_schema_version(&self) -> Option<u32> {
        None
    }

    /// Optional independently computed configuration identity. Strategies
    /// exposing this digest require exact equality at capture and restore.
    /// None preserves the external-identity contract of other strategies.
    fn checkpoint_config_sha256(&self) -> Option<&str> {
        None
    }

    /// Optional exact source identity for source-pinned recovery selections.
    fn checkpoint_source_sha256(&self) -> Option<&str> {
        None
    }

    /// Opt-in state serialization. Never include credentials or exchange secrets.
    fn checkpoint_payload(&self) -> Result<String, crate::checkpoint::CheckpointError> {
        Err(crate::checkpoint::CheckpointError::Unsupported)
    }

    /// Restore a validated envelope on a fresh isolated candidate. Implementations
    /// must validate the entire payload and avoid external side effects.
    fn restore_checkpoint(
        &mut self,
        _state: &crate::checkpoint::ValidatedState<'_>,
    ) -> Result<(), crate::checkpoint::CheckpointError> {
        Err(crate::checkpoint::CheckpointError::Unsupported)
    }

    /// Reads all currently-tunable parameter values, for monitoring/
    /// snapshot display. Default: no tunable parameters (empty map) --
    /// existing `Strategy` implementations need no changes to keep
    /// compiling and behaving identically.
    fn current_params(&self) -> HashMap<String, Decimal> {
        HashMap::new()
    }

    /// Hot-updates one parameter by name. Default: a no-op that always
    /// succeeds -- implementations that don't support tuning don't need
    /// to override this. `Err(StrategyError::UnknownParam { name })`
    /// signals "this strategy has no parameter by this name" (for a
    /// caller, e.g. a UI, to surface as an error rather than silently
    /// accepting an update that does nothing).
    fn set_param(
        &mut self,
        _name: &str,
        _value: Decimal,
    ) -> Result<(), crate::error::StrategyError> {
        Ok(())
    }
}

/// Every `run_backtest`/`run_paper_trading`/`run_live_trading` call
/// site takes `strategy: impl Strategy` BY VALUE (not `&mut dyn
/// Strategy`), but `apexes_strategy_loader::load_strategy` -- the only
/// way to select a strategy at runtime by name/path rather than at
/// compile time -- necessarily returns a type-erased `Box<dyn
/// Strategy>` (Rust has no runtime reflection to pick a concrete type
/// otherwise). Without this blanket impl, nothing in the workspace
/// could ever pass a `load_strategy`-produced strategy into any of the
/// three runners -- a real, previously-undiscovered gap (no caller
/// exercised this combination before `apexes-engine`'s `main.rs`
/// needed to). Delegates every method to the boxed inner value.
impl Strategy for Box<dyn Strategy> {
    fn on_market_event(
        &mut self,
        event: &apexes_core::MarketEvent,
        ctx: &StrategyContext,
    ) -> Vec<OrderIntent> {
        (**self).on_market_event(event, ctx)
    }

    fn timer_capacity(&self) -> Option<usize> {
        (**self).timer_capacity()
    }

    fn initialize_timers(
        &mut self,
        schedule: &mut crate::timer::TimerRegistration<'_>,
    ) -> Result<(), crate::timer::TimerError> {
        (**self).initialize_timers(schedule)
    }

    fn on_timer(
        &mut self,
        observation: crate::timer::TimerObservation,
        schedule: &mut crate::timer::TimerRegistration<'_>,
    ) -> Result<(), crate::timer::TimerError> {
        (**self).on_timer(observation, schedule)
    }

    fn update_timers(
        &mut self,
        event: &apexes_core::MarketEvent,
        schedule: &mut crate::timer::TimerRegistration<'_>,
    ) -> Result<(), crate::timer::TimerError> {
        (**self).update_timers(event, schedule)
    }

    fn exit_motive(&self, intent: &OrderIntent) -> apexes_core::order::ExitMotive {
        (**self).exit_motive(intent)
    }

    fn on_order_outcome(&mut self, outcome: &crate::OrderOutcome<'_>) {
        (**self).on_order_outcome(outcome);
    }

    fn on_fill(&mut self, outcome: &crate::FillOutcome<'_>) {
        (**self).on_fill(outcome);
    }

    fn on_order_terminal(&mut self, outcome: &crate::TerminalOutcome<'_>) {
        (**self).on_order_terminal(outcome);
    }

    fn on_parent_outcome(&mut self, outcome: &crate::ParentOutcome<'_>) {
        (**self).on_parent_outcome(outcome);
    }

    fn checkpoint_schema_version(&self) -> Option<u32> {
        (**self).checkpoint_schema_version()
    }

    fn checkpoint_config_sha256(&self) -> Option<&str> {
        (**self).checkpoint_config_sha256()
    }

    fn checkpoint_source_sha256(&self) -> Option<&str> {
        (**self).checkpoint_source_sha256()
    }

    fn checkpoint_payload(&self) -> Result<String, crate::checkpoint::CheckpointError> {
        (**self).checkpoint_payload()
    }

    fn restore_checkpoint(
        &mut self,
        state: &crate::checkpoint::ValidatedState<'_>,
    ) -> Result<(), crate::checkpoint::CheckpointError> {
        (**self).restore_checkpoint(state)
    }

    fn current_params(&self) -> HashMap<String, Decimal> {
        (**self).current_params()
    }

    fn set_param(&mut self, name: &str, value: Decimal) -> Result<(), crate::error::StrategyError> {
        (**self).set_param(name, value)
    }
}

/// Read-only view of current backtest/live state, passed to
/// `Strategy::on_market_event` so it can make informed order decisions.
pub struct StrategyContext<'a> {
    /// Current net positions, keyed by symbol.
    pub positions: &'a HashMap<String, Position>,
    /// Current balances, keyed by asset symbol (e.g. "USDT", "BTC").
    pub balances: &'a HashMap<String, Decimal>,
    /// Currently-open (unfilled or partially-filled) orders, keyed by
    /// `OrderId`.
    ///
    /// Triggered Stop orders: a Stop order that triggers converts
    /// internally to a Market order, and its fills are reported under the
    /// ORIGINAL `OrderId` this map already holds -- the runner's
    /// `open_orders.get_mut(&order_id)` lookup finds the same entry, so
    /// the strategy observes the fill on the order it placed.
    ///
    /// Known limitation (StopLimit only): a triggered StopLimit converts
    /// to a NEW resting Limit order tracked under a NEW `OrderId`; the
    /// original OrderId's entry in this map will not reflect fills of
    /// the converted order. See
    /// docs/superpowers/plans/2026-07-28-apexes-backtest.md Task 14 for
    /// full rationale.
    pub open_orders: &'a HashMap<OrderId, Order>,
    /// Aggregate status of every currently-tracked EMS parent order
    /// (algorithmically-scheduled order), keyed by `ParentOrderId` --
    /// a snapshot from the caller's most recent
    /// `Ems::parent_order_status` batch query. A strategy that never
    /// sets `OrderIntent.execution_algo` will simply see this map stay
    /// empty. See `docs/superpowers/specs/2026-08-01-apexes-ems-design.md`
    /// §五's integration-points section.
    pub open_parent_orders: &'a HashMap<ParentOrderId, ParentOrderStatus>,
    /// Real-time margin state of every currently-open leveraged
    /// position (spot positions never appear here), computed
    /// identically across backtest/paper/live via
    /// `PortfolioLedger::margin_status` -- a strategy can use this to
    /// proactively de-risk BEFORE an actual liquidation is triggered
    /// (backtest/paper auto-liquidate at `margin_ratio <= 1.0`; live
    /// trading never auto-liquidates but blocks new orders for the
    /// affected symbol via `apexes-risk::MarginMonitor`).
    pub margin_status: &'a HashMap<String, PositionMarginStatus>,
    /// Current simulated (backtest) or real (live) time.
    pub now: DateTime<Utc>,
    /// Unique event instrument and optional rules used by the session.
    pub market: Option<crate::InstrumentContext<'a>>,
    /// Validated simulated remaining depth or event-bound live top-of-book quote.
    pub book: Option<crate::BookObservation>,
    /// Bounded, synchronized live L2 depth. This is separate from top-of-book
    /// and unavailable when the upstream source cannot prove continuity.
    pub depth_book: Option<crate::DepthBookObservation>,
    /// Frozen simulated or fresh authenticated live fee evidence for the event instrument.
    pub costs: Option<crate::CostObservation>,
    /// Tracked local Spot reservations; absent when unsupported. Missing asset entries are unknown.
    pub capital: Option<HashMap<String, crate::CapitalObservation>>,
    /// Snapshot of the actual OMS submission gate when available.
    pub health: Option<crate::HealthObservation>,
}

impl<'a> StrategyContext<'a> {
    /// Read the retained instrument context at this actual callback.
    /// This refuses wrong-product events and rechecks any attached
    /// historical rule, funding and account observations at the current
    /// decision time. It never changes session rules or trading authority.
    pub fn market_for_event(
        &self,
        event: &apexes_core::MarketEvent,
    ) -> Option<crate::InstrumentContext<'a>> {
        self.market
            .and_then(|market| market.for_callback(event, self.now))
    }

    /// Local session ledger value, not free/spendable exchange balance.
    /// Missing assets are distinct from an explicitly recorded zero.
    pub fn ledger_balance(&self, asset: &str) -> Option<Decimal> {
        self.balances.get(asset).copied()
    }
}

/// How an `OrderIntent` should be routed across venues of the same
/// underlying symbol (e.g. Spot vs. Perpetual on the same exchange).
/// See `docs/superpowers/specs/2026-08-01-apexes-ems-design.md` §五.
#[derive(Debug, Clone, PartialEq)]
pub enum OrderRouting {
    /// Existing behavior: submit strictly to `OrderIntent.asset_class`,
    /// no routing decision made.
    Fixed,
    /// Smart order routing: a `VenueScorer` picks the single
    /// highest-scoring candidate venue for the WHOLE order quantity.
    RouteToBest,
    /// Cross-market splitting: a `VenueScorer`'s normalized scores
    /// determine what fraction of the order quantity goes to each
    /// listed candidate venue. Weights are never caller-specified --
    /// they always come from the scorer.
    Split(Vec<AssetClass>),
}

/// How an EMS-managed parent order should be paced. `None` on
/// `OrderIntent.execution_algo` means immediate submission (today's
/// behavior, unchanged); `Some(spec)` means the EMS slices/paces
/// submission per `spec`. See design spec §五.
#[derive(Debug, Clone, PartialEq)]
pub enum ExecutionAlgoSpec {
    /// Splits `quantity` into `slices` equal child orders, one
    /// submitted every `duration / slices`.
    Twap { duration: Duration, slices: u32 },
    /// Paces child-order submission against a historical intraday
    /// volume curve (`apexes_storage::intraday_volume_curve`,
    /// `lookback_days` calendar days). Fails the whole parent order
    /// (`ParentOrderStatus::Failed`) if fewer than `lookback_days` of
    /// history exist -- never silently degrades to a uniform-time
    /// assumption.
    Vwap {
        duration: Duration,
        lookback_days: u32,
    },
    /// Keeps at most `visible_qty` resting on the book at any time,
    /// refilling as each visible slice is exhausted, until the full
    /// quantity is submitted.
    Iceberg { visible_qty: Decimal },
    /// Submits `trade.quantity * participation_rate` (capped at the
    /// remaining unsent quantity) on every observed
    /// `MarketEvent::Trade` for the symbol.
    Pov { participation_rate: Decimal },
}

/// Identifies an EMS-managed parent (algorithmic execution) order,
/// distinct from any individual child `OrderId`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ParentOrderId(pub Uuid);

/// Aggregate lifecycle state of a parent order, computed by an `Ems`
/// implementation across all of its child orders.
#[derive(Debug, Clone, PartialEq)]
pub enum ParentOrderStatus {
    /// Still actively submitting child orders per its `ExecutionAlgoSpec`.
    Scheduling,
    /// The full quantity has been submitted and every child order has
    /// reached a terminal state.
    Completed,
    /// Cancelled before completion; no further child orders will be
    /// submitted for it.
    Cancelled,
    /// Could not proceed (e.g. `Vwap` with insufficient historical
    /// data) -- no child orders were submitted at all.
    Failed { reason: String },
}

/// An order a `Strategy` wants to place, returned from
/// `on_market_event`. Distinct from `apexes_core::Order` (which represents
/// an order already accepted into the system with an assigned `OrderId`
/// and lifecycle state) -- `OrderIntent` is the strategy's *request*,
/// before the matching engine (backtest) or OMS (live) assigns it an
/// identity and begins tracking its status.
#[derive(Debug, Clone)]
pub struct OrderIntent {
    /// Explicit exchange-enforced close/reduction. Unsupported execution
    /// paths must reject, never turn this into an ordinary order.
    pub reduce_only: bool,
    pub symbol: String,
    pub venue: Venue,
    pub asset_class: AssetClass,
    pub side: Side,
    pub order_type: OrderType,
    pub quantity: Decimal,
    /// Limit price (`Limit`, `LimitMaker`, `StopLimit`). For Binance Spot
    /// `LimitMaker`, this is post-only; on a sell it is the maximum fill price.
    pub price: Option<Decimal>,
    /// Trigger price (`Stop`, `StopLimit` only).
    pub stop_price: Option<Decimal>,
    /// `None`: submit immediately (today's behavior). `Some(spec)`: an
    /// EMS slices/paces submission per `spec` instead of submitting
    /// this intent directly.
    pub execution_algo: Option<ExecutionAlgoSpec>,
    /// How this intent should be routed across venues.
    /// `OrderRouting::Fixed` (the default a strategy should use unless
    /// it explicitly wants SOR/splitting) preserves today's behavior
    /// exactly: submit to `asset_class` as specified, no routing
    /// decision made.
    pub routing: OrderRouting,
    /// `None`: spot order (today's behavior). `Some(leverage)`: open/add
    /// to a leveraged perpetual position at this leverage.
    pub leverage: Option<Decimal>,
    /// Only read when `leverage.is_some()`; `None` defaults to
    /// `MarginMode::Isolated` (the safer default -- an isolated
    /// position's liquidation cannot cascade into other positions).
    pub margin_mode: Option<MarginMode>,
}

impl OrderIntent {
    pub fn valid_reduce_only_scope(&self) -> bool {
        self.reduce_only
            && self.execution_algo.is_none()
            && self.routing == OrderRouting::Fixed
            && apexes_core::order::reduce_only_scope(
                self.asset_class,
                self.venue,
                &self.symbol,
                self.order_type,
                self.quantity,
                self.price,
                self.stop_price,
            )
    }

    /// Signed owned position must oppose the requested side and cover the
    /// entire quantity. Exchange enforcement is still essential.
    pub fn reduces_position(&self, position: &Position) -> bool {
        self.valid_reduce_only_scope()
            && self.symbol == position.symbol
            && self.quantity <= position.quantity.abs()
            && ((self.side == Side::Sell && position.quantity > Decimal::ZERO)
                || (self.side == Side::Buy && position.quantity < Decimal::ZERO))
            && self.leverage == position.leverage
            && self.margin_mode == position.margin_mode
    }
}

/// A net position in a single symbol.
///
/// Derives `Serialize`/`Deserialize` (added by `apexes-engine`'s Task
/// 8, design spec §6.2) so this type can be embedded in
/// `apexes_backtest::SessionSnapshot` and sent over `/session/ws` --
/// no existing behavior changes, this is purely additive.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Position {
    pub symbol: String,
    /// Signed: positive = long, negative = short.
    pub quantity: Decimal,
    pub average_entry_price: Decimal,
    /// `None`: spot net position (today's behavior, unchanged). `Some`:
    /// this is a leveraged perpetual position opened at this leverage.
    pub leverage: Option<Decimal>,
    /// Only meaningful when `leverage.is_some()`.
    pub margin_mode: Option<MarginMode>,
    /// Only meaningful when `leverage.is_some()`. The margin actually
    /// allocated/reserved for this position, maintained INCREMENTALLY
    /// by `PortfolioLedger::apply_fill` (see the Plan Amendment task
    /// "apexes-core/apexes-backtest: leveraged Fill accounting" for the
    /// full accounting rules) -- NOT recomputed from `quantity *
    /// average_entry_price / leverage` on every read, because real
    /// exchanges (including Binance) accumulate margin per-fill rather
    /// than recompute the whole position's margin against its current
    /// average entry price on every trade. `Decimal::ZERO` for spot
    /// positions (`leverage: None`) and for any Position before its
    /// first leveraged fill.
    pub allocated_margin: Decimal,
}

#[cfg(test)]
mod tests {
    use super::*;
    use apexes_core::MarketEvent;
    use rust_decimal_macros::dec;

    /// A trivial test `Strategy` that emits a fixed `OrderIntent` on every
    /// event, used to verify the trait's call shape compiles and works as
    /// expected. Real strategy logic will be added by future sub-projects
    /// consuming this trait, not by this plan.
    struct AlwaysBuyOneUnit {
        symbol: String,
        venue: Venue,
    }

    impl Strategy for AlwaysBuyOneUnit {
        fn on_market_event(
            &mut self,
            _event: &MarketEvent,
            _ctx: &StrategyContext,
        ) -> Vec<OrderIntent> {
            vec![OrderIntent {
                reduce_only: false,
                symbol: self.symbol.clone(),
                venue: self.venue,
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
            }]
        }
    }

    #[test]
    fn explicit_exit_motive_hook_is_optional_and_forwarded_by_box() {
        struct Tagged;
        impl Strategy for Tagged {
            fn on_market_event(
                &mut self,
                _: &MarketEvent,
                _: &StrategyContext,
            ) -> Vec<OrderIntent> {
                Vec::new()
            }
            fn exit_motive(&self, _: &OrderIntent) -> apexes_core::order::ExitMotive {
                apexes_core::order::ExitMotive::TakeProfit
            }
        }
        let intent = OrderIntent {
            reduce_only: false,
            symbol: "BTCUSDT".into(),
            venue: Venue::Binance,
            asset_class: AssetClass::Spot,
            side: Side::Sell,
            order_type: OrderType::Market,
            quantity: dec!(1),
            price: None,
            stop_price: None,
            execution_algo: None,
            routing: OrderRouting::Fixed,
            leverage: None,
            margin_mode: None,
        };
        let legacy = AlwaysBuyOneUnit {
            symbol: "BTCUSDT".into(),
            venue: Venue::Binance,
        };
        assert_eq!(
            legacy.exit_motive(&intent),
            apexes_core::order::ExitMotive::Unknown
        );
        let boxed: Box<dyn Strategy> = Box::new(Tagged);
        assert_eq!(
            boxed.exit_motive(&intent),
            apexes_core::order::ExitMotive::TakeProfit
        );
    }

    #[test]
    fn strategy_trait_is_callable_and_returns_intents() {
        let mut strategy = AlwaysBuyOneUnit {
            symbol: "BTCUSDT".to_string(),
            venue: Venue::Binance,
        };
        let positions = HashMap::new();
        let balances = HashMap::new();
        let open_orders = HashMap::new();
        let open_parent_orders = HashMap::new();
        let ctx = StrategyContext {
            health: None,
            capital: None,
            costs: None,
            book: None,
            depth_book: None,
            market: None,
            positions: &positions,
            balances: &balances,
            open_orders: &open_orders,
            open_parent_orders: &open_parent_orders,
            margin_status: &HashMap::new(),
            now: Utc::now(),
        };
        let event = MarketEvent::Trade(apexes_core::TradeEvent {
            symbol: "BTCUSDT".to_string(),
            venue: Venue::Binance,
            price: dec!(65000),
            quantity: dec!(1),
            side: None,
            trade_id: None,
            timestamp: Utc::now(),
        });

        let intents = strategy.on_market_event(&event, &ctx);

        assert_eq!(intents.len(), 1);
        assert_eq!(intents[0].symbol, "BTCUSDT");
        assert_eq!(intents[0].side, Side::Buy);
        assert_eq!(intents[0].quantity, dec!(1));
    }

    #[test]
    fn strategy_context_exposes_provided_state() {
        let mut positions = HashMap::new();
        positions.insert(
            "BTCUSDT".to_string(),
            Position {
                symbol: "BTCUSDT".to_string(),
                quantity: dec!(2),
                average_entry_price: dec!(64000),
                leverage: None,
                margin_mode: None,
                allocated_margin: Decimal::ZERO,
            },
        );
        let balances = HashMap::new();
        let open_orders = HashMap::new();
        let open_parent_orders = HashMap::new();
        let now = Utc::now();

        let ctx = StrategyContext {
            health: None,
            capital: None,
            costs: None,
            book: None,
            depth_book: None,
            market: None,
            positions: &positions,
            balances: &balances,
            open_orders: &open_orders,
            open_parent_orders: &open_parent_orders,
            margin_status: &HashMap::new(),
            now,
        };

        assert_eq!(ctx.positions.get("BTCUSDT").unwrap().quantity, dec!(2));
        assert_eq!(ctx.now, now);
    }

    #[test]
    fn default_current_params_and_set_param_are_a_no_op_for_a_strategy_that_does_not_override_them()
    {
        // `AlwaysBuyOneUnit` (defined above) does not override either
        // new trait method -- proving the defaults work for a caller
        // that hasn't opted into tunable parameters at all.
        let mut strategy = AlwaysBuyOneUnit {
            symbol: "BTCUSDT".to_string(),
            venue: Venue::Binance,
        };

        assert!(strategy.current_params().is_empty());
        assert!(strategy.set_param("anything", dec!(1)).is_ok());
        assert!(strategy.current_params().is_empty());
    }
}
