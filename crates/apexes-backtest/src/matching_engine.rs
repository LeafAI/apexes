use crate::cost_model::{CostModel, FillLiquidity};
use crate::order_book::ReplayOrderBook;
use crate::print_admission::{PrintAdmission, TradePrintAdmissionReport};
use crate::replay_identity::{MatchingIds, ReplayIdentityPolicy};
use apexes_core::{
    ApexesError, DepthUpdate, Fill, Order, OrderId, OrderStatus, OrderType, PriceLevel, Side, Venue,
};
use apexes_strategy::{OrderIntent, SimulatedTriggerTerminal, TriggerTerminalReason};
use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use std::collections::HashMap;

#[path = "crossing_limit.rs"]
mod crossing_limit;
#[path = "resting_queue.rs"]
mod resting_queue;

/// Result of walking a sequence of price levels to fill `quantity`.
#[derive(Debug, Clone, PartialEq)]
pub struct BookWalkResult {
    /// Quantity actually filled (may be less than requested if the levels
    /// don't have enough total depth).
    pub filled_quantity: Decimal,
    /// Volume-weighted average price across all consumed levels.
    pub avg_price: Decimal,
    /// Total notional value (`filled_quantity * avg_price`, computed
    /// directly as the sum of each level's `price * consumed_quantity`
    /// for precision).
    pub notional: Decimal,
}

/// Walks `levels` (assumed pre-sorted best-price-first, as returned by
/// `ReplayOrderBook::bids`/`asks`) from best to worst, consuming quantity
/// from each level until `quantity` is filled or the levels are
/// exhausted. Produces a single volume-weighted average fill price,
/// naturally modeling market-impact/slippage for orders larger than the
/// top-of-book depth (design spec §7.2).
///
/// Returns `None` if `levels` is empty or `quantity` is not positive (no
/// fill possible); otherwise returns `Some(BookWalkResult)` even if the
/// full requested `quantity` couldn't be filled (see
/// `BookWalkResult::filled_quantity` -- a partial fill due to insufficient
/// visible liquidity is not an error, per design spec §7.2/§9).
pub fn walk_book(levels: &[PriceLevel], quantity: Decimal) -> Option<BookWalkResult> {
    if levels.is_empty() || quantity <= Decimal::ZERO {
        return None;
    }

    let mut remaining = quantity;
    let mut total_notional = Decimal::ZERO;
    let mut total_filled = Decimal::ZERO;

    for level in levels {
        if remaining <= Decimal::ZERO {
            break;
        }
        let consumed = remaining.min(level.quantity);
        total_notional += consumed * level.price;
        total_filled += consumed;
        remaining -= consumed;
    }

    if total_filled.is_zero() {
        return None;
    }

    Some(BookWalkResult {
        filled_quantity: total_filled,
        avg_price: total_notional / total_filled,
        notional: total_notional,
    })
}

/// Simulates order matching against locally-reconstructed Level-2 depth:
/// order book reconstruction (via `ReplayOrderBook`), book-walk fills for
/// market orders, TradeEvent-driven fills for resting limit orders with
/// an optional queue-position threshold (Task 10, design spec §7.3), and
/// Stop/StopLimit trigger simulation (Task 11).
///
/// Limit-order fills are driven by real `TradeEvent`s arriving via
/// `on_trade_event` (not by depth-diffing); `DepthUpdate`/order-book
/// state is used only to seed the INITIAL `external_ahead_remaining`
/// threshold at submission time via `submit_limit_order`.
pub struct MatchingEngine {
    ids: MatchingIds,
    books: HashMap<(Venue, String), ReplayOrderBook>,
    event_time: Option<DateTime<Utc>>,
    execution: crate::SimulatedExecution,
    depth_policy: Option<crate::SimulatedDepthPolicy>,
    print_admission: PrintAdmission,
    trade_references: HashMap<(Venue, String), (DateTime<Utc>, Decimal)>,
    cost_model: CostModel,
    /// 0.0 (optimistic) .. 1.0 (pessimistic), see design spec §7.3.
    queue_position_factor: Decimal,
    /// Resting limit orders, keyed by symbol -> list of `RestingOrder`.
    resting_orders: HashMap<(Venue, String), Vec<RestingOrder>>,
    /// Pending Stop/StopLimit orders awaiting their trigger price, keyed
    /// by symbol -> list of `PendingTrigger`.
    pending_triggers: HashMap<(Venue, String), Vec<PendingTrigger>>,
    trigger_terminals: Vec<SimulatedTriggerTerminal>,
}

struct PendingTrigger {
    order_id: OrderId,
    intent: OrderIntent,
    stop_price: Decimal,
    created_at: DateTime<Utc>,
    original_order: Order,
}

/// The outcome of `MatchingEngine::check_pending_triggers`: fills from
/// triggered Stop orders (keyed by the ORIGINAL Stop order's `OrderId`,
/// so they flow through `on_trade_event`'s results exactly like
/// resting-order fills), plus triggered StopLimit orders awaiting
/// deferred conversion into resting Limit orders.
struct TriggerCheckResult {
    stop_fills: Vec<(OrderId, Vec<Fill>)>,
    stop_limit_conversions: Vec<(PendingTrigger, OrderIntent)>,
}

impl TriggerCheckResult {
    fn empty() -> Self {
        Self {
            stop_fills: Vec::new(),
            stop_limit_conversions: Vec::new(),
        }
    }
}

#[derive(Clone)]
struct RestingOrder {
    order_id: OrderId,
    order: Order,
    remaining_quantity: Decimal,
    /// Estimated external queue ahead at admission, depleted by causal
    /// trade volume shared across eligible same-side simulated orders.
    external_ahead_remaining: Decimal,
    queue_revision: u64,
}

impl MatchingEngine {
    pub fn new(cost_model: CostModel, queue_position_factor: Decimal) -> Self {
        debug_assert!(
            (Decimal::ZERO..=Decimal::ONE).contains(&queue_position_factor),
            "queue_position_factor should be in [0.0, 1.0], got {queue_position_factor}"
        );
        Self {
            ids: MatchingIds::default(),
            books: HashMap::new(),
            event_time: None,
            execution: crate::SimulatedExecution::default(),
            depth_policy: None,
            print_admission: PrintAdmission::default(),
            trade_references: HashMap::new(),
            cost_model,
            queue_position_factor,
            resting_orders: HashMap::new(),
            pending_triggers: HashMap::new(),
            trigger_terminals: Vec::new(),
        }
    }

    pub(crate) fn with_replay_identity(mut self, policy: Option<ReplayIdentityPolicy>) -> Self {
        self.ids = MatchingIds::new(policy);
        self
    }

    pub(crate) fn next_order_id(&mut self) -> OrderId {
        self.ids.order()
    }

    pub fn with_execution(mut self, execution: crate::SimulatedExecution) -> Self {
        self.execution = execution;
        self
    }
    pub fn with_depth_policy(mut self, policy: Option<crate::SimulatedDepthPolicy>) -> Self {
        self.depth_policy = policy;
        self
    }
    pub(crate) fn execution_policy(&self) -> &crate::SimulatedExecution {
        &self.execution
    }

    /// Updates the local order book for `update.symbol` from a new
    /// `DepthUpdate`. Must be called for every `MarketEvent::Depth` in
    /// chronological order before any fills against that symbol are
    /// computed.
    pub fn on_depth_update(&mut self, update: &DepthUpdate) {
        self.advance_time(update.timestamp);
        if let Some(policy) = self.depth_policy
            && self
                .event_time
                .is_some_and(|now| now - update.timestamp > policy.max_age())
        {
            return;
        }
        let key = (update.venue, update.symbol.clone());
        let book = self.books.entry(key.clone()).or_default();
        if let Some(policy) = self.depth_policy {
            if book.apply_strict(update, policy) {
                self.resting_orders.remove(&key);
                self.pending_triggers.remove(&key);
            }
        } else {
            book.apply(update);
        }
    }

    pub fn advance_time(&mut self, now: DateTime<Utc>) {
        let now = self.event_time.map_or(now, |at| at.max(now));
        self.event_time = Some(now);
        if let Some(policy) = self.depth_policy {
            for book in self.books.values_mut() {
                book.expire_at(now, policy);
            }
            let fresh = |key: &(Venue, String)| {
                self.books
                    .get(key)
                    .is_some_and(|book| book.fresh_at(now, policy))
            };
            self.resting_orders.retain(|key, _| fresh(key));
            self.pending_triggers.retain(|key, _| fresh(key));
        }
    }
    fn depth_available(&self, venue: Venue, symbol: &str, now: DateTime<Utc>) -> bool {
        self.depth_policy.is_none_or(|policy| {
            self.event_time.is_none_or(|at| at <= now)
                && self
                    .books
                    .get(&(venue, symbol.to_owned()))
                    .is_some_and(|book| book.fresh_at(now, policy))
        })
    }
    /// Query the strict execution book at decision time, not an
    /// independent reconstruction. Legacy depth is deliberately absent.
    pub(crate) fn book_observation(
        &self,
        event: &apexes_core::MarketEvent,
        now: DateTime<Utc>,
    ) -> Option<apexes_strategy::BookObservation> {
        let policy = self.depth_policy?;
        if !self.depth_available(event.venue(), event.symbol(), now) {
            return None;
        }
        self.books
            .get(&(event.venue(), event.symbol().to_owned()))?
            .observation(event, now, policy)
    }

    pub(crate) fn modeled_depth_cost_observation(
        &self,
        event: &apexes_core::MarketEvent,
        instrument: &apexes_core::Instrument,
        now: DateTime<Utc>,
    ) -> Option<apexes_strategy::ModeledDepthCostContext> {
        if instrument.asset_class != apexes_core::AssetClass::Spot
            || instrument.multiplier != Decimal::ONE
        {
            return None;
        }
        let book = self.book_observation(event, now)?;
        let costs = self.cost_observation(instrument)?;
        let (bids, asks) = self
            .books
            .get(&(event.venue(), event.symbol().to_owned()))?
            .bounded_remaining_levels()?;
        apexes_strategy::ModeledDepthCostContext::new(instrument, book, costs, bids, asks, event)
    }

    pub(crate) fn cost_observation(
        &self,
        instrument: &apexes_core::Instrument,
    ) -> Option<apexes_strategy::CostObservation> {
        let rates = self
            .cost_model
            .fee_schedule
            .frozen_rates(instrument.venue)?;
        apexes_strategy::CostObservation::from_frozen_rates(
            instrument,
            rates.maker_bps,
            rates.taker_bps,
        )
    }

    fn require_depth(&self, intent: &OrderIntent, now: DateTime<Utc>) -> Result<(), ApexesError> {
        if self.depth_available(intent.venue, &intent.symbol, now) {
            Ok(())
        } else {
            Err(ApexesError::OrderRejected {
                reason: "simulated depth missing, stale or invalid".into(),
            })
        }
    }
    pub(crate) fn advance_depth_time(&mut self, now: DateTime<Utc>) {
        if self.depth_policy.is_some() {
            self.advance_time(now);
        }
    }
    pub fn event_time(&self) -> Option<DateTime<Utc>> {
        self.event_time
    }
    pub(crate) fn cancel_all_working(&mut self) -> Vec<OrderId> {
        let mut ids: Vec<_> = self
            .resting_orders
            .drain()
            .flat_map(|(_, orders)| orders.into_iter().map(|o| o.order_id))
            .collect();
        ids.extend(
            self.pending_triggers
                .drain()
                .flat_map(|(_, orders)| orders.into_iter().map(|o| o.order_id)),
        );
        ids.sort_by_key(|id| id.0);
        ids
    }

    pub fn is_working(&self, id: OrderId) -> bool {
        self.resting_orders
            .values()
            .any(|orders| orders.iter().any(|o| o.order_id == id))
            || self
                .pending_triggers
                .values()
                .any(|orders| orders.iter().any(|o| o.order_id == id))
    }

    /// Quote capital estimate: market orders use causal depth or IOC cap;
    /// resting orders use their limit or stop price and the larger fee.
    /// This is read-only; arrival and resting fills require revalidation.
    pub(crate) fn simulated_buy_budget(
        &self,
        intent: &OrderIntent,
        now: DateTime<Utc>,
    ) -> Result<Decimal, ApexesError> {
        let reject = |reason: &str| ApexesError::OrderRejected {
            reason: reason.into(),
        };
        if intent.side != Side::Buy || intent.quantity <= Decimal::ZERO {
            return Err(reject("invalid buy reservation intent"));
        }
        if intent.order_type != OrderType::Market {
            self.execution.validate_intent(intent)?;
            let price = match intent.order_type {
                OrderType::Limit | OrderType::StopLimit => intent.price,
                OrderType::Stop => intent.stop_price,
                _ => None,
            }
            .filter(|p| *p > Decimal::ZERO)
            .ok_or_else(|| reject("missing positive reservation price"))?;
            let rate = self
                .cost_model
                .fee_schedule
                .maker_fee_bps(intent.venue)
                .max(self.cost_model.fee_schedule.taker_fee_bps(intent.venue));
            return Self::budget_with_fee(intent.quantity, price, rate);
        }
        self.require_depth(intent, now)?;
        let (_, cap) = self.execution.market_buy(
            intent,
            now,
            self.trade_references
                .get(&(intent.venue, intent.symbol.clone()))
                .copied(),
            false,
        )?;
        let price = if let Some(cap) = cap {
            cap
        } else {
            let book = self
                .books
                .get(&(intent.venue, intent.symbol.clone()))
                .filter(|book| book.is_causal_at(now))
                .ok_or_else(|| reject("missing causal reservation depth"))?;
            let mut remaining = intent.quantity;
            let mut worst = None;
            for level in book.asks() {
                if level.price <= Decimal::ZERO || level.quantity <= Decimal::ZERO {
                    return Err(reject("invalid reservation depth"));
                }
                worst = Some(level.price);
                remaining -= remaining.min(level.quantity);
                if remaining.is_zero() {
                    break;
                }
            }
            worst.ok_or_else(|| reject("missing executable reservation ask"))?
        };
        let rate = self.cost_model.fee_schedule.taker_fee_bps(intent.venue);
        Self::budget_with_fee(intent.quantity, price, rate)
    }

    /// Conservative per-unit opening margin and fee estimates, independent of side.
    pub(crate) fn simulated_margin_rates(
        &self,
        intent: &OrderIntent,
        now: DateTime<Utc>,
    ) -> Result<(Decimal, Decimal), ApexesError> {
        let reject = |reason: &str| ApexesError::OrderRejected {
            reason: reason.into(),
        };
        let leverage = intent
            .leverage
            .filter(|l| *l >= Decimal::ONE)
            .ok_or_else(|| reject("leveraged reservation requires leverage >= 1"))?;
        if intent.asset_class != apexes_core::AssetClass::Perpetual
            || intent.quantity <= Decimal::ZERO
        {
            return Err(reject(
                "unsupported leveraged reservation instrument or quantity",
            ));
        }
        self.execution.validate_intent(intent)?;
        let taker = self.cost_model.fee_schedule.taker_fee_bps(intent.venue);
        let (price, rate) = if intent.order_type == OrderType::Market {
            self.require_depth(intent, now)?;
            let book = self
                .books
                .get(&(intent.venue, intent.symbol.clone()))
                .filter(|book| book.is_causal_at(now))
                .ok_or_else(|| reject("missing causal margin reservation depth"))?;
            let levels = match intent.side {
                Side::Buy => book.asks(),
                Side::Sell => book.bids(),
            };
            let mut remaining = intent.quantity;
            let mut worst = None;
            for level in levels {
                if level.price <= Decimal::ZERO || level.quantity <= Decimal::ZERO {
                    return Err(reject("invalid margin reservation depth"));
                }
                worst = Some(worst.map_or(level.price, |p: Decimal| p.max(level.price)));
                remaining -= remaining.min(level.quantity);
                if remaining.is_zero() {
                    break;
                }
            }
            (
                worst.ok_or_else(|| reject("missing executable margin reservation depth"))?,
                taker,
            )
        } else {
            let price = match intent.order_type {
                OrderType::Limit | OrderType::StopLimit => intent.price,
                OrderType::Stop => intent.stop_price,
                _ => None,
            }
            .filter(|p| *p > Decimal::ZERO)
            .ok_or_else(|| reject("missing positive margin reservation price"))?;
            (
                price,
                taker.max(self.cost_model.fee_schedule.maker_fee_bps(intent.venue)),
            )
        };
        if rate < Decimal::ZERO || rate >= Decimal::from(10000) {
            return Err(reject("invalid margin reservation fee rate"));
        }
        let margin = price
            .checked_div(leverage)
            .filter(|v| *v > Decimal::ZERO)
            .ok_or_else(|| reject("invalid per-unit margin"))?;
        let fee = price
            .checked_mul(rate)
            .and_then(|n| n.checked_div(Decimal::from(10000)))
            .ok_or_else(|| reject("invalid per-unit fee"))?;
        Ok((margin, fee))
    }

    pub(crate) fn submit_direct_checked(
        &mut self,
        intent: &OrderIntent,
        now: DateTime<Utc>,
        check: &mut apexes_strategy::order_executor::SimulatedDirectCheck<'_>,
    ) -> Result<(Order, Vec<Fill>), ApexesError> {
        match intent.order_type {
            OrderType::Market => {
                let id = self.ids.order();
                let mut guard =
                    |_: Option<apexes_strategy::ParentOrderId>, _: &OrderIntent, fills: &[Fill]| {
                        check(fills, Decimal::ZERO)
                    };
                self.submit_market_inner(intent, now, false, Some((id, None, &mut guard)))
            }
            OrderType::Limit => {
                let order = self.prepare_limit_order(intent, now)?;
                let mut guard = |_: OrderId, fills: &[Fill], terminal: bool| {
                    let remaining = if terminal {
                        Decimal::ZERO
                    } else {
                        intent.quantity - fills.iter().map(|f| f.quantity).sum::<Decimal>()
                    };
                    check(fills, remaining)
                };
                self.execute_prepared_limit_checked(order, now, &mut Some(&mut guard))
            }
            OrderType::LimitMaker => Err(ApexesError::OrderRejected {
                reason: "post-only LimitMaker orders are not modeled by backtest/paper execution"
                    .into(),
            }),
            OrderType::Stop | OrderType::StopLimit => {
                check(&[], intent.quantity)
                    .map_err(|reason| ApexesError::OrderRejected { reason })?;
                self.submit_stop_order(intent, now)
                    .map(|order| (order, Vec::new()))
            }
        }
    }

    fn budget_with_fee(
        quantity: Decimal,
        price: Decimal,
        rate: Decimal,
    ) -> Result<Decimal, ApexesError> {
        let reject = |reason: &str| ApexesError::OrderRejected {
            reason: reason.into(),
        };
        if rate < Decimal::ZERO || rate >= Decimal::from(10000) {
            return Err(reject("invalid reservation fee rate"));
        }
        quantity
            .checked_mul(price)
            .and_then(|notional| {
                notional
                    .checked_mul(rate)
                    .and_then(|fee| fee.checked_div(Decimal::from(10000)))
                    .and_then(|fee| notional.checked_add(fee))
            })
            .filter(|amount| *amount > Decimal::ZERO)
            .ok_or_else(|| reject("invalid or overflowing reservation amount"))
    }

    /// Submits a Market `OrderIntent`, filling it immediately by walking
    /// the current local order book from best price outward. If total
    /// visible depth is insufficient to fill the full requested quantity,
    /// fills whatever is available and expires the remainder as `Cancelled`.
    /// No market order rests, even when nothing fills.
    pub fn submit_market_order(
        &mut self,
        intent: &OrderIntent,
        now: DateTime<Utc>,
    ) -> Result<(Order, Vec<Fill>), ApexesError> {
        self.submit_market_inner(intent, now, false, None)
    }

    pub(crate) fn submit_market_child(
        &mut self,
        intent: &OrderIntent,
        now: DateTime<Utc>,
    ) -> Result<(Order, Vec<Fill>), ApexesError> {
        self.submit_market_inner(intent, now, true, None)
    }

    pub(crate) fn submit_market_child_checked(
        &mut self,
        intent: &OrderIntent,
        now: DateTime<Utc>,
        order_id: OrderId,
        parent: Option<apexes_strategy::ParentOrderId>,
        check: &mut apexes_ems::SimulatedChildCheck<'_>,
    ) -> Result<(Order, Vec<Fill>), ApexesError> {
        self.submit_market_inner(intent, now, true, Some((order_id, parent, check)))
    }

    fn submit_market_inner(
        &mut self,
        intent: &OrderIntent,
        now: DateTime<Utc>,
        exact_quantity: bool,
        check: Option<(
            OrderId,
            Option<apexes_strategy::ParentOrderId>,
            &mut apexes_ems::SimulatedChildCheck<'_>,
        )>,
    ) -> Result<(Order, Vec<Fill>), ApexesError> {
        if intent.order_type != OrderType::Market {
            return Err(ApexesError::OrderRejected {
                reason: format!(
                    "submit_market_order called with non-Market OrderType: {:?}",
                    intent.order_type
                ),
            });
        }
        if intent.quantity <= Decimal::ZERO {
            return Err(ApexesError::OrderRejected {
                reason: format!(
                    "submit_market_order requires a positive quantity, got {}",
                    intent.quantity
                ),
            });
        }

        self.advance_depth_time(now);
        self.require_depth(intent, now)?;
        let (quantity, cap) = self.execution.market_buy(
            intent,
            now,
            self.trade_references
                .get(&(intent.venue, intent.symbol.clone()))
                .copied(),
            exact_quantity,
        )?;
        let mut intent = intent.clone();
        intent.quantity = quantity;
        let book = self
            .books
            .entry((intent.venue, intent.symbol.clone()))
            .or_default();
        let levels = if !book.is_causal_at(now) {
            Vec::new()
        } else {
            match intent.side {
                // Buying consumes the ask side (lowest price first).
                Side::Buy => book.asks(),
                // Selling consumes the bid side (highest price first).
                Side::Sell => book.bids(),
            }
        };

        let order_id = check
            .as_ref()
            .map_or_else(|| self.ids.order(), |(id, _, _)| *id);
        let mut remaining = intent.quantity;
        let mut fills = Vec::new();

        for level in &levels {
            if remaining.is_zero() || cap.is_some_and(|p| level.price > p) {
                break;
            }
            let fill_quantity = remaining.min(level.quantity);
            let notional = level.price * fill_quantity;
            let fee = self
                .cost_model
                .fee_for_fill(intent.venue, FillLiquidity::Taker, notional);

            fills.push(Fill {
                id: self.ids.fill(),
                order_id,
                symbol: intent.symbol.clone(),
                venue: intent.venue,
                side: intent.side,
                price: level.price,
                quantity: fill_quantity,
                fee,
                fee_currency: None,
                filled_at: now,
                leverage: intent.leverage,
                margin_mode: intent.margin_mode,
            });

            remaining -= fill_quantity;
        }
        // No depth is consumed until the complete proposed execution passes
        // the independent arrival check. The engine lock covers both phases.
        if let Some((_, parent, check)) = check {
            check(parent, &intent, &fills)
                .map_err(|reason| ApexesError::OrderRejected { reason })?;
        }
        for fill in &fills {
            book.consume(intent.side, fill.price, fill.quantity);
        }

        if remaining > Decimal::ZERO && remaining < intent.quantity {
            tracing::warn!(
                symbol = %intent.symbol,
                requested = %intent.quantity,
                filled = %(intent.quantity - remaining),
                "submit_market_order: insufficient visible liquidity, partial fill only"
            );
        } else if remaining == intent.quantity {
            tracing::warn!(
                symbol = %intent.symbol,
                "submit_market_order: no visible liquidity at all, order unfilled"
            );
        }

        let filled_quantity = intent.quantity - remaining;
        let status = if remaining.is_zero() {
            OrderStatus::Filled
        } else {
            OrderStatus::Cancelled
        };

        let order = Order {
            reduce_only: false,
            id: order_id,
            exchange_order_id: None,
            symbol: intent.symbol.clone(),
            venue: intent.venue,
            asset_class: intent.asset_class,
            side: intent.side,
            order_type: intent.order_type,
            quantity: intent.quantity,
            price: cap,
            stop_price: None,
            leverage: intent.leverage,
            margin_mode: intent.margin_mode,
            filled_quantity,
            status,
            created_at: now,
            updated_at: now,
        };

        Ok((order, fills))
    }

    /// Submits a Limit `OrderIntent`. The order rests in the simulated
    /// order queue at `intent.price` -- no immediate fill is attempted
    /// here. Fills happen later via `on_trade_event` as real trades occur
    /// at or through the order's limit price.
    pub fn submit_limit_order(
        &mut self,
        intent: &OrderIntent,
        now: DateTime<Utc>,
    ) -> Result<Order, ApexesError> {
        let order = self.prepare_limit_order(intent, now)?;
        self.rest_limit_order(&order);
        Ok(order)
    }

    fn prepare_limit_order(
        &mut self,
        intent: &OrderIntent,
        now: DateTime<Utc>,
    ) -> Result<Order, ApexesError> {
        self.execution.validate_intent(intent)?;
        self.advance_depth_time(now);
        self.require_depth(intent, now)?;
        if intent.order_type != OrderType::Limit {
            return Err(ApexesError::OrderRejected {
                reason: format!(
                    "submit_limit_order called with non-Limit OrderType: {:?}",
                    intent.order_type
                ),
            });
        }
        if intent.quantity <= Decimal::ZERO {
            return Err(ApexesError::OrderRejected {
                reason: format!(
                    "submit_limit_order requires a positive quantity, got {}",
                    intent.quantity
                ),
            });
        }
        let limit_price = intent.price.ok_or_else(|| ApexesError::OrderRejected {
            reason: "Limit order requires a price".to_string(),
        })?;

        if limit_price <= Decimal::ZERO {
            return Err(ApexesError::OrderRejected {
                reason: "Limit price must be positive".into(),
            });
        }
        let order = Order {
            reduce_only: false,
            id: self.ids.order(),
            exchange_order_id: None,
            symbol: intent.symbol.clone(),
            venue: intent.venue,
            asset_class: intent.asset_class,
            side: intent.side,
            order_type: intent.order_type,
            quantity: intent.quantity,
            price: Some(limit_price),
            stop_price: None,
            leverage: intent.leverage,
            margin_mode: intent.margin_mode,
            filled_quantity: Decimal::ZERO,
            status: OrderStatus::New,
            created_at: now,
            updated_at: now,
        };

        Ok(order)
    }

    fn rest_limit_order(&mut self, order: &Order) {
        let Some(limit_price) = order.price else {
            return;
        };
        // Determine how much visible volume is currently resting ahead of
        // us at (or better than) our limit price, on the SAME side of the
        // book we're joining (other resting orders we'd have to queue
        // behind), to seed queue_position_factor's threshold.
        let book = self
            .books
            .entry((order.venue, order.symbol.clone()))
            .or_default();
        let levels = if !book.is_causal_at(order.updated_at) {
            Vec::new()
        } else {
            match order.side {
                Side::Buy => book.bids(),  // joining the bid side
                Side::Sell => book.asks(), // joining the ask side
            }
        };
        let visible_volume_at_price: Decimal = levels
            .iter()
            .filter(|level| match order.side {
                Side::Buy => level.price >= limit_price,
                Side::Sell => level.price <= limit_price,
            })
            .map(|level| level.quantity)
            .sum();

        let resting = RestingOrder {
            order_id: order.id,
            order: order.clone(),
            remaining_quantity: order.quantity - order.filled_quantity,
            external_ahead_remaining: visible_volume_at_price * self.queue_position_factor,
            queue_revision: book.queue_revision(order.side),
        };
        self.resting_orders
            .entry((order.venue, order.symbol.clone()))
            .or_default()
            .push(resting);
    }

    /// Submits a Stop or StopLimit `OrderIntent`. The order does not rest
    /// in the order book -- it waits as a pending trigger until a
    /// `TradeEvent` at or through `intent.stop_price` is observed (via
    /// `on_trade_event`), at which point it converts to a Market order
    /// (`Stop`) or is submitted as a Limit order (`StopLimit`), per design
    /// spec §7.4.
    pub fn submit_stop_order(
        &mut self,
        intent: &OrderIntent,
        now: DateTime<Utc>,
    ) -> Result<Order, ApexesError> {
        self.execution.validate_intent(intent)?;
        self.advance_depth_time(now);
        self.require_depth(intent, now)?;
        if intent.order_type != OrderType::Stop && intent.order_type != OrderType::StopLimit {
            return Err(ApexesError::OrderRejected {
                reason: format!(
                    "submit_stop_order called with non-Stop/StopLimit OrderType: {:?}",
                    intent.order_type
                ),
            });
        }
        let stop_price = intent
            .stop_price
            .ok_or_else(|| ApexesError::OrderRejected {
                reason: "Stop/StopLimit order requires a stop_price".to_string(),
            })?;
        if stop_price <= Decimal::ZERO {
            return Err(ApexesError::OrderRejected {
                reason: "Stop price must be positive".into(),
            });
        }
        if intent.order_type == OrderType::StopLimit
            && intent.price.is_none_or(|price| price <= Decimal::ZERO)
        {
            return Err(ApexesError::OrderRejected {
                reason: "StopLimit order requires a positive limit price".to_string(),
            });
        }
        if intent.quantity <= Decimal::ZERO {
            return Err(ApexesError::OrderRejected {
                reason: format!(
                    "submit_stop_order requires a positive quantity, got {}",
                    intent.quantity
                ),
            });
        }

        let order_id = self.ids.order();
        let order = Order {
            reduce_only: false,
            id: order_id,
            exchange_order_id: None,
            symbol: intent.symbol.clone(),
            venue: intent.venue,
            asset_class: intent.asset_class,
            side: intent.side,
            order_type: intent.order_type,
            quantity: intent.quantity,
            price: intent.price,
            stop_price: Some(stop_price),
            leverage: intent.leverage,
            margin_mode: intent.margin_mode,
            filled_quantity: Decimal::ZERO,
            status: OrderStatus::New,
            created_at: now,
            updated_at: now,
        };

        self.pending_triggers
            .entry((intent.venue, intent.symbol.clone()))
            .or_default()
            .push(PendingTrigger {
                order_id,
                intent: intent.clone(),
                stop_price,
                created_at: now,
                original_order: order.clone(),
            });

        Ok(order)
    }

    /// Local matching admission diagnostics, not source coverage evidence.
    pub fn trade_print_admission_report(&self) -> TradePrintAdmissionReport {
        self.print_admission.report()
    }

    /// Processes a real executed `TradeEvent`: triggers any pending
    /// Stop/StopLimit orders at `trade.symbol` whose stop price was
    /// crossed, then fills any eligible resting limit orders. A resting
    /// Buy limit order is triggered by trades at or below its limit
    /// price; a resting Sell limit order is triggered by trades at or
    /// above its limit price.
    /// A single trade budget covers both estimated external queue depletion
    /// and fills in price-time priority, on the eligible maker side. Returns
    /// `(OrderId, Vec<Fill>)` for every order that received a fill from
    /// this trade -- including triggered Stop orders (whose Market-order
    /// fills are keyed by the ORIGINAL Stop order's ID) -- and fully
    /// filled resting orders are removed from `resting_orders`.
    pub fn on_trade_event(
        &mut self,
        trade: &apexes_core::TradeEvent,
        now: DateTime<Utc>,
    ) -> Vec<(OrderId, Vec<Fill>)> {
        self.on_trade_event_checked(trade, now, None)
    }

    pub(crate) fn on_trade_event_checked(
        &mut self,
        trade: &apexes_core::TradeEvent,
        now: DateTime<Utc>,
        mut check: Option<&mut apexes_strategy::order_executor::SimulatedRestingCheck<'_>>,
    ) -> Vec<(OrderId, Vec<Fill>)> {
        self.trigger_terminals.clear();
        // Stop-market orders execute first. Existing maker orders then
        // receive the print's budget. Newly triggered stop-limits execute
        // against causal opposite-side depth only after that maker pass;
        // their remainder cannot receive the print that triggered them.
        self.advance_time(now);
        if !self
            .print_admission
            .admit(trade, now, self.event_time.unwrap_or(now))
        {
            return Vec::new();
        }
        let key = (trade.venue, trade.symbol.clone());
        if self
            .trade_references
            .get(&key)
            .is_none_or(|(at, _)| trade.timestamp >= *at)
        {
            self.trade_references
                .insert(key, (trade.timestamp, trade.price));
        }
        if !self.depth_available(trade.venue, &trade.symbol, now) {
            return Vec::new();
        }
        let trigger_result = self.check_pending_triggers(trade, now, &mut check);

        let mut results = trigger_result.stop_fills;
        if let Some(orders) = self
            .resting_orders
            .get_mut(&(trade.venue, trade.symbol.clone()))
            && !orders.is_empty()
        {
            results.extend(Self::fill_resting_orders(
                orders,
                trade,
                now,
                &self.cost_model,
                &mut self.ids,
                &mut check,
            ));
        }

        for (trigger, limit_intent) in trigger_result.stop_limit_conversions {
            let original_order_id = trigger.order_id;
            let result = self
                .prepare_limit_order(&limit_intent, now)
                .and_then(|mut order| {
                    order.id = original_order_id;
                    self.execute_prepared_limit_checked(order, now, &mut check)
                });
            match result {
                Ok((_order, fills)) => {
                    if !fills.is_empty() {
                        results.push((original_order_id, fills));
                    }
                }
                Err(error) => {
                    tracing::warn!(
                        symbol = %trade.symbol,
                        order_id = ?original_order_id,
                        ?error,
                        "StopLimit order triggered but failed to execute as a Limit order"
                    );
                    self.record_trigger_terminal(
                        trigger.original_order,
                        Decimal::ZERO,
                        now,
                        TriggerTerminalReason::ConversionRejected,
                    );
                }
            }
        }

        results
    }

    /// Consume the explicit terminal evidence from the current trade.
    pub(crate) fn take_trigger_terminals(&mut self) -> Vec<SimulatedTriggerTerminal> {
        std::mem::take(&mut self.trigger_terminals)
    }

    fn record_trigger_terminal(
        &mut self,
        mut order: Order,
        filled_quantity: Decimal,
        now: DateTime<Utc>,
        reason: TriggerTerminalReason,
    ) {
        order.filled_quantity = filled_quantity;
        order.updated_at = now;
        order.status = match reason {
            TriggerTerminalReason::IocRemainderExpired => OrderStatus::Cancelled,
            TriggerTerminalReason::ConversionRejected => OrderStatus::Rejected,
        };
        self.trigger_terminals
            .push(SimulatedTriggerTerminal { order, reason });
    }

    /// Checks every pending Stop/StopLimit trigger at `trade.symbol`
    /// against `trade.price`: a Buy stop triggers when price rises to or
    /// through `stop_price`; a Sell stop triggers when price falls to or
    /// through `stop_price`. Triggered orders are removed from
    /// `pending_triggers`. A triggered `Stop` is immediately submitted as
    /// a Market order (filled synchronously via `submit_market_order`'s
    /// book-walk logic against the CURRENT order book state) and its
    /// fills are returned as `(original OrderId, Vec<Fill>)` pairs so
    /// `on_trade_event` can merge them into its own results -- they flow
    /// through the exact same downstream mechanism as resting-order
    /// fills (ledger, equity curve, `BacktestReport.trades`). A triggered
    /// `StopLimit` is returned as an `(PendingTrigger, Limit OrderIntent)` pair
    /// (the original order's ID alongside the converted intent) for the
    /// caller to execute against causal depth AFTER the current maker
    /// pass. Only its unfilled remainder joins the queue; the trigger
    /// print itself cannot also supply a maker fill.
    ///
    /// Returns a `TriggerCheckResult`: triggered-Stop
    /// fills keyed by the ORIGINAL `OrderId` `submit_stop_order` returned,
    /// and triggered-StopLimit conversions awaiting submission.
    fn check_pending_triggers(
        &mut self,
        trade: &apexes_core::TradeEvent,
        now: DateTime<Utc>,
        check: &mut Option<&mut apexes_strategy::order_executor::SimulatedRestingCheck<'_>>,
    ) -> TriggerCheckResult {
        let Some(pending) = self
            .pending_triggers
            .get_mut(&(trade.venue, trade.symbol.clone()))
        else {
            return TriggerCheckResult::empty();
        };
        if pending.is_empty() {
            return TriggerCheckResult::empty();
        }

        let mut still_pending = Vec::new();
        let mut triggered = Vec::new();

        for trigger in pending.drain(..) {
            let is_triggered = match trigger.intent.side {
                Side::Buy => trade.price >= trigger.stop_price,
                Side::Sell => trade.price <= trigger.stop_price,
            };
            if is_triggered && trade.timestamp >= trigger.created_at {
                triggered.push(trigger);
            } else {
                still_pending.push(trigger);
            }
        }
        *pending = still_pending;

        let mut stop_fills = Vec::new();
        let mut stop_limit_conversions = Vec::new();
        for trigger in triggered {
            match trigger.intent.order_type {
                OrderType::Stop => {
                    let mut market_intent = trigger.intent.clone();
                    market_intent.order_type = OrderType::Market;
                    let result = if let Some(check) = check.as_deref_mut() {
                        let mut guard = |_: Option<apexes_strategy::ParentOrderId>,
                                         _: &OrderIntent,
                                         fills: &[Fill]| {
                            check(trigger.order_id, fills, true)
                        };
                        self.submit_market_inner(
                            &market_intent,
                            now,
                            false,
                            Some((trigger.order_id, None, &mut guard)),
                        )
                    } else {
                        self.submit_market_order(&market_intent, now)
                    };
                    match result {
                        Ok((order, mut fills)) if !fills.is_empty() => {
                            if order.status == OrderStatus::Cancelled {
                                self.record_trigger_terminal(
                                    trigger.original_order.clone(),
                                    order.filled_quantity,
                                    now,
                                    TriggerTerminalReason::IocRemainderExpired,
                                );
                            }
                            tracing::info!(
                                symbol = %trade.symbol,
                                order_id = ?trigger.order_id,
                                "Stop order triggered and converted to Market order"
                            );
                            // Key the fills by the ORIGINAL Stop order's ID
                            // (not the throwaway Market order's freshly-minted
                            // ID), so the runner's `open_orders` bookkeeping
                            // and `BacktestReport.trades` attribute them to
                            // the order the strategy actually placed.
                            for fill in &mut fills {
                                fill.order_id = trigger.order_id;
                            }
                            stop_fills.push((trigger.order_id, fills));
                        }
                        Ok((order, _)) => {
                            if order.status == OrderStatus::Cancelled {
                                self.record_trigger_terminal(
                                    trigger.original_order.clone(),
                                    order.filled_quantity,
                                    now,
                                    TriggerTerminalReason::IocRemainderExpired,
                                );
                            }
                            tracing::warn!(
                                symbol = %trade.symbol,
                                order_id = ?trigger.order_id,
                                "Stop order triggered but produced no fills (no visible liquidity)"
                            );
                        }
                        Err(error) => {
                            tracing::warn!(
                                symbol = %trade.symbol,
                                order_id = ?trigger.order_id,
                                ?error,
                                "Stop order triggered but failed to submit as a Market order"
                            );
                            self.record_trigger_terminal(
                                trigger.original_order,
                                Decimal::ZERO,
                                now,
                                TriggerTerminalReason::ConversionRejected,
                            );
                        }
                    }
                }
                OrderType::StopLimit => {
                    // submit_limit_order rejects non-Limit order types, so
                    // convert the intent to Limit (same pattern as the
                    // Stop -> Market arm above) and defer submission to
                    // the caller -- see this method's doc comment.
                    let mut limit_intent = trigger.intent.clone();
                    limit_intent.order_type = OrderType::Limit;
                    stop_limit_conversions.push((trigger, limit_intent));
                }
                _ => unreachable!(
                    "PendingTrigger only ever holds Stop/StopLimit intents, enforced by submit_stop_order"
                ),
            }
        }
        TriggerCheckResult {
            stop_fills,
            stop_limit_conversions,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cost_model::FlatFeeSchedule;
    use apexes_core::{AssetClass, Venue};
    use rust_decimal_macros::dec;

    fn level(price: Decimal, quantity: Decimal) -> PriceLevel {
        PriceLevel { price, quantity }
    }

    #[test]
    fn small_order_fills_entirely_at_top_of_book() {
        let levels = vec![level(dec!(100), dec!(5)), level(dec!(101), dec!(5))];
        let result = walk_book(&levels, dec!(2)).unwrap();

        assert_eq!(result.filled_quantity, dec!(2));
        assert_eq!(result.avg_price, dec!(100));
        assert_eq!(result.notional, dec!(200));
    }

    #[test]
    fn large_order_walks_multiple_levels_and_computes_vwap() {
        let levels = vec![level(dec!(100), dec!(2)), level(dec!(101), dec!(3))];
        let result = walk_book(&levels, dec!(4)).unwrap();

        // 2 @ 100 + 2 @ 101 = 200 + 202 = 402, / 4 = 100.5
        assert_eq!(result.filled_quantity, dec!(4));
        assert_eq!(result.notional, dec!(402));
        assert_eq!(result.avg_price, dec!(100.5));
    }

    #[test]
    fn order_larger_than_total_depth_produces_partial_fill() {
        let levels = vec![level(dec!(100), dec!(2)), level(dec!(101), dec!(3))];
        let result = walk_book(&levels, dec!(10)).unwrap();

        // Total depth is only 5.
        assert_eq!(result.filled_quantity, dec!(5));
        assert_eq!(result.notional, dec!(200) + dec!(303)); // 2*100 + 3*101
    }

    #[test]
    fn empty_levels_returns_none() {
        let result = walk_book(&[], dec!(1));
        assert!(result.is_none());
    }

    #[test]
    fn zero_quantity_returns_none() {
        let levels = vec![level(dec!(100), dec!(5))];
        let result = walk_book(&levels, dec!(0));
        assert!(result.is_none());
    }

    #[test]
    fn negative_quantity_returns_none() {
        let levels = vec![level(dec!(100), dec!(5))];
        let result = walk_book(&levels, dec!(-1));
        assert!(result.is_none());
    }

    fn no_fee_engine() -> MatchingEngine {
        MatchingEngine::new(
            CostModel {
                fee_schedule: Box::new(FlatFeeSchedule {
                    maker_bps: dec!(0),
                    taker_bps: dec!(0),
                }),
                funding_rate_bps: None,
            },
            dec!(0.5),
        )
    }

    fn snapshot(symbol: &str, bids: Vec<PriceLevel>, asks: Vec<PriceLevel>) -> DepthUpdate {
        DepthUpdate {
            source: None,
            asset_class: None,
            symbol: symbol.to_string(),
            venue: Venue::Binance,
            bids,
            asks,
            sequence: Some(1),
            source_range: None,
            is_snapshot: true,
            timestamp: Utc::now(),
        }
    }

    fn buy_intent(symbol: &str, quantity: Decimal) -> OrderIntent {
        OrderIntent {
            reduce_only: false,
            symbol: symbol.to_string(),
            venue: Venue::Binance,
            asset_class: AssetClass::Spot,
            side: Side::Buy,
            order_type: OrderType::Market,
            quantity,
            price: None,
            stop_price: None,
            execution_algo: None,
            routing: apexes_strategy::OrderRouting::Fixed,
            leverage: None,
            margin_mode: None,
        }
    }

    fn bounded_policy() -> crate::SimulatedExecution {
        crate::SimulatedExecution::BoundedSpotIoc {
            rules: std::collections::BTreeMap::from([(
                "BTCUSDT".into(),
                apexes_core::SymbolRules {
                    quantity_step: dec!(0.1),
                    min_quantity: dec!(0.1),
                    max_quantity: dec!(100),
                    price_tick: dec!(0.1),
                    min_notional: dec!(5),
                },
            )]),
            max_reference_age_ms: 1000,
        }
    }

    #[test]
    fn bounded_ioc_walks_only_eligible_depth_and_charges_taker_fees() {
        let mut engine = MatchingEngine::new(
            CostModel {
                fee_schedule: Box::new(FlatFeeSchedule {
                    maker_bps: dec!(5),
                    taker_bps: dec!(10),
                }),
                funding_rate_bps: None,
            },
            dec!(0),
        )
        .with_execution(bounded_policy());
        let depth = snapshot(
            "BTCUSDT",
            vec![],
            vec![
                level(dec!(99.9), dec!(1)),
                level(dec!(100), dec!(1)),
                level(dec!(100.1), dec!(5)),
            ],
        );
        let at = depth.timestamp;
        engine.on_depth_update(&depth);
        engine.on_trade_event(
            &apexes_core::TradeEvent {
                symbol: "BTCUSDT".into(),
                venue: Venue::Binance,
                price: dec!(100.09),
                quantity: dec!(1),
                side: Some(Side::Buy),
                trade_id: None,
                timestamp: at,
            },
            at,
        );
        let intent = buy_intent("BTCUSDT", dec!(3.05));
        let (order, fills) = engine.submit_market_order(&intent, at).unwrap();
        assert_eq!(order.price, Some(dec!(100)));
        assert_eq!(order.quantity, dec!(3));
        assert_eq!(order.filled_quantity, dec!(2));
        assert_eq!(order.status, OrderStatus::Cancelled);
        assert_eq!(fills.len(), 2);
        assert!(fills.iter().all(|f| f.price <= dec!(100)));
        assert_eq!(fills.iter().map(|f| f.fee).sum::<Decimal>(), dec!(0.1999));
        assert!(!engine.is_working(order.id));
        assert!(engine.submit_market_child(&intent, at).is_err());
        let (empty, fills) = engine
            .submit_market_order(&buy_intent("BTCUSDT", dec!(1)), at)
            .unwrap();
        assert_eq!(empty.status, OrderStatus::Cancelled);
        assert!(fills.is_empty());
        // The above-cap level was never consumed.
        engine.on_trade_event(
            &apexes_core::TradeEvent {
                symbol: "BTCUSDT".into(),
                venue: Venue::Binance,
                price: dec!(100.1),
                quantity: dec!(1),
                side: None,
                trade_id: None,
                timestamp: at,
            },
            at,
        );
        let (full, fills) = engine
            .submit_market_child(&buy_intent("BTCUSDT", dec!(1)), at)
            .unwrap();
        assert_eq!(full.status, OrderStatus::Filled);
        assert_eq!(fills[0].price, dec!(100.1));
    }

    #[test]
    fn bounded_ioc_refuses_missing_stale_future_and_wrong_venue_reference() {
        let mut engine = no_fee_engine().with_execution(bounded_policy());
        let depth = snapshot("BTCUSDT", vec![], vec![level(dec!(99), dec!(2))]);
        let at = depth.timestamp;
        engine.on_depth_update(&depth);
        let intent = buy_intent("BTCUSDT", dec!(1));
        assert!(engine.submit_market_order(&intent, at).is_err());
        let mut trade = apexes_core::TradeEvent {
            symbol: "BTCUSDT".into(),
            venue: Venue::Okx,
            price: dec!(100),
            quantity: dec!(1),
            side: None,
            trade_id: None,
            timestamp: at,
        };
        engine.on_trade_event(&trade, at);
        assert!(engine.submit_market_order(&intent, at).is_err());
        trade.venue = Venue::Binance;
        engine.on_trade_event(&trade, at);
        assert!(
            engine
                .submit_market_order(&intent, at - chrono::Duration::milliseconds(1))
                .is_err()
        );
        assert!(
            engine
                .submit_market_order(&intent, at + chrono::Duration::milliseconds(1001))
                .is_err()
        );
        assert!(
            engine
                .submit_market_order(&buy_intent("BTCUSDT", dec!(0.01)), at)
                .is_err()
        );
        assert_eq!(
            engine
                .submit_market_order(&intent, at)
                .unwrap()
                .0
                .filled_quantity,
            dec!(1)
        );
    }

    #[test]
    fn consecutive_markets_share_depth_and_only_updated_levels_replenish() {
        let mut engine = no_fee_engine();
        let mut depth = snapshot(
            "BTCUSDT",
            vec![level(dec!(99), dec!(5))],
            vec![level(dec!(101), dec!(2)), level(dec!(102), dec!(1))],
        );
        let at = depth.timestamp;
        engine.on_depth_update(&depth);
        let intent = buy_intent("BTCUSDT", dec!(2));
        let (_, first) = engine.submit_market_order(&intent, at).unwrap();
        assert_eq!(first[0].price, dec!(101));
        let (partial, second) = engine.submit_market_order(&intent, at).unwrap();
        assert_eq!(second[0].price, dec!(102));
        assert_eq!(partial.filled_quantity, dec!(1));
        assert_eq!(partial.status, OrderStatus::Cancelled);
        engine.on_depth_update(&depth); // identical snapshot is not replenishment
        assert!(
            engine
                .submit_market_order(&intent, at)
                .unwrap()
                .1
                .is_empty()
        );
        depth.is_snapshot = false;
        depth.sequence = Some(2);
        depth.timestamp += chrono::Duration::milliseconds(1);
        depth.asks = vec![level(dec!(102), dec!(3))];
        depth.bids.clear();
        engine.on_depth_update(&depth);
        let (_, third) = engine
            .submit_market_order(&intent, depth.timestamp)
            .unwrap();
        assert_eq!(third.len(), 1);
        assert_eq!(third[0].price, dec!(102));
        assert_eq!(third[0].quantity, dec!(2));
        // Duplicate delta cannot restore consumed volume.
        engine.on_depth_update(&depth);
        assert_eq!(
            engine
                .submit_market_order(&intent, depth.timestamp)
                .unwrap()
                .0
                .filled_quantity,
            dec!(1)
        );
    }

    #[test]
    fn future_and_other_venue_depth_cannot_fill_order() {
        let mut engine = no_fee_engine();
        let mut depth = snapshot("BTCUSDT", vec![], vec![level(dec!(101), dec!(2))]);
        let at = depth.timestamp;
        engine.on_depth_update(&depth);
        let mut intent = buy_intent("BTCUSDT", dec!(1));
        assert!(
            engine
                .submit_market_order(&intent, at - chrono::Duration::milliseconds(1))
                .unwrap()
                .1
                .is_empty()
        );
        intent.venue = Venue::Okx;
        assert!(
            engine
                .submit_market_order(&intent, at)
                .unwrap()
                .1
                .is_empty()
        );
        depth.venue = Venue::Okx;
        depth.asks = vec![level(dec!(103), dec!(1))];
        engine.on_depth_update(&depth);
        assert_eq!(
            engine.submit_market_order(&intent, at).unwrap().1[0].price,
            dec!(103)
        );
        intent.venue = Venue::Binance;
        assert_eq!(
            engine.submit_market_order(&intent, at).unwrap().1[0].price,
            dec!(101)
        );
    }

    #[test]
    fn market_buy_fills_entirely_at_single_level() {
        let mut engine = no_fee_engine();
        engine.on_depth_update(&snapshot(
            "BTCUSDT",
            vec![],
            vec![PriceLevel {
                price: dec!(65000),
                quantity: dec!(5),
            }],
        ));

        let (order, fills) = engine
            .submit_market_order(&buy_intent("BTCUSDT", dec!(2)), Utc::now())
            .unwrap();

        assert_eq!(fills.len(), 1);
        assert_eq!(fills[0].price, dec!(65000));
        assert_eq!(fills[0].quantity, dec!(2));
        assert_eq!(order.status, OrderStatus::Filled);
        assert_eq!(order.filled_quantity, dec!(2));
    }

    #[test]
    fn market_buy_walks_multiple_levels_for_vwap() {
        let mut engine = no_fee_engine();
        engine.on_depth_update(&snapshot(
            "BTCUSDT",
            vec![],
            vec![
                PriceLevel {
                    price: dec!(65000),
                    quantity: dec!(1),
                },
                PriceLevel {
                    price: dec!(65010),
                    quantity: dec!(1),
                },
            ],
        ));

        let (order, fills) = engine
            .submit_market_order(&buy_intent("BTCUSDT", dec!(1.5)), Utc::now())
            .unwrap();

        assert_eq!(fills.len(), 2);
        assert_eq!(fills[0].price, dec!(65000));
        assert_eq!(fills[0].quantity, dec!(1));
        assert_eq!(fills[1].price, dec!(65010));
        assert_eq!(fills[1].quantity, dec!(0.5));
        assert_eq!(order.status, OrderStatus::Filled);
    }

    #[test]
    fn market_buy_partially_fills_when_depth_insufficient() {
        let mut engine = no_fee_engine();
        engine.on_depth_update(&snapshot(
            "BTCUSDT",
            vec![],
            vec![PriceLevel {
                price: dec!(65000),
                quantity: dec!(1),
            }],
        ));

        let (order, fills) = engine
            .submit_market_order(&buy_intent("BTCUSDT", dec!(5)), Utc::now())
            .unwrap();

        assert_eq!(fills.len(), 1);
        assert_eq!(fills[0].quantity, dec!(1));
        assert_eq!(order.status, OrderStatus::Cancelled);
        assert_eq!(order.filled_quantity, dec!(1));
    }

    #[test]
    fn market_buy_with_no_liquidity_expires() {
        let mut engine = no_fee_engine();
        // No depth update at all -- empty book.
        let (order, fills) = engine
            .submit_market_order(&buy_intent("BTCUSDT", dec!(1)), Utc::now())
            .unwrap();

        assert!(fills.is_empty());
        assert_eq!(order.status, OrderStatus::Cancelled);
        assert_eq!(order.filled_quantity, dec!(0));
    }

    #[test]
    fn market_sell_consumes_bid_side() {
        let mut engine = no_fee_engine();
        engine.on_depth_update(&snapshot(
            "BTCUSDT",
            vec![PriceLevel {
                price: dec!(64990),
                quantity: dec!(3),
            }],
            vec![],
        ));

        let intent = OrderIntent {
            reduce_only: false,
            symbol: "BTCUSDT".to_string(),
            venue: Venue::Binance,
            asset_class: AssetClass::Spot,
            side: Side::Sell,
            order_type: OrderType::Market,
            quantity: dec!(1),
            price: None,
            stop_price: None,
            execution_algo: None,
            routing: apexes_strategy::OrderRouting::Fixed,
            leverage: None,
            margin_mode: None,
        };
        let (order, fills) = engine.submit_market_order(&intent, Utc::now()).unwrap();

        assert_eq!(fills[0].price, dec!(64990));
        assert_eq!(order.status, OrderStatus::Filled);
    }

    #[test]
    fn submit_market_order_rejects_non_market_intent() {
        let mut engine = no_fee_engine();
        let mut intent = buy_intent("BTCUSDT", dec!(1));
        intent.order_type = OrderType::Limit;
        intent.price = Some(dec!(65000));

        let result = engine.submit_market_order(&intent, Utc::now());

        assert!(matches!(result, Err(ApexesError::OrderRejected { .. })));
    }

    #[test]
    fn fees_are_applied_using_taker_rate() {
        let mut engine = MatchingEngine::new(
            CostModel {
                fee_schedule: Box::new(FlatFeeSchedule {
                    maker_bps: dec!(0),
                    taker_bps: dec!(10), // 0.10%
                }),
                funding_rate_bps: None,
            },
            dec!(0.5),
        );
        engine.on_depth_update(&snapshot(
            "BTCUSDT",
            vec![],
            vec![PriceLevel {
                price: dec!(65000),
                quantity: dec!(1),
            }],
        ));

        let (_order, fills) = engine
            .submit_market_order(&buy_intent("BTCUSDT", dec!(1)), Utc::now())
            .unwrap();

        // notional = 65000, fee = 65000 * 0.10% = 65
        assert_eq!(fills[0].fee, dec!(65));
    }

    fn trade_event(symbol: &str, price: Decimal, quantity: Decimal) -> apexes_core::TradeEvent {
        apexes_core::TradeEvent {
            symbol: symbol.to_string(),
            venue: Venue::Binance,
            price,
            quantity,
            side: None,
            trade_id: None,
            timestamp: Utc::now(),
        }
    }

    #[test]
    fn submit_limit_order_rests_without_immediate_fill() {
        let mut engine = no_fee_engine();
        let intent = OrderIntent {
            reduce_only: false,
            symbol: "BTCUSDT".to_string(),
            venue: Venue::Binance,
            asset_class: AssetClass::Spot,
            side: Side::Buy,
            order_type: OrderType::Limit,
            quantity: dec!(1),
            price: Some(dec!(64000)),
            stop_price: None,
            execution_algo: None,
            routing: apexes_strategy::OrderRouting::Fixed,
            leverage: None,
            margin_mode: None,
        };

        let order = engine.submit_limit_order(&intent, Utc::now()).unwrap();

        assert_eq!(order.status, OrderStatus::New);
        assert_eq!(order.filled_quantity, dec!(0));
    }

    #[test]
    fn resting_limit_order_fills_immediately_when_optimistic_and_trade_triggers() {
        // queue_position_factor = 0.0 -> always eligible once triggered (empty book at submission means 0 required anyway).
        let mut engine = MatchingEngine::new(
            CostModel {
                fee_schedule: Box::new(FlatFeeSchedule {
                    maker_bps: dec!(0),
                    taker_bps: dec!(0),
                }),
                funding_rate_bps: None,
            },
            dec!(0.0),
        );

        let intent = OrderIntent {
            reduce_only: false,
            symbol: "BTCUSDT".to_string(),
            venue: Venue::Binance,
            asset_class: AssetClass::Spot,
            side: Side::Buy,
            order_type: OrderType::Limit,
            quantity: dec!(1),
            price: Some(dec!(65000)),
            stop_price: None,
            execution_algo: None,
            routing: apexes_strategy::OrderRouting::Fixed,
            leverage: None,
            margin_mode: None,
        };
        let order = engine.submit_limit_order(&intent, Utc::now()).unwrap();

        // A real trade executes at/below our limit price.
        let results =
            engine.on_trade_event(&trade_event("BTCUSDT", dec!(64900), dec!(2)), Utc::now());

        assert_eq!(results.len(), 1);
        let (order_id, fills) = &results[0];
        assert_eq!(*order_id, order.id);
        assert_eq!(fills[0].quantity, dec!(1));
        assert_eq!(fills[0].price, dec!(65000)); // fills at OUR limit price, not the trade's price
    }

    #[test]
    fn resting_limit_order_does_not_fill_when_trade_price_not_triggered() {
        let mut engine = MatchingEngine::new(
            CostModel {
                fee_schedule: Box::new(FlatFeeSchedule {
                    maker_bps: dec!(0),
                    taker_bps: dec!(0),
                }),
                funding_rate_bps: None,
            },
            dec!(0.0),
        );

        let intent = OrderIntent {
            reduce_only: false,
            symbol: "BTCUSDT".to_string(),
            venue: Venue::Binance,
            asset_class: AssetClass::Spot,
            side: Side::Buy,
            order_type: OrderType::Limit,
            quantity: dec!(1),
            price: Some(dec!(64000)), // limit below market
            stop_price: None,
            execution_algo: None,
            routing: apexes_strategy::OrderRouting::Fixed,
            leverage: None,
            margin_mode: None,
        };
        engine.submit_limit_order(&intent, Utc::now()).unwrap();

        // Trade executes above our limit price: not triggered.
        let results =
            engine.on_trade_event(&trade_event("BTCUSDT", dec!(65000), dec!(5)), Utc::now());

        assert!(results.is_empty());
    }

    #[test]
    fn pessimistic_queue_position_factor_requires_volume_to_trade_through_first() {
        // queue_position_factor = 1.0 -> must wait for ALL visible volume
        // ahead (at submission time) to trade through before our order fills.
        let mut engine = MatchingEngine::new(
            CostModel {
                fee_schedule: Box::new(FlatFeeSchedule {
                    maker_bps: dec!(0),
                    taker_bps: dec!(0),
                }),
                funding_rate_bps: None,
            },
            dec!(1.0),
        );

        // Pre-existing bid volume at our intended limit price before we submit (we're joining the bid side).
        engine.on_depth_update(&snapshot(
            "BTCUSDT",
            vec![PriceLevel {
                price: dec!(65000),
                quantity: dec!(10),
            }],
            vec![],
        ));

        let intent = OrderIntent {
            reduce_only: false,
            symbol: "BTCUSDT".to_string(),
            venue: Venue::Binance,
            asset_class: AssetClass::Spot,
            side: Side::Buy,
            order_type: OrderType::Limit,
            quantity: dec!(1),
            price: Some(dec!(65000)),
            stop_price: None,
            execution_algo: None,
            routing: apexes_strategy::OrderRouting::Fixed,
            leverage: None,
            margin_mode: None,
        };
        engine.submit_limit_order(&intent, Utc::now()).unwrap();
        // volume_ahead_required = 10 * 1.0 = 10

        // A trade of only 5 at/below our price occurs -- not enough to clear the 10-unit threshold yet.
        let results =
            engine.on_trade_event(&trade_event("BTCUSDT", dec!(65000), dec!(5)), Utc::now());
        assert!(
            results.is_empty(),
            "should not fill until volume_ahead_required (10) is met"
        );

        // A second trade of 6 brings cumulative observed volume to 11, past the threshold of 10;
        // 1 unit past the threshold triggers our fill.
        let results =
            engine.on_trade_event(&trade_event("BTCUSDT", dec!(65000), dec!(6)), Utc::now());
        assert_eq!(results.len(), 1);
        assert_eq!(results[0].1[0].quantity, dec!(1));
    }

    #[test]
    fn resting_order_partial_fill_keeps_remainder_resting() {
        let mut engine = MatchingEngine::new(
            CostModel {
                fee_schedule: Box::new(FlatFeeSchedule {
                    maker_bps: dec!(0),
                    taker_bps: dec!(0),
                }),
                funding_rate_bps: None,
            },
            dec!(0.0),
        );

        let intent = OrderIntent {
            reduce_only: false,
            symbol: "BTCUSDT".to_string(),
            venue: Venue::Binance,
            asset_class: AssetClass::Spot,
            side: Side::Buy,
            order_type: OrderType::Limit,
            quantity: dec!(5),
            price: Some(dec!(65000)),
            stop_price: None,
            execution_algo: None,
            routing: apexes_strategy::OrderRouting::Fixed,
            leverage: None,
            margin_mode: None,
        };
        engine.submit_limit_order(&intent, Utc::now()).unwrap();

        // Only 2 units trade at/through our price -- partial fill.
        let results =
            engine.on_trade_event(&trade_event("BTCUSDT", dec!(64900), dec!(2)), Utc::now());

        assert_eq!(results.len(), 1);
        assert_eq!(results[0].1[0].quantity, dec!(2));

        // A further trade of 1 unit fills more of the remainder.
        let results =
            engine.on_trade_event(&trade_event("BTCUSDT", dec!(64900), dec!(1)), Utc::now());
        assert_eq!(results.len(), 1);
        assert_eq!(results[0].1[0].quantity, dec!(1));
    }

    #[test]
    fn maker_fee_rate_is_applied_to_resting_order_fills() {
        let mut engine = MatchingEngine::new(
            CostModel {
                fee_schedule: Box::new(FlatFeeSchedule {
                    maker_bps: dec!(5),
                    taker_bps: dec!(20),
                }),
                funding_rate_bps: None,
            },
            dec!(0.0),
        );

        let intent = OrderIntent {
            reduce_only: false,
            symbol: "BTCUSDT".to_string(),
            venue: Venue::Binance,
            asset_class: AssetClass::Spot,
            side: Side::Buy,
            order_type: OrderType::Limit,
            quantity: dec!(1),
            price: Some(dec!(65000)),
            stop_price: None,
            execution_algo: None,
            routing: apexes_strategy::OrderRouting::Fixed,
            leverage: None,
            margin_mode: None,
        };
        engine.submit_limit_order(&intent, Utc::now()).unwrap();

        let results =
            engine.on_trade_event(&trade_event("BTCUSDT", dec!(65000), dec!(1)), Utc::now());

        // notional = 65000 * 1 = 65000, fee = 65000 * 0.05% (5 bps) = 32.5
        assert_eq!(results[0].1[0].fee, dec!(32.5));
    }

    #[test]
    fn trade_event_for_different_symbol_does_not_affect_resting_order() {
        let mut engine = no_fee_engine();
        let intent = OrderIntent {
            reduce_only: false,
            symbol: "BTCUSDT".to_string(),
            venue: Venue::Binance,
            asset_class: AssetClass::Spot,
            side: Side::Buy,
            order_type: OrderType::Limit,
            quantity: dec!(1),
            price: Some(dec!(65000)),
            stop_price: None,
            execution_algo: None,
            routing: apexes_strategy::OrderRouting::Fixed,
            leverage: None,
            margin_mode: None,
        };
        engine.submit_limit_order(&intent, Utc::now()).unwrap();

        let results =
            engine.on_trade_event(&trade_event("ETHUSDT", dec!(3000), dec!(10)), Utc::now());

        assert!(results.is_empty());
    }

    #[test]
    fn submit_limit_order_rejects_non_positive_quantity() {
        let mut engine = no_fee_engine();

        for quantity in [dec!(0), dec!(-1)] {
            let intent = OrderIntent {
                reduce_only: false,
                symbol: "BTCUSDT".to_string(),
                venue: Venue::Binance,
                asset_class: AssetClass::Spot,
                side: Side::Buy,
                order_type: OrderType::Limit,
                quantity,
                price: Some(dec!(65000)),
                stop_price: None,
                execution_algo: None,
                routing: apexes_strategy::OrderRouting::Fixed,
                leverage: None,
                margin_mode: None,
            };

            let result = engine.submit_limit_order(&intent, Utc::now());

            assert!(
                matches!(result, Err(ApexesError::OrderRejected { .. })),
                "quantity {quantity} should be rejected"
            );
        }
    }

    #[test]
    fn submit_market_order_rejects_non_positive_quantity() {
        let mut engine = no_fee_engine();

        for quantity in [dec!(0), dec!(-1)] {
            let intent = OrderIntent {
                reduce_only: false,
                symbol: "BTCUSDT".to_string(),
                venue: Venue::Binance,
                asset_class: AssetClass::Spot,
                side: Side::Buy,
                order_type: OrderType::Market,
                quantity,
                price: None,
                stop_price: None,
                execution_algo: None,
                routing: apexes_strategy::OrderRouting::Fixed,
                leverage: None,
                margin_mode: None,
            };

            let result = engine.submit_market_order(&intent, Utc::now());

            assert!(
                matches!(result, Err(ApexesError::OrderRejected { .. })),
                "quantity {quantity} should be rejected"
            );
        }
    }

    #[test]
    fn submit_stop_order_rests_as_pending_trigger() {
        let mut engine = no_fee_engine();
        let intent = OrderIntent {
            reduce_only: false,
            symbol: "BTCUSDT".to_string(),
            venue: Venue::Binance,
            asset_class: AssetClass::Spot,
            side: Side::Buy,
            order_type: OrderType::Stop,
            quantity: dec!(1),
            price: None,
            stop_price: Some(dec!(66000)),
            execution_algo: None,
            routing: apexes_strategy::OrderRouting::Fixed,
            leverage: None,
            margin_mode: None,
        };

        let order = engine.submit_stop_order(&intent, Utc::now()).unwrap();

        assert_eq!(order.status, OrderStatus::New);
        assert_eq!(order.stop_price, Some(dec!(66000)));
    }

    #[test]
    fn submit_stop_order_rejects_stop_limit_without_price() {
        let mut engine = no_fee_engine();
        let intent = OrderIntent {
            reduce_only: false,
            symbol: "BTCUSDT".to_string(),
            venue: Venue::Binance,
            asset_class: AssetClass::Spot,
            side: Side::Buy,
            order_type: OrderType::StopLimit,
            quantity: dec!(1),
            price: None, // missing -- should be rejected
            stop_price: Some(dec!(66000)),
            execution_algo: None,
            routing: apexes_strategy::OrderRouting::Fixed,
            leverage: None,
            margin_mode: None,
        };

        let result = engine.submit_stop_order(&intent, Utc::now());

        assert!(matches!(result, Err(ApexesError::OrderRejected { .. })));
    }

    #[test]
    fn submit_stop_order_rejects_missing_stop_price() {
        let mut engine = no_fee_engine();
        let intent = OrderIntent {
            reduce_only: false,
            symbol: "BTCUSDT".to_string(),
            venue: Venue::Binance,
            asset_class: AssetClass::Spot,
            side: Side::Buy,
            order_type: OrderType::Stop,
            quantity: dec!(1),
            price: None,
            stop_price: None,
            execution_algo: None,
            routing: apexes_strategy::OrderRouting::Fixed,
            leverage: None,
            margin_mode: None,
        };

        let result = engine.submit_stop_order(&intent, Utc::now());

        assert!(matches!(result, Err(ApexesError::OrderRejected { .. })));
    }

    #[test]
    fn submit_stop_order_rejects_non_stop_intent() {
        let mut engine = no_fee_engine();
        let intent = buy_intent("BTCUSDT", dec!(1)); // OrderType::Market

        let result = engine.submit_stop_order(&intent, Utc::now());

        assert!(matches!(result, Err(ApexesError::OrderRejected { .. })));
    }

    #[test]
    fn submit_stop_order_rejects_non_positive_quantity() {
        let mut engine = no_fee_engine();

        for quantity in [dec!(0), dec!(-1)] {
            let intent = OrderIntent {
                reduce_only: false,
                symbol: "BTCUSDT".to_string(),
                venue: Venue::Binance,
                asset_class: AssetClass::Spot,
                side: Side::Buy,
                order_type: OrderType::Stop,
                quantity,
                price: None,
                stop_price: Some(dec!(66000)),
                execution_algo: None,
                routing: apexes_strategy::OrderRouting::Fixed,
                leverage: None,
                margin_mode: None,
            };

            let result = engine.submit_stop_order(&intent, Utc::now());

            assert!(
                matches!(result, Err(ApexesError::OrderRejected { .. })),
                "quantity {quantity} should be rejected"
            );
        }
    }

    #[test]
    fn buy_stop_triggers_and_fills_as_market_order_when_price_rises_through_stop() {
        let mut engine = no_fee_engine();
        engine.on_depth_update(&snapshot(
            "BTCUSDT",
            vec![],
            vec![PriceLevel {
                price: dec!(66100),
                quantity: dec!(5),
            }],
        ));

        let intent = OrderIntent {
            reduce_only: false,
            symbol: "BTCUSDT".to_string(),
            venue: Venue::Binance,
            asset_class: AssetClass::Spot,
            side: Side::Buy,
            order_type: OrderType::Stop,
            quantity: dec!(1),
            price: None,
            stop_price: Some(dec!(66000)),
            execution_algo: None,
            routing: apexes_strategy::OrderRouting::Fixed,
            leverage: None,
            margin_mode: None,
        };
        let order = engine.submit_stop_order(&intent, Utc::now()).unwrap();

        // A trade at/above the stop price triggers it; the resulting
        // Market-order fill MUST be returned through on_trade_event's
        // results (keyed by the ORIGINAL Stop order's ID) so the runner's
        // ledger/equity/trades bookkeeping actually observes it --
        // regression guard for the final-review finding that these fills
        // were previously computed and then silently discarded.
        let results =
            engine.on_trade_event(&trade_event("BTCUSDT", dec!(66050), dec!(1)), Utc::now());

        assert_eq!(results.len(), 1);
        let (result_order_id, fills) = &results[0];
        assert_eq!(*result_order_id, order.id);
        assert_eq!(fills.len(), 1);
        assert_eq!(fills[0].quantity, dec!(1));
        assert_eq!(fills[0].price, dec!(66100)); // walked the ask level
        assert_eq!(fills[0].side, Side::Buy);

        // The ask level's 5 quantity should also have been consumed by
        // the triggered Stop's market fill (reduced by 1, to 4).
        let (_order, fills) = engine
            .submit_market_order(
                &OrderIntent {
                    reduce_only: false,
                    symbol: "BTCUSDT".to_string(),
                    venue: Venue::Binance,
                    asset_class: AssetClass::Spot,
                    side: Side::Buy,
                    order_type: OrderType::Market,
                    quantity: dec!(4),
                    price: None,
                    stop_price: None,
                    execution_algo: None,
                    routing: apexes_strategy::OrderRouting::Fixed,
                    leverage: None,
                    margin_mode: None,
                },
                Utc::now(),
            )
            .unwrap();
        assert_eq!(fills[0].quantity, dec!(4)); // exactly the remaining depth after the triggered Stop consumed 1
    }

    #[test]
    fn buy_stop_does_not_trigger_when_price_stays_below_stop() {
        let mut engine = no_fee_engine();
        let intent = OrderIntent {
            reduce_only: false,
            symbol: "BTCUSDT".to_string(),
            venue: Venue::Binance,
            asset_class: AssetClass::Spot,
            side: Side::Buy,
            order_type: OrderType::Stop,
            quantity: dec!(1),
            price: None,
            stop_price: Some(dec!(66000)),
            execution_algo: None,
            routing: apexes_strategy::OrderRouting::Fixed,
            leverage: None,
            margin_mode: None,
        };
        engine.submit_stop_order(&intent, Utc::now()).unwrap();

        // Trade stays below the stop price -- not triggered.
        engine.on_trade_event(&trade_event("BTCUSDT", dec!(65000), dec!(1)), Utc::now());

        // No liquidity was consumed by a phantom fill: submitting a fresh
        // market order against an untouched (empty) book should find zero fills.
        let (_order, fills) = engine
            .submit_market_order(
                &OrderIntent {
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
                    routing: apexes_strategy::OrderRouting::Fixed,
                    leverage: None,
                    margin_mode: None,
                },
                Utc::now(),
            )
            .unwrap();
        assert!(fills.is_empty());
    }

    #[test]
    fn sell_stop_triggers_when_price_falls_through_stop() {
        let mut engine = no_fee_engine();
        engine.on_depth_update(&snapshot(
            "BTCUSDT",
            vec![PriceLevel {
                price: dec!(63900),
                quantity: dec!(5),
            }],
            vec![],
        ));

        let intent = OrderIntent {
            reduce_only: false,
            symbol: "BTCUSDT".to_string(),
            venue: Venue::Binance,
            asset_class: AssetClass::Spot,
            side: Side::Sell,
            order_type: OrderType::Stop,
            quantity: dec!(1),
            price: None,
            stop_price: Some(dec!(64000)),
            execution_algo: None,
            routing: apexes_strategy::OrderRouting::Fixed,
            leverage: None,
            margin_mode: None,
        };
        let order = engine.submit_stop_order(&intent, Utc::now()).unwrap();

        // A trade at/below the stop price triggers a sell stop; the fill
        // flows back through on_trade_event's results (same regression
        // guard as the Buy-stop test above).
        let results =
            engine.on_trade_event(&trade_event("BTCUSDT", dec!(63950), dec!(1)), Utc::now());

        assert_eq!(results.len(), 1);
        let (result_order_id, fills) = &results[0];
        assert_eq!(*result_order_id, order.id);
        assert_eq!(fills.len(), 1);
        assert_eq!(fills[0].quantity, dec!(1));
        assert_eq!(fills[0].price, dec!(63900)); // walked the bid level
        assert_eq!(fills[0].side, Side::Sell);

        let (_order, fills) = engine
            .submit_market_order(
                &OrderIntent {
                    reduce_only: false,
                    symbol: "BTCUSDT".to_string(),
                    venue: Venue::Binance,
                    asset_class: AssetClass::Spot,
                    side: Side::Sell,
                    order_type: OrderType::Market,
                    quantity: dec!(4),
                    price: None,
                    stop_price: None,
                    execution_algo: None,
                    routing: apexes_strategy::OrderRouting::Fixed,
                    leverage: None,
                    margin_mode: None,
                },
                Utc::now(),
            )
            .unwrap();
        assert_eq!(fills[0].quantity, dec!(4));
    }

    #[test]
    fn stop_limit_triggers_and_rests_as_limit_order_not_immediate_fill() {
        let mut engine = no_fee_engine();
        engine.on_depth_update(&snapshot(
            "BTCUSDT",
            vec![],
            vec![PriceLevel {
                price: dec!(66100),
                quantity: dec!(5),
            }],
        ));

        let intent = OrderIntent {
            reduce_only: false,
            symbol: "BTCUSDT".to_string(),
            venue: Venue::Binance,
            asset_class: AssetClass::Spot,
            side: Side::Buy,
            order_type: OrderType::StopLimit,
            quantity: dec!(1),
            price: Some(dec!(66050)), // limit price once triggered
            stop_price: Some(dec!(66000)),
            execution_algo: None,
            routing: apexes_strategy::OrderRouting::Fixed,
            leverage: None,
            margin_mode: None,
        };
        engine.submit_stop_order(&intent, Utc::now()).unwrap();

        // Trigger: a trade at/above the stop price, but BELOW the StopLimit's
        // own limit price (66020 < 66050), so the newly-resting Buy limit
        // order (which fills on trades AT/BELOW its price) is not yet
        // triggered by this same trade.
        let results =
            engine.on_trade_event(&trade_event("BTCUSDT", dec!(66020), dec!(1)), Utc::now());
        assert!(
            results.is_empty(),
            "StopLimit becomes a resting Limit order on trigger, not an immediate fill"
        );

        // A subsequent trade at/below the limit price fills the now-resting Limit order.
        let results =
            engine.on_trade_event(&trade_event("BTCUSDT", dec!(66040), dec!(1)), Utc::now());
        assert_eq!(results.len(), 1);
        assert_eq!(results[0].1[0].price, dec!(66050)); // fills at the StopLimit's own limit price
    }
    include!("matching_engine/print_tests.rs");
}
