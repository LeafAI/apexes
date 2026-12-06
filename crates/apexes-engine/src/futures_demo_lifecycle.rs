//! In-session notification boundary for the isolated USD-M demo executor.
//! No network access, strategy order submission, recovery or resume authority.
//! Partial observations are never callbacks: wait for full terminal evidence
//! and the independently reconciled account before notifying the strategy.
use std::collections::{HashMap, HashSet};

use apexes_core::{
    AssetClass, Instrument, MarginMode, MarketEvent, Order, OrderId, OrderStatus, Side, Venue,
};
use apexes_gateway_binance::futures_demo_account::{
    dispatch::{DemoDispatchOutcome, DemoDispatchSession, DemoSessionBinding, DemoTerminalReceipt},
    settled::DemoSettledAccount,
};
use apexes_oms::store::futures_demo_order_evidence::{
    FuturesDemoDurableFill, MAX_FUTURES_DEMO_TRADES,
};
use apexes_strategy::{
    AttemptStage, FillOutcome, FillSource, InstrumentContext, IntentId, LiveTerminalStatus,
    OrderIntent, OrderOutcome, OrderOutcomeKind, OrderRouting, Strategy, StrategyContext,
    TerminalKind, TerminalOutcome,
};
use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use uuid::Uuid;

use crate::futures_demo_market::DemoMarketObservation;

const MAX_ORDERS: usize = 100_000;

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum DemoLifecycleError {
    #[error("demo strategy lifecycle stopped or not at a fresh flat startup")]
    Stopped,
    #[error("demo strategy intent is outside the exact direct contract scope")]
    Intent,
    #[error("demo strategy lifecycle requires exactly one unresolved attempt")]
    Pending,
    #[error("demo strategy terminal evidence is foreign, incomplete or duplicated")]
    Evidence,
    #[error("demo strategy terminal wallet or position does not reconcile")]
    Account,
    #[error("demo strategy market observation was stale, foreign, skipped or replaced")]
    Market,
    #[error("demo strategy decision is outside the single direct-intent boundary")]
    Decision,
    #[error("demo strategy callback worker failed; never replay this session")]
    Callback,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct Scope {
    symbol: String,
    leverage: Decimal,
    margin_mode: MarginMode,
}

impl Scope {
    fn admits(&self, intent: &OrderIntent) -> bool {
        intent.symbol == self.symbol
            && intent.leverage == Some(self.leverage)
            && intent.margin_mode == Some(self.margin_mode)
            && intent.routing == OrderRouting::Fixed
            && intent.execution_algo.is_none()
            && apexes_core::order::reduce_only_scope(
                intent.asset_class,
                intent.venue,
                &intent.symbol,
                intent.order_type,
                intent.quantity,
                intent.price,
                intent.stop_price,
            )
    }
}

#[derive(Debug, Clone)]
struct Attempt {
    id: IntentId,
    intent: OrderIntent,
    at: DateTime<Utc>,
    submitted: Option<(OrderId, Option<i64>)>,
}

struct State {
    scope: Scope,
    wallet: Decimal,
    position: Decimal,
    last_trade: Option<(i64, i64)>,
    next_intent: u64,
    delivered: HashSet<OrderId>,
    delivered_exchange: HashSet<i64>,
    pending: Option<Attempt>,
}

struct TerminalView<'a> {
    order: &'a Order,
    fills: &'a [FuturesDemoDurableFill],
    account: &'a DemoSettledAccount,
}

struct Candidate {
    wallet: Decimal,
    position: Decimal,
    last_trade: Option<(i64, i64)>,
    status: LiveTerminalStatus,
    exchange_id: i64,
}

fn add(a: Decimal, b: Decimal) -> Result<Decimal, DemoLifecycleError> {
    a.checked_add(b)
        .filter(|v| v.checked_sub(a) == Some(b) && v.checked_sub(b) == Some(a))
        .ok_or(DemoLifecycleError::Account)
}

impl State {
    fn new(scope: Scope, wallet: Decimal) -> Result<Self, DemoLifecycleError> {
        if wallet < Decimal::ZERO {
            return Err(DemoLifecycleError::Account);
        }
        Ok(Self {
            scope,
            wallet,
            position: Decimal::ZERO,
            last_trade: None,
            next_intent: 1,
            delivered: HashSet::new(),
            delivered_exchange: HashSet::new(),
            pending: None,
        })
    }

    fn begin(
        &mut self,
        intent: OrderIntent,
        at: DateTime<Utc>,
    ) -> Result<IntentId, DemoLifecycleError> {
        if self.pending.is_some() || self.delivered.len() >= MAX_ORDERS {
            return Err(DemoLifecycleError::Pending);
        }
        if !self.scope.admits(&intent) {
            return Err(DemoLifecycleError::Intent);
        }
        let opposite = (self.position > Decimal::ZERO && intent.side == Side::Sell)
            || (self.position < Decimal::ZERO && intent.side == Side::Buy);
        if (intent.reduce_only && (!opposite || intent.quantity > self.position.abs()))
            || (!intent.reduce_only && opposite)
        {
            return Err(DemoLifecycleError::Intent);
        }
        let id = IntentId(self.next_intent);
        self.next_intent = self
            .next_intent
            .checked_add(1)
            .ok_or(DemoLifecycleError::Stopped)?;
        self.pending = Some(Attempt {
            id,
            intent,
            at,
            submitted: None,
        });
        Ok(id)
    }

    fn submitted(&mut self, outcome: DemoDispatchOutcome) -> Result<(), DemoLifecycleError> {
        let (id, exchange) = match outcome {
            DemoDispatchOutcome::Acknowledged {
                order_id,
                exchange_id,
            } => {
                if exchange_id <= 0 {
                    return Err(DemoLifecycleError::Evidence);
                }
                (order_id, Some(exchange_id))
            }
            DemoDispatchOutcome::Uncertain { order_id } => (order_id, None),
        };
        let pending = self.pending.as_mut().ok_or(DemoLifecycleError::Pending)?;
        if pending.submitted.is_some()
            || id.0.is_nil()
            || self.delivered.contains(&id)
            || exchange.is_some_and(|x| self.delivered_exchange.contains(&x))
        {
            return Err(DemoLifecycleError::Evidence);
        }
        pending.submitted = Some((id, exchange));
        Ok(())
    }

    fn validate(&self, view: TerminalView<'_>) -> Result<Candidate, DemoLifecycleError> {
        use DemoLifecycleError::{Account, Evidence};
        let pending = self.pending.as_ref().ok_or(DemoLifecycleError::Pending)?;
        let (id, ack) = pending.submitted.ok_or(DemoLifecycleError::Pending)?;
        let intent = &pending.intent;
        let order = view.order;
        let exchange_id = order
            .exchange_order_id
            .as_deref()
            .and_then(|s| {
                s.parse::<i64>()
                    .ok()
                    .filter(|v| *v > 0 && v.to_string() == s)
            })
            .ok_or(Evidence)?;
        if order.id != id
            || self.delivered.contains(&id)
            || self.delivered_exchange.contains(&exchange_id)
            || ack.is_some_and(|a| a != exchange_id)
            || order.symbol != intent.symbol
            || order.venue != Venue::Binance
            || order.asset_class != AssetClass::Perpetual
            || order.side != intent.side
            || order.order_type != intent.order_type
            || order.quantity != intent.quantity
            || order.price != intent.price
            || order.stop_price != intent.stop_price
            || order.leverage != intent.leverage
            || order.margin_mode != intent.margin_mode
            || order.reduce_only != intent.reduce_only
            || order.created_at.timestamp_millis() < pending.at.timestamp_millis()
            || order.updated_at < order.created_at
            || view.fills.len() >= MAX_FUTURES_DEMO_TRADES
        {
            return Err(Evidence);
        }
        let status = match order.status {
            OrderStatus::Filled if order.filled_quantity == order.quantity => {
                LiveTerminalStatus::Filled
            }
            OrderStatus::Cancelled
                if order.filled_quantity >= Decimal::ZERO
                    && order.filled_quantity < order.quantity =>
            {
                LiveTerminalStatus::Cancelled
            }
            _ => return Err(Evidence),
        };
        let mut quantity = Decimal::ZERO;
        let mut wallet = self.wallet;
        let mut position = self.position;
        let mut last = self.last_trade;
        let mut ids = HashSet::new();
        for item in view.fills {
            let fill = &item.fill;
            let pnl = item.realized_pnl_usdt.ok_or(Evidence)?;
            let at = fill.filled_at.timestamp_millis();
            if item.exchange_trade_id <= 0
                || fill.id.0.is_nil()
                || !ids.insert(fill.id)
                || fill.order_id != id
                || fill.symbol != order.symbol
                || fill.venue != order.venue
                || fill.side != order.side
                || fill.leverage != order.leverage
                || fill.margin_mode != order.margin_mode
                || fill.quantity <= Decimal::ZERO
                || fill.price <= Decimal::ZERO
                || fill.fee < Decimal::ZERO
                || fill.fee_currency.as_deref() != Some("USDT")
                || at < order.created_at.timestamp_millis().saturating_sub(2000)
                || at > order.updated_at.timestamp_millis().saturating_add(2000)
                || last.is_some_and(|(time, id)| at < time || item.exchange_trade_id <= id)
                || order.price.is_some_and(|price| match order.side {
                    Side::Buy => fill.price > price,
                    Side::Sell => fill.price < price,
                })
            {
                return Err(Evidence);
            }
            let signed = if fill.side == Side::Buy {
                fill.quantity
            } else {
                -fill.quantity
            };
            let opposite = (position > Decimal::ZERO && signed < Decimal::ZERO)
                || (position < Decimal::ZERO && signed > Decimal::ZERO);
            if (order.reduce_only && (!opposite || fill.quantity > position.abs()))
                || (!order.reduce_only && (opposite || !pnl.is_zero()))
            {
                return Err(Account);
            }
            quantity = add(quantity, fill.quantity)?;
            position = add(position, signed)?;
            wallet = add(add(wallet, pnl)?, -fill.fee)?;
            if wallet < Decimal::ZERO {
                return Err(Account);
            }
            last = Some((at, item.exchange_trade_id));
        }
        if quantity != order.filled_quantity {
            return Err(Evidence);
        }
        if position != view.account.position_quantity
            || wallet != view.account.wallet_usdt
            || view.account.available_usdt < Decimal::ZERO
            || view.account.isolated_wallet < Decimal::ZERO
            || (self.scope.margin_mode == MarginMode::Cross
                && !view.account.isolated_wallet.is_zero())
        {
            return Err(Account);
        }
        Ok(Candidate {
            wallet,
            position,
            last_trade: last,
            status,
            exchange_id,
        })
    }

    fn commit(&mut self, id: OrderId, candidate: Candidate) {
        self.wallet = candidate.wallet;
        self.position = candidate.position;
        self.last_trade = candidate.last_trade;
        self.delivered.insert(id);
        self.delivered_exchange.insert(candidate.exchange_id);
        self.pending = None;
    }
}

fn notify<S: Strategy>(
    strategy: &mut S,
    attempt: &Attempt,
    order: &Order,
    fills: &[FuturesDemoDurableFill],
    status: LiveTerminalStatus,
    at: DateTime<Utc>,
) {
    // The returned order is a positive terminal snapshot, not a synthetic ACK.
    strategy.on_order_outcome(&OrderOutcome {
        intent_id: Some(attempt.id),
        at,
        stage: AttemptStage::Arrival,
        intent: &attempt.intent,
        kind: OrderOutcomeKind::Returned { order },
    });
    for item in fills {
        strategy.on_fill(&FillOutcome {
            intent_id: Some(attempt.id),
            parent_id: None,
            parent_executed_quantity: None,
            at,
            source: FillSource::Direct,
            fill: &item.fill,
        });
    }
    strategy.on_order_terminal(&TerminalOutcome {
        intent_id: Some(attempt.id),
        at,
        kind: TerminalKind::Live {
            order,
            status,
            parent_id: None,
            dispatch_id: None,
        },
    });
}

#[derive(Default)]
struct MarketCursor {
    feed_id: Option<Uuid>,
    sequence: u64,
    last_decision: Option<DateTime<Utc>>,
}

impl MarketCursor {
    fn accepts(&self, feed_id: Uuid, sequence: u64, at: DateTime<Utc>) -> bool {
        !feed_id.is_nil()
            && self.feed_id.is_none_or(|id| id == feed_id)
            && self.sequence.checked_add(1) == Some(sequence)
            && self.last_decision.is_none_or(|last| at >= last)
    }
    fn advance(&mut self, feed_id: Uuid, sequence: u64, at: DateTime<Utc>) {
        self.feed_id = Some(feed_id);
        self.sequence = sequence;
        self.last_decision = Some(at);
    }
}

/// A single accepted strategy decision, not exchange submission authority.
/// The lifecycle has already recorded its exact intent and ordinal.
pub struct DemoMarketDecision {
    intent_id: IntentId,
    intent: OrderIntent,
    sequence: u64,
    at: DateTime<Utc>,
}

impl DemoMarketDecision {
    pub fn intent_id(&self) -> IntentId {
        self.intent_id
    }
    pub fn intent(&self) -> &OrderIntent {
        &self.intent
    }
    pub fn sequence(&self) -> u64 {
        self.sequence
    }
    pub fn at(&self) -> DateTime<Utc> {
        self.at
    }
}

fn flat_decision<S: Strategy>(
    strategy: &mut S,
    instrument: &Instrument,
    event: &MarketEvent,
    wallet: Decimal,
    at: DateTime<Utc>,
) -> Result<Vec<OrderIntent>, DemoLifecycleError> {
    if !matches!(
        event,
        MarketEvent::Trade(_) | MarketEvent::Tick(_) | MarketEvent::MarkPrice(_)
    ) || instrument.asset_class != AssetClass::Perpetual
        || instrument.venue != Venue::Binance
        || wallet < Decimal::ZERO
        || apexes_strategy::event_time::TimeObservation::new(event, at).is_err()
    {
        return Err(DemoLifecycleError::Market);
    }
    let positions = HashMap::new();
    let balances = HashMap::from([("USDT".into(), wallet)]);
    let orders = HashMap::new();
    let parents = HashMap::new();
    let margin = HashMap::new();
    let rules = HashMap::new();
    let market = InstrumentContext::for_event(event, std::slice::from_ref(instrument), &rules)
        .ok_or(DemoLifecycleError::Market)?;
    // Only known facts: exact instrument, locally reconciled wallet and
    // flat position. No invented entry price, free collateral, margin
    // tier, authenticated fees, executable quote, or order-gate health.
    let context = StrategyContext {
        positions: &positions,
        balances: &balances,
        open_orders: &orders,
        open_parent_orders: &parents,
        margin_status: &margin,
        now: at,
        market: Some(market),
        book: None,
        costs: None,
        capital: None,
        health: None,
    };
    Ok(strategy.on_market_event(event, &context))
}

fn latch_market_decision(
    state: &mut State,
    mut intents: Vec<OrderIntent>,
    sequence: u64,
    at: DateTime<Utc>,
) -> Result<Option<DemoMarketDecision>, DemoLifecycleError> {
    if intents.len() > 1 {
        return Err(DemoLifecycleError::Decision);
    }
    if let Some(intent) = intents.pop() {
        let intent_id = state.begin(intent.clone(), at)?;
        Ok(Some(DemoMarketDecision {
            intent_id,
            intent,
            sequence,
            at,
        }))
    } else {
        Ok(None)
    }
}

/// Non-replayable in-memory callback adapter. It deliberately does not expose
/// the strategy, callbacks on private push messages, order mutation or a resume
/// path. The market callback boundary is initially flat-only.
pub struct DemoStrategyLifecycle<S> {
    binding: DemoSessionBinding,
    state: State,
    strategy: Option<S>,
    market_cursor: MarketCursor,
}

impl<S: Strategy + 'static> DemoStrategyLifecycle<S> {
    pub fn new(strategy: S, session: &DemoDispatchSession) -> Result<Self, DemoLifecycleError> {
        if strategy.timer_capacity().is_some() {
            return Err(DemoLifecycleError::Stopped);
        }
        let binding = session.strategy_binding();
        let wallet = session
            .strategy_startup_wallet()
            .ok_or(DemoLifecycleError::Stopped)?;
        let scope = Scope {
            symbol: binding.symbol().into(),
            leverage: Decimal::from(binding.leverage()),
            margin_mode: binding.margin_mode(),
        };
        Ok(Self {
            binding,
            state: State::new(scope, wallet)?,
            strategy: Some(strategy),
            market_cursor: MarketCursor::default(),
        })
    }

    /// Invoke the retained strategy only for a fresh, contiguous, same-lease
    /// market observation with no unresolved attempt and an exactly flat
    /// position. Nonflat context and the live dispatch loop are deliberately
    /// not inferred. An emitted intent is latched before returning it.
    pub async fn observe_flat_market(
        &mut self,
        observation: DemoMarketObservation,
    ) -> Result<Option<DemoMarketDecision>, DemoLifecycleError> {
        if self.strategy.is_none() {
            return Err(DemoLifecycleError::Stopped);
        }
        let at = Utc::now();
        if self.state.pending.is_some()
            || !self.state.position.is_zero()
            || observation.binding() != &self.binding
            || !observation.is_fresh()
            || observation.instrument().symbol != self.state.scope.symbol
            || !self
                .market_cursor
                .accepts(observation.feed_id(), observation.sequence(), at)
        {
            self.stop();
            return Err(DemoLifecycleError::Market);
        }
        let instrument = observation.instrument().clone();
        let event = observation.event().clone();
        let wallet = self.state.wallet;
        let mut strategy = self.strategy.take().ok_or(DemoLifecycleError::Stopped)?;
        let (strategy, intents) = tokio::task::spawn_blocking(move || {
            let intents = flat_decision(&mut strategy, &instrument, &event, wallet, at);
            (strategy, intents)
        })
        .await
        .map_err(|_| DemoLifecycleError::Callback)?;
        let intents = intents?;
        if !observation.is_fresh() {
            // The abandoned strategy already mutated; do not reuse it.
            return Err(DemoLifecycleError::Market);
        }
        let decision = latch_market_decision(&mut self.state, intents, observation.sequence(), at)?;
        self.market_cursor
            .advance(observation.feed_id(), observation.sequence(), at);
        self.strategy = Some(strategy);
        Ok(decision)
    }

    pub fn begin_attempt(&mut self, intent: OrderIntent) -> Result<IntentId, DemoLifecycleError> {
        if self.strategy.is_none() {
            return Err(DemoLifecycleError::Stopped);
        }
        let result = self.state.begin(intent, Utc::now());
        if result.is_err() {
            self.stop();
        }
        result
    }

    /// Record the exact result of the one gateway submission. An uncertain
    /// ACK is not a refusal and never permits another attempt or a retry.
    pub fn record_submission(
        &mut self,
        outcome: DemoDispatchOutcome,
    ) -> Result<(), DemoLifecycleError> {
        if self.strategy.is_none() {
            return Err(DemoLifecycleError::Stopped);
        }
        let result = self.state.submitted(outcome);
        if result.is_err() {
            self.stop();
        }
        result
    }

    /// Call on any ambiguous error, canceled dispatch or external fault.
    /// Never reconstruct callbacks or clear the durable ownership marker.
    pub fn stop(&mut self) {
        self.strategy = None;
    }

    pub fn wallet_usdt(&self) -> Decimal {
        self.state.wallet
    }
    pub fn position_quantity(&self) -> Decimal {
        self.state.position
    }
    pub fn has_pending_attempt(&self) -> bool {
        self.state.pending.is_some()
    }
    pub fn stopped(&self) -> bool {
        self.strategy.is_none()
    }

    /// Deliver only a positive terminal receipt from the same actual lease.
    /// Take the strategy before awaiting its blocking worker: if canceled or
    /// panicked, the adapter cannot reuse the strategy or redeliver callbacks.
    pub async fn settle(
        &mut self,
        receipt: &DemoTerminalReceipt,
    ) -> Result<(), DemoLifecycleError> {
        if self.strategy.is_none() {
            return Err(DemoLifecycleError::Stopped);
        }
        if receipt.binding() != &self.binding {
            self.stop();
            return Err(DemoLifecycleError::Evidence);
        }
        let candidate = match self.state.validate(TerminalView {
            order: receipt.order(),
            fills: receipt.fills(),
            account: receipt.account(),
        }) {
            Ok(candidate) => candidate,
            Err(e) => {
                self.stop();
                return Err(e);
            }
        };
        let attempt = self
            .state
            .pending
            .clone()
            .ok_or(DemoLifecycleError::Pending)?;
        let order = receipt.order().clone();
        let id = order.id;
        let fills = receipt.fills().to_vec();
        let status = candidate.status;
        deliver(&mut self.strategy, attempt, order, fills, status).await?;
        self.state.commit(id, candidate);
        Ok(())
    }
}

async fn deliver<S: Strategy + 'static>(
    slot: &mut Option<S>,
    attempt: Attempt,
    order: Order,
    fills: Vec<FuturesDemoDurableFill>,
    status: LiveTerminalStatus,
) -> Result<(), DemoLifecycleError> {
    let mut strategy = slot.take().ok_or(DemoLifecycleError::Stopped)?;
    let returned = tokio::task::spawn_blocking(move || {
        notify(&mut strategy, &attempt, &order, &fills, status, Utc::now());
        strategy
    })
    .await
    .map_err(|_| DemoLifecycleError::Callback)?;
    *slot = Some(returned);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use apexes_core::{Fill, FillId, OrderType};
    use apexes_strategy::ExecutionAlgoSpec;
    use chrono::{Duration, TimeZone};
    use rust_decimal_macros::dec;
    fn now() -> DateTime<Utc> {
        Utc.timestamp_millis_opt(1_800_000_000_000).unwrap()
    }
    fn state() -> State {
        State::new(
            Scope {
                symbol: "BTCUSDT".into(),
                leverage: dec!(2),
                margin_mode: MarginMode::Isolated,
            },
            dec!(100),
        )
        .unwrap()
    }
    fn intent(side: Side, quantity: Decimal, reduce_only: bool) -> OrderIntent {
        OrderIntent {
            symbol: "BTCUSDT".into(),
            venue: Venue::Binance,
            asset_class: AssetClass::Perpetual,
            side,
            order_type: OrderType::Market,
            quantity,
            price: None,
            stop_price: None,
            leverage: Some(dec!(2)),
            margin_mode: Some(MarginMode::Isolated),
            reduce_only,
            routing: OrderRouting::Fixed,
            execution_algo: None,
        }
    }
    fn order(intent: &OrderIntent, exchange: i64, filled: Decimal, status: OrderStatus) -> Order {
        Order {
            id: OrderId(Uuid::new_v4()),
            exchange_order_id: Some(exchange.to_string()),
            symbol: intent.symbol.clone(),
            venue: intent.venue,
            asset_class: intent.asset_class,
            side: intent.side,
            order_type: intent.order_type,
            quantity: intent.quantity,
            price: intent.price,
            stop_price: intent.stop_price,
            leverage: intent.leverage,
            margin_mode: intent.margin_mode,
            reduce_only: intent.reduce_only,
            filled_quantity: filled,
            status,
            created_at: now(),
            updated_at: now() + Duration::seconds(1),
        }
    }
    fn fill(
        order: &Order,
        trade: i64,
        quantity: Decimal,
        fee: Decimal,
        pnl: Decimal,
    ) -> FuturesDemoDurableFill {
        FuturesDemoDurableFill {
            exchange_trade_id: trade,
            realized_pnl_usdt: Some(pnl),
            fill: Fill {
                id: FillId(Uuid::new_v4()),
                order_id: order.id,
                symbol: order.symbol.clone(),
                venue: order.venue,
                side: order.side,
                price: dec!(10),
                quantity,
                fee,
                fee_currency: Some("USDT".into()),
                filled_at: now() + Duration::milliseconds(500),
                leverage: order.leverage,
                margin_mode: order.margin_mode,
            },
        }
    }
    fn account(wallet: Decimal, position: Decimal) -> DemoSettledAccount {
        DemoSettledAccount {
            wallet_usdt: wallet,
            position_quantity: position,
            isolated_wallet: Decimal::ZERO,
            available_usdt: wallet,
        }
    }
    fn ack(state: &mut State, intent: OrderIntent, order: &Order) -> IntentId {
        let id = state.begin(intent, now()).unwrap();
        state
            .submitted(DemoDispatchOutcome::Acknowledged {
                order_id: order.id,
                exchange_id: order.exchange_order_id.as_ref().unwrap().parse().unwrap(),
            })
            .unwrap();
        id
    }
    fn validate(
        state: &State,
        order: &Order,
        fills: &[FuturesDemoDurableFill],
        account: &DemoSettledAccount,
    ) -> Result<Candidate, DemoLifecycleError> {
        state.validate(TerminalView {
            order,
            fills,
            account,
        })
    }

    #[test]
    fn one_attempt_at_a_time_and_uncertain_ack_never_retries() {
        let mut state = state();
        let i = intent(Side::Buy, dec!(2), false);
        let o = order(&i, 7, dec!(2), OrderStatus::Filled);
        assert_eq!(state.begin(i.clone(), now()).unwrap(), IntentId(1));
        assert_eq!(
            state.begin(i.clone(), now()),
            Err(DemoLifecycleError::Pending)
        );
        state
            .submitted(DemoDispatchOutcome::Uncertain { order_id: o.id })
            .unwrap();
        assert_eq!(
            state.submitted(DemoDispatchOutcome::Uncertain { order_id: o.id }),
            Err(DemoLifecycleError::Evidence)
        );
        assert_eq!(state.begin(i, now()), Err(DemoLifecycleError::Pending));
        let f = fill(&o, 10, dec!(2), dec!(0.1), Decimal::ZERO);
        let c = validate(&state, &o, &[f], &account(dec!(99.9), dec!(2))).unwrap();
        state.commit(o.id, c);
        assert_eq!(state.position, dec!(2));
        assert_eq!(state.wallet, dec!(99.9));
        assert!(state.pending.is_none());
    }

    #[test]
    fn exact_scope_rejects_ems_spot_mismatched_terms_and_implicit_reduction() {
        let mut state = state();
        let base = intent(Side::Buy, dec!(1), false);
        let mut variants = vec![];
        let mut i = base.clone();
        i.symbol = "ETHUSDT".into();
        variants.push(i);
        let mut i = base.clone();
        i.asset_class = AssetClass::Spot;
        variants.push(i);
        let mut i = base.clone();
        i.leverage = None;
        variants.push(i);
        let mut i = base.clone();
        i.margin_mode = Some(MarginMode::Cross);
        variants.push(i);
        let mut i = base.clone();
        i.routing = OrderRouting::RouteToBest;
        variants.push(i);
        let mut i = base.clone();
        i.execution_algo = Some(ExecutionAlgoSpec::Iceberg {
            visible_qty: dec!(1),
        });
        variants.push(i);
        let mut i = base.clone();
        i.reduce_only = true;
        variants.push(i);
        let mut i = base.clone();
        i.order_type = OrderType::Stop;
        variants.push(i);
        let mut i = base.clone();
        i.quantity = Decimal::ZERO;
        variants.push(i);
        for i in variants {
            assert_eq!(state.begin(i, now()), Err(DemoLifecycleError::Intent));
        }
        state.position = dec!(1);
        assert_eq!(
            state.begin(intent(Side::Sell, dec!(1), false), now()),
            Err(DemoLifecycleError::Intent)
        );
        assert_eq!(
            state.begin(intent(Side::Sell, dec!(2), true), now()),
            Err(DemoLifecycleError::Intent)
        );
        assert!(
            state
                .begin(intent(Side::Sell, dec!(1), true), now())
                .is_ok()
        );
    }

    #[test]
    fn full_prefix_from_partial_cancellation_delivers_every_fill_once() {
        let mut state = state();
        let i = intent(Side::Buy, dec!(3), false);
        let o = order(&i, 1, dec!(2), OrderStatus::Cancelled);
        ack(&mut state, i, &o);
        let f = [
            fill(&o, 1, dec!(1), dec!(0.1), Decimal::ZERO),
            fill(&o, 2, dec!(1), dec!(0.2), Decimal::ZERO),
        ];
        let a = account(dec!(99.7), dec!(2));
        assert!(matches!(
            validate(&state, &o, &f[1..], &a),
            Err(DemoLifecycleError::Evidence)
        ));
        let c = validate(&state, &o, &f, &a).unwrap();
        assert_eq!(c.status, LiveTerminalStatus::Cancelled);
        state.commit(o.id, c);
        assert!(matches!(
            validate(&state, &o, &f, &a),
            Err(DemoLifecycleError::Pending)
        ));
        assert_eq!(state.wallet, dec!(99.7));
        assert_eq!(state.position, dec!(2));
    }

    #[test]
    fn reduce_only_reconciles_realized_pnl_and_preserves_signed_quantity() {
        for (open_side, close_side, signed) in [
            (Side::Buy, Side::Sell, dec!(2)),
            (Side::Sell, Side::Buy, dec!(-2)),
        ] {
            let mut state = state();
            let i = intent(open_side, dec!(2), false);
            let o = order(&i, 1, dec!(2), OrderStatus::Filled);
            ack(&mut state, i, &o);
            let f = fill(&o, 1, dec!(2), dec!(0.2), Decimal::ZERO);
            let c = validate(&state, &o, &[f], &account(dec!(99.8), signed)).unwrap();
            state.commit(o.id, c);
            let i = intent(close_side, dec!(2), true);
            let o = order(&i, 2, dec!(2), OrderStatus::Filled);
            assert_eq!(ack(&mut state, i, &o), IntentId(2));
            let f = fill(&o, 2, dec!(2), dec!(0.1), dec!(1.2));
            let c = validate(&state, &o, &[f], &account(dec!(100.9), Decimal::ZERO)).unwrap();
            state.commit(o.id, c);
            assert_eq!(state.position, Decimal::ZERO);
            assert_eq!(state.wallet, dec!(100.9));
        }
    }

    #[test]
    fn rejects_foreign_id_exchange_ack_and_mutated_order_terms() {
        let mut state = state();
        let i = intent(Side::Buy, dec!(1), false);
        let o = order(&i, 1, dec!(1), OrderStatus::Filled);
        ack(&mut state, i, &o);
        let f = fill(&o, 1, dec!(1), Decimal::ZERO, Decimal::ZERO);
        let a = account(dec!(100), dec!(1));
        let mut variants = vec![];
        let mut wrong = o.clone();
        wrong.id = OrderId(Uuid::new_v4());
        variants.push(wrong);
        let mut wrong = o.clone();
        wrong.exchange_order_id = Some("2".into());
        variants.push(wrong);
        let mut wrong = o.clone();
        wrong.reduce_only = true;
        variants.push(wrong);
        let mut wrong = o.clone();
        wrong.quantity = dec!(2);
        variants.push(wrong);
        let mut wrong = o.clone();
        wrong.status = OrderStatus::PartiallyFilled;
        variants.push(wrong);
        let mut wrong = o.clone();
        wrong.created_at -= Duration::seconds(1);
        variants.push(wrong);
        for wrong in variants {
            assert!(matches!(
                validate(&state, &wrong, std::slice::from_ref(&f), &a),
                Err(DemoLifecycleError::Evidence)
            ));
        }
        assert_eq!(state.wallet, dec!(100));
        assert_eq!(state.position, Decimal::ZERO);
    }

    #[test]
    fn rejects_bad_fill_prefix_and_reconciled_account_mismatch_atomically() {
        let mut state = state();
        let i = intent(Side::Buy, dec!(2), false);
        let o = order(&i, 1, dec!(2), OrderStatus::Filled);
        ack(&mut state, i, &o);
        let f = fill(&o, 1, dec!(1), dec!(0.1), Decimal::ZERO);
        let g = fill(&o, 2, dec!(1), dec!(0.1), Decimal::ZERO);
        let a = account(dec!(99.8), dec!(2));
        let mut missing_pnl = g.clone();
        missing_pnl.realized_pnl_usdt = None;
        let mut duplicate_id = g.clone();
        duplicate_id.fill.id = f.fill.id;
        let mut foreign = g.clone();
        foreign.fill.symbol = "ETHUSDT".into();
        let mut wrong_fee = g.clone();
        wrong_fee.fill.fee_currency = Some("BNB".into());
        for bad in [
            vec![g.clone(), f.clone()],
            vec![f.clone(), f.clone()],
            vec![f.clone(), missing_pnl],
            vec![f.clone(), duplicate_id],
            vec![f.clone(), foreign],
            vec![f.clone(), wrong_fee],
        ] {
            assert!(matches!(
                validate(&state, &o, &bad, &a),
                Err(DemoLifecycleError::Evidence)
            ));
        }
        let fills = [f, g];
        assert!(matches!(
            validate(&state, &o, &fills, &account(dec!(99.9), dec!(2))),
            Err(DemoLifecycleError::Account)
        ));
        assert!(matches!(
            validate(&state, &o, &fills, &account(dec!(99.8), dec!(1))),
            Err(DemoLifecycleError::Account)
        ));
        assert_eq!(state.wallet, dec!(100));
        assert_eq!(state.position, Decimal::ZERO);
        assert!(validate(&state, &o, &fills, &a).is_ok());
    }

    #[test]
    fn zero_fill_cancel_is_explicit_and_reused_order_or_exchange_ids_refused() {
        let mut state = state();
        let i = intent(Side::Buy, dec!(1), false);
        let o = order(&i, 1, Decimal::ZERO, OrderStatus::Cancelled);
        ack(&mut state, i.clone(), &o);
        let c = validate(&state, &o, &[], &account(dec!(100), Decimal::ZERO)).unwrap();
        state.commit(o.id, c);
        state.begin(i, now()).unwrap();
        assert_eq!(
            state.submitted(DemoDispatchOutcome::Uncertain { order_id: o.id }),
            Err(DemoLifecycleError::Evidence)
        );
        assert_eq!(
            state.submitted(DemoDispatchOutcome::Acknowledged {
                order_id: OrderId(Uuid::new_v4()),
                exchange_id: 1
            }),
            Err(DemoLifecycleError::Evidence)
        );
    }

    #[derive(Default)]
    struct Recorder {
        calls: Vec<String>,
        ids: Vec<IntentId>,
        fail: bool,
    }
    impl Strategy for Recorder {
        fn on_market_event(
            &mut self,
            _: &MarketEvent,
            _: &StrategyContext<'_>,
        ) -> Vec<OrderIntent> {
            unreachable!()
        }
        fn on_order_outcome(&mut self, o: &OrderOutcome<'_>) {
            assert!(matches!(o.kind, OrderOutcomeKind::Returned { .. }));
            assert!(!self.fail, "test callback panic");
            self.ids.push(o.intent_id.unwrap());
            self.calls.push("order".into());
        }
        fn on_fill(&mut self, o: &FillOutcome<'_>) {
            assert_eq!(o.source, FillSource::Direct);
            assert!(o.parent_id.is_none());
            self.ids.push(o.intent_id.unwrap());
            self.calls.push(format!("fill:{}", o.fill.id.0));
        }
        fn on_order_terminal(&mut self, o: &TerminalOutcome<'_>) {
            assert!(matches!(
                o.kind,
                TerminalKind::Live {
                    status: LiveTerminalStatus::Cancelled,
                    ..
                }
            ));
            self.ids.push(o.intent_id.unwrap());
            self.calls.push("terminal".into());
        }
    }

    #[tokio::test]
    async fn callbacks_use_actual_fill_ids_and_terminal_last_on_blocking_worker() {
        let mut state = state();
        let i = intent(Side::Buy, dec!(3), false);
        let o = order(&i, 1, dec!(2), OrderStatus::Cancelled);
        ack(&mut state, i, &o);
        let f = fill(&o, 1, dec!(1), Decimal::ZERO, Decimal::ZERO);
        let g = fill(&o, 2, dec!(1), Decimal::ZERO, Decimal::ZERO);
        let expected = vec![
            "order".to_string(),
            format!("fill:{}", f.fill.id.0),
            format!("fill:{}", g.fill.id.0),
            "terminal".into(),
        ];
        let mut slot = Some(Recorder::default());
        deliver(
            &mut slot,
            state.pending.unwrap(),
            o,
            vec![f, g],
            LiveTerminalStatus::Cancelled,
        )
        .await
        .unwrap();
        let recorder = slot.unwrap();
        assert_eq!(recorder.calls, expected);
        assert_eq!(recorder.ids, vec![IntentId(1); 4]);
    }

    #[tokio::test]
    async fn callback_panic_permanently_consumes_strategy() {
        let mut state = state();
        let i = intent(Side::Buy, dec!(1), false);
        let o = order(&i, 1, Decimal::ZERO, OrderStatus::Cancelled);
        ack(&mut state, i, &o);
        let mut slot = Some(Recorder {
            fail: true,
            ..Default::default()
        });
        assert_eq!(
            deliver(
                &mut slot,
                state.pending.unwrap(),
                o,
                vec![],
                LiveTerminalStatus::Cancelled
            )
            .await,
            Err(DemoLifecycleError::Callback)
        );
        assert!(slot.is_none());
    }

    struct BlockingRecorder {
        started: Option<tokio::sync::oneshot::Sender<()>>,
        release: std::sync::mpsc::Receiver<()>,
    }

    impl Strategy for BlockingRecorder {
        fn on_market_event(
            &mut self,
            _: &MarketEvent,
            _: &StrategyContext<'_>,
        ) -> Vec<OrderIntent> {
            unreachable!()
        }
        fn on_order_outcome(&mut self, _: &OrderOutcome<'_>) {
            self.started.take().unwrap().send(()).unwrap();
            self.release.recv().unwrap();
        }
    }

    #[tokio::test]
    async fn canceled_callback_worker_cannot_return_strategy_to_session() {
        let mut state = state();
        let i = intent(Side::Buy, dec!(1), false);
        let o = order(&i, 1, Decimal::ZERO, OrderStatus::Cancelled);
        ack(&mut state, i, &o);
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let mut slot = Some(BlockingRecorder {
            started: Some(started_tx),
            release: release_rx,
        });
        let mut work = Box::pin(deliver(
            &mut slot,
            state.pending.unwrap(),
            o,
            vec![],
            LiveTerminalStatus::Cancelled,
        ));
        tokio::select! {
            result = &mut work => panic!("worker returned before release: {result:?}"),
            started = started_rx => started.unwrap(),
        }
        drop(work);
        release_tx.send(()).unwrap();
        assert!(slot.is_none());
    }

    #[test]
    fn market_cursor_refuses_replay_skips_reconnect_and_clock_regression() {
        let mut cursor = MarketCursor::default();
        let id = Uuid::new_v4();
        assert!(!cursor.accepts(id, 0, now()));
        assert!(!cursor.accepts(id, 2, now()));
        assert!(!cursor.accepts(Uuid::nil(), 1, now()));
        assert!(cursor.accepts(id, 1, now()));
        cursor.advance(id, 1, now());
        assert!(!cursor.accepts(id, 1, now()));
        assert!(!cursor.accepts(id, 3, now()));
        assert!(!cursor.accepts(Uuid::new_v4(), 2, now()));
        assert!(!cursor.accepts(id, 2, now() - Duration::milliseconds(1)));
        assert!(cursor.accepts(id, 2, now()));
    }

    fn market_fixture() -> (Instrument, MarketEvent) {
        let instrument = Instrument::new(
            "BTCUSDT",
            apexes_core::MarketType::Crypto,
            Venue::Binance,
            AssetClass::Perpetual,
            Some("BTC".into()),
            Some("USDT".into()),
            dec!(0.1),
            dec!(0.001),
            Decimal::ONE,
        )
        .unwrap();
        let event = MarketEvent::Trade(apexes_core::TradeEvent {
            symbol: "BTCUSDT".into(),
            venue: Venue::Binance,
            timestamp: now(),
            price: dec!(100),
            quantity: dec!(1),
            side: Some(Side::Buy),
            trade_id: Some("agg:1".into()),
        });
        (instrument, event)
    }

    #[derive(Default)]
    struct MarketProbe {
        seen: usize,
    }
    impl Strategy for MarketProbe {
        fn on_market_event(
            &mut self,
            event: &MarketEvent,
            ctx: &StrategyContext<'_>,
        ) -> Vec<OrderIntent> {
            self.seen += 1;
            assert_eq!(event.symbol(), "BTCUSDT");
            assert_eq!(ctx.ledger_balance("USDT"), Some(dec!(100)));
            assert_eq!(ctx.ledger_balance("BTC"), None);
            assert!(ctx.positions.is_empty());
            assert!(ctx.open_orders.is_empty());
            assert!(ctx.open_parent_orders.is_empty());
            assert!(ctx.margin_status.is_empty());
            assert!(
                ctx.book.is_none()
                    && ctx.costs.is_none()
                    && ctx.health.is_none()
                    && ctx.capital.is_none()
            );
            let market = ctx.market.unwrap();
            assert_eq!(market.instrument().asset_class, AssetClass::Perpetual);
            assert_eq!(market.instrument().symbol, "BTCUSDT");
            assert!(market.rules().is_none());
            vec![intent(Side::Buy, dec!(1), false)]
        }
    }

    #[test]
    fn flat_callback_only_exposes_known_wallet_and_contract_metadata() {
        let (instrument, event) = market_fixture();
        let mut probe = MarketProbe::default();
        let result = flat_decision(&mut probe, &instrument, &event, dec!(100), now()).unwrap();
        assert_eq!(probe.seen, 1);
        assert_eq!(result.len(), 1);
        let mut wrong = instrument.clone();
        wrong.asset_class = AssetClass::Spot;
        assert!(matches!(
            flat_decision(&mut probe, &wrong, &event, dec!(100), now()),
            Err(DemoLifecycleError::Market)
        ));
        let mut wrong = instrument.clone();
        wrong.symbol = "ETHUSDT".into();
        assert!(matches!(
            flat_decision(&mut probe, &wrong, &event, dec!(100), now()),
            Err(DemoLifecycleError::Market)
        ));
        assert!(matches!(
            flat_decision(
                &mut probe,
                &instrument,
                &event,
                dec!(100),
                now() - Duration::milliseconds(1)
            ),
            Err(DemoLifecycleError::Market)
        ));
        assert!(matches!(
            flat_decision(&mut probe, &instrument, &event, dec!(-1), now()),
            Err(DemoLifecycleError::Market)
        ));
        assert_eq!(probe.seen, 1);
    }

    #[tokio::test]
    async fn exact_drift_fixture_produces_single_explicit_perpetual_intent_offline() {
        use sha2::{Digest, Sha256};
        let (instrument, event) = market_fixture();
        let intents = tokio::task::spawn_blocking(move || {
            let source =
                include_str!("../../apexes-strategy/tests/fixtures/futures_explicit_terms.drift");
            let digest = format!("{:x}", Sha256::digest(source.as_bytes()));
            let mut strategy =
                apexes_strategy::drift_dsl::DriftScriptStrategy::from_verified_source_with_params(
                    source,
                    HashMap::new(),
                    &digest,
                )
                .unwrap();
            flat_decision(&mut strategy, &instrument, &event, dec!(100), now()).unwrap()
        })
        .await
        .unwrap();
        assert_eq!(intents.len(), 1);
        assert!(state().scope.admits(&intents[0]));
        assert_eq!(intents[0].leverage, Some(dec!(2)));
        assert_eq!(intents[0].margin_mode, Some(MarginMode::Isolated));
    }

    #[test]
    fn market_latch_preserves_one_intent_and_never_selects_from_multiple() {
        let mut state = state();
        assert!(
            latch_market_decision(&mut state, vec![], 1, now())
                .unwrap()
                .is_none()
        );
        let i = intent(Side::Buy, dec!(1), false);
        assert!(matches!(
            latch_market_decision(&mut state, vec![i.clone(), i.clone()], 2, now()),
            Err(DemoLifecycleError::Decision)
        ));
        assert!(state.pending.is_none());
        let decision = latch_market_decision(&mut state, vec![i], 3, now())
            .unwrap()
            .unwrap();
        assert_eq!(decision.intent_id(), IntentId(1));
        assert_eq!(decision.sequence(), 3);
        assert_eq!(decision.at(), now());
        assert_eq!(decision.intent().symbol, "BTCUSDT");
        assert_eq!(state.pending.as_ref().unwrap().id, decision.intent_id());
        assert!(matches!(
            latch_market_decision(
                &mut state,
                vec![intent(Side::Buy, dec!(1), false)],
                4,
                now()
            ),
            Err(DemoLifecycleError::Pending)
        ));
    }
}
