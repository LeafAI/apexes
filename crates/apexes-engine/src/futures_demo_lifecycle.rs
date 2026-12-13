//! In-session notification boundary for the isolated USD-M demo executor.
//! No network access, strategy order submission, recovery or resume authority.
//! Partial observations are never callbacks: wait for full terminal evidence
//! and the independently reconciled account before notifying the strategy.
use std::collections::{HashMap, HashSet};

use apexes_core::{
    AssetClass, Instrument, MarginMode, MarketEvent, Order, OrderId, OrderStatus, Side, Venue,
};
use apexes_gateway_binance::futures_demo_account::{
    dispatch::{
        DemoDispatchOutcome, DemoDispatchSession, DemoFundingReceipt, DemoOperatorSnapshot,
        DemoOperatorState, DemoSessionBinding, DemoTerminalReceipt,
    },
    settled::DemoSettledAccount,
};
use apexes_oms::store::futures_demo_order_evidence::{
    FuturesDemoDurableFill, MAX_FUTURES_DEMO_TRADES,
};
use apexes_strategy::{
    AttemptStage, DemoAccountObservation, FillOutcome, FillSource, InstrumentContext, IntentId,
    LiveTerminalStatus, OrderIntent, OrderOutcome, OrderOutcomeKind, OrderRouting, Position,
    Strategy, StrategyContext, TerminalKind, TerminalOutcome,
};
use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use uuid::Uuid;

use crate::{
    futures_demo_equity::{
        CloseInputs, DemoEquityError, SettledFillDelta, SettledLedger, V7EquityDiagnostic,
        V7EquityTracker, completed_close,
    },
    futures_demo_market::DemoMarketObservation,
    futures_demo_position::PositionBasis,
};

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
    basis: PositionBasis,
    ledger: SettledLedger,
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
    basis: PositionBasis,
    ledger: SettledLedger,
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
            basis: PositionBasis::default(),
            ledger: SettledLedger::new(wallet),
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
        let mut basis = self.basis;
        let mut ledger = self.ledger;
        if basis.quantity() != position {
            return Err(Account);
        }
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
            let previous_position = position;
            let previous_wallet = wallet;
            position = add(position, signed)?;
            basis = basis
                .after_fill(
                    fill,
                    &self.scope.symbol,
                    self.scope.leverage,
                    self.scope.margin_mode,
                    order.reduce_only,
                )
                .map_err(|_| Account)?;
            if basis.quantity() != position {
                return Err(Account);
            }
            wallet = add(add(wallet, pnl)?, -fill.fee)?;
            if wallet < Decimal::ZERO {
                return Err(Account);
            }
            ledger
                .apply_fill(SettledFillDelta {
                    previous_quantity: previous_position,
                    next_quantity: position,
                    previous_wallet,
                    next_wallet: wallet,
                    realized: pnl,
                    fee: fill.fee,
                    time_ms: at,
                })
                .map_err(|_| Account)?;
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
            basis,
            ledger,
            last_trade: last,
            status,
            exchange_id,
        })
    }

    fn sdk_position(&self) -> Result<Option<Position>, DemoLifecycleError> {
        if self.basis.quantity() != self.position {
            return Err(DemoLifecycleError::Account);
        }
        Ok(self.basis.sdk(
            &self.scope.symbol,
            self.scope.leverage,
            self.scope.margin_mode,
        ))
    }

    /// Working orders may consume feed continuity but must not invoke any
    /// decisions or expose an incomplete account as a quiescent position.
    fn market_phase(
        &self,
        remote: &DemoOperatorSnapshot,
    ) -> Result<MarketPhase, DemoLifecycleError> {
        if remote.position_quantity != self.position {
            return Err(DemoLifecycleError::Account);
        }
        match (self.pending.as_ref(), remote.state) {
            (None, DemoOperatorState::Observing | DemoOperatorState::Ready)
                if remote.pending_order.is_none()
                    && remote.verified_exchange_id.is_none()
                    && !remote.cancel_attempted
                    && remote.durable_unresolved == (remote.state == DemoOperatorState::Ready) =>
            {
                Ok(MarketPhase::Quiescent)
            }
            (Some(attempt), DemoOperatorState::Working) => {
                let (id, ack) = attempt.submitted.ok_or(DemoLifecycleError::Pending)?;
                if remote.pending_order != Some(id)
                    || ack.is_some_and(|a| remote.verified_exchange_id != Some(a))
                    || remote.verified_exchange_id.is_some_and(|a| a <= 0)
                    || remote.cancel_attempted
                    || !remote.durable_unresolved
                {
                    return Err(DemoLifecycleError::Evidence);
                }
                Ok(MarketPhase::Working(id))
            }
            _ => Err(DemoLifecycleError::Pending),
        }
    }

    fn commit(&mut self, id: OrderId, candidate: Candidate) {
        self.wallet = candidate.wallet;
        self.position = candidate.position;
        self.basis = candidate.basis;
        self.ledger = candidate.ledger;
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

fn settled_decision<S: Strategy>(
    strategy: &mut S,
    instrument: &Instrument,
    event: &MarketEvent,
    wallet: Decimal,
    position: Option<Position>,
    demo_account: Option<&DemoAccountObservation>,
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
    let quantity = position.as_ref().map_or(Decimal::ZERO, |p| p.quantity);
    let demo_account = demo_account.filter(|value| value.matches_projection(wallet, quantity));
    let mut positions = HashMap::new();
    if let Some(position) = position {
        if position.symbol != instrument.symbol
            || position.quantity.is_zero()
            || position.average_entry_price <= Decimal::ZERO
            || position.allocated_margin <= Decimal::ZERO
            || position
                .leverage
                .is_none_or(|l| !(Decimal::ONE..=Decimal::from(5)).contains(&l))
            || position.margin_mode.is_none()
        {
            return Err(DemoLifecycleError::Account);
        }
        positions.insert(position.symbol.clone(), position);
    }
    let balances = HashMap::from([("USDT".into(), wallet)]);
    let orders = HashMap::new();
    let parents = HashMap::new();
    let margin = HashMap::new();
    let rules = HashMap::new();
    let market = InstrumentContext::for_event(event, std::slice::from_ref(instrument), &rules)
        .ok_or(DemoLifecycleError::Market)?
        .with_margin_ledger_source(apexes_strategy::MarginLedgerSource::OwnedDemoLedgerProjection)
        .with_demo_account(demo_account, at);
    // The position is the local terminal-fill entry/margin model; the
    // wallet is the last reconciled exchange wallet, not spendable capital.
    // No exchange margin status, tiers, authenticated fees, executable
    // quote or submission-gate health are inferred from those inputs.
    let context = StrategyContext {
        positions: &positions,
        balances: &balances,
        open_orders: &orders,
        open_parent_orders: &parents,
        margin_status: &margin,
        now: at,
        market: Some(market),
        book: None,
        depth_book: None,
        costs: None,
        capital: None,
        health: None,
    };
    Ok(strategy.on_market_event(event, &context))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum MarketPhase {
    Quiescent,
    Working(OrderId),
}

/// An explicit suppressed market event is not a no-intent strategy result.
/// A working order keeps public feed continuity without calling the script
/// with partial state. No replay is attempted after terminal reconciliation.
pub enum DemoMarketStep {
    NoIntent,
    Decision(Box<DemoMarketDecision>),
    SuppressedWhileWorking { order_id: OrderId, sequence: u64 },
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
/// path. The market callback boundary requires settled state and a quiet private stream.
pub struct DemoStrategyLifecycle<S> {
    binding: DemoSessionBinding,
    state: State,
    strategy: Option<S>,
    market_cursor: MarketCursor,
    v7_equity: V7EquityTracker,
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
            v7_equity: V7EquityTracker::default(),
        })
    }

    /// Restore only pure native V7 state from exact durable terminal
    /// receipts. No callbacks are replayed and no new intent is generated.
    pub(crate) fn restore_v7_reconciled(
        strategy: S,
        session: &DemoDispatchSession,
        evidence: &apexes_oms::futures_demo_ownership::recovery::RecoveryEvidence,
        checkpoint: &crate::futures_demo_v7_checkpoint::Checkpoint,
    ) -> Result<Self, DemoLifecycleError> {
        use apexes_oms::futures_demo_ownership::v7_funding::project_funding;
        if !session.v7_enabled() || strategy.timer_capacity().is_some() {
            return Err(DemoLifecycleError::Stopped);
        }
        checkpoint
            .verify_reconciled_resume(evidence, Utc::now().timestamp_millis())
            .map_err(|_| DemoLifecycleError::Evidence)?;
        let binding = session.strategy_binding();
        let baseline = evidence
            .startup_baseline
            .as_ref()
            .ok_or(DemoLifecycleError::Evidence)?;
        if baseline.owner_sha256 != binding.owner_sha256()
            || baseline.epoch != binding.epoch()
            || baseline.session_id != binding.session_id()
        {
            return Err(DemoLifecycleError::Evidence);
        }
        let scope = Scope {
            symbol: binding.symbol().into(),
            leverage: Decimal::from(binding.leverage()),
            margin_mode: binding.margin_mode(),
        };
        let mut state = State::new(scope, baseline.wallet_usdt)?;
        state
            .ledger
            .enable_funding()
            .map_err(|_| DemoLifecycleError::Account)?;
        let mut funding = evidence.v7_funding.iter().peekable();
        let mut count = 0i64;
        for order in &evidence.orders {
            let exchange_id = order
                .order
                .exchange_order_id
                .as_deref()
                .and_then(|v| v.parse::<i64>().ok())
                .ok_or(DemoLifecycleError::Evidence)?;
            if !state.delivered.insert(order.order.id)
                || !state.delivered_exchange.insert(exchange_id)
            {
                return Err(DemoLifecycleError::Evidence);
            }
            for durable in &order.fills {
                let f = &durable.fill;
                let pnl = durable
                    .realized_pnl_usdt
                    .ok_or(DemoLifecycleError::Evidence)?;
                let quantity = if f.side == Side::Buy {
                    f.quantity
                } else {
                    -f.quantity
                };
                let next_position = add(state.position, quantity)?;
                let next_wallet = add(add(state.wallet, pnl)?, -f.fee)?;
                state.basis = state
                    .basis
                    .after_fill(
                        f,
                        &state.scope.symbol,
                        state.scope.leverage,
                        state.scope.margin_mode,
                        order.order.reduce_only,
                    )
                    .map_err(|_| DemoLifecycleError::Evidence)?;
                state
                    .ledger
                    .apply_fill(SettledFillDelta {
                        previous_quantity: state.position,
                        next_quantity: next_position,
                        previous_wallet: state.wallet,
                        next_wallet,
                        realized: pnl,
                        fee: f.fee,
                        time_ms: f.filled_at.timestamp_millis(),
                    })
                    .map_err(|_| DemoLifecycleError::Account)?;
                state.wallet = next_wallet;
                state.position = next_position;
                state.last_trade =
                    Some((f.filled_at.timestamp_millis(), durable.exchange_trade_id));
                count += 1;
            }
            while funding.peek().is_some_and(|f| f.fill_count == count) {
                let record = funding.next().ok_or(DemoLifecycleError::Evidence)?;
                state
                    .ledger
                    .apply_funding(record)
                    .map_err(|_| DemoLifecycleError::Account)?;
                state.wallet = record.wallet_after_usdt;
            }
        }
        let projected = project_funding(evidence).map_err(|_| DemoLifecycleError::Evidence)?;
        if funding.next().is_some()
            || state.position != projected.signed_position
            || state.wallet != projected.wallet_usdt
            || state.basis.quantity() != state.position
            || session.strategy_quiescent_projection().ok() != Some((state.wallet, state.position))
        {
            return Err(DemoLifecycleError::Account);
        }
        state.next_intent =
            u64::try_from(evidence.orders.len()).map_err(|_| DemoLifecycleError::Evidence)? + 1;
        let v7_equity = V7EquityTracker::restore(checkpoint, state.ledger)
            .map_err(|_| DemoLifecycleError::Account)?;
        Ok(Self {
            binding,
            state,
            strategy: Some(strategy),
            market_cursor: MarketCursor::default(),
            v7_equity,
        })
    }

    /// Consume one fresh observation from the pinned feed and actual
    /// dispatch session. While a submitted order is unresolved, continue
    /// validating sequence/clock continuity but do not call the strategy.
    /// A quiescent decision sees only the last reconciled wallet and local
    /// fill-derived position. The gateway is checked again after the worker.
    pub async fn observe_market(
        &mut self,
        observation: DemoMarketObservation,
        session: &DemoDispatchSession,
    ) -> Result<DemoMarketStep, DemoLifecycleError> {
        if self.strategy.is_none() {
            return Err(DemoLifecycleError::Stopped);
        }
        let at = Utc::now();
        if session.strategy_binding() != self.binding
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
        let phase = match self.state.market_phase(&session.operator_snapshot()) {
            Ok(phase) => phase,
            Err(error) => {
                self.stop();
                return Err(error);
            }
        };
        if let MarketPhase::Working(order_id) = phase {
            self.market_cursor
                .advance(observation.feed_id(), observation.sequence(), at);
            return Ok(DemoMarketStep::SuppressedWhileWorking {
                order_id,
                sequence: observation.sequence(),
            });
        }
        let projection = (self.state.wallet, self.state.position);
        if session.strategy_quiescent_projection().ok() != Some(projection) {
            self.stop();
            return Err(DemoLifecycleError::Account);
        }
        let position = match self.state.sdk_position() {
            Ok(position) => position,
            Err(error) => {
                self.stop();
                return Err(error);
            }
        };
        let demo_account = match session.strategy_quiescent_account(at) {
            Ok(value) => value,
            Err(_) => {
                self.stop();
                return Err(DemoLifecycleError::Account);
            }
        };
        let instrument = observation.instrument().clone();
        let event = observation.event().clone();
        let wallet = self.state.wallet;
        let mut strategy = self.strategy.take().ok_or(DemoLifecycleError::Stopped)?;
        let (strategy, intents) = tokio::task::spawn_blocking(move || {
            let intents = settled_decision(
                &mut strategy,
                &instrument,
                &event,
                wallet,
                position,
                demo_account.as_ref(),
                at,
            );
            (strategy, intents)
        })
        .await
        .map_err(|_| DemoLifecycleError::Callback)?;
        let intents = intents?;
        if !observation.is_fresh()
            || session.strategy_quiescent_projection().ok() != Some(projection)
        {
            // Abandon the already-mutated strategy on a stale observation
            // or private-stream activity during the callback.
            return Err(DemoLifecycleError::Market);
        }
        let decision = latch_market_decision(&mut self.state, intents, observation.sequence(), at)?;
        self.market_cursor
            .advance(observation.feed_id(), observation.sequence(), at);
        self.strategy = Some(strategy);
        Ok(match decision {
            Some(decision) => DemoMarketStep::Decision(Box::new(decision)),
            None => DemoMarketStep::NoIntent,
        })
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

    /// Apply only a positive funding receipt from the same actual lease.
    /// The gateway has already authenticated and committed the payment.
    pub fn settle_v7_funding(
        &mut self,
        receipt: &DemoFundingReceipt,
    ) -> Result<(), DemoLifecycleError> {
        if self.stopped()
            || self.state.pending.is_some()
            || receipt.binding() != &self.binding
            || receipt.record().wallet_before_usdt != self.state.wallet
            || receipt.record().signed_position != self.state.position
        {
            self.stop();
            return Err(DemoLifecycleError::Account);
        }
        let mut ledger = self.state.ledger;
        if ledger.apply_funding(receipt.record()).is_err() {
            self.stop();
            return Err(DemoLifecycleError::Account);
        }
        self.state.ledger = ledger;
        self.state.wallet = receipt.record().wallet_after_usdt;
        Ok(())
    }

    pub fn enable_v7_funding(
        &mut self,
        session: &DemoDispatchSession,
    ) -> Result<(), DemoLifecycleError> {
        if self.stopped()
            || !session.v7_enabled()
            || session.strategy_binding() != self.binding
            || session.strategy_startup_wallet() != Some(self.state.wallet)
            || self.state.pending.is_some()
        {
            return Err(DemoLifecycleError::Account);
        }
        self.state
            .ledger
            .enable_funding()
            .map_err(|_| DemoLifecycleError::Account)
    }

    /// Read-only diagnostic from the SAME owned, quiet, original session.
    /// No caller-supplied wallet, basis or equity; no authenticated REST
    /// refresh. Neither the close-equity lock nor cooldown is connected
    /// to order execution until the later durable risk adapter is qualified.
    pub fn observe_v7_equity(
        &mut self,
        session: &DemoDispatchSession,
        history: &apexes_market_data::futures_demo_history::DemoMarkHistory,
    ) -> Result<V7EquityDiagnostic, DemoEquityError> {
        if self.stopped()
            || session.strategy_binding() != self.binding
            || self.binding.symbol() != history.symbol()
            || self.binding.leverage() != 2
            || self.binding.margin_mode() != MarginMode::Isolated
            || self.state.pending.is_some()
            || session.pending_order().is_some()
            || self.state.market_phase(&session.operator_snapshot()).ok()
                != Some(MarketPhase::Quiescent)
        {
            return Err(DemoEquityError::Scope);
        }
        let now = Utc::now();
        let account = session
            .strategy_quiescent_account(now)
            .map_err(|_| DemoEquityError::Account)?
            .ok_or(DemoEquityError::Account)?;
        if !account.matches_projection(self.state.wallet, self.state.position) {
            return Err(DemoEquityError::Account);
        }
        let (boundary, mark, observed) = completed_close(history, now.timestamp_millis())?;
        let basis = self
            .state
            .sdk_position()
            .map_err(|_| DemoEquityError::Accounting)?;
        self.v7_equity.observe(
            self.binding.symbol(),
            self.state.ledger,
            CloseInputs {
                wallet: self.state.wallet,
                position: self.state.position,
                average_entry: basis.map(|p| p.average_entry_price),
                last_fill_ms: self.state.last_trade.map(|(ms, _)| ms),
                boundary_ms: boundary,
                mark_close: mark,
                history_observed_ms: observed,
                account_received_ms: account.received_at().timestamp_millis(),
                evaluated_at_ms: now.timestamp_millis(),
            },
        )
    }

    /// Persist one native V7 diagnostic from the same owned session.
    /// Failure after consuming a close is intentionally not retryable:
    /// the next boundary must still agree with the last durable record.
    /// No runtime callback or order is generated by this API.
    pub fn checkpoint_v7(
        &mut self,
        session: &DemoDispatchSession,
        history: &apexes_market_data::futures_demo_history::DemoMarkHistory,
        frame: crate::futures_demo_momentum::PublicPriceFrame,
        directory: &std::path::Path,
        previous: Option<&crate::futures_demo_v7_checkpoint::SelectedCheckpoint>,
    ) -> Result<
        crate::futures_demo_v7_checkpoint::SelectedCheckpoint,
        crate::futures_demo_v7_checkpoint::CheckpointError,
    > {
        use crate::futures_demo_v7_checkpoint::{
            CheckpointError, CheckpointIdentity, next_checkpoint, persist,
        };
        use sha2::{Digest, Sha256};
        // Domain-separated fixed policy identity, pinned to the actual
        // leased owner (which already binds configuration and source).
        let policy_sha = format!("{:x}", Sha256::digest(b"apexes-v7-diagnostic-policy-v1"));
        let identity = CheckpointIdentity::new(
            self.binding.owner_sha256().into(),
            self.binding.epoch(),
            self.binding.session_id(),
            policy_sha,
        )?;
        let opening =
            crate::futures_demo_momentum::evaluate_opening_diagnostic(history, frame, session)
                .map_err(|_| CheckpointError::State)?;
        let equity = self
            .observe_v7_equity(session, history)
            .map_err(|_| CheckpointError::State)?;
        let record = next_checkpoint(&identity, previous, &opening, &equity)?;
        persist(directory, record)
    }

    pub(crate) fn checkpoint_v7_runtime(
        &mut self,
        session: &DemoDispatchSession,
        history: &apexes_market_data::futures_demo_history::DemoMarkHistory,
        frame: crate::futures_demo_momentum::PublicPriceFrame,
        directory: &std::path::Path,
        previous: Option<&crate::futures_demo_v7_checkpoint::SelectedCheckpoint>,
        evidence: &apexes_oms::futures_demo_ownership::recovery::RecoveryEvidence,
    ) -> Result<
        crate::futures_demo_v7_checkpoint::SelectedCheckpoint,
        crate::futures_demo_v7_checkpoint::CheckpointError,
    > {
        use crate::futures_demo_v7_checkpoint::{
            CheckpointError, CheckpointIdentity, next_checkpoint, persist,
        };
        use sha2::{Digest, Sha256};
        if !session.v7_enabled() {
            return Err(CheckpointError::State);
        }
        let policy_sha = format!("{:x}", Sha256::digest(b"apexes-v7-runtime-policy-v1"));
        let identity = CheckpointIdentity::new(
            self.binding.owner_sha256().into(),
            self.binding.epoch(),
            self.binding.session_id(),
            policy_sha,
        )?;
        let opening =
            crate::futures_demo_momentum::evaluate_opening_diagnostic(history, frame, session)
                .map_err(|_| CheckpointError::State)?;
        let equity = self
            .observe_v7_equity(session, history)
            .map_err(|_| CheckpointError::State)?;
        let mut record = next_checkpoint(&identity, previous, &opening, &equity)?;
        record.bind_oms(evidence)?;
        persist(directory, record)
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
    fn settled_equity_ledger_commits_only_after_verified_terminal_account() {
        let mut state = state();
        let i = intent(Side::Buy, dec!(2), false);
        let o = order(&i, 1, dec!(2), OrderStatus::Filled);
        ack(&mut state, i, &o);
        let f = fill(&o, 1, dec!(2), dec!(0.1), Decimal::ZERO);
        let prior = state.ledger;
        assert!(matches!(
            validate(
                &state,
                &o,
                std::slice::from_ref(&f),
                &account(dec!(100), dec!(2))
            ),
            Err(DemoLifecycleError::Account)
        ));
        assert_eq!(state.ledger, prior);
        let candidate = validate(&state, &o, &[f], &account(dec!(99.9), dec!(2))).unwrap();
        assert_eq!(state.ledger, prior);
        state.commit(o.id, candidate);
        assert_eq!(state.ledger.wallet().unwrap(), dec!(99.9));
        let i = intent(Side::Sell, dec!(2), true);
        let o = order(&i, 2, dec!(2), OrderStatus::Filled);
        ack(&mut state, i, &o);
        let f = fill(&o, 2, dec!(2), dec!(0.1), dec!(-0.1));
        let prior = state.ledger;
        let candidate = validate(&state, &o, &[f], &account(dec!(99.7), Decimal::ZERO)).unwrap();
        assert_eq!(state.ledger, prior);
        state.commit(o.id, candidate);
        assert_eq!(state.ledger.wallet().unwrap(), dec!(99.7));
        assert_eq!(state.position, Decimal::ZERO);
        assert!(state.sdk_position().unwrap().is_none());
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
    fn demo_account_callback_requires_matching_local_wallet_and_quantity() {
        use apexes_strategy::{DemoAccountAmounts, DemoAccountSource};
        #[derive(Default)]
        struct Probe(Option<DemoAccountAmounts>);
        impl Strategy for Probe {
            fn on_market_event(
                &mut self,
                event: &MarketEvent,
                ctx: &StrategyContext<'_>,
            ) -> Vec<OrderIntent> {
                self.0 = ctx
                    .market
                    .and_then(|m| m.demo_account(ctx.now))
                    .map(DemoAccountObservation::amounts);
                let capital = ctx.margin_capital(event).unwrap();
                let local = capital.local_allocation().unwrap();
                assert_eq!(
                    local.source,
                    apexes_strategy::MarginLedgerSource::OwnedDemoLedgerProjection
                );
                assert_eq!(
                    capital
                        .demo_account
                        .as_ref()
                        .map(DemoAccountObservation::amounts),
                    self.0
                );
                assert!(capital.venue_wallet.is_none() && capital.venue_position_risk.is_none());
                assert!(
                    ctx.capital.is_none() && ctx.health.is_none() && ctx.margin_status.is_empty()
                );
                Vec::new()
            }
        }
        let (instrument, event) = market_fixture();
        let mut probe = Probe::default();
        let at = now();
        let amounts = DemoAccountAmounts {
            wallet_usdt: dec!(100),
            available_usdt: dec!(99),
            isolated_wallet_usdt: Decimal::ZERO,
            position_quantity: Decimal::ZERO,
        };
        let account = DemoAccountObservation::new(
            instrument.symbol.clone(),
            DemoAccountSource::FlatStartup,
            at - Duration::seconds(1),
            at,
            amounts,
        )
        .unwrap();
        settled_decision(
            &mut probe,
            &instrument,
            &event,
            dec!(100),
            None,
            Some(&account),
            at,
        )
        .unwrap();
        assert_eq!(probe.0, Some(amounts));
        settled_decision(
            &mut probe,
            &instrument,
            &event,
            dec!(101),
            None,
            Some(&account),
            at,
        )
        .unwrap();
        assert_eq!(probe.0, None);
        let nonflat = DemoAccountObservation::new(
            instrument.symbol.clone(),
            DemoAccountSource::TerminalReconciliation,
            at,
            at,
            DemoAccountAmounts {
                position_quantity: dec!(-1),
                ..amounts
            },
        )
        .unwrap();
        settled_decision(
            &mut probe,
            &instrument,
            &event,
            dec!(100),
            None,
            Some(&nonflat),
            at,
        )
        .unwrap();
        assert_eq!(probe.0, None);
        let foreign = DemoAccountObservation::new(
            "ETHUSDT".into(),
            DemoAccountSource::FlatStartup,
            at,
            at,
            amounts,
        )
        .unwrap();
        settled_decision(
            &mut probe,
            &instrument,
            &event,
            dec!(100),
            None,
            Some(&foreign),
            at,
        )
        .unwrap();
        assert_eq!(probe.0, None);
        settled_decision(
            &mut probe,
            &instrument,
            &event,
            dec!(100),
            None,
            Some(&account),
            at + Duration::seconds(30),
        )
        .unwrap();
        assert_eq!(probe.0, None);
    }

    #[test]
    fn flat_callback_only_exposes_known_wallet_and_contract_metadata() {
        let (instrument, event) = market_fixture();
        let mut probe = MarketProbe::default();
        let result = settled_decision(
            &mut probe,
            &instrument,
            &event,
            dec!(100),
            None,
            None,
            now(),
        )
        .unwrap();
        assert_eq!(probe.seen, 1);
        assert_eq!(result.len(), 1);
        let mut wrong = instrument.clone();
        wrong.asset_class = AssetClass::Spot;
        assert!(matches!(
            settled_decision(&mut probe, &wrong, &event, dec!(100), None, None, now()),
            Err(DemoLifecycleError::Market)
        ));
        let mut wrong = instrument.clone();
        wrong.symbol = "ETHUSDT".into();
        assert!(matches!(
            settled_decision(&mut probe, &wrong, &event, dec!(100), None, None, now()),
            Err(DemoLifecycleError::Market)
        ));
        assert!(matches!(
            settled_decision(
                &mut probe,
                &instrument,
                &event,
                dec!(100),
                None,
                None,
                now() - Duration::milliseconds(1)
            ),
            Err(DemoLifecycleError::Market)
        ));
        assert!(matches!(
            settled_decision(&mut probe, &instrument, &event, dec!(-1), None, None, now()),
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
            settled_decision(
                &mut strategy,
                &instrument,
                &event,
                dec!(100),
                None,
                None,
                now(),
            )
            .unwrap()
        })
        .await
        .unwrap();
        assert_eq!(intents.len(), 1);
        assert!(state().scope.admits(&intents[0]));
        assert_eq!(intents[0].leverage, Some(dec!(2)));
        assert_eq!(intents[0].margin_mode, Some(MarginMode::Isolated));
    }

    #[tokio::test]
    async fn verified_demo_plan_round_trip_preserves_reduce_only_after_partial_opening() {
        use sha2::{Digest, Sha256};
        let source = include_str!("../../../deploy/strategy.futures-demo.example.drift");
        for (short, opening, closing, position) in [
            ("0", Side::Buy, Side::Sell, dec!(0.015)),
            ("1", Side::Sell, Side::Buy, dec!(-0.015)),
        ] {
            let directory = tempfile::tempdir().unwrap();
            std::fs::write(directory.path().join("demo.drift"), source).unwrap();
            let config = directory.path().join("demo.json");
            std::fs::write(
                &config,
                serde_json::to_vec(&serde_json::json!({
                    "product":"binance-usdm-demo",
                    "strategy_path":"demo.drift",
                    "source_sha256":format!("{:x}", Sha256::digest(source.as_bytes())),
                    "parameters":{"enabled":"1","quantity":"0.02","leverage":"2","short":short},
                    "symbol":"BTCUSDT","leverage":2,"margin_mode":"isolated",
                    "minimum_available_usdt":"100","max_order_notional_usdt":"50",
                    "max_position_notional_usdt":"100","fee_reserve_rate":"0.01",
                    "credential_sha256":"a".repeat(64),"migration_database_sha256":"b".repeat(64),
                    "runtime_database_sha256":"c".repeat(64)
                }))
                .unwrap(),
            )
            .unwrap();
            let plan = crate::futures_demo_plan::FuturesDemoPlan::load(&config)
                .await
                .unwrap();
            assert!(!plan.summary.strategy_execution_enabled);
            let mut strategy = plan.into_strategy();
            // No runtime DB, venue, or real dispatch: the real compiled
            // strategy is retained from the actual product-scoped plan.
            tokio::task::spawn_blocking(move || {
                let (instrument, event) = market_fixture();
                let mut state = state();
                let intents = settled_decision(
                    &mut strategy,
                    &instrument,
                    &event,
                    state.wallet,
                    state.sdk_position().unwrap(),
                    None,
                    now(),
                )
                .unwrap();
                let opening_intent = latch_market_decision(&mut state, intents, 1, now())
                    .unwrap()
                    .unwrap();
                assert_eq!(opening_intent.intent().side, opening);
                assert!(!opening_intent.intent().reduce_only);
                let open_order = order(
                    opening_intent.intent(),
                    1,
                    dec!(0.015),
                    OrderStatus::Cancelled,
                );
                state
                    .submitted(DemoDispatchOutcome::Acknowledged {
                        order_id: open_order.id,
                        exchange_id: 1,
                    })
                    .unwrap();
                let opening_fill = fill(&open_order, 1, dec!(0.015), dec!(0.01), Decimal::ZERO);
                let candidate = validate(
                    &state,
                    &open_order,
                    &[opening_fill],
                    &account(dec!(99.99), position),
                )
                .unwrap();
                state.commit(open_order.id, candidate);
                assert_eq!(state.position, position);

                let intents = settled_decision(
                    &mut strategy,
                    &instrument,
                    &event,
                    state.wallet,
                    state.sdk_position().unwrap(),
                    None,
                    now(),
                )
                .unwrap();
                assert_eq!(intents.len(), 1);
                assert!(intents[0].reduce_only);
                assert_eq!(intents[0].side, closing);
                assert_eq!(intents[0].quantity, position.abs());
                let close = latch_market_decision(&mut state, intents, 2, now())
                    .unwrap()
                    .unwrap();
                assert!(close.intent().reduce_only);
                let close_order = order(close.intent(), 2, position.abs(), OrderStatus::Filled);
                state
                    .submitted(DemoDispatchOutcome::Acknowledged {
                        order_id: close_order.id,
                        exchange_id: 2,
                    })
                    .unwrap();
                let close_fill = fill(&close_order, 2, position.abs(), dec!(0.01), Decimal::ZERO);
                let candidate = validate(
                    &state,
                    &close_order,
                    &[close_fill],
                    &account(dec!(99.98), Decimal::ZERO),
                )
                .unwrap();
                state.commit(close_order.id, candidate);
                assert_eq!(state.wallet, dec!(99.98));
                assert!(state.sdk_position().unwrap().is_none());
                assert!(
                    settled_decision(
                        &mut strategy,
                        &instrument,
                        &event,
                        state.wallet,
                        state.sdk_position().unwrap(),
                        None,
                        now()
                    )
                    .unwrap()
                    .is_empty()
                );
            })
            .await
            .unwrap();
        }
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

    fn remote_snapshot(state: &State, phase: DemoOperatorState) -> DemoOperatorSnapshot {
        let submitted = state.pending.as_ref().and_then(|p| p.submitted);
        DemoOperatorSnapshot {
            state: phase,
            pending_order: submitted.map(|(id, _)| id),
            verified_exchange_id: submitted.and_then(|(_, ack)| ack),
            cancel_attempted: false,
            position_quantity: state.position,
            durable_unresolved: matches!(
                phase,
                DemoOperatorState::Ready | DemoOperatorState::Working
            ),
        }
    }

    #[test]
    fn market_phase_requires_actual_matching_gateway_pending_identity() {
        let mut state = state();
        assert_eq!(
            state.market_phase(&remote_snapshot(&state, DemoOperatorState::Observing)),
            Ok(MarketPhase::Quiescent)
        );
        let i = intent(Side::Buy, dec!(1), false);
        let o = order(&i, 1, dec!(1), OrderStatus::Filled);
        state.begin(i.clone(), now()).unwrap();
        assert_eq!(
            state.market_phase(&remote_snapshot(&state, DemoOperatorState::Working)),
            Err(DemoLifecycleError::Pending)
        );
        state
            .submitted(DemoDispatchOutcome::Acknowledged {
                order_id: o.id,
                exchange_id: 1,
            })
            .unwrap();
        let working = remote_snapshot(&state, DemoOperatorState::Working);
        assert_eq!(state.market_phase(&working), Ok(MarketPhase::Working(o.id)));
        let mut wrong = working.clone();
        wrong.pending_order = Some(OrderId(Uuid::new_v4()));
        assert_eq!(
            state.market_phase(&wrong),
            Err(DemoLifecycleError::Evidence)
        );
        let mut wrong = working.clone();
        wrong.verified_exchange_id = Some(2);
        assert_eq!(
            state.market_phase(&wrong),
            Err(DemoLifecycleError::Evidence)
        );
        let mut wrong = working.clone();
        wrong.cancel_attempted = true;
        assert_eq!(
            state.market_phase(&wrong),
            Err(DemoLifecycleError::Evidence)
        );
        let mut wrong = working.clone();
        wrong.durable_unresolved = false;
        assert_eq!(
            state.market_phase(&wrong),
            Err(DemoLifecycleError::Evidence)
        );
        let mut wrong = working.clone();
        wrong.position_quantity = dec!(1);
        assert_eq!(state.market_phase(&wrong), Err(DemoLifecycleError::Account));
        for phase in [
            DemoOperatorState::Ready,
            DemoOperatorState::Draining,
            DemoOperatorState::Stopped,
        ] {
            assert_eq!(
                state.market_phase(&remote_snapshot(&state, phase)),
                Err(DemoLifecycleError::Pending)
            );
        }
    }

    #[test]
    fn uncertain_submission_can_only_suppress_until_positively_settled() {
        let mut state = state();
        let i = intent(Side::Buy, dec!(1), false);
        let o = order(&i, 1, Decimal::ZERO, OrderStatus::Cancelled);
        state.begin(i, now()).unwrap();
        state
            .submitted(DemoDispatchOutcome::Uncertain { order_id: o.id })
            .unwrap();
        let mut working = remote_snapshot(&state, DemoOperatorState::Working);
        assert_eq!(state.market_phase(&working), Ok(MarketPhase::Working(o.id)));
        working.verified_exchange_id = Some(1);
        assert_eq!(state.market_phase(&working), Ok(MarketPhase::Working(o.id)));
        working.verified_exchange_id = Some(0);
        assert_eq!(
            state.market_phase(&working),
            Err(DemoLifecycleError::Evidence)
        );
        let candidate = validate(&state, &o, &[], &account(dec!(100), Decimal::ZERO)).unwrap();
        state.commit(o.id, candidate);
        assert_eq!(
            state.market_phase(&remote_snapshot(&state, DemoOperatorState::Ready)),
            Ok(MarketPhase::Quiescent)
        );
        assert!(state.sdk_position().unwrap().is_none());
    }

    #[test]
    fn rejected_terminal_account_does_not_publish_local_entry_model() {
        let mut state = state();
        let i = intent(Side::Buy, dec!(2), false);
        let o = order(&i, 1, dec!(2), OrderStatus::Filled);
        ack(&mut state, i, &o);
        let f = fill(&o, 1, dec!(1), dec!(0.1), Decimal::ZERO);
        let mut g = fill(&o, 2, dec!(1), dec!(0.1), Decimal::ZERO);
        g.fill.price = dec!(20);
        let fills = [f, g];
        assert!(matches!(
            validate(&state, &o, &fills, &account(dec!(99), dec!(2))),
            Err(DemoLifecycleError::Account)
        ));
        assert!(state.sdk_position().unwrap().is_none());
        let candidate = validate(&state, &o, &fills, &account(dec!(99.8), dec!(2))).unwrap();
        assert!(state.sdk_position().unwrap().is_none());
        state.commit(o.id, candidate);
        let p = state.sdk_position().unwrap().unwrap();
        assert_eq!(p.quantity, dec!(2));
        assert_eq!(p.average_entry_price, dec!(15));
        assert_eq!(p.allocated_margin, dec!(15));
        assert_eq!(state.wallet, dec!(99.8));
    }

    struct NonflatProbe {
        expected: Position,
        wallet: Decimal,
        calls: usize,
    }
    impl Strategy for NonflatProbe {
        fn on_market_event(
            &mut self,
            event: &MarketEvent,
            ctx: &StrategyContext<'_>,
        ) -> Vec<OrderIntent> {
            self.calls += 1;
            assert_eq!(ctx.positions.get(event.symbol()), Some(&self.expected));
            assert_eq!(ctx.ledger_balance("USDT"), Some(self.wallet));
            assert!(ctx.margin_status.is_empty());
            assert!(ctx.event_margin(event).is_none());
            assert!(ctx.capital.is_none() && ctx.costs.is_none() && ctx.health.is_none());
            assert!(ctx.open_orders.is_empty());
            vec![intent(
                if self.expected.quantity > Decimal::ZERO {
                    Side::Sell
                } else {
                    Side::Buy
                },
                self.expected.quantity.abs(),
                true,
            )]
        }
    }

    #[test]
    fn settled_nonflat_context_exposes_local_position_not_invented_collateral() {
        let (instrument, event) = market_fixture();
        for (side, signed) in [(Side::Buy, dec!(2)), (Side::Sell, dec!(-2))] {
            let mut state = state();
            let i = intent(side, dec!(2), false);
            let o = order(&i, 1, dec!(2), OrderStatus::Filled);
            ack(&mut state, i, &o);
            let f = fill(&o, 1, dec!(2), dec!(0.1), Decimal::ZERO);
            let candidate = validate(&state, &o, &[f], &account(dec!(99.9), signed)).unwrap();
            state.commit(o.id, candidate);
            let p = state.sdk_position().unwrap().unwrap();
            let mut probe = NonflatProbe {
                expected: p.clone(),
                wallet: state.wallet,
                calls: 0,
            };
            let intents = settled_decision(
                &mut probe,
                &instrument,
                &event,
                state.wallet,
                Some(p.clone()),
                None,
                now(),
            )
            .unwrap();
            assert_eq!(probe.calls, 1);
            assert_eq!(intents.len(), 1);
            assert!(intents[0].reduces_position(&p));
            let decision = latch_market_decision(&mut state, intents, 1, now())
                .unwrap()
                .unwrap();
            assert!(decision.intent().reduce_only);
        }
    }

    #[test]
    fn invalid_nonflat_metadata_cannot_reach_strategy() {
        let (instrument, event) = market_fixture();
        let position = Position {
            symbol: "BTCUSDT".into(),
            quantity: dec!(1),
            average_entry_price: dec!(10),
            allocated_margin: dec!(5),
            leverage: Some(dec!(2)),
            margin_mode: Some(MarginMode::Isolated),
        };
        let mut probe = NonflatProbe {
            expected: position.clone(),
            wallet: dec!(100),
            calls: 0,
        };
        let mut variants = vec![];
        let mut p = position.clone();
        p.symbol = "ETHUSDT".into();
        variants.push(p);
        let mut p = position.clone();
        p.quantity = Decimal::ZERO;
        variants.push(p);
        let mut p = position.clone();
        p.average_entry_price = Decimal::ZERO;
        variants.push(p);
        let mut p = position.clone();
        p.allocated_margin = Decimal::ZERO;
        variants.push(p);
        let mut p = position.clone();
        p.leverage = None;
        variants.push(p);
        let mut p = position.clone();
        p.margin_mode = None;
        variants.push(p);
        for p in variants {
            assert!(matches!(
                settled_decision(
                    &mut probe,
                    &instrument,
                    &event,
                    dec!(100),
                    Some(p),
                    None,
                    now()
                ),
                Err(DemoLifecycleError::Account)
            ));
        }
        assert_eq!(probe.calls, 0);
    }
}
