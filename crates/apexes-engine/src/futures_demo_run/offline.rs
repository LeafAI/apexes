//! Scripted integration fixtures for the actual active/drain orchestration.
//! No fixture creates a gateway session or fabricates sealed venue evidence.
use super::*;
use apexes_core::{AssetClass, MarginMode, OrderId, OrderType, Side, Venue};
use apexes_gateway_binance::futures_demo_account::dispatch::DemoOperatorState;
use apexes_strategy::OrderRouting;
use rust_decimal::Decimal;
use std::{
    collections::VecDeque,
    future::pending,
    sync::{Arc, Mutex},
};
use uuid::Uuid;

#[derive(Clone, Copy, Debug)]
enum Market {
    NoIntent,
    Decide,
    StopDuringDecision,
    SlowDecision,
}
#[derive(Clone, Copy, Debug)]
enum Update {
    Partial,
    Terminal,
}
#[derive(Clone, Copy, Debug)]
enum Event {
    Market(Market),
    Private(Update),
    MarketFailed,
    PrivateFailed,
}
#[derive(Clone, Copy)]
enum Cancel {
    Ack,
    Uncertain,
    Terminal,
}

fn order_id() -> OrderId {
    OrderId(Uuid::from_u128(1))
}
fn intent() -> OrderIntent {
    OrderIntent {
        symbol: "BTCUSDT".into(),
        venue: Venue::Binance,
        asset_class: AssetClass::Perpetual,
        side: Side::Buy,
        order_type: OrderType::Market,
        quantity: Decimal::ONE,
        price: None,
        stop_price: None,
        leverage: Some(Decimal::from(2)),
        margin_mode: Some(MarginMode::Isolated),
        reduce_only: false,
        routing: OrderRouting::Fixed,
        execution_algo: None,
    }
}

type Transcript = Arc<Mutex<Vec<&'static str>>>;
struct Fixture {
    events: VecDeque<Event>,
    staged: Option<Update>,
    transcript: Transcript,
    stop: watch::Sender<bool>,
    latched: bool,
    pending: bool,
    armed: bool,
    draining: bool,
    stopped: bool,
    uncertain: bool,
    cancel: Cancel,
    cancel_attempted: bool,
    lookup: Update,
    callback_failure: bool,
    finish_failure: bool,
    private_failure: bool,
}
impl Fixture {
    fn new(events: impl IntoIterator<Item = Event>) -> (Self, watch::Receiver<bool>, Transcript) {
        let (stop, rx) = watch::channel(false);
        let transcript = Transcript::default();
        (
            Self {
                events: events.into_iter().collect(),
                staged: None,
                transcript: transcript.clone(),
                stop,
                latched: false,
                pending: false,
                armed: false,
                draining: false,
                stopped: false,
                uncertain: false,
                cancel: Cancel::Ack,
                cancel_attempted: false,
                lookup: Update::Partial,
                callback_failure: false,
                finish_failure: false,
                private_failure: false,
            },
            rx,
            transcript,
        )
    }
    fn log(&self, name: &'static str) {
        self.transcript.lock().unwrap().push(name);
    }
    fn apply(&mut self, update: Update) -> Update {
        assert!(self.pending, "unexpected private order update");
        if matches!(update, Update::Terminal) {
            self.pending = false;
            self.log("terminal_durable");
        } else {
            self.log("partial_durable");
        }
        update
    }
}
impl RunDriver for Fixture {
    type Observation = Market;
    type Update = Update;

    async fn wake(&mut self, stop: &mut watch::Receiver<bool>, end: Instant) -> Wake<Market> {
        let event = self.events.front().copied();
        // Simulate only the readiness boundary. Durable processing happens
        // in process(), outside the same production select_readiness().
        let result = select_readiness(
            async {
                match event {
                    Some(Event::Private(_)) => Ok(()),
                    Some(Event::PrivateFailed) => Err(DemoDispatchError::Stream),
                    _ => pending().await,
                }
            },
            async {
                match event {
                    Some(Event::Market(market)) => Ok(market),
                    Some(Event::MarketFailed) => Err(DemoMarketError::Transport),
                    _ => pending().await,
                }
            },
            stop,
            end,
        )
        .await;
        match result {
            Wake::Private(Ok(())) => {
                let Some(Event::Private(update)) = self.events.pop_front() else {
                    panic!("private readiness mismatch")
                };
                self.staged = Some(update);
                self.log("staged");
            }
            Wake::Private(Err(_)) => {
                self.events.pop_front();
                self.private_failure = true;
            }
            Wake::Market(_) => {
                self.events.pop_front();
            }
            Wake::Stop(_) => {}
        }
        result
    }
    async fn stage(&mut self) -> Result<(), DemoDispatchError> {
        if self.private_failure {
            return Err(DemoDispatchError::Stream);
        }
        if self.staged.is_some() {
            return Ok(());
        }
        // Public feed is stopped. Do not replay or deliver market events.
        while let Some(event) = self.events.pop_front() {
            match event {
                Event::Private(update) => {
                    self.staged = Some(update);
                    self.log("staged");
                    return Ok(());
                }
                Event::PrivateFailed => {
                    self.private_failure = true;
                    return Err(DemoDispatchError::Stream);
                }
                _ => {}
            }
        }
        pending().await
    }
    async fn process(&mut self) -> Result<Update, DemoDispatchError> {
        let update = self
            .staged
            .take()
            .expect("durable processing without readiness");
        self.log("process");
        Ok(self.apply(update))
    }
    async fn observe(&mut self, market: Market) -> Result<RunStep, DemoLifecycleError> {
        assert!(!self.draining && !self.stopped);
        if self.pending {
            self.log("suppressed");
            return Ok(RunStep::Suppressed);
        }
        assert!(!self.latched, "replay of unresolved intent");
        self.log("market_callback");
        match market {
            Market::NoIntent => Ok(RunStep::NoIntent),
            Market::SlowDecision => {
                tokio::time::sleep(Duration::from_secs(6)).await;
                self.latched = true;
                Ok(RunStep::Decision(Box::new(intent())))
            }
            Market::StopDuringDecision => {
                self.stop.send(true).unwrap();
                self.latched = true;
                Ok(RunStep::Decision(Box::new(intent())))
            }
            Market::Decide => {
                self.latched = true;
                Ok(RunStep::Decision(Box::new(intent())))
            }
        }
    }
    async fn dispatch(
        &mut self,
        submitted: &OrderIntent,
        deadline: Instant,
        stop: &watch::Receiver<bool>,
    ) -> Result<DemoDispatchOutcome, DemoDispatchError> {
        assert!(self.latched && !self.pending && !self.draining && !self.stopped);
        assert!(!requested(stop) && Instant::now() < deadline);
        assert_eq!(submitted.symbol, intent().symbol);
        self.log("dispatch");
        self.armed = true;
        self.pending = true;
        Ok(if self.uncertain {
            DemoDispatchOutcome::Uncertain {
                order_id: order_id(),
            }
        } else {
            DemoDispatchOutcome::Acknowledged {
                order_id: order_id(),
                exchange_id: 7,
            }
        })
    }
    fn record_submission(
        &mut self,
        outcome: DemoDispatchOutcome,
    ) -> Result<(), DemoLifecycleError> {
        assert!(self.pending && self.latched);
        match outcome {
            DemoDispatchOutcome::Acknowledged {
                order_id: id,
                exchange_id,
            } => {
                assert_eq!(id, order_id());
                assert_eq!(exchange_id, 7);
                self.log("ack");
            }
            DemoDispatchOutcome::Uncertain { order_id: id } => {
                assert_eq!(id, order_id());
                self.log("uncertain");
            }
        }
        Ok(())
    }
    fn pending_attempt(&self) -> bool {
        self.latched
    }
    fn pending_order(&self) -> bool {
        self.pending
    }
    fn stopped(&self) -> bool {
        self.stopped
    }
    fn abandon(&mut self) {
        self.stopped = true;
        self.log("abandon");
    }
    fn begin_drain(&mut self) {
        self.draining = true;
        self.log("drain");
    }
    fn quiet(&self) -> Result<bool, DemoDispatchError> {
        assert!(self.draining);
        if self.private_failure {
            return Err(DemoDispatchError::Stream);
        }
        Ok(!self.pending
            && self.staged.is_none()
            && !self
                .events
                .iter()
                .any(|e| matches!(e, Event::Private(_) | Event::PrivateFailed)))
    }
    fn snapshot(&self) -> DemoOperatorSnapshot {
        DemoOperatorSnapshot {
            state: if self.private_failure {
                DemoOperatorState::Stopped
            } else {
                DemoOperatorState::Draining
            },
            pending_order: self.pending.then(order_id),
            verified_exchange_id: (self.pending && !self.uncertain).then_some(7),
            cancel_attempted: self.cancel_attempted,
            position_quantity: Decimal::ZERO,
            durable_unresolved: self.armed,
        }
    }
    async fn cancel(&mut self) -> Result<RunCancel<Update>, DemoDispatchError> {
        assert!(self.draining && self.pending && !self.cancel_attempted);
        self.cancel_attempted = true;
        self.log("cancel");
        Ok(match self.cancel {
            Cancel::Ack => RunCancel::Acknowledged,
            Cancel::Uncertain => RunCancel::Uncertain,
            Cancel::Terminal => RunCancel::AlreadySettled(Box::new(self.apply(Update::Terminal))),
        })
    }
    async fn reconcile(&mut self) -> Result<Update, DemoDispatchError> {
        assert!(self.draining && self.pending);
        self.log("lookup");
        if self.private_failure {
            return Err(DemoDispatchError::Stream);
        }
        Ok(self.apply(self.lookup))
    }
    fn terminal(update: &Update) -> bool {
        matches!(update, Update::Terminal)
    }
    async fn settle(&mut self, update: Update) -> Result<(), DemoLifecycleError> {
        assert!(
            matches!(update, Update::Terminal) && !self.pending && self.latched && !self.stopped
        );
        self.log("terminal_callback");
        if self.callback_failure {
            return Err(DemoLifecycleError::Callback);
        }
        self.latched = false;
        Ok(())
    }
    async fn finish_read_only(self) -> Result<(), DemoDispatchError> {
        assert!(!self.armed && !self.pending && self.draining && self.stopped);
        self.log("release");
        if self.finish_failure {
            Err(DemoDispatchError::Durable)
        } else {
            Ok(())
        }
    }
}

fn bounds(orders: u64, events: u64, policy: DemoDrainPolicy) -> DemoRunLimits {
    DemoRunLimits::new(
        Duration::from_secs(30),
        Duration::from_secs(3),
        orders,
        events,
        policy,
    )
    .unwrap()
}
fn events(log: &Transcript) -> Vec<&'static str> {
    log.lock().unwrap().clone()
}

#[tokio::test(start_paused = true)]
async fn full_run_waits_for_terminal_after_order_budget_and_suppresses_partial_market() {
    let (fixture, stop, log) = Fixture::new([
        Event::Market(Market::Decide),
        Event::Private(Update::Partial),
        Event::Market(Market::Decide),
        Event::Private(Update::Terminal),
        Event::Market(Market::Decide),
    ]);
    let report = run_owned(fixture, bounds(1, 10, DemoDrainPolicy::ObserveOnly), stop).await;
    assert_eq!(report.reason, DemoStopReason::OrderLimit);
    assert_eq!(report.drain, DemoDrainResult::ArmedRetained);
    assert_eq!(report.counts.dispatch_attempts, 1);
    assert_eq!(report.counts.market_observations, 2);
    assert_eq!(report.counts.suppressed_market_observations, 1);
    assert_eq!(report.counts.terminal_receipts, 1);
    assert_eq!(report.counts.terminal_notifications, 1);
    assert_eq!(
        events(&log),
        [
            "market_callback",
            "dispatch",
            "ack",
            "staged",
            "process",
            "partial_durable",
            "suppressed",
            "staged",
            "process",
            "terminal_durable",
            "terminal_callback",
            "drain",
            "abandon"
        ]
    );
}

#[tokio::test(start_paused = true)]
async fn uncertain_submission_settles_only_on_positive_private_evidence() {
    let (mut fixture, stop, log) = Fixture::new([
        Event::Market(Market::Decide),
        Event::Market(Market::Decide),
        Event::Private(Update::Terminal),
    ]);
    fixture.uncertain = true;
    let report = run_owned(fixture, bounds(1, 10, DemoDrainPolicy::ObserveOnly), stop).await;
    assert_eq!(report.reason, DemoStopReason::OrderLimit);
    assert_eq!(report.counts.uncertain_acknowledgments, 1);
    assert_eq!(report.counts.dispatch_attempts, 1);
    assert_eq!(report.counts.terminal_notifications, 1);
    assert_eq!(report.drain, DemoDrainResult::ArmedRetained);
    assert_eq!(events(&log).iter().filter(|&&e| e == "dispatch").count(), 1);
}

#[tokio::test(start_paused = true)]
async fn public_failure_drains_owned_order_without_cancel_under_observe_policy() {
    let (fixture, stop, log) = Fixture::new([
        Event::Market(Market::Decide),
        Event::MarketFailed,
        Event::Private(Update::Terminal),
    ]);
    let report = run_owned(fixture, bounds(2, 10, DemoDrainPolicy::ObserveOnly), stop).await;
    assert_eq!(
        report.reason,
        DemoStopReason::Market(DemoMarketError::Transport)
    );
    assert_eq!(report.cancellation, DemoCancelResult::NotAttempted);
    assert_eq!(report.drain, DemoDrainResult::ArmedRetained);
    assert_eq!(report.counts.terminal_notifications, 1);
    assert_eq!(
        events(&log),
        [
            "market_callback",
            "dispatch",
            "ack",
            "drain",
            "lookup",
            "partial_durable",
            "staged",
            "process",
            "terminal_durable",
            "terminal_callback",
            "abandon"
        ]
    );
}

#[tokio::test(start_paused = true)]
async fn explicit_cancel_ack_is_not_terminal_and_drain_timeout_retains_order() {
    let (fixture, stop, log) = Fixture::new([Event::Market(Market::Decide), Event::MarketFailed]);
    let report = run_owned(
        fixture,
        bounds(2, 10, DemoDrainPolicy::CancelOwnedOrder),
        stop,
    )
    .await;
    assert_eq!(report.cancellation, DemoCancelResult::Acknowledged);
    assert_eq!(report.drain, DemoDrainResult::Unresolved);
    assert_eq!(report.last_snapshot.pending_order, Some(order_id()));
    assert_eq!(report.counts.terminal_receipts, 0);
    assert_eq!(report.counts.terminal_notifications, 0);
    assert_eq!(
        events(&log),
        [
            "market_callback",
            "dispatch",
            "ack",
            "drain",
            "cancel",
            "lookup",
            "partial_durable",
            "abandon"
        ]
    );
}

#[tokio::test(start_paused = true)]
async fn already_settled_cancel_lookup_does_not_cancel_or_reconcile_again() {
    let (mut fixture, stop, log) =
        Fixture::new([Event::Market(Market::Decide), Event::MarketFailed]);
    fixture.cancel = Cancel::Terminal;
    let report = run_owned(
        fixture,
        bounds(2, 10, DemoDrainPolicy::CancelOwnedOrder),
        stop,
    )
    .await;
    assert_eq!(report.cancellation, DemoCancelResult::AlreadySettled);
    assert_eq!(report.drain, DemoDrainResult::ArmedRetained);
    assert_eq!(report.counts.terminal_notifications, 1);
    assert_eq!(
        events(&log),
        [
            "market_callback",
            "dispatch",
            "ack",
            "drain",
            "cancel",
            "terminal_durable",
            "terminal_callback",
            "abandon"
        ]
    );
}

#[tokio::test(start_paused = true)]
async fn uncertain_cancel_can_settle_by_lookup_without_retry() {
    let (mut fixture, stop, log) =
        Fixture::new([Event::Market(Market::Decide), Event::MarketFailed]);
    fixture.cancel = Cancel::Uncertain;
    fixture.lookup = Update::Terminal;
    let report = run_owned(
        fixture,
        bounds(2, 10, DemoDrainPolicy::CancelOwnedOrder),
        stop,
    )
    .await;
    assert_eq!(report.cancellation, DemoCancelResult::Uncertain);
    assert_eq!(report.drain, DemoDrainResult::ArmedRetained);
    assert_eq!(report.counts.terminal_notifications, 1);
    assert_eq!(events(&log).iter().filter(|&&e| e == "cancel").count(), 1);
}

#[tokio::test(start_paused = true)]
async fn stop_during_callback_abandons_intent_and_releases_only_unarmed_session() {
    let (fixture, stop, log) = Fixture::new([
        Event::Market(Market::StopDuringDecision),
        Event::Market(Market::Decide),
    ]);
    let report = run_owned(fixture, bounds(2, 10, DemoDrainPolicy::ObserveOnly), stop).await;
    assert_eq!(report.reason, DemoStopReason::Requested);
    assert_eq!(report.counts.abandoned_decisions, 1);
    assert_eq!(report.counts.dispatch_attempts, 0);
    assert_eq!(report.drain, DemoDrainResult::ReadOnlyReleased);
    assert_eq!(
        events(&log),
        ["market_callback", "drain", "abandon", "release"]
    );
}

#[tokio::test(start_paused = true)]
async fn callback_timeout_does_not_dispatch_or_reuse_strategy() {
    let (fixture, stop, log) = Fixture::new([
        Event::Market(Market::SlowDecision),
        Event::Market(Market::Decide),
    ]);
    let report = run_owned(fixture, bounds(2, 10, DemoDrainPolicy::ObserveOnly), stop).await;
    assert_eq!(report.reason, DemoStopReason::CallbackDeadline);
    assert_eq!(
        report.callback_error,
        Some(DemoStopReason::CallbackDeadline)
    );
    assert_eq!(report.counts.dispatch_attempts, 0);
    assert_eq!(
        events(&log),
        ["market_callback", "drain", "abandon", "abandon", "release"]
    );
}

#[tokio::test(start_paused = true)]
async fn terminal_callback_failure_preserves_receipt_and_does_not_replay() {
    let (mut fixture, stop, log) = Fixture::new([
        Event::Market(Market::Decide),
        Event::Private(Update::Terminal),
        Event::Market(Market::Decide),
    ]);
    fixture.callback_failure = true;
    let report = run_owned(fixture, bounds(2, 10, DemoDrainPolicy::ObserveOnly), stop).await;
    assert_eq!(
        report.reason,
        DemoStopReason::Lifecycle(DemoLifecycleError::Callback)
    );
    assert_eq!(report.callback_error, Some(report.reason));
    assert_eq!(report.drain, DemoDrainResult::ArmedRetained);
    assert_eq!(report.counts.terminal_receipts, 1);
    assert_eq!(report.counts.terminal_notifications, 0);
    assert_eq!(
        events(&log)
            .iter()
            .filter(|&&e| e == "terminal_callback")
            .count(),
        1
    );
}

#[tokio::test(start_paused = true)]
async fn private_stream_loss_preserves_marker_and_refuses_release() {
    let (fixture, stop, log) = Fixture::new([Event::Market(Market::Decide), Event::PrivateFailed]);
    let report = run_owned(fixture, bounds(2, 10, DemoDrainPolicy::ObserveOnly), stop).await;
    assert_eq!(
        report.reason,
        DemoStopReason::Dispatch(DemoDispatchError::Stream)
    );
    assert_eq!(
        report.drain,
        DemoDrainResult::Failed(DemoDispatchError::Stream)
    );
    assert!(report.last_snapshot.durable_unresolved);
    assert_eq!(report.counts.terminal_receipts, 0);
    assert!(!events(&log).contains(&"release"));
}

#[tokio::test(start_paused = true)]
async fn market_budget_no_intent_and_failed_release_not_reported_as_success() {
    let (mut fixture, stop, log) = Fixture::new([
        Event::Market(Market::NoIntent),
        Event::Market(Market::Decide),
    ]);
    fixture.finish_failure = true;
    let report = run_owned(fixture, bounds(2, 1, DemoDrainPolicy::ObserveOnly), stop).await;
    assert_eq!(report.reason, DemoStopReason::MarketLimit);
    assert_eq!(report.counts.market_callbacks, 1);
    assert_eq!(report.counts.dispatch_attempts, 0);
    assert_eq!(
        report.drain,
        DemoDrainResult::Failed(DemoDispatchError::Durable)
    );
    assert_eq!(
        events(&log),
        ["market_callback", "drain", "abandon", "release"]
    );
}
