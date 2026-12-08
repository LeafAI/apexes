//! Actual shared runner, consumer clock, trusted Drift interpreter, and
//! retained pending-timer evidence. All events/execution are disposable.
use apexes_backtest::{
    MatchingEngine,
    clock::{BacktestClock, LiveObservationPolicy, ReplaySpeed},
    cost_model::{CostModel, FlatFeeSchedule},
    ems_adapter::MatchingEngineChildOrderSink,
    order_executor_adapter::{
        BacktestLiquidationPolicy, MatchingEngineOrderExecutor, NeverFillSupplementalFillSource,
    },
    report::BacktestReport,
    timer_observations::{CapturedPendingTimers, qualify_pending_timer_replay},
    unified_loop::{UnifiedLoopConfig, run_unified_event_loop_with_pending_timer_capture_on_stop},
};
use apexes_core::{
    ApexesError, AssetClass, Instrument, MarketEvent, MarketType, TradeEvent, Venue,
};
use apexes_strategy::{
    OrderIntent, PriceAndFeeScorer, Strategy, StrategyContext,
    drift_dsl::DriftScriptStrategy,
    timer::{TimerError, TimerObservation, TimerRegistration, TimerScheduleState},
};
use chrono::{DateTime, TimeDelta, Utc};
use futures::stream::BoxStream;
use rust_decimal::Decimal;
use sha2::{Digest, Sha256};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::sync::{mpsc, oneshot};

const SYMBOL: &str = "BTCUSDT";
const SOURCE: &str = r#"
let apexes_timer_capacity = 4;
let awake = false;
let market_seen = false;
function on_timer_start(ctx) {
    return [{name:"wake", after_ms:20}, {name:"old", after_ms:120000}];
}
function on_timer(observation, ctx) {
    if (observation.name == "wake" && observation.id == "1") {
        awake = true;
        return [];
    }
    if (observation.name == "next" && market_seen) {
        return [{name:"final", after_ms:120000}];
    }
    return [];
}
function on_market_event(event, ctx) {
    if (awake && event.symbol == "BTCUSDT") {
        market_seen = true;
    }
    return [];
}
function on_timer_market(event, ctx) {
    if (market_seen && ctx.pending[0].name == "old") {
        return [{name:"old", cancel:true}, {name:"next", after_ms:20}];
    }
    return [];
}
"#;

#[derive(Debug, Clone, PartialEq)]
enum Notice {
    Started(DateTime<Utc>),
    Timer(TimerObservation),
    Market(MarketEvent, DateTime<Utc>),
    Updated,
}

type Trace = Arc<Mutex<Vec<Notice>>>;

// Only observe successful real callbacks, with an optional notification
// channel to the test driver. Scheduling and decisions are exclusively
// delegated to the selected Drift script, not emulated in this adapter.
struct Probe {
    script: DriftScriptStrategy,
    trace: Trace,
    notify: Option<mpsc::UnboundedSender<Notice>>,
}

impl Probe {
    fn new(source: &str, trace: Trace) -> Self {
        let hash = format!("{:x}", Sha256::digest(source.as_bytes()));
        Self {
            script: DriftScriptStrategy::from_verified_source(source, &hash).unwrap(),
            trace,
            notify: None,
        }
    }

    fn note(&self, notice: Notice) {
        self.trace.lock().unwrap().push(notice.clone());
        if let Some(tx) = &self.notify {
            let _ = tx.send(notice);
        }
    }
}

impl Strategy for Probe {
    fn timer_capacity(&self) -> Option<usize> {
        self.script.timer_capacity()
    }

    fn initialize_timers(
        &mut self,
        schedule: &mut TimerRegistration<'_>,
    ) -> Result<(), TimerError> {
        self.script.initialize_timers(schedule)?;
        self.note(Notice::Started(schedule.watermark()));
        Ok(())
    }

    fn on_timer(
        &mut self,
        observation: TimerObservation,
        schedule: &mut TimerRegistration<'_>,
    ) -> Result<(), TimerError> {
        self.script.on_timer(observation, schedule)?;
        self.note(Notice::Timer(observation));
        Ok(())
    }

    fn on_market_event(
        &mut self,
        event: &MarketEvent,
        ctx: &StrategyContext<'_>,
    ) -> Vec<OrderIntent> {
        let result = self.script.on_market_event(event, ctx);
        assert!(
            result.is_empty(),
            "notification-only fixture emitted an order"
        );
        self.note(Notice::Market(event.clone(), ctx.now));
        result
    }

    fn update_timers(
        &mut self,
        event: &MarketEvent,
        schedule: &mut TimerRegistration<'_>,
    ) -> Result<(), TimerError> {
        self.script.update_timers(event, schedule)?;
        self.note(Notice::Updated);
        Ok(())
    }
}

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Runtime::new().unwrap()
}

fn instrument() -> Instrument {
    Instrument::new(
        SYMBOL,
        MarketType::Crypto,
        Venue::Binance,
        AssetClass::Spot,
        Some("BTC".into()),
        Some("USDT".into()),
        Decimal::new(1, 2),
        Decimal::new(1, 4),
        Decimal::ONE,
    )
    .unwrap()
}

fn config() -> UnifiedLoopConfig {
    UnifiedLoopConfig {
        instruments: vec![instrument()],
        initial_balances: HashMap::from([("USDT".into(), Decimal::from(10000))]),
        initial_positions: HashMap::new(),
        initial_ledger: None,
        initial_market_condition_monitor: None,
        funding_rate_bps: None,
        risk_free_return: Decimal::ZERO,
        risk_checker: None,
        margin_tiers: HashMap::new(),
        market_condition_config: None,
        control: None,
        initial_prices: HashMap::new(),
        symbol_rules: HashMap::new(),
    }
}

fn scope() -> Vec<(Venue, String)> {
    vec![(Venue::Binance, SYMBOL.into())]
}

fn live_clock() -> BacktestClock {
    BacktestClock::live_observations(LiveObservationPolicy::ConsumerUtc)
}

fn trade() -> MarketEvent {
    MarketEvent::Trade(TradeEvent {
        symbol: SYMBOL.into(),
        venue: Venue::Binance,
        price: Decimal::from(42),
        quantity: Decimal::ONE,
        side: None,
        trade_id: None,
        timestamp: Utc::now(),
    })
}

async fn run(
    events: BoxStream<'static, MarketEvent>,
    clock: BacktestClock,
    strategy: Probe,
    stop: oneshot::Receiver<()>,
) -> (
    Result<BacktestReport, ApexesError>,
    Option<CapturedPendingTimers>,
) {
    let engine = Arc::new(Mutex::new(MatchingEngine::new(
        CostModel {
            fee_schedule: Box::new(FlatFeeSchedule {
                maker_bps: Decimal::ZERO,
                taker_bps: Decimal::ZERO,
            }),
            funding_rate_bps: None,
        },
        Decimal::ONE,
    )));
    let executor = Arc::new(MatchingEngineOrderExecutor::new(engine.clone()));
    let ems = Arc::new(apexes_ems::InMemoryEms::new(
        Arc::new(MatchingEngineChildOrderSink::new(engine)),
        Arc::new(PriceAndFeeScorer),
        HashMap::new(),
        None,
    ));
    let mut evidence = None;
    let report = run_unified_event_loop_with_pending_timer_capture_on_stop(
        config(),
        events,
        clock,
        executor,
        Arc::new(BacktestLiquidationPolicy),
        NeverFillSupplementalFillSource,
        ems,
        strategy,
        stop,
        &mut evidence,
    )
    .await;
    (report, evidence)
}

async fn notice(rx: &mut mpsc::UnboundedReceiver<Notice>) -> Notice {
    tokio::time::timeout(Duration::from_secs(3), rx.recv())
        .await
        .unwrap()
        .unwrap()
}

fn replay_market(
    strategy: &mut Probe,
    event: &MarketEvent,
    at: DateTime<Utc>,
) -> Result<(), ApexesError> {
    let orders = strategy.on_market_event(
        event,
        &StrategyContext {
            health: None,
            capital: None,
            costs: None,
            book: None,
            depth_book: None,
            market: None,
            positions: &HashMap::new(),
            balances: &HashMap::new(),
            open_orders: &HashMap::new(),
            open_parent_orders: &HashMap::new(),
            margin_status: &HashMap::new(),
            now: at,
        },
    );
    assert!(orders.is_empty());
    Ok(())
}

fn assert_pending(pending: &TimerScheduleState, last: TimerObservation) {
    assert_eq!(pending.watermark, last.observed_at);
    assert_eq!(pending.last_id, 4);
    assert_eq!(pending.pending.len(), 1);
    assert_eq!(pending.pending[0].id.get(), 4);
    assert_eq!(
        pending.pending[0].deadline,
        last.observed_at + TimeDelta::seconds(120)
    );
}

fn capture_session() -> (CapturedPendingTimers, Trace) {
    let rt = runtime();
    let _entered = rt.enter();
    let trace = Trace::default();
    let mut probe = Probe::new(SOURCE, trace.clone());
    let (notify, mut notices) = mpsc::unbounded_channel();
    probe.notify = Some(notify);
    let (events_tx, events_rx) = futures::channel::mpsc::unbounded();
    let (stop_tx, stop_rx) = oneshot::channel();
    let driver = rt.spawn(async move {
        let Notice::Started(started) = notice(&mut notices).await else {
            panic!("missing initialization")
        };
        let Notice::Timer(first) = notice(&mut notices).await else {
            panic!("missing quiet wake")
        };
        assert_eq!(first.id.get(), 1);
        assert_eq!(first.scheduled_at, started + TimeDelta::milliseconds(20));
        assert!(first.observed_at >= first.scheduled_at);
        // No market event existed until the actual notification.
        let event = trade();
        events_tx.unbounded_send(event.clone()).unwrap();
        let Notice::Market(observed, at) = notice(&mut notices).await else {
            panic!("missing market decision")
        };
        assert_eq!(observed, event);
        assert!(at >= first.observed_at);
        assert_eq!(notice(&mut notices).await, Notice::Updated);
        let Notice::Timer(last) = notice(&mut notices).await else {
            panic!("missing successor")
        };
        assert_eq!(last.id.get(), 3);
        assert_eq!(last.scheduled_at, at + TimeDelta::milliseconds(20));
        assert!(last.observed_at >= last.scheduled_at);
        stop_tx.send(()).unwrap();
        // Keep the upstream open until the loop has acknowledged the stop.
        (events_tx, first, last)
    });
    let (report, evidence) = futures::executor::block_on(async {
        tokio::time::timeout(
            Duration::from_secs(8),
            run(Box::pin(events_rx), live_clock(), probe, stop_rx),
        )
        .await
        .unwrap()
    });
    let (_, first, last) = futures::executor::block_on(driver).unwrap();
    let report = report.unwrap();
    assert!(report.trades.is_empty());
    let evidence = evidence.unwrap();
    assert_eq!(evidence.capture.turns.len(), 3);
    assert_eq!(evidence.capture.turns[0].due, vec![first]);
    assert!(evidence.capture.turns[0].market.is_none());
    assert!(evidence.capture.turns[1].due.is_empty());
    assert!(evidence.capture.turns[1].market.is_some());
    assert_eq!(evidence.capture.turns[2].due, vec![last]);
    assert!(evidence.capture.turns[2].market.is_none());
    assert_pending(&evidence.pending, last);
    (evidence, trace)
}

#[test]
fn actual_shared_runner_wakes_without_market_and_retains_exact_drift_schedule() {
    let (capture, trace) = capture_session();
    let rt = runtime();
    let _entered = rt.enter();
    let scope = scope();
    let bytes = capture.encode_durable(&scope).unwrap();
    let decoded = CapturedPendingTimers::decode_verified(&bytes, &capture.receipt, &scope).unwrap();
    assert_eq!(capture, decoded);
    let replay_trace = Trace::default();
    let mut replay = Probe::new(SOURCE, replay_trace.clone());
    qualify_pending_timer_replay(
        &capture.receipt,
        &decoded.capture,
        &scope,
        &decoded.pending,
        &mut replay,
        replay_market,
    )
    .unwrap();
    assert_eq!(*trace.lock().unwrap(), *replay_trace.lock().unwrap());
}

#[test]
fn different_script_schedule_and_wrong_receipt_cannot_qualify_capture() {
    let (capture, _) = capture_session();
    let rt = runtime();
    let _entered = rt.enter();
    let trace = Trace::default();
    let mut wrong = Probe::new(&SOURCE.replace("after_ms:20", "after_ms:21"), trace);
    assert!(
        qualify_pending_timer_replay(
            &capture.receipt,
            &capture.capture,
            &scope(),
            &capture.pending,
            &mut wrong,
            replay_market
        )
        .is_err()
    );
    let trace = Trace::default();
    let mut candidate = Probe::new(SOURCE, trace.clone());
    let mut receipt = capture.receipt.clone();
    receipt.sha256 = "0".repeat(64);
    assert!(
        qualify_pending_timer_replay(
            &receipt,
            &capture.capture,
            &scope(),
            &capture.pending,
            &mut candidate,
            replay_market
        )
        .is_err()
    );
    assert!(trace.lock().unwrap().is_empty());
}

#[test]
fn actual_runner_rejects_timer_generated_order_and_never_publishes_capture() {
    let rt = runtime();
    let _entered = rt.enter();
    let trace = Trace::default();
    let script = SOURCE.replace(
        "awake = true;",
        "return [{symbol:\"BTCUSDT\",side:\"buy\",quantity:1}];",
    );
    let probe = Probe::new(&script, trace.clone());
    let (_stop_tx, stop_rx) = oneshot::channel();
    let (result, evidence) = futures::executor::block_on(async {
        tokio::time::timeout(
            Duration::from_secs(3),
            run(
                Box::pin(futures::stream::pending()),
                live_clock(),
                probe,
                stop_rx,
            ),
        )
        .await
        .unwrap()
    });
    assert!(result.is_err());
    assert!(evidence.is_none());
    assert!(matches!(
        trace.lock().unwrap().as_slice(),
        [Notice::Started(_)]
    ));
}

#[test]
fn actual_runner_refuses_market_hook_failure_before_capturing_the_turn() {
    let rt = runtime();
    let _entered = rt.enter();
    let trace = Trace::default();
    let script = SOURCE.replace(
        "{name:\"next\", after_ms:20}",
        "{name:\"unknown\", cancel:true}",
    );
    let mut probe = Probe::new(&script, trace.clone());
    let (tx, mut rx) = mpsc::unbounded_channel();
    probe.notify = Some(tx);
    let (events_tx, events_rx) = futures::channel::mpsc::unbounded();
    let (_stop_tx, stop_rx) = oneshot::channel();
    let driver = rt.spawn(async move {
        assert!(matches!(notice(&mut rx).await, Notice::Started(_)));
        assert!(matches!(notice(&mut rx).await, Notice::Timer(_)));
        events_tx.unbounded_send(trade()).unwrap();
        events_tx
    });
    let (result, evidence) = futures::executor::block_on(async {
        tokio::time::timeout(
            Duration::from_secs(3),
            run(Box::pin(events_rx), live_clock(), probe, stop_rx),
        )
        .await
        .unwrap()
    });
    let _keep_open = futures::executor::block_on(driver).unwrap();
    assert!(result.is_err());
    assert!(evidence.is_none());
    assert!(matches!(
        trace.lock().unwrap().as_slice(),
        [Notice::Started(_), Notice::Timer(_), Notice::Market(_, _)]
    ));
}

#[test]
fn historical_clock_is_refused_before_initialization() {
    let rt = runtime();
    let _entered = rt.enter();
    let trace = Trace::default();
    let probe = Probe::new(SOURCE, trace.clone());
    let (_tx, rx) = oneshot::channel();
    let (result, evidence) = futures::executor::block_on(run(
        Box::pin(futures::stream::pending()),
        BacktestClock::new(ReplaySpeed::AsFastAsPossible),
        probe,
        rx,
    ));
    assert!(result.is_err());
    assert!(evidence.is_none());
    assert!(trace.lock().unwrap().is_empty());
}

#[test]
fn stream_end_and_lost_stop_sender_cannot_publish_pending_evidence() {
    let rt = runtime();
    let _entered = rt.enter();
    for lost_sender in [false, true] {
        let trace = Trace::default();
        // Keep the first deadline well outside the bounded shutdown drill:
        // the expected result must not depend on CI worker scheduling.
        let source = SOURCE.replace("after_ms:20", "after_ms:120000");
        let probe = Probe::new(&source, trace.clone());
        let (tx, rx) = oneshot::channel();
        let stream: BoxStream<'static, MarketEvent> = if lost_sender {
            Box::pin(futures::stream::pending())
        } else {
            Box::pin(futures::stream::empty())
        };
        let keep = (!lost_sender).then_some(tx);
        let (result, evidence) = futures::executor::block_on(async {
            tokio::time::timeout(Duration::from_secs(3), run(stream, live_clock(), probe, rx))
                .await
                .unwrap()
        });
        drop(keep);
        assert!(result.is_err());
        assert!(evidence.is_none());
        assert!(matches!(
            trace.lock().unwrap().as_slice(),
            [Notice::Started(_)]
        ));
    }
}
