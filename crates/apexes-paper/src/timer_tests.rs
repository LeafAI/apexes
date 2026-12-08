use super::*;
use apexes_backtest::{
    cost_model::FlatFeeSchedule, timer_observations::qualify_pending_timer_replay,
};
use apexes_core::{AssetClass, MarketType, TradeEvent, Venue};
use apexes_strategy::{
    OrderIntent, StrategyContext,
    drift_dsl::DriftScriptStrategy,
    timer::{TimerError, TimerObservation, TimerRegistration},
};
use chrono::{DateTime, TimeDelta, Utc};
use futures::stream::BoxStream;
use std::time::Duration;
use tokio::sync::mpsc;

// Real trusted interpreter. No fake implementation of the named timer API.
const SOURCE: &str = r#"
let apexes_timer_capacity = 2;
let awake = false;
let market_seen = false;
function on_timer_start(ctx) {
    return [{name:"wake", after_ms:25}, {name:"old", after_ms:120000}];
}
function on_timer(observation, ctx) {
    if (observation.name == "wake") {
        awake = true;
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
        return [{name:"old", cancel:true}, {name:"next", after_ms:25}];
    }
    return [];
}
"#;

#[derive(Debug, Clone, PartialEq)]
enum Notice {
    Start(DateTime<Utc>),
    Timer(TimerObservation),
    Market(MarketEvent, DateTime<Utc>),
    Update,
}

type Trace = Arc<Mutex<Vec<Notice>>>;

struct Probe {
    script: DriftScriptStrategy,
    trace: Trace,
    notify: Option<mpsc::UnboundedSender<Notice>>,
}

impl Probe {
    fn new(source: &str, trace: Trace) -> Self {
        Self {
            // The ordinary paper mode permits uncheckpointed local scripts.
            script: load(source),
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
        self.note(Notice::Start(schedule.watermark()));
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
        let orders = self.script.on_market_event(event, ctx);
        assert!(orders.is_empty());
        self.note(Notice::Market(event.clone(), ctx.now));
        orders
    }
    fn update_timers(
        &mut self,
        event: &MarketEvent,
        schedule: &mut TimerRegistration<'_>,
    ) -> Result<(), TimerError> {
        self.script.update_timers(event, schedule)?;
        self.note(Notice::Update);
        Ok(())
    }
}

fn load(source: &str) -> DriftScriptStrategy {
    let path =
        std::env::temp_dir().join(format!("apexes-paper-timer-{}.drift", uuid::Uuid::new_v4()));
    std::fs::write(&path, source).unwrap();
    let loaded = DriftScriptStrategy::from_file(&path);
    std::fs::remove_file(path).unwrap();
    loaded.unwrap()
}

fn config() -> PaperTradingConfig {
    let instrument = Instrument::new(
        "BTCUSDT",
        MarketType::Crypto,
        Venue::Binance,
        AssetClass::Spot,
        Some("BTC".into()),
        Some("USDT".into()),
        Decimal::new(1, 2),
        Decimal::new(1, 4),
        Decimal::ONE,
    )
    .unwrap();
    PaperTradingConfig {
        instruments: vec![instrument],
        initial_balances: HashMap::from([("USDT".into(), Decimal::from(10000))]),
        cost_model: CostModel {
            fee_schedule: Box::new(FlatFeeSchedule {
                maker_bps: Decimal::ZERO,
                taker_bps: Decimal::ZERO,
            }),
            funding_rate_bps: None,
        },
        queue_position_factor: Decimal::ZERO,
        risk_free_return: Decimal::ZERO,
        latency_model: LatencyModel::None,
        margin_tiers: HashMap::new(),
        market_condition_config: None,
        control: None,
    }
}

fn trade(symbol: &str) -> MarketEvent {
    MarketEvent::Trade(TradeEvent {
        symbol: symbol.into(),
        venue: Venue::Binance,
        price: Decimal::from(42),
        quantity: Decimal::ONE,
        side: None,
        trade_id: None,
        timestamp: Utc::now(),
    })
}

async fn notice(rx: &mut mpsc::UnboundedReceiver<Notice>) -> Notice {
    tokio::time::timeout(Duration::from_secs(3), rx.recv())
        .await
        .unwrap()
        .unwrap()
}

fn with_runtime(f: impl FnOnce(&tokio::runtime::Runtime)) {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let _entered = runtime.enter();
    f(&runtime);
}

fn bounded<F: std::future::Future>(future: F) -> F::Output {
    futures::executor::block_on(async {
        tokio::time::timeout(Duration::from_secs(8), future)
            .await
            .unwrap()
    })
}

fn scope() -> Vec<(Venue, String)> {
    vec![(Venue::Binance, "BTCUSDT".into())]
}

#[test]
fn real_paper_loop_retains_quiet_market_and_successor_ordering() {
    with_runtime(|runtime| {
        let trace = Trace::default();
        let mut strategy = Probe::new(SOURCE, trace.clone());
        let (notify, mut rx) = mpsc::unbounded_channel();
        strategy.notify = Some(notify);
        let (events_tx, events_rx) = futures::channel::mpsc::unbounded();
        let (stop_tx, stop_rx) = oneshot::channel();
        let driver = runtime.spawn(async move {
            let Notice::Start(start) = notice(&mut rx).await else {
                panic!("initialization")
            };
            let Notice::Timer(first) = notice(&mut rx).await else {
                panic!("quiet wake")
            };
            assert_eq!(first.id.get(), 1);
            assert_eq!(first.scheduled_at, start + TimeDelta::milliseconds(25));
            let event = trade("BTCUSDT");
            events_tx.unbounded_send(Ok(event.clone())).unwrap();
            let Notice::Market(observed, at) = notice(&mut rx).await else {
                panic!("market")
            };
            assert_eq!(observed, event);
            assert!(at >= first.observed_at);
            assert_eq!(notice(&mut rx).await, Notice::Update);
            let Notice::Timer(last) = notice(&mut rx).await else {
                panic!("successor")
            };
            assert_eq!(last.id.get(), 3);
            assert_eq!(last.scheduled_at, at + TimeDelta::milliseconds(25));
            stop_tx.send(()).unwrap();
            (events_tx, first, last, event)
        });
        let (report, capture) = bounded(run_paper_trading_with_timer_capture(
            config(),
            &Registry::new(),
            events_rx,
            strategy,
            stop_rx,
        ))
        .unwrap();
        let (_keep_open, first, last, event) = bounded(driver).unwrap();
        assert!(report.trades.is_empty());
        assert!(report.simulated_fees.is_some());
        assert!(report.simulated_execution.is_some());
        assert_eq!(capture.capture.turns.len(), 3);
        assert_eq!(capture.capture.turns[0].due, vec![first]);
        assert_eq!(capture.capture.turns[1].market, Some(event));
        assert_eq!(capture.capture.turns[2].due, vec![last]);
        assert_eq!(capture.pending.last_id, 4);
        assert_eq!(capture.pending.pending.len(), 1);
        assert_eq!(capture.pending.pending[0].id.get(), 4);
        assert_eq!(
            capture.pending.pending[0].deadline,
            last.observed_at + TimeDelta::seconds(120)
        );
        let scope = scope();
        let raw = capture.encode_durable(&scope).unwrap();
        let decoded =
            CapturedPendingTimers::decode_verified(&raw, &capture.receipt, &scope).unwrap();
        assert_eq!(decoded, capture);

        let replay_trace = Trace::default();
        let mut candidate = Probe::new(SOURCE, replay_trace.clone());
        qualify_pending_timer_replay(
            &capture.receipt,
            &decoded.capture,
            &scope,
            &decoded.pending,
            &mut candidate,
            |strategy, event, now| {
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
                        now,
                    },
                );
                assert!(orders.is_empty());
                Ok(())
            },
        )
        .unwrap();
        assert_eq!(*trace.lock().unwrap(), *replay_trace.lock().unwrap());
    });
}

#[test]
fn source_error_or_foreign_scope_does_not_return_capture() {
    with_runtime(|runtime| {
        for foreign in [false, true] {
            let trace = Trace::default();
            let mut strategy = Probe::new(SOURCE, trace.clone());
            let (notify, mut notices) = mpsc::unbounded_channel();
            strategy.notify = Some(notify);
            let (tx, rx) = futures::channel::mpsc::unbounded();
            let (_stop, stop_rx) = oneshot::channel();
            let driver = runtime.spawn(async move {
                assert!(matches!(notice(&mut notices).await, Notice::Start(_)));
                assert!(matches!(notice(&mut notices).await, Notice::Timer(_)));
                let failed = if foreign {
                    Ok(trade("ETHUSDT"))
                } else {
                    Err(ApexesError::ConnectionFailed {
                        reason: "test source failure".into(),
                        source_detail: None,
                    })
                };
                tx.unbounded_send(failed).unwrap();
                tx
            });
            let error = bounded(run_paper_trading_with_timer_capture(
                config(),
                &Registry::new(),
                rx,
                strategy,
                stop_rx,
            ))
            .unwrap_err();
            let _keep_open = bounded(driver).unwrap();
            assert!(if foreign {
                error.to_string().contains("instrument mismatch")
            } else {
                error.to_string().contains("test source failure")
            });
            assert!(matches!(
                trace.lock().unwrap().as_slice(),
                [Notice::Start(_), Notice::Timer(_)]
            ));
        }
    });
}

#[test]
fn eof_and_dropped_stop_refuse_even_without_market_turns() {
    with_runtime(|_| {
        for eof in [true, false] {
            let trace = Trace::default();
            let source = SOURCE.replace("after_ms:25", "after_ms:120000");
            let strategy = Probe::new(&source, trace.clone());
            let (stop, stop_rx) = oneshot::channel();
            let events: BoxStream<'static, Result<MarketEvent, ApexesError>> = if eof {
                Box::pin(futures::stream::empty())
            } else {
                Box::pin(futures::stream::pending())
            };
            let keep = eof.then_some(stop);
            assert!(
                bounded(run_paper_trading_with_timer_capture(
                    config(),
                    &Registry::new(),
                    events,
                    strategy,
                    stop_rx,
                ))
                .is_err()
            );
            drop(keep);
            assert!(matches!(
                trace.lock().unwrap().as_slice(),
                [Notice::Start(_)]
            ));
        }
    });
}

#[test]
fn timer_mode_requires_explicit_strategy_and_no_latency() {
    with_runtime(|_| {
        let legacy = "function on_market_event(event, ctx) { return []; }";
        for source in [SOURCE, legacy] {
            let trace = Trace::default();
            let mut selected = config();
            if source == SOURCE {
                selected.latency_model = LatencyModel::Fixed(Duration::from_millis(1));
            }
            let (_tx, stop) = oneshot::channel();
            assert!(
                bounded(run_paper_trading_with_timer_capture(
                    selected,
                    &Registry::new(),
                    futures::stream::pending(),
                    Probe::new(source, trace.clone()),
                    stop,
                ))
                .is_err()
            );
            assert!(trace.lock().unwrap().is_empty());
        }
    });
}

#[test]
fn ordinary_paper_mode_does_not_silently_activate_timers() {
    with_runtime(|_| {
        let trace = Trace::default();
        let (_tx, stop) = oneshot::channel();
        assert!(
            bounded(run_paper_trading_from_stream(
                config(),
                &Registry::new(),
                futures::stream::pending(),
                Probe::new(SOURCE, trace.clone()),
                stop,
            ))
            .is_err()
        );
        assert!(trace.lock().unwrap().is_empty());
    });
}

#[test]
fn timer_mode_refuses_control_and_registry_latency_before_initialization() {
    with_runtime(|_| {
        for control in [true, false] {
            let trace = Trace::default();
            let mut selected = config();
            let registry = Registry::new();
            if control {
                let snapshot = apexes_backtest::SessionSnapshot {
                    identity: None,
                    evaluation: None,
                    equity_history: Vec::new(),
                    recent_orders: Vec::new(),
                    price_history: Default::default(),
                    equity_priced: true,
                    positions: HashMap::new(),
                    balances: HashMap::new(),
                    equity: Decimal::ZERO,
                    realized_pnl: HashMap::new(),
                    margin_status: HashMap::new(),
                    params: HashMap::new(),
                    paused: false,
                    open_orders: Vec::new(),
                    risk_limits: None,
                    operator_notice: None,
                    timestamp: DateTime::<Utc>::UNIX_EPOCH,
                };
                let (handle, _, _) = apexes_backtest::ControlHandle::new(Duration::ZERO, snapshot);
                selected.control = Some(handle);
            } else {
                registry
                    .register::<apexes_backtest::EventLatencyPolicy, ()>(
                        (),
                        apexes_backtest::EventLatencyPolicy { delay_ms: 1 },
                    )
                    .unwrap();
            }
            let (_tx, stop) = oneshot::channel();
            assert!(
                bounded(run_paper_trading_with_timer_capture(
                    selected,
                    &registry,
                    futures::stream::pending(),
                    Probe::new(SOURCE, trace.clone()),
                    stop,
                ))
                .is_err()
            );
            assert!(trace.lock().unwrap().is_empty());
        }
    });
}
