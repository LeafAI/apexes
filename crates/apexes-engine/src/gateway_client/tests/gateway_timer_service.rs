//! Actual authenticated local gateway TCP/WebSocket -> guarded subscriber ->
//! native timer-enabled unified loop -> retained pending timer evidence.
//! Only synthetic upstream market events and simulated execution are used.
use super::*;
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
use apexes_market_data_gateway::{Gateway, build_app_for_network};
use apexes_message_bus::test_support::{MockMarketDataProvider, MockMarketDataProviderHandle};
use apexes_strategy::{
    OrderIntent, PriceAndFeeScorer, Strategy, StrategyContext,
    timer::{TimerError, TimerId, TimerObservation, TimerRegistration},
};
use chrono::{DateTime, TimeDelta, Utc};
use futures::stream::BoxStream;
use rust_decimal::Decimal;
use std::collections::HashMap;
use std::sync::Mutex;
use tokio::{sync::oneshot, task::JoinHandle};

const TOKEN: &str = "local-timer-observation-fixture";
const SYMBOL: &str = "ETHUSDT";

struct Service {
    upstream: MockMarketDataProviderHandle,
    events: BoxStream<'static, MarketEvent>,
    instruments: Vec<Instrument>,
    kill: Arc<KillSwitch>,
    task: JoinHandle<()>,
}

impl Service {
    async fn start() -> Self {
        let instruments = vec![instrument(SYMBOL)];
        let mock = MockMarketDataProvider::new();
        let upstream = mock.handle();
        let gateway = Arc::new(Gateway::new(Box::new(mock), 64));
        gateway.connect(&instruments).await.unwrap();
        let app = build_app_for_network(
            gateway,
            None,
            instruments.clone(),
            Some(Arc::new(apexes_security::BearerToken::new(TOKEN))),
            Some("testnet".into()),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let task = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let kill = Arc::new(KillSwitch::new());
        let provider = GatewayMarketDataProvider::new(format!("ws://{address}/market"))
            .with_token(Some(TOKEN.into()))
            .with_expected_network(BinanceNetwork::Testnet)
            .with_live_guard(kill.clone(), Duration::from_secs(30));
        let mut events = provider.subscribe(&instruments).await.unwrap();
        // The upgraded socket is not itself evidence of subscription
        // readiness. Probe and drain before entering the strategy loop.
        let marker = trade(SYMBOL);
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                upstream.push_event(marker.clone());
                if let Ok(received) =
                    tokio::time::timeout(Duration::from_millis(100), events.next()).await
                {
                    assert_eq!(received.unwrap(), marker);
                    break;
                }
            }
            while let Ok(received) =
                tokio::time::timeout(Duration::from_millis(100), events.next()).await
            {
                assert_eq!(received.unwrap(), marker);
            }
        })
        .await
        .unwrap();
        assert!(!kill.is_engaged());
        Self {
            upstream,
            events,
            instruments,
            kill,
            task,
        }
    }

    fn scope(&self) -> Vec<(Venue, String)> {
        self.instruments
            .iter()
            .map(|i| (i.venue, i.symbol.clone()))
            .collect()
    }

    fn take_events(&mut self) -> BoxStream<'static, MarketEvent> {
        std::mem::replace(&mut self.events, Box::pin(futures::stream::pending()))
    }
}

impl Drop for Service {
    fn drop(&mut self) {
        self.task.abort();
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Entry {
    Timer(TimerObservation),
    Market(DateTime<Utc>),
}

type Trace = Arc<Mutex<Vec<Entry>>>;

/// Native notification-only strategy. The first timer registers a successor;
/// a market event cancels a distant pending timer and registers a new one.
/// No wall clock is used by the strategy, and no order intents are generated.
struct TimerProbe {
    trace: Trace,
    notices: Option<tokio::sync::mpsc::UnboundedSender<Entry>>,
    distant: Option<TimerId>,
}

impl TimerProbe {
    fn new(trace: Trace) -> Self {
        Self {
            trace,
            notices: None,
            distant: None,
        }
    }

    fn note(&self, entry: Entry) {
        self.trace.lock().unwrap().push(entry.clone());
        if let Some(notices) = &self.notices {
            let _ = notices.send(entry);
        }
    }
}

impl Strategy for TimerProbe {
    fn timer_capacity(&self) -> Option<usize> {
        Some(8)
    }

    fn initialize_timers(
        &mut self,
        schedule: &mut TimerRegistration<'_>,
    ) -> Result<(), TimerError> {
        let start = schedule.watermark();
        schedule.schedule(start + TimeDelta::milliseconds(80))?;
        self.distant = Some(schedule.schedule(start + TimeDelta::seconds(120))?);
        let discarded = schedule.schedule(start + TimeDelta::seconds(90))?;
        assert!(schedule.cancel(discarded));
        Ok(())
    }

    fn on_timer(
        &mut self,
        observation: TimerObservation,
        schedule: &mut TimerRegistration<'_>,
    ) -> Result<(), TimerError> {
        self.note(Entry::Timer(observation));
        if observation.id.get() == 1 {
            // Long enough that the next market can be sent by the test,
            // but correctness does not depend on which wins that race.
            schedule.schedule(schedule.watermark() + TimeDelta::milliseconds(180))?;
        }
        Ok(())
    }

    fn on_market_event(&mut self, _: &MarketEvent, ctx: &StrategyContext) -> Vec<OrderIntent> {
        self.note(Entry::Market(ctx.now));
        Vec::new()
    }

    fn update_timers(
        &mut self,
        _: &MarketEvent,
        schedule: &mut TimerRegistration<'_>,
    ) -> Result<(), TimerError> {
        if let Some(id) = self.distant.take() {
            assert!(schedule.cancel(id));
            schedule.schedule(schedule.watermark() + TimeDelta::seconds(120))?;
        }
        Ok(())
    }
}

fn config(instruments: Vec<Instrument>) -> UnifiedLoopConfig {
    UnifiedLoopConfig {
        instruments,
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

async fn run(
    instruments: Vec<Instrument>,
    events: BoxStream<'static, MarketEvent>,
    clock: BacktestClock,
    strategy: TimerProbe,
    stop: oneshot::Receiver<()>,
) -> (
    Result<BacktestReport, ApexesError>,
    Option<CapturedPendingTimers>,
) {
    // Explicitly isolated simulated backend, no exchange gateway, OMS,
    // credentials, account mutation or live recovery claim.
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
        config(instruments),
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

fn live_clock() -> BacktestClock {
    BacktestClock::live_observations(LiveObservationPolicy::ConsumerUtc)
}

async fn notice(rx: &mut tokio::sync::mpsc::UnboundedReceiver<Entry>) -> Entry {
    tokio::time::timeout(Duration::from_secs(5), rx.recv())
        .await
        .unwrap()
        .unwrap()
}

fn verify_capture(capture: &CapturedPendingTimers, scope: &[(Venue, String)], trace: &Trace) {
    capture.verify(&capture.receipt, scope).unwrap();
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("pending.json");
    capture
        .retain_verified_new(&path, &capture.receipt, scope)
        .unwrap();
    let bytes = std::fs::read(&path).unwrap();
    let decoded = CapturedPendingTimers::decode_verified(&bytes, &capture.receipt, scope).unwrap();
    assert_eq!(decoded.pending, capture.pending);
    assert_eq!(decoded.capture.turns, capture.capture.turns);
    assert!(
        capture
            .retain_verified_new(&path, &capture.receipt, scope)
            .is_err()
    );
    assert_eq!(std::fs::read(&path).unwrap(), bytes);

    let replay_trace = Trace::default();
    let mut candidate = TimerProbe::new(replay_trace.clone());
    qualify_pending_timer_replay(
        &capture.receipt,
        &decoded.capture,
        scope,
        &decoded.pending,
        &mut candidate,
        |strategy, _, observed| {
            strategy.note(Entry::Market(observed));
            Ok(())
        },
    )
    .unwrap();
    assert_eq!(*replay_trace.lock().unwrap(), *trace.lock().unwrap());

    let mut changed = bytes.clone();
    changed.push(b'\n');
    assert!(CapturedPendingTimers::decode_verified(&changed, &capture.receipt, scope).is_err());
    let mut changed = decoded.clone();
    changed.pending.last_id += 1;
    assert!(changed.verify(&capture.receipt, scope).is_err());
    assert!(
        CapturedPendingTimers::decode_verified(
            &bytes,
            &capture.receipt,
            &[(Venue::Binance, "BTCUSDT".into())]
        )
        .is_err()
    );

    let turns = &capture.capture.turns;
    assert!(
        turns
            .windows(2)
            .all(|w| w[0].observed_at <= w[1].observed_at)
    );
    for turn in turns {
        for observation in &turn.due {
            assert!(observation.scheduled_at <= observation.observed_at);
            assert_eq!(observation.observed_at, turn.observed_at);
        }
    }
}

#[tokio::test]
async fn quiet_gateway_delivers_native_timer_without_market_and_replays_market_successor() {
    tokio::task::LocalSet::new()
        .run_until(async {
            let mut service = Service::start().await;
            let scope = service.scope();
            let trace = Trace::default();
            let (notices, mut rx) = tokio::sync::mpsc::unbounded_channel();
            let mut strategy = TimerProbe::new(trace.clone());
            strategy.notices = Some(notices);
            let (stop, stop_rx) = oneshot::channel();
            let task = tokio::task::spawn_local(run(
                service.instruments.clone(),
                service.take_events(),
                live_clock(),
                strategy,
                stop_rx,
            ));
            let first = notice(&mut rx).await;
            let Entry::Timer(first) = first else {
                panic!("market callback preceded the first quiet timer")
            };
            assert_eq!(first.id.get(), 1);
            assert_eq!(trace.lock().unwrap().len(), 1);
            let event = trade(SYMBOL);
            service.upstream.push_event(event.clone());
            let mut market_seen = false;
            let mut successor_seen = false;
            for _ in 0..2 {
                match notice(&mut rx).await {
                    Entry::Market(observed) => {
                        assert!(observed >= first.observed_at);
                        market_seen = true;
                    }
                    Entry::Timer(timer) => {
                        assert_eq!(timer.id.get(), 4);
                        successor_seen = true;
                    }
                }
            }
            assert!(market_seen && successor_seen);
            stop.send(()).unwrap();
            let (report, evidence) = tokio::time::timeout(Duration::from_secs(5), task)
                .await
                .unwrap()
                .unwrap();
            assert!(report.unwrap().trades.is_empty());
            assert!(!service.kill.is_engaged());
            let evidence = evidence.unwrap();
            assert_eq!(evidence.pending.last_id, 5);
            assert_eq!(evidence.pending.pending.len(), 1);
            assert_eq!(evidence.pending.pending[0].id.get(), 5);
            assert_eq!(
                evidence
                    .capture
                    .turns
                    .iter()
                    .filter_map(|t| t.market.as_ref())
                    .collect::<Vec<_>>(),
                vec![&event]
            );
            assert!(evidence.capture.turns[0].market.is_none());
            verify_capture(&evidence, &scope, &trace);
        })
        .await;
}

#[tokio::test]
async fn stale_market_is_not_delivered_or_relabelled_as_a_timer_market_turn() {
    tokio::task::LocalSet::new()
        .run_until(async {
            let mut service = Service::start().await;
            let scope = service.scope();
            let trace = Trace::default();
            let (notices, mut rx) = tokio::sync::mpsc::unbounded_channel();
            let mut strategy = TimerProbe::new(trace.clone());
            strategy.notices = Some(notices);
            let (stop, stop_rx) = oneshot::channel();
            let task = tokio::task::spawn_local(run(
                service.instruments.clone(),
                service.take_events(),
                live_clock(),
                strategy,
                stop_rx,
            ));
            assert!(matches!(notice(&mut rx).await,Entry::Timer(t) if t.id.get()==1));
            let MarketEvent::Trade(mut stale) = trade(SYMBOL) else {
                unreachable!()
            };
            stale.timestamp -= TimeDelta::minutes(2);
            service.upstream.push_event(MarketEvent::Trade(stale));
            tokio::time::timeout(Duration::from_secs(5), async {
                while !service.kill.is_engaged() {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
            assert!(!service.kill.flatten_requested());
            assert!(service.kill.reason().unwrap().contains("stale event"));
            // Notification-only timers may still run; this is not healthy feed
            // evidence and must never be confused with a real market turn.
            assert!(matches!(notice(&mut rx).await,Entry::Timer(t) if t.id.get()==4));
            stop.send(()).unwrap();
            let (report, evidence) = tokio::time::timeout(Duration::from_secs(5), task)
                .await
                .unwrap()
                .unwrap();
            assert!(report.unwrap().trades.is_empty());
            let evidence = evidence.unwrap();
            assert!(evidence.capture.turns.iter().all(|t| t.market.is_none()));
            assert_eq!(evidence.pending.last_id, 4);
            assert_eq!(evidence.pending.pending[0].id.get(), 2);
            verify_capture(&evidence, &scope, &trace);
        })
        .await;
}

#[tokio::test]
async fn dropped_stop_sender_does_not_acknowledge_timer_evidence() {
    tokio::task::LocalSet::new()
        .run_until(async {
            let mut service = Service::start().await;
            let trace = Trace::default();
            let (notices, mut rx) = tokio::sync::mpsc::unbounded_channel();
            let mut strategy = TimerProbe::new(trace);
            strategy.notices = Some(notices);
            let (stop, stop_rx) = oneshot::channel();
            let task = tokio::task::spawn_local(run(
                service.instruments.clone(),
                service.take_events(),
                live_clock(),
                strategy,
                stop_rx,
            ));
            assert!(matches!(notice(&mut rx).await, Entry::Timer(_)));
            drop(stop);
            let (report, evidence) = tokio::time::timeout(Duration::from_secs(5), task)
                .await
                .unwrap()
                .unwrap();
            assert!(report.is_err());
            assert!(evidence.is_none());
        })
        .await;
}

#[tokio::test]
async fn historical_clock_refuses_native_timer_session_before_callback() {
    let mut service = Service::start().await;
    let trace = Trace::default();
    let (stop, stop_rx) = oneshot::channel();
    let (report, evidence) = tokio::time::timeout(
        Duration::from_secs(5),
        run(
            service.instruments.clone(),
            service.take_events(),
            BacktestClock::new(ReplaySpeed::AsFastAsPossible),
            TimerProbe::new(trace.clone()),
            stop_rx,
        ),
    )
    .await
    .unwrap();
    drop(stop);
    assert!(report.is_err());
    assert!(evidence.is_none());
    assert!(trace.lock().unwrap().is_empty());
}
