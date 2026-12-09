//! The operator console's client against the REAL engine router
//! (`apexes_engine::build_app_secured`): authentication, roles, snapshots
//! with open orders, halt/resume reaching the kill switch, and the
//! "never replay stale commands" guarantee.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use apexes_backtest::{OpenOrderView, SessionCommand, SessionSnapshot};
use apexes_engine::{ServerSecurity, build_app_secured};
use apexes_oms::KillSwitch;
use apexes_security::TokenSet;
use apexes_ui::client::ConnectionStatus;
use apexes_ui::operator::{OperatorAction, OperatorState, Requested};
use apexes_ui::operator_client::{
    COMMAND_CAPACITY, EVENT_CAPACITY, LinkCommand, LinkEvent, OperatorClientConfig, pump_current,
    run,
};
use chrono::Utc;
use rust_decimal_macros::dec;
use tokio::net::TcpListener;
use tokio::sync::{mpsc, watch};

const ALICE: &str = "alice-operator-token-0001";
const BOB: &str = "bob-viewer-token-000002";

fn snapshot() -> SessionSnapshot {
    SessionSnapshot {
        identity: None,
        evaluation: None,
        equity_history: Vec::new(),
        recent_orders: Vec::new(),
        price_history: Default::default(),
        equity_priced: true,
        positions: HashMap::new(),
        balances: HashMap::from([("USDT".to_string(), dec!(500))]),
        equity: dec!(500),
        realized_pnl: HashMap::new(),
        margin_status: HashMap::new(),
        params: HashMap::from([("threshold".to_string(), dec!(5))]),
        paused: false,
        open_orders: vec![OpenOrderView {
            id: "o-1".to_string(),
            symbol: "BTCUSDT".to_string(),
            side: "Buy".to_string(),
            order_type: "Limit".to_string(),
            quantity: dec!(1),
            filled_quantity: dec!(0),
            price: Some(dec!(50)),
            status: "New".to_string(),
            created_at: Utc::now(),
        }],
        risk_limits: None,
        operator_notice: None,
        timestamp: Utc::now(),
    }
}

/// Keeps the loop-side channel halves alive for the life of the test.
struct Engine {
    kill_switch: Arc<KillSwitch>,
    _snapshot_tx: watch::Sender<SessionSnapshot>,
    commands: mpsc::UnboundedReceiver<SessionCommand>,
    _stop_rx: tokio::sync::oneshot::Receiver<()>,
}

fn engine_router() -> (axum::Router, Engine) {
    let (command_tx, command_rx) = mpsc::unbounded_channel();
    let (snapshot_tx, snapshot_rx) = watch::channel(snapshot());
    let (stop_tx, stop_rx) = tokio::sync::oneshot::channel();
    let kill_switch = Arc::new(KillSwitch::new());
    let security = ServerSecurity {
        tokens: Some(Arc::new(
            TokenSet::from_spec(&format!("alice:operator:{ALICE},bob:viewer:{BOB}")).unwrap(),
        )),
        audit: None,
    };
    let app = build_app_secured(
        command_tx,
        snapshot_rx,
        stop_tx,
        Some(Arc::clone(&kill_switch)),
        security,
    );
    (
        app,
        Engine {
            kill_switch,
            _snapshot_tx: snapshot_tx,
            commands: command_rx,
            _stop_rx: stop_rx,
        },
    )
}

struct Console {
    state: OperatorState,
    events: mpsc::Receiver<LinkEvent>,
    status: watch::Receiver<ConnectionStatus>,
    epoch: watch::Receiver<u64>,
    rendered_epoch: u64,
    commands: mpsc::Sender<LinkCommand>,
}

fn start_console(port: u16, token: Option<&str>) -> Console {
    let (event_tx, events) = mpsc::channel(EVENT_CAPACITY);
    let (status_tx, status) = watch::channel(ConnectionStatus::default());
    let (commands, command_rx) = mpsc::channel(COMMAND_CAPACITY);
    let (epoch_tx, epoch) = watch::channel(0);
    tokio::spawn(run(
        OperatorClientConfig {
            url: format!("ws://127.0.0.1:{port}/session/ws"),
            token: token.map(str::to_string),
        },
        event_tx,
        status_tx,
        command_rx,
        epoch_tx,
    ));
    Console {
        state: OperatorState::default(),
        events,
        status,
        epoch,
        rendered_epoch: 0,
        commands,
    }
}

impl Console {
    /// Folds incoming events/connection changes into the state until `done`.
    async fn pump_until(&mut self, what: &str, done: impl Fn(&OperatorState) -> bool) {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        loop {
            pump_current(
                &mut self.state,
                &mut self.events,
                &self.status,
                &self.epoch,
                &mut self.rendered_epoch,
            );
            if done(&self.state) {
                return;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "timed out waiting for {what}"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    fn send(&self, command: SessionCommand) {
        self.commands
            .try_send(LinkCommand::new(self.rendered_epoch, command))
            .unwrap();
    }
}

async fn serve(app: axum::Router) -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    port
}

#[tokio::test]
async fn an_operator_sees_the_session_and_halting_reaches_the_kill_switch() {
    let (app, engine) = engine_router();
    let port = serve(app).await;
    let mut console = start_console(port, Some(ALICE));

    console
        .pump_until("identity + first snapshot", |s| {
            s.can_command() && s.snapshot.is_some()
        })
        .await;
    let snapshot = console.state.snapshot.as_ref().unwrap();
    assert_eq!(
        snapshot.open_orders.len(),
        1,
        "open orders reach the console"
    );
    assert_eq!(snapshot.params["threshold"], dec!(5));
    assert_eq!(console.state.status.as_ref().unwrap().actor, "alice");
    assert!(!console.state.halted());

    // One click -> Halt -> kill switch -> Status back to the console.
    let Requested::Send(command) = console.state.request(OperatorAction::Halt) else {
        panic!("halt must be sendable immediately");
    };
    console.send(command);
    console
        .pump_until("halt to be reflected", |s| s.halted())
        .await;
    assert!(engine.kill_switch.is_engaged());

    // Resume needs confirmation, then releases the switch.
    assert_eq!(
        console.state.request(OperatorAction::ResumeTrading),
        Requested::NeedsConfirmation
    );
    let confirmed = console.state.confirm().expect("confirmed");
    console.send(confirmed);
    console
        .pump_until("resume to be reflected", |s| !s.halted())
        .await;
    assert!(!engine.kill_switch.is_engaged());
}

#[tokio::test]
async fn a_viewer_sees_the_session_but_cannot_command_even_if_it_tries() {
    let (app, engine) = engine_router();
    let port = serve(app).await;
    let mut console = start_console(port, Some(BOB));

    console
        .pump_until("viewer identity", |s| {
            s.status.as_ref().is_some_and(|st| st.role == "viewer") && s.snapshot.is_some()
        })
        .await;
    assert!(!console.state.can_command());
    // The console itself refuses...
    assert!(matches!(
        console.state.request(OperatorAction::Halt),
        Requested::Refused(_)
    ));
    // ...and so does the engine if a modified client sends one anyway.
    console.send(SessionCommand::Halt {
        reason: "bypassing the UI".to_string(),
        flatten: false,
    });
    console
        .pump_until("engine refusal", |s| {
            s.notice.as_deref().is_some_and(|n| n.contains("viewer"))
        })
        .await;
    assert!(!engine.kill_switch.is_engaged());
}

#[tokio::test]
async fn a_wrong_token_never_connects() {
    let (app, _engine) = engine_router();
    let port = serve(app).await;
    let mut console = start_console(port, Some("not-a-valid-token-at-all"));

    tokio::time::sleep(Duration::from_millis(800)).await;
    pump_current(
        &mut console.state,
        &mut console.events,
        &console.status,
        &console.epoch,
        &mut console.rendered_epoch,
    );
    assert!(!console.state.connected());
    assert!(console.state.snapshot.is_none());
}

#[tokio::test]
async fn live_operator_order_entry_cancel_and_risk_updates_reach_the_engine_command_channel() {
    let (app, mut engine) = engine_router();
    let port = serve(app).await;
    let mut console = start_console(port, Some(ALICE));
    console
        .pump_until("operator identity + snapshot", |s| {
            s.can_command() && s.snapshot.is_some()
        })
        .await;

    let mut live = console.state.snapshot.clone().unwrap();
    live.identity = Some(apexes_backtest::SessionIdentity {
        session_id: "live-testnet".into(),
        network: Some("testnet".into()),
        mode: "live".into(),
        strategy: "manual-test".into(),
        fee_label: None,
        equity_currency: Some("USDT".into()),
    });
    live.risk_limits = Some(apexes_risk::RiskLimits {
        max_order_quantity: Some(dec!(1)),
        max_order_notional: Some(dec!(1000)),
        max_position_per_symbol: Some(dec!(2)),
        max_daily_trade_count: Some(20),
        min_account_equity: None,
        max_daily_volume: None,
    });
    console
        .state
        .apply(apexes_engine::SessionMessage::Snapshot(live));

    assert_eq!(
        console.state.request_manual_order(
            "BTCUSDT",
            apexes_core::Side::Buy,
            apexes_core::OrderType::Limit,
            dec!(0.01),
            Some(dec!(50000)),
        ),
        Requested::NeedsConfirmation
    );
    let confirmed_order = console.state.confirm().unwrap();
    console.send(confirmed_order);
    assert!(matches!(
        tokio::time::timeout(Duration::from_secs(2), engine.commands.recv())
            .await
            .unwrap()
            .unwrap(),
        SessionCommand::ManualOrder { symbol, quantity, .. }
            if symbol == "BTCUSDT" && quantity == dec!(0.01)
    ));

    // Authenticated transport forwards cancellation; the engine loop
    // resolves the order ID against the live OMS before acting on it.
    console.send(SessionCommand::CancelOrder {
        order_id: "o-1".into(),
    });
    assert!(matches!(
        tokio::time::timeout(Duration::from_secs(2), engine.commands.recv())
            .await
            .unwrap()
            .unwrap(),
        SessionCommand::CancelOrder { order_id } if order_id == "o-1"
    ));

    let limits = apexes_risk::RiskLimits {
        max_order_quantity: Some(dec!(0.5)),
        max_order_notional: Some(dec!(500)),
        max_position_per_symbol: Some(dec!(1)),
        max_daily_trade_count: Some(10),
        min_account_equity: None,
        max_daily_volume: None,
    };
    assert_eq!(
        console.state.request_risk_limit_update(limits.clone()),
        Requested::NeedsConfirmation
    );
    let confirmed_limits = console.state.confirm().unwrap();
    console.send(confirmed_limits);
    assert!(matches!(
        tokio::time::timeout(Duration::from_secs(2), engine.commands.recv())
            .await
            .unwrap()
            .unwrap(),
        SessionCommand::UpdateRiskLimits { limits: received } if received == limits
    ));
}

#[tokio::test]
async fn commands_clicked_while_the_engine_is_unreachable_are_never_replayed() {
    // Reserve a port, then release it so nothing is listening yet.
    let reserved = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = reserved.local_addr().unwrap().port();
    drop(reserved);

    let mut console = start_console(port, Some(ALICE));
    tokio::time::sleep(Duration::from_millis(100)).await; // first connect attempt failed
    // A stale click against a dead link...
    console.send(SessionCommand::Halt {
        reason: "stale click".to_string(),
        flatten: true,
    });

    // ...then the engine comes up on that port.
    let (app, engine) = engine_router();
    let listener = TcpListener::bind(("127.0.0.1", port)).await.unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    console
        .pump_until("reconnect", |s| s.can_command() && s.snapshot.is_some())
        .await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(
        !engine.kill_switch.is_engaged(),
        "a command issued while disconnected must not fire after reconnect"
    );
    assert!(!engine.kill_switch.flatten_requested());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn operator_set_param_updates_drift_script_order_quantity_through_engine_ws() {
    use apexes_backtest::clock::BacktestClock;
    use apexes_backtest::cost_model::{CostModel, FlatFeeSchedule};
    use apexes_backtest::ems_adapter::MatchingEngineChildOrderSink;
    use apexes_backtest::order_executor_adapter::{
        BacktestLiquidationPolicy, MatchingEngineOrderExecutor, NeverFillSupplementalFillSource,
    };
    use apexes_backtest::unified_loop::{UnifiedLoopConfig, run_unified_event_loop};
    use apexes_backtest::{ControlHandle, MatchingEngine, ReplaySpeed};
    use apexes_core::{
        AssetClass, DepthUpdate, Instrument, MarketEvent, MarketType, PriceLevel, TradeEvent, Venue,
    };
    use apexes_strategy::drift_dsl::DriftScriptStrategy;
    use std::path::PathBuf;
    use std::sync::Mutex;

    let fixture = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../apexes-backtest/tests/fixtures/live_tuned_order.drift");

    let mut initial_snapshot = snapshot();
    initial_snapshot.open_orders.clear();
    initial_snapshot.params = HashMap::from([("quantity".to_string(), dec!(0.01))]);
    initial_snapshot.timestamp = Utc::now() - chrono::Duration::seconds(4);

    let (control_handle, command_tx, snapshot_rx) =
        ControlHandle::new(Duration::ZERO, initial_snapshot);
    let (stop_tx, stop_rx) = tokio::sync::oneshot::channel();
    let kill_switch = Arc::new(KillSwitch::new());
    let security = ServerSecurity {
        tokens: Some(Arc::new(
            TokenSet::from_spec(&format!("alice:operator:{ALICE},bob:viewer:{BOB}")).unwrap(),
        )),
        audit: None,
    };
    let app = build_app_secured(
        command_tx,
        snapshot_rx,
        stop_tx,
        Some(Arc::clone(&kill_switch)),
        security,
    );
    let port = serve(app).await;

    let instrument = Instrument {
        symbol: "BTCUSDT".to_string(),
        market_type: MarketType::Crypto,
        venue: Venue::Binance,
        asset_class: AssetClass::Perpetual,
        base_currency: Some("BTC".to_string()),
        quote_currency: Some("USDT".to_string()),
        tick_size: dec!(0.01),
        lot_size: dec!(0.001),
        multiplier: dec!(1),
    };
    let cost_model = CostModel {
        fee_schedule: Box::new(FlatFeeSchedule {
            maker_bps: rust_decimal::Decimal::ZERO,
            taker_bps: rust_decimal::Decimal::ZERO,
        }),
        funding_rate_bps: None,
    };
    let matching_engine = Arc::new(Mutex::new(MatchingEngine::new(cost_model, dec!(0.5))));
    let executor = Arc::new(MatchingEngineOrderExecutor::new(Arc::clone(
        &matching_engine,
    )));
    let child_order_sink: Arc<dyn apexes_ems::ChildOrderSink> = Arc::new(
        MatchingEngineChildOrderSink::new(Arc::clone(&matching_engine)),
    );
    let ems: Arc<dyn apexes_ems::Ems> = Arc::new(apexes_ems::InMemoryEms::new(
        child_order_sink,
        Arc::new(apexes_strategy::PriceAndFeeScorer),
        HashMap::new(),
        None,
    ));

    let config = UnifiedLoopConfig {
        instruments: vec![instrument],
        initial_balances: HashMap::from([("USDT".to_string(), dec!(10_000))]),
        initial_positions: HashMap::new(),
        initial_ledger: None,
        initial_market_condition_monitor: None,
        funding_rate_bps: None,
        risk_free_return: rust_decimal::Decimal::ZERO,
        risk_checker: None,
        margin_tiers: HashMap::new(),
        market_condition_config: None,
        control: Some(control_handle),
        initial_prices: HashMap::new(),
        symbol_rules: HashMap::new(),
    };

    let (market_tx, market_rx) = futures::channel::mpsc::unbounded::<MarketEvent>();
    let (report_tx, report_rx) = tokio::sync::oneshot::channel();
    std::thread::spawn(move || {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("loop runtime");
        let _guard = rt.enter();
        let strategy = DriftScriptStrategy::from_file(&fixture)
            .expect("the live-tuned order fixture must parse and initialize");
        let report = futures::executor::block_on(run_unified_event_loop(
            config,
            market_rx,
            BacktestClock::new(ReplaySpeed::AsFastAsPossible),
            executor,
            Arc::new(BacktestLiquidationPolicy),
            NeverFillSupplementalFillSource,
            ems,
            strategy,
            Some(stop_rx),
            None,
        ));
        let _ = report_tx.send(report);
    });

    let mut operator = start_console(port, Some(ALICE));
    let mut viewer = start_console(port, Some(BOB));

    operator
        .pump_until("operator identity + initial snapshot", |s| {
            s.can_command()
                && s.snapshot
                    .as_ref()
                    .is_some_and(|snap| snap.params.get("quantity") == Some(&dec!(0.01)))
        })
        .await;
    viewer
        .pump_until("viewer initial snapshot", |s| {
            s.status.as_ref().is_some_and(|st| st.role == "viewer")
                && s.snapshot
                    .as_ref()
                    .is_some_and(|snap| snap.params.get("quantity") == Some(&dec!(0.01)))
        })
        .await;

    let now = Utc::now();
    // Seed the matching engine order book and trigger the initial 0.01 fill.
    market_tx
        .unbounded_send(MarketEvent::Depth(DepthUpdate {
            source: None,
            asset_class: None,
            symbol: "BTCUSDT".to_string(),
            venue: Venue::Binance,
            bids: vec![PriceLevel {
                price: dec!(99),
                quantity: dec!(10),
            }],
            asks: vec![PriceLevel {
                price: dec!(100),
                quantity: dec!(10),
            }],
            sequence: None,
            source_range: None,
            is_snapshot: true,
            timestamp: now - chrono::Duration::seconds(3),
        }))
        .unwrap();
    market_tx
        .unbounded_send(MarketEvent::Trade(TradeEvent {
            symbol: "BTCUSDT".to_string(),
            venue: Venue::Binance,
            price: dec!(100),
            quantity: dec!(1),
            side: None,
            trade_id: None,
            timestamp: now - chrono::Duration::seconds(2),
        }))
        .unwrap();

    // Wait for the post-trade snapshot so the operator has a fresh observation.
    operator
        .pump_until("first trade snapshot", |s| {
            s.snapshot
                .as_ref()
                .is_some_and(|snap| snap.timestamp >= now - chrono::Duration::seconds(2))
        })
        .await;

    // A viewer cannot tune strategy parameters even if a modified client sends SetParam.
    viewer.send(SessionCommand::SetParam {
        name: "quantity".to_string(),
        value: dec!(0.99),
    });
    viewer
        .pump_until("viewer SetParam denial", |s| {
            s.notice.as_deref().is_some_and(|n| n.contains("viewer"))
        })
        .await;

    // Operator submits SetParam("quantity", 0.02) through the parameter observation fence.
    operator
        .state
        .param_edits
        .insert("quantity".to_string(), "0.02".to_string());
    let Requested::Send(set_param_cmd) = operator.state.request_set_param("quantity") else {
        panic!("fresh operator session must accept valid SetParam edit");
    };
    assert!(
        operator.state.pending_params.contains_key("quantity"),
        "SetParam must enter pending observation state until a newer snapshot confirms 0.02"
    );
    operator.send(set_param_cmd);

    // Allow the WebSocket frame to reach the engine's command channel before the next tick.
    tokio::time::sleep(Duration::from_millis(100)).await;

    // Second trade runs with the previous 0.01 quantity, then drain_commands applies 0.02
    // and publishes the updated snapshot.
    market_tx
        .unbounded_send(MarketEvent::Trade(TradeEvent {
            symbol: "BTCUSDT".to_string(),
            venue: Venue::Binance,
            price: dec!(100),
            quantity: dec!(1),
            side: None,
            trade_id: None,
            timestamp: now - chrono::Duration::seconds(1),
        }))
        .unwrap();

    operator
        .pump_until("operator observes updated quantity 0.02", |s| {
            !s.pending_params.contains_key("quantity")
                && s.snapshot
                    .as_ref()
                    .is_some_and(|snap| snap.params.get("quantity") == Some(&dec!(0.02)))
        })
        .await;
    viewer
        .pump_until("viewer observes updated quantity 0.02", |s| {
            s.snapshot
                .as_ref()
                .is_some_and(|snap| snap.params.get("quantity") == Some(&dec!(0.02)))
        })
        .await;

    // Third trade must use the live-tuned 0.02 quantity.
    market_tx
        .unbounded_send(MarketEvent::Trade(TradeEvent {
            symbol: "BTCUSDT".to_string(),
            venue: Venue::Binance,
            price: dec!(100),
            quantity: dec!(1),
            side: None,
            trade_id: None,
            timestamp: now,
        }))
        .unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;

    // Stop the engine cleanly through the operator console.
    assert_eq!(
        operator.state.request(OperatorAction::Stop),
        Requested::NeedsConfirmation
    );
    let stop_cmd = operator.state.confirm().expect("stop confirmed");
    operator.send(stop_cmd);
    drop(market_tx);

    let report = tokio::time::timeout(Duration::from_secs(10), report_rx)
        .await
        .expect("unified loop must exit promptly on Stop")
        .expect("unified loop thread must not panic")
        .expect("unified loop must return Ok(BacktestReport)");

    assert_eq!(
        report.trades.len(),
        3,
        "expected three fills (initial, tick draining SetParam, and tuned tick): {:?}",
        report.trades
    );
    assert_eq!(report.trades[0].quantity, dec!(0.01));
    assert_eq!(report.trades[1].quantity, dec!(0.01));
    assert_eq!(report.trades[2].quantity, dec!(0.02));
}
