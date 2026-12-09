//! F04.02: public Spot data through the real gateway, guarded subscriber and
//! managed live runner, with mock execution and isolated PostgreSQL. No orders.
use apexes_backtest::CostModel;
use apexes_backtest::clock::LiveObservationPolicy;
use apexes_backtest::cost_model::FlatFeeSchedule;
use apexes_backtest::observation_receipt::{
    CompletedObservation, ObservationClock, ObservationReceipt, ObservationTimingExport,
};
use apexes_core::binance_network::BinanceNetwork;
use apexes_core::registry::Registry;
use apexes_core::{AssetClass, BarInterval, Instrument, MarketEvent, MarketType, Venue};
use apexes_engine::GatewayMarketDataProvider;
use apexes_live_trading::timing_retention::run_live_trading_with_timing_retention_on_stop;
use apexes_live_trading::{
    ExchangeSnapshot, LiveTradingConfig, RecoverySelection, StrategyStartup, recover_live_state,
};
use apexes_market_data::BinanceMarketDataProvider;
use apexes_market_data_gateway::{Gateway, build_app_for_network};
use apexes_message_bus::MarketEventBus;
use apexes_oms::{ExecutionGateway, KillSwitch, MockExecutionGateway, OrderManager, OrderStore};
use apexes_strategy::checkpoint::{
    CheckpointError, StateCursor, StateIdentity, ValidatedState, capture,
};
use apexes_strategy::{OrderIntent, Strategy, StrategyContext};
use chrono::{DateTime, Utc};
use rust_decimal_macros::dec;
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::oneshot;

const OWNER: &str = "strategy-restore-owner";
const OWNER_SHA256: &str = "36683112f9f1a6b031c09636c206edda34a57d3c6ac8534ea7b018c0e33900fb";
const TEST_DB: &str = "postgres://apexes:apexes@localhost:5432/apexes";
type Callbacks = Arc<Mutex<Vec<(MarketEvent, DateTime<Utc>)>>>;

#[derive(Default)]
struct Probe {
    value: u64,
    callbacks: Callbacks,
    first_trade: Option<i64>,
    trade_seconds: HashSet<i64>,
    closed: HashSet<i64>,
    stop: Option<oneshot::Sender<()>>,
}

impl Strategy for Probe {
    fn on_market_event(&mut self, event: &MarketEvent, ctx: &StrategyContext) -> Vec<OrderIntent> {
        self.value += 1;
        assert!(self.value <= 100_042, "bounded callback sample exceeded");
        self.callbacks
            .lock()
            .unwrap()
            .push((event.clone(), ctx.now));
        match event {
            MarketEvent::Trade(trade) => {
                self.first_trade.get_or_insert(trade.timestamp.timestamp());
                self.trade_seconds.insert(trade.timestamp.timestamp());
            }
            MarketEvent::Bar(bar) if bar.interval == BarInterval::OneSecond => {
                let second = bar.open_time.timestamp();
                if self.first_trade.is_some_and(|first| second > first) {
                    assert!(self.trade_seconds.contains(&second));
                    assert!(self.closed.insert(second));
                    assert!(bar.close_time <= ctx.now && bar.volume > dec!(0));
                }
            }
            _ => {}
        }
        if self.closed.len() >= 3
            && let Some(stop) = self.stop.take()
        {
            stop.send(()).unwrap();
        }
        vec![]
    }

    fn checkpoint_schema_version(&self) -> Option<u32> {
        Some(1)
    }

    fn checkpoint_payload(&self) -> Result<String, CheckpointError> {
        Ok(self.value.to_string())
    }

    fn restore_checkpoint(&mut self, state: &ValidatedState<'_>) -> Result<(), CheckpointError> {
        self.value = state
            .payload()
            .parse()
            .map_err(|_| CheckpointError::Payload)?;
        Ok(())
    }
}

fn config(instruments: Vec<Instrument>, url: String, health: Arc<KillSwitch>) -> LiveTradingConfig {
    LiveTradingConfig {
        instruments,
        initial_balances: HashMap::from([("USDT".into(), dec!(100000))]),
        initial_positions: HashMap::new(),
        cost_model: CostModel {
            fee_schedule: Box::new(FlatFeeSchedule {
                maker_bps: dec!(0),
                taker_bps: dec!(0),
            }),
            funding_rate_bps: None,
        },
        margin_tiers: HashMap::new(),
        market_condition_config: None,
        auto_derisk_live: false,
        initial_prices: HashMap::new(),
        symbol_rules: HashMap::new(),
        risk_free_return: dec!(0),
        reconcile_interval: Duration::from_secs(3600),
        ems_postgres_url: url,
        control: None,
        kill_switch: Some(health),
        stale_data_timeout: Some(Duration::from_secs(30)),
        stale_data_halt_policy: Default::default(),
        resync: None,
        position_source: None,
    }
}

#[tokio::test]
#[ignore = "requires public Spot and isolated local PostgreSQL; mock execution only"]
async fn public_gateway_runtime_callbacks_match_acknowledged_capture() {
    let id = uuid::Uuid::new_v4().simple().to_string();
    let schema = format!("public_runtime_test_{id}");
    let admin = sqlx::PgPool::connect(TEST_DB).await.unwrap();
    sqlx::query(sqlx::AssertSqlSafe(format!("CREATE SCHEMA {schema}")))
        .execute(&admin)
        .await
        .unwrap();
    let url = format!("{TEST_DB}?options[search_path]={schema}");
    let dir = std::env::temp_dir().join(format!("apexes-public-runtime-{id}"));
    std::fs::create_dir(&dir).unwrap();
    let path = dir.join("timing.json");
    let instruments = vec![
        Instrument::new(
            "BTCUSDT",
            MarketType::Crypto,
            Venue::Binance,
            AssetClass::Spot,
            Some("BTC".into()),
            Some("USDT".into()),
            dec!(0.01),
            dec!(0.0001),
            dec!(1),
        )
        .unwrap(),
    ];
    let network = BinanceNetwork::Mainnet;
    let gateway = Arc::new(Gateway::new(
        Box::new(BinanceMarketDataProvider::for_network(network).with_quiet_bars(true)),
        8192,
    ));
    let token = "local-public-runtime-qualification";
    let app = build_app_for_network(
        gateway.clone(),
        None,
        instruments.clone(),
        Some(Arc::new(apexes_security::BearerToken::new(token))),
        Some(network.as_str().into()),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let service = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let health = Arc::new(KillSwitch::managed());
    let client = GatewayMarketDataProvider::new(format!("ws://{address}/market"))
        .with_token(Some(token.into()))
        .with_expected_network(network)
        .with_live_guard(health.clone(), Duration::from_secs(30));
    let registry = Registry::new();
    let execution: Arc<dyn ExecutionGateway> = Arc::new(MockExecutionGateway::new());
    registry
        .register::<Arc<dyn ExecutionGateway>, ()>((), execution)
        .unwrap();
    registry
        .register::<Arc<MarketEventBus>, Venue>(
            Venue::Binance,
            Arc::new(MarketEventBus::new_with_capacity(Box::new(client), 8192)),
        )
        .unwrap();
    registry
        .register::<LiveObservationPolicy, ()>((), LiveObservationPolicy::ConsumerUtc)
        .unwrap();
    let mut store = OrderStore::new(&url).await.unwrap();
    store.bind_spot_inventory(OWNER).await.unwrap();
    let identity = StateIdentity {
        strategy: "counter".into(),
        revision: "1".into(),
        config_sha256: "f".repeat(64),
        scope: "live:strategy-restore-owner:BTCUSDT".into(),
        payload_version: 1,
    };
    let predecessor = StateCursor {
        ordinal: 10,
        observed_at: Utc::now() - chrono::TimeDelta::minutes(1),
    };
    let envelope = capture(
        &Probe {
            value: 42,
            ..Default::default()
        },
        identity.clone(),
        predecessor,
    )
    .unwrap();
    let receipt = store
        .publish_strategy_checkpoint(None, &identity, predecessor, &envelope)
        .await
        .unwrap();
    let selection = RecoverySelection::new(OWNER_SHA256.into(), receipt, HashMap::new()).unwrap();
    let cfg = config(instruments.clone(), url.clone(), health.clone());
    let mut manager = OrderManager::new(store, &registry)
        .await
        .unwrap()
        .with_kill_switch(health.clone())
        .with_spot_scope(&instruments);
    health.begin_reconciliation();
    recover_live_state(&mut manager, &[AssetClass::Spot], async {
        Ok(ExchangeSnapshot::default())
    })
    .await
    .unwrap();
    assert!(manager.spot_inventory_fills().await.unwrap().is_empty());
    let (stop, receiver) = oneshot::channel();
    let candidate = Probe {
        stop: Some(stop),
        ..Default::default()
    };
    let callbacks = candidate.callbacks.clone();
    let startup = StrategyStartup::Restore {
        active: Probe::default(),
        candidate,
        selection: Box::new(selection),
    };
    gateway.connect(&instruments).await.unwrap();
    let result = tokio::time::timeout(
        Duration::from_secs(35),
        run_live_trading_with_timing_retention_on_stop(
            cfg,
            &registry,
            startup,
            manager,
            futures::stream::empty(),
            receiver,
            &path,
        ),
    )
    .await;
    service.abort();
    let run = result.expect("runtime deadline").unwrap();
    assert!(run.report.trades.is_empty());
    assert!(!health.is_engaged(), "{:?}", health.reason());
    let events = callbacks.lock().unwrap().clone();
    assert!(events.len() <= 100_000);
    let records = events
        .into_iter()
        .enumerate()
        .map(|(i, (event, observed_at))| CompletedObservation {
            cursor: StateCursor {
                ordinal: predecessor.ordinal + i as u64 + 1,
                observed_at,
            },
            event,
        })
        .collect::<Vec<_>>();
    let scope = vec![(Venue::Binance, "BTCUSDT".into())];
    let through = records.last().unwrap().cursor;
    let expected = ObservationReceipt::build(
        predecessor,
        through,
        ObservationClock::ConsumerUtc,
        &scope,
        &records,
    )
    .unwrap();
    assert_eq!(run.capture.records, records);
    assert_eq!(run.capture.receipt, expected);
    assert_eq!(run.retention.unwrap(), expected);
    assert_eq!(run.boundary.checkpoint.cursor, through);
    let verified =
        ObservationTimingExport::decode_verified(&std::fs::read(&path).unwrap(), &expected, &scope)
            .unwrap();
    assert_eq!(verified.records, records);
    let mut store = OrderStore::new(&url).await.unwrap();
    store.bind_spot_inventory(OWNER).await.unwrap();
    store.verify_coherent_boundary(&run.boundary).await.unwrap();
    let pool = sqlx::PgPool::connect(&url).await.unwrap();
    let orders: i64 = sqlx::query_scalar("SELECT count(*) FROM orders")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(orders, 0);
    pool.close().await;
    drop(store);
    eprintln!(
        "qualified {} exact runtime callbacks; committed boundary and retained timing, no orders",
        records.len()
    );
    sqlx::query(sqlx::AssertSqlSafe(format!("DROP SCHEMA {schema} CASCADE")))
        .execute(&admin)
        .await
        .unwrap();
    std::fs::remove_dir_all(dir).unwrap();
}
