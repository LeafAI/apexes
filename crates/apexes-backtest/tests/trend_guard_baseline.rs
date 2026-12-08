//! F00.01: deterministic, offline replay of the original deployed Drift
//! strategy through the real matching engine and shared trading loop.
//! Synthetic data tests execution correctness, not trading profitability.

use apexes_backtest::{
    BacktestConfig, BacktestReport, CostModel, FlatFeeSchedule, InMemoryMarketDataSource,
    ReplaySpeed, run_backtest,
};
use apexes_core::registry::Registry;
use apexes_core::{
    AssetClass, Bar, BarInterval, DepthUpdate, Instrument, MarketEvent, MarketType, PriceLevel,
    Side, TradeEvent, Venue,
};
use apexes_strategy::drift_dsl::DriftScriptStrategy;
use chrono::{Duration, NaiveDate, TimeZone, Utc};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use std::{
    collections::HashMap,
    io::Write,
    path::Path,
    sync::{Arc, Mutex},
};

const SYMBOL: &str = "ETHUSDT";

fn fixture(prices: &[Decimal]) -> Vec<MarketEvent> {
    let start = Utc.with_ymd_and_hms(2026, 1, 1, 0, 0, 0).unwrap();
    let mut events = Vec::with_capacity(prices.len() * 2);
    for (i, &price) in prices.iter().enumerate() {
        let timestamp = start + Duration::seconds(i as i64 * 2);
        events.push(MarketEvent::Depth(DepthUpdate {
            source: None,
            asset_class: None,
            symbol: SYMBOL.into(),
            venue: Venue::Binance,
            bids: vec![PriceLevel {
                price: price - dec!(0.01),
                quantity: dec!(10),
            }],
            asks: vec![PriceLevel {
                price: price + dec!(0.01),
                quantity: dec!(10),
            }],
            sequence: Some(i as u64 + 1),
            source_range: None,
            is_snapshot: true,
            timestamp,
        }));
        events.push(MarketEvent::Trade(TradeEvent {
            symbol: SYMBOL.into(),
            venue: Venue::Binance,
            price,
            quantity: dec!(1),
            side: Some(Side::Buy),
            trade_id: Some(format!("fixture-{i}")),
            timestamp: timestamp + Duration::seconds(1),
        }));
    }
    events
}

fn replay(prices: &[Decimal], taker_bps: Decimal) -> BacktestReport {
    replay_with_registry(prices, taker_bps, &Registry::new())
}

fn replay_with_registry(
    prices: &[Decimal],
    taker_bps: Decimal,
    registry: &Registry,
) -> BacktestReport {
    let script =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../../deploy/strategy.trend_guard.drift");
    replay_with_script(prices, taker_bps, registry, &script)
}

fn replay_with_script(
    prices: &[Decimal],
    taker_bps: Decimal,
    registry: &Registry,
    script: &Path,
) -> BacktestReport {
    replay_events(fixture(prices), taker_bps, registry, script)
}

fn replay_events(
    events: Vec<MarketEvent>,
    taker_bps: Decimal,
    registry: &Registry,
    script: &Path,
) -> BacktestReport {
    replay_events_with_instruments(
        events,
        taker_bps,
        registry,
        script,
        vec![comparison_instrument(SYMBOL, "ETH")],
    )
}

fn comparison_instrument(symbol: &str, base: &str) -> Instrument {
    Instrument::new(
        symbol,
        MarketType::Crypto,
        Venue::Binance,
        AssetClass::Spot,
        Some(base.into()),
        Some("USDT".into()),
        dec!(0.01),
        dec!(0.0001),
        dec!(1),
    )
    .unwrap()
}

fn replay_events_with_instruments(
    events: Vec<MarketEvent>,
    taker_bps: Decimal,
    registry: &Registry,
    script: &Path,
    instruments: Vec<Instrument>,
) -> BacktestReport {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let _guard = rt.enter();
    let strategy = DriftScriptStrategy::from_file(script).unwrap();
    let config = BacktestConfig {
        instruments,
        date_range: NaiveDate::from_ymd_opt(2026, 1, 1).unwrap()
            ..NaiveDate::from_ymd_opt(2026, 1, 2).unwrap(),
        initial_balances: HashMap::from([("USDT".into(), dec!(1000))]),
        cost_model: CostModel {
            fee_schedule: Box::new(FlatFeeSchedule {
                maker_bps: Decimal::ZERO,
                taker_bps,
            }),
            funding_rate_bps: None,
        },
        speed: ReplaySpeed::AsFastAsPossible,
        queue_position_factor: Decimal::ZERO,
        risk_free_return: Decimal::ZERO,
        margin_tiers: HashMap::new(),
        market_condition_config: None,
        control: None,
    };
    // Drift internally uses Handle::block_on: enter the runtime but drive
    // the loop outside Tokio's task context, just as apexes-engine does.
    let source = if apexes_backtest::EventLatencyPolicy::from_registry(registry)
        .unwrap()
        .is_some()
    {
        // This fixture is an unsealed export. Causal replay must observe bars
        // at close, not open, or intervening trades are discarded as regressions.
        let mut events = events;
        apexes_backtest::market_data_source::order_unsealed_observations(&mut events).unwrap();
        InMemoryMarketDataSource::from_observation_ordered(events).unwrap()
    } else {
        InMemoryMarketDataSource::new(events)
    };
    futures::executor::block_on(run_backtest(config, registry, source, strategy)).unwrap()
}

fn trending_prices() -> Vec<Decimal> {
    let mut prices = vec![dec!(100); 120];
    prices.extend((1..=60).map(|i| dec!(100) + Decimal::from(i) * dec!(0.05)));
    prices.extend([dec!(98); 40]);
    prices
}

fn economic_report(report: &BacktestReport) -> serde_json::Value {
    // Execution IDs are deliberately random UUIDs. Keep all other report
    // fields, including timestamps, quantity, fees and equity, comparable.
    let mut value = serde_json::to_value(report).unwrap();
    let mut indices = std::collections::HashMap::new();
    for (index, fill) in value["trades"]
        .as_array_mut()
        .unwrap()
        .iter_mut()
        .enumerate()
    {
        let fields = fill.as_object_mut().unwrap();
        let id = fields.remove("id").unwrap();
        assert!(indices.insert(id.to_string(), index).is_none());
        fields.remove("order_id");
    }
    if let Some(symbols) = value["execution_performance"]["per_symbol"].as_object_mut() {
        for summary in symbols.values_mut() {
            if let Some(closes) = summary
                .get_mut("exit_attribution")
                .and_then(|a| a.get_mut("closes"))
                .and_then(serde_json::Value::as_array_mut)
            {
                for close in closes {
                    let id = close["fill_id"].to_string();
                    close["fill_id"] = serde_json::json!(indices[&id]);
                }
            }
        }
    }
    value
}

#[test]
fn stale_depth_policy_changes_replay_and_is_reported() {
    let registry = Registry::new();
    let policy = apexes_backtest::SimulatedDepthPolicy {
        max_age_ms: 500,
        sequence: apexes_backtest::DepthSequence::Contiguous,
    };
    registry
        .register::<apexes_backtest::SimulatedDepthPolicy, ()>((), policy)
        .unwrap();
    let prices = trending_prices();
    let strict = replay_with_registry(&prices, dec!(10), &registry);
    assert!(
        strict.trades.is_empty(),
        "fixture trades arrive one second after depth"
    );
    assert_eq!(strict.simulated_depth, Some(policy));
    let legacy = replay(&prices, dec!(10));
    assert_eq!(legacy.trades.len(), 2);
    assert!(legacy.simulated_depth.is_none());
}

#[test]
fn bounded_ioc_replay_does_not_buy_above_reference_and_reports_policy() {
    let registry = Registry::new();
    let policy = apexes_backtest::SimulatedExecution::BoundedSpotIoc {
        rules: std::collections::BTreeMap::from([(
            SYMBOL.into(),
            apexes_core::SymbolRules {
                quantity_step: dec!(0.0001),
                min_quantity: dec!(0.0001),
                max_quantity: dec!(100),
                price_tick: dec!(0.01),
                min_notional: dec!(5),
            },
        )]),
        max_reference_age_ms: 1000,
    };
    registry
        .register::<apexes_backtest::SimulatedExecution, ()>((), policy.clone())
        .unwrap();
    let prices = trending_prices();
    let bounded = replay_with_registry(&prices, dec!(10), &registry);
    assert!(
        bounded.trades.is_empty(),
        "all synthetic asks exceed the trade reference"
    );
    assert_eq!(bounded.simulated_execution, Some(policy));
    let unrestricted = replay(&prices, dec!(10));
    assert_eq!(unrestricted.trades.len(), 2);
    assert_eq!(
        unrestricted.simulated_execution,
        Some(apexes_backtest::SimulatedExecution::UnrestrictedMarket)
    );
    let mut old = serde_json::to_value(&unrestricted).unwrap();
    old.as_object_mut().unwrap().remove("simulated_execution");
    assert!(
        serde_json::from_value::<BacktestReport>(old)
            .unwrap()
            .simulated_execution
            .is_none()
    );
}

#[test]
fn flat_market_does_not_create_orders() {
    let report = replay(&[dec!(100); 250], dec!(10));
    assert!(report.trades.is_empty());
    assert!(!report.equity_curve.is_empty());
    assert!(
        report
            .equity_curve
            .iter()
            .all(|(_, value)| *value == dec!(1000))
    );
}

#[test]
fn trend_guard_round_trip_is_reproducible_and_cost_sensitive() {
    let prices = trending_prices();
    let paid = replay(&prices, dec!(10));
    let repeated = replay(&prices, dec!(10));
    let free = replay(&prices, Decimal::ZERO);
    assert_eq!(economic_report(&paid), economic_report(&repeated));
    assert_eq!(paid.trades.len(), 2, "{:?}", paid.trades);
    let fees = paid.simulated_fees.as_ref().unwrap();
    assert_eq!(fees.label(), "Modeled fees");
    assert_eq!(fees.rates_by_venue["Binance"].taker_bps, dec!(10));
    assert_eq!(free.simulated_fees.as_ref().unwrap().label(), "ZERO FEES");
    let mut legacy = serde_json::to_value(&paid).unwrap();
    legacy.as_object_mut().unwrap().remove("simulated_fees");
    assert!(
        serde_json::from_value::<BacktestReport>(legacy)
            .unwrap()
            .simulated_fees
            .is_none()
    );
    let (buy, sell) = (&paid.trades[0], &paid.trades[1]);
    assert_eq!(buy.side, Side::Buy);
    assert_eq!(sell.side, Side::Sell);
    assert_eq!(buy.quantity, sell.quantity);
    assert_eq!(buy.quantity, dec!(0.4977));
    assert_eq!(buy.price, dec!(100.46));
    assert_eq!(sell.price, dec!(101.99));
    assert!(buy.filled_at < sell.filled_at);
    for fill in &paid.trades {
        assert_eq!(fill.fee, fill.price * fill.quantity * dec!(0.001));
    }
    assert_eq!(free.trades.len(), 2);
    for (paid_fill, free_fill) in paid.trades.iter().zip(&free.trades) {
        assert_eq!(paid_fill.price, free_fill.price);
        assert_eq!(paid_fill.quantity, free_fill.quantity);
        assert_eq!(paid_fill.filled_at, free_fill.filled_at);
        assert_eq!(free_fill.fee, Decimal::ZERO);
    }
    let fees = buy.fee + sell.fee;
    let expected = dec!(1000) + (sell.price - buy.price) * buy.quantity - fees;
    assert_eq!(paid.equity_curve.last().unwrap().1, expected);
    assert_eq!(free.equity_curve.last().unwrap().1 - expected, fees);
    let accounting = &paid.spot_pnl[&buy.symbol];
    assert_eq!(
        accounting.gross_pnl,
        Some((sell.price - buy.price) * buy.quantity)
    );
    assert_eq!(accounting.fee_at_execution, Some(fees));
    assert_eq!(accounting.fee_at_mark, Some(fees));
    assert_eq!(accounting.net_pnl, Some(expected - dec!(1000)));
    assert_eq!(accounting.net_realized, accounting.net_pnl);
    assert_eq!(accounting.net_unrealized, Some(Decimal::ZERO));
}

#[test]
fn trend_guard_can_stop_out_after_a_filled_entry() {
    let mut prices = vec![dec!(100); 120];
    prices.extend((1..=9).map(|i| dec!(100) + Decimal::from(i) * dec!(0.05)));
    prices.extend([dec!(100.45); 25]);
    prices.extend([dec!(98); 40]);

    let report = replay(&prices, dec!(10));
    assert_eq!(report.trades.len(), 2, "{:?}", report.trades);
    let (buy, sell) = (&report.trades[0], &report.trades[1]);
    assert_eq!(buy.side, Side::Buy);
    assert_eq!(sell.side, Side::Sell);
    assert_eq!(buy.quantity, sell.quantity);
    assert_eq!(sell.price, dec!(97.99));
    assert!(sell.price < buy.price * dec!(0.994));
    assert!(report.equity_curve.last().unwrap().1 < dec!(1000));
}

#[test]
fn trend_guard_exits_even_when_daily_entry_budget_is_exhausted() {
    let registry = Registry::new();
    let checker = apexes_risk::CompositeRiskChecker::new().with_pre_trade_check(Box::new(
        apexes_risk::LimitChecker::new(apexes_risk::RiskLimits {
            max_daily_trade_count: Some(1),
            ..Default::default()
        }),
    ));
    registry
        .register::<Arc<apexes_risk::CompositeRiskChecker>, ()>((), Arc::new(checker))
        .unwrap();
    let report = replay_with_registry(&trending_prices(), dec!(10), &registry);
    assert_eq!(report.trades.len(), 2);
    assert_eq!(report.trades[0].side, Side::Buy);
    assert_eq!(report.trades[1].side, Side::Sell);
}

#[test]
fn trend_guard_protects_recovered_position_on_first_trade_before_warmup() {
    use apexes_strategy::{Position, Strategy, StrategyContext};
    let rt = tokio::runtime::Runtime::new().unwrap();
    let _guard = rt.enter();
    let script =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../../deploy/strategy.trend_guard.drift");
    let mut strategy = DriftScriptStrategy::from_file(&script).unwrap();
    let positions = HashMap::from([(
        SYMBOL.into(),
        Position {
            symbol: SYMBOL.into(),
            quantity: dec!(0.5),
            average_entry_price: dec!(100),
            leverage: None,
            margin_mode: None,
            allocated_margin: Decimal::ZERO,
        },
    )]);
    let balances = HashMap::from([("ETH".into(), dec!(0.5))]);
    let event = fixture(&[dec!(98)]).pop().unwrap();
    let ctx = StrategyContext {
        health: None,
        capital: None,
        costs: None,
        book: None,
        depth_book: None,
        market: None,
        positions: &positions,
        balances: &balances,
        open_orders: &HashMap::new(),
        open_parent_orders: &HashMap::new(),
        margin_status: &HashMap::new(),
        now: Utc::now(),
    };
    let orders = strategy.on_market_event(&event, &ctx);
    assert_eq!(orders.len(), 1);
    assert_eq!(orders[0].side, Side::Sell);
    assert_eq!(orders[0].quantity, dec!(0.5));
    // A failed attempt is paced independently of the entry gap.
    assert!(strategy.on_market_event(&event, &ctx).is_empty());
}

// F00.02: capture the same JSON tracing records the engine can persist.
// Install one stable dispatcher for this integration-test process. Scoped
// dispatchers can change global callsite interest as parallel replays run.
// Only the thread explicitly capturing a replay retains the formatted bytes.
type TraceBuffer = Arc<Mutex<Vec<u8>>>;

thread_local! {
    static TRACE_OUTPUT: std::cell::RefCell<Option<TraceBuffer>> = const {
        std::cell::RefCell::new(None)
    };
}

struct TraceWriter(Option<TraceBuffer>);

impl Write for TraceWriter {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        if let Some(output) = &self.0 {
            output.lock().unwrap().extend_from_slice(bytes);
        }
        Ok(bytes.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

struct TraceCapture;

impl TraceCapture {
    fn start(output: TraceBuffer) -> Self {
        static INIT: std::sync::Once = std::sync::Once::new();
        INIT.call_once(|| {
            let subscriber = tracing_subscriber::fmt()
                .json()
                .with_max_level(tracing::Level::DEBUG)
                .with_writer(|| TraceWriter(TRACE_OUTPUT.with(|slot| slot.borrow().clone())))
                .finish();
            tracing::subscriber::set_global_default(subscriber).unwrap();
        });
        TRACE_OUTPUT.with(|slot| {
            assert!(slot.borrow().is_none(), "nested trace capture");
            *slot.borrow_mut() = Some(output);
        });
        Self
    }
}

impl Drop for TraceCapture {
    fn drop(&mut self) {
        TRACE_OUTPUT.with(|slot| {
            slot.borrow_mut().take();
        });
    }
}

fn trace_replay(
    prices: &[Decimal],
    registry: &Registry,
) -> (BacktestReport, Vec<serde_json::Value>) {
    let output = Arc::new(Mutex::new(Vec::new()));
    let capture = TraceCapture::start(Arc::clone(&output));
    // replay_with_registry drives the trading future on this thread.
    let report = replay_with_registry(prices, dec!(10), registry);
    drop(capture);
    let buffer = output.lock().unwrap();
    let records = std::str::from_utf8(&buffer)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
        .filter(|record| record["target"] == "apexes::decision")
        .map(|record| record["fields"].clone())
        .collect();
    (report, records)
}

#[test]
fn decision_trace_links_real_drift_intents_to_orders_fills_and_ledger() {
    let prices = trending_prices();
    let (report, records) = trace_replay(&prices, &Registry::new());
    assert_eq!(
        economic_report(&report),
        economic_report(&replay(&prices, dec!(10)))
    );
    let intents: Vec<_> = records.iter().filter(|r| r["stage"] == "intent").collect();
    assert_eq!(intents.len(), 2);
    assert!(
        records
            .iter()
            .any(|r| r["stage"] == "decision" && r["intent_count"] == 0)
    );
    assert_eq!(records.iter().filter(|r| r["stage"] == "fill").count(), 2);
    for (intent, fill) in intents.iter().zip(&report.trades) {
        let same_decision = |record: &&serde_json::Value| {
            record["run_id"] == intent["run_id"] && record["event_seq"] == intent["event_seq"]
        };
        assert!(
            records
                .iter()
                .filter(same_decision)
                .any(|r| r["stage"] == "decision" && r["intent_count"] == 1)
        );
        let order = records
            .iter()
            .filter(same_decision)
            .find(|r| {
                r["stage"] == "order_result" && r["intent_ordinal"] == intent["intent_ordinal"]
            })
            .unwrap();
        assert_eq!(order["order_id"], fill.order_id.0.to_string());
        assert!(records.iter().filter(same_decision).any(|r| {
            r["stage"] == "fill"
                && r["order_id"] == order["order_id"]
                && r["fill_id"] == fill.id.0.to_string()
                && r["ledger_result"] == "applied"
        }));
    }
}

#[test]
fn decision_trace_correlates_risk_refusal_without_a_submission() {
    let registry = Registry::new();
    let checker = apexes_risk::CompositeRiskChecker::new().with_pre_trade_check(Box::new(
        apexes_risk::LimitChecker::new(apexes_risk::RiskLimits {
            max_order_quantity: Some(dec!(0.1)),
            ..Default::default()
        }),
    ));
    registry
        .register::<Arc<apexes_risk::CompositeRiskChecker>, ()>((), Arc::new(checker))
        .unwrap();
    let (report, records) = trace_replay(&trending_prices(), &registry);
    assert!(report.trades.is_empty());
    let refused: Vec<_> = records
        .iter()
        .filter(|r| r["stage"] == "risk_rejected")
        .collect();
    assert!(
        !refused.is_empty(),
        "missing risk refusal: {} captured records; non-decision records: {:?}",
        records.len(),
        records
            .iter()
            .filter(|r| r["stage"] != "decision")
            .collect::<Vec<_>>()
    );
    for rejection in refused {
        assert_eq!(rejection["reason"], "order_quantity_exceeded");
        assert!(records.iter().any(|r| r["stage"] == "intent"
            && r["run_id"] == rejection["run_id"]
            && r["event_seq"] == rejection["event_seq"]
            && r["intent_ordinal"] == rejection["intent_ordinal"]));
    }
    assert!(
        !records
            .iter()
            .any(|r| r["stage"] == "order_result" || r["stage"] == "fill")
    );
}

fn retained_research_experiment(
    store: &apexes_research::ResearchStore,
) -> (
    apexes_research::Experiment,
    apexes_research::RuntimeManifest,
) {
    use apexes_research::{Artifact, ArtifactKind, Experiment, RuntimeManifest};
    use std::collections::BTreeMap;

    let retain = |kind, name, bytes| {
        store
            .put(&Artifact::new(kind, name, "1", BTreeMap::new(), bytes).unwrap())
            .unwrap()
    };
    let strategy = retain(
        ArtifactKind::Strategy,
        "trend-guard-v1",
        include_bytes!("../../../deploy/strategy.trend_guard.drift").to_vec(),
    );
    let dataset = retain(
        ArtifactKind::Dataset,
        "synthetic-prices",
        serde_json::to_vec(&trending_prices()).unwrap(),
    );
    let hypothesis = retain(
        ArtifactKind::Hypothesis,
        "fixture-hypothesis",
        b"The fixed V1 script produces identical economic results on replay".to_vec(),
    );
    // All remaining constants and fixture expansion are pinned by the harness
    // executable. The configuration artifact carries the nonzero fee schedule.
    let configuration = retain(
        ArtifactKind::Configuration,
        "baseline-costs",
        serde_json::to_vec(&dec!(10)).unwrap(),
    );
    let executable = std::env::current_exe().unwrap();
    let lockfile = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../Cargo.lock");
    let compiler = std::process::Command::new("rustc")
        .args(["+1.99.0", "-vV"])
        .output()
        .unwrap();
    assert!(
        compiler.status.success(),
        "pinned Rust 1.99.0 toolchain is required"
    );
    let compiler = String::from_utf8(compiler.stdout).unwrap();
    let toolchain = compiler
        .lines()
        .find_map(|line| line.strip_prefix("release: "))
        .map(|release| format!("rustc {release}"))
        .unwrap();
    let target = compiler
        .lines()
        .find_map(|line| line.strip_prefix("host: "))
        .unwrap()
        .to_owned();
    let runtime =
        RuntimeManifest::from_files(executable, lockfile, &toolchain, &target, &[]).unwrap();
    let runtime_artifact = store.put(&runtime.to_artifact().unwrap()).unwrap();
    (
        Experiment::new_with_runtime_artifact(
            strategy,
            dataset,
            hypothesis,
            configuration,
            runtime_artifact,
            0,
        )
        .unwrap(),
        runtime,
    )
}

struct PinnedTrendGuardExecutor {
    runtime: apexes_research::RuntimeManifest,
    script: std::path::PathBuf,
}

impl apexes_research::ResearchExecutor for PinnedTrendGuardExecutor {
    fn runtime_manifest(&self) -> &apexes_research::RuntimeManifest {
        &self.runtime
    }

    fn execute(&self, resolved: &apexes_research::ResolvedExperiment) -> Result<Vec<u8>, String> {
        if resolved.runtime_manifest.as_ref() != Some(&self.runtime) || resolved.seed != 0 {
            return Err("retained research runtime/seed mismatch".into());
        }
        std::fs::write(&self.script, resolved.strategy.content()).map_err(|e| e.to_string())?;
        let prices: Vec<Decimal> =
            serde_json::from_slice(resolved.dataset.content()).map_err(|e| e.to_string())?;
        let fee =
            serde_json::from_slice(resolved.configuration.content()).map_err(|e| e.to_string())?;
        let report = replay_with_script(&prices, fee, &Registry::new(), &self.script);
        if report.trades.is_empty() || report.trades.iter().any(|fill| fill.fee <= Decimal::ZERO) {
            return Err("retained Drift replay did not produce fee-bearing trades".into());
        }
        serde_json::to_vec(&economic_report(&report)).map_err(|e| e.to_string())
    }
}

/// F05.01: retain and replay a real Drift strategy through the unchanged
/// unified loop. Synthetic prices demonstrate reproducibility, not profitability.
#[test]
fn research_receipt_replays_retained_strategy_dataset_and_pinned_runtime() {
    use apexes_research::ResearchStore;

    let root = std::env::temp_dir().join(format!("apexes-research-e2e-{}", uuid::Uuid::new_v4()));
    let store = ResearchStore::new(root.join("artifacts")).unwrap();
    let (experiment, runtime) = retained_research_experiment(&store);
    let executor = PinnedTrendGuardExecutor {
        runtime,
        script: root.join("retained.drift"),
    };
    let result = store.run_pinned(&experiment, &executor).unwrap();

    // A newly opened store must resolve retained inputs rather than relying on
    // an in-memory cache or mutable deployment script/current-version pointer.
    let reopened = ResearchStore::open(root.join("artifacts")).unwrap();
    reopened.verify_pinned(&result, &executor).unwrap();
    assert_eq!(reopened.run_pinned(&experiment, &executor).unwrap(), result);

    // A portable closure retains the runtime manifest and can be replayed
    // after the source store is removed, using the same independently pinned build.
    let transferred = ResearchStore::new(root.join("transferred")).unwrap();
    let portable = apexes_research::ResearchClosure::export(&reopened, &result)
        .unwrap()
        .encode(&result)
        .unwrap();
    let closure = apexes_research::ResearchClosure::decode(portable.as_slice(), &result).unwrap();
    assert_eq!(closure.inspect(&result).unwrap().schema_version, 2);
    closure.import(&transferred, &result).unwrap();
    std::fs::remove_dir_all(root.join("artifacts")).unwrap();
    let receipt = transferred.inspect_result(&result).unwrap();
    assert_eq!(receipt.experiment(), &experiment);
    transferred.verify_pinned(&result, &executor).unwrap();
    assert_eq!(
        transferred.run_pinned(&experiment, &executor).unwrap(),
        result
    );
    std::fs::remove_dir_all(root).unwrap();
}

fn comparison_closes() -> Vec<Decimal> {
    let mut closes = vec![dec!(100); 8];
    closes.extend((1..=12).map(|i| dec!(100) + Decimal::from(i) * dec!(0.5)));
    closes.extend([dec!(98); 8]);
    closes
}

fn v2_comparison_fixture() -> Vec<MarketEvent> {
    closed_bar_fixture(comparison_closes())
}

fn closed_bar_fixture(closes: Vec<Decimal>) -> Vec<MarketEvent> {
    let prices: Vec<_> = closes
        .iter()
        .flat_map(|price| std::iter::repeat_n(*price, 30))
        .collect();
    let mut events = fixture(&prices);
    let start = Utc.with_ymd_and_hms(2026, 1, 1, 0, 0, 0).unwrap();
    for (i, price) in closes.into_iter().enumerate() {
        let open_time = start + Duration::minutes(i as i64);
        events.push(MarketEvent::Bar(Bar {
            symbol: SYMBOL.into(),
            venue: Venue::Binance,
            open: price,
            high: price,
            low: price,
            close: price,
            volume: dec!(30),
            interval: BarInterval::OneMinute,
            open_time,
            close_time: open_time + Duration::minutes(1),
        }));
    }
    events
}

fn v2_path() -> std::path::PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../research/strategies/trend_guard_v2.drift")
}

fn comparison_registry() -> Registry {
    let registry = Registry::new();
    registry
        .register::<_, ()>((), apexes_backtest::EventLatencyPolicy { delay_ms: 500 })
        .unwrap();
    registry
}

#[test]
fn trend_guard_v2_comparison_uses_same_events_and_costs_as_v1() {
    let events = v2_comparison_fixture();
    let v1_path =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../../deploy/strategy.trend_guard.drift");
    let registry = comparison_registry();
    let v1 = replay_events(events.clone(), dec!(10), &registry, &v1_path);
    let v2 = replay_events(events.clone(), dec!(10), &registry, &v2_path());
    assert!(
        !v1.trades.is_empty(),
        "V1 must execute on the comparison fixture"
    );
    assert!(
        !v2.trades.is_empty(),
        "V2 must execute on the comparison fixture"
    );
    assert_eq!(v2.trades[0].side, Side::Buy);
    assert!(v2.trades.iter().any(|fill| fill.side == Side::Sell));
    assert!(v2.trades.iter().all(|fill| fill.fee > Decimal::ZERO));
    // Same fixture and frozen costs; compare the actual simulator outputs,
    // without asserting that either strategy is economically superior.
    assert_eq!(v1.simulated_fees, v2.simulated_fees);
    let v1_latency = v1.event_latency.as_ref().unwrap();
    let v2_latency = v2.event_latency.as_ref().unwrap();
    assert_eq!(v1_latency.policy, v2_latency.policy);
    assert_eq!(v1_latency.regressing_events, 0);
    assert_eq!(v2_latency.regressing_events, 0);
    let repeat = replay_events(events, dec!(10), &registry, &v2_path());
    assert_eq!(economic_report(&v2), economic_report(&repeat));
}

#[test]
fn trend_guard_v2_refuses_expensive_or_noncausal_entries() {
    let events = v2_comparison_fixture();
    let expensive = replay_events(
        events.clone(),
        dec!(100),
        &comparison_registry(),
        &v2_path(),
    );
    assert!(expensive.trades.is_empty(), "fees exceed target hurdle");
    let legacy = replay_events(events, dec!(10), &Registry::new(), &v2_path());
    assert!(
        legacy.trades.is_empty(),
        "open-time bars cannot authorize V2"
    );
}

const REFERENCE_CANDIDATES: [&str; 4] = [
    "reference_trend",
    "reference_mean_reversion",
    "reference_breakout",
    "reference_relative_strength",
];

fn receipt_reconciled_alternative_plan(
    events: &[MarketEvent],
    source_id: &str,
    include_coverage: bool,
) -> apexes_backtest::alternative_comparison::AlternativeComparisonPlan {
    use apexes_backtest::{
        DepthSequence, EventLatencyPolicy, SimulatedDepthPolicy, SimulatedExecution,
        alternative_comparison::{AlternativeComparisonPlan, compiled_sources},
        historical_dataset::{
            DatasetDefinition, DatasetStream, StreamKind, seal_observation_dataset,
        },
        source_coverage::{CollectionWindow, SequenceContract, SourceCoverage, StreamCoverage},
    };

    let day = NaiveDate::from_ymd_opt(2026, 1, 1).unwrap();
    let mut streams: Vec<_> = [StreamKind::Trade, StreamKind::Depth, StreamKind::Bar]
        .into_iter()
        .map(|kind| DatasetStream {
            venue: Venue::Binance,
            symbol: SYMBOL.into(),
            kind,
        })
        .collect();
    streams.push(DatasetStream {
        venue: Venue::Binance,
        symbol: "BTCUSDT".into(),
        kind: StreamKind::Bar,
    });
    let manifest = seal_observation_dataset(
        DatasetDefinition {
            dataset_id: "alternative-receipt-comparison".into(),
            version: "v1".into(),
            source_id: source_id.into(),
            start_day: day,
            end_day_exclusive: day.succ_opt().unwrap(),
            streams,
        },
        events,
    )
    .unwrap();

    let coverage = include_coverage.then(|| {
        let start = day.and_hms_opt(0, 0, 0).unwrap().and_utc();
        let end = day
            .succ_opt()
            .unwrap()
            .and_hms_opt(0, 0, 0)
            .unwrap()
            .and_utc();
        let boundaries = [
            start,
            start + Duration::minutes(14),
            start + Duration::minutes(50),
            end,
        ];
        let streams = manifest
            .definition
            .streams
            .iter()
            .map(|stream| {
                let windows = boundaries
                    .windows(2)
                    .enumerate()
                    .map(|(index, pair)| {
                        let (window_start, window_end) = (pair[0], pair[1]);
                        let expected_count = events
                            .iter()
                            .filter(|event| {
                                let matches_stream = event.venue() == stream.venue
                                    && event.symbol() == stream.symbol
                                    && matches!(
                                        (stream.kind, event),
                                        (StreamKind::Trade, MarketEvent::Trade(_))
                                            | (StreamKind::Depth, MarketEvent::Depth(_))
                                            | (StreamKind::Bar, MarketEvent::Bar(_))
                                    );
                                let observed_at = match event {
                                    MarketEvent::Trade(trade) => trade.timestamp,
                                    MarketEvent::Depth(depth) => depth.timestamp,
                                    MarketEvent::Bar(bar) => bar.open_time,
                                    MarketEvent::Tick(tick) => tick.timestamp,
                                    MarketEvent::MarkPrice(mark) => mark.timestamp,
                                };
                                matches_stream
                                    && observed_at >= window_start
                                    && observed_at < window_end
                            })
                            .count() as u64;
                        CollectionWindow {
                            receipt_id: format!(
                                "alternative-{:?}-{}-window-{index}",
                                stream.kind, stream.symbol
                            ),
                            start: window_start,
                            end_exclusive: window_end,
                            complete: true,
                            expected_count,
                            sequence_range: None,
                        }
                    })
                    .collect();
                StreamCoverage {
                    stream: stream.clone(),
                    bar_interval: (stream.kind == StreamKind::Bar)
                        .then_some(apexes_core::BarInterval::OneMinute),
                    sequence_contract: SequenceContract::Unavailable,
                    windows,
                }
            })
            .collect();
        SourceCoverage {
            schema_version: 2,
            dataset_id: manifest.definition.dataset_id.clone(),
            dataset_version: manifest.definition.version.clone(),
            source_id: manifest.definition.source_id.clone(),
            replay_sha256: manifest.replay_sha256.clone(),
            streams,
        }
    });

    AlternativeComparisonPlan {
        schema_version: 1,
        sources: compiled_sources(),
        manifest,
        coverage,
        target: comparison_instrument(SYMBOL, "ETH"),
        benchmark: comparison_instrument("BTCUSDT", "BTC"),
        initial_quote: dec!(1000),
        maker_bps: dec!(0),
        taker_bps: dec!(10),
        latency: EventLatencyPolicy { delay_ms: 500 },
        depth: SimulatedDepthPolicy {
            sequence: DepthSequence::SnapshotOnly,
            max_age_ms: 30000,
        },
        execution: SimulatedExecution::UnrestrictedMarket,
        risk_limits: apexes_risk::RiskLimits {
            max_order_quantity: Some(dec!(1)),
            max_order_notional: Some(dec!(75)),
            max_position_per_symbol: Some(dec!(1)),
            ..Default::default()
        },
        namespace: uuid::Uuid::from_u128(2582026),
    }
}

fn alternative_fixture(include_benchmark: bool) -> Vec<MarketEvent> {
    let mut closes = comparison_closes();
    // Extend the shared dip with a recovery and subsequent observation
    // events, so a mean-reversion exit can actually arrive and fill.
    closes.extend([dec!(101); 8]);
    let mut events = closed_bar_fixture(closes);
    if include_benchmark {
        // Both instruments have identical bar boundaries; benchmark is
        // observed before the target at equal close times. It stays flat.
        let benchmark: Vec<_> = events
            .iter()
            .filter_map(|event| match event {
                MarketEvent::Bar(bar) => Some(MarketEvent::Bar(Bar {
                    symbol: "BTCUSDT".into(),
                    open: dec!(200),
                    high: dec!(200),
                    low: dec!(200),
                    close: dec!(200),
                    ..bar.clone()
                })),
                _ => None,
            })
            .collect();
        events.splice(0..0, benchmark);
    }
    events
}

fn reference_replay(
    name: &str,
    events: Vec<MarketEvent>,
    fee: Decimal,
    causal: bool,
    quantity_limit: Decimal,
) -> BacktestReport {
    use apexes_risk::{CompositeRiskChecker, LimitChecker, RiskLimits};
    let registry = if causal {
        comparison_registry()
    } else {
        Registry::new()
    };
    // Fresh checker for every run: its accepted-order counters are mutable.
    registry
        .register::<Arc<CompositeRiskChecker>, ()>(
            (),
            Arc::new(CompositeRiskChecker::new().with_pre_trade_check(Box::new(
                LimitChecker::new(RiskLimits {
                    max_order_quantity: Some(quantity_limit),
                    max_position_per_symbol: Some(dec!(1)),
                    max_order_notional: Some(dec!(75)),
                    ..Default::default()
                }),
            ))),
        )
        .unwrap();
    let script = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join(format!("../../research/strategies/{name}.drift"));
    replay_events_with_instruments(
        events,
        fee,
        &registry,
        &script,
        vec![
            comparison_instrument(SYMBOL, "ETH"),
            comparison_instrument("BTCUSDT", "BTC"),
        ],
    )
}

#[test]
fn alternative_strategies_share_replay_cost_and_risk_assumptions() {
    let events = alternative_fixture(true);
    let mut fee_report = None;
    for name in REFERENCE_CANDIDATES {
        let report = reference_replay(name, events.clone(), dec!(10), true, dec!(1));
        assert!(!report.trades.is_empty(), "{name}: no fills");
        assert_eq!(report.trades[0].side, Side::Buy, "{name}");
        assert!(
            report.trades.iter().any(|fill| fill.side == Side::Sell),
            "{name}: no exits"
        );
        assert!(report.trades.iter().all(|fill| {
            fill.symbol == SYMBOL
                && fill.quantity <= dec!(1)
                && fill.quantity * fill.price <= dec!(75)
                && fill.fee > Decimal::ZERO
        }));
        assert_eq!(report.event_latency.as_ref().unwrap().regressing_events, 0);
        if let Some(expected) = &fee_report {
            assert_eq!(&report.simulated_fees, expected);
        } else {
            fee_report = Some(report.simulated_fees.clone());
        }
        let repeat = reference_replay(name, events.clone(), dec!(10), true, dec!(1));
        assert_eq!(economic_report(&report), economic_report(&repeat), "{name}");
    }
}

#[test]
fn alternative_strategies_refuse_high_fees_legacy_time_and_tight_risk() {
    let events = alternative_fixture(true);
    for name in REFERENCE_CANDIDATES {
        for (fee, causal, limit) in [
            (dec!(100), true, dec!(1)),
            (dec!(10), false, dec!(1)),
            (dec!(10), true, dec!(0.001)),
        ] {
            let report = reference_replay(name, events.clone(), fee, causal, limit);
            assert!(
                report.trades.is_empty(),
                "{name}: entry bypassed constraints"
            );
        }
    }
}

#[test]
fn alternative_relative_strength_requires_causal_aligned_benchmark() {
    let name = "reference_relative_strength";
    let missing = reference_replay(name, alternative_fixture(false), dec!(10), true, dec!(1));
    assert!(missing.trades.is_empty());
    let mut late = alternative_fixture(true);
    // Move benchmark bars after target bars at the same close time.
    late.sort_by_key(|event| event.symbol() == "BTCUSDT");
    let late = reference_replay(name, late, dec!(10), true, dec!(1));
    assert!(late.trades.is_empty());
}

fn receipt_reconciled_comparison_plan(
    events: &[MarketEvent],
) -> apexes_backtest::trend_guard_comparison::TrendGuardComparisonPlan {
    use apexes_backtest::{
        DepthSequence, EventLatencyPolicy, SimulatedDepthPolicy, SimulatedExecution,
        historical_dataset::{
            DatasetDefinition, DatasetStream, StreamKind, seal_observation_dataset,
        },
        source_coverage::{
            CollectionWindow, SequenceContract, SequenceRange, SourceCoverage, StreamCoverage,
        },
        trend_guard_comparison::{TrendGuardComparisonPlan, compiled_sources},
    };

    let day = NaiveDate::from_ymd_opt(2026, 1, 1).unwrap();
    let manifest = seal_observation_dataset(
        DatasetDefinition {
            dataset_id: "trend-guard-receipt-comparison".into(),
            version: "v1".into(),
            source_id: "synthetic-fixture-receipts-not-exchange-attestation".into(),
            start_day: day,
            end_day_exclusive: day.succ_opt().unwrap(),
            streams: [StreamKind::Trade, StreamKind::Depth, StreamKind::Bar]
                .into_iter()
                .map(|kind| DatasetStream {
                    symbol: SYMBOL.into(),
                    venue: Venue::Binance,
                    kind,
                })
                .collect(),
        },
        events,
    )
    .unwrap();
    let start = day.and_hms_opt(0, 0, 0).unwrap().and_utc();
    let end = day
        .succ_opt()
        .unwrap()
        .and_hms_opt(0, 0, 0)
        .unwrap()
        .and_utc();
    // The final window is intentionally empty, but its explicit complete
    // receipt closes the requested range instead of inferring absence from
    // the last event timestamp.
    let boundaries = [
        start,
        start + Duration::minutes(14),
        start + Duration::minutes(30),
        end,
    ];
    let mut coverage_streams = Vec::new();
    for stream in &manifest.definition.streams {
        let sequence_contract = if stream.kind == StreamKind::Depth {
            SequenceContract::ContiguousDepthUpdate
        } else {
            SequenceContract::Unavailable
        };
        let mut sequence_cursor = 0_u64;
        let mut windows = Vec::new();
        for (index, pair) in boundaries.windows(2).enumerate() {
            let (window_start, window_end) = (pair[0], pair[1]);
            let expected_count = events
                .iter()
                .filter(|event| {
                    let matches_stream = matches!(
                        (stream.kind, event),
                        (StreamKind::Trade, MarketEvent::Trade(_))
                            | (StreamKind::Depth, MarketEvent::Depth(_))
                            | (StreamKind::Bar, MarketEvent::Bar(_))
                    );
                    let observed_at = match event {
                        MarketEvent::Trade(trade) => trade.timestamp,
                        MarketEvent::Depth(depth) => depth.timestamp,
                        MarketEvent::Bar(bar) => bar.open_time,
                        MarketEvent::Tick(tick) => tick.timestamp,
                        MarketEvent::MarkPrice(mark) => mark.timestamp,
                    };
                    matches_stream && observed_at >= window_start && observed_at < window_end
                })
                .count() as u64;
            let sequence_range = if stream.kind == StreamKind::Depth && expected_count > 0 {
                let first = sequence_cursor + 1;
                sequence_cursor += expected_count;
                Some(SequenceRange {
                    first,
                    last: sequence_cursor,
                })
            } else {
                None
            };
            windows.push(CollectionWindow {
                receipt_id: format!("synthetic-{:?}-window-{index}", stream.kind),
                start: window_start,
                end_exclusive: window_end,
                complete: true,
                expected_count,
                sequence_range,
            });
        }
        coverage_streams.push(StreamCoverage {
            stream: stream.clone(),
            bar_interval: (stream.kind == StreamKind::Bar)
                .then_some(apexes_core::BarInterval::OneMinute),
            sequence_contract,
            windows,
        });
    }
    let coverage = SourceCoverage {
        schema_version: 2,
        dataset_id: manifest.definition.dataset_id.clone(),
        dataset_version: manifest.definition.version.clone(),
        source_id: manifest.definition.source_id.clone(),
        replay_sha256: manifest.replay_sha256.clone(),
        streams: coverage_streams,
    };
    TrendGuardComparisonPlan {
        schema_version: 1,
        sources: compiled_sources(),
        manifest,
        coverage: Some(coverage),
        instrument: comparison_instrument(SYMBOL, "ETH"),
        initial_quote: dec!(1000),
        maker_bps: dec!(0),
        taker_bps: dec!(10),
        latency: EventLatencyPolicy { delay_ms: 500 },
        depth: SimulatedDepthPolicy {
            sequence: DepthSequence::SnapshotOnly,
            max_age_ms: 30000,
        },
        execution: SimulatedExecution::UnrestrictedMarket,
        risk_limits: apexes_risk::RiskLimits {
            max_order_quantity: Some(dec!(10)),
            max_order_notional: Some(dec!(1000)),
            max_position_per_symbol: Some(dec!(10)),
            ..Default::default()
        },
        namespace: uuid::Uuid::from_u128(20261204),
    }
}

#[test]
fn receipt_reconciled_trend_guard_comparison_requires_and_retains_complete_coverage() {
    let mut events = v2_comparison_fixture();
    events.sort_by_key(|event| match event {
        MarketEvent::Trade(t) => t.timestamp,
        MarketEvent::Depth(d) => d.timestamp,
        MarketEvent::Bar(b) => b.close_time,
        MarketEvent::Tick(t) => t.timestamp,
        MarketEvent::MarkPrice(m) => m.timestamp,
    });
    let mut plan = receipt_reconciled_comparison_plan(&events);

    let mut exploratory = plan.clone();
    exploratory.coverage = None;
    assert!(
        exploratory
            .compare_with_receipts(&events)
            .unwrap_err()
            .contains("requires collection coverage receipts")
    );

    let mut incomplete = plan.clone();
    incomplete.coverage.as_mut().unwrap().streams[0].windows[0].complete = false;
    assert!(incomplete.compare_with_receipts(&events).is_err());

    // The ordinary comparison API also accepts the source-backed plan only
    // after receipt validation; its legacy output remains receipt-summary-free.
    let ordinary_report = plan.compare(&events).unwrap();
    assert!(ordinary_report.receipt_reconciliation.is_none());
    for candidate in [&ordinary_report.v1.report, &ordinary_report.v2.report] {
        let dataset = candidate.historical_dataset.as_ref().unwrap();
        assert!(!dataset.upstream_completeness_verified);
        assert!(
            !dataset
                .source_coverage
                .as_ref()
                .unwrap()
                .independently_attested
        );
    }

    let report = plan.compare_with_receipts(&events).unwrap();
    let reconciliation = report.receipt_reconciliation.as_ref().unwrap();
    assert_eq!(reconciliation.mode, "caller_receipts_reconciled");
    assert_eq!(reconciliation.windows_verified, 9);
    assert_eq!(reconciliation.empty_windows, 3);
    assert_eq!(reconciliation.sequence_checked_streams, 1);
    assert_eq!(reconciliation.sequence_unavailable_streams, 2);
    assert!(!reconciliation.receipts_independently_attested);
    assert!(!reconciliation.upstream_completeness_verified);
    let v1_data = report.v1.report.historical_dataset.as_ref().unwrap();
    let v2_data = report.v2.report.historical_dataset.as_ref().unwrap();
    assert_eq!(v1_data.source_coverage, v2_data.source_coverage);
    assert_eq!(
        v1_data.source_coverage.as_ref().unwrap().evidence,
        plan.coverage.clone().unwrap()
    );
    assert!(!v1_data.upstream_completeness_verified);
    assert!(!v2_data.upstream_completeness_verified);

    // The CLI exposes a distinct fail-closed mode; exploratory `compare`
    // remains available for synthetic fixtures without collector receipts.
    let root = std::env::temp_dir().join(format!("apexes-trend-receipts-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir(&root).unwrap();
    let plan_path = root.join("plan.json");
    let events_path = root.join("events.json");
    std::fs::write(&plan_path, serde_json::to_vec(&plan).unwrap()).unwrap();
    std::fs::write(&events_path, serde_json::to_vec(&events).unwrap()).unwrap();
    let run_cli = || {
        std::process::Command::new(env!("CARGO_BIN_EXE_trend-guard-compare"))
            .arg("compare-with-receipts")
            .arg(&plan_path)
            .arg(&events_path)
            .output()
            .unwrap()
    };
    let output = run_cli();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let repeated_output = run_cli();
    assert!(repeated_output.status.success());
    assert_eq!(output.stdout, repeated_output.stdout);
    let value: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(
        value["receipt_reconciliation"]["mode"],
        "caller_receipts_reconciled"
    );
    assert_eq!(
        value["receipt_reconciliation"]["receipts_independently_attested"],
        false
    );
    plan.coverage.as_mut().unwrap().streams[0].windows[0].complete = false;
    std::fs::write(&plan_path, serde_json::to_vec(&plan).unwrap()).unwrap();
    let refused = run_cli();
    assert!(!refused.status.success());
    assert!(refused.stdout.is_empty());
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn historical_trend_guard_comparison_requires_receipts_even_through_legacy_api_and_cli() {
    use apexes_backtest::historical_dataset::seal_observation_dataset;

    let mut events = v2_comparison_fixture();
    events.sort_by_key(|event| match event {
        MarketEvent::Trade(t) => t.timestamp,
        MarketEvent::Depth(d) => d.timestamp,
        MarketEvent::Bar(b) => b.close_time,
        MarketEvent::Tick(t) => t.timestamp,
        MarketEvent::MarkPrice(m) => m.timestamp,
    });
    let mut plan = receipt_reconciled_comparison_plan(&events);
    plan.coverage = None;
    let mut definition = plan.manifest.definition.clone();
    definition.source_id = "binance-spot-public".into();
    plan.manifest = seal_observation_dataset(definition, &events).unwrap();
    assert!(
        plan.compare(&events)
            .unwrap_err()
            .contains("non-synthetic comparison requires source coverage receipts")
    );

    let mut mismatched = plan.clone();
    mismatched.coverage = Some(apexes_backtest::source_coverage::SourceCoverage {
        schema_version: 2,
        dataset_id: "substituted-dataset".into(),
        dataset_version: "v1".into(),
        source_id: "binance-spot-public".into(),
        replay_sha256: mismatched.manifest.replay_sha256.clone(),
        streams: Vec::new(),
    });
    assert!(
        mismatched
            .compare(&events)
            .unwrap_err()
            .contains("coverage identity differs from sealed dataset")
    );

    let root = std::env::temp_dir().join(format!(
        "apexes-trend-history-gate-{}",
        uuid::Uuid::new_v4()
    ));
    std::fs::create_dir(&root).unwrap();
    let plan_path = root.join("plan.json");
    let events_path = root.join("events.json");
    std::fs::write(&plan_path, serde_json::to_vec(&plan).unwrap()).unwrap();
    std::fs::write(&events_path, serde_json::to_vec(&events).unwrap()).unwrap();
    let output = std::process::Command::new(env!("CARGO_BIN_EXE_trend-guard-compare"))
        .arg("compare")
        .arg(&plan_path)
        .arg(&events_path)
        .output()
        .unwrap();
    assert!(!output.status.success());
    assert!(output.stdout.is_empty());
    assert!(
        String::from_utf8_lossy(&output.stderr)
            .contains("non-synthetic comparison requires source coverage receipts")
    );
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn receipt_reconciled_comparison_refuses_coverage_substitution_and_scope_gaps() {
    let mut events = v2_comparison_fixture();
    events.sort_by_key(|event| match event {
        MarketEvent::Trade(t) => t.timestamp,
        MarketEvent::Depth(d) => d.timestamp,
        MarketEvent::Bar(b) => b.close_time,
        MarketEvent::Tick(t) => t.timestamp,
        MarketEvent::MarkPrice(m) => m.timestamp,
    });
    let plan = receipt_reconciled_comparison_plan(&events);

    let mut changed = plan.clone();
    changed.coverage.as_mut().unwrap().replay_sha256 = "0".repeat(64);
    assert!(changed.compare_with_receipts(&events).is_err());

    let mut changed = plan.clone();
    changed.coverage.as_mut().unwrap().streams.pop();
    assert!(changed.compare_with_receipts(&events).is_err());

    let mut changed = plan.clone();
    changed.coverage.as_mut().unwrap().streams[2].bar_interval =
        Some(apexes_core::BarInterval::FiveMinutes);
    assert!(changed.compare_with_receipts(&events).is_err());

    let mut changed = plan.clone();
    changed.coverage.as_mut().unwrap().streams[1].windows[0].expected_count -= 1;
    assert!(changed.compare_with_receipts(&events).is_err());

    let mut changed = plan;
    let depth = &mut changed.coverage.as_mut().unwrap().streams[1];
    let range = depth.windows[1].sequence_range.as_mut().unwrap();
    range.first += 1;
    range.last += 1;
    assert!(changed.compare_with_receipts(&events).is_err());
}

#[test]
fn receipt_reconciled_comparison_refuses_reordered_tampered_and_out_of_scope_events() {
    let mut events = v2_comparison_fixture();
    events.sort_by_key(|event| match event {
        MarketEvent::Trade(t) => t.timestamp,
        MarketEvent::Depth(d) => d.timestamp,
        MarketEvent::Bar(b) => b.close_time,
        MarketEvent::Tick(t) => t.timestamp,
        MarketEvent::MarkPrice(m) => m.timestamp,
    });
    let plan = receipt_reconciled_comparison_plan(&events);

    let mut reordered = events.clone();
    reordered.swap(0, 1);
    assert!(plan.compare_with_receipts(&reordered).is_err());

    let mut tampered = events.clone();
    let MarketEvent::Depth(depth) = &mut tampered[0] else {
        panic!("fixture begins with a depth observation");
    };
    depth.bids[0].price += Decimal::ONE;
    assert!(plan.compare_with_receipts(&tampered).is_err());

    let mut out_of_scope = events;
    let MarketEvent::Trade(mut extra) = out_of_scope[1].clone() else {
        panic!("fixture's second observation is a trade");
    };
    extra.symbol = "BTCUSDT".into();
    extra.trade_id = Some("out-of-scope-trade".into());
    out_of_scope.push(MarketEvent::Trade(extra));
    out_of_scope.sort_by_key(|event| match event {
        MarketEvent::Trade(t) => t.timestamp,
        MarketEvent::Depth(d) => d.timestamp,
        MarketEvent::Bar(b) => b.close_time,
        MarketEvent::Tick(t) => t.timestamp,
        MarketEvent::MarkPrice(m) => m.timestamp,
    });
    assert!(plan.compare_with_receipts(&out_of_scope).is_err());
}

#[test]
fn receipt_reconciled_comparison_repeats_canonical_plan_and_candidate_fingerprints() {
    let mut events = v2_comparison_fixture();
    events.sort_by_key(|event| match event {
        MarketEvent::Trade(t) => t.timestamp,
        MarketEvent::Depth(d) => d.timestamp,
        MarketEvent::Bar(b) => b.close_time,
        MarketEvent::Tick(t) => t.timestamp,
        MarketEvent::MarkPrice(m) => m.timestamp,
    });
    let plan = receipt_reconciled_comparison_plan(&events);
    let first = plan.compare_with_receipts(&events).unwrap();
    let second = plan.compare_with_receipts(&events).unwrap();
    assert_eq!(first.plan_sha256, second.plan_sha256);
    assert_eq!(
        first.v1.canonical_report_sha256,
        second.v1.canonical_report_sha256
    );
    assert_eq!(
        first.v2.canonical_report_sha256,
        second.v2.canonical_report_sha256
    );
    assert_eq!(first.receipt_reconciliation, second.receipt_reconciliation);
    assert_eq!(
        first.v1.report.historical_dataset,
        first.v2.report.historical_dataset
    );
}

#[test]
fn selected_trend_guard_comparison_runs_both_strategies_with_identical_assumptions() {
    use apexes_backtest::{
        DepthSequence, EventLatencyPolicy, SimulatedDepthPolicy, SimulatedExecution,
        historical_dataset::{
            DatasetDefinition, DatasetStream, StreamKind, seal_observation_dataset,
        },
        trend_guard_comparison::{TrendGuardComparisonPlan, compiled_sources},
    };
    let mut events = v2_comparison_fixture();
    events.sort_by_key(|event| match event {
        MarketEvent::Trade(t) => t.timestamp,
        MarketEvent::Depth(d) => d.timestamp,
        MarketEvent::Bar(b) => b.close_time,
        MarketEvent::Tick(t) => t.timestamp,
        MarketEvent::MarkPrice(m) => m.timestamp,
    });
    let day = NaiveDate::from_ymd_opt(2026, 1, 1).unwrap();
    let manifest = seal_observation_dataset(
        DatasetDefinition {
            dataset_id: "trend-guard-comparison".into(),
            version: "v1".into(),
            source_id: "synthetic".into(),
            start_day: day,
            end_day_exclusive: day.succ_opt().unwrap(),
            streams: [StreamKind::Trade, StreamKind::Depth, StreamKind::Bar]
                .into_iter()
                .map(|kind| DatasetStream {
                    symbol: SYMBOL.into(),
                    venue: Venue::Binance,
                    kind,
                })
                .collect(),
        },
        &events,
    )
    .unwrap();
    let plan = TrendGuardComparisonPlan {
        schema_version: 1,
        sources: compiled_sources(),
        manifest,
        coverage: None,
        instrument: comparison_instrument(SYMBOL, "ETH"),
        initial_quote: dec!(1000),
        maker_bps: dec!(0),
        taker_bps: dec!(10),
        latency: EventLatencyPolicy { delay_ms: 500 },
        depth: SimulatedDepthPolicy {
            sequence: DepthSequence::SnapshotOnly,
            max_age_ms: 30000,
        },
        execution: SimulatedExecution::UnrestrictedMarket,
        risk_limits: apexes_risk::RiskLimits {
            max_order_quantity: Some(dec!(10)),
            max_order_notional: Some(dec!(1000)),
            max_position_per_symbol: Some(dec!(10)),
            ..Default::default()
        },
        namespace: uuid::Uuid::from_u128(42),
    };
    let first = plan.compare(&events).unwrap();
    let second = plan.compare(&events).unwrap();
    assert_eq!(first.plan_sha256, second.plan_sha256);
    assert_eq!(
        first.v1.canonical_report_sha256,
        second.v1.canonical_report_sha256
    );
    assert_eq!(
        first.v2.canonical_report_sha256,
        second.v2.canonical_report_sha256
    );
    assert_eq!(
        first.v1.report.historical_dataset,
        first.v2.report.historical_dataset
    );
    assert!(!first.v1.report.trades.is_empty());
    assert!(!first.v2.report.trades.is_empty());
    let mut changed = plan.clone();
    changed.sources.v2_sha256 = "0".repeat(64);
    assert!(
        changed
            .compare(&events)
            .unwrap_err()
            .contains("source mismatch")
    );
    changed = plan.clone();
    changed.risk_limits.max_order_quantity = None;
    assert!(changed.compare(&events).unwrap_err().contains("limits"));
    let mut swapped = events.clone();
    swapped.swap(0, 1);
    assert!(plan.compare(&swapped).is_err());
    let root = std::env::temp_dir().join(format!("apexes-trend-compare-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir(&root).unwrap();
    let pp = root.join("plan.json");
    let ep = root.join("events.json");
    std::fs::write(&pp, serde_json::to_vec(&plan).unwrap()).unwrap();
    std::fs::write(&ep, serde_json::to_vec(&events).unwrap()).unwrap();
    let cli = || {
        std::process::Command::new(env!("CARGO_BIN_EXE_trend-guard-compare"))
            .arg("compare")
            .arg(&pp)
            .arg(&ep)
            .output()
            .unwrap()
    };
    let output = cli();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let value: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert!(value.get("receipt_reconciliation").is_none());
    assert_eq!(
        value["v2"]["canonical_report_sha256"],
        first.v2.canonical_report_sha256
    );
    std::fs::write(&ep, serde_json::to_vec(&swapped).unwrap()).unwrap();
    let refused = cli();
    assert!(!refused.status.success());
    assert!(refused.stdout.is_empty());
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn pinned_alternative_comparison_retains_all_four_candidates_and_refuses_substitution() {
    use apexes_backtest::{
        DepthSequence, EventLatencyPolicy, SimulatedDepthPolicy, SimulatedExecution,
        alternative_comparison::{AlternativeComparisonPlan, compiled_sources},
        historical_dataset::{
            DatasetDefinition, DatasetStream, StreamKind, seal_observation_dataset,
        },
    };
    let mut events = alternative_fixture(true);
    events.sort_by_key(|event| match event {
        MarketEvent::Trade(t) => t.timestamp,
        MarketEvent::Depth(d) => d.timestamp,
        MarketEvent::Bar(b) => b.close_time,
        MarketEvent::Tick(t) => t.timestamp,
        MarketEvent::MarkPrice(m) => m.timestamp,
    });
    let day = NaiveDate::from_ymd_opt(2026, 1, 1).unwrap();
    let mut streams: Vec<_> = [StreamKind::Trade, StreamKind::Depth, StreamKind::Bar]
        .into_iter()
        .map(|kind| DatasetStream {
            symbol: SYMBOL.into(),
            venue: Venue::Binance,
            kind,
        })
        .collect();
    streams.push(DatasetStream {
        symbol: "BTCUSDT".into(),
        venue: Venue::Binance,
        kind: StreamKind::Bar,
    });
    let manifest = seal_observation_dataset(
        DatasetDefinition {
            dataset_id: "alternative-comparison".into(),
            version: "1".into(),
            source_id: "synthetic".into(),
            start_day: day,
            end_day_exclusive: day.succ_opt().unwrap(),
            streams,
        },
        &events,
    )
    .unwrap();
    let plan = AlternativeComparisonPlan {
        schema_version: 1,
        sources: compiled_sources(),
        manifest,
        coverage: None,
        target: comparison_instrument(SYMBOL, "ETH"),
        benchmark: comparison_instrument("BTCUSDT", "BTC"),
        initial_quote: dec!(1000),
        maker_bps: dec!(0),
        taker_bps: dec!(10),
        latency: EventLatencyPolicy { delay_ms: 500 },
        depth: SimulatedDepthPolicy {
            sequence: DepthSequence::SnapshotOnly,
            max_age_ms: 30000,
        },
        execution: SimulatedExecution::UnrestrictedMarket,
        risk_limits: apexes_risk::RiskLimits {
            max_order_quantity: Some(dec!(1)),
            max_order_notional: Some(dec!(75)),
            max_position_per_symbol: Some(dec!(1)),
            ..Default::default()
        },
        namespace: uuid::Uuid::from_u128(42),
    };
    let first = plan.compare(&events).unwrap();
    let repeat = plan.compare(&events).unwrap();
    assert!(first.receipt_reconciliation.is_none());
    assert!(
        plan.compare_with_receipts(&events)
            .unwrap_err()
            .contains("requires collection coverage receipts")
    );
    assert_eq!(first.plan_sha256, repeat.plan_sha256);
    assert_eq!(first.candidates.len(), 4);
    for name in REFERENCE_CANDIDATES {
        let candidate = &first.candidates[name];
        assert_eq!(candidate.source_sha256, plan.sources[name]);
        assert_eq!(
            candidate.canonical_report_sha256,
            repeat.candidates[name].canonical_report_sha256
        );
        assert!(!candidate.report.trades.is_empty(), "{name}");
        assert!(
            candidate
                .report
                .trades
                .iter()
                .all(|fill| fill.symbol == SYMBOL && fill.fee > Decimal::ZERO)
        );
        assert!(
            candidate
                .report
                .trades
                .iter()
                .any(|fill| fill.side == Side::Sell)
        );
        assert_eq!(
            candidate
                .report
                .historical_dataset
                .as_ref()
                .unwrap()
                .manifest,
            plan.manifest
        );
    }
    let mut wrong = plan.clone();
    wrong.sources.remove("reference_breakout");
    assert!(
        wrong
            .compare(&events)
            .unwrap_err()
            .contains("source mismatch")
    );
    wrong = plan.clone();
    wrong.benchmark = wrong.target.clone();
    assert!(
        wrong
            .compare(&events)
            .unwrap_err()
            .contains("benchmark instruments")
    );
    wrong = plan.clone();
    wrong.risk_limits.max_order_notional = None;
    assert!(wrong.compare(&events).unwrap_err().contains("limits"));
    let mut altered = events.clone();
    altered.swap(0, 1);
    assert!(plan.compare(&altered).is_err());
    let mut missing = events.clone();
    missing.retain(|event| event.symbol() != "BTCUSDT");
    assert!(
        plan.compare(&missing)
            .unwrap_err()
            .contains("benchmark bars")
    );
    let root = std::env::temp_dir().join(format!(
        "apexes-alternative-compare-{}",
        uuid::Uuid::new_v4()
    ));
    std::fs::create_dir(&root).unwrap();
    let pp = root.join("plan.json");
    let ep = root.join("events.json");
    std::fs::write(&pp, serde_json::to_vec(&plan).unwrap()).unwrap();
    std::fs::write(&ep, serde_json::to_vec(&events).unwrap()).unwrap();
    let cli = || {
        std::process::Command::new(env!("CARGO_BIN_EXE_alternative-compare"))
            .arg("compare")
            .arg(&pp)
            .arg(&ep)
            .output()
            .unwrap()
    };
    let output = cli();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let value: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(
        value["candidates"]["reference_relative_strength"]["canonical_report_sha256"],
        first.candidates["reference_relative_strength"].canonical_report_sha256
    );
    std::fs::write(&ep, serde_json::to_vec(&altered).unwrap()).unwrap();
    let refused = cli();
    assert!(!refused.status.success());
    assert!(refused.stdout.is_empty());
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn historical_alternative_comparison_requires_receipts_through_api_and_cli() {
    use apexes_backtest::historical_dataset::seal_observation_dataset;

    let mut events = alternative_fixture(true);
    events.sort_by_key(|event| match event {
        MarketEvent::Trade(t) => t.timestamp,
        MarketEvent::Depth(d) => d.timestamp,
        MarketEvent::Bar(b) => b.close_time,
        MarketEvent::Tick(t) => t.timestamp,
        MarketEvent::MarkPrice(m) => m.timestamp,
    });
    let mut plan = receipt_reconciled_alternative_plan(&events, "synthetic", false);
    let mut definition = plan.manifest.definition.clone();
    definition.source_id = "binance-spot-public".into();
    plan.manifest = seal_observation_dataset(definition, &events).unwrap();
    assert!(
        plan.compare(&events)
            .unwrap_err()
            .contains("non-synthetic alternative comparison requires source coverage receipts")
    );

    let mut mismatched = plan.clone();
    mismatched.coverage = Some(apexes_backtest::source_coverage::SourceCoverage {
        schema_version: 2,
        dataset_id: "substituted-dataset".into(),
        dataset_version: "v1".into(),
        source_id: "binance-spot-public".into(),
        replay_sha256: mismatched.manifest.replay_sha256.clone(),
        streams: Vec::new(),
    });
    assert!(
        mismatched
            .compare(&events)
            .unwrap_err()
            .contains("coverage identity differs from sealed dataset")
    );

    let root = std::env::temp_dir().join(format!(
        "apexes-alternative-history-gate-{}",
        uuid::Uuid::new_v4()
    ));
    std::fs::create_dir(&root).unwrap();
    let plan_path = root.join("plan.json");
    let events_path = root.join("events.json");
    std::fs::write(&plan_path, serde_json::to_vec(&plan).unwrap()).unwrap();
    std::fs::write(&events_path, serde_json::to_vec(&events).unwrap()).unwrap();
    let output = std::process::Command::new(env!("CARGO_BIN_EXE_alternative-compare"))
        .arg("compare")
        .arg(&plan_path)
        .arg(&events_path)
        .output()
        .unwrap();
    assert!(!output.status.success());
    assert!(output.stdout.is_empty());
    assert!(
        String::from_utf8_lossy(&output.stderr)
            .contains("non-synthetic alternative comparison requires source coverage receipts")
    );
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn receipt_reconciled_four_candidate_comparison_retains_identical_coverage() {
    let mut events = alternative_fixture(true);
    events.sort_by_key(|event| match event {
        MarketEvent::Trade(t) => t.timestamp,
        MarketEvent::Depth(d) => d.timestamp,
        MarketEvent::Bar(b) => b.close_time,
        MarketEvent::Tick(t) => t.timestamp,
        MarketEvent::MarkPrice(m) => m.timestamp,
    });
    let plan = receipt_reconciled_alternative_plan(&events, "binance-spot-public", true);
    let first = plan.compare_with_receipts(&events).unwrap();
    let summary = first.receipt_reconciliation.as_ref().unwrap();
    assert_eq!(summary.mode, "caller_receipts_reconciled");
    assert_eq!(summary.candidates_verified, 4);
    assert_eq!(summary.windows_verified, 12);
    assert_eq!(summary.empty_windows, 4);
    assert_eq!(summary.sequence_checked_streams, 0);
    assert_eq!(summary.sequence_unavailable_streams, 4);
    assert!(!summary.receipts_independently_attested);
    assert!(!summary.upstream_completeness_verified);
    assert_eq!(first.candidates.len(), 4);
    for candidate in first.candidates.values() {
        let verified = candidate.report.historical_dataset.as_ref().unwrap();
        assert!(!verified.upstream_completeness_verified);
        let coverage = verified.source_coverage.as_ref().unwrap();
        assert!(!coverage.independently_attested);
        assert_eq!(coverage.evidence, plan.coverage.clone().unwrap());
    }

    let second = plan.compare_with_receipts(&events).unwrap();
    assert_eq!(first.plan_sha256, second.plan_sha256);
    assert_eq!(first.receipt_reconciliation, second.receipt_reconciliation);
    for (name, candidate) in &first.candidates {
        assert_eq!(
            candidate.canonical_report_sha256,
            second.candidates[name].canonical_report_sha256
        );
    }

    let root = std::env::temp_dir().join(format!(
        "apexes-alternative-receipt-cli-{}",
        uuid::Uuid::new_v4()
    ));
    std::fs::create_dir(&root).unwrap();
    let plan_path = root.join("plan.json");
    let events_path = root.join("events.json");
    std::fs::write(&plan_path, serde_json::to_vec(&plan).unwrap()).unwrap();
    std::fs::write(&events_path, serde_json::to_vec(&events).unwrap()).unwrap();
    let run_cli = || {
        std::process::Command::new(env!("CARGO_BIN_EXE_alternative-compare"))
            .arg("compare-with-receipts")
            .arg(&plan_path)
            .arg(&events_path)
            .output()
            .unwrap()
    };
    let output = run_cli();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(output.stdout, run_cli().stdout);
    let value: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(value["receipt_reconciliation"]["candidates_verified"], 4);
    assert_eq!(
        value["receipt_reconciliation"]["receipts_independently_attested"],
        false
    );
    let mut incomplete = plan.clone();
    incomplete.coverage.as_mut().unwrap().streams[0].windows[0].complete = false;
    std::fs::write(&plan_path, serde_json::to_vec(&incomplete).unwrap()).unwrap();
    let refused = run_cli();
    assert!(!refused.status.success());
    assert!(refused.stdout.is_empty());
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn receipt_reconciled_alternative_comparison_refuses_incomplete_or_substituted_receipts() {
    let mut events = alternative_fixture(true);
    events.sort_by_key(|event| match event {
        MarketEvent::Trade(t) => t.timestamp,
        MarketEvent::Depth(d) => d.timestamp,
        MarketEvent::Bar(b) => b.close_time,
        MarketEvent::Tick(t) => t.timestamp,
        MarketEvent::MarkPrice(m) => m.timestamp,
    });
    let plan = receipt_reconciled_alternative_plan(&events, "binance-spot-public", true);
    let mut changed = plan.clone();
    changed.coverage.as_mut().unwrap().streams.pop();
    assert!(changed.compare_with_receipts(&events).is_err());

    let mut changed = plan.clone();
    changed.coverage.as_mut().unwrap().streams[0].windows[1].complete = false;
    assert!(changed.compare_with_receipts(&events).is_err());

    let mut changed = plan.clone();
    changed.coverage.as_mut().unwrap().streams[0].windows[0].expected_count += 1;
    assert!(changed.compare_with_receipts(&events).is_err());

    let mut changed = plan.clone();
    changed.coverage.as_mut().unwrap().streams[3].bar_interval =
        Some(apexes_core::BarInterval::FiveMinutes);
    assert!(changed.compare_with_receipts(&events).is_err());

    let mut reordered = events.clone();
    reordered.swap(0, 1);
    assert!(plan.compare_with_receipts(&reordered).is_err());

    let mut tampered = events;
    let Some(MarketEvent::Bar(bar)) = tampered
        .iter_mut()
        .find(|event| matches!(event, MarketEvent::Bar(_)))
    else {
        panic!("fixture contains a bar observation");
    };
    bar.close += Decimal::ONE;
    assert!(plan.compare_with_receipts(&tampered).is_err());
}
