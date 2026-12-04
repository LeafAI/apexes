//! End-to-end integration test: spawns the real `apexes-engine` binary
//! as a subprocess with a `Backtest`-mode `LaunchConfig` written to a
//! temp file (mirroring exactly what `apexes-ui`, Task 9, is expected
//! to do), pointed at a real ClickHouse instance seeded with a small
//! synthetic history, and asserts the process runs to completion and
//! exits 0. This is the cheapest mode to test fully end-to-end without
//! external infrastructure beyond ClickHouse itself (`Paper`/`Live`
//! modes additionally need a running `apexes-market-data-gateway`
//! and/or PostgreSQL).
//!
//! Requires: `docker compose up -d clickhouse` and a release/debug
//! build of the `apexes-engine` binary already produced by `cargo
//! build`. Run explicitly with:
//!   docker compose up -d clickhouse
//!   cargo build -p apexes-engine
//!   cargo test -p apexes-engine --test backtest_subprocess -- --ignored

use apexes_core::{AssetClass, Instrument, MarketType, TradeEvent, Venue};
use apexes_engine::StrategyRef;
use apexes_engine::launch_config::{LaunchConfig, SessionMode};
use apexes_storage::StorageWriter;
use chrono::Utc;
use rust_decimal_macros::dec;
use std::collections::HashMap;
use std::process::Command;

const CLICKHOUSE_URL: &str = "http://localhost:8123";

#[tokio::test]
#[ignore]
async fn apexes_engine_binary_runs_a_backtest_session_to_completion() {
    let symbol = "ENGINESUBPROCESS";
    let writer = StorageWriter::new(CLICKHOUSE_URL)
        .await
        .expect("StorageWriter::new should succeed with ClickHouse running locally");

    let now = Utc::now();
    let events = vec![apexes_core::MarketEvent::Trade(TradeEvent {
        symbol: symbol.to_string(),
        venue: Venue::Binance,
        price: dec!(100),
        quantity: dec!(1),
        side: None,
        trade_id: None,
        timestamp: now,
    })];
    writer
        .write_batch(&events)
        .await
        .expect("write_batch should succeed");

    let date = now.date_naive();
    let instrument = Instrument::new(
        symbol,
        MarketType::Crypto,
        Venue::Binance,
        AssetClass::Spot,
        Some("BASE".to_string()),
        Some("QUOTE".to_string()),
        dec!(0.01),
        dec!(0.0001),
        dec!(1),
    )
    .unwrap();

    let strategy_path = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../apexes-strategy-loader/tests/fixtures/always_buy.drift");

    let session_id = format!("engine-subprocess-test-{}", uuid::Uuid::new_v4());
    let config = LaunchConfig {
        session_id: session_id.clone(),
        mode: SessionMode::Backtest {
            date_range: date..(date.succ_opt().unwrap()),
            clickhouse_url: CLICKHOUSE_URL.to_string(),
        },
        strategy_ref: StrategyRef::DriftScript {
            path: strategy_path,
        },
        promotion: None,
        instruments: vec![instrument],
        initial_balances: HashMap::from([("QUOTE".to_string(), dec!(10000))]),
        cpu_cores: None,
        snapshot_min_interval: LaunchConfig::default_snapshot_min_interval(),
        margin_tiers: HashMap::new(),
        market_condition_config: None,
        risk_free_return: dec!(0),
        simulated_fees: None,
        simulated_execution: None,
        historical_evidence: None,
        simulated_depth: None,
        event_latency: None,
        live_observation: None,
        gateway_url: "ws://localhost:9001/market".to_string(),
    };

    let dir = std::env::temp_dir().join(format!(
        "apexes-engine-subprocess-test-{}",
        uuid::Uuid::new_v4()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let config_path = dir.join("launch_config.json");
    std::fs::write(&config_path, serde_json::to_string(&config).unwrap()).unwrap();

    let binary = env!("CARGO_BIN_EXE_apexes-engine");
    let output = Command::new(binary)
        .arg("--launch-config")
        .arg(&config_path)
        .output()
        .expect("failed to spawn apexes-engine binary");

    let _ = std::fs::remove_dir_all(&dir);
    if let Some(home) = std::env::var_os("HOME") {
        let pid_file = std::path::PathBuf::from(home)
            .join(".apexes")
            .join("sessions")
            .join(format!("{session_id}.pid"));
        let _ = std::fs::remove_file(pid_file);
    }

    assert!(
        output.status.success(),
        "apexes-engine exited with {:?}\nstdout: {}\nstderr: {}",
        output.status,
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
}

// Synthetic archive for the CLI path, not evidence of live RPC completeness.
#[tokio::test]
#[ignore = "requires isolated ClickHouse at localhost:8123"]
async fn dex_archive_cli_runs_and_refuses_incomplete_prefix() {
    use apexes_core::{ChainBlockHeader, MarketEvent, Side};
    use apexes_market_data_chain::{
        FinalizedV3EventBatch, SwapProtocol, V3BaseToken, V3Token, V3TradeConfig,
        finalized_dex_source_id,
    };
    use apexes_storage::{FinalizedDexBatchRecord, FinalizedDexStore};
    use chrono::Duration;
    let date = chrono::NaiveDate::from_ymd_opt(2026, 12, 1).unwrap();
    let start = date.and_hms_opt(0, 0, 0).unwrap().and_utc();
    let end = start + Duration::days(1);
    let symbol = format!("DEX-{}", uuid::Uuid::new_v4());
    let header = |number: u64, timestamp| ChainBlockHeader {
        block_number: number,
        block_hash: format!("0x{number:064x}"),
        parent_hash: format!("0x{:064x}", number - 1),
        timestamp,
    };
    let initial = header(1, start - Duration::seconds(12));
    let first = header(2, start);
    let last = header(3, end);
    let trade = V3TradeConfig {
        symbol: symbol.clone(),
        pool_address: format!("0x{:040x}", 1),
        base: V3Token {
            address: format!("0x{:040x}", 2),
            decimals: 18,
        },
        quote: V3Token {
            address: format!("0x{:040x}", 3),
            decimals: 6,
        },
        base_token: V3BaseToken::Token0,
    };
    let id = finalized_dex_source_id(SwapProtocol::V2, &trade, &initial).unwrap();
    let batch = FinalizedV3EventBatch {
        anchor: initial.clone(),
        finalized_tip: last.clone(),
        headers: vec![first, last],
        events: vec![MarketEvent::Trade(TradeEvent {
            symbol: symbol.clone(),
            venue: Venue::EthereumMainnet,
            price: dec!(100.123456789012),
            quantity: dec!(0.123456789012345678),
            side: Some(Side::Buy),
            trade_id: Some(format!("eth:1:0x{:064x}:0", 4)),
            timestamp: start,
        })],
    };
    let store = FinalizedDexStore::new(CLICKHOUSE_URL).await.unwrap();
    store
        .publish(&FinalizedDexBatchRecord {
            source_id: id,
            batch_index: 0,
            batch_json: serde_json::to_string(&batch).unwrap(),
        })
        .await
        .unwrap();
    let dir = std::env::temp_dir().join(format!("apexes-dex-cli-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&dir).unwrap();
    let strategy_path = dir.join("strategy.drift");
    std::fs::write(
        &strategy_path,
        "function on_market_event(event, ctx) { return []; }",
    )
    .unwrap();
    let config = LaunchConfig {
        session_id: format!("dex-cli-{}", uuid::Uuid::new_v4()),
        mode: SessionMode::Backtest {
            date_range: date..date.succ_opt().unwrap(),
            clickhouse_url: CLICKHOUSE_URL.into(),
        },
        strategy_ref: StrategyRef::DriftScript {
            path: strategy_path,
        },
        promotion: None,
        instruments: vec![
            Instrument::new(
                symbol,
                MarketType::Crypto,
                Venue::EthereumMainnet,
                AssetClass::Spot,
                Some("BASE".into()),
                Some("QUOTE".into()),
                dec!(0.01),
                dec!(0.0001),
                dec!(1),
            )
            .unwrap(),
        ],
        initial_balances: HashMap::from([("QUOTE".into(), dec!(10000))]),
        cpu_cores: None,
        snapshot_min_interval: LaunchConfig::default_snapshot_min_interval(),
        margin_tiers: HashMap::new(),
        market_condition_config: None,
        risk_free_return: dec!(0),
        simulated_fees: None,
        simulated_execution: None,
        historical_evidence: None,
        simulated_depth: None,
        event_latency: None,
        live_observation: None,
        gateway_url: "ws://127.0.0.1:1/market".into(),
    };
    let config_path = dir.join("launch.json");
    std::fs::write(&config_path, serde_json::to_vec(&config).unwrap()).unwrap();
    let selection_path = dir.join("dex.json");
    let mut selection = serde_json::json!({"protocol":"V2", "trade":trade, "initial_anchor":initial, "batch_count":2});
    let run = || {
        Command::new(env!("CARGO_BIN_EXE_apexes-engine"))
            .env("HOME", &dir)
            .arg("--launch-config")
            .arg(&config_path)
            .arg("--dex-backtest-config")
            .arg(&selection_path)
            .output()
            .unwrap()
    };
    std::fs::write(&selection_path, serde_json::to_vec(&selection).unwrap()).unwrap();
    let failed = run();
    assert!(!failed.status.success());
    assert!(
        String::from_utf8_lossy(&failed.stderr).contains("batch 1 missing"),
        "{}",
        String::from_utf8_lossy(&failed.stderr)
    );
    let pid = dir
        .join(".apexes/sessions")
        .join(format!("{}.pid", config.session_id));
    assert!(!pid.exists());
    selection["batch_count"] = serde_json::json!(1);
    std::fs::write(&selection_path, serde_json::to_vec(&selection).unwrap()).unwrap();
    let succeeded = run();
    let _ = std::fs::remove_dir_all(&dir);
    assert!(
        succeeded.status.success(),
        "stdout: {} stderr: {}",
        String::from_utf8_lossy(&succeeded.stdout),
        String::from_utf8_lossy(&succeeded.stderr)
    );
}
