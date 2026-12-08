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

#[test]
#[ignore]
fn timer_evidence_storage_binary_round_trips_selected_receipt() {
    use apexes_backtest::timer_observations::{
        CapturedPendingTimers, CapturedTimerTurns, PendingTimerReceipt, TimerReceipt, TimerTurn,
    };
    use apexes_strategy::timer::TimerSchedule;
    use chrono::DateTime;
    use sha2::{Digest, Sha256};

    // No live strategy or network outside the explicitly selected local
    // ClickHouse service. A unique archive key never overwrites another test.
    let directory = tempfile::tempdir().unwrap();
    let session = format!("timer-export-{}", uuid::Uuid::new_v4());
    let scope = vec![(Venue::Binance, "BTCUSDT".to_owned())];
    let at = |s| DateTime::from_timestamp(s, 0).unwrap();
    let mut schedule = TimerSchedule::new(at(0), 4).unwrap();
    schedule.schedule(at(2)).unwrap();
    let turns = vec![TimerTurn {
        ordinal: 1,
        observed_at: at(3),
        due: schedule.advance(at(3)).unwrap(),
        market: None,
    }];
    schedule.schedule(at(8)).unwrap();
    let pending = schedule.snapshot().unwrap();
    let receipt = TimerReceipt::build(at(0), 4, &scope, &turns).unwrap();
    let selected = PendingTimerReceipt::build(&receipt, &scope, &turns, &pending).unwrap();
    let evidence = CapturedPendingTimers {
        version: 1,
        capture: CapturedTimerTurns { receipt, turns },
        pending,
        receipt: selected,
    };
    let raw = evidence.encode_durable(&scope).unwrap();
    let receipt_raw = serde_json::to_vec(&evidence.receipt).unwrap();
    let pin = format!("{:x}", Sha256::digest(&receipt_raw));
    let capture = directory.path().join("capture.json");
    let receipt = directory.path().join("receipt.json");
    let scope_path = directory.path().join("scope.json");
    let output = directory.path().join("output.json");
    std::fs::write(&capture, &raw).unwrap();
    std::fs::write(&receipt, &receipt_raw).unwrap();
    std::fs::write(&scope_path, serde_json::to_vec(&scope).unwrap()).unwrap();

    let command = || {
        let mut command = Command::new(env!("CARGO_BIN_EXE_apexes-timer-storage"));
        command
            .args([
                "--clickhouse-url",
                "http://127.0.0.1:8123",
                "--database",
                "default",
                "--user",
                "default",
            ])
            .env("APEXES_TIMER_ARCHIVE_PASSWORD", "");
        command
    };
    let select = |command: &mut Command, receipt_pin: &str| {
        command
            .args(["--kind", "pending", "--session", &session, "--receipt"])
            .arg(&receipt)
            .args(["--receipt-sha256", receipt_pin, "--scope"])
            .arg(&scope_path);
    };
    let provision = command()
        .args(["provision", "--confirm", "provision-timer-evidence-archive"])
        .output()
        .unwrap();
    assert!(
        provision.status.success(),
        "{}",
        String::from_utf8_lossy(&provision.stderr)
    );
    let publish = || {
        let mut cli = command();
        cli.arg("publish");
        select(&mut cli, &pin);
        cli.arg("--capture")
            .arg(&capture)
            .args(["--confirm", "publish-selected-timer-evidence"])
            .output()
            .unwrap()
    };
    for outcome in ["inserted", "already_present"] {
        let result = publish();
        assert!(
            result.status.success(),
            "{}",
            String::from_utf8_lossy(&result.stderr)
        );
        let report: serde_json::Value = serde_json::from_slice(&result.stdout).unwrap();
        assert_eq!(report["outcome"], outcome);
        assert_eq!(report["session_id"], session);
        assert_eq!(report["receipt_sha256"], evidence.receipt.sha256);
        assert_eq!(report["recovery_authorized"], false);
        assert_eq!(report["trading_authorized"], false);
    }

    let export = |receipt_pin: &str| {
        let mut cli = command();
        cli.arg("export");
        select(&mut cli, receipt_pin);
        cli.arg("--output").arg(&output).output().unwrap()
    };
    assert!(!export(&"f".repeat(64)).status.success());
    assert!(!output.exists());
    let mut foreign = evidence.receipt.clone();
    foreign.sha256 = "e".repeat(64);
    let foreign_raw = serde_json::to_vec(&foreign).unwrap();
    std::fs::write(&receipt, &foreign_raw).unwrap();
    assert!(
        !export(&format!("{:x}", Sha256::digest(&foreign_raw)))
            .status
            .success()
    );
    assert!(!output.exists());
    std::fs::write(&receipt, &receipt_raw).unwrap();

    std::fs::write(
        &scope_path,
        serde_json::to_vec(&[(Venue::Binance, "ETHUSDT")]).unwrap(),
    )
    .unwrap();
    assert!(!export(&pin).status.success());
    assert!(!output.exists());
    std::fs::write(&scope_path, serde_json::to_vec(&scope).unwrap()).unwrap();
    let result = export(&pin);
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    let report: serde_json::Value = serde_json::from_slice(&result.stdout).unwrap();
    assert_eq!(report["outcome"], "exported");
    assert_eq!(std::fs::read(&output).unwrap(), raw);
    assert!(!export(&pin).status.success());
    assert_eq!(std::fs::read(&output).unwrap(), raw);
}
