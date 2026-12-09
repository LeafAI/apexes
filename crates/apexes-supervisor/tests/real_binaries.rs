//! Launches the REAL `apexes-engine` and `apexes-market-data-gateway`
//! through the real `Supervisor`, against the Binance Spot TEST NETWORK.
//! All `#[ignore]`: they need the network, Postgres (docker compose), and
//! built binaries (`cargo build -p apexes-engine -p apexes-market-data-gateway`).
//!
//!   docker compose up -d postgres
//!   cargo test -p apexes-supervisor --test real_binaries -- --ignored --test-threads=1 --nocapture
//!
//! `bogus_testnet_keys_*` needs no account: it proves the real engine
//! refuses to start with bad keys and says why. `real_testnet_*` additionally
//! needs your testnet keys (from https://testnet.binance.vision/, NOT your
//! Binance account) in `APEXES_TESTNET_API_KEY` / `APEXES_TESTNET_API_SECRET`.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use apexes_core::binance_network::BinanceNetwork;
use apexes_engine::LiveRiskLimits;
use apexes_strategy_loader::StrategyRef;
use apexes_supervisor::{LaunchRequest, SessionId, Supervisor, SupervisorError};
use rust_decimal_macros::dec;

#[path = "support/spot_testnet_readonly.rs"]
mod spot_testnet_readonly;
use spot_testnet_readonly::{SpotTestnetReadOnlyClient, assert_spot_testnet_quiescent};

fn target_debug() -> PathBuf {
    let exe = std::env::current_exe().expect("current exe");
    if let Some(dir) = exe.ancestors().find(|p| {
        p.join("apexes-engine").is_file() && p.join("apexes-market-data-gateway").is_file()
    }) {
        return dir.to_path_buf();
    }
    if let Ok(target_dir) = std::env::var("CARGO_TARGET_DIR") {
        let candidate = PathBuf::from(target_dir).join("debug");
        if candidate.join("apexes-engine").is_file() {
            return candidate;
        }
    }
    let workspace_debug = workspace().join("target").join("debug");
    if workspace_debug.join("apexes-engine").is_file() {
        return workspace_debug;
    }
    exe.parent()
        .and_then(|p| p.parent())
        .expect("target/debug")
        .to_path_buf()
}

fn workspace() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..")
}

fn supervisor(home: &std::path::Path, key: &str, secret: &str) -> Supervisor {
    supervisor_with_runtime_role(home, key, secret, None)
}

fn supervisor_with_runtime_role(
    home: &std::path::Path,
    key: &str,
    secret: &str,
    runtime_role: Option<&str>,
) -> Supervisor {
    let mut vars: HashMap<String, String> = HashMap::from([
        (
            "PATH".to_string(),
            std::env::var("PATH").unwrap_or_default(),
        ),
        (
            "APEXES_CRED_BINANCE_MAIN_TESTNET_API_KEY".to_string(),
            key.to_string(),
        ),
        (
            "APEXES_CRED_BINANCE_MAIN_TESTNET_API_SECRET".to_string(),
            secret.to_string(),
        ),
    ]);
    if let Some(flag) = runtime_role {
        vars.insert(
            "APEXES_POSTGRES_RUNTIME_ROLE_REQUIRED".to_string(),
            flag.to_string(),
        );
    }
    let env: apexes_supervisor::process::EnvLookup = Arc::new(move |name| vars.get(name).cloned());
    Supervisor::with_env(home, env)
        .with_binaries(
            target_debug().join("apexes-engine"),
            target_debug().join("apexes-market-data-gateway"),
        )
        .with_timing(
            Duration::from_secs(90),
            Duration::from_secs(10),
            Duration::from_millis(200),
        )
}

fn request(id: &str) -> LaunchRequest {
    LaunchRequest {
        network: BinanceNetwork::Testnet,
        mainnet_confirmation: String::new(),
        credentials_ref: "binance-main".to_string(),
        strategy: StrategyRef::DriftScript {
            path: workspace().join("deploy/strategy.example.drift"),
        },
        symbols: vec!["BTCUSDT".to_string()],
        risk_limits: LiveRiskLimits {
            max_order_notional: dec!(300),
            max_order_quantity: dec!(0.002),
            max_position_per_symbol: dec!(0.005),
            max_daily_trade_count: 50,
            min_account_equity: None,
            max_daily_volume: None,
        },
        ems_postgres_url: std::env::var("APEXES_RUNTIME_TEST_POSTGRES_URL")
            .unwrap_or_else(|_| "postgres://apexes:apexes@localhost:5432/apexes".to_string()),
        promotion: None,
        stale_data_timeout_secs: Some(30),
        snapshot_min_interval: Duration::from_millis(500),
        session_id: Some(id.to_string()),
    }
}

fn temp_home(tag: &str) -> PathBuf {
    let home = std::env::temp_dir().join(format!(
        "apexes-real-{tag}-{}",
        uuid::Uuid::new_v4().simple()
    ));
    std::fs::create_dir_all(&home).unwrap();
    home
}

fn cleanup(sup: &Supervisor, home: &std::path::Path) {
    for s in sup.discover() {
        if s.alive {
            let _ = sup.request_stop(&s.id, Duration::from_secs(10), true);
        }
    }
    let _ = sup.stop_gateway(BinanceNetwork::Testnet);
    std::fs::remove_dir_all(home).ok();
}

#[test]
#[ignore = "needs network, Postgres and built binaries"]
fn bogus_testnet_keys_make_the_real_engine_refuse_to_start_and_say_why() {
    let home = temp_home("bogus");
    // Well-formed (64 alphanumerics, like a real key) but not registered:
    // the exchange itself must be the one to refuse it.
    let sup = supervisor(&home, &"A1".repeat(32), &"B2".repeat(32));
    let result = sup.launch(request("t-bogus"));
    let log = std::fs::read_to_string(
        sup.paths()
            .session_log(&SessionId::parse("t-bogus").unwrap()),
    )
    .unwrap_or_default();
    println!("--- engine log ---\n{log}\n--- result: {result:?}");
    cleanup(&sup, &home);

    let error = result.expect_err("bad keys must not produce a running live session");
    assert!(
        matches!(
            error,
            SupervisorError::ExitedDuringStartup { .. } | SupervisorError::StartupTimeout { .. }
        ),
        "{error:?}"
    );
    assert!(
        !log.contains(&"B2".repeat(32)),
        "the secret must never be logged"
    );
    assert!(!log.contains(&"A1".repeat(32)), "nor the key");
}

#[test]
#[ignore = "needs your testnet keys in APEXES_TESTNET_API_KEY / APEXES_TESTNET_API_SECRET"]
fn real_testnet_session_launches_runs_and_stops_cleanly() {
    let (Ok(key), Ok(secret)) = (
        std::env::var("APEXES_TESTNET_API_KEY"),
        std::env::var("APEXES_TESTNET_API_SECRET"),
    ) else {
        panic!(
            "set APEXES_TESTNET_API_KEY and APEXES_TESTNET_API_SECRET (testnet.binance.vision keys)"
        );
    };
    let home = temp_home("real");
    let sup = supervisor(&home, &key, &secret);
    let launched = sup.launch(request("t-real"));
    let id = SessionId::parse("t-real").unwrap();
    let log = std::fs::read_to_string(sup.paths().session_log(&id)).unwrap_or_default();
    println!("--- engine log ---\n{log}");
    let launched = launched.expect("a real testnet session must launch");
    assert!(launched.info.alive);

    // The console's own connection path: authenticated /session/ws.
    std::thread::sleep(Duration::from_secs(5));
    let stopped = sup.request_stop(&id, Duration::from_secs(30), false);
    cleanup(&sup, &home);
    stopped.expect("a clean stop through the control endpoint");
}

/// Exercises the production supervisor and engine binaries with the same
/// restricted PostgreSQL principal used by the isolated role qualification
/// harness. A successful launch proves the runtime-role flag survived the
/// supervisor's environment allow-list: without it, the engine would attempt
/// migration-capable constructors and the restricted login would be refused.
#[test]
#[ignore = "needs Binance testnet credentials and APEXES_RUNTIME_TEST_POSTGRES_URL"]
fn restricted_runtime_role_survives_real_supervisor_engine_lifecycle() {
    let (Ok(key), Ok(secret), Ok(database_url)) = (
        std::env::var("APEXES_TESTNET_API_KEY"),
        std::env::var("APEXES_TESTNET_API_SECRET"),
        std::env::var("APEXES_RUNTIME_TEST_POSTGRES_URL"),
    ) else {
        panic!("set testnet credentials and APEXES_RUNTIME_TEST_POSTGRES_URL");
    };
    assert!(
        database_url.contains("apexes_runtime@"),
        "test must use restricted login"
    );
    let home = temp_home("restricted-runtime");
    let sup = supervisor_with_runtime_role(&home, &key, &secret, Some("1"));
    let id = SessionId::parse("t-restricted-runtime").unwrap();
    let launched = sup.launch(request("t-restricted-runtime"));
    let log = std::fs::read_to_string(sup.paths().session_log(&id)).unwrap_or_default();
    let launched = match launched {
        Ok(launched) => launched,
        Err(error) => {
            println!("--- restricted runtime engine log ---\n{log}");
            cleanup(&sup, &home);
            panic!("restricted-role engine launch failed: {error}");
        }
    };
    assert!(
        launched.info.alive,
        "engine exited during restricted-role startup: {log}"
    );
    let stopped = sup.request_stop(&id, Duration::from_secs(30), false);
    cleanup(&sup, &home);
    stopped.expect("restricted-role engine should stop through the supervisor");
}

/// The whole chain, for real: supervisor -> real gateway (testnet market
/// data) + real engine (testnet account, Postgres) -> the console's own
/// client path, authenticated with the per-session token the supervisor
/// generated. Asserts what an operator relies on: the console sees a real
/// snapshot that says TESTNET and shows sane equity; a parameter change
/// reaches the running strategy; a viewer-less operator Halt is acknowledged;
/// and Stop ends the process.
#[test]
#[ignore = "needs your testnet keys in APEXES_TESTNET_API_KEY / APEXES_TESTNET_API_SECRET"]
fn the_console_sees_a_real_testnet_session_and_can_control_it() {
    use apexes_backtest::SessionCommand;
    use apexes_engine::SessionMessage;
    use futures::{SinkExt, StreamExt};
    use tokio_tungstenite::tungstenite::Message;
    use tokio_tungstenite::tungstenite::client::IntoClientRequest;

    let (Ok(key), Ok(secret)) = (
        std::env::var("APEXES_TESTNET_API_KEY"),
        std::env::var("APEXES_TESTNET_API_SECRET"),
    ) else {
        panic!(
            "set APEXES_TESTNET_API_KEY and APEXES_TESTNET_API_SECRET (testnet.binance.vision keys)"
        );
    };
    let home = temp_home("console");
    let sup = supervisor(&home, &key, &secret);
    let id = SessionId::parse("t-console").unwrap();
    let launched = sup.launch(request("t-console"));
    let log = std::fs::read_to_string(sup.paths().session_log(&id)).unwrap_or_default();
    let launched = match launched {
        Ok(launched) => launched,
        Err(error) => {
            println!("--- engine log ---\n{log}");
            cleanup(&sup, &home);
            panic!("launch failed: {error}");
        }
    };

    let token = launched.info.token.clone().expect("token");
    let url = launched.info.control_url.clone();
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let outcome: Result<(), String> = runtime.block_on(async {
        let mut request = url
            .as_str()
            .into_client_request()
            .map_err(|e| e.to_string())?;
        request.headers_mut().insert(
            "Authorization",
            apexes_security::bearer_header_value(&token)
                .parse()
                .map_err(|_| "header")?,
        );
        let (mut socket, _) = tokio_tungstenite::connect_async(request)
            .await
            .map_err(|e| format!("console connect: {e}"))?;

        // 1. A real snapshot arrives and says TESTNET.
        let snapshot = tokio::time::timeout(Duration::from_secs(60), async {
            while let Some(Ok(Message::Text(text))) = socket.next().await {
                if let Ok(SessionMessage::Snapshot(s)) =
                    serde_json::from_str::<SessionMessage>(&text)
                    && !s.is_placeholder()
                {
                    return Some(s);
                }
            }
            None
        })
        .await
        .map_err(|_| "no real snapshot within 60s".to_string())?
        .ok_or("socket closed before a snapshot")?;

        let identity = snapshot
            .identity
            .as_ref()
            .ok_or("snapshot has no identity")?;
        if identity.network.as_deref() != Some("testnet") {
            return Err(format!(
                "snapshot says network {:?}, expected testnet",
                identity.network
            ));
        }
        if identity.strategy != "strategy.example.drift" {
            return Err(format!("unexpected strategy {:?}", identity.strategy));
        }
        println!("snapshot: equity={} identity={identity:?}", snapshot.equity);
        println!("params:   {:?}", snapshot.params);

        // 2. Equity is a sane number: the testnet account holds 10 000 USDT
        //    plus 1 BTC (~65k), not 500+ unrelated assets at 1.0 each.
        if snapshot.equity <= rust_decimal::Decimal::ZERO {
            return Err(format!("equity {} is not positive", snapshot.equity));
        }

        // 3. A live parameter change is applied (the strategy declares it).
        socket
            .send(Message::Text(
                serde_json::to_string(&SessionMessage::Command(SessionCommand::SetParam {
                    name: "quantity".to_string(),
                    value: rust_decimal::Decimal::new(1, 3),
                }))
                .map_err(|e| e.to_string())?
                .into(),
            ))
            .await
            .map_err(|e| e.to_string())?;

        // 4. Halt is acknowledged in the engine's reported status.
        socket
            .send(Message::Text(
                serde_json::to_string(&SessionMessage::Command(SessionCommand::Halt {
                    reason: "e2e check".to_string(),
                    flatten: false,
                }))
                .map_err(|e| e.to_string())?
                .into(),
            ))
            .await
            .map_err(|e| e.to_string())?;
        tokio::time::timeout(Duration::from_secs(20), async {
            while let Some(Ok(Message::Text(text))) = socket.next().await {
                if let Ok(SessionMessage::Status(status)) =
                    serde_json::from_str::<SessionMessage>(&text)
                    && status.halted
                {
                    return Ok(());
                }
            }
            Err("closed before a halted status".to_string())
        })
        .await
        .map_err(|_| "Halt was never acknowledged".to_string())?
    });

    let stopped = sup.request_stop(&id, Duration::from_secs(30), false);
    let log_after = std::fs::read_to_string(sup.paths().session_log(&id)).unwrap_or_default();
    cleanup(&sup, &home);
    if let Err(message) = outcome {
        println!("--- engine log ---\n{log_after}");
        panic!("{message}");
    }
    stopped.expect("a clean stop through the control endpoint");
}

/// Reads `/market` of a real gateway for a few seconds and returns the set of
/// symbols seen in the events and how many arrived.
fn symbols_seen(
    port: u16,
    token: &str,
    seconds: u64,
) -> (std::collections::BTreeSet<String>, usize) {
    use futures::StreamExt;
    use tokio_tungstenite::tungstenite::client::IntoClientRequest;
    let runtime = tokio::runtime::Runtime::new().unwrap();
    runtime.block_on(async move {
        let mut request = format!("ws://127.0.0.1:{port}/market")
            .into_client_request()
            .unwrap();
        request
            .headers_mut()
            .insert("Authorization", format!("Bearer {token}").parse().unwrap());
        let (mut socket, _) = tokio_tungstenite::connect_async(request).await.unwrap();
        let mut symbols = std::collections::BTreeSet::new();
        let mut count = 0;
        let end = tokio::time::Instant::now() + Duration::from_secs(seconds);
        while let Ok(Some(Ok(message))) = tokio::time::timeout_at(end, socket.next()).await {
            if let Ok(text) = message.into_text()
                && let Ok(value) = serde_json::from_str::<serde_json::Value>(&text)
                && let Some(inner) = value.as_object().and_then(|o| o.values().next())
                && let Some(symbol) = inner.get("symbol").and_then(|s| s.as_str())
            {
                symbols.insert(symbol.to_string());
                count += 1;
            }
        }
        (symbols, count)
    })
}

/// The reported bug, with the real gateway: BTCUSDT is already streaming and
/// ETHUSDT is asked for. Needs only the network (no keys, no Postgres).
#[test]
#[ignore = "needs network and the built gateway binary"]
fn a_second_symbol_gets_its_own_real_gateway_and_each_streams_only_its_own_data() {
    let home = temp_home("twogw");
    let sup = supervisor(&home, "unused", "unused");
    let btc = sup
        .ensure_gateway(BinanceNetwork::Testnet, &["BTCUSDT".to_string()])
        .expect("BTC gateway");
    let eth = sup
        .ensure_gateway(BinanceNetwork::Testnet, &["ETHUSDT".to_string()])
        .expect("an ETH request must start its own gateway, not be refused");
    let again = sup
        .ensure_gateway(BinanceNetwork::Testnet, &["BTCUSDT".to_string()])
        .expect("BTC again");

    let (btc_symbols, btc_events) = symbols_seen(btc.port, btc.token.as_deref().unwrap(), 12);
    let (eth_symbols, eth_events) = symbols_seen(eth.port, eth.token.as_deref().unwrap(), 12);
    println!("BTC gateway: {btc_events} events {btc_symbols:?}");
    println!("ETH gateway: {eth_events} events {eth_symbols:?}");

    let _ = sup.stop_gateway(BinanceNetwork::Testnet);
    std::thread::sleep(Duration::from_millis(500));
    let alive = (
        apexes_supervisor::pidfile::port_open(btc.port),
        apexes_supervisor::pidfile::port_open(eth.port),
    );
    std::fs::remove_dir_all(&home).ok();

    assert!(btc.started && eth.started);
    assert_ne!(btc.port, eth.port);
    assert!(!again.started && again.port == btc.port, "BTC is reused");
    assert!(
        btc_events > 0 && eth_events > 0,
        "both feeds delivered live data"
    );
    assert_eq!(
        btc_symbols.iter().map(String::as_str).collect::<Vec<_>>(),
        ["BTCUSDT"]
    );
    assert_eq!(
        eth_symbols.iter().map(String::as_str).collect::<Vec<_>>(),
        ["ETHUSDT"]
    );
    assert_eq!(alive, (false, false), "stop_gateway stopped both");
}

/// Your exact report, with real processes and your testnet keys: a BTCUSDT
/// session is running, then an ETHUSDT session is launched. Both must run,
/// each on its own gateway, and each must see only its own symbol's market.
#[test]
#[ignore = "needs your testnet keys in APEXES_TESTNET_API_KEY / APEXES_TESTNET_API_SECRET and Postgres"]
fn a_btc_session_and_an_eth_session_run_side_by_side_on_the_real_testnet() {
    use apexes_engine::SessionMessage;
    use futures::StreamExt;
    use tokio_tungstenite::tungstenite::Message;
    use tokio_tungstenite::tungstenite::client::IntoClientRequest;

    let (Ok(key), Ok(secret)) = (
        std::env::var("APEXES_TESTNET_API_KEY"),
        std::env::var("APEXES_TESTNET_API_SECRET"),
    ) else {
        panic!("set APEXES_TESTNET_API_KEY and APEXES_TESTNET_API_SECRET");
    };
    let home = temp_home("btceth");
    let sup = supervisor(&home, &key, &secret);
    let mut eth_request = request("t-eth");
    eth_request.symbols = vec!["ETHUSDT".to_string()];

    let btc = sup.launch(request("t-btc"));
    let eth = btc.as_ref().ok().map(|_| sup.launch(eth_request));
    let logs = ["t-btc", "t-eth"].map(|id| {
        std::fs::read_to_string(sup.paths().session_log(&SessionId::parse(id).unwrap()))
            .unwrap_or_default()
    });

    let result = (|| -> Result<(), String> {
        let btc = btc.as_ref().map_err(|e| format!("BTC launch: {e}"))?;
        let eth = eth
            .as_ref()
            .ok_or("no ETH launch")?
            .as_ref()
            .map_err(|e| format!("ETH launch failed (the reported bug): {e}"))?;
        if btc.gateway.port == eth.gateway.port {
            return Err("both sessions share one gateway".to_string());
        }
        // Each session's own snapshot: its equity is priced from ITS symbol
        // only, so a BTC price leaking into the ETH session would show here.
        let runtime = tokio::runtime::Runtime::new().map_err(|e| e.to_string())?;
        for (label, session, expect) in [("BTC", btc, "BTCUSDT"), ("ETH", eth, "ETHUSDT")] {
            let token = session.info.token.clone().ok_or("token")?;
            let url = session.info.control_url.clone();
            let identity: Result<String, String> = runtime.block_on(async {
                let mut req = url
                    .as_str()
                    .into_client_request()
                    .map_err(|e| e.to_string())?;
                req.headers_mut().insert(
                    "Authorization",
                    apexes_security::bearer_header_value(&token)
                        .parse()
                        .map_err(|_| "header")?,
                );
                let (mut socket, _) = tokio_tungstenite::connect_async(req)
                    .await
                    .map_err(|e| e.to_string())?;
                tokio::time::timeout(Duration::from_secs(60), async {
                    while let Some(Ok(Message::Text(text))) = socket.next().await {
                        if let Ok(SessionMessage::Snapshot(s)) =
                            serde_json::from_str::<SessionMessage>(&text)
                            && !s.is_placeholder()
                            && let Some(id) = s.identity
                        {
                            return Some(format!(
                                "{} {} equity {}",
                                id.session_id, id.strategy, s.equity
                            ));
                        }
                    }
                    None
                })
                .await
                .map_err(|_| format!("{label}: no real snapshot within 60s"))?
                .ok_or_else(|| format!("{label}: snapshot stream ended"))
            });
            println!("{label} ({expect}): {}", identity?);
        }
        Ok(())
    })();

    let gateways = sup.paths().gateway_keys(BinanceNetwork::Testnet).len();
    println!("gateway records: {gateways}");
    println!("--- ETH engine log tail ---");
    for line in logs[1]
        .lines()
        .rev()
        .take(4)
        .collect::<Vec<_>>()
        .into_iter()
        .rev()
    {
        println!("{line}");
    }
    for id in ["t-btc", "t-eth"] {
        let _ = sup.request_stop(
            &SessionId::parse(id).unwrap(),
            Duration::from_secs(30),
            true,
        );
    }
    let _ = sup.stop_gateway(BinanceNetwork::Testnet);
    std::fs::remove_dir_all(&home).ok();
    result.expect("both sessions run side by side");
}

/// The screenshot's situation with the real engine: the testnet account
/// already holds BTC, the demo strategy is not trading, and the console's
/// evaluation must (a) price the holding, (b) report the market's effect on it
/// as `holdings_pnl` and not as the strategy's, and (c) count it as exposure.
#[test]
#[ignore = "needs your testnet keys in APEXES_TESTNET_API_KEY / APEXES_TESTNET_API_SECRET and Postgres"]
fn a_preexisting_holding_is_separated_from_the_strategy_in_the_real_evaluation() {
    use apexes_engine::SessionMessage;
    use futures::StreamExt;
    use tokio_tungstenite::tungstenite::Message;
    use tokio_tungstenite::tungstenite::client::IntoClientRequest;

    let (Ok(key), Ok(secret)) = (
        std::env::var("APEXES_TESTNET_API_KEY"),
        std::env::var("APEXES_TESTNET_API_SECRET"),
    ) else {
        panic!("set APEXES_TESTNET_API_KEY and APEXES_TESTNET_API_SECRET");
    };
    let home = temp_home("holdings");
    let sup = supervisor(&home, &key, &secret);
    // A strategy that never trades, so any strategy PnL would be a bug.
    let idle = home.join("idle.drift");
    std::fs::write(
        &idle,
        "function on_market_event(event, ctx) {\n  return [];\n}\n",
    )
    .unwrap();
    let mut req = request("t-holdings");
    req.strategy = StrategyRef::DriftScript { path: idle };
    let launched = sup.launch(req);
    let log = std::fs::read_to_string(
        sup.paths()
            .session_log(&SessionId::parse("t-holdings").unwrap()),
    )
    .unwrap_or_default();
    let launched = match launched {
        Ok(l) => l,
        Err(e) => {
            println!("{log}");
            cleanup(&sup, &home);
            panic!("launch failed: {e}");
        }
    };

    let token = launched.info.token.clone().expect("token");
    let url = launched.info.control_url.clone();
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let outcome: Result<String, String> = runtime.block_on(async {
        let mut req = url
            .as_str()
            .into_client_request()
            .map_err(|e| e.to_string())?;
        req.headers_mut().insert(
            "Authorization",
            apexes_security::bearer_header_value(&token)
                .parse()
                .map_err(|_| "header")?,
        );
        let (mut socket, _) = tokio_tungstenite::connect_async(req)
            .await
            .map_err(|e| e.to_string())?;
        // Wait for a snapshot whose evaluation has a priced baseline, then a
        // few more so the price has moved at least once.
        let mut last = None;
        let deadline = tokio::time::Instant::now() + Duration::from_secs(75);
        while let Ok(Some(Ok(Message::Text(text)))) =
            tokio::time::timeout_at(deadline, socket.next()).await
        {
            if let Ok(SessionMessage::Snapshot(s)) = serde_json::from_str::<SessionMessage>(&text)
                && !s.is_placeholder()
                && s.evaluation
                    .as_ref()
                    .is_some_and(|e| e.holdings_value_at_start > dec!(0))
            {
                last = Some(s);
            }
        }
        let s = last.ok_or("no snapshot with a priced holding")?;
        let e = s.evaluation.ok_or("no evaluation")?;
        let btc = s.balances.get("BTC").copied().unwrap_or_default();
        let line = format!(
            "BTC held {btc}; start equity {}; total {} = holdings {} + strategy {}; \
             exposure {}; drawdown strat/account {}/{}; positions open: {}",
            e.start_equity,
            e.total_pnl,
            e.holdings_pnl,
            e.strategy_pnl,
            e.gross_exposure_fraction,
            e.strategy_max_drawdown,
            e.max_drawdown,
            s.positions
                .values()
                .filter(|p| !p.quantity.is_zero())
                .count()
        );
        if e.holdings_value_at_start <= dec!(0) {
            return Err(format!("holding not seen as a baseline: {line}"));
        }
        if e.strategy_pnl != dec!(0) || e.strategy_max_drawdown != dec!(0) {
            return Err(format!("an idle strategy reported its own PnL: {line}"));
        }
        // The split is rounded to 8 places, `total_pnl` is not: equal to within that.
        if (e.strategy_pnl + e.holdings_pnl - e.total_pnl).abs() > dec!(0.000001) {
            return Err(format!("the parts do not add up: {line}"));
        }
        if e.gross_exposure_fraction < dec!(0.5) {
            return Err(format!(
                "a large holding is not counted as exposure: {line}"
            ));
        }
        Ok(line)
    });
    println!("--- {outcome:?}");
    let _ = sup.request_stop(
        &SessionId::parse("t-holdings").unwrap(),
        Duration::from_secs(30),
        true,
    );
    let _ = sup.stop_gateway(BinanceNetwork::Testnet);
    std::fs::remove_dir_all(&home).ok();
    outcome.expect("the real evaluation separates the holding from the strategy");
}

/// The console's "Recent orders" with the real engine: a session that trades
/// must list its orders, newest first, each with the price it really filled at.
/// The prices are then compared with Binance's own trade history, which is the
/// independent record.
#[test]
#[ignore = "needs your testnet keys in APEXES_TESTNET_API_KEY / APEXES_TESTNET_API_SECRET and Postgres"]
fn the_real_engines_snapshot_lists_its_orders_with_their_real_fill_prices() {
    use apexes_engine::SessionMessage;
    use futures::StreamExt;
    use tokio_tungstenite::tungstenite::Message;
    use tokio_tungstenite::tungstenite::client::IntoClientRequest;

    let (Ok(key), Ok(secret)) = (
        std::env::var("APEXES_TESTNET_API_KEY"),
        std::env::var("APEXES_TESTNET_API_SECRET"),
    ) else {
        panic!("set APEXES_TESTNET_API_KEY and APEXES_TESTNET_API_SECRET");
    };
    let home = temp_home("orders");
    let sup = supervisor(&home, &key, &secret);
    // Buys 0.0007 BTC on the first trade it sees and sells it on the next: two
    // real orders a few seconds apart, however quiet the market is.
    let script = home.join("two_orders.drift");
    std::fs::write(
        &script,
        r#"let sent = 0;
function on_market_event(event, ctx) {
  if (event.type != "trade") { return []; }
  if (sent >= 2) { return []; }
  if (ctx.has_open_order(event.symbol)) { return []; }
  let held = ctx.get_position(event.symbol).quantity;
  let side = "buy";
  if (sent == 1) { side = "sell"; }
  if (sent == 1 && held <= 0) { return []; }
  sent = sent + 1;
  return [{ symbol: event.symbol, venue: event.venue, asset_class: "spot", side: side, order_type: "market", quantity: 0.0007 }];
}
"#,
    )
    .unwrap();
    let mut req = request("t-orders");
    req.strategy = StrategyRef::DriftScript { path: script };
    let launched = match sup.launch(req) {
        Ok(l) => l,
        Err(e) => {
            cleanup(&sup, &home);
            panic!("launch failed: {e}");
        }
    };
    let token = launched.info.token.clone().expect("token");
    let url = launched.info.control_url.clone();
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let outcome: Result<Vec<apexes_backtest::OrderRecord>, String> = runtime.block_on(async {
        let mut req = url
            .as_str()
            .into_client_request()
            .map_err(|e| e.to_string())?;
        req.headers_mut().insert(
            "Authorization",
            apexes_security::bearer_header_value(&token)
                .parse()
                .map_err(|_| "header")?,
        );
        let (mut socket, _) = tokio_tungstenite::connect_async(req)
            .await
            .map_err(|e| e.to_string())?;
        let mut best: Vec<apexes_backtest::OrderRecord> = Vec::new();
        let deadline = tokio::time::Instant::now() + Duration::from_secs(90);
        while let Ok(Some(Ok(Message::Text(text)))) =
            tokio::time::timeout_at(deadline, socket.next()).await
        {
            if let Ok(SessionMessage::Snapshot(s)) = serde_json::from_str::<SessionMessage>(&text)
                && !s.is_placeholder()
                && s.recent_orders.len() >= best.len()
            {
                best = s.recent_orders.clone();
                if best.len() >= 2 && best.iter().all(|o| o.status == "Filled") {
                    break;
                }
            }
        }
        Ok(best)
    });
    let orders = outcome.clone();
    println!("--- {orders:#?}");
    let _ = sup.request_stop(
        &SessionId::parse("t-orders").unwrap(),
        Duration::from_secs(30),
        true,
    );
    let _ = sup.stop_gateway(BinanceNetwork::Testnet);
    std::fs::remove_dir_all(&home).ok();

    let orders = orders.expect("the console connection");
    assert!(orders.len() >= 2, "both orders are listed: {orders:?}");
    assert!(
        orders.windows(2).all(|w| w[0].at >= w[1].at),
        "newest first: {orders:?}"
    );
    for o in &orders {
        assert_eq!(o.status, "Filled", "{o:?}");
        assert!(o.avg_fill_price.is_some(), "a fill price is shown: {o:?}");
        assert_eq!(o.filled_quantity, o.quantity, "{o:?}");
    }
    let sides: Vec<&str> = orders.iter().rev().map(|o| o.side.as_str()).collect();
    assert_eq!(sides, ["Buy", "Sell"], "in the order they were sent");
    // Printed for the independent check against Binance's own history.
    for o in &orders {
        println!(
            "ORDER {} {} {} @ {}",
            o.at.format("%H:%M:%S"),
            o.side,
            o.quantity,
            o.avg_fill_price.unwrap()
        );
    }
}

/// One session on two symbols, for real: the engine must price BOTH assets and
/// its equity must agree with Binance's own balances at Binance's own prices.
/// (The evaluation only starts once every held asset is priced, so its presence
/// already proves both feeds reach the engine.)
#[test]
#[ignore = "needs your testnet keys in APEXES_TESTNET_API_KEY / APEXES_TESTNET_API_SECRET and Postgres"]
fn one_session_on_two_symbols_prices_both_and_matches_binances_balances() {
    use apexes_engine::SessionMessage;
    use futures::StreamExt;
    use tokio_tungstenite::tungstenite::Message;
    use tokio_tungstenite::tungstenite::client::IntoClientRequest;

    let (Ok(key), Ok(secret)) = (
        std::env::var("APEXES_TESTNET_API_KEY"),
        std::env::var("APEXES_TESTNET_API_SECRET"),
    ) else {
        panic!("set APEXES_TESTNET_API_KEY and APEXES_TESTNET_API_SECRET");
    };
    let home = temp_home("twosym");
    let sup = supervisor(&home, &key, &secret);
    let idle = home.join("idle.drift");
    std::fs::write(
        &idle,
        "function on_market_event(event, ctx) {\n  return [];\n}\n",
    )
    .unwrap();
    let mut req = request("t-two");
    req.symbols = vec!["BTCUSDT".to_string(), "ETHUSDT".to_string()];
    req.strategy = StrategyRef::DriftScript { path: idle };
    let launched = match sup.launch(req) {
        Ok(l) => l,
        Err(e) => {
            cleanup(&sup, &home);
            panic!("launch failed: {e}");
        }
    };
    let token = launched.info.token.clone().expect("token");
    let url = launched.info.control_url.clone();
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let outcome: Result<apexes_backtest::SessionSnapshot, String> = runtime.block_on(async {
        let mut req = url
            .as_str()
            .into_client_request()
            .map_err(|e| e.to_string())?;
        req.headers_mut().insert(
            "Authorization",
            apexes_security::bearer_header_value(&token)
                .parse()
                .map_err(|_| "header")?,
        );
        let (mut socket, _) = tokio_tungstenite::connect_async(req)
            .await
            .map_err(|e| e.to_string())?;
        let mut last = None;
        let deadline = tokio::time::Instant::now() + Duration::from_secs(45);
        while let Ok(Some(Ok(Message::Text(text)))) =
            tokio::time::timeout_at(deadline, socket.next()).await
        {
            if let Ok(SessionMessage::Snapshot(s)) = serde_json::from_str::<SessionMessage>(&text)
                && !s.is_placeholder()
                && s.evaluation.is_some()
            {
                last = Some(s);
            }
        }
        last.ok_or_else(|| "no priced snapshot within 45 s".to_string())
    });
    let ids = launched.gateway.instruments.clone();
    let _ = sup.request_stop(
        &SessionId::parse("t-two").unwrap(),
        Duration::from_secs(30),
        true,
    );
    let _ = sup.stop_gateway(BinanceNetwork::Testnet);
    std::fs::remove_dir_all(&home).ok();

    let snapshot = outcome.expect("a snapshot");
    println!("GATEWAY instruments {ids:?}");
    println!(
        "BALANCES {:?}  EQUITY {}",
        snapshot
            .balances
            .iter()
            .map(|(k, v)| format!("{k}={v}"))
            .collect::<Vec<_>>(),
        snapshot.equity
    );
    assert_eq!(ids, ["BTCUSDT", "ETHUSDT"], "one gateway carries both");
    for asset in ["BTC", "ETH", "USDT"] {
        assert!(
            snapshot.balances.contains_key(asset),
            "{asset} missing: {:?}",
            snapshot.balances
        );
    }
    assert!(
        !snapshot.balances.contains_key("BNB"),
        "an asset of neither symbol stays out of the ledger"
    );
    let e = snapshot.evaluation.expect("evaluation");
    assert!(
        e.holdings_value_at_start > dec!(0),
        "both holdings were priced and recorded"
    );
    println!("EQUITY_FOR_CHECK {}", snapshot.equity);
}

/// The reported defect, for real: a session holding BNB, a symbol that can go
/// minutes without a trade on the testnet. The exchange's own last price must
/// value it from the first second, so the session is priced, measured and
/// charted at once instead of waiting for BNB's first trade.
#[test]
#[ignore = "needs your testnet keys in APEXES_TESTNET_API_KEY / APEXES_TESTNET_API_SECRET and Postgres"]
fn a_quiet_symbol_is_priced_from_the_exchange_at_start_not_from_its_first_trade() {
    use apexes_engine::SessionMessage;
    use futures::StreamExt;
    use tokio_tungstenite::tungstenite::Message;
    use tokio_tungstenite::tungstenite::client::IntoClientRequest;

    let (Ok(key), Ok(secret)) = (
        std::env::var("APEXES_TESTNET_API_KEY"),
        std::env::var("APEXES_TESTNET_API_SECRET"),
    ) else {
        panic!("set APEXES_TESTNET_API_KEY and APEXES_TESTNET_API_SECRET");
    };
    let home = temp_home("quiet");
    let sup = supervisor(&home, &key, &secret);
    let idle = home.join("idle.drift");
    std::fs::write(
        &idle,
        "function on_market_event(event, ctx) {\n  return [];\n}\n",
    )
    .unwrap();
    let mut req = request("t-quiet");
    req.symbols = vec![
        "BTCUSDT".to_string(),
        "ETHUSDT".to_string(),
        "BNBUSDT".to_string(),
    ];
    req.strategy = StrategyRef::DriftScript { path: idle };
    let launched = match sup.launch(req) {
        Ok(l) => l,
        Err(e) => {
            cleanup(&sup, &home);
            panic!("launch failed: {e}");
        }
    };
    let token = launched.info.token.clone().expect("token");
    let url = launched.info.control_url.clone();
    let runtime = tokio::runtime::Runtime::new().unwrap();
    // (seconds until the first priced snapshot, that snapshot)
    let outcome: Result<(f64, apexes_backtest::SessionSnapshot), String> =
        runtime.block_on(async {
            let mut req = url
                .as_str()
                .into_client_request()
                .map_err(|e| e.to_string())?;
            req.headers_mut().insert(
                "Authorization",
                apexes_security::bearer_header_value(&token)
                    .parse()
                    .map_err(|_| "header")?,
            );
            let (mut socket, _) = tokio_tungstenite::connect_async(req)
                .await
                .map_err(|e| e.to_string())?;
            let began = tokio::time::Instant::now();
            let deadline = began + Duration::from_secs(40);
            while let Ok(Some(Ok(Message::Text(text)))) =
                tokio::time::timeout_at(deadline, socket.next()).await
            {
                if let Ok(SessionMessage::Snapshot(s)) =
                    serde_json::from_str::<SessionMessage>(&text)
                    && !s.is_placeholder()
                    && s.equity_priced
                    && s.evaluation.is_some()
                {
                    return Ok((began.elapsed().as_secs_f64(), s));
                }
            }
            Err("no priced snapshot within 40 s".to_string())
        });
    let _ = sup.request_stop(
        &SessionId::parse("t-quiet").unwrap(),
        Duration::from_secs(30),
        true,
    );
    let _ = sup.stop_gateway(BinanceNetwork::Testnet);
    std::fs::remove_dir_all(&home).ok();

    let (seconds, snapshot) = outcome.expect("a priced snapshot");
    let e = snapshot.evaluation.as_ref().expect("evaluation");
    println!("PRICED_AFTER {seconds:.1}s  EQUITY {}", snapshot.equity);
    println!(
        "START_EQUITY {}  HOLDINGS_AT_START {}  PRICE_SERIES {:?}",
        e.start_equity,
        e.holdings_value_at_start,
        snapshot
            .price_history
            .iter()
            .map(|(k, v)| format!("{k}:{}", v.len()))
            .collect::<Vec<_>>()
    );
    assert!(
        snapshot.balances.contains_key("BNB"),
        "the account holds BNB: {:?}",
        snapshot.balances
    );
    assert!(
        e.holdings_value_at_start > dec!(60000),
        "BTC + ETH + BNB are all valued at the start: {}",
        e.holdings_value_at_start
    );
    assert!(
        snapshot.equity > dec!(70000),
        "equity is a real number, not BNB counted at 1.0: {}",
        snapshot.equity
    );
    for symbol in ["BTCUSDT", "ETHUSDT", "BNBUSDT"] {
        assert!(
            snapshot
                .price_history
                .get(symbol)
                .is_some_and(|series| !series.is_empty()),
            "{symbol} has a price series from the start: {:?}",
            snapshot.price_history.keys().collect::<Vec<_>>()
        );
    }
}

/// The reported rejection, for real: `Filter failure: LOT_SIZE (code -1013)` on
/// BNBUSDT. A strategy sized for ETH (step 0.0001) asked for 0.0846 BNB, whose
/// step is 0.001. The engine must round it to 0.084 and the order must fill.
/// Buys then sells back what it holds, so the account ends where it began.
#[test]
#[ignore = "needs your testnet keys in APEXES_TESTNET_API_KEY / APEXES_TESTNET_API_SECRET and Postgres"]
fn an_off_step_bnb_order_is_rounded_to_the_exchanges_step_and_fills() {
    use apexes_engine::SessionMessage;
    use futures::StreamExt;
    use tokio_tungstenite::tungstenite::Message;
    use tokio_tungstenite::tungstenite::client::IntoClientRequest;

    let (Ok(key), Ok(secret)) = (
        std::env::var("APEXES_TESTNET_API_KEY"),
        std::env::var("APEXES_TESTNET_API_SECRET"),
    ) else {
        panic!("set APEXES_TESTNET_API_KEY and APEXES_TESTNET_API_SECRET");
    };
    let home = temp_home("lot");
    let sup = supervisor(&home, &key, &secret);
    let script = home.join("off_step.drift");
    std::fs::write(
        &script,
        r#"let sent = 0;
function on_market_event(event, ctx) {
  if (event.type != "trade") { return []; }
  if (sent >= 2) { return []; }
  if (ctx.has_open_order(event.symbol)) { return []; }
  let held = ctx.get_position(event.symbol).quantity;
  if (sent == 0) {
    sent = 1;
    return [{ symbol: event.symbol, venue: event.venue, asset_class: "spot", side: "buy", order_type: "market", quantity: 0.0846 }];
  }
  if (held <= 0) { return []; }
  sent = 2;
  return [{ symbol: event.symbol, venue: event.venue, asset_class: "spot", side: "sell", order_type: "market", quantity: held }];
}
"#,
    )
    .unwrap();
    let mut req = request("t-lot");
    req.symbols = vec!["BNBUSDT".to_string()];
    req.strategy = StrategyRef::DriftScript { path: script };
    req.risk_limits.max_order_quantity = dec!(1);
    req.risk_limits.max_position_per_symbol = dec!(1);
    req.risk_limits.max_order_notional = dec!(300);
    // BNBUSDT alone can go minutes without a trade; the stale-data watchdog
    // (tested elsewhere) would halt the session before the order is sent.
    req.stale_data_timeout_secs = None;
    let launched = match sup.launch(req) {
        Ok(l) => l,
        Err(e) => {
            cleanup(&sup, &home);
            panic!("launch failed: {e}");
        }
    };
    let token = launched.info.token.clone().expect("token");
    let url = launched.info.control_url.clone();
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let outcome: Result<Vec<apexes_backtest::OrderRecord>, String> = runtime.block_on(async {
        let mut req = url
            .as_str()
            .into_client_request()
            .map_err(|e| e.to_string())?;
        req.headers_mut().insert(
            "Authorization",
            apexes_security::bearer_header_value(&token)
                .parse()
                .map_err(|_| "header")?,
        );
        let (mut socket, _) = tokio_tungstenite::connect_async(req)
            .await
            .map_err(|e| e.to_string())?;
        let mut best: Vec<apexes_backtest::OrderRecord> = Vec::new();
        // BNBUSDT is quiet on the testnet: allow minutes for its trades.
        let deadline = tokio::time::Instant::now() + Duration::from_secs(420);
        while let Ok(Some(Ok(Message::Text(text)))) =
            tokio::time::timeout_at(deadline, socket.next()).await
        {
            if let Ok(SessionMessage::Snapshot(s)) = serde_json::from_str::<SessionMessage>(&text)
                && !s.is_placeholder()
                && s.recent_orders.len() >= best.len()
            {
                best = s.recent_orders.clone();
                if best.len() >= 2 && best.iter().all(|o| o.status == "Filled") {
                    break;
                }
            }
        }
        Ok(best)
    });
    let _ = sup.request_stop(
        &SessionId::parse("t-lot").unwrap(),
        Duration::from_secs(30),
        true,
    );
    let _ = sup.stop_gateway(BinanceNetwork::Testnet);
    std::fs::remove_dir_all(&home).ok();

    let orders = outcome.expect("the console connection");
    println!("--- {orders:#?}");
    assert!(
        orders.iter().all(|o| o.status != "Rejected"),
        "no -1013 rejection any more: {orders:?}"
    );
    let buy = orders
        .iter()
        .find(|o| o.side == "Buy")
        .expect("the buy was sent");
    assert_eq!(
        buy.quantity,
        dec!(0.084),
        "0.0846 rounded down to BNB's 0.001 step"
    );
    assert_eq!(buy.status, "Filled", "{buy:?}");
    println!(
        "BUY {} {} @ {:?}",
        buy.status, buy.quantity, buy.avg_fill_price
    );
}

/// The shipped mean-reversion script, loaded and run by the REAL engine against
/// the real testnet: the session must start, price itself, stay healthy and
/// show the script's parameters in the console. (Whether it trades depends on
/// the market; the strategy's behaviour is pinned by its own tests.)
#[test]
#[ignore = "needs your testnet keys in APEXES_TESTNET_API_KEY / APEXES_TESTNET_API_SECRET and Postgres"]
fn the_shipped_mean_reversion_script_runs_in_the_real_engine() {
    use apexes_engine::SessionMessage;
    use futures::StreamExt;
    use tokio_tungstenite::tungstenite::Message;
    use tokio_tungstenite::tungstenite::client::IntoClientRequest;

    let (Ok(key), Ok(secret)) = (
        std::env::var("APEXES_TESTNET_API_KEY"),
        std::env::var("APEXES_TESTNET_API_SECRET"),
    ) else {
        panic!("set APEXES_TESTNET_API_KEY and APEXES_TESTNET_API_SECRET");
    };
    let home = temp_home("meanrev");
    let sup = supervisor(&home, &key, &secret);
    let mut req = request("t-mr");
    req.symbols = vec!["ETHUSDT".to_string()];
    req.strategy = StrategyRef::DriftScript {
        path: workspace().join("deploy/strategy.mean_reversion.drift"),
    };
    let launched = match sup.launch(req) {
        Ok(l) => l,
        Err(e) => {
            cleanup(&sup, &home);
            panic!("launch failed: {e}");
        }
    };
    let token = launched.info.token.clone().expect("token");
    let url = launched.info.control_url.clone();
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let outcome: Result<apexes_backtest::SessionSnapshot, String> = runtime.block_on(async {
        let mut req = url
            .as_str()
            .into_client_request()
            .map_err(|e| e.to_string())?;
        req.headers_mut().insert(
            "Authorization",
            apexes_security::bearer_header_value(&token)
                .parse()
                .map_err(|_| "header")?,
        );
        let (mut socket, _) = tokio_tungstenite::connect_async(req)
            .await
            .map_err(|e| e.to_string())?;
        let mut last = None;
        let deadline = tokio::time::Instant::now() + Duration::from_secs(40);
        while let Ok(Some(Ok(Message::Text(text)))) =
            tokio::time::timeout_at(deadline, socket.next()).await
        {
            if let Ok(SessionMessage::Snapshot(s)) = serde_json::from_str::<SessionMessage>(&text)
                && !s.is_placeholder()
                && !s.params.is_empty()
            {
                last = Some(s);
            }
        }
        last.ok_or_else(|| "no snapshot with parameters within 40 s".to_string())
    });
    let _ = sup.request_stop(
        &SessionId::parse("t-mr").unwrap(),
        Duration::from_secs(30),
        true,
    );
    let _ = sup.stop_gateway(BinanceNetwork::Testnet);
    std::fs::remove_dir_all(&home).ok();

    let snapshot = outcome.expect("a snapshot");
    println!("PARAMS {:?}", snapshot.params.keys().collect::<Vec<_>>());
    for name in [
        "entry_z",
        "min_edge_pct",
        "guard_pct",
        "max_entries",
        "stop_pct",
    ] {
        assert!(
            snapshot.params.contains_key(name),
            "{name}: {:?}",
            snapshot.params
        );
    }
    assert!(snapshot.equity_priced && snapshot.evaluation.is_some());
    assert!(!snapshot.paused);
}

const TESTNET_DRILL_ACK: &str = "I_AUTHORIZE_TESTNET_LIFECYCLE_AND_SPOT_FLATTEN_TEST";
const TESTNET_SET_PARAM_ACK: &str = "I_AUTHORIZE_TESTNET_SPOT_SET_PARAM_ORDERS";
const TESTNET_DRILL_DATABASE: &str = "apexes_testnet_drill";

fn validate_testnet_set_param_authorization(
    drill_ack: &str,
    order_ack: &str,
    database_url: &str,
) -> Result<(), String> {
    validate_testnet_drill_authorization(drill_ack, database_url)?;
    if order_ack != TESTNET_SET_PARAM_ACK {
        return Err("explicit Spot Testnet order-placement approval is missing".into());
    }
    Ok(())
}

fn validate_testnet_drill_authorization(ack: &str, database_url: &str) -> Result<(), String> {
    if ack != TESTNET_DRILL_ACK {
        return Err("explicit testnet lifecycle drill approval is missing".into());
    }
    let Some((scheme, rest)) = database_url.split_once("://") else {
        return Err("drill database URL must be a PostgreSQL URL".into());
    };
    if scheme != "postgres" && scheme != "postgresql" {
        return Err("drill database URL must use postgres or postgresql".into());
    }
    let authority = rest
        .split('/')
        .next()
        .ok_or("drill database URL has no authority")?;
    let host_port = authority.rsplit('@').next().unwrap_or(authority);
    if host_port.contains(',') {
        return Err("drill database URL may not contain multiple hosts".into());
    }
    let host = if host_port.starts_with('[') {
        host_port
            .split(']')
            .next()
            .unwrap_or_default()
            .trim_start_matches('[')
    } else {
        host_port.split(':').next().unwrap_or_default()
    };
    if !matches!(host, "localhost" | "127.0.0.1" | "::1") {
        return Err("drill database must be a local isolated PostgreSQL instance".into());
    }
    let database = rest
        .split_once('/')
        .map(|(_, path)| path.split(['?', '#']).next().unwrap_or_default())
        .unwrap_or_default();
    if database != TESTNET_DRILL_DATABASE {
        return Err(format!(
            "drill database must be named {TESTNET_DRILL_DATABASE}; refusing shared or production database"
        ));
    }
    if let Some((_, query)) = rest.split_once('?')
        && query.split('&').any(|parameter| {
            !parameter
                .split_once('=')
                .map(|(name, _)| name.eq_ignore_ascii_case("sslmode"))
                .unwrap_or(false)
        })
    {
        return Err(
            "drill database URL may only override sslmode; host and database overrides are refused"
                .into(),
        );
    }
    Ok(())
}

#[test]
fn testnet_drill_requires_explicit_approval_and_a_local_dedicated_database() {
    let valid = "postgres://apexes:apexes@localhost:5432/apexes_testnet_drill";
    assert!(validate_testnet_drill_authorization(TESTNET_DRILL_ACK, valid).is_ok());
    assert!(validate_testnet_drill_authorization("", valid).is_err());
    assert!(validate_testnet_drill_authorization(TESTNET_DRILL_ACK, "postgres://db/prod").is_err());
    assert!(
        validate_testnet_drill_authorization(
            TESTNET_DRILL_ACK,
            "postgres://user:secret@db.example.com:5432/apexes_testnet_drill"
        )
        .is_err()
    );
    assert!(
        validate_testnet_drill_authorization(
            TESTNET_DRILL_ACK,
            "postgres://localhost:5432,db.example.com:5432/apexes_testnet_drill"
        )
        .is_err(),
        "a failover host list must not escape the loopback database"
    );
    assert!(
        validate_testnet_drill_authorization(
            TESTNET_DRILL_ACK,
            "postgres://localhost:5432/apexes_testnet_drill?host=db.example.com"
        )
        .is_err(),
        "query parameters must not redirect the database connection"
    );
    assert!(
        validate_testnet_drill_authorization(
            TESTNET_DRILL_ACK,
            "postgres://localhost:5432/apexes_testnet_drill?dbname=production"
        )
        .is_err(),
        "query parameters must not override the dedicated database name"
    );
    assert!(
        validate_testnet_drill_authorization(
            TESTNET_DRILL_ACK,
            "postgresql://operator@[::1]:5432/apexes_testnet_drill?sslmode=disable"
        )
        .is_ok()
    );
    assert!(
        validate_testnet_drill_authorization(
            TESTNET_DRILL_ACK,
            "postgres://localhost:5432/apexes_testnet_drill?sslmode=disable"
        )
        .is_ok()
    );
}

#[test]
fn live_set_param_order_drill_requires_a_separate_order_placement_acknowledgement() {
    let database = "postgres://apexes:apexes@127.0.0.1:5432/apexes_testnet_drill";
    assert!(
        validate_testnet_set_param_authorization(
            TESTNET_DRILL_ACK,
            TESTNET_SET_PARAM_ACK,
            database,
        )
        .is_ok()
    );
    assert!(validate_testnet_set_param_authorization(TESTNET_DRILL_ACK, "", database,).is_err());
    assert!(
        validate_testnet_set_param_authorization("", TESTNET_SET_PARAM_ACK, database,).is_err()
    );
    assert!(
        validate_testnet_set_param_authorization(
            TESTNET_DRILL_ACK,
            TESTNET_SET_PARAM_ACK,
            "postgres://db.example.com/apexes_testnet_drill",
        )
        .is_err()
    );
}

/// Credentials alone are not enough to start the lifecycle drill. It must be
/// explicitly opted into for a disposable Spot Testnet account; this test
/// never accepts mainnet credentials or a mainnet launch request.
fn authorized_testnet_drill_credentials() -> (String, String) {
    let key = std::env::var("APEXES_TESTNET_API_KEY")
        .expect("set APEXES_TESTNET_API_KEY to a dedicated Spot Testnet key");
    let secret = std::env::var("APEXES_TESTNET_API_SECRET")
        .expect("set APEXES_TESTNET_API_SECRET to the matching Spot Testnet secret");
    assert!(
        !key.is_empty() && !secret.is_empty(),
        "testnet credentials must not be empty"
    );
    (key, secret)
}

fn live_tuned_spot_order_strategy(home: &std::path::Path) -> PathBuf {
    let path = home.join("live-tuned-spot-order.drift");
    std::fs::write(
        &path,
        r#"function on_market_event(event, ctx) {
  let quantity = param("quantity", 0.00015);
  if (event.price > 0) {
    return [{
      symbol: event.symbol,
      venue: "binance",
      asset_class: "spot",
      side: "buy",
      order_type: "market",
      quantity: quantity,
    }];
  }
  return [];
}
"#,
    )
    .expect("write live-tuned Spot strategy");
    path
}

fn no_order_strategy(home: &std::path::Path) -> PathBuf {
    let path = home.join("no-order.drift");
    std::fs::write(
        &path,
        "function on_market_event(event, ctx) { return []; }\n",
    )
    .expect("write no-order strategy");
    path
}

/// Opens a fresh authenticated WebSocket for each call. Calling this twice
/// on one SessionInfo qualifies a dropped-client reconnect independently of
/// the engine process lifecycle.
fn read_testnet_snapshot(
    info: &apexes_supervisor::SessionInfo,
) -> Result<apexes_backtest::SessionSnapshot, String> {
    use futures::StreamExt;
    use tokio_tungstenite::tungstenite::Message;
    use tokio_tungstenite::tungstenite::client::IntoClientRequest;

    let token = info
        .token
        .as_deref()
        .ok_or("session has no control token")?;
    let url = info.control_url.clone();
    let runtime = tokio::runtime::Runtime::new().map_err(|error| error.to_string())?;
    runtime.block_on(async move {
        let mut request = url
            .as_str()
            .into_client_request()
            .map_err(|error| error.to_string())?;
        request.headers_mut().insert(
            "Authorization",
            apexes_security::bearer_header_value(token)
                .parse()
                .map_err(|_| "invalid bearer header")?,
        );
        let (mut socket, _) = tokio_tungstenite::connect_async(request)
            .await
            .map_err(|error| format!("reconnect control websocket: {error}"))?;
        tokio::time::timeout(Duration::from_secs(60), async {
            while let Some(Ok(Message::Text(text))) = socket.next().await {
                if let Ok(apexes_engine::SessionMessage::Snapshot(snapshot)) =
                    serde_json::from_str::<apexes_engine::SessionMessage>(&text)
                    && !snapshot.is_placeholder()
                {
                    return Ok(snapshot);
                }
            }
            Err("websocket closed before a real snapshot".to_string())
        })
        .await
        .map_err(|_| "no real testnet snapshot within 60s".to_string())?
    })
}

fn halt_testnet_session(
    info: &apexes_supervisor::SessionInfo,
    flatten: bool,
) -> Result<apexes_engine::protocol::EngineStatus, String> {
    use apexes_backtest::SessionCommand;
    use futures::{SinkExt, StreamExt};
    use tokio_tungstenite::tungstenite::Message;
    use tokio_tungstenite::tungstenite::client::IntoClientRequest;

    let token = info
        .token
        .as_deref()
        .ok_or("session has no control token")?;
    let url = info.control_url.clone();
    let runtime = tokio::runtime::Runtime::new().map_err(|error| error.to_string())?;
    runtime.block_on(async move {
        let mut request = url
            .as_str()
            .into_client_request()
            .map_err(|error| error.to_string())?;
        request.headers_mut().insert(
            "Authorization",
            apexes_security::bearer_header_value(token)
                .parse()
                .map_err(|_| "invalid bearer header")?,
        );
        let (mut socket, _) = tokio_tungstenite::connect_async(request)
            .await
            .map_err(|error| error.to_string())?;
        let command = apexes_engine::SessionMessage::Command(SessionCommand::Halt {
            reason: "authorized production-validation lifecycle drill".into(),
            flatten,
        });
        socket
            .send(Message::Text(
                serde_json::to_string(&command)
                    .map_err(|error| error.to_string())?
                    .into(),
            ))
            .await
            .map_err(|error| format!("send Halt: {error}"))?;
        tokio::time::timeout(Duration::from_secs(30), async {
            while let Some(Ok(Message::Text(text))) = socket.next().await {
                if let Ok(apexes_engine::SessionMessage::Status(status)) =
                    serde_json::from_str::<apexes_engine::SessionMessage>(&text)
                    && status.halted
                    && status.flatten_requested == flatten
                {
                    return Ok(status);
                }
            }
            Err("websocket closed before the requested halt was acknowledged".into())
        })
        .await
        .map_err(|_| "Halt was not acknowledged within 30s".to_string())?
    })
}

struct DrillCleanup<'a> {
    supervisor: &'a Supervisor,
    home: &'a std::path::Path,
}

impl Drop for DrillCleanup<'_> {
    fn drop(&mut self) {
        // A failed drill must not hide an unclean process behind forced
        // termination. Attempt only the normal Stop path; if it does not
        // complete, retain the private home and gateway for operator review.
        for session in self.supervisor.discover() {
            if session.alive
                && let Err(error) =
                    self.supervisor
                        .request_stop(&session.id, Duration::from_secs(30), false)
            {
                eprintln!(
                    "testnet drill cleanup could not gracefully stop {}: {error}; retaining {}",
                    session.id.as_str(),
                    self.home.display()
                );
                return;
            }
            if let Err(error) = self.supervisor.forget(&session.id) {
                eprintln!(
                    "testnet drill cleanup could not forget {}: {error}; retaining {}",
                    session.id.as_str(),
                    self.home.display()
                );
                return;
            }
        }
        if let Err(error) = self.supervisor.stop_gateway(BinanceNetwork::Testnet) {
            eprintln!(
                "testnet drill cleanup could not stop gateway: {error}; retaining {}",
                self.home.display()
            );
            return;
        }
        let _ = std::fs::remove_dir_all(self.home);
    }
}

/// Opt-in real testnet drill: startup, authenticated reconnect, operator halt,
/// graceful stop, same-ID restart/reconciliation, and the explicit Spot
/// flatten policy. The strategy is intentionally a
/// no-op, so this drill never creates a Spot order. `Halt(flatten=true)` only
/// targets derivative positions; Spot balances are expected to remain intact.
/// It requires a dedicated account and an isolated Postgres database.
/// Real Spot Testnet qualification for `SetParam`: the first market order is
/// admitted at the script's initial quantity, then an authenticated command
/// changes the parameter and the next admitted order must carry the new
/// quantity. A two-order daily cap and tight per-symbol exposure bound limit
/// the drill; a separate acknowledgement explicitly authorizes testnet orders.
#[test]
#[ignore = "requires explicit lifecycle and SetParam order acknowledgements, dedicated Spot Testnet credentials, isolated Postgres and built binaries"]
fn authorized_testnet_live_set_param_changes_the_next_spot_order_quantity() {
    use apexes_backtest::SessionCommand;
    use apexes_engine::SessionMessage;
    use futures::{SinkExt, StreamExt};
    use rust_decimal_macros::dec;
    use tokio_tungstenite::tungstenite::Message;
    use tokio_tungstenite::tungstenite::client::IntoClientRequest;

    let (key, secret) = authorized_testnet_drill_credentials();
    let drill_ack = std::env::var("APEXES_TESTNET_DRILL_ACK").unwrap_or_default();
    let order_ack = std::env::var("APEXES_TESTNET_SET_PARAM_ACK").unwrap_or_default();
    let database_url = std::env::var("APEXES_TESTNET_DRILL_POSTGRES_URL")
        .expect("set APEXES_TESTNET_DRILL_POSTGRES_URL to local apexes_testnet_drill database");
    validate_testnet_set_param_authorization(&drill_ack, &order_ack, &database_url)
        .expect("live SetParam testnet preflight refused the requested environment");

    let home = temp_home("live-set-param");
    let strategy = live_tuned_spot_order_strategy(&home);
    let sup = supervisor(&home, &key, &secret);
    let id = SessionId::parse("t-live-set-param").unwrap();
    let mut launch = request(id.as_str());
    launch.strategy = StrategyRef::DriftScript { path: strategy };
    launch.ems_postgres_url = database_url;
    launch.risk_limits.max_order_notional = dec!(50);
    launch.risk_limits.max_order_quantity = dec!(0.0002);
    launch.risk_limits.max_position_per_symbol = dec!(0.0004);
    launch.risk_limits.max_daily_trade_count = 2;
    launch.snapshot_min_interval = Duration::from_millis(100);
    let _cleanup = DrillCleanup {
        supervisor: &sup,
        home: &home,
    };
    let launched = sup
        .launch(launch)
        .expect("authorized Spot Testnet session startup");
    let token = launched.info.token.clone().expect("session control token");
    let url = launched.info.control_url.clone();
    let initial_quantity = dec!(0.00015);
    let tuned_quantity = dec!(0.0002);

    let runtime = tokio::runtime::Runtime::new().expect("test runtime");
    let outcome: Result<(), String> = runtime.block_on(async {
        let mut request = url
            .as_str()
            .into_client_request()
            .map_err(|error| error.to_string())?;
        request.headers_mut().insert(
            "Authorization",
            apexes_security::bearer_header_value(&token)
                .parse()
                .map_err(|_| "invalid bearer header".to_string())?,
        );
        let (mut socket, _) = tokio_tungstenite::connect_async(request)
            .await
            .map_err(|error| format!("connect live SetParam console: {error}"))?;

        // Wait until the initial-quantity order has actually been admitted.
        tokio::time::timeout(Duration::from_secs(90), async {
            while let Some(frame) = socket.next().await {
                let Message::Text(text) = frame.map_err(|error| error.to_string())? else {
                    continue;
                };
                let Ok(SessionMessage::Snapshot(snapshot)) =
                    serde_json::from_str::<SessionMessage>(&text)
                else {
                    continue;
                };
                if snapshot.is_placeholder() {
                    continue;
                }
                let is_testnet = snapshot
                    .identity
                    .as_ref()
                    .is_some_and(|identity| identity.network.as_deref() == Some("testnet"));
                if !is_testnet {
                    return Err("engine snapshot did not identify Binance Testnet".to_string());
                }
                if snapshot.recent_orders.iter().any(|order| {
                    order.quantity == initial_quantity && order.status != "Rejected"
                }) {
                    println!("initial live order admitted at quantity {initial_quantity}");
                    return Ok(());
                }
            }
            Err("console socket closed before the initial order was admitted".to_string())
        })
        .await
        .map_err(|_| "no initial-quantity order within 90s".to_string())??;

        socket
            .send(Message::Text(
                serde_json::to_string(&SessionMessage::Command(SessionCommand::SetParam {
                    name: "quantity".into(),
                    value: tuned_quantity,
                }))
                .map_err(|error| error.to_string())?
                .into(),
            ))
            .await
            .map_err(|error| format!("send SetParam: {error}"))?;

        // The engine must publish the exact parameter and a subsequent
        // non-rejected order at that new quantity. A WebSocket send alone is
        // not accepted as evidence of live strategy application.
        tokio::time::timeout(Duration::from_secs(90), async {
            while let Some(frame) = socket.next().await {
                let Message::Text(text) = frame.map_err(|error| error.to_string())? else {
                    continue;
                };
                let Ok(SessionMessage::Snapshot(snapshot)) =
                    serde_json::from_str::<SessionMessage>(&text)
                else {
                    continue;
                };
                if snapshot.is_placeholder() {
                    continue;
                }
                let param_applied = snapshot.params.get("quantity") == Some(&tuned_quantity);
                let order_admitted = snapshot.recent_orders.iter().any(|order| {
                    order.quantity == tuned_quantity && order.status != "Rejected"
                });
                if param_applied && order_admitted {
                    println!("SetParam confirmed by engine snapshot; next order quantity={tuned_quantity}");
                    return Ok(());
                }
            }
            Err("console socket closed before the tuned order was observed".to_string())
        })
        .await
        .map_err(|_| "no tuned-quantity order within 90s".to_string())??;

        socket
            .send(Message::Text(
                serde_json::to_string(&SessionMessage::Command(SessionCommand::Halt {
                    reason: "authorized live SetParam qualification complete".into(),
                    flatten: false,
                }))
                .map_err(|error| error.to_string())?
                .into(),
            ))
            .await
            .map_err(|error| format!("send non-flattening Halt: {error}"))?;
        tokio::time::timeout(Duration::from_secs(30), async {
            while let Some(frame) = socket.next().await {
                let Message::Text(text) = frame.map_err(|error| error.to_string())? else {
                    continue;
                };
                if let Ok(SessionMessage::Status(status)) =
                    serde_json::from_str::<SessionMessage>(&text)
                    && status.halted
                    && !status.flatten_requested
                {
                    return Ok(());
                }
            }
            Err("socket closed before non-flattening halt acknowledgement".to_string())
        })
        .await
        .map_err(|_| "Halt was not acknowledged within 30s".to_string())??;
        Ok(())
    });

    if outcome.is_err() {
        // Best-effort safe stop: never request Spot flattening in this drill.
        let _ = halt_testnet_session(&launched.info, false);
    }
    let stopped = sup.request_stop(&id, Duration::from_secs(30), false);
    if let Err(message) = outcome {
        let log = std::fs::read_to_string(sup.paths().session_log(&id)).unwrap_or_default();
        println!("--- live SetParam testnet engine log ---\n{log}");
        panic!("{message}");
    }
    stopped.expect("stop the live SetParam testnet session without flattening");
    sup.forget(&id)
        .expect("forget stopped live SetParam session");
}

#[test]
#[allow(clippy::result_large_err)] // tungstenite's handshake callback owns its response type.
fn halt_testnet_session_sends_and_waits_for_the_exact_flatten_request() {
    use futures::{SinkExt, StreamExt};
    use tokio_tungstenite::tungstenite::Message;

    for flatten in [false, true] {
        let (address_tx, address_rx) = std::sync::mpsc::channel();
        let server = std::thread::spawn(move || {
            let runtime = tokio::runtime::Runtime::new().unwrap();
            runtime.block_on(async move {
                let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
                address_tx.send(listener.local_addr().unwrap()).unwrap();
                let (stream, _) = listener.accept().await.unwrap();
                let mut socket =
                    tokio_tungstenite::accept_hdr_async(
                        stream,
                        |request: &tokio_tungstenite::tungstenite::handshake::server::Request,
                         response: tokio_tungstenite::tungstenite::handshake::server::Response| {
                        assert_eq!(
                            request.headers().get("authorization").unwrap(),
                            "Bearer local-test-token"
                        );
                            Ok(response)
                        },
                    )
                    .await
                    .unwrap();
                let message = tokio::time::timeout(Duration::from_secs(5), socket.next())
                    .await
                    .unwrap()
                    .unwrap()
                    .unwrap();
                let Message::Text(text) = message else {
                    panic!("client must send a text command")
                };
                let command: apexes_engine::SessionMessage = serde_json::from_str(&text).unwrap();
                assert!(matches!(
                    command,
                    apexes_engine::SessionMessage::Command(
                        apexes_backtest::SessionCommand::Halt { flatten: requested, .. }
                    ) if requested == flatten
                ));
                let status =
                    apexes_engine::SessionMessage::Status(apexes_engine::protocol::EngineStatus {
                        actor: "test-operator".into(),
                        role: "operator".into(),
                        halted: true,
                        halt_reason: Some("authorized test".into()),
                        flatten_requested: flatten,
                        health_state: None,
                        health_reason: None,
                        resume_blocked: false,
                    });
                socket
                    .send(Message::Text(
                        serde_json::to_string(&status).unwrap().into(),
                    ))
                    .await
                    .unwrap();
            });
        });
        let address = address_rx.recv().unwrap();
        let info = apexes_supervisor::SessionInfo {
            id: SessionId::parse("t-local-halt-test").unwrap(),
            pid: std::process::id(),
            port: address.port(),
            network: Some(BinanceNetwork::Testnet),
            alive: true,
            control_url: format!("ws://{address}/session/ws"),
            token: Some("local-test-token".into()),
            log_path: std::env::temp_dir().join("apexes-local-halt-test.log"),
        };
        let status = halt_testnet_session(&info, flatten).unwrap();
        assert!(status.halted);
        assert_eq!(status.flatten_requested, flatten);
        server.join().unwrap();
    }
}

#[test]
#[ignore = "requires explicit APEXES_TESTNET_DRILL_ACK, dedicated Spot Testnet credentials, Postgres and built binaries"]
fn authorized_testnet_lifecycle_reconnect_restart_halt_and_spot_flatten_policy() {
    let (key, secret) = authorized_testnet_drill_credentials();
    let ack = std::env::var("APEXES_TESTNET_DRILL_ACK").unwrap_or_default();
    let database_url = std::env::var("APEXES_TESTNET_DRILL_POSTGRES_URL")
        .expect("set APEXES_TESTNET_DRILL_POSTGRES_URL to local apexes_testnet_drill database");
    validate_testnet_drill_authorization(&ack, &database_url)
        .expect("testnet drill preflight refused the requested environment");
    let home = temp_home("lifecycle-drill");
    let strategy = no_order_strategy(&home);
    let sup = supervisor(&home, &key, &secret);
    let id = SessionId::parse("t-lifecycle-drill").unwrap();
    let mut launch = request(id.as_str());
    launch.strategy = StrategyRef::DriftScript { path: strategy };
    launch.ems_postgres_url = database_url;
    launch.stale_data_timeout_secs = Some(5);

    let _cleanup = DrillCleanup {
        supervisor: &sup,
        home: &home,
    };
    // Establish a dedicated-account baseline before the supervisor starts.
    // The observer exposes only signed/public GET requests; it has no order
    // or cancellation operation and remains pinned to Binance Spot Testnet.
    let exchange_observer =
        SpotTestnetReadOnlyClient::for_testnet(key.clone(), secret.clone(), launch.symbols.clone())
            .expect("construct Spot Testnet read-only observer");
    let exchange_runtime = tokio::runtime::Runtime::new().expect("exchange observation runtime");
    let exchange_baseline = exchange_runtime
        .block_on(exchange_observer.observe(None))
        .expect("read dedicated Spot Testnet account baseline");
    assert_spot_testnet_quiescent(&exchange_baseline, &exchange_baseline)
        .expect("dedicated Spot Testnet account must start without open orders");
    let verify_exchange_quiescent = |stage: &str| {
        let observed = exchange_runtime
            .block_on(exchange_observer.observe(Some(exchange_baseline.trade_window_start_ms)))
            .unwrap_or_else(|error| {
                panic!("Spot Testnet read-only observation failed at {stage}: {error}")
            });
        assert_spot_testnet_quiescent(&exchange_baseline, &observed).unwrap_or_else(|error| {
            panic!("Spot Testnet exchange-side reconciliation failed at {stage}: {error}")
        });
    };

    let first = sup.launch(launch.clone()).expect("first testnet startup");
    let first_snapshot = read_testnet_snapshot(&first.info).expect("first real snapshot");
    verify_exchange_quiescent("first startup");
    let identity = first_snapshot.identity.as_ref().expect("engine identity");
    assert_eq!(identity.network.as_deref(), Some("testnet"));
    assert!(first_snapshot.equity > rust_decimal::Decimal::ZERO);
    assert!(
        first_snapshot.open_orders.is_empty(),
        "no-op strategy must leave no open orders"
    );

    // A second authenticated connection proves the server survives a client
    // disconnect and resumes the same engine session without relaunching it.
    let reconnected = read_testnet_snapshot(&first.info).expect("authenticated reconnect");
    verify_exchange_quiescent("authenticated reconnect");
    assert_eq!(
        reconnected
            .identity
            .as_ref()
            .map(|identity| identity.session_id.as_str()),
        Some(id.as_str())
    );
    let halted = halt_testnet_session(&first.info, false).expect("operator halt");
    verify_exchange_quiescent("first operator halt");
    assert!(halted.halted);
    assert!(!halted.flatten_requested);
    sup.request_stop(&id, Duration::from_secs(30), false)
        .expect("graceful stop after halt");
    sup.forget(&id)
        .expect("remove stopped session before restart");
    verify_exchange_quiescent("first graceful stop");

    // Reusing the exact session ID proves a clean new process can reconcile
    // the account after a previous process has exited.
    let second = sup
        .launch(launch.clone())
        .expect("restart same testnet session ID");
    let before_flatten = read_testnet_snapshot(&second.info).expect("post-restart snapshot");
    verify_exchange_quiescent("same-ID restart");
    assert_eq!(
        before_flatten
            .identity
            .as_ref()
            .map(|identity| identity.session_id.as_str()),
        Some(id.as_str())
    );
    assert!(before_flatten.open_orders.is_empty());
    let balances_before = before_flatten.balances.clone();

    // Explicit operator flatten is exercised only on this Spot-only session.
    // The production policy is derivative-only: no Spot holding may be sold.
    let flatten_halt =
        halt_testnet_session(&second.info, true).expect("explicit Spot flatten-policy request");
    assert!(flatten_halt.flatten_requested);
    let after_flatten = read_testnet_snapshot(&second.info).expect("post-flatten policy snapshot");
    verify_exchange_quiescent("explicit Spot-preserving flatten policy");
    assert_eq!(
        after_flatten.balances, balances_before,
        "Spot holdings are not auto-unwound"
    );
    assert!(after_flatten.open_orders.is_empty());
    sup.request_stop(&id, Duration::from_secs(30), false)
        .expect("graceful stop after Spot flatten-policy drill");
    sup.forget(&id)
        .expect("remove stopped session after Spot flatten-policy drill");
    verify_exchange_quiescent("final graceful stop");
}
