//! Explicit, isolated fresh paper session. No engine control server,
//! account credentials, real execution, or managed recovery authority.
use apexes_backtest::{
    cost_model::{CostModel, FlatFeeSchedule},
    observation_receipt::ObservationReceipt,
    timer_observations::CapturedPendingTimers,
};
use apexes_core::{
    AssetClass, Instrument, MarketType, Venue, binance_network::BinanceNetwork, registry::Registry,
};
use apexes_engine::{GatewayMarketDataProvider, evidence_input::read_bounded_regular};
use apexes_paper::{LatencyModel, PaperTradingConfig, run_paper_trading_with_timer_capture};
use apexes_strategy::{Strategy, drift_dsl::DriftScriptStrategy};
use clap::Parser;
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, HashMap},
    fs,
    io::{self, Write},
    path::{Path, PathBuf},
    time::Duration,
};
use tokio::sync::oneshot;

const TOKEN: &str = "APEXES_PAPER_TIMER_GATEWAY_TOKEN";
const CONFIRM: &str = "run-fresh-paper-timers";

#[derive(Parser)]
#[command(about = "Explicit fresh simulated timer session; never real execution")]
struct Cli {
    #[arg(long)]
    config: PathBuf,
    #[arg(long)]
    config_sha256: String,
    #[arg(long)]
    source: PathBuf,
    #[arg(long)]
    source_sha256: String,
    #[arg(long)]
    output_dir: PathBuf,
    #[arg(long)]
    confirm: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Config {
    version: u32,
    gateway_url: String,
    network: BinanceNetwork,
    instruments: Vec<Instrument>,
    initial_balances: HashMap<String, Decimal>,
    maker_bps: Decimal,
    taker_bps: Decimal,
    duration_secs: u64,
    max_event_age_secs: u64,
}

fn invalid(reason: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, reason)
}

fn digest(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

fn pinned(path: &Path, pin: &str, limit: usize) -> io::Result<Vec<u8>> {
    let bytes = read_bounded_regular(path, limit)?;
    if digest(&bytes) != pin {
        return Err(invalid("selected file digest mismatch"));
    }
    Ok(bytes)
}

impl Config {
    fn scope(&self) -> Vec<(Venue, String)> {
        self.instruments
            .iter()
            .map(|i| (i.venue, i.symbol.clone()))
            .collect()
    }

    fn validate(&self) -> io::Result<()> {
        let url =
            url::Url::parse(&self.gateway_url).map_err(|_| invalid("gateway endpoint invalid"))?;
        if self.version != 1
            || self.network != BinanceNetwork::Testnet
            || url.scheme() != "ws"
            || !matches!(url.host_str(), Some("127.0.0.1" | "[::1]"))
            || url.port().is_none()
            || url.path() != "/market"
            || !url.username().is_empty()
            || url.password().is_some()
            || url.query().is_some()
            || url.fragment().is_some()
            || !(1..=3600).contains(&self.duration_secs)
            || !(1..=300).contains(&self.max_event_age_secs)
            || self.instruments.is_empty()
            || self.instruments.len() > 16
            || self.initial_balances.is_empty()
            || self.initial_balances.len() > 64
            || self.initial_balances.values().any(|v| *v < Decimal::ZERO)
            || [self.maker_bps, self.taker_bps]
                .iter()
                .any(|v| *v < Decimal::ZERO || *v > Decimal::from(100))
        {
            return Err(invalid("unsupported paper timer configuration"));
        }
        for instrument in &self.instruments {
            if instrument.venue != Venue::Binance
                || instrument.market_type != MarketType::Crypto
                || instrument.asset_class != AssetClass::Spot
                || instrument.tick_size <= Decimal::ZERO
                || instrument.lot_size <= Decimal::ZERO
                || instrument.multiplier != Decimal::ONE
                || instrument.base_currency == instrument.quote_currency
                || instrument
                    .base_currency
                    .as_deref()
                    .is_none_or(|s| !currency(s))
                || instrument
                    .quote_currency
                    .as_deref()
                    .is_none_or(|s| !currency(s))
                || !currency(&instrument.symbol)
                || instrument.symbol
                    != format!(
                        "{}{}",
                        instrument.base_currency.as_deref().unwrap_or_default(),
                        instrument.quote_currency.as_deref().unwrap_or_default()
                    )
            {
                return Err(invalid("invalid selected Spot instrument"));
            }
        }
        if self.initial_balances.keys().any(|s| !currency(s)) {
            return Err(invalid("invalid paper balance currency"));
        }
        ObservationReceipt::validate_scope(&self.scope()).map_err(io::Error::other)
    }

    fn into_paper(self) -> PaperTradingConfig {
        PaperTradingConfig {
            instruments: self.instruments,
            initial_balances: self.initial_balances,
            cost_model: CostModel {
                fee_schedule: Box::new(FlatFeeSchedule {
                    maker_bps: self.maker_bps,
                    taker_bps: self.taker_bps,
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
}

fn currency(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 32
        && s.bytes()
            .all(|c| c.is_ascii_uppercase() || c.is_ascii_digit())
}

const OUTPUT_FILES: [&str; 4] = [
    "pending.json",
    "receipt.json",
    "scope.json",
    "manifest.json",
];

fn preflight(path: &Path) -> io::Result<PathBuf> {
    let path = fs::canonicalize(path)?;
    if !path.is_dir() {
        return Err(invalid("existing private output directory required"));
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        let m = fs::metadata(&path)?;
        if m.uid() != rustix::process::geteuid().as_raw() || m.mode() & 0o077 != 0 {
            return Err(invalid("existing private output directory required"));
        }
    }
    for name in OUTPUT_FILES {
        match fs::symlink_metadata(path.join(name)) {
            Err(e) if e.kind() == io::ErrorKind::NotFound => (),
            Err(e) => return Err(e),
            Ok(_) => return Err(invalid("output already exists")),
        }
    }
    Ok(path)
}

fn retain(path: &Path, bytes: &[u8]) -> io::Result<()> {
    let mut options = fs::OpenOptions::new();
    options.create_new(true).write(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let mut file = options.open(path)?;
    file.write_all(bytes)?;
    file.sync_all()?;
    fs::File::open(
        path.parent()
            .ok_or_else(|| invalid("missing output parent"))?,
    )?
    .sync_all()
}

#[derive(Serialize)]
struct Manifest {
    version: u32,
    kind: &'static str,
    network: BinanceNetwork,
    config_sha256: String,
    source_sha256: String,
    receipt_sha256: String,
    files: BTreeMap<&'static str, String>,
    real_execution: bool,
    recovery_authorized: bool,
    upstream_coverage_attested: bool,
}

fn finish(
    output: &Path,
    capture: &CapturedPendingTimers,
    scope: &[(Venue, String)],
    config_pin: String,
    source_pin: String,
) -> io::Result<Manifest> {
    let capture_bytes = capture.encode_durable(scope).map_err(io::Error::other)?;
    let receipt_bytes = serde_json::to_vec(&capture.receipt).map_err(io::Error::other)?;
    let scope_bytes = serde_json::to_vec(scope).map_err(io::Error::other)?;
    let mut files = BTreeMap::new();
    for (name, bytes) in [
        ("pending.json", capture_bytes),
        ("receipt.json", receipt_bytes),
        ("scope.json", scope_bytes),
    ] {
        retain(&output.join(name), &bytes)?;
        files.insert(name, digest(&bytes));
    }
    let manifest = Manifest {
        version: 1,
        kind: "fresh_paper_timer_capture",
        network: BinanceNetwork::Testnet,
        config_sha256: config_pin,
        source_sha256: source_pin,
        receipt_sha256: capture.receipt.sha256.clone(),
        files,
        real_execution: false,
        recovery_authorized: false,
        upstream_coverage_attested: false,
    };
    retain(
        &output.join("manifest.json"),
        &serde_json::to_vec(&manifest).map_err(io::Error::other)?,
    )?;
    Ok(manifest)
}

fn run(cli: Cli, token: Option<String>) -> io::Result<Manifest> {
    if cli.confirm != CONFIRM {
        return Err(invalid("explicit fresh paper confirmation required"));
    }
    let config: Config =
        serde_json::from_slice(&pinned(&cli.config, &cli.config_sha256, 128 * 1024)?)
            .map_err(io::Error::other)?;
    config.validate()?;
    let source = String::from_utf8(pinned(&cli.source, &cli.source_sha256, 1024 * 1024)?)
        .map_err(io::Error::other)?;
    let output = preflight(&cli.output_dir)?;
    let token = token.ok_or_else(|| invalid("dedicated gateway token required"))?;
    if token.is_empty() || token.len() > 512 || !token.bytes().all(|b| b.is_ascii_graphic()) {
        return Err(invalid("invalid gateway token"));
    }
    let runtime = tokio::runtime::Runtime::new()?;
    let _entered = runtime.enter();
    let strategy = DriftScriptStrategy::from_verified_source(&source, &cli.source_sha256)
        .map_err(io::Error::other)?;
    if strategy.timer_capacity().is_none() {
        return Err(invalid("explicit timer-enabled Drift strategy required"));
    }
    let gateway = GatewayMarketDataProvider::new(&config.gateway_url)
        .with_expected_network(config.network)
        .with_token(Some(token));
    let stream = futures::executor::block_on(gateway.subscribe_terminal(
        &config.instruments,
        Duration::from_secs(config.max_event_age_secs),
    ))
    .map_err(io::Error::other)?;
    let scope = config.scope();
    let duration = Duration::from_secs(config.duration_secs);
    let (stop, stop_rx) = oneshot::channel();
    let driver = runtime.spawn(async move {
        tokio::time::sleep(duration).await;
        let _ = stop.send(());
    });
    let result = futures::executor::block_on(run_paper_trading_with_timer_capture(
        config.into_paper(),
        &Registry::new(),
        stream,
        strategy,
        stop_rx,
    ));
    driver.abort();
    let (_report, capture) = result.map_err(io::Error::other)?;
    finish(
        &output,
        &capture,
        &scope,
        cli.config_sha256,
        cli.source_sha256,
    )
}

fn main() -> std::process::ExitCode {
    match run(Cli::parse(), std::env::var(TOKEN).ok()) {
        Ok(manifest) => {
            println!(
                "{}",
                serde_json::to_string(&manifest).expect("manifest serializable")
            );
            std::process::ExitCode::SUCCESS
        }
        Err(_) => {
            eprintln!(
                "Fresh paper timer session refused; inspect selected inputs, gateway and output state"
            );
            std::process::ExitCode::FAILURE
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use apexes_backtest::timer_observations::PendingTimerReceipt;
    use apexes_core::{Bar, BarInterval, MarketEvent};
    use chrono::{TimeDelta, Utc};
    use futures::{SinkExt, StreamExt};
    use serde_json::{Value, json};
    use std::net::TcpListener;
    use std::thread;
    use tokio_tungstenite::{
        accept_hdr_async,
        tungstenite::{
            Message,
            handshake::server::{Request, Response},
        },
    };

    const FIXTURE_TOKEN: &str = "disposable-paper-fixture-token";
    const SOURCE: &str = r#"
let apexes_timer_capacity = 2;
let awake = false;
function on_timer_start(ctx) { return [{name:"wake",after_ms:25}]; }
function on_timer(observation, ctx) { awake = true; return []; }
function on_market_event(event, ctx) { return []; }
function on_timer_market(event, ctx) {
  if (awake) { return [{name:"bar-seen",after_ms:120000}]; }
  return [];
}
"#;
    fn config_json(port: u16) -> Value {
        json!({
            "version": 1, "network":"testnet",
            "gateway_url":format!("ws://127.0.0.1:{port}/market"),
            "instruments":[{"symbol":"BTCUSDT","market_type":"Crypto","venue":"Binance","asset_class":"Spot",
                "base_currency":"BTC","quote_currency":"USDT","tick_size":"0.01",
                "lot_size":"0.0001","multiplier":"1"}],
            "initial_balances":{"USDT":"10000"}, "maker_bps":"1", "taker_bps":"2",
            "duration_secs":1, "max_event_age_secs":5
        })
    }
    struct Fixture {
        temp: tempfile::TempDir,
        config: PathBuf,
        source: PathBuf,
        output: PathBuf,
    }
    impl Fixture {
        fn new(port: u16) -> Self {
            let temp = tempfile::tempdir().unwrap();
            let config = temp.path().join("config.json");
            let source = temp.path().join("source.drift");
            let output = temp.path().join("output");
            fs::create_dir(&output).unwrap();
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                fs::set_permissions(&output, fs::Permissions::from_mode(0o700)).unwrap();
            }
            fs::write(&config, serde_json::to_vec(&config_json(port)).unwrap()).unwrap();
            fs::write(&source, SOURCE).unwrap();
            Self {
                temp,
                config,
                source,
                output,
            }
        }
        fn cli(&self) -> Cli {
            Cli {
                config: self.config.clone(),
                source: self.source.clone(),
                config_sha256: digest(&fs::read(&self.config).unwrap()),
                source_sha256: digest(&fs::read(&self.source).unwrap()),
                output_dir: self.output.clone(),
                confirm: CONFIRM.into(),
            }
        }
        fn empty(&self) {
            assert_eq!(fs::read_dir(&self.output).unwrap().count(), 0);
            assert!(self.temp.path().exists());
        }
    }
    enum Reply {
        QuietBar,
        QuietOnly,
        StaleBar,
        InvalidBar,
        DuplicateBar,
        ForeignProduct,
        Malformed,
        Disconnect,
        DuplicateNetwork,
        WrongNetwork,
        MissingNetwork,
    }
    fn closed_bar(symbol: &str, stale: bool) -> MarketEvent {
        // The actual gateway emits exact UTC-aligned buckets. A one-second
        // fixture fits the deliberately narrow five-second freshness budget
        // regardless of where the test runs within a minute.
        let close = chrono::DateTime::from_timestamp(Utc::now().timestamp(), 0).unwrap()
            - if stale {
                TimeDelta::minutes(2)
            } else {
                TimeDelta::zero()
            };
        MarketEvent::Bar(Bar {
            symbol: symbol.into(),
            venue: Venue::Binance,
            open: Decimal::from(42),
            high: Decimal::from(43),
            low: Decimal::from(41),
            close: Decimal::from(42),
            volume: Decimal::ONE,
            interval: BarInterval::OneSecond,
            open_time: close - TimeDelta::seconds(1),
            close_time: close,
        })
    }
    // A real isolated TCP/WebSocket peer; no exchange or production service.
    fn serve(reply: Reply) -> (u16, thread::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        listener.set_nonblocking(true).unwrap();
        let thread = thread::spawn(move || {
            let rt = tokio::runtime::Runtime::new().unwrap();
            rt.block_on(async {
                let listener = tokio::net::TcpListener::from_std(listener).unwrap();
                let (tcp, _) = tokio::time::timeout(Duration::from_secs(3), listener.accept())
                    .await
                    .unwrap()
                    .unwrap();
                #[allow(clippy::result_large_err)]
                let callback = |request: &Request, mut response: Response| {
                    assert_eq!(request.uri().path(), "/market");
                    assert_eq!(
                        request.headers()["Authorization"],
                        format!("Bearer {FIXTURE_TOKEN}")
                    );
                    match reply {
                        Reply::MissingNetwork => (),
                        Reply::WrongNetwork => {
                            response
                                .headers_mut()
                                .append("x-apexes-network", "mainnet".parse().unwrap());
                        }
                        Reply::DuplicateNetwork => {
                            response
                                .headers_mut()
                                .append("x-apexes-network", "testnet".parse().unwrap());
                            response
                                .headers_mut()
                                .append("x-apexes-network", "mainnet".parse().unwrap());
                        }
                        _ => {
                            response
                                .headers_mut()
                                .append("x-apexes-network", "testnet".parse().unwrap());
                        }
                    }
                    Ok(response)
                };
                let mut socket = accept_hdr_async(tcp, callback).await.unwrap();
                match reply {
                    Reply::MissingNetwork | Reply::WrongNetwork | Reply::DuplicateNetwork => return,
                    Reply::Disconnect => {
                        socket.close(None).await.unwrap();
                        return;
                    }
                    _ => (),
                }
                tokio::time::sleep(Duration::from_millis(200)).await;
                match reply {
                    Reply::QuietBar => {
                        // An unrelated symbol on a shared gateway is ignored.
                        for event in [closed_bar("ETHUSDT", false), closed_bar("BTCUSDT", false)] {
                            socket
                                .send(Message::Text(serde_json::to_string(&event).unwrap().into()))
                                .await
                                .unwrap();
                        }
                    }
                    Reply::StaleBar => {
                        socket
                            .send(Message::Text(
                                serde_json::to_string(&closed_bar("BTCUSDT", true))
                                    .unwrap()
                                    .into(),
                            ))
                            .await
                            .unwrap();
                    }
                    Reply::InvalidBar => {
                        let MarketEvent::Bar(mut bar) = closed_bar("BTCUSDT", false) else {
                            unreachable!()
                        };
                        bar.close_time -= TimeDelta::milliseconds(1);
                        socket
                            .send(Message::Text(
                                serde_json::to_string(&MarketEvent::Bar(bar))
                                    .unwrap()
                                    .into(),
                            ))
                            .await
                            .unwrap();
                    }
                    Reply::DuplicateBar => {
                        let event = closed_bar("BTCUSDT", false);
                        for _ in 0..2 {
                            socket
                                .send(Message::Text(serde_json::to_string(&event).unwrap().into()))
                                .await
                                .unwrap();
                        }
                    }
                    Reply::ForeignProduct => {
                        let event = MarketEvent::MarkPrice(apexes_core::MarkPriceUpdate {
                            symbol: "BTCUSDT".into(),
                            venue: Venue::Binance,
                            mark_price: Decimal::ONE,
                            timestamp: Utc::now(),
                            funding: None,
                        });
                        socket
                            .send(Message::Text(serde_json::to_string(&event).unwrap().into()))
                            .await
                            .unwrap();
                    }
                    Reply::Malformed => socket
                        .send(Message::Text("invalid JSON".into()))
                        .await
                        .unwrap(),
                    Reply::QuietOnly => (),
                    _ => unreachable!(),
                }
                // Retain the source connection until the acknowledged stop
                // or terminal refusal. No fixed wait is needed on success.
                let _ = tokio::time::timeout(Duration::from_secs(4), async {
                    while let Some(Ok(msg)) = socket.next().await {
                        if msg.is_close() {
                            break;
                        }
                        if msg.is_ping() {
                            let _ = socket.flush().await;
                        }
                    }
                })
                .await;
            });
        });
        (port, thread)
    }
    #[test]
    fn actual_websocket_quiet_wake_then_closed_bar_retains_exact_evidence() {
        let (port, peer) = serve(Reply::QuietBar);
        let fixture = Fixture::new(port);
        let manifest = run(fixture.cli(), Some(FIXTURE_TOKEN.into())).unwrap();
        peer.join().unwrap();
        assert!(
            !manifest.real_execution
                && !manifest.recovery_authorized
                && !manifest.upstream_coverage_attested
        );
        for (name, sha) in &manifest.files {
            assert_eq!(&digest(&fs::read(fixture.output.join(name)).unwrap()), sha);
        }
        let receipt: PendingTimerReceipt =
            serde_json::from_slice(&fs::read(fixture.output.join("receipt.json")).unwrap())
                .unwrap();
        let scope: Vec<(Venue, String)> =
            serde_json::from_slice(&fs::read(fixture.output.join("scope.json")).unwrap()).unwrap();
        let capture = CapturedPendingTimers::decode_verified(
            &fs::read(fixture.output.join("pending.json")).unwrap(),
            &receipt,
            &scope,
        )
        .unwrap();
        assert_eq!(capture.receipt.sha256, manifest.receipt_sha256);
        assert_eq!(capture.capture.turns.len(), 2);
        assert!(capture.capture.turns[0].market.is_none());
        assert_eq!(capture.capture.turns[0].due[0].id.get(), 1);
        assert!(
            matches!(&capture.capture.turns[1].market, Some(MarketEvent::Bar(bar)) if bar.symbol == "BTCUSDT")
        );
        assert_eq!(capture.pending.last_id, 2);
        assert_eq!(capture.pending.pending[0].id.get(), 2);
        assert!(run(fixture.cli(), Some(FIXTURE_TOKEN.into())).is_err());
    }
    #[test]
    fn completely_quiet_source_does_not_require_invented_market_turn() {
        let (port, peer) = serve(Reply::QuietOnly);
        let fixture = Fixture::new(port);
        let manifest = run(fixture.cli(), Some(FIXTURE_TOKEN.into())).unwrap();
        peer.join().unwrap();
        let receipt =
            serde_json::from_slice(&fs::read(fixture.output.join("receipt.json")).unwrap())
                .unwrap();
        let scope = serde_json::from_slice::<Vec<(Venue, String)>>(
            &fs::read(fixture.output.join("scope.json")).unwrap(),
        )
        .unwrap();
        let capture = CapturedPendingTimers::decode_verified(
            &fs::read(fixture.output.join("pending.json")).unwrap(),
            &receipt,
            &scope,
        )
        .unwrap();
        assert_eq!(capture.receipt.sha256, manifest.receipt_sha256);
        assert_eq!(capture.capture.turns.len(), 1);
        assert!(capture.capture.turns[0].market.is_none());
        assert!(capture.pending.pending.is_empty());
    }
    #[test]
    fn terminal_wire_and_network_failures_publish_nothing() {
        for reply in [
            Reply::StaleBar,
            Reply::InvalidBar,
            Reply::DuplicateBar,
            Reply::ForeignProduct,
            Reply::Malformed,
            Reply::Disconnect,
            Reply::WrongNetwork,
            Reply::MissingNetwork,
            Reply::DuplicateNetwork,
        ] {
            let (port, peer) = serve(reply);
            let fixture = Fixture::new(port);
            assert!(run(fixture.cli(), Some(FIXTURE_TOKEN.into())).is_err());
            peer.join().unwrap();
            fixture.empty();
        }
    }
    #[test]
    fn configuration_pins_and_explicit_admission_refuse_before_connect() {
        let fixture = Fixture::new(1);
        let mut cli = fixture.cli();
        cli.source_sha256 = "a".repeat(64);
        assert!(run(cli, Some(FIXTURE_TOKEN.into())).is_err());
        let mut cli = fixture.cli();
        cli.config_sha256 = "b".repeat(64);
        assert!(run(cli, Some(FIXTURE_TOKEN.into())).is_err());
        let mut cli = fixture.cli();
        cli.confirm = "launch".into();
        assert!(run(cli, Some(FIXTURE_TOKEN.into())).is_err());
        assert!(run(fixture.cli(), None).is_err());
        for url in [
            "ws://localhost:1234/market",
            "ws://example.invalid:1234/market",
            "ws://127.0.0.1:1234/market?x=1",
            "wss://127.0.0.1:1234/market",
        ] {
            let mut config = config_json(1);
            config["gateway_url"] = json!(url);
            assert!(
                serde_json::from_value::<Config>(config)
                    .unwrap()
                    .validate()
                    .is_err()
            );
        }
        let mut config = config_json(1);
        config["network"] = json!("mainnet");
        assert!(
            serde_json::from_value::<Config>(config)
                .unwrap()
                .validate()
                .is_err()
        );
        fixture.empty();
    }
}
