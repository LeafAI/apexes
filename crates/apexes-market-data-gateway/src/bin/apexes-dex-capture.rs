//! 1.1.2: explicitly configured, bounded DEX capture companion process.
//! The Binance gateway's WebSocket and legacy storage paths are unchanged.
use apexes_core::ChainBlockHeader;
use apexes_market_data_chain::{
    EthRpcConfig, EthRpcProvider, FinalizedTradeJournal, JournalPollingConfig, V2TradePoller,
    V3TradeConfig, V3TradePoller, archive_finalized_dex,
};
use apexes_storage::FinalizedDexStore;
use clap::Parser;
use serde::Deserialize;
use std::{
    fs::{File, OpenOptions},
    io::Read,
    path::{Path, PathBuf},
    process::ExitCode,
    time::Duration,
};

const MAX_CONFIG_BYTES: u64 = 64 * 1024;

#[derive(Parser)]
#[command(about = "Bounded finalized Ethereum DEX capture to a journal and ClickHouse")]
struct Cli {
    /// JSON configuration; the RPC and ClickHouse URLs are supplied by environment.
    #[arg(long)]
    config: PathBuf,
}

#[derive(Deserialize, Clone, Copy)]
#[serde(rename_all = "lowercase")]
enum Protocol {
    V2,
    V3,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Config {
    protocol: Protocol,
    trade: V3TradeConfig,
    initial_anchor: ChainBlockHeader,
    journal_dir: PathBuf,
    rounds: u16,
    blocks_per_poll: u64,
    max_consecutive_retries: u8,
    poll_delay_ms: u64,
}

impl Config {
    fn load(path: &Path) -> Result<Self, String> {
        let mut data = Vec::new();
        File::open(path)
            .map_err(|_| "cannot open DEX capture config")?
            .take(MAX_CONFIG_BYTES + 1)
            .read_to_end(&mut data)
            .map_err(|_| "cannot read DEX capture config")?;
        if data.len() as u64 > MAX_CONFIG_BYTES {
            return Err("DEX capture config exceeds byte bound".into());
        }
        let config: Self =
            serde_json::from_slice(&data).map_err(|_| "invalid DEX capture config JSON")?;
        config.validate()?;
        Ok(config)
    }

    fn validate(&self) -> Result<(), String> {
        let hash = |s: &str| {
            s.strip_prefix("0x").is_some_and(|v| {
                v.len() == 64
                    && v.bytes()
                        .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
            })
        };
        if !hash(&self.initial_anchor.block_hash)
            || !hash(&self.initial_anchor.parent_hash)
            || self.initial_anchor.timestamp.timestamp_subsec_nanos() != 0
            || self.initial_anchor.timestamp.timestamp() < 0
            || !(1..=1024).contains(&self.rounds)
            || !(1..=8).contains(&self.blocks_per_poll)
            || self.max_consecutive_retries > 8
            || !(1..=60_000).contains(&self.poll_delay_ms)
            || !self.journal_dir.is_absolute()
        {
            return Err("invalid DEX capture anchor, directory or budget".into());
        }
        Ok(())
    }

    fn polling(&self) -> JournalPollingConfig {
        JournalPollingConfig {
            max_blocks: self.blocks_per_poll,
            max_cycles: 1,
            max_consecutive_retries: self.max_consecutive_retries,
            idle_delay: Duration::from_millis(self.poll_delay_ms),
            initial_backoff: Duration::from_secs(1),
            max_backoff: Duration::from_secs(30),
        }
    }
}

fn endpoint(value: &str) -> Result<String, String> {
    let parsed = reqwest::Url::parse(value).map_err(|_| "invalid DEX capture endpoint")?;
    if !matches!(parsed.scheme(), "http" | "https")
        || parsed.host().is_none()
        || parsed.fragment().is_some()
    {
        return Err("invalid DEX capture endpoint".into());
    }
    Ok(value.into())
}

fn lock_directory(path: &Path) -> Result<File, String> {
    if !cfg!(unix) || !path.is_dir() {
        return Err("DEX capture requires an existing exclusive Unix directory".into());
    }
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(path.join(".capture.lock"))
        .map_err(|_| "cannot open DEX capture lock")?;
    file.try_lock()
        .map_err(|_| "DEX capture journal is locked or locking failed")?;
    Ok(file)
}

enum Poller {
    V2(V2TradePoller),
    V3(V3TradePoller),
}

impl Poller {
    fn new(config: &Config, rpc_url: String) -> Result<Self, String> {
        let rpc = EthRpcProvider::new(EthRpcConfig {
            http_url: rpc_url,
            ws_url: String::new(), // This command uses finalized HTTP reads only.
        });
        match config.protocol {
            Protocol::V2 => V2TradePoller::new(rpc, config.trade.clone()).map(Self::V2),
            Protocol::V3 => V3TradePoller::new(rpc, config.trade.clone()).map(Self::V3),
        }
    }

    fn open(&self, config: &Config) -> Result<FinalizedTradeJournal, String> {
        match self {
            Self::V2(p) => p.open_journal(&config.journal_dir, config.initial_anchor.clone()),
            Self::V3(p) => p.open_journal(&config.journal_dir, config.initial_anchor.clone()),
        }
    }

    async fn poll(
        &self,
        journal: &mut FinalizedTradeJournal,
        budget: JournalPollingConfig,
    ) -> Result<(), String> {
        match self {
            Self::V2(p) => p.run_journal(journal, budget).await,
            Self::V3(p) => p.run_journal(journal, budget).await,
        }
    }
}

async fn export_pending(
    journal: &mut FinalizedTradeJournal,
    store: &FinalizedDexStore,
    offset: &mut usize,
) -> Result<(), String> {
    // The journal retains at most 1024 batches. Each call verifies up to 16.
    for _ in 0..=64 {
        let next = archive_finalized_dex(journal, store, *offset, 16).await?;
        if next == *offset {
            return Ok(());
        }
        *offset = next;
    }
    Err("DEX archive exceeded journal bound".into())
}

async fn capture(config: Config, rpc_url: String, clickhouse_url: String) -> Result<(), String> {
    config.validate()?;
    let poller = Poller::new(&config, endpoint(&rpc_url)?)?;
    let clickhouse_url = endpoint(&clickhouse_url)?;
    let _lock = lock_directory(&config.journal_dir)?;
    let mut journal = poller.open(&config)?;
    let store = tokio::time::timeout(
        Duration::from_secs(60),
        FinalizedDexStore::new(&clickhouse_url),
    )
    .await
    .map_err(|_| "DEX archive initialization timed out")?
    .map_err(|_| "DEX archive initialization failed")?;
    let mut offset = 0;
    export_pending(&mut journal, &store, &mut offset).await?;
    for round in 0..config.rounds {
        poller.poll(&mut journal, config.polling()).await?;
        export_pending(&mut journal, &store, &mut offset).await?;
        tracing::info!(
            round = round + 1,
            block = journal.anchor().block_number,
            archived_batches = offset,
            "DEX capture round verified"
        );
        if round + 1 < config.rounds {
            tokio::time::sleep(Duration::from_millis(config.poll_delay_ms)).await;
        }
    }
    Ok(())
}

fn run(cli: Cli) -> Result<(), String> {
    let config = Config::load(&cli.config)?;
    let rpc = std::env::var("APEXES_DEX_RPC_URL").map_err(|_| "APEXES_DEX_RPC_URL is required")?;
    let store = std::env::var("APEXES_DEX_CLICKHOUSE_URL")
        .map_err(|_| "APEXES_DEX_CLICKHOUSE_URL is required")?;
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .map_err(|_| "cannot initialize DEX capture runtime")?
        .block_on(capture(config, rpc, store))
}

fn main() -> ExitCode {
    apexes_telemetry::init_tracing();
    match run(Cli::parse()) {
        Ok(()) => ExitCode::SUCCESS,
        Err(reason) => {
            tracing::error!(
                reason,
                "DEX capture stopped; inspect journal and reconcile archive before restart"
            );
            ExitCode::FAILURE
        }
    }
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use apexes_market_data_chain::{
        FinalizedV2EventBatch, V2_SWAP_EVENT_TOPIC0, V3BaseToken, V3Token,
    };
    use chrono::{DateTime, Utc};
    use serde_json::{Value, json};
    use std::{
        fs,
        sync::atomic::{AtomicUsize, Ordering},
    };
    use wiremock::{
        Mock, MockServer, ResponseTemplate,
        matchers::{body_json, method},
    };

    struct Directory(PathBuf);
    impl Directory {
        fn new() -> Self {
            static NEXT: AtomicUsize = AtomicUsize::new(0);
            let path = std::env::temp_dir().join(format!(
                "apexes-dex-capture-{}-{}",
                std::process::id(),
                NEXT.fetch_add(1, Ordering::Relaxed)
            ));
            fs::create_dir(&path).unwrap();
            Self(path)
        }
    }
    impl Drop for Directory {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    fn fixture() -> Value {
        serde_json::from_str(include_str!(
            "../../../apexes-market-data-chain/tests/fixtures/uniswap-v2-finalized-swap.json"
        ))
        .unwrap()
    }

    fn header(v: &Value) -> ChainBlockHeader {
        let number = |key: &str| {
            u64::from_str_radix(v[key].as_str().unwrap().strip_prefix("0x").unwrap(), 16).unwrap()
        };
        ChainBlockHeader {
            block_number: number("number"),
            block_hash: v["hash"].as_str().unwrap().into(),
            parent_hash: v["parentHash"].as_str().unwrap().into(),
            timestamp: DateTime::<Utc>::from_timestamp(
                i64::try_from(number("timestamp")).unwrap(),
                0,
            )
            .unwrap(),
        }
    }

    fn config(dir: &Directory, v: &Value) -> Config {
        let token = |t: &Value| V3Token {
            address: t["address"].as_str().unwrap().into(),
            decimals: u8::try_from(t["decimals"].as_u64().unwrap()).unwrap(),
        };
        Config {
            protocol: Protocol::V2,
            trade: V3TradeConfig {
                symbol: format!(
                    "WETH-USDC-capture-{}-{}",
                    std::process::id(),
                    Utc::now().timestamp_nanos_opt().unwrap()
                ),
                pool_address: v["log"]["address"].as_str().unwrap().into(),
                base: token(&v["token1"]),
                quote: token(&v["token0"]),
                base_token: V3BaseToken::Token1,
            },
            initial_anchor: header(&v["parent"]),
            journal_dir: dir.0.clone(),
            rounds: 1,
            blocks_per_poll: 1,
            max_consecutive_retries: 1,
            poll_delay_ms: 1,
        }
    }

    async fn rpc(server: &MockServer, name: &str, params: Value, result: Value) {
        Mock::given(method("POST"))
            .and(body_json(
                json!({"jsonrpc":"2.0","id":1,"method":name,"params":params}),
            ))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_json(json!({"jsonrpc":"2.0","id":1,"result":result})),
            )
            .expect(1)
            .mount(server)
            .await;
    }

    async fn qualify_history_route(
        store: &FinalizedDexStore,
        source: &str,
        batch: &FinalizedV2EventBatch,
    ) {
        use apexes_market_data_gateway::{Gateway, build_app_for_network, dex_history::DexHistory};
        use apexes_message_bus::test_support::MockMarketDataProvider;
        use apexes_security::{AuditLog, BearerToken};
        use reqwest::{Client, StatusCode};
        use std::sync::Arc;
        const TOKEN: &str = "private-dex-history-test-token";
        let dir = Directory::new();
        let audit_path = dir.0.join("audit.jsonl");
        let history = DexHistory::load(store, source, 1).await.unwrap();
        assert!(DexHistory::load(store, source, 2).await.is_err());
        let gateway = Arc::new(Gateway::new(Box::new(MockMarketDataProvider::new()), 8));
        let token = Arc::new(BearerToken::new(TOKEN));
        let app = build_app_for_network(
            gateway,
            None,
            vec![],
            Some(token.clone()),
            Some("testnet".into()),
        )
        .merge(history.router(token, Arc::new(AuditLog::open(&audit_path).unwrap())));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let task = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let client = Client::new();
        let url = format!("{base}/dex/finalized/0");
        for request in [
            client.get(&url),
            client.get(&url).bearer_auth("wrong-token"),
        ] {
            assert_eq!(
                request.send().await.unwrap().status(),
                StatusCode::UNAUTHORIZED
            );
        }
        let reply = client.get(&url).bearer_auth(TOKEN).send().await.unwrap();
        assert_eq!(reply.status(), StatusCode::OK);
        assert!(reply.headers().get("x-apexes-network").is_none());
        assert_eq!(reply.headers()["cache-control"], "no-store");
        let body: Value = reply.json().await.unwrap();
        assert_eq!(body["source_id"], source);
        assert_eq!(body["batch_index"], 0);
        assert_eq!(body["batch_count"], 1);
        assert_eq!(
            serde_json::from_value::<FinalizedV2EventBatch>(body["batch"].clone()).unwrap(),
            *batch
        );
        assert_eq!(
            client
                .get(format!("{base}/dex/finalized/1"))
                .bearer_auth(TOKEN)
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::NOT_FOUND
        );
        assert_eq!(
            client
                .get(format!("{base}/healthz"))
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::OK
        );
        let audit = fs::read_to_string(audit_path).unwrap();
        assert!(!audit.contains(TOKEN));
        assert_eq!(audit.lines().count(), 4);
        assert!(audit.contains("dex-history-shared"));
        task.abort();
    }

    async fn qualify_live_route(
        store: &FinalizedDexStore,
        url: &str,
        source: &str,
        batch: &FinalizedV2EventBatch,
    ) {
        use apexes_market_data_gateway::dex_live::DexLive;
        use apexes_security::{AuditLog, BearerToken};
        use apexes_storage::FinalizedDexBatchRecord;
        use futures::StreamExt;
        use std::sync::Arc;
        use tokio_tungstenite::{
            connect_async,
            tungstenite::{Message, client::IntoClientRequest},
        };
        const TOKEN: &str = "private-dex-live-test-token";
        let dir = Directory::new();
        let (live, initial) =
            DexLive::start(FinalizedDexStore::open_existing(url), source.into(), 1, 100)
                .await
                .unwrap();
        assert_eq!(initial, vec![batch.clone()]);
        let app = live.router(
            Arc::new(BearerToken::new(TOKEN)),
            Arc::new(AuditLog::open(&dir.0.join("audit.jsonl")).unwrap()),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("ws://{}/dex/live", listener.local_addr().unwrap());
        let task = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let request = |from: usize| {
            let mut request = format!("{base}?from={from}").into_client_request().unwrap();
            request
                .headers_mut()
                .insert("authorization", format!("Bearer {TOKEN}").parse().unwrap());
            request
        };
        assert!(connect_async(format!("{base}?from=0")).await.is_err());
        assert!(connect_async(request(2)).await.is_err());
        let (mut first, handshake) = connect_async(request(0)).await.unwrap();
        assert!(handshake.headers().get("x-apexes-network").is_none());
        let first_frame = tokio::time::timeout(Duration::from_secs(5), first.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        let value: Value = serde_json::from_str(first_frame.to_text().unwrap()).unwrap();
        assert_eq!(value["source_id"], source);
        assert_eq!(value["batch_index"], 0);
        assert_eq!(
            serde_json::from_value::<FinalizedV2EventBatch>(value["batch"].clone()).unwrap(),
            *batch
        );
        let (mut resumed, _) = connect_async(request(1)).await.unwrap();
        assert!(
            tokio::time::timeout(Duration::from_millis(250), resumed.next())
                .await
                .is_err()
        );
        // Synthetic empty successor, after the retained public fixture. It
        // exercises archive following, not a claim about the real next block.
        let anchor = batch.next_anchor().clone();
        let next = ChainBlockHeader {
            block_number: anchor.block_number + 1,
            parent_hash: anchor.block_hash.clone(),
            block_hash: format!("0x{}", "a".repeat(64)),
            timestamp: anchor.timestamp + chrono::Duration::seconds(12),
        };
        let successor = FinalizedV2EventBatch {
            anchor,
            finalized_tip: next.clone(),
            headers: vec![next],
            events: vec![],
        };
        let record = FinalizedDexBatchRecord {
            source_id: source.into(),
            batch_index: 1,
            batch_json: serde_json::to_string(&successor).unwrap(),
        };
        store.publish(&record).await.unwrap();
        for socket in [&mut first, &mut resumed] {
            let frame = tokio::time::timeout(Duration::from_secs(5), socket.next())
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            let value: Value = serde_json::from_str(frame.to_text().unwrap()).unwrap();
            assert_eq!(value["batch_index"], 1);
            assert_eq!(
                serde_json::from_value::<FinalizedV2EventBatch>(value["batch"].clone()).unwrap(),
                successor
            );
        }
        // A malformed next record stops all readers before forwarding it.
        store
            .publish(&FinalizedDexBatchRecord {
                source_id: source.into(),
                batch_index: 2,
                batch_json: "{}".into(),
            })
            .await
            .unwrap();
        for socket in [&mut first, &mut resumed] {
            let frame = tokio::time::timeout(Duration::from_secs(5), socket.next())
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            assert!(matches!(frame, Message::Close(Some(_))));
        }
        assert!(connect_async(request(2)).await.is_err());
        task.abort();
    }

    async fn one_batch(server: &MockServer, v: &Value) {
        let h = &v["block"];
        let pool = &v["log"]["address"];
        for (name, params, result) in [
            ("eth_chainId", json!([]), v["chain_id"].clone()),
            (
                "eth_getBlockByNumber",
                json!(["finalized", false]),
                v["finalized_tip"].clone(),
            ),
            (
                "eth_getBlockByNumber",
                json!([v["parent"]["number"], false]),
                v["parent"].clone(),
            ),
            (
                "eth_getBlockByNumber",
                json!([h["number"], false]),
                h.clone(),
            ),
            (
                "eth_getLogs",
                json!([{"blockHash":h["hash"],"address":pool,"topics":[V2_SWAP_EVENT_TOPIC0]}]),
                v["logs"].clone(),
            ),
        ] {
            rpc(server, name, params, result).await;
        }
        for (selector, token) in [("0x0dfe1681", &v["token0"]), ("0xd21220a7", &v["token1"])] {
            rpc(server,"eth_call",json!([{"to":pool,"data":selector},{"blockHash":h["hash"],"requireCanonical":true}]),token["address_word"].clone()).await;
        }
        for token in [&v["token1"], &v["token0"]] {
            rpc(server,"eth_call",json!([{"to":token["address"],"data":"0x313ce567"},{"blockHash":h["hash"],"requireCanonical":true}]),token["decimals_word"].clone()).await;
        }
    }

    #[test]
    fn config_bounds_and_cli_are_explicit() {
        assert!(Cli::try_parse_from(["capture"]).is_err());
        let dir = Directory::new();
        let mut cfg = config(&dir, &fixture());
        assert!(cfg.validate().is_ok());
        cfg.rounds = 0;
        assert!(cfg.validate().is_err());
        cfg.rounds = 1;
        cfg.initial_anchor.block_hash = "0xBAD".into();
        assert!(cfg.validate().is_err());
        assert!(endpoint("file:///tmp/test").is_err());
        assert!(endpoint("https://example.com/#fragment").is_err());
        assert!(endpoint("http://127.0.0.1:8545").is_ok());
        let path = dir.0.join("oversize.json");
        fs::write(&path, vec![b' '; (MAX_CONFIG_BYTES + 1) as usize]).unwrap();
        assert!(Config::load(&path).is_err());
    }

    #[test]
    fn lock_is_exclusive_and_released_on_drop() {
        let dir = Directory::new();
        let lock = lock_directory(&dir.0).unwrap();
        assert!(lock_directory(&dir.0).is_err());
        drop(lock);
        assert!(lock_directory(&dir.0).is_ok());
    }

    #[tokio::test]
    #[ignore = "requires isolated ClickHouse at localhost:8123"]
    async fn capture_reconciles_restart_and_stops_on_archive_conflict_before_rpc() {
        let dir = Directory::new();
        let v = fixture();
        let server = MockServer::start().await;
        let cfg = config(&dir, &v);
        let url = "http://localhost:8123";
        one_batch(&server, &v).await;
        // First leave a durable but not yet archived batch, as after an interrupted run.
        let poller = Poller::new(&cfg, server.uri()).unwrap();
        let mut journal = poller.open(&cfg).unwrap();
        poller.poll(&mut journal, cfg.polling()).await.unwrap();
        let record = journal.archive_records(0, 1).unwrap().remove(0);
        let anchor = journal.anchor().clone();
        drop(journal);
        server.verify().await;
        server.reset().await;
        let store = FinalizedDexStore::new(url).await.unwrap();
        assert!(
            store
                .read_batch(&record.source_id, 0)
                .await
                .unwrap()
                .is_none()
        );
        // The node is caught up on restart; no old log query is allowed.
        rpc(&server, "eth_chainId", json!([]), json!("0x1")).await;
        rpc(
            &server,
            "eth_getBlockByNumber",
            json!(["finalized", false]),
            v["block"].clone(),
        )
        .await;
        rpc(
            &server,
            "eth_getBlockByNumber",
            json!([v["block"]["number"], false]),
            v["block"].clone(),
        )
        .await;
        capture(cfg, server.uri(), url.into()).await.unwrap();
        let saved = store
            .read_batch(&record.source_id, 0)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(saved, record);
        let batch: FinalizedV2EventBatch = serde_json::from_str(&saved.batch_json).unwrap();
        assert_eq!(batch.next_anchor(), &anchor);
        assert_eq!(batch.events.len(), 1);
        qualify_history_route(&store, &record.source_id, &batch).await;
        qualify_live_route(&store, url, &record.source_id, &batch).await;
        server.verify().await;
        server.reset().await;
        let conflict_dir = Directory::new();
        let conflict_cfg = config(&conflict_dir, &v);
        one_batch(&server, &v).await;
        let poller = Poller::new(&conflict_cfg, server.uri()).unwrap();
        let mut journal = poller.open(&conflict_cfg).unwrap();
        poller
            .poll(&mut journal, conflict_cfg.polling())
            .await
            .unwrap();
        let mut conflict = journal.archive_records(0, 1).unwrap().remove(0);
        let original = journal.anchor().clone();
        conflict.batch_json = "{}".into();
        store.publish(&conflict).await.unwrap();
        drop(journal);
        server.verify().await;
        server.reset().await;
        assert!(
            capture(conflict_cfg, server.uri(), url.into())
                .await
                .unwrap_err()
                .contains("not verified")
        );
        assert!(server.received_requests().await.unwrap().is_empty());
        let snapshot: Value =
            serde_json::from_slice(&fs::read(conflict_dir.0.join("journal.json")).unwrap())
                .unwrap();
        let retained: FinalizedV2EventBatch =
            serde_json::from_value(snapshot["batches"][0].clone()).unwrap();
        assert_eq!(retained.next_anchor(), &original);
    }
}
