use apexes_core::ChainBlockHeader;
use apexes_market_data_chain::{EthRpcConfig, EthRpcProvider};
use chrono::{DateTime, Utc};
use serde_json::{Value, json};
use wiremock::matchers::{body_json, method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

async fn rpc_times(server: &MockServer, name: &str, params: Value, result: Value, count: u64) {
    Mock::given(method("POST"))
        .and(path("/"))
        .and(body_json(
            json!({"jsonrpc":"2.0","id":1,"method":name,"params":params}),
        ))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "jsonrpc": "2.0", "id": 1, "result": result
        })))
        .expect(count)
        .mount(server)
        .await;
}

fn provider(server: &MockServer) -> EthRpcProvider {
    EthRpcProvider::new(EthRpcConfig {
        http_url: server.uri(),
        ws_url: "ws://127.0.0.1:1".into(),
    })
}

fn fixture_header(raw: &Value) -> ChainBlockHeader {
    let number = |key: &str| {
        u64::from_str_radix(raw[key].as_str().unwrap().strip_prefix("0x").unwrap(), 16).unwrap()
    };
    ChainBlockHeader {
        block_number: number("number"),
        block_hash: raw["hash"].as_str().unwrap().into(),
        parent_hash: raw["parentHash"].as_str().unwrap().into(),
        timestamp: DateTime::<Utc>::from_timestamp(i64::try_from(number("timestamp")).unwrap(), 0)
            .unwrap(),
    }
}

use apexes_core::{MarketEvent, Side};
use apexes_market_data_chain::{
    V2_SWAP_EVENT_TOPIC0, V2DeliveryStop, V2TradeConfig, V2TradePoller, V3BaseToken, V3Token,
};
use rust_decimal_macros::dec;

async fn fixture(
    server: &MockServer,
    count: u64,
    bad_decimals: bool,
) -> (V2TradePoller, ChainBlockHeader) {
    fixture_with_late_retry(server, count, bad_decimals, false).await
}

async fn fixture_with_late_retry(
    server: &MockServer,
    count: u64,
    bad_decimals: bool,
    late_retry: bool,
) -> (V2TradePoller, ChainBlockHeader) {
    let v: Value =
        serde_json::from_str(include_str!("fixtures/uniswap-v2-finalized-swap.json")).unwrap();
    let h = &v["block"];
    let parent = &v["parent"];
    let address = v["log"]["address"].as_str().unwrap();
    assert_eq!(v["logs"].as_array().unwrap().len(), 1);
    assert_eq!(v["logs"][0], v["log"]);
    for (method, params, result) in [
        ("eth_chainId", json!([]), v["chain_id"].clone()),
        (
            "eth_getBlockByNumber",
            json!(["finalized", false]),
            v["finalized_tip"].clone(),
        ),
        (
            "eth_getBlockByNumber",
            json!([parent["number"], false]),
            parent.clone(),
        ),
        (
            "eth_getBlockByNumber",
            json!([h["number"], false]),
            h.clone(),
        ),
        (
            "eth_getLogs",
            json!([{"blockHash":h["hash"],"address":address,"topics":[V2_SWAP_EVENT_TOPIC0]}]),
            v["logs"].clone(),
        ),
    ] {
        rpc_times(server, method, params, result, count).await;
    }
    for (selector, token) in [("0x0dfe1681", &v["token0"]), ("0xd21220a7", &v["token1"])] {
        rpc_times(
            server,
            "eth_call",
            json!([{"to":address,"data":selector},{"blockHash":h["hash"],"requireCanonical":true}]),
            token["address_word"].clone(),
            count,
        )
        .await;
    }
    for (i, token) in [&v["token1"], &v["token0"]].into_iter().enumerate() {
        let result = if bad_decimals && i == 1 {
            json!(format!("0x{:064x}", 7))
        } else {
            token["decimals_word"].clone()
        };
        let params = json!([{"to":token["address"],"data":"0x313ce567"},{"blockHash":h["hash"],"requireCanonical":true}]);
        let expected = if late_retry && i == 1 {
            Mock::given(method("POST"))
                .and(path("/"))
                .and(body_json(
                    json!({"jsonrpc":"2.0","id":1,"method":"eth_call","params":params}),
                ))
                .respond_with(ResponseTemplate::new(503))
                .with_priority(1)
                .up_to_n_times(1)
                .expect(1)
                .mount(server)
                .await;
            count - 1
        } else {
            count
        };
        rpc_times(server, "eth_call", params, result, expected).await;
    }
    let token = |t: &Value| V3Token {
        address: t["address"].as_str().unwrap().into(),
        decimals: u8::try_from(t["decimals"].as_u64().unwrap()).unwrap(),
    };
    let poller = V2TradePoller::new(
        provider(server),
        V2TradeConfig {
            symbol: "WETH-USDC".into(),
            pool_address: address.into(),
            base: token(&v["token1"]),
            quote: token(&v["token0"]),
            base_token: V3BaseToken::Token1,
        },
    )
    .unwrap();
    (poller, fixture_header(parent))
}

#[tokio::test]
async fn real_v2_batch_retries_unacknowledged_trade_and_advances_only_on_success() {
    let server = MockServer::start().await;
    let (poller, mut anchor) = fixture(&server, 2, false).await;
    let initial = anchor.clone();
    let mut rejected = None;
    let result = poller
        .deliver(&mut anchor, 1, 1, |batch| {
            rejected = Some(batch.clone());
            Err("sink refused".into())
        })
        .await;
    assert_eq!(result.unwrap_err(), "sink refused");
    assert_eq!(anchor, initial);
    let mut accepted = None;
    let stop = poller
        .deliver(&mut anchor, 1, 1, |batch| {
            accepted = Some(batch.clone());
            Ok(())
        })
        .await
        .unwrap();
    assert_eq!(stop, V2DeliveryStop::BatchLimit);
    assert_eq!(accepted, rejected);
    let batch = accepted.unwrap();
    assert_eq!(&anchor, batch.next_anchor());
    assert_eq!(anchor.block_number, 26529237);
    assert_eq!(batch.events.len(), 1);
    let MarketEvent::Trade(trade) = &batch.events[0] else {
        panic!("expected trade")
    };
    assert_eq!(trade.side, Some(Side::Buy));
    assert_eq!(trade.quantity, dec!(0.002949523577358361));
    assert_eq!(trade.price.round_dp(12), dec!(1641.782773724086));
    assert_eq!(trade.timestamp, anchor.timestamp);
}

#[tokio::test]
async fn metadata_mismatch_refuses_delivery_without_advancing() {
    let server = MockServer::start().await;
    let (poller, mut anchor) = fixture(&server, 1, true).await;
    let initial = anchor.clone();
    let error = poller
        .deliver(&mut anchor, 1, 1, |_| panic!("invalid batch reached sink"))
        .await
        .unwrap_err();
    assert!(error.contains("decimal scale mismatch"));
    assert_eq!(anchor, initial);
}

#[cfg(unix)]
#[tokio::test]
async fn retained_real_v2_batch_is_durably_recovered_with_its_anchor() {
    use std::fs;
    struct Cleanup(std::path::PathBuf);
    impl Drop for Cleanup {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }
    let directory = Cleanup(
        std::env::temp_dir().join(format!("apexes-real-v2-journal-{}", std::process::id())),
    );
    fs::create_dir(&directory.0).unwrap();
    let server = MockServer::start().await;
    let (poller, initial) = fixture(&server, 1, false).await;
    let mut journal = poller.open_journal(&directory.0, initial.clone()).unwrap();
    assert_eq!(journal.anchor(), &initial);
    assert_eq!(
        poller.deliver_to_journal(&mut journal, 1, 1).await.unwrap(),
        V2DeliveryStop::BatchLimit
    );
    assert_eq!(journal.anchor().block_number, 26529237);
    let retained = journal.batches().to_vec();
    drop(journal);
    let journal = poller.open_journal(&directory.0, initial).unwrap();
    assert_eq!(journal.batches(), retained);
    assert_eq!(journal.anchor(), retained[0].next_anchor());
    let MarketEvent::Trade(trade) = &journal.batches()[0].events[0] else {
        panic!("expected trade")
    };
    assert_eq!(trade.quantity, dec!(0.002949523577358361));
    assert_eq!(trade.price.round_dp(12), dec!(1641.782773724086));
}

#[cfg(unix)]
mod reconnect {
    use super::*;
    use apexes_market_data_chain::JournalPollingConfig;
    use std::{
        fs,
        path::PathBuf,
        sync::atomic::{AtomicUsize, Ordering},
        time::Duration,
    };

    struct Directory(PathBuf);
    impl Directory {
        fn new() -> Self {
            static NEXT: AtomicUsize = AtomicUsize::new(0);
            let path = std::env::temp_dir().join(format!(
                "apexes-v2-reconnect-{}-{}",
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

    fn budget() -> JournalPollingConfig {
        JournalPollingConfig {
            max_blocks: 1,
            max_cycles: 1,
            max_consecutive_retries: 2,
            idle_delay: Duration::from_millis(1),
            initial_backoff: Duration::from_millis(1),
            max_backoff: Duration::from_millis(2),
        }
    }

    async fn unavailable(server: &MockServer, times: u64, code: u16) {
        Mock::given(method("POST"))
            .and(path("/"))
            .and(body_json(
                json!({"jsonrpc":"2.0","id":1,"method":"eth_chainId","params":[]}),
            ))
            .respond_with(ResponseTemplate::new(code))
            .with_priority(1)
            .up_to_n_times(times)
            .expect(times)
            .mount(server)
            .await;
    }

    #[tokio::test]
    async fn reconnect_retries_real_fixture_then_reopens_at_committed_anchor() {
        let directory = Directory::new();
        let server = MockServer::start().await;
        unavailable(&server, 2, 503).await;
        let (poller, initial) = fixture(&server, 1, false).await;
        let mut journal = poller.open_journal(&directory.0, initial.clone()).unwrap();
        poller.run_journal(&mut journal, budget()).await.unwrap();
        let retained = journal.batches().to_vec();
        assert_eq!(retained.len(), 1);
        assert_eq!(retained[0].events.len(), 1);
        assert_eq!(journal.anchor(), retained[0].next_anchor());
        drop(journal);
        server.verify().await;
        server.reset().await;
        let v: Value =
            serde_json::from_str(include_str!("fixtures/uniswap-v2-finalized-swap.json")).unwrap();
        unavailable(&server, 1, 429).await;
        rpc_times(&server, "eth_chainId", json!([]), json!("0x1"), 2).await;
        rpc_times(
            &server,
            "eth_getBlockByNumber",
            json!(["finalized", false]),
            v["block"].clone(),
            2,
        )
        .await;
        rpc_times(
            &server,
            "eth_getBlockByNumber",
            json!([v["block"]["number"], false]),
            v["block"].clone(),
            2,
        )
        .await;
        let mut journal = poller.open_journal(&directory.0, initial).unwrap();
        poller
            .run_journal(
                &mut journal,
                JournalPollingConfig {
                    max_cycles: 2,
                    ..budget()
                },
            )
            .await
            .unwrap();
        assert_eq!(journal.batches(), retained);
        assert_eq!(journal.anchor(), retained[0].next_anchor());
    }

    #[tokio::test]
    #[ignore = "requires isolated ClickHouse at localhost:8123"]
    async fn committed_v2_fixture_archives_and_replays_exactly_to_clickhouse() {
        use apexes_market_data_chain::archive_finalized_dex;
        use apexes_storage::FinalizedDexStore;
        let directory = Directory::new();
        let server = MockServer::start().await;
        let (poller, initial) = fixture(&server, 1, false).await;
        let mut journal = poller.open_journal(&directory.0, initial.clone()).unwrap();
        poller.run_journal(&mut journal, budget()).await.unwrap();
        let records = journal.archive_records(0, 1).unwrap();
        let record = &records[0];
        let anchor = journal.anchor().clone();
        let store = FinalizedDexStore::new("http://localhost:8123")
            .await
            .unwrap();
        assert_eq!(
            archive_finalized_dex(&mut journal, &store, 0, 1)
                .await
                .unwrap(),
            1
        );
        drop(journal);
        let mut reopened = poller.open_journal(&directory.0, initial).unwrap();
        assert_eq!(
            archive_finalized_dex(&mut reopened, &store, 0, 1)
                .await
                .unwrap(),
            1
        );
        assert_eq!(
            archive_finalized_dex(&mut reopened, &store, 1, 1)
                .await
                .unwrap(),
            1
        );
        let saved = store
            .read_batch(&record.source_id, 0)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(&saved, record);
        assert_eq!(reopened.anchor(), &anchor);
        assert_eq!(reopened.batches().len(), 1);
        let decoded: apexes_market_data_chain::FinalizedV2EventBatch =
            serde_json::from_str(&saved.batch_json).unwrap();
        assert_eq!(&decoded, &reopened.batches()[0]);
        let MarketEvent::Trade(event) = &decoded.events[0] else {
            panic!("expected trade")
        };
        assert_eq!(event.quantity, dec!(0.002949523577358361));
        use apexes_market_data_chain::read_finalized_dex_prefix;
        let history = read_finalized_dex_prefix(&store, &record.source_id, 1)
            .await
            .unwrap();
        assert_eq!(history, vec![decoded]);
        assert_eq!(history[0].next_anchor(), &anchor);
        let reader = apexes_market_data_chain::FinalizedDexTradeReader::new(
            FinalizedDexStore::open_existing("http://localhost:8123"),
            record.source_id.clone(),
            1,
        );
        let before = anchor.timestamp - chrono::Duration::seconds(1);
        assert!(
            reader
                .read_range(before..anchor.timestamp)
                .await
                .unwrap()
                .is_empty()
        );
        assert!(
            reader
                .read_range(anchor.timestamp..anchor.timestamp + chrono::Duration::seconds(1))
                .await
                .unwrap_err()
                .contains("end coverage")
        );
        let day = anchor.timestamp.date_naive();
        assert!(
            reader
                .read_batch(day..day.succ_opt().unwrap())
                .await
                .is_err()
        );

        assert!(
            read_finalized_dex_prefix(&store, &record.source_id, 2)
                .await
                .unwrap_err()
                .contains("batch 1 missing")
        );
        assert!(
            read_finalized_dex_prefix(&store, &record.source_id, 0)
                .await
                .is_err()
        );
        assert!(
            read_finalized_dex_prefix(&store, "invalid", 1)
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn late_transport_failure_restarts_whole_batch_without_duplicate_trade() {
        let directory = Directory::new();
        let server = MockServer::start().await;
        let (poller, initial) = fixture_with_late_retry(&server, 2, false, true).await;
        let mut journal = poller.open_journal(&directory.0, initial.clone()).unwrap();
        poller.run_journal(&mut journal, budget()).await.unwrap();
        assert_eq!(journal.batches().len(), 1);
        assert_eq!(journal.batches()[0].anchor, initial);
        assert_eq!(journal.batches()[0].events.len(), 1);
        assert_eq!(journal.anchor().block_number, 26529237);
        assert_eq!(journal.anchor(), journal.batches()[0].next_anchor());
    }

    #[tokio::test]
    async fn retry_budget_and_permanent_http_failure_preserve_anchor() {
        let directory = Directory::new();
        let server = MockServer::start().await;
        let (poller, initial) = fixture(&server, 0, false).await;
        unavailable(&server, 3, 503).await;
        let mut journal = poller.open_journal(&directory.0, initial.clone()).unwrap();
        let error = poller
            .run_journal(&mut journal, budget())
            .await
            .unwrap_err();
        assert!(error.contains("retry budget exhausted"));
        assert_eq!(journal.anchor(), &initial);
        assert!(journal.batches().is_empty());
        server.verify().await;
        server.reset().await;
        unavailable(&server, 1, 401).await;
        let error = poller
            .run_journal(&mut journal, budget())
            .await
            .unwrap_err();
        assert!(error.contains("401"));
        assert_eq!(journal.anchor(), &initial);
        assert!(journal.batches().is_empty());
    }

    #[tokio::test]
    async fn metadata_refusal_is_not_retried_or_committed() {
        let directory = Directory::new();
        let server = MockServer::start().await;
        let (poller, initial) = fixture(&server, 1, true).await;
        let mut journal = poller.open_journal(&directory.0, initial.clone()).unwrap();
        let error = poller
            .run_journal(&mut journal, budget())
            .await
            .unwrap_err();
        assert!(error.contains("decimal scale mismatch"));
        assert_eq!(journal.anchor(), &initial);
        assert!(journal.batches().is_empty());
    }

    #[tokio::test]
    async fn invalid_budget_and_missing_committed_state_stop_before_rpc() {
        let directory = Directory::new();
        let server = MockServer::start().await;
        let (poller, initial) = fixture(&server, 0, false).await;
        let mut journal = poller.open_journal(&directory.0, initial.clone()).unwrap();
        let invalid = JournalPollingConfig {
            max_cycles: 0,
            ..budget()
        };
        assert!(
            poller
                .run_journal(&mut journal, invalid)
                .await
                .unwrap_err()
                .contains("invalid journal polling budget")
        );
        fs::remove_file(directory.0.join("journal.json")).unwrap();
        assert!(
            poller
                .run_journal(&mut journal, budget())
                .await
                .unwrap_err()
                .contains("committed journal missing")
        );
        assert_eq!(journal.anchor(), &initial);
        assert!(journal.batches().is_empty());
    }
}
