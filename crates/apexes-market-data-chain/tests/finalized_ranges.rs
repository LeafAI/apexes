use apexes_core::ChainBlockHeader;
use apexes_market_data_chain::{EthRpcConfig, EthRpcProvider};
use chrono::{DateTime, Utc};
use serde_json::{Value, json};
use wiremock::matchers::{body_json, method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

const ADDRESS: &str = "0x88e6a0c2ddd26feeb64f039a2c41296fcb3f5640";
const TOPIC: &str = "0xc42079f94a6350d7e6235f29174924f928cc2ac818eb64fed8004e115fbcca67";

fn hash(n: u64) -> String {
    format!("0x{n:064x}")
}

fn header(n: u64) -> Value {
    json!({
        "number": format!("0x{n:x}"),
        "hash": hash(n),
        "parentHash": hash(n - 1),
        "timestamp": format!("0x{:x}", 1000 + n)
    })
}

fn anchor() -> ChainBlockHeader {
    ChainBlockHeader {
        block_number: 10,
        block_hash: hash(10),
        parent_hash: hash(9),
        timestamp: DateTime::<Utc>::from_timestamp(1010, 0).unwrap(),
    }
}

fn log(n: u64, index: u64) -> Value {
    json!({
        "address": ADDRESS,
        "topics": [TOPIC],
        "data": "0xabcd",
        "blockNumber": format!("0x{n:x}"),
        "blockHash": hash(n),
        "transactionHash": hash(100 + index),
        "logIndex": format!("0x{index:x}"),
        "removed": false
    })
}

async fn rpc(server: &MockServer, name: &str, params: Value, result: Value) {
    rpc_times(server, name, params, result, 1).await;
}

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

async fn common(server: &MockServer, tip: u64) {
    rpc(server, "eth_chainId", json!([]), json!("0x1")).await;
    rpc(
        server,
        "eth_getBlockByNumber",
        json!(["finalized", false]),
        header(tip),
    )
    .await;
    rpc(
        server,
        "eth_getBlockByNumber",
        json!(["0xa", false]),
        header(10),
    )
    .await;
}

async fn block(server: &MockServer, n: u64, logs: Value) {
    rpc(
        server,
        "eth_getBlockByNumber",
        json!([format!("0x{n:x}"), false]),
        header(n),
    )
    .await;
    rpc(
        server,
        "eth_getLogs",
        json!([{"blockHash":hash(n),"address":ADDRESS,"topics":[TOPIC]}]),
        logs,
    )
    .await;
}

fn provider(server: &MockServer) -> EthRpcProvider {
    EthRpcProvider::new(EthRpcConfig {
        http_url: server.uri(),
        ws_url: "ws://127.0.0.1:1".into(),
    })
}

#[tokio::test]
async fn bounded_range_keeps_empty_blocks_and_orders_log_indices() {
    let server = MockServer::start().await;
    common(&server, 14).await;
    block(&server, 11, json!([log(11, 9), log(11, 2)])).await;
    block(&server, 12, json!([])).await;
    let batch = provider(&server)
        .fetch_finalized_log_batch(&anchor(), ADDRESS, TOPIC, 2)
        .await
        .unwrap();
    assert_eq!(batch.finalized_tip.block_number, 14);
    assert_eq!(
        batch
            .headers
            .iter()
            .map(|h| h.block_number)
            .collect::<Vec<_>>(),
        [11, 12]
    );
    assert_eq!(
        batch
            .logs
            .iter()
            .map(|l| l.log.log_index)
            .collect::<Vec<_>>(),
        [2, 9]
    );
    assert_eq!(batch.logs[0].block_hash, hash(11));
}

#[tokio::test]
async fn no_advance_returns_empty_and_no_log_requests() {
    let server = MockServer::start().await;
    common(&server, 10).await;
    let batch = provider(&server)
        .fetch_finalized_log_batch(&anchor(), ADDRESS, TOPIC, 8)
        .await
        .unwrap();
    assert!(batch.headers.is_empty() && batch.logs.is_empty());
    assert_eq!(batch.finalized_tip, anchor());
}

#[tokio::test]
async fn malformed_log_refuses_entire_range_after_valid_first_block() {
    let mut wrong_hash = log(12, 1);
    wrong_hash["blockHash"] = json!(hash(13));
    let mut removed = log(12, 1);
    removed["removed"] = json!(true);
    let mut missing = log(12, 1);
    missing.as_object_mut().unwrap().remove("removed");
    let mut wrong_topic = log(12, 1);
    wrong_topic["topics"] = json!([hash(13)]);
    let mut wrong_address = log(12, 1);
    wrong_address["address"] = json!("0x0000000000000000000000000000000000000000");
    let mut malformed = log(12, 1);
    malformed["logIndex"] = json!("0x01");
    for logs in [
        json!([wrong_hash]),
        json!([removed]),
        json!([missing]),
        json!([wrong_topic]),
        json!([wrong_address]),
        json!([malformed]),
        json!([log(12, 1), log(12, 1)]),
    ] {
        let server = MockServer::start().await;
        common(&server, 12).await;
        block(&server, 11, json!([log(11, 0)])).await;
        block(&server, 12, logs).await;
        assert!(
            provider(&server)
                .fetch_finalized_log_batch(&anchor(), ADDRESS, TOPIC, 2)
                .await
                .is_err()
        );
    }
}

#[tokio::test]
async fn wrong_chain_anchor_parent_and_finalized_tip_are_refused() {
    let server = MockServer::start().await;
    rpc(&server, "eth_chainId", json!([]), json!("0x5")).await;
    assert!(
        provider(&server)
            .fetch_finalized_log_batch(&anchor(), ADDRESS, TOPIC, 1)
            .await
            .is_err()
    );

    let server = MockServer::start().await;
    common(&server, 10).await;
    let mut wrong = anchor();
    wrong.block_hash = hash(99);
    assert!(
        provider(&server)
            .fetch_finalized_log_batch(&wrong, ADDRESS, TOPIC, 1)
            .await
            .is_err()
    );

    let server = MockServer::start().await;
    common(&server, 9).await;
    assert!(
        provider(&server)
            .fetch_finalized_log_batch(&anchor(), ADDRESS, TOPIC, 1)
            .await
            .is_err()
    );

    let server = MockServer::start().await;
    common(&server, 12).await;
    let mut bad = header(11);
    bad["parentHash"] = json!(hash(9));
    rpc(&server, "eth_getBlockByNumber", json!(["0xb", false]), bad).await;
    assert!(
        provider(&server)
            .fetch_finalized_log_batch(&anchor(), ADDRESS, TOPIC, 1)
            .await
            .is_err()
    );

    let server = MockServer::start().await;
    common(&server, 11).await;
    let mut bad = header(11);
    bad["hash"] = json!(hash(99));
    rpc(&server, "eth_getBlockByNumber", json!(["0xb", false]), bad).await;
    assert!(
        provider(&server)
            .fetch_finalized_log_batch(&anchor(), ADDRESS, TOPIC, 1)
            .await
            .is_err()
    );
}

#[tokio::test]
async fn invalid_request_and_oversized_response_fail_closed() {
    let server = MockServer::start().await;
    let p = provider(&server);
    assert!(
        p.fetch_finalized_log_batch(&anchor(), ADDRESS, TOPIC, 0)
            .await
            .is_err()
    );
    assert!(
        p.fetch_finalized_log_batch(&anchor(), ADDRESS, TOPIC, 9)
            .await
            .is_err()
    );
    assert!(
        p.fetch_finalized_log_batch(&anchor(), "bad", TOPIC, 1)
            .await
            .is_err()
    );
    common(&server, 11).await;
    rpc(
        &server,
        "eth_getBlockByNumber",
        json!(["0xb", false]),
        header(11),
    )
    .await;
    let mut huge = log(11, 0);
    huge["data"] = json!(format!("0x{}", "ab".repeat(1024 * 1024)));
    rpc(
        &server,
        "eth_getLogs",
        json!([{"blockHash":hash(11),"address":ADDRESS,"topics":[TOPIC]}]),
        json!([huge]),
    )
    .await;
    assert!(
        p.fetch_finalized_log_batch(&anchor(), ADDRESS, TOPIC, 1)
            .await
            .is_err()
    );
}

#[tokio::test]
async fn retained_public_block_hash_queries_replay_exactly() {
    let fixture: Value =
        serde_json::from_str(include_str!("fixtures/finalized-range-public.json")).unwrap();
    fn number(value: &Value) -> u64 {
        u64::from_str_radix(value.as_str().unwrap().strip_prefix("0x").unwrap(), 16).unwrap()
    }
    let source_anchor = &fixture["anchor"];
    let anchor = ChainBlockHeader {
        block_number: number(&source_anchor["number"]),
        block_hash: source_anchor["hash"].as_str().unwrap().into(),
        parent_hash: source_anchor["parentHash"].as_str().unwrap().into(),
        timestamp: DateTime::<Utc>::from_timestamp(
            i64::try_from(number(&source_anchor["timestamp"])).unwrap(),
            0,
        )
        .unwrap(),
    };
    let server = MockServer::start().await;
    rpc(
        &server,
        "eth_chainId",
        json!([]),
        fixture["chain_id"].clone(),
    )
    .await;
    rpc(
        &server,
        "eth_getBlockByNumber",
        json!(["finalized", false]),
        fixture["finalized_tip"].clone(),
    )
    .await;
    rpc(
        &server,
        "eth_getBlockByNumber",
        json!([source_anchor["number"], false]),
        source_anchor.clone(),
    )
    .await;
    for block in fixture["blocks"].as_array().unwrap() {
        let header = &block["header"];
        rpc(
            &server,
            "eth_getBlockByNumber",
            json!([header["number"], false]),
            header.clone(),
        )
        .await;
        rpc(
            &server,
            "eth_getLogs",
            json!([{"blockHash":header["hash"],"address":ADDRESS,"topics":[TOPIC]}]),
            block["logs"].clone(),
        )
        .await;
    }
    let batch = provider(&server)
        .fetch_finalized_log_batch(&anchor, ADDRESS, TOPIC, 2)
        .await
        .unwrap();
    assert_eq!(batch.headers.len(), 2);
    assert_eq!(batch.logs.len(), 2);
    for (index, block) in fixture["blocks"].as_array().unwrap().iter().enumerate() {
        let raw = &block["logs"][0];
        let log = &batch.logs[index];
        assert_eq!(
            batch.headers[index].block_hash,
            block["header"]["hash"].as_str().unwrap()
        );
        assert_eq!(log.block_hash, raw["blockHash"].as_str().unwrap());
        assert_eq!(
            log.log.transaction_hash,
            raw["transactionHash"].as_str().unwrap()
        );
        assert_eq!(log.log.log_index, number(&raw["logIndex"]));
        assert_eq!(log.log.data, raw["data"].as_str().unwrap());
    }
}

#[tokio::test]
async fn finalized_v3_trade_poll_replays_real_metadata_and_refuses_mismatch() {
    use apexes_core::Side;
    use apexes_market_data_chain::{V3BaseToken, V3Token, V3TradeConfig, V3TradePoller};
    use rust_decimal_macros::dec;
    let fixture: Value =
        serde_json::from_str(include_str!("fixtures/finalized-range-public.json")).unwrap();
    let metadata: Value =
        serde_json::from_str(include_str!("fixtures/v3-block-metadata.json")).unwrap();
    let anchor = ChainBlockHeader {
        block_number: 0x194c5cb,
        block_hash: fixture["anchor"]["hash"].as_str().unwrap().into(),
        parent_hash: fixture["anchor"]["parentHash"].as_str().unwrap().into(),
        timestamp: DateTime::<Utc>::from_timestamp(0x6b0d40f7, 0).unwrap(),
    };
    for wrong_decimals in [false, true] {
        let server = MockServer::start().await;
        rpc(
            &server,
            "eth_chainId",
            json!([]),
            fixture["chain_id"].clone(),
        )
        .await;
        rpc(
            &server,
            "eth_getBlockByNumber",
            json!(["finalized", false]),
            fixture["finalized_tip"].clone(),
        )
        .await;
        rpc(
            &server,
            "eth_getBlockByNumber",
            json!([fixture["anchor"]["number"], false]),
            fixture["anchor"].clone(),
        )
        .await;
        for block in fixture["blocks"].as_array().unwrap() {
            let h = &block["header"];
            rpc(
                &server,
                "eth_getBlockByNumber",
                json!([h["number"], false]),
                h.clone(),
            )
            .await;
            rpc(
                &server,
                "eth_getLogs",
                json!([{"blockHash":h["hash"],"address":ADDRESS,"topics":[TOPIC]}]),
                block["logs"].clone(),
            )
            .await;
        }
        for (i, block) in metadata["blocks"].as_array().unwrap().iter().enumerate() {
            for (j, call) in block["calls"].as_array().unwrap().iter().enumerate() {
                let bad = wrong_decimals && i == 1 && j == 3;
                let result = if bad {
                    json!(format!("0x{:064x}", 7))
                } else {
                    call["result"].clone()
                };
                rpc(&server, "eth_call", call["params"].clone(), result).await;
            }
        }
        let config = V3TradeConfig {
            symbol: "WETH-USDC".into(),
            pool_address: ADDRESS.into(),
            base: V3Token {
                address: "0xc02aaa39b223fe8d0a0e5c4f27ead9083c756cc2".into(),
                decimals: 18,
            },
            quote: V3Token {
                address: "0xa0b86991c6218b36c1d19d4a2e9eb0ce3606eb48".into(),
                decimals: 6,
            },
            base_token: V3BaseToken::Token1,
        };
        let poller = V3TradePoller::new(provider(&server), config).unwrap();
        let result = poller.poll(&anchor, 2).await;
        if wrong_decimals {
            assert!(result.unwrap_err().contains("decimal scale mismatch"));
        } else {
            let batch = result.unwrap();
            assert_eq!(batch.anchor, anchor);
            assert_eq!(batch.headers.len(), 2);
            assert_eq!(batch.next_anchor().block_number, anchor.block_number + 2);
            assert_eq!(batch.trades.len(), 2);
            assert_eq!(batch.trades[0].quantity, dec!(0.639651874232580124));
            assert_eq!(batch.trades[0].side, Some(Side::Sell));
            assert_eq!(batch.trades[0].timestamp, batch.headers[0].timestamp);
            assert_eq!(batch.trades[1].timestamp, batch.headers[1].timestamp);
            assert_ne!(batch.trades[0].trade_id, batch.trades[1].trade_id);
        }
    }
}

fn delivery_poller(server: &MockServer) -> apexes_market_data_chain::V3TradePoller {
    use apexes_market_data_chain::{V3BaseToken, V3Token, V3TradeConfig, V3TradePoller};
    V3TradePoller::new(
        provider(server),
        V3TradeConfig {
            symbol: "WETH-USDC".into(),
            pool_address: ADDRESS.into(),
            base: V3Token {
                address: "0xc02aaa39b223fe8d0a0e5c4f27ead9083c756cc2".into(),
                decimals: 18,
            },
            quote: V3Token {
                address: "0xa0b86991c6218b36c1d19d4a2e9eb0ce3606eb48".into(),
                decimals: 6,
            },
            base_token: V3BaseToken::Token1,
        },
    )
    .unwrap()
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

// Replay the retained public observations one block per poll. The intermediate
// header is both a successor and the revalidated anchor of the next request.
async fn delivery_fixture(server: &MockServer, start: usize, count: usize) -> ChainBlockHeader {
    let fixture: Value =
        serde_json::from_str(include_str!("fixtures/finalized-range-public.json")).unwrap();
    let metadata: Value =
        serde_json::from_str(include_str!("fixtures/v3-block-metadata.json")).unwrap();
    let blocks = fixture["blocks"].as_array().unwrap();
    let initial = if start == 0 {
        &fixture["anchor"]
    } else {
        &blocks[start - 1]["header"]
    };
    rpc_times(
        server,
        "eth_chainId",
        json!([]),
        fixture["chain_id"].clone(),
        count as u64,
    )
    .await;
    rpc_times(
        server,
        "eth_getBlockByNumber",
        json!(["finalized", false]),
        fixture["finalized_tip"].clone(),
        count as u64,
    )
    .await;
    rpc(
        server,
        "eth_getBlockByNumber",
        json!([initial["number"], false]),
        initial.clone(),
    )
    .await;
    for (i, block) in blocks.iter().enumerate().skip(start).take(count) {
        let h = &block["header"];
        rpc_times(
            server,
            "eth_getBlockByNumber",
            json!([h["number"], false]),
            h.clone(),
            if i + 1 < start + count { 2 } else { 1 },
        )
        .await;
        rpc(
            server,
            "eth_getLogs",
            json!([{"blockHash":h["hash"],"address":ADDRESS,"topics":[TOPIC]}]),
            block["logs"].clone(),
        )
        .await;
        for call in metadata["blocks"][i]["calls"].as_array().unwrap() {
            rpc(
                server,
                "eth_call",
                call["params"].clone(),
                call["result"].clone(),
            )
            .await;
        }
    }
    fixture_header(initial)
}

#[tokio::test]
async fn delivery_acknowledges_prior_batch_and_replays_rejected_identity() {
    use apexes_core::MarketEvent;
    let server = MockServer::start().await;
    let mut cursor = delivery_fixture(&server, 0, 2).await;
    let initial = cursor.clone();
    let mut offers = Vec::new();
    let result = delivery_poller(&server)
        .deliver(&mut cursor, 1, 2, |batch| {
            offers.push(batch.clone());
            if offers.len() == 2 {
                Err("sink rejected".into())
            } else {
                Ok(())
            }
        })
        .await;
    assert_eq!(result.unwrap_err(), "sink rejected");
    assert_eq!(offers.len(), 2);
    assert_eq!(offers[0].anchor, initial);
    assert_eq!(&cursor, offers[0].next_anchor());
    assert_eq!(offers[1].anchor, cursor);
    for batch in &offers {
        assert_eq!(batch.headers.len(), 1);
        assert_eq!(batch.events.len(), 1);
        let MarketEvent::Trade(trade) = &batch.events[0] else {
            panic!("expected trade")
        };
        assert!(trade.trade_id.is_some());
        assert_eq!(trade.timestamp, batch.headers[0].timestamp);
    }
    let retry = MockServer::start().await;
    assert_eq!(delivery_fixture(&retry, 1, 1).await, cursor);
    delivery_poller(&retry)
        .deliver(&mut cursor, 1, 1, |batch| {
            assert_eq!(batch, &offers[1]);
            Ok(())
        })
        .await
        .unwrap();
    assert_eq!(&cursor, offers[1].next_anchor());
}

#[tokio::test]
async fn delivery_empty_block_is_acknowledged_and_no_advance_is_not_offered() {
    use apexes_market_data_chain::V3DeliveryStop;
    let server = MockServer::start().await;
    common(&server, 11).await;
    block(&server, 11, json!([])).await;
    let mut cursor = anchor();
    let mut calls = 0;
    let result = delivery_poller(&server)
        .deliver(&mut cursor, 1, 3, |batch| {
            calls += 1;
            assert!(batch.events.is_empty());
            assert_eq!(batch.headers.len(), 1);
            Ok(())
        })
        .await
        .unwrap();
    assert_eq!(result, V3DeliveryStop::CaughtUp);
    assert_eq!(calls, 1);
    assert_eq!(cursor.block_number, 11);

    let server = MockServer::start().await;
    common(&server, 10).await;
    let mut cursor = anchor();
    assert_eq!(
        delivery_poller(&server)
            .deliver(&mut cursor, 8, 16, |_| panic!("no new headers"))
            .await
            .unwrap(),
        V3DeliveryStop::CaughtUp
    );
    assert_eq!(cursor, anchor());
}

#[tokio::test]
async fn delivery_budget_and_source_failure_preserve_acknowledged_cursor() {
    use apexes_market_data_chain::V3DeliveryStop;
    let server = MockServer::start().await;
    let mut cursor = anchor();
    for (blocks, batches) in [(0, 1), (9, 1), (1, 0), (1, 17)] {
        assert!(
            delivery_poller(&server)
                .deliver(&mut cursor, blocks, batches, |_| panic!("invalid budget"))
                .await
                .is_err()
        );
    }
    assert!(server.received_requests().await.unwrap().is_empty());
    assert_eq!(cursor, anchor());

    let server = MockServer::start().await;
    common(&server, 12).await;
    block(&server, 11, json!([])).await;
    assert_eq!(
        delivery_poller(&server)
            .deliver(&mut cursor, 1, 1, |_| Ok(()))
            .await
            .unwrap(),
        V3DeliveryStop::BatchLimit
    );
    assert_eq!(cursor.block_number, 11);

    let server = MockServer::start().await;
    rpc_times(&server, "eth_chainId", json!([]), json!("0x1"), 2).await;
    rpc_times(
        &server,
        "eth_getBlockByNumber",
        json!(["finalized", false]),
        header(12),
        2,
    )
    .await;
    rpc(
        &server,
        "eth_getBlockByNumber",
        json!(["0xa", false]),
        header(10),
    )
    .await;
    rpc_times(
        &server,
        "eth_getBlockByNumber",
        json!(["0xb", false]),
        header(11),
        2,
    )
    .await;
    rpc(
        &server,
        "eth_getLogs",
        json!([{"blockHash":hash(11),"address":ADDRESS,"topics":[TOPIC]}]),
        json!([]),
    )
    .await;
    // The next block request is intentionally unmatched (HTTP 404).
    let mut cursor = anchor();
    let mut offers = 0;
    assert!(
        delivery_poller(&server)
            .deliver(&mut cursor, 1, 2, |_| {
                offers += 1;
                Ok(())
            })
            .await
            .is_err()
    );
    assert_eq!(offers, 1);
    assert_eq!(cursor.block_number, 11);
}
