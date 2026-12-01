//! Opt-in live endpoint qualification; never run by the deterministic CI gate.
//! Run through scripts/qualify_dex_rpc_reconnect.py for the controlled fault.
#![cfg(unix)]
use apexes_core::{ChainBlockHeader, MarketEvent, Side};
use apexes_market_data_chain::{
    EthRpcConfig, EthRpcProvider, JournalPollingConfig, V2TradeConfig, V2TradePoller, V3BaseToken,
    V3Token, V3TradeConfig, V3TradePoller,
};
use chrono::{DateTime, Utc};
use rust_decimal_macros::dec;
use serde_json::Value;
use std::{collections::HashSet, path::PathBuf, time::Duration};

struct Directory(PathBuf);
impl Drop for Directory {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn header(value: &Value) -> ChainBlockHeader {
    let number = |key: &str| {
        u64::from_str_radix(value[key].as_str().unwrap().strip_prefix("0x").unwrap(), 16).unwrap()
    };
    ChainBlockHeader {
        block_number: number("number"),
        block_hash: value["hash"].as_str().unwrap().into(),
        parent_hash: value["parentHash"].as_str().unwrap().into(),
        timestamp: DateTime::<Utc>::from_timestamp(i64::try_from(number("timestamp")).unwrap(), 0)
            .unwrap(),
    }
}

#[tokio::test]
#[ignore = "requires explicit live RPC proxy; use scripts/qualify_dex_rpc_reconnect.py"]
async fn public_v2_reconnect_and_restart() {
    let url = std::env::var("APEXES_DEX_QUALIFICATION_PROXY")
        .expect("run through the qualification script");
    assert!(url.starts_with("http://127.0.0.1:"));
    let value: Value =
        serde_json::from_str(include_str!("fixtures/uniswap-v2-finalized-swap.json")).unwrap();
    let token = |v: &Value| V3Token {
        address: v["address"].as_str().unwrap().into(),
        decimals: u8::try_from(v["decimals"].as_u64().unwrap()).unwrap(),
    };
    let config = V2TradeConfig {
        symbol: "WETH-USDC".into(),
        pool_address: value["log"]["address"].as_str().unwrap().into(),
        base: token(&value["token1"]),
        quote: token(&value["token0"]),
        base_token: V3BaseToken::Token1,
    };
    let poller = || {
        V2TradePoller::new(
            EthRpcProvider::new(EthRpcConfig {
                http_url: url.clone(),
                ws_url: "ws://127.0.0.1:1".into(),
            }),
            config.clone(),
        )
        .unwrap()
    };
    let initial = header(&value["parent"]);
    let expected = header(&value["block"]);
    let directory = Directory(std::env::temp_dir().join(format!(
        "apexes-public-v2-{}-{}",
        std::process::id(),
        Utc::now().timestamp_nanos_opt().unwrap()
    )));
    std::fs::create_dir(&directory.0).unwrap();
    let budget = JournalPollingConfig {
        max_blocks: 1,
        max_cycles: 1,
        max_consecutive_retries: 1,
        idle_delay: Duration::from_millis(1),
        initial_backoff: Duration::from_millis(100),
        max_backoff: Duration::from_millis(100),
    };
    let first_poller = poller();
    let mut journal = first_poller
        .open_journal(&directory.0, initial.clone())
        .unwrap();
    tokio::time::timeout(
        Duration::from_secs(90),
        first_poller.run_journal(&mut journal, budget),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(journal.anchor(), &expected);
    assert_eq!(journal.batches().len(), 1);
    let first = journal.batches()[0].clone();
    assert_eq!(first.headers, vec![expected.clone()]);
    assert_eq!(first.events.len(), 1);
    let MarketEvent::Trade(trade) = &first.events[0] else {
        panic!("expected trade")
    };
    assert_eq!(
        trade.trade_id.as_deref(),
        Some("eth:1:0x1faadcea93a613eeab8bb2d91ea60f7ef74c0b9085c9518b1e22b503378c1138:56")
    );
    assert_eq!(trade.side, Some(Side::Buy));
    assert_eq!(trade.quantity, dec!(0.002949523577358361));
    assert_eq!(trade.price.round_dp(12), dec!(1641.782773724086));
    assert_eq!(trade.timestamp, expected.timestamp);
    drop(journal);
    drop(first_poller);
    let second_poller = poller();
    let mut journal = second_poller.open_journal(&directory.0, initial).unwrap();
    assert_eq!(journal.batches(), std::slice::from_ref(&first));
    tokio::time::timeout(
        Duration::from_secs(90),
        second_poller.run_journal(&mut journal, budget),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(journal.batches().len(), 2);
    assert_eq!(journal.batches()[0], first);
    let second = &journal.batches()[1];
    assert_eq!(second.anchor, expected);
    assert_eq!(second.headers.len(), 1);
    assert_eq!(second.headers[0].parent_hash, expected.block_hash);
    assert_eq!(journal.anchor().block_number, expected.block_number + 1);
    let mut ids = HashSet::new();
    for event in journal.batches().iter().flat_map(|batch| &batch.events) {
        let MarketEvent::Trade(trade) = event else {
            panic!("expected trade")
        };
        assert!(ids.insert(trade.trade_id.as_deref().unwrap()));
    }
    println!(
        "qualified two finalized blocks; first={}, next={}, unique_trades={}",
        expected.block_number,
        journal.anchor().block_number,
        ids.len()
    );
}

#[tokio::test]
#[ignore = "requires explicit live RPC proxy; use scripts/qualify_dex_rpc_reconnect.py"]
async fn public_v3_reconnect_and_restart() {
    let url = std::env::var("APEXES_DEX_QUALIFICATION_PROXY")
        .expect("run through the qualification script");
    assert!(url.starts_with("http://127.0.0.1:"));
    let value: Value =
        serde_json::from_str(include_str!("fixtures/uniswap-v3-finalized-swap.json")).unwrap();
    let token = |v: &Value| V3Token {
        address: v["address"].as_str().unwrap().into(),
        decimals: u8::try_from(v["decimals"].as_u64().unwrap()).unwrap(),
    };
    let config = V3TradeConfig {
        symbol: "WETH-USDC".into(),
        pool_address: value["log"]["address"].as_str().unwrap().into(),
        base: token(&value["token1"]),
        quote: token(&value["token0"]),
        base_token: V3BaseToken::Token1,
    };
    let poller = || {
        V3TradePoller::new(
            EthRpcProvider::new(EthRpcConfig {
                http_url: url.clone(),
                ws_url: "ws://127.0.0.1:1".into(),
            }),
            config.clone(),
        )
        .unwrap()
    };
    let initial = header(&value["parent"]);
    let expected = header(&value["block"]);
    let directory = Directory(std::env::temp_dir().join(format!(
        "apexes-public-v3-{}-{}",
        std::process::id(),
        Utc::now().timestamp_nanos_opt().unwrap()
    )));
    std::fs::create_dir(&directory.0).unwrap();
    let budget = JournalPollingConfig {
        max_blocks: 1,
        max_cycles: 1,
        max_consecutive_retries: 1,
        idle_delay: Duration::from_millis(1),
        initial_backoff: Duration::from_millis(100),
        max_backoff: Duration::from_millis(100),
    };
    let first_poller = poller();
    let mut journal = first_poller
        .open_journal(&directory.0, initial.clone())
        .unwrap();
    tokio::time::timeout(
        Duration::from_secs(90),
        first_poller.run_journal(&mut journal, budget),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(journal.anchor(), &expected);
    assert_eq!(journal.batches().len(), 1);
    let first = journal.batches()[0].clone();
    assert_eq!(first.headers, vec![expected.clone()]);
    assert_eq!(first.events.len(), 1);
    let MarketEvent::Trade(trade) = &first.events[0] else {
        panic!("expected trade")
    };
    assert_eq!(
        trade.trade_id.as_deref(),
        Some("eth:1:0x3711bb6a641d607d626332df8dc84c0a6f243e089309aa809dec404c24693171:500")
    );
    assert_eq!(trade.side, Some(Side::Sell));
    assert_eq!(trade.quantity, dec!(0.639651874232580124));
    assert_eq!(trade.price.round_dp(12), dec!(1651.330746536566));
    assert_eq!(trade.timestamp, expected.timestamp);
    drop(journal);
    drop(first_poller);
    let second_poller = poller();
    let mut journal = second_poller.open_journal(&directory.0, initial).unwrap();
    assert_eq!(journal.batches(), std::slice::from_ref(&first));
    tokio::time::timeout(
        Duration::from_secs(90),
        second_poller.run_journal(&mut journal, budget),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(journal.batches().len(), 2);
    assert_eq!(journal.batches()[0], first);
    let second = &journal.batches()[1];
    assert_eq!(second.anchor, expected);
    assert_eq!(second.headers.len(), 1);
    assert_eq!(second.headers[0].parent_hash, expected.block_hash);
    assert_eq!(journal.anchor().block_number, expected.block_number + 1);
    let range: Value =
        serde_json::from_str(include_str!("fixtures/finalized-range-public.json")).unwrap();
    assert_eq!(second.headers, vec![header(&range["blocks"][1]["header"])]);
    assert_eq!(second.events.len(), 1);
    let MarketEvent::Trade(next_trade) = &second.events[0] else {
        panic!("expected successor trade")
    };
    assert_eq!(
        next_trade.trade_id.as_deref(),
        Some("eth:1:0x1761eed51543e571a11064f9aec0845b51d0955090b0c200f9083d7d6b52131b:201")
    );
    assert_eq!(next_trade.timestamp, second.headers[0].timestamp);
    let mut ids = HashSet::new();
    for event in journal.batches().iter().flat_map(|batch| &batch.events) {
        let MarketEvent::Trade(trade) = event else {
            panic!("expected trade")
        };
        assert!(ids.insert(trade.trade_id.as_deref().unwrap()));
    }
    println!(
        "qualified two finalized blocks; first={}, next={}, unique_trades={}",
        expected.block_number,
        journal.anchor().block_number,
        ids.len()
    );
}
