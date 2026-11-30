use apexes_core::{ChainBlockHeader, DexPool, Side, Venue};
use apexes_market_data_chain::{EthLog, V3BaseToken, normalize_v2_swap};
use chrono::{TimeZone, Utc};
use rust_decimal_macros::dec;
use serde_json::Value;

fn hex(v: &Value) -> u64 {
    u64::from_str_radix(v.as_str().unwrap().strip_prefix("0x").unwrap(), 16).unwrap()
}

fn text(v: &Value) -> String {
    v.as_str().unwrap().to_owned()
}

fn fixture() -> (DexPool, EthLog, ChainBlockHeader) {
    let v: Value =
        serde_json::from_str(include_str!("fixtures/uniswap-v2-finalized-swap.json")).unwrap();
    let raw = &v["log"];
    let block = &v["block"];
    assert_eq!(v["chain_id"], "0x1");
    assert_eq!(raw["blockHash"], block["hash"]);
    assert_eq!(block["parentHash"], v["parent"]["hash"]);
    assert_eq!(hex(&block["number"]), hex(&v["parent"]["number"]) + 1);
    assert!(hex(&block["number"]) <= hex(&v["finalized_tip"]["number"]));
    assert_eq!(raw["removed"], false);
    assert_eq!(
        v["token0"]["address"],
        "0xa0b86991c6218b36c1d19d4a2e9eb0ce3606eb48"
    );
    assert_eq!(
        v["token1"]["address"],
        "0xc02aaa39b223fe8d0a0e5c4f27ead9083c756cc2"
    );
    let log = EthLog {
        address: text(&raw["address"]),
        topics: raw["topics"].as_array().unwrap().iter().map(text).collect(),
        data: text(&raw["data"]),
        block_number: hex(&raw["blockNumber"]),
        transaction_hash: text(&raw["transactionHash"]),
        log_index: hex(&raw["logIndex"]),
    };
    let header = ChainBlockHeader {
        block_number: hex(&block["number"]),
        block_hash: text(&block["hash"]),
        parent_hash: text(&block["parentHash"]),
        timestamp: Utc
            .timestamp_opt(i64::try_from(hex(&block["timestamp"])).unwrap(), 0)
            .single()
            .unwrap(),
    };
    let pool = DexPool {
        pool_address: log.address.clone(),
        base_decimals: u8::try_from(v["token1"]["decimals"].as_u64().unwrap()).unwrap(),
        quote_decimals: u8::try_from(v["token0"]["decimals"].as_u64().unwrap()).unwrap(),
    };
    (pool, log, header)
}

#[test]
fn recorded_v2_swap_normalizes_both_orientations() {
    let (mut pool, log, block) = fixture();
    let trade = normalize_v2_swap("WETH-USDC", &pool, V3BaseToken::Token1, &log, &block).unwrap();
    assert_eq!(trade.side, Some(Side::Buy));
    assert_eq!(trade.venue, Venue::EthereumMainnet);
    assert_eq!(trade.quantity, dec!(0.002949523577358361));
    assert_eq!(trade.price.round_dp(12), dec!(1641.782773724086));
    assert_eq!(trade.timestamp, block.timestamp);
    assert_eq!(
        trade.trade_id.as_deref(),
        Some("eth:1:0x1faadcea93a613eeab8bb2d91ea60f7ef74c0b9085c9518b1e22b503378c1138:56")
    );
    std::mem::swap(&mut pool.base_decimals, &mut pool.quote_decimals);
    let reverse = normalize_v2_swap("USDC-WETH", &pool, V3BaseToken::Token0, &log, &block).unwrap();
    assert_eq!(reverse.side, Some(Side::Sell));
    assert_eq!(reverse.quantity, dec!(4.842477));
    assert_eq!(reverse.trade_id, trade.trade_id);
}

#[test]
fn rejects_ambiguous_or_unrepresentable_flows_and_invalid_identity() {
    let (pool, log, block) = fixture();
    let normalize =
        |log: &EthLog| normalize_v2_swap("WETH-USDC", &pool, V3BaseToken::Token1, log, &block);
    for words in [
        [0u128, 0, 0, 0],
        [1, 1, 0, 2],
        [1, 0, 2, 3],
        [1, 0, 2, 0],
        [0, 0, 1, 2],
        [1, 0, 0, u128::MAX],
    ] {
        let mut bad = log.clone();
        bad.data = format!(
            "0x{:064x}{:064x}{:064x}{:064x}",
            words[0], words[1], words[2], words[3]
        );
        assert!(normalize(&bad).is_err(), "{words:?}");
    }
    let mut bad = log.clone();
    bad.data.push('0');
    assert!(normalize(&bad).is_err());
    bad = log.clone();
    bad.data.replace_range(2..3, "f");
    assert!(normalize(&bad).is_err());
    bad = log.clone();
    bad.topics[0] = "0x00".into();
    assert!(normalize(&bad).is_err());
    bad = log.clone();
    bad.block_number += 1;
    assert!(normalize(&bad).is_err());
    bad = log.clone();
    bad.topics[1].replace_range(2..3, "1");
    assert!(normalize(&bad).is_err());
    let mut bad_pool = pool.clone();
    bad_pool.base_decimals = 29;
    assert!(normalize_v2_swap("WETH-USDC", &bad_pool, V3BaseToken::Token1, &log, &block).is_err());
}
