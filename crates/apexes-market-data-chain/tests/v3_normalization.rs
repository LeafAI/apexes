use apexes_core::{ChainBlockHeader, DexPool, Side, Venue};
use apexes_market_data_chain::{EthLog, V3BaseToken, normalize_v3_swap};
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
        serde_json::from_str(include_str!("fixtures/uniswap-v3-finalized-swap.json")).unwrap();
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
fn recorded_swap_normalizes_both_explicit_orientations() {
    let (mut pool, log, block) = fixture();
    let trade = normalize_v3_swap("WETH-USDC", &pool, V3BaseToken::Token1, &log, &block).unwrap();
    assert_eq!(trade.symbol, "WETH-USDC");
    assert_eq!(trade.venue, Venue::EthereumMainnet);
    assert_eq!(trade.side, Some(Side::Sell));
    assert_eq!(trade.quantity, dec!(0.639651874232580124));
    assert_eq!(trade.price.round_dp(12), dec!(1651.330746536566));
    assert_eq!(trade.timestamp, block.timestamp);
    assert_eq!(
        trade.trade_id.as_deref(),
        Some("eth:1:0x3711bb6a641d607d626332df8dc84c0a6f243e089309aa809dec404c24693171:500")
    );

    std::mem::swap(&mut pool.base_decimals, &mut pool.quote_decimals);
    let reversed =
        normalize_v3_swap("USDC-WETH", &pool, V3BaseToken::Token0, &log, &block).unwrap();
    assert_eq!(reversed.side, Some(Side::Buy));
    assert_eq!(reversed.quantity, dec!(1056.276807));
    assert_eq!(reversed.price.round_dp(12), dec!(0.000605572204));
    assert_eq!(reversed.trade_id, trade.trade_id);
}

#[test]
fn rejects_invalid_identity_shape_and_amounts() {
    let (pool, log, block) = fixture();
    let normalize = |candidate: &EthLog| {
        normalize_v3_swap("WETH-USDC", &pool, V3BaseToken::Token1, candidate, &block)
    };
    let mut bad = log.clone();
    bad.block_number += 1;
    assert!(normalize(&bad).is_err());
    let mut bad = log.clone();
    bad.address = "0x0000000000000000000000000000000000000000".into();
    assert!(normalize(&bad).is_err());
    let mut bad = log.clone();
    bad.transaction_hash = "0x12".into();
    assert!(normalize(&bad).is_err());
    let mut bad = log.clone();
    bad.topics[0] = bad.topics[1].clone();
    assert!(normalize(&bad).is_err());
    let mut bad = log.clone();
    bad.topics[1].replace_range(2..3, "1");
    assert!(normalize(&bad).is_err());
    let mut bad = log.clone();
    bad.data.replace_range(3..4, "é");
    assert!(normalize(&bad).is_err());
    let mut bad = log.clone();
    bad.data.truncate(128);
    assert!(normalize(&bad).is_err());
    let mut bad = log.clone();
    bad.data.replace_range(130..131, "1");
    assert!(normalize(&bad).is_err());
    let mut bad = log.clone();
    bad.data.replace_range(194..195, "1");
    assert!(normalize(&bad).is_err());
    let mut bad = log.clone();
    bad.data.replace_range(258..259, "f");
    assert!(normalize(&bad).is_err());
    let mut bad = log.clone();
    bad.data.replace_range(2..66, &"0".repeat(64));
    assert!(normalize(&bad).is_err());
    let mut bad = log.clone();
    bad.data.replace_range(2..66, &format!("{:064x}", 1));
    assert!(normalize(&bad).is_err());
    // Negative i256 just outside the signed i128 range: the truncated
    // low half is positive, despite the high half being all ff.
    let mut bad = log.clone();
    bad.data
        .replace_range(2..66, &format!("{}7{}", "f".repeat(32), "f".repeat(31)));
    assert!(normalize(&bad).is_err());
    let mut invalid_pool = pool.clone();
    invalid_pool.base_decimals = 29;
    assert!(
        normalize_v3_swap(
            "WETH-USDC",
            &invalid_pool,
            V3BaseToken::Token1,
            &log,
            &block
        )
        .is_err()
    );
}
