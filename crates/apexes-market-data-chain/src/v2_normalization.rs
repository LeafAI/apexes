//! Feature 1.1.2: strictly directional Uniswap V2 Swap normalization.
//! Multi-leg/flash-swap flows cannot be represented as one unambiguous
//! base/quote trade and are rejected, not netted or guessed.

use crate::{EthLog, V3BaseToken};
use apexes_core::{ChainBlockHeader, DexPool, Side, TradeEvent, Venue};
use rust_decimal::Decimal;

pub const V2_SWAP_EVENT_TOPIC0: &str =
    "0xd78ad95fa46c994b6551d0da85fc275fe613ce37657fb8d5e3d130840159d822";

fn prefixed_hex(value: &str, bytes: usize) -> bool {
    value
        .strip_prefix("0x")
        .is_some_and(|s| s.len() == bytes * 2 && s.bytes().all(|b| b.is_ascii_hexdigit()))
}

fn unsigned_word(word: &str) -> Result<i128, String> {
    // A quantity must fit Decimal's checked conversion below. Refuse
    // high bits rather than silently truncating an unsigned ABI word.
    if !word[..32].bytes().all(|b| b == b'0') {
        return Err("V2 amount exceeds supported range".into());
    }
    i128::from_str_radix(&word[32..], 16).map_err(|_| "V2 amount exceeds supported range".into())
}

/// Normalize a single directional V2 Swap. Like the V3 normalizer, the
/// caller must verify the pool token identities, decimals, orientation
/// and canonical block-hash binding independently. Reuse the explicit
/// token0/token1 orientation enum; it does not imply V3 ABI semantics.
pub fn normalize_v2_swap(
    symbol: &str,
    pool: &DexPool,
    base_token: V3BaseToken,
    log: &EthLog,
    block: &ChainBlockHeader,
) -> Result<TradeEvent, String> {
    if symbol.trim().is_empty()
        || !prefixed_hex(&pool.pool_address, 20)
        || !pool.pool_address.eq_ignore_ascii_case(&log.address)
        || !prefixed_hex(&log.transaction_hash, 32)
        || !prefixed_hex(&block.block_hash, 32)
        || log.block_number != block.block_number
        || log.topics.len() != 3
        || !log.topics[0].eq_ignore_ascii_case(V2_SWAP_EVENT_TOPIC0)
        || !log.topics[1..]
            .iter()
            .all(|topic| prefixed_hex(topic, 32) && topic[2..26].bytes().all(|b| b == b'0'))
        || !prefixed_hex(&log.data, 128)
    {
        return Err("invalid V2 swap identity or ABI shape".into());
    }
    let data = &log.data[2..];
    let amounts = [
        unsigned_word(&data[0..64])?,
        unsigned_word(&data[64..128])?,
        unsigned_word(&data[128..192])?,
        unsigned_word(&data[192..256])?,
    ];
    let (amount0, amount1, token0_sold) = match amounts {
        [a, 0, 0, b] if a > 0 && b > 0 => (a, b, true),
        [0, b, a, 0] if a > 0 && b > 0 => (a, b, false),
        _ => return Err("V2 swap must contain exactly one input and opposite-token output".into()),
    };
    let (base, quote, base_sold) = match base_token {
        V3BaseToken::Token0 => (amount0, amount1, token0_sold),
        V3BaseToken::Token1 => (amount1, amount0, !token0_sold),
    };
    let quantity = Decimal::try_from_i128_with_scale(base, u32::from(pool.base_decimals))
        .map_err(|_| "V2 base amount or decimals exceed Decimal range")?;
    let quote_quantity = Decimal::try_from_i128_with_scale(quote, u32::from(pool.quote_decimals))
        .map_err(|_| "V2 quote amount or decimals exceed Decimal range")?;
    let price = quote_quantity
        .checked_div(quantity)
        .filter(|p| *p > Decimal::ZERO)
        .ok_or("V2 price is zero or outside Decimal range")?;
    Ok(TradeEvent {
        symbol: symbol.to_owned(),
        venue: Venue::EthereumMainnet,
        price,
        quantity,
        side: Some(if base_sold { Side::Sell } else { Side::Buy }),
        trade_id: Some(format!(
            "eth:1:{}:{}",
            log.transaction_hash.to_ascii_lowercase(),
            log.log_index
        )),
        timestamp: block.timestamp,
    })
}
