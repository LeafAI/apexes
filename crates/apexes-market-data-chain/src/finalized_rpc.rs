//! Feature 1.1.2: bounded, provider-attested finalized range acquisition.
//! This is a finite read operation, not a completeness proof or a poller.

use super::{EthLog, EthRpcProvider};
use crate::reconnect::PollError;
use apexes_core::ChainBlockHeader;
use chrono::{DateTime, Utc};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{collections::BTreeMap, time::Duration};

const MAX_BLOCKS: u64 = 8;
const MAX_LOGS: usize = 4096;
const MAX_RESPONSE_BYTES: usize = 2 * 1024 * 1024;

/// Retain the block hash that the legacy EthLog projection discards.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BlockBoundLog {
    pub block_hash: String,
    pub log: EthLog,
}

/// All-or-nothing batch. Headers and logs are sorted by block height and
/// log index. The caller may advance its anchor only after durable use.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FinalizedLogBatch {
    pub finalized_tip: ChainBlockHeader,
    pub headers: Vec<ChainBlockHeader>,
    pub logs: Vec<BlockBoundLog>,
}

fn fixed_hex(value: &str, len: usize) -> bool {
    value
        .strip_prefix("0x")
        .is_some_and(|s| s.len() == len * 2 && s.bytes().all(|b| b.is_ascii_hexdigit()))
}

fn hex_quantity(value: &str) -> Result<u64, String> {
    let hex = value.strip_prefix("0x").ok_or("missing quantity prefix")?;
    if hex.is_empty()
        || (hex.len() > 1 && hex.starts_with('0'))
        || !hex.bytes().all(|b| b.is_ascii_hexdigit())
    {
        return Err("invalid RPC hex quantity".into());
    }
    u64::from_str_radix(hex, 16).map_err(|_| "RPC quantity out of range".into())
}

fn parse_header(value: Value) -> Result<ChainBlockHeader, String> {
    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct Raw {
        number: String,
        hash: String,
        parent_hash: String,
        timestamp: String,
    }
    let raw: Raw = serde_json::from_value(value).map_err(|_| "invalid block response")?;
    if !fixed_hex(&raw.hash, 32) || !fixed_hex(&raw.parent_hash, 32) {
        return Err("invalid block identity".into());
    }
    let seconds =
        i64::try_from(hex_quantity(&raw.timestamp)?).map_err(|_| "timestamp out of range")?;
    let timestamp = DateTime::<Utc>::from_timestamp(seconds, 0).ok_or("invalid timestamp")?;
    Ok(ChainBlockHeader {
        block_number: hex_quantity(&raw.number)?,
        block_hash: raw.hash.to_ascii_lowercase(),
        parent_hash: raw.parent_hash.to_ascii_lowercase(),
        timestamp,
    })
}

fn same_header(a: &ChainBlockHeader, b: &ChainBlockHeader) -> bool {
    a.block_number == b.block_number
        && a.block_hash.eq_ignore_ascii_case(&b.block_hash)
        && a.parent_hash.eq_ignore_ascii_case(&b.parent_hash)
        && a.timestamp == b.timestamp
}

fn parse_logs(
    value: Value,
    header: &ChainBlockHeader,
    address: &str,
    topic: &str,
) -> Result<Vec<BlockBoundLog>, String> {
    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct Raw {
        address: String,
        topics: Vec<String>,
        data: String,
        block_number: String,
        block_hash: String,
        transaction_hash: String,
        log_index: String,
        removed: bool,
    }
    let raw: Vec<Raw> = serde_json::from_value(value).map_err(|_| "invalid log response")?;
    if raw.len() > MAX_LOGS {
        return Err("log response exceeds batch bound".into());
    }
    let mut logs = BTreeMap::new();
    for item in raw {
        let block_number = hex_quantity(&item.block_number)?;
        let log_index = hex_quantity(&item.log_index)?;
        if item.removed
            || block_number != header.block_number
            || !item.block_hash.eq_ignore_ascii_case(&header.block_hash)
            || !item.address.eq_ignore_ascii_case(address)
            || !fixed_hex(&item.transaction_hash, 32)
            || item.topics.is_empty()
            || item.topics.len() > 4
            || !item.topics[0].eq_ignore_ascii_case(topic)
            || !item.topics.iter().all(|v| fixed_hex(v, 32))
            || !item.data.strip_prefix("0x").is_some_and(|v| {
                v.len().is_multiple_of(2) && v.bytes().all(|b| b.is_ascii_hexdigit())
            })
        {
            return Err("log outside canonical block/filter or malformed".into());
        }
        let log = BlockBoundLog {
            block_hash: header.block_hash.clone(),
            log: EthLog {
                address: item.address.to_ascii_lowercase(),
                topics: item.topics,
                data: item.data,
                block_number,
                transaction_hash: item.transaction_hash.to_ascii_lowercase(),
                log_index,
            },
        };
        if logs.insert(log_index, log).is_some() {
            return Err("duplicate log index in block".into());
        }
    }
    Ok(logs.into_values().collect())
}

impl EthRpcProvider {
    pub(crate) async fn bounded_rpc(
        &self,
        method: &str,
        params: Value,
    ) -> Result<Value, PollError> {
        let mut response = self
            .http_client
            .post(&self.config.http_url)
            .json(&json!({"jsonrpc":"2.0","id":1,"method":method,"params":params}))
            .timeout(Duration::from_secs(10))
            .send()
            .await
            .map_err(|error| {
                let message = format!("{method}: request failed");
                if error.is_connect() || error.is_timeout() || error.is_request() {
                    PollError::Transient(message)
                } else {
                    PollError::Fatal(message)
                }
            })?;
        if !response.status().is_success() {
            let status = response.status();
            let message = format!("{method}: HTTP {status}");
            return Err(match status.as_u16() {
                408 | 429 | 500 | 502 | 503 | 504 => PollError::Transient(message),
                _ => PollError::Fatal(message),
            });
        }
        let mut body = Vec::new();
        while let Some(chunk) = response
            .chunk()
            .await
            .map_err(|_| PollError::Transient("RPC body failed".into()))?
        {
            if chunk.len() > MAX_RESPONSE_BYTES - body.len() {
                return Err("RPC response exceeds byte bound".into());
            }
            body.extend_from_slice(&chunk);
        }
        let value: Value = serde_json::from_slice(&body).map_err(|_| "invalid RPC JSON")?;
        if value["jsonrpc"] != "2.0" || value["id"] != 1 || value.get("error").is_some() {
            return Err(format!("{method}: invalid or error RPC envelope").into());
        }
        value
            .get("result")
            .cloned()
            .ok_or_else(|| "missing RPC result".into())
    }

    async fn bounded_header(&self, tag: &str) -> Result<ChainBlockHeader, PollError> {
        parse_header(
            self.bounded_rpc("eth_getBlockByNumber", json!([tag, false]))
                .await?,
        )
        .map_err(Into::into)
    }

    /// Read the next 1..=8 finalized Ethereum mainnet blocks after a
    /// caller-established anchor. A failure returns no partial batch.
    /// Provider attestations are not independent chain or log completeness proofs.
    pub async fn fetch_finalized_log_batch(
        &self,
        anchor: &ChainBlockHeader,
        address: &str,
        topic0: &str,
        max_blocks: u64,
    ) -> Result<FinalizedLogBatch, String> {
        self.fetch_finalized_log_batch_inner(anchor, address, topic0, max_blocks)
            .await
            .map_err(PollError::message)
    }

    pub(crate) async fn fetch_finalized_log_batch_inner(
        &self,
        anchor: &ChainBlockHeader,
        address: &str,
        topic0: &str,
        max_blocks: u64,
    ) -> Result<FinalizedLogBatch, PollError> {
        if !(1..=MAX_BLOCKS).contains(&max_blocks)
            || !fixed_hex(address, 20)
            || !fixed_hex(topic0, 32)
            || !fixed_hex(&anchor.block_hash, 32)
            || !fixed_hex(&anchor.parent_hash, 32)
        {
            return Err("invalid range request or anchor".into());
        }
        if self.bounded_rpc("eth_chainId", json!([])).await? != "0x1" {
            return Err("not Ethereum mainnet".into());
        }
        let tip = self.bounded_header("finalized").await?;
        let observed = self
            .bounded_header(&format!("0x{:x}", anchor.block_number))
            .await?;
        if !same_header(anchor, &observed)
            || tip.block_number < anchor.block_number
            || (tip.block_number == anchor.block_number && !same_header(anchor, &tip))
        {
            return Err("finalized anchor mismatch or regression".into());
        }
        let end = tip
            .block_number
            .min(anchor.block_number.saturating_add(max_blocks));
        let mut batch = FinalizedLogBatch {
            finalized_tip: tip,
            headers: Vec::new(),
            logs: Vec::new(),
        };
        let mut previous = observed;
        while previous.block_number < end {
            let number = previous.block_number + 1;
            let header = self.bounded_header(&format!("0x{number:x}")).await?;
            if header.block_number != number
                || header.parent_hash != previous.block_hash
                || header.timestamp < previous.timestamp
                || (number == batch.finalized_tip.block_number
                    && !same_header(&header, &batch.finalized_tip))
            {
                return Err("noncontiguous finalized header".into());
            }
            let result = self
                .bounded_rpc(
                    "eth_getLogs",
                    json!([{
                        "blockHash": header.block_hash, "address": address, "topics": [topic0]
                    }]),
                )
                .await?;
            let logs = parse_logs(result, &header, address, topic0)?;
            if logs.len() > MAX_LOGS - batch.logs.len() {
                return Err("batch log limit exceeded".into());
            }
            batch.logs.extend(logs);
            previous = header.clone();
            batch.headers.push(header);
        }
        Ok(batch)
    }
}
