//! Feature 1.1.2: opt-in single-pool finalized V2/V3 trade polling.
//! Each call returns a whole batch or an error. The consumer owns its
//! anchor and advances it only after durable consumption.

use crate::FinalizedTradeJournal;
use crate::reconnect::{JournalPollingConfig, PollError, run_journal};
use crate::{
    EthRpcProvider, V2_SWAP_EVENT_TOPIC0, V3BaseToken, dex_provider::SWAP_EVENT_TOPIC0,
    normalize_v2_swap, normalize_v3_swap,
};
use apexes_core::{ChainBlockHeader, DexPool, MarketEvent, TradeEvent};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::path::Path;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct V3Token {
    pub address: String,
    pub decimals: u8,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct V3TradeConfig {
    pub symbol: String,
    pub pool_address: String,
    pub base: V3Token,
    pub quote: V3Token,
    pub base_token: V3BaseToken,
}

#[derive(Debug, Clone, PartialEq)]
pub struct FinalizedV3TradeBatch {
    pub anchor: ChainBlockHeader,
    pub finalized_tip: ChainBlockHeader,
    /// Includes empty blocks so a consumer can advance without trades.
    pub headers: Vec<ChainBlockHeader>,
    pub trades: Vec<TradeEvent>,
}

impl FinalizedV3TradeBatch {
    /// Candidate next anchor, not an acknowledgment or persistence operation.
    pub fn next_anchor(&self) -> &ChainBlockHeader {
        self.headers.last().unwrap_or(&self.anchor)
    }
}

/// An ordered, complete batch offered to an acknowledging consumer.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct FinalizedV3EventBatch {
    pub anchor: ChainBlockHeader,
    pub finalized_tip: ChainBlockHeader,
    pub headers: Vec<ChainBlockHeader>,
    pub events: Vec<MarketEvent>,
}

impl FinalizedV3EventBatch {
    pub fn next_anchor(&self) -> &ChainBlockHeader {
        self.headers.last().unwrap_or(&self.anchor)
    }
}

/// Why a finite delivery operation stopped successfully.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum V3DeliveryStop {
    CaughtUp,
    BatchLimit,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum SwapProtocol {
    V2,
    V3,
}

pub struct V3TradePoller {
    rpc: EthRpcProvider,
    config: V3TradeConfig,
    protocol: SwapProtocol,
}

/// V2 uses the same token metadata, explicit orientation and batch
/// representation as V3; only the event topic and ABI differ.
pub type V2TradeConfig = V3TradeConfig;
pub type FinalizedV2TradeBatch = FinalizedV3TradeBatch;
pub type FinalizedV2EventBatch = FinalizedV3EventBatch;
pub type V2DeliveryStop = V3DeliveryStop;

/// Explicit V2 entry point; never auto-detect or fall back to V3.
pub struct V2TradePoller(V3TradePoller);

impl V2TradePoller {
    pub fn new(rpc: EthRpcProvider, config: V2TradeConfig) -> Result<Self, String> {
        V3TradePoller::with_protocol(rpc, config, SwapProtocol::V2).map(Self)
    }

    pub fn open_journal(
        &self,
        directory: &Path,
        initial: ChainBlockHeader,
    ) -> Result<FinalizedTradeJournal, String> {
        self.0.open_journal(directory, initial)
    }

    pub async fn deliver_to_journal(
        &self,
        journal: &mut FinalizedTradeJournal,
        max_blocks: u64,
        max_batches: u8,
    ) -> Result<V2DeliveryStop, String> {
        self.0
            .deliver_to_journal(journal, max_blocks, max_batches)
            .await
    }

    /// Run a bounded journal polling session with transport recovery.
    pub async fn run_journal(
        &self,
        journal: &mut FinalizedTradeJournal,
        config: JournalPollingConfig,
    ) -> Result<(), String> {
        self.0.run_journal(journal, config).await
    }

    /// Same bounded, all-or-nothing contract as V3 polling.
    pub async fn poll(
        &self,
        anchor: &ChainBlockHeader,
        max_blocks: u64,
    ) -> Result<FinalizedV2TradeBatch, String> {
        self.0.poll(anchor, max_blocks).await
    }

    /// Advance only after complete sink acknowledgment, including empty blocks.
    pub async fn deliver(
        &self,
        anchor: &mut ChainBlockHeader,
        max_blocks: u64,
        max_batches: u8,
        sink: impl FnMut(&FinalizedV2EventBatch) -> Result<(), String>,
    ) -> Result<V2DeliveryStop, String> {
        self.0.deliver(anchor, max_blocks, max_batches, sink).await
    }
}

pub(crate) fn validate_trade_config(
    config: &V3TradeConfig,
    protocol: SwapProtocol,
) -> Result<(), String> {
    if config.symbol.trim().is_empty()
        || !valid_address(&config.pool_address)
        || !valid_address(&config.base.address)
        || !valid_address(&config.quote.address)
        || config
            .base
            .address
            .eq_ignore_ascii_case(&config.quote.address)
        || config.base.decimals > 28
        || config.quote.decimals > 28
    {
        return Err(match protocol {
            SwapProtocol::V2 => "invalid V2 trade configuration",
            SwapProtocol::V3 => "invalid V3 trade configuration",
        }
        .into());
    }
    Ok(())
}

fn valid_address(s: &str) -> bool {
    s.strip_prefix("0x").is_some_and(|v| {
        v.len() == 40 && v.bytes().all(|b| b.is_ascii_hexdigit()) && v.bytes().any(|b| b != b'0')
    })
}

fn word(value: &Value) -> Result<&str, String> {
    value
        .as_str()
        .and_then(|s| s.strip_prefix("0x"))
        .filter(|s| s.len() == 64 && s.bytes().all(|b| b.is_ascii_hexdigit()))
        .ok_or_else(|| "invalid ABI metadata word".into())
}

impl V3TradePoller {
    pub fn new(rpc: EthRpcProvider, config: V3TradeConfig) -> Result<Self, String> {
        Self::with_protocol(rpc, config, SwapProtocol::V3)
    }

    fn with_protocol(
        rpc: EthRpcProvider,
        config: V3TradeConfig,
        protocol: SwapProtocol,
    ) -> Result<Self, String> {
        validate_trade_config(&config, protocol)?;
        Ok(Self {
            rpc,
            config,
            protocol,
        })
    }

    /// Open or recover an exclusively owned, source-bound journal.
    pub fn open_journal(
        &self,
        directory: &Path,
        initial: ChainBlockHeader,
    ) -> Result<FinalizedTradeJournal, String> {
        FinalizedTradeJournal::open(directory, self.protocol, &self.config, initial)
    }

    /// Deliver finite batches with the journal as the acknowledging sink.
    pub async fn deliver_to_journal(
        &self,
        journal: &mut FinalizedTradeJournal,
        max_blocks: u64,
        max_batches: u8,
    ) -> Result<V3DeliveryStop, String> {
        journal.check_source(self.protocol, &self.config)?;
        journal.recover()?;
        let mut anchor = journal.anchor().clone();
        self.deliver(&mut anchor, max_blocks, max_batches, |batch| {
            journal.accept(batch)
        })
        .await
    }

    /// Run a caller-owned polling session. Only transient RPC transport
    /// failures are retried; invalid data and journal errors stop the session.
    pub async fn run_journal(
        &self,
        journal: &mut FinalizedTradeJournal,
        config: JournalPollingConfig,
    ) -> Result<(), String> {
        journal.check_source(self.protocol, &self.config)?;
        run_journal(self, journal, config).await
    }

    /// Deliver at most 16 batches of at most eight finalized blocks each.
    /// The sink must acknowledge durable, idempotent acceptance of the
    /// entire batch before the caller-owned anchor can advance. An error
    /// leaves that anchor at the last acknowledged batch, even if an
    /// earlier batch succeeded. Ambiguous sink failures may replay IDs.
    /// This finite operation never sleeps, retries or starts a task.
    pub async fn deliver(
        &self,
        anchor: &mut ChainBlockHeader,
        max_blocks: u64,
        max_batches: u8,
        mut sink: impl FnMut(&FinalizedV3EventBatch) -> Result<(), String>,
    ) -> Result<V3DeliveryStop, String> {
        if !(1..=8).contains(&max_blocks) || !(1..=16).contains(&max_batches) {
            return Err(match self.protocol {
                SwapProtocol::V2 => "invalid V2 delivery budget",
                SwapProtocol::V3 => "invalid V3 delivery budget",
            }
            .into());
        }
        for _ in 0..max_batches {
            let batch = self.poll(anchor, max_blocks).await?;
            if batch.headers.is_empty() {
                return Ok(V3DeliveryStop::CaughtUp);
            }
            let delivery = FinalizedV3EventBatch {
                anchor: batch.anchor,
                finalized_tip: batch.finalized_tip,
                headers: batch.headers,
                events: batch.trades.into_iter().map(MarketEvent::Trade).collect(),
            };
            sink(&delivery)?;
            *anchor = delivery.next_anchor().clone();
            if anchor.block_number == delivery.finalized_tip.block_number {
                return Ok(V3DeliveryStop::CaughtUp);
            }
        }
        Ok(V3DeliveryStop::BatchLimit)
    }

    async fn call(
        &self,
        to: &str,
        selector: &str,
        block: &ChainBlockHeader,
    ) -> Result<Value, PollError> {
        self.rpc
            .bounded_rpc(
                "eth_call",
                json!([
                    {"to": to, "data": selector},
                    {"blockHash": block.block_hash, "requireCanonical": true}
                ]),
            )
            .await
    }

    async fn verify_metadata(&self, block: &ChainBlockHeader) -> Result<(), PollError> {
        let (token0, token1) = match self.config.base_token {
            V3BaseToken::Token0 => (&self.config.base, &self.config.quote),
            V3BaseToken::Token1 => (&self.config.quote, &self.config.base),
        };
        for (selector, expected) in [("0x0dfe1681", token0), ("0xd21220a7", token1)] {
            let value = self
                .call(&self.config.pool_address, selector, block)
                .await?;
            let raw = word(&value)?;
            if !raw[..24].bytes().all(|b| b == b'0')
                || !raw[24..].eq_ignore_ascii_case(&expected.address[2..])
            {
                return Err("pool token identity or orientation mismatch".into());
            }
        }
        for token in [&self.config.base, &self.config.quote] {
            let value = self.call(&token.address, "0x313ce567", block).await?;
            let raw = word(&value)?;
            if !raw[..62].bytes().all(|b| b == b'0')
                || u8::from_str_radix(&raw[62..], 16).ok() != Some(token.decimals)
            {
                return Err("token decimal scale mismatch".into());
            }
        }
        Ok(())
    }

    /// Poll at most eight finalized blocks. No hidden cursor, automatic
    /// retry, or partial delivery. Repeating the same anchor can return
    /// the same trade identities; consumers own acknowledgment/dedup.
    pub async fn poll(
        &self,
        anchor: &ChainBlockHeader,
        max_blocks: u64,
    ) -> Result<FinalizedV3TradeBatch, String> {
        self.poll_inner(anchor, max_blocks)
            .await
            .map_err(PollError::message)
    }

    pub(crate) async fn poll_inner(
        &self,
        anchor: &ChainBlockHeader,
        max_blocks: u64,
    ) -> Result<FinalizedV3TradeBatch, PollError> {
        let batch = self
            .rpc
            .fetch_finalized_log_batch_inner(
                anchor,
                &self.config.pool_address,
                match self.protocol {
                    SwapProtocol::V2 => V2_SWAP_EVENT_TOPIC0,
                    SwapProtocol::V3 => SWAP_EVENT_TOPIC0,
                },
                max_blocks,
            )
            .await?;
        let pool = DexPool {
            pool_address: self.config.pool_address.clone(),
            base_decimals: self.config.base.decimals,
            quote_decimals: self.config.quote.decimals,
        };
        let mut trades = Vec::with_capacity(batch.logs.len());
        let mut logs = batch.logs.iter().peekable();
        for header in &batch.headers {
            if logs
                .peek()
                .is_some_and(|entry| entry.log.block_number == header.block_number)
            {
                self.verify_metadata(header).await?;
            }
            while let Some(entry) = logs
                .peek()
                .filter(|entry| entry.log.block_number == header.block_number)
            {
                if entry.block_hash != header.block_hash {
                    return Err("log block hash mismatch".into());
                }
                let normalize = match self.protocol {
                    SwapProtocol::V2 => normalize_v2_swap,
                    SwapProtocol::V3 => normalize_v3_swap,
                };
                trades.push(normalize(
                    &self.config.symbol,
                    &pool,
                    self.config.base_token,
                    &entry.log,
                    header,
                )?);
                let _ = logs.next();
            }
        }
        if logs.next().is_some() {
            return Err("log outside finalized headers".into());
        }
        Ok(FinalizedV3TradeBatch {
            anchor: anchor.clone(),
            finalized_tip: batch.finalized_tip,
            headers: batch.headers,
            trades,
        })
    }
}
