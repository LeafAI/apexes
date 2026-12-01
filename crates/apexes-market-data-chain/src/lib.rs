//! Apexes crypto DEX/on-chain market data ingestion. Covers
//! `docs/FEATURES.md` rows 1.1.2/1.1.3/1.1.4. Genuinely real
//! implementation: real HTTP JSON-RPC requests and real WebSocket
//! subscriptions, developed and tested against
//! `https://ethereum-rpc.publicnode.com` / `wss://ethereum-rpc.publicnode.com`
//! (verified during design research to require no API key), but the
//! endpoint is always caller-configured, never hardcoded as a
//! default. Automated tests use `wiremock`/a hand-written mock
//! WebSocket server -- never the real `publicnode.com` endpoint. See
//! `docs/superpowers/specs/2026-08-02-apexes-market-data-remaining-design.md`
//! for the full scope rationale.

mod archive;
pub mod config;
pub mod dex_provider;
pub mod eth_rpc_provider;
mod finalized_trades;
mod journal;
mod reconnect;
mod trade_reader;
mod v2_normalization;

pub use config::EthRpcConfig;
pub use dex_provider::{DexMarketDataProvider, V3BaseToken, normalize_v3_swap};
pub use eth_rpc_provider::{BlockBoundLog, EthLog, EthRpcProvider, FinalizedLogBatch};
pub use finalized_trades::{
    FinalizedV2EventBatch, FinalizedV2TradeBatch, FinalizedV3EventBatch, FinalizedV3TradeBatch,
    SwapProtocol, V2DeliveryStop, V2TradeConfig, V2TradePoller, V3DeliveryStop, V3Token,
    V3TradeConfig, V3TradePoller,
};

pub use journal::{FinalizedTradeJournal, finalized_dex_source_id};
pub use v2_normalization::{V2_SWAP_EVENT_TOPIC0, normalize_v2_swap};

pub use reconnect::JournalPollingConfig;

pub use archive::{FinalizedDexTail, archive_finalized_dex, read_finalized_dex_prefix};

pub use trade_reader::FinalizedDexTradeReader;
