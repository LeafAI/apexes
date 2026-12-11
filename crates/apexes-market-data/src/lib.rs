//! Apexes market data ingestion: real `apexes_core::MarketDataProvider`
//! implementations. This crate wires exchange-specific WebSocket feeds
//! (via `barter-data`) into Apexes's normalized `MarketEvent` model.

pub mod bar_aggregator;
pub mod depth_converter;
pub mod depth_task;
pub mod futures_demo;
pub mod futures_demo_history;
pub mod futures_demo_relay;
pub mod ingestion;
pub mod mark_price_task;
pub mod provider;
mod public_spot;
mod public_spot_depth;
pub mod raw_depth;
pub mod raw_depth_capture;
pub mod raw_depth_collector;
pub mod raw_trade_capture;
pub mod supervised;
pub mod symbol;
pub mod testnet;
pub mod ticker_task;
pub mod trade_task;

pub use futures_demo::BinanceFuturesDemoProvider;
pub use provider::BinanceMarketDataProvider;
