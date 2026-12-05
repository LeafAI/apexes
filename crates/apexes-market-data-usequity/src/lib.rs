//! US-equity ingestion (1.4.1/1.4.2). The explicit Alpaca IEX adapter
//! is separate from the legacy unconfigured provider. No SIP or L2 support.
pub mod alpaca;
pub mod provider;

pub use alpaca::AlpacaIexProvider;
pub use provider::UsEquityMarketDataProvider;
