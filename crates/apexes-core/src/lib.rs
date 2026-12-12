//! Apexes core types: shared `Instrument`, `Order`, `Fill`, `MarketEvent`,
//! and `MarketDataProvider` used across backtest, paper, and live trading.
//!
//! This crate contains only data types and trait definitions — no gateway
//! implementations, no network I/O, no business logic beyond the
//! `OrderStatus` state machine.

pub mod account;
pub mod binance_network;
pub mod chain_data;
pub mod costs;
pub mod error;
pub mod fill;
pub mod instrument;
pub mod market_data;
pub mod order;
pub mod registry;
pub mod spot_wallet;
pub mod symbol_rules;
pub mod usdm_environment;
pub mod usdm_position_risk;
pub mod usdm_wallet;

pub use account::{FundMovement, FundMovementStatus, WalletId};
pub use chain_data::{ChainBlockHeader, ChainDataProvider, DexPool, PendingTransactionHash};
pub use costs::{FuturesFeeSchedule, SpotFeeSchedule};
pub use error::ApexesError;
pub use fill::{Fill, FillId};
pub use instrument::{AssetClass, Instrument, MarketType, Venue};
pub use market_data::{
    Bar, BarInterval, DepthSource, DepthSourceRange, DepthUpdate, FundingRateObservation,
    MarkPriceUpdate, MarketDataProvider, MarketEvent, PriceLevel, Tick, TradeEvent,
};
pub use order::{MarginMode, Order, OrderId, OrderStatus, OrderType, Side};
pub use spot_wallet::{SpotWalletBalance, SpotWalletObservation, SpotWalletSnapshot};
pub use symbol_rules::{Conformed, RuleViolation, SymbolRules};
pub use usdm_environment::{
    ParseUsdmEnvironmentError, UsdmEndpoints, UsdmEnvVars, UsdmEnvironment,
};
pub use usdm_position_risk::{UsdmPositionRiskObservation, UsdmPositionRiskRow};
pub use usdm_wallet::{UsdmWalletBalance, UsdmWalletObservation, UsdmWalletSnapshot};

pub mod funding_wire;
