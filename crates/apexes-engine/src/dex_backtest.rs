//! Feature 1.1.2: explicit single-pool, block-time historical backtest input.
use apexes_backtest::{
    FinalizedDexMarketDataSource, HistoricalMarketDataSource, InMemoryMarketDataSource,
};
use apexes_core::{AssetClass, ChainBlockHeader, MarketType, Venue};
use apexes_engine::launch_config::{LaunchConfig, SessionMode};
use apexes_market_data_chain::{
    FinalizedDexTradeReader, SwapProtocol, V3TradeConfig, finalized_dex_source_id,
};
use apexes_storage::FinalizedDexStore;
use serde::Deserialize;
use std::{io::Read, path::Path};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Selection {
    protocol: SwapProtocol,
    trade: V3TradeConfig,
    initial_anchor: ChainBlockHeader,
    batch_count: u16,
}

impl Selection {
    fn read(path: &Path) -> Result<Self, String> {
        let mut bytes = Vec::new();
        std::fs::File::open(path)
            .map_err(|_| "cannot open DEX backtest selection")?
            .take(65537)
            .read_to_end(&mut bytes)
            .map_err(|_| "cannot read DEX backtest selection")?;
        if bytes.len() > 65536 {
            return Err("DEX backtest selection exceeds 64 KiB".into());
        }
        serde_json::from_slice(&bytes).map_err(|_| "invalid DEX backtest selection JSON".into())
    }
}

fn validate_mode(config: &LaunchConfig, symbol: &str) -> Result<(), String> {
    if !matches!(config.mode, SessionMode::Backtest { .. }) {
        return Err("DEX archive selection requires Backtest mode".into());
    }
    let [instrument] = config.instruments.as_slice() else {
        return Err("DEX backtest requires exactly one instrument".into());
    };
    if instrument.venue != Venue::EthereumMainnet
        || instrument.market_type != MarketType::Crypto
        || instrument.asset_class != AssetClass::Spot
        || instrument.symbol != symbol
    {
        return Err("DEX archive does not match the single Ethereum spot instrument".into());
    }
    if config.event_latency.is_some()
        || config.simulated_depth.is_some()
        || config.live_observation.is_some()
    {
        return Err("DEX trade-only block-time replay does not support depth or observation latency policies".into());
    }
    Ok(())
}

/// Preflight before binding the session port or writing its PID. Load once
/// into the ordinary historical source; no network/legacy fallback on error.
pub async fn prepare(
    config: &LaunchConfig,
    path: Option<&Path>,
) -> Result<Option<InMemoryMarketDataSource>, String> {
    let Some(path) = path else {
        return Ok(None);
    };
    let selection = Selection::read(path)?;
    validate_mode(config, &selection.trade.symbol)?;
    let SessionMode::Backtest {
        date_range,
        clickhouse_url,
    } = &config.mode
    else {
        return Err("DEX backtest mode required".into());
    };
    let id = finalized_dex_source_id(
        selection.protocol,
        &selection.trade,
        &selection.initial_anchor,
    )?;
    let source = FinalizedDexMarketDataSource::new(
        FinalizedDexTradeReader::new(
            FinalizedDexStore::open_existing(clickhouse_url),
            id,
            selection.batch_count,
        ),
        date_range.clone(),
    );
    let events = source.events().await.map_err(|error| error.to_string())?;
    Ok(Some(InMemoryMarketDataSource::new(events)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tests::{sample_instrument, sample_launch_config};
    use chrono::NaiveDate;

    #[tokio::test]
    async fn absent_selection_preserves_legacy_mode() {
        let config = sample_launch_config(SessionMode::Paper);
        assert!(prepare(&config, None).await.unwrap().is_none());
    }

    #[test]
    fn refuses_live_multi_instrument_and_mismatched_selection() {
        let mut config = sample_launch_config(SessionMode::Paper);
        assert!(validate_mode(&config, "WETH-USDC").is_err());
        let start = NaiveDate::from_ymd_opt(2026, 12, 1).unwrap();
        config.mode = SessionMode::Backtest {
            date_range: start..start.succ_opt().unwrap(),
            clickhouse_url: "http://127.0.0.1:1".into(),
        };
        assert!(validate_mode(&config, "WETH-USDC").is_err());
        config.instruments = vec![sample_instrument("WETH-USDC", Venue::Binance)];
        assert!(validate_mode(&config, "WETH-USDC").is_err());
        config.instruments = vec![sample_instrument("WETH-USDC", Venue::EthereumMainnet)];
        assert!(validate_mode(&config, "other").is_err());
        assert!(validate_mode(&config, "WETH-USDC").is_ok());
    }
}
