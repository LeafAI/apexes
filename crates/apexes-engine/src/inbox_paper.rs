//! Explicit finite Paper input: a fresh simulation, not a live tail or recovery.
use apexes_core::MarketEvent;
use apexes_engine::launch_config::LaunchConfig;
use std::path::Path;

#[cfg(unix)]
use apexes_core::{AssetClass, MarketType, Venue};
#[cfg(unix)]
use apexes_engine::{jetstream_inbox::InboxSelection, launch_config::SessionMode};

#[cfg(unix)]
fn validate(config: &LaunchConfig, selection: &InboxSelection) -> Result<(), String> {
    if !matches!(config.mode, SessionMode::Paper) {
        return Err("finite inbox paper source requires Paper mode".into());
    }
    let [instrument] = config.instruments.as_slice() else {
        return Err("inbox paper source requires one instrument".into());
    };
    if instrument.venue != Venue::Binance
        || instrument.market_type != MarketType::Crypto
        || instrument.asset_class != AssetClass::Spot
        || instrument.symbol != selection.symbol
    {
        return Err("inbox paper source requires matching Binance Spot instrument".into());
    }
    if config.live_observation.is_some()
        || config.event_latency.is_some()
        || config.simulated_depth.is_some()
    {
        return Err(
            "finite inbox paper source has no qualified observation timing or depth policy".into(),
        );
    }
    Ok(())
}

pub fn prepare(
    config: &LaunchConfig,
    path: Option<&Path>,
) -> Result<Option<Vec<MarketEvent>>, String> {
    let Some(path) = path else {
        return Ok(None);
    };
    #[cfg(not(unix))]
    {
        let _ = (config, path);
        Err("finite inbox paper source requires Unix-local storage".into())
    }
    #[cfg(unix)]
    {
        let selection = InboxSelection::load(path)?;
        validate(config, &selection)?;
        let events = selection.read_prefix()?;
        if events
            .iter()
            .any(|event| !matches!(event, MarketEvent::Trade(_) | MarketEvent::Tick(_)))
        {
            return Err("finite inbox paper source supports only trades and ticks; depth continuity is unqualified".into());
        }
        Ok(Some(events))
    }
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use crate::tests::{sample_instrument, sample_launch_config};
    use apexes_message_bus::inbox::ConsumerInbox;
    #[test]
    fn selection_fails_closed_before_paper_session() {
        let root = tempfile::tempdir().unwrap();
        let dir = root.path().join("inbox");
        std::fs::create_dir(&dir).unwrap();
        let path = root.path().join("selection.json");
        std::fs::write(&path, serde_json::to_vec(&serde_json::json!({"network":"testnet","symbol":"BTCUSDT","stream":"binance-testnet-market","producer":"binance-testnet-feed","durable":"engine-1","inbox_dir":dir,"prefix_count":2})).unwrap()).unwrap();
        let selection = InboxSelection::load(&path).unwrap();
        let inbox =
            ConsumerInbox::create(&dir, selection.scope().unwrap(), selection.durable.clone())
                .unwrap();
        drop(inbox);
        let mut config = sample_launch_config(SessionMode::Paper);
        config.instruments = vec![sample_instrument("BTCUSDT", Venue::Binance)];
        assert!(prepare(&config, None).unwrap().is_none());
        assert!(
            prepare(&config, Some(&path))
                .err()
                .unwrap()
                .contains("incomplete")
        );
        config.instruments[0].symbol = "ETHUSDT".into();
        assert!(
            prepare(&config, Some(&path))
                .err()
                .unwrap()
                .contains("matching")
        );
        config.instruments[0].symbol = "BTCUSDT".into();
        config.mode = SessionMode::Backtest {
            date_range: chrono::NaiveDate::from_ymd_opt(2026, 12, 1).unwrap()
                ..chrono::NaiveDate::from_ymd_opt(2026, 12, 2).unwrap(),
            clickhouse_url: "http://127.0.0.1:1".into(),
        };
        assert!(
            prepare(&config, Some(&path))
                .err()
                .unwrap()
                .contains("Paper mode")
        );
    }
}
