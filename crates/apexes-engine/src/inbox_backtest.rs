//! Replay a selected local inbox prefix without contacting a broker or trading.
use apexes_backtest::InMemoryMarketDataSource;
use apexes_engine::launch_config::LaunchConfig;
use std::path::Path;

#[cfg(unix)]
use apexes_core::{AssetClass, MarketEvent, MarketType, Venue};
#[cfg(unix)]
use apexes_engine::{jetstream_inbox::InboxSelection, launch_config::SessionMode};

#[cfg(unix)]
fn validate_mode(config: &LaunchConfig, selection: &InboxSelection) -> Result<(), String> {
    if !matches!(config.mode, SessionMode::Backtest { .. }) {
        return Err("JetStream inbox replay requires Backtest mode".into());
    }
    let [instrument] = config.instruments.as_slice() else {
        return Err("inbox replay requires one instrument".into());
    };
    if instrument.venue != Venue::Binance
        || instrument.market_type != MarketType::Crypto
        || instrument.asset_class != AssetClass::Spot
        || instrument.symbol != selection.symbol
    {
        return Err("inbox does not match the single Binance Spot instrument".into());
    }
    if config.event_latency.is_some()
        || config.simulated_depth.is_some()
        || config.live_observation.is_some()
    {
        return Err(
            "inbox trade-only replay does not support depth or observation latency policies".into(),
        );
    }
    Ok(())
}

#[cfg(unix)]
fn trades(
    events: impl IntoIterator<Item = MarketEvent>,
    range: &std::ops::Range<chrono::NaiveDate>,
) -> Result<InMemoryMarketDataSource, String> {
    let events = events.into_iter().filter(|event| matches!(event, MarketEvent::Trade(trade) if range.contains(&trade.timestamp.date_naive()))).collect::<Vec<_>>();
    if events.is_empty() {
        return Err("selected inbox prefix contains no trades within the UTC date range".into());
    }
    Ok(InMemoryMarketDataSource::new(events))
}

pub fn prepare(
    config: &LaunchConfig,
    path: Option<&Path>,
) -> Result<Option<InMemoryMarketDataSource>, String> {
    let Some(path) = path else {
        return Ok(None);
    };
    #[cfg(not(unix))]
    {
        let _ = (config, path);
        Err("inbox replay requires Unix-local storage".into())
    }
    #[cfg(unix)]
    {
        let selection = InboxSelection::load(path)?;
        validate_mode(config, &selection)?;
        let SessionMode::Backtest { date_range, .. } = &config.mode else {
            return Err("inbox replay requires Backtest mode".into());
        };
        let inbox = selection.open()?;
        if inbox.high_water()? < u64::from(selection.prefix_count) {
            return Err("selected inbox prefix is incomplete".into());
        }
        let events = (1..=u64::from(selection.prefix_count))
            .map(|seq| inbox.event(seq)?.ok_or("missing inbox event".into()))
            .collect::<Result<Vec<_>, String>>()?;
        Ok(Some(trades(events, date_range)?))
    }
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use crate::tests::{sample_instrument, sample_launch_config};
    use apexes_backtest::HistoricalMarketDataSource;
    use apexes_core::{TradeEvent, binance_network::BinanceNetwork};
    use apexes_message_bus::inbox::ConsumerInbox;
    use chrono::{NaiveDate, TimeZone, Utc};
    use rust_decimal_macros::dec;

    fn selection(path: &Path) -> InboxSelection {
        InboxSelection {
            network: BinanceNetwork::Testnet,
            symbol: "BTCUSDT".into(),
            stream: "binance-testnet-market".into(),
            producer: "binance-testnet-feed".into(),
            durable: "engine-1".into(),
            inbox_dir: path.into(),
            prefix_count: 2,
        }
    }
    fn config() -> LaunchConfig {
        let start = NaiveDate::from_ymd_opt(2026, 12, 1).unwrap();
        let mut config = sample_launch_config(SessionMode::Backtest {
            date_range: start..start.succ_opt().unwrap(),
            clickhouse_url: "http://127.0.0.1:1".into(),
        });
        config.instruments = vec![sample_instrument("BTCUSDT", Venue::Binance)];
        config
    }
    fn trade(day: u32, hour: u32, id: &str) -> MarketEvent {
        MarketEvent::Trade(TradeEvent {
            symbol: "BTCUSDT".into(),
            venue: Venue::Binance,
            price: dec!(123.45),
            quantity: dec!(0.001),
            side: None,
            trade_id: Some(id.into()),
            timestamp: Utc.with_ymd_and_hms(2026, 12, day, hour, 0, 0).unwrap(),
        })
    }
    #[tokio::test]
    async fn selects_only_trades_in_range_and_preserves_equal_time_order() {
        let config = config();
        let SessionMode::Backtest { date_range, .. } = config.mode else {
            panic!("backtest expected")
        };
        let first = trade(1, 1, "first");
        let second = trade(1, 1, "second");
        let later = trade(1, 2, "later");
        let outside = trade(2, 0, "outside");
        let tick = MarketEvent::Tick(apexes_core::Tick {
            symbol: "BTCUSDT".into(),
            venue: Venue::Binance,
            bid_price: dec!(120),
            bid_size: dec!(1),
            ask_price: dec!(121),
            ask_size: dec!(1),
            timestamp: Utc.with_ymd_and_hms(2026, 12, 1, 1, 0, 0).unwrap(),
        });
        let source = trades(
            vec![
                later.clone(),
                first.clone(),
                outside.clone(),
                second.clone(),
                tick,
            ],
            &date_range,
        )
        .unwrap();
        assert_eq!(source.events().await.unwrap(), vec![first, second, later]);
        assert!(trades(vec![outside], &date_range).is_err());
    }
    #[test]
    fn refuses_incomplete_prefix_and_mismatched_mode_before_replay() {
        let root = tempfile::tempdir().unwrap();
        let dir = root.path().join("inbox");
        std::fs::create_dir(&dir).unwrap();
        let selected = selection(&dir);
        let mut config = config();
        assert!(validate_mode(&config, &selected).is_ok());
        assert!(prepare(&config, None).unwrap().is_none());
        let path = root.path().join("selection.json");
        std::fs::write(&path, serde_json::to_vec(&serde_json::json!({"network":"testnet","symbol":"BTCUSDT","stream":"binance-testnet-market","producer":"binance-testnet-feed","durable":"engine-1","inbox_dir":dir,"prefix_count":2})).unwrap()).unwrap();
        let inbox =
            ConsumerInbox::create(&dir, selected.scope().unwrap(), selected.durable.clone())
                .unwrap();
        drop(inbox);
        let error = prepare(&config, Some(&path)).err().unwrap();
        assert!(error.contains("incomplete"), "{error}");
        config.instruments[0].symbol = "ETHUSDT".into();
        assert!(validate_mode(&config, &selected).is_err());
        config.mode = SessionMode::Paper;
        assert!(validate_mode(&config, &selected).is_err());
    }
}
