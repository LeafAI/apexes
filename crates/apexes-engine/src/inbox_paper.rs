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

/// Explicitly selected direct input, or the existing gateway default.
pub enum PaperInput {
    Gateway,
    Finite(Vec<MarketEvent>),
    #[cfg(unix)]
    Tail(Box<apexes_engine::jetstream_inbox::InboxTail>),
}

pub async fn prepare_input(
    config: &LaunchConfig,
    finite: Option<&Path>,
    tail: Option<&Path>,
) -> Result<PaperInput, String> {
    if finite.is_some() && tail.is_some() {
        return Err("paper source selections are mutually exclusive".into());
    }
    let Some(path) = tail else {
        return Ok(match prepare(config, finite)? {
            Some(events) => PaperInput::Finite(events),
            None => PaperInput::Gateway,
        });
    };
    #[cfg(not(unix))]
    {
        let _ = (config, path);
        Err("inbox paper tail requires Unix-local storage".into())
    }
    #[cfg(unix)]
    {
        use apexes_engine::jetstream_inbox::{InboxTail, connect};
        let selection = InboxSelection::load(path)?;
        validate(config, &selection)?;
        let tail = InboxTail::bind(
            &selection,
            connect().await?,
            std::time::Duration::from_secs(3),
            5,
        )
        .await?;
        for sequence in 1..=tail
            .committed_prefix()?
            .min(u64::from(selection.prefix_count))
        {
            let event = tail
                .retained_event(sequence)?
                .ok_or("missing committed paper event")?;
            validate_event(&event)?;
        }
        Ok(PaperInput::Tail(Box::new(tail)))
    }
}

#[cfg(unix)]
fn validate_event(event: &MarketEvent) -> Result<(), String> {
    if !matches!(event, MarketEvent::Trade(_) | MarketEvent::Tick(_)) {
        return Err(
            "inbox paper source supports only trades and ticks; depth continuity is unqualified"
                .into(),
        );
    }
    Ok(())
}

#[cfg(unix)]
pub fn tail_stream(
    tail: Box<apexes_engine::jetstream_inbox::InboxTail>,
) -> impl futures::Stream<Item = Result<MarketEvent, apexes_core::ApexesError>> {
    futures::stream::unfold(Some(tail), |state| async move {
        let mut tail = state?;
        match tail.next_event().await {
            Ok(Some(event)) => match validate_event(&event) {
                Ok(()) => Some((Ok(event), Some(tail))),
                Err(reason) => Some((
                    Err(apexes_core::ApexesError::InvalidBacktestConfig { reason }),
                    None,
                )),
            },
            Ok(None) => None,
            Err(reason) => Some((
                Err(apexes_core::ApexesError::ConnectionFailed {
                    reason,
                    source_detail: None,
                }),
                None,
            )),
        }
    })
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
