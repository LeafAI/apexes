//! Finite, opt-in raw market event capture through the durable producer outbox.
use apexes_core::{
    AssetClass, Instrument, MarketDataProvider, MarketType, Venue, binance_network::BinanceNetwork,
};
use apexes_message_bus::{
    durable::{DurablePublisher, DurableScope},
    outbox::ProducerOutbox,
};
use futures::StreamExt;
use serde::Deserialize;
use std::{
    fs::File,
    io::Read,
    path::{Path, PathBuf},
    time::Duration,
};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CaptureConfig {
    pub network: BinanceNetwork,
    pub symbol: String,
    pub stream: String,
    pub producer: String,
    pub outbox_dir: PathBuf,
    pub max_events: u16,
    pub idle_seconds: u16,
    pub publish_timeout_seconds: u16,
}

impl CaptureConfig {
    pub fn load(path: &Path) -> Result<Self, String> {
        let mut bytes = Vec::new();
        File::open(path)
            .and_then(|f| f.take(65537).read_to_end(&mut bytes))
            .map_err(|_| "read capture config")?;
        if bytes.len() > 65536 {
            return Err("capture config exceeds byte limit".into());
        }
        let config: Self = serde_json::from_slice(&bytes).map_err(|_| "invalid capture config")?;
        config.validate()?;
        Ok(config)
    }

    pub fn validate(&self) -> Result<(), String> {
        if self.symbol.is_empty()
            || self.symbol.len() > 32
            || !self
                .symbol
                .bytes()
                .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit())
            || !self.outbox_dir.is_absolute()
            || !(1..=1024).contains(&self.max_events)
            || !(1..=60).contains(&self.idle_seconds)
            || !(1..=30).contains(&self.publish_timeout_seconds)
        {
            return Err("invalid capture bounds, symbol or directory".into());
        }
        let _ = self.scope()?;
        Ok(())
    }

    /// Explicit network-qualified producer and stream names isolate the
    /// Spot mainnet from testnet, including when recovering a local outbox.
    pub fn scope(&self) -> Result<DurableScope, String> {
        let prefix = format!("binance-{}-", self.network);
        if !self.stream.starts_with(&prefix)
            || self.stream.len() == prefix.len()
            || !self.producer.starts_with(&prefix)
            || self.producer.len() == prefix.len()
        {
            return Err("stream and producer must use the selected network prefix".into());
        }
        DurableScope::new(
            self.stream.clone(),
            self.producer.clone(),
            Venue::Binance,
            self.symbol.clone(),
        )
    }

    pub fn instrument(&self) -> Result<Instrument, String> {
        Instrument::new(
            self.symbol.clone(),
            MarketType::Crypto,
            Venue::Binance,
            AssetClass::Spot,
            None,
            None,
            rust_decimal::Decimal::new(1, 2),
            rust_decimal::Decimal::new(1, 4),
            rust_decimal::Decimal::ONE,
        )
        .map_err(|_| "invalid capture instrument".into())
    }
}

/// Recover before subscribing, then stage and publish one observation at a
/// time. Any error stops capture; no implicit retry, replay or fallback.
/// The provider's own buffers/reconnect semantics remain unchanged.
pub async fn capture(
    config: &CaptureConfig,
    provider: &dyn MarketDataProvider,
    outbox: &mut ProducerOutbox,
    publisher: &dyn DurablePublisher,
    retry_pending: bool,
) -> Result<u16, String> {
    config.validate()?;
    if outbox.scope() != &config.scope()? {
        return Err("capture outbox scope mismatch".into());
    }
    if outbox.pending()?.is_some() {
        if outbox.pending_attempted()? {
            if !retry_pending {
                return Err(
                    "ambiguous pending event: explicit retry required before subscribing".into(),
                );
            }
            outbox.retry_pending(publisher).await?;
        } else {
            if retry_pending {
                return Err("pending event has not been attempted".into());
            }
            outbox.publish_pending(publisher).await?;
        }
    } else if retry_pending {
        return Err("no attempted pending event to retry".into());
    }
    let instrument = config.instrument()?;
    let idle = Duration::from_secs(config.idle_seconds.into());
    let mut events = tokio::time::timeout(idle, provider.subscribe(&[instrument]))
        .await
        .map_err(|_| "capture subscription deadline elapsed")?
        .map_err(|_| "capture subscription failed")?;
    for _ in 0..config.max_events {
        let event = tokio::time::timeout(idle, events.next())
            .await
            .map_err(|_| "capture observation deadline elapsed")?
            .ok_or("capture upstream ended before event limit")?;
        outbox.stage(event)?;
        outbox.publish_pending(publisher).await?;
    }
    Ok(config.max_events)
}

#[cfg(test)]
mod tests {
    use super::*;
    use apexes_core::{ApexesError, MarketEvent, TradeEvent};
    use apexes_message_bus::durable::{PreparedEvent, PublishReceipt};
    use async_trait::async_trait;
    use futures::{stream, stream::BoxStream};
    use rust_decimal_macros::dec;
    use std::sync::{
        Mutex,
        atomic::{AtomicUsize, Ordering},
    };

    fn config(path: &Path) -> CaptureConfig {
        CaptureConfig {
            network: BinanceNetwork::Testnet,
            symbol: "BTCUSDT".into(),
            stream: "binance-testnet-market".into(),
            producer: "binance-testnet-feed".into(),
            outbox_dir: path.into(),
            max_events: 2,
            idle_seconds: 1,
            publish_timeout_seconds: 1,
        }
    }
    fn event() -> MarketEvent {
        MarketEvent::Trade(TradeEvent {
            symbol: "BTCUSDT".into(),
            venue: Venue::Binance,
            price: dec!(123.45),
            quantity: dec!(0.001),
            side: None,
            trade_id: Some("trade-1".into()),
            timestamp: chrono::DateTime::from_timestamp(1700000000, 0).unwrap(),
        })
    }
    struct Provider {
        calls: AtomicUsize,
    }
    #[async_trait]
    impl MarketDataProvider for Provider {
        async fn subscribe(
            &self,
            instruments: &[Instrument],
        ) -> Result<BoxStream<'static, MarketEvent>, ApexesError> {
            assert_eq!(instruments.len(), 1);
            assert_eq!(instruments[0].symbol, "BTCUSDT");
            assert_eq!(instruments[0].asset_class, AssetClass::Spot);
            self.calls.fetch_add(1, Ordering::SeqCst);
            Ok(stream::iter(vec![event(), event(), event()]).boxed())
        }
    }
    struct Transport {
        fail: bool,
        ids: Mutex<Vec<String>>,
    }
    #[async_trait]
    impl DurablePublisher for Transport {
        async fn publish(&self, event: &PreparedEvent) -> Result<PublishReceipt, String> {
            self.ids.lock().unwrap().push(event.message_id());
            if self.fail {
                return Err("ambiguous transport failure".into());
            }
            Ok(PublishReceipt {
                stream: event.expected_stream().into(),
                stream_sequence: 1,
                duplicate: false,
            })
        }
    }
    #[tokio::test]
    async fn capture_recovers_before_subscribe_and_stops_on_failure() {
        let root = tempfile::tempdir().unwrap();
        let config = config(root.path());
        let scope = config.scope().unwrap();
        let mut outbox = ProducerOutbox::create(root.path(), scope.clone()).unwrap();
        let provider = Provider {
            calls: AtomicUsize::new(0),
        };
        let failure = Transport {
            fail: true,
            ids: Mutex::new(Vec::new()),
        };
        assert!(
            capture(&config, &provider, &mut outbox, &failure, false)
                .await
                .is_err()
        );
        assert_eq!(provider.calls.load(Ordering::SeqCst), 1);
        assert_eq!(outbox.high_water().unwrap(), 1);
        assert!(outbox.pending_attempted().unwrap());
        drop(outbox);
        let mut outbox = ProducerOutbox::open(root.path(), scope).unwrap();
        let success = Transport {
            fail: false,
            ids: Mutex::new(Vec::new()),
        };
        assert!(
            capture(&config, &provider, &mut outbox, &success, false)
                .await
                .is_err()
        );
        assert_eq!(provider.calls.load(Ordering::SeqCst), 1);
        assert!(success.ids.lock().unwrap().is_empty());
        assert_eq!(
            capture(&config, &provider, &mut outbox, &success, true)
                .await
                .unwrap(),
            2
        );
        assert_eq!(provider.calls.load(Ordering::SeqCst), 2);
        assert_eq!(
            *success.ids.lock().unwrap(),
            vec![
                "v1:binance-testnet-feed:1",
                "v1:binance-testnet-feed:2",
                "v1:binance-testnet-feed:3"
            ]
        );
        assert_eq!(outbox.high_water().unwrap(), 3);
        assert!(outbox.pending().unwrap().is_none());
    }
    #[test]
    fn network_namespace_and_bounds_are_explicit() {
        let root = tempfile::tempdir().unwrap();
        let mut config = config(root.path());
        assert!(config.validate().is_ok());
        config.network = BinanceNetwork::Mainnet;
        assert!(config.validate().is_err());
        config.network = BinanceNetwork::Testnet;
        config.max_events = 0;
        assert!(config.validate().is_err());
    }
}
