//! Explicit local durable inbox selection and bounded broker capture.
use apexes_core::{MarketEvent, Venue, binance_network::BinanceNetwork};
use apexes_message_bus::{
    durable::DurableScope, inbox::ConsumerInbox, jetstream_consumer::JetStreamConsumer,
};
use serde::Deserialize;
use std::{
    fs::File,
    io::Read,
    path::{Path, PathBuf},
    time::Duration,
};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InboxSelection {
    pub network: BinanceNetwork,
    pub symbol: String,
    pub stream: String,
    pub producer: String,
    pub durable: String,
    pub inbox_dir: PathBuf,
    pub prefix_count: u16,
}

impl InboxSelection {
    pub fn load(path: &Path) -> Result<Self, String> {
        let mut bytes = Vec::new();
        File::open(path)
            .and_then(|f| f.take(65537).read_to_end(&mut bytes))
            .map_err(|_| "cannot read inbox selection")?;
        if bytes.len() > 65536 {
            return Err("inbox selection exceeds byte bound".into());
        }
        let selection: Self =
            serde_json::from_slice(&bytes).map_err(|_| "invalid inbox selection JSON")?;
        selection.scope()?;
        Ok(selection)
    }

    pub fn scope(&self) -> Result<DurableScope, String> {
        let prefix = format!("binance-{}-", self.network);
        if !self.inbox_dir.is_absolute()
            || !(1..=1024).contains(&self.prefix_count)
            || self.symbol.is_empty()
            || self.symbol.len() > 32
            || !self
                .symbol
                .bytes()
                .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit())
            || !self.stream.starts_with(&prefix)
            || self.stream.len() == prefix.len()
            || !self.producer.starts_with(&prefix)
            || self.producer.len() == prefix.len()
            || self.durable.is_empty()
            || self.durable.len() > 64
            || !self
                .durable
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
        {
            return Err("invalid inbox selection or network namespace".into());
        }
        DurableScope::new(
            self.stream.clone(),
            self.producer.clone(),
            Venue::Binance,
            self.symbol.clone(),
        )
    }

    pub fn open(&self) -> Result<ConsumerInbox, String> {
        ConsumerInbox::open(&self.inbox_dir, self.scope()?, self.durable.clone())
    }

    /// Read the explicitly selected contiguous prefix, not a broker tail.
    pub fn read_prefix(&self) -> Result<Vec<apexes_core::MarketEvent>, String> {
        let inbox = self.open()?;
        if inbox.high_water()? < u64::from(self.prefix_count) {
            return Err("selected inbox prefix is incomplete".into());
        }
        (1..=u64::from(self.prefix_count))
            .map(|seq| inbox.event(seq)?.ok_or("missing inbox event".into()))
            .collect()
    }
}

/// A bounded number of deliveries, counting exact redeliveries. Empty pull
/// ends the pass, not proof of completeness. Commit precedes broker ack.
pub async fn capture(
    inbox: &mut ConsumerInbox,
    consumer: &mut JetStreamConsumer,
    max_deliveries: u16,
) -> Result<u16, String> {
    if !(1..=1024).contains(&max_deliveries) {
        return Err("invalid inbox delivery bound".into());
    }
    let mut captured = 0;
    for _ in 0..max_deliveries {
        let Some(delivery) = consumer.next().await? else {
            break;
        };
        inbox.commit_and_ack(delivery).await?;
        captured += 1;
    }
    Ok(captured)
}

/// Network-qualified engine adapter to the shared durable tail.
pub struct InboxTail(apexes_message_bus::inbox::InboxTail);

impl InboxTail {
    /// Bind a pre-provisioned durable and lock its existing journal. No
    /// automatic creation, replacement, rollback or broker reconfiguration.
    pub async fn bind(
        selection: &InboxSelection,
        client: async_nats::Client,
        timeout: Duration,
        max_empty_pulls: u8,
    ) -> Result<Self, String> {
        if !(1..=10).contains(&max_empty_pulls) {
            return Err("invalid inbox tail idle pull bound".into());
        }
        let inbox = selection.open()?;
        let consumer = JetStreamConsumer::bind(
            client,
            selection.scope()?,
            selection.durable.clone(),
            timeout,
        )
        .await?;
        Ok(Self(apexes_message_bus::inbox::InboxTail::new(
            inbox,
            consumer,
            selection.prefix_count,
            max_empty_pulls,
        )?))
    }

    pub fn committed_prefix(&self) -> Result<u64, String> {
        self.0.committed_prefix()
    }

    pub fn retained_event(&self, sequence: u64) -> Result<Option<MarketEvent>, String> {
        self.0.retained_event(sequence)
    }

    pub async fn next_event(&mut self) -> Result<Option<MarketEvent>, String> {
        self.0.next_event().await
    }
}

/// Token-based connection for the finite companion. Never use default
/// addresses, plaintext remote credentials, or advertised server redirects.
pub async fn connect() -> Result<async_nats::Client, String> {
    let endpoint = std::env::var("APEXES_INBOX_NATS_URL")
        .map_err(|_| "missing explicit inbox NATS endpoint")?;
    let tls = endpoint.starts_with("tls://");
    if (!tls
        && !endpoint
            .strip_prefix("nats://127.0.0.1:")
            .is_some_and(|p| p.parse::<u16>().is_ok_and(|n| n > 0)))
        || endpoint.contains('@')
        || endpoint.contains(',')
        || endpoint.chars().any(char::is_whitespace)
    {
        return Err("NATS endpoint must be TLS or IPv4 loopback".into());
    }
    let token = std::env::var("APEXES_INBOX_NATS_TOKEN")
        .map_err(|_| "missing explicit inbox NATS token")?;
    if token.len() < 16 || !token.bytes().all(|b| b.is_ascii_graphic()) {
        return Err("invalid inbox NATS token".into());
    }
    tokio::time::timeout(
        Duration::from_secs(10),
        async_nats::ConnectOptions::with_token(token)
            .require_tls(tls)
            .connection_timeout(Duration::from_secs(5))
            .max_reconnects(1)
            .ignore_discovered_servers()
            .connect(endpoint),
    )
    .await
    .map_err(|_| "inbox NATS connection deadline elapsed".into())
    .and_then(|r| r.map_err(|_| "inbox NATS connection failed".into()))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn selection_refuses_wrong_network_and_unbounded_prefix() {
        let root = tempfile::tempdir().unwrap();
        let mut selection = InboxSelection {
            network: BinanceNetwork::Mainnet,
            symbol: "BTCUSDT".into(),
            stream: "binance-mainnet-market".into(),
            producer: "binance-mainnet-feed".into(),
            durable: "engine-1".into(),
            inbox_dir: root.path().into(),
            prefix_count: 1024,
        };
        assert!(selection.scope().is_ok());
        selection.network = BinanceNetwork::Testnet;
        assert!(selection.scope().is_err());
        selection.network = BinanceNetwork::Mainnet;
        selection.prefix_count = 1025;
        assert!(selection.scope().is_err());
        selection.prefix_count = 1;
        selection.durable = "bad.durable".into();
        assert!(selection.scope().is_err());
    }
}
