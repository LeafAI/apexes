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

/// Pull-driven capture and replay of a bounded producer prefix. A fresh
/// caller reads from sequence one, never from an alleged effects cursor.
/// Existing committed events are returned from local storage; newly received
/// events are committed and confirmed by the broker before being returned.
pub struct InboxTail {
    inbox: ConsumerInbox,
    consumer: JetStreamConsumer,
    next_sequence: u64,
    target: u64,
    max_empty_pulls: u8,
    failed: bool,
}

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
        Ok(Self {
            inbox,
            consumer,
            next_sequence: 1,
            target: u64::from(selection.prefix_count),
            max_empty_pulls,
            failed: false,
        })
    }

    pub fn committed_prefix(&self) -> Result<u64, String> {
        self.inbox.high_water()
    }

    /// Preflight retained input without advancing the in-process read cursor.
    pub fn retained_event(&self, sequence: u64) -> Result<Option<MarketEvent>, String> {
        if sequence > self.target {
            return Ok(None);
        }
        self.inbox.event(sequence)
    }

    /// End successfully only after the selected sequence is returned. Empty
    /// broker pulls are bounded idle waits, not evidence of prefix completion.
    /// Any error permanently stops this handle. Dropping during an ack can
    /// leave a committed event; reopen for a fresh replay, not effect resume.
    pub async fn next_event(&mut self) -> Result<Option<MarketEvent>, String> {
        if self.failed {
            return Err("inbox tail stopped after failure".into());
        }
        let result = self.advance().await;
        if result.is_err() {
            self.failed = true;
        }
        result
    }

    async fn advance(&mut self) -> Result<Option<MarketEvent>, String> {
        if self.next_sequence > self.target {
            return Ok(None);
        }
        if let Some(event) = self.inbox.event(self.next_sequence)? {
            self.next_sequence += 1;
            return Ok(Some(event));
        }
        let mut empty = 0;
        // At most the entire retained journal can be redelivered while
        // seeking the next unseen sequence; never spin on exact duplicates.
        for _ in 0..(1024 + u16::from(self.max_empty_pulls)) {
            let Some(delivery) = self.consumer.next().await? else {
                empty += 1;
                if empty >= self.max_empty_pulls {
                    return Err("inbox tail idle limit before target prefix".into());
                }
                continue;
            };
            let sequence = delivery.sequence();
            let event = delivery.event().clone();
            self.inbox.commit_and_ack(delivery).await?;
            if sequence == self.next_sequence {
                self.next_sequence += 1;
                return Ok(Some(event));
            }
            if sequence > self.next_sequence {
                return Err("inbox tail unexpected sequence".into());
            }
        }
        Err("inbox tail redelivery limit before next event".into())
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
