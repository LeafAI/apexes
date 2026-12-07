//! Explicit local durable inbox selection and bounded broker capture.
use apexes_core::{MarketEvent, Venue, binance_network::BinanceNetwork};
use apexes_message_bus::{
    durable::DurableScope,
    inbox::{AckFloorAudit, ConsumerInbox, PrefixCheckpoint, PrefixObservation},
    jetstream_consumer::JetStreamConsumer,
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
    /// Independently retained broker incarnation/policy selection.
    /// Omitted only for legacy configurations; never auto-replaced.
    #[serde(default, deserialize_with = "deserialize_policy_pin")]
    pub policy_sha256: Option<String>,
    /// Independently retained original committed prefix. Omission is
    /// legacy compatibility, never an implicit replacement selection.
    #[serde(default, deserialize_with = "deserialize_checkpoint")]
    pub prefix_checkpoint: Option<PrefixCheckpoint>,
}

// Omission is legacy compatibility, but an explicit null is not an
// independently selected digest and must not quietly downgrade a bind.
fn deserialize_policy_pin<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<String>, D::Error> {
    String::deserialize(deserializer).map(Some)
}

fn deserialize_checkpoint<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<PrefixCheckpoint>, D::Error> {
    PrefixCheckpoint::deserialize(deserializer).map(Some)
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
        if let Some(checkpoint) = &self.prefix_checkpoint {
            checkpoint.validate()?;
        }
        if let Some(pin) = &self.policy_sha256 {
            apexes_message_bus::jetstream_consumer::validate_policy_sha256(pin)?;
        }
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

    /// Never silently fall back to an unpinned bind when a pin was selected.
    pub async fn bind_consumer(
        &self,
        client: async_nats::Client,
        timeout: Duration,
    ) -> Result<JetStreamConsumer, String> {
        let scope = self.scope()?;
        match &self.policy_sha256 {
            Some(pin) => {
                JetStreamConsumer::bind_guarded_pinned(
                    client,
                    scope,
                    self.durable.clone(),
                    timeout,
                    pin,
                )
                .await
            }
            None => {
                JetStreamConsumer::bind_guarded(client, scope, self.durable.clone(), timeout).await
            }
        }
    }

    pub fn open(&self) -> Result<ConsumerInbox, String> {
        if let Some(checkpoint) = &self.prefix_checkpoint {
            return ConsumerInbox::open_checkpointed(
                &self.inbox_dir,
                self.scope()?,
                self.durable.clone(),
                self.policy_sha256.as_deref(),
                checkpoint,
            );
        }
        match &self.policy_sha256 {
            Some(pin) => ConsumerInbox::open_pinned(
                &self.inbox_dir,
                self.scope()?,
                self.durable.clone(),
                pin,
            ),
            None => ConsumerInbox::open(&self.inbox_dir, self.scope()?, self.durable.clone()),
        }
    }

    pub fn validate_creation(&self) -> Result<(), String> {
        self.scope()?;
        if self.prefix_checkpoint.is_some() {
            return Err("selected existing inbox checkpoint forbids journal creation".into());
        }
        Ok(())
    }

    pub fn inspect_prefix(&self, count: u16) -> Result<PrefixObservation, String> {
        ConsumerInbox::inspect_prefix(
            &self.inbox_dir,
            self.scope()?,
            self.durable.clone(),
            self.policy_sha256.as_deref(),
            self.prefix_checkpoint.as_ref(),
            count,
        )
    }

    /// Lock and verify the original committed journal before connecting to
    /// the broker. This read-only handle never removes staging.
    pub fn open_ack_floor_audit(&self) -> Result<AckFloorAudit, String> {
        let pin = self
            .policy_sha256
            .as_deref()
            .ok_or("independent policy pin required for ACK floor audit")?;
        let checkpoint = self
            .prefix_checkpoint
            .as_ref()
            .ok_or("independent prefix checkpoint required for ACK floor audit")?;
        AckFloorAudit::open(
            &self.inbox_dir,
            self.scope()?,
            self.durable.clone(),
            pin,
            checkpoint,
        )
    }

    pub fn create(&self) -> Result<ConsumerInbox, String> {
        self.validate_creation()?;
        match &self.policy_sha256 {
            Some(pin) => ConsumerInbox::create_pinned(
                &self.inbox_dir,
                self.scope()?,
                self.durable.clone(),
                pin,
            ),
            None => ConsumerInbox::create(&self.inbox_dir, self.scope()?, self.durable.clone()),
        }
    }

    /// Read the explicitly selected contiguous prefix, not a broker tail.
    pub fn read_prefix(&self) -> Result<Vec<apexes_core::MarketEvent>, String> {
        self.open()?.read_prefix(self.prefix_count)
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
        inbox.verify_consumer(consumer)?;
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
        let consumer = selection.bind_consumer(client, timeout).await?;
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

    pub fn retained_prefix(&self) -> Result<Vec<MarketEvent>, String> {
        self.0.retained_prefix()
    }

    pub async fn next_event(&mut self) -> Result<Option<MarketEvent>, String> {
        self.0.next_event().await
    }
}

/// Token-based connection for the finite companion. Never use default
/// addresses, plaintext remote credentials, or advertised server redirects.
pub async fn connect() -> Result<async_nats::Client, String> {
    apexes_message_bus::connection::ConnectionConfig::from_env("APEXES_INBOX_NATS")?
        .connect()
        .await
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
            policy_sha256: None,
            prefix_checkpoint: None,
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
    #[test]
    fn selected_policy_pin_is_optional_but_never_silently_downgraded() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("selection.json");
        let mut config = serde_json::json!({
            "network":"testnet","symbol":"BTCUSDT",
            "stream":"binance-testnet-market","producer":"binance-testnet-feed",
            "durable":"engine-1","inbox_dir":root.path(),"prefix_count":2
        });
        std::fs::write(&path, serde_json::to_vec(&config).unwrap()).unwrap();
        assert!(InboxSelection::load(&path).unwrap().policy_sha256.is_none());
        config["policy_sha256"] = serde_json::json!("a".repeat(64));
        std::fs::write(&path, serde_json::to_vec(&config).unwrap()).unwrap();
        assert_eq!(
            InboxSelection::load(&path).unwrap().policy_sha256,
            Some("a".repeat(64))
        );
        for bad in [
            serde_json::Value::Null,
            serde_json::json!(""),
            serde_json::json!("A".repeat(64)),
            serde_json::json!(42),
        ] {
            config["policy_sha256"] = bad;
            std::fs::write(&path, serde_json::to_vec(&config).unwrap()).unwrap();
            assert!(InboxSelection::load(&path).is_err());
        }
    }

    #[test]
    fn config_creation_and_reopen_cannot_change_durable_journal_policy() {
        let root = tempfile::tempdir().unwrap();
        let mut selection = InboxSelection {
            network: BinanceNetwork::Testnet,
            symbol: "BTCUSDT".into(),
            stream: "binance-testnet-market".into(),
            producer: "binance-testnet-feed".into(),
            durable: "engine-1".into(),
            inbox_dir: root.path().into(),
            prefix_count: 1,
            policy_sha256: Some("a".repeat(64)),
            prefix_checkpoint: None,
        };
        drop(selection.create().unwrap());
        let raw = std::fs::read(root.path().join("consumer.json")).unwrap();
        let value: serde_json::Value = serde_json::from_slice(&raw).unwrap();
        assert_eq!(value["version"], 2);
        assert_eq!(value["policy_sha256"], "a".repeat(64));
        assert_eq!(selection.open().unwrap().high_water().unwrap(), 0);
        selection.policy_sha256 = None;
        assert!(selection.open().is_err());
        assert!(selection.create().is_err());
        selection.policy_sha256 = Some("b".repeat(64));
        assert!(selection.open().is_err());
        assert!(selection.create().is_err());
        assert_eq!(
            std::fs::read(root.path().join("consumer.json")).unwrap(),
            raw
        );
        selection.policy_sha256 = Some("a".repeat(64));
        assert_eq!(selection.open().unwrap().high_water().unwrap(), 0);
    }

    #[test]
    fn checkpoint_selection_is_explicit_and_cannot_create_a_replacement_journal() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("inbox.json");
        let mut config = serde_json::json!({
            "network":"testnet","symbol":"BTCUSDT",
            "stream":"binance-testnet-market","producer":"binance-testnet-feed",
            "durable":"engine-1","inbox_dir":root.path(),"prefix_count":2,
            "prefix_checkpoint":{"count":1,"sha256":"a".repeat(64)}
        });
        std::fs::write(&path, serde_json::to_vec(&config).unwrap()).unwrap();
        let selection = InboxSelection::load(&path).unwrap();
        assert!(selection.validate_creation().is_err());
        assert!(selection.create().is_err());
        assert!(selection.open().is_err());
        assert!(selection.inspect_prefix(1).is_err());
        assert_eq!(std::fs::read_dir(root.path()).unwrap().count(), 1);
        for invalid in [
            serde_json::Value::Null,
            serde_json::json!({"count":0,"sha256":"a".repeat(64)}),
            serde_json::json!({"count":1025,"sha256":"a".repeat(64)}),
            serde_json::json!({"count":1,"sha256":"A".repeat(64)}),
            serde_json::json!({"count":1,"sha256":"a".repeat(64),"ignored":true}),
        ] {
            config["prefix_checkpoint"] = invalid;
            std::fs::write(&path, serde_json::to_vec(&config).unwrap()).unwrap();
            assert!(InboxSelection::load(&path).is_err());
        }
    }

    #[test]
    fn ack_floor_admission_requires_both_independent_selections_before_broker_access() {
        let root = tempfile::tempdir().unwrap();
        let mut selection = InboxSelection {
            network: BinanceNetwork::Testnet,
            symbol: "BTCUSDT".into(),
            stream: "binance-testnet-market".into(),
            producer: "binance-testnet-feed".into(),
            durable: "engine-1".into(),
            inbox_dir: root.path().into(),
            prefix_count: 1,
            policy_sha256: None,
            prefix_checkpoint: None,
        };
        assert!(selection.open_ack_floor_audit().is_err());
        selection.policy_sha256 = Some("a".repeat(64));
        assert!(selection.open_ack_floor_audit().is_err());
        selection.prefix_checkpoint = Some(PrefixCheckpoint {
            count: 1,
            sha256: "b".repeat(64),
        });
        assert!(selection.open_ack_floor_audit().is_err());
        assert_eq!(std::fs::read_dir(root.path()).unwrap().count(), 0);
        selection.prefix_checkpoint = None;
        drop(selection.create().unwrap());
        let raw = std::fs::read(root.path().join("consumer.json")).unwrap();
        std::fs::write(root.path().join(".consumer.tmp"), b"uncertain").unwrap();
        selection.prefix_checkpoint = Some(PrefixCheckpoint {
            count: 1,
            sha256: "b".repeat(64),
        });
        assert!(selection.open_ack_floor_audit().is_err());
        assert_eq!(
            std::fs::read(root.path().join("consumer.json")).unwrap(),
            raw
        );
        assert_eq!(
            std::fs::read(root.path().join(".consumer.tmp")).unwrap(),
            b"uncertain"
        );
    }

    #[test]
    fn selected_batch_prefix_returns_exact_count_and_refuses_incomplete_selection() {
        use apexes_core::TradeEvent;
        use rust_decimal_macros::dec;
        use serde::Serialize;
        use std::os::unix::fs::PermissionsExt;

        // A canonical committed local fixture, not an actual broker receipt.
        #[derive(Serialize)]
        struct Fixture {
            version: u8,
            scope: String,
            durable: String,
            payloads: Vec<String>,
        }

        let root = tempfile::tempdir().unwrap();
        let mut selection = InboxSelection {
            network: BinanceNetwork::Mainnet,
            symbol: "BTCUSDT".into(),
            stream: "binance-mainnet-market".into(),
            producer: "binance-mainnet-feed".into(),
            durable: "engine-1".into(),
            inbox_dir: root.path().into(),
            prefix_count: 2,
            policy_sha256: None,
            prefix_checkpoint: None,
        };
        let scope = selection.scope().unwrap();
        drop(ConsumerInbox::create(root.path(), scope.clone(), selection.durable.clone()).unwrap());
        let events: Vec<_> = (1..=3)
            .map(|n| {
                MarketEvent::Trade(TradeEvent {
                    symbol: "BTCUSDT".into(),
                    venue: Venue::Binance,
                    price: dec!(123.45),
                    quantity: dec!(0.001),
                    side: None,
                    trade_id: Some(format!("trade-{n}")),
                    timestamp: chrono::DateTime::from_timestamp(1700000000 + n, 0).unwrap(),
                })
            })
            .collect();
        let snapshot = Fixture {
            version: 1,
            scope: serde_json::from_slice::<serde_json::Value>(
                &std::fs::read(root.path().join("consumer.json")).unwrap(),
            )
            .unwrap()["scope"]
                .as_str()
                .unwrap()
                .to_owned(),
            durable: selection.durable.clone(),
            payloads: events
                .iter()
                .enumerate()
                .map(|(i, e)| {
                    String::from_utf8(
                        scope
                            .prepare(i as u64 + 1, e.clone())
                            .unwrap()
                            .payload()
                            .to_vec(),
                    )
                    .unwrap()
                })
                .collect(),
        };
        let path = root.path().join("consumer.json");
        let bytes = serde_json::to_vec(&snapshot).unwrap();
        std::fs::write(&path, &bytes).unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
        assert_eq!(selection.read_prefix().unwrap(), events[..2]);
        selection.prefix_count = 3;
        assert_eq!(selection.read_prefix().unwrap(), events);
        selection.prefix_count = 4;
        assert!(selection.read_prefix().unwrap_err().contains("incomplete"));
        assert_eq!(std::fs::read(&path).unwrap(), bytes);
        selection.prefix_count = 0;
        assert!(selection.read_prefix().is_err());
    }
}
