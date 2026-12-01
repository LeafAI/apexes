//! Versioned, bounded market-event payload and publish contract for the
//! opt-in JetStream client. No network connection, implicit retry or consumer ack.
use apexes_core::{MarketEvent, Venue};
use async_trait::async_trait;
use serde::{Deserialize, Serialize};

pub const MAX_EVENT_BYTES: usize = 256 * 1024;
const VERSION: u8 = 1;

fn valid_token(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 64
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
}

/// One explicitly configured producer scope, with a dedicated subject.
/// The producer name must identify a single durable sequence namespace.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DurableScope {
    stream: String,
    producer: String,
    venue: Venue,
    symbol: String,
}

impl DurableScope {
    pub fn new(
        stream: String,
        producer: String,
        venue: Venue,
        symbol: String,
    ) -> Result<Self, String> {
        if !valid_token(&stream)
            || !valid_token(&producer)
            || symbol.is_empty()
            || symbol.len() > 128
            || symbol.chars().any(char::is_control)
        {
            return Err("invalid durable market-event scope".into());
        }
        Ok(Self {
            stream,
            producer,
            venue,
            symbol,
        })
    }

    pub fn subject(&self) -> String {
        format!("apexes.market.v1.{}", self.producer)
    }

    pub fn stream(&self) -> &str {
        &self.stream
    }

    #[cfg(unix)]
    pub(crate) fn identity(&self) -> Result<String, String> {
        serde_json::to_string(&(
            "apexes-outbox-v1",
            &self.stream,
            &self.producer,
            &self.venue,
            &self.symbol,
        ))
        .map_err(|_| "encode durable producer scope".into())
    }

    fn validate(&self, envelope: &Envelope) -> Result<(), String> {
        if envelope.version != VERSION
            || envelope.producer != self.producer
            || envelope.sequence == 0
            || envelope.event.venue() != self.venue
            || envelope.event.symbol() != self.symbol
        {
            return Err("durable event identity, sequence or version mismatch".into());
        }
        if let MarketEvent::Depth(depth) = &envelope.event {
            depth.validate_source_range()?;
        }
        Ok(())
    }

    /// The caller owns persistent allocation of sequence numbers and MUST
    /// retain identical bytes for a retry. A server dedup window cannot prove
    /// that a previous message with this ID had the same payload.
    pub fn prepare(&self, sequence: u64, event: MarketEvent) -> Result<PreparedEvent, String> {
        let envelope = Envelope {
            version: VERSION,
            producer: self.producer.clone(),
            sequence,
            event,
        };
        self.validate(&envelope)?;
        let payload = serde_json::to_vec(&envelope).map_err(|e| e.to_string())?;
        if payload.len() > MAX_EVENT_BYTES {
            return Err("durable event exceeds byte limit".into());
        }
        Ok(PreparedEvent {
            scope: self.clone(),
            sequence,
            payload,
        })
    }

    /// Reject wrong subject, wrong message ID, malformed and noncanonical
    /// bytes before handing data to application processing. No ack is sent.
    pub fn decode(
        &self,
        subject: &str,
        message_id: &str,
        payload: &[u8],
    ) -> Result<(u64, MarketEvent), String> {
        if subject != self.subject() || payload.len() > MAX_EVENT_BYTES {
            return Err("durable event subject or size mismatch".into());
        }
        let envelope: Envelope = serde_json::from_slice(payload).map_err(|e| e.to_string())?;
        self.validate(&envelope)?;
        let canonical = serde_json::to_vec(&envelope).map_err(|e| e.to_string())?;
        if canonical != payload || message_id != self.message_id(envelope.sequence) {
            return Err("noncanonical durable event or message ID mismatch".into());
        }
        Ok((envelope.sequence, envelope.event))
    }

    pub(crate) fn message_id(&self, sequence: u64) -> String {
        format!("v1:{}:{sequence}", self.producer)
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Envelope {
    version: u8,
    producer: String,
    sequence: u64,
    event: MarketEvent,
}

/// Immutable retry payload. The JetStream implementation must send
/// Nats-Msg-Id and Nats-Expected-Stream and return the broker's publish ack.
#[derive(Debug, Clone)]
pub struct PreparedEvent {
    scope: DurableScope,
    sequence: u64,
    payload: Vec<u8>,
}

impl PreparedEvent {
    pub fn payload(&self) -> &[u8] {
        &self.payload
    }
    pub fn message_id(&self) -> String {
        self.scope.message_id(self.sequence)
    }
    pub fn subject(&self) -> String {
        self.scope.subject()
    }
    pub fn expected_stream(&self) -> &str {
        self.scope.stream()
    }

    /// No automatic retry: ambiguous publish failures remain errors. A
    /// duplicate ack is surfaced, not treated as proof of payload equality.
    pub async fn publish(
        &self,
        transport: &dyn DurablePublisher,
    ) -> Result<PublishReceipt, String> {
        let receipt = transport.publish(self).await?;
        if receipt.stream != self.expected_stream() || receipt.stream_sequence == 0 {
            return Err("durable publish acknowledgment mismatch".into());
        }
        Ok(receipt)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PublishReceipt {
    pub stream: String,
    pub stream_sequence: u64,
    pub duplicate: bool,
}

#[async_trait]
pub trait DurablePublisher: Send + Sync {
    async fn publish(&self, event: &PreparedEvent) -> Result<PublishReceipt, String>;
}

#[cfg(test)]
mod tests {
    use super::*;
    use apexes_core::TradeEvent;
    use rust_decimal_macros::dec;
    use std::sync::atomic::{AtomicUsize, Ordering};

    fn scope() -> DurableScope {
        DurableScope::new(
            "MARKET".into(),
            "feed-1".into(),
            Venue::Binance,
            "BTCUSDT".into(),
        )
        .unwrap()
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

    #[test]
    fn exact_round_trip_and_identity_refusals() {
        let scope = scope();
        let prepared = scope.prepare(1, event()).unwrap();
        assert_eq!(prepared.subject(), "apexes.market.v1.feed-1");
        assert_eq!(
            prepared.payload(),
            include_bytes!("../tests/fixtures/durable-trade-v1.json")
        );
        assert_eq!(prepared.message_id(), "v1:feed-1:1");
        assert_eq!(
            scope
                .decode(
                    &prepared.subject(),
                    &prepared.message_id(),
                    prepared.payload()
                )
                .unwrap(),
            (1, event())
        );
        assert_eq!(
            scope.prepare(1, event()).unwrap().payload(),
            prepared.payload()
        );
        assert!(scope.prepare(0, event()).is_err());
        let other = DurableScope::new(
            "MARKET".into(),
            "feed-1".into(),
            Venue::Sse,
            "BTCUSDT".into(),
        )
        .unwrap();
        assert!(other.prepare(1, event()).is_err());
        assert!(
            scope
                .decode("wrong", &prepared.message_id(), prepared.payload())
                .is_err()
        );
        assert!(
            scope
                .decode(&prepared.subject(), "v1:feed-1:2", prepared.payload())
                .is_err()
        );
        let mut payload = prepared.payload().to_vec();
        payload.push(b' ');
        assert!(
            scope
                .decode(&prepared.subject(), &prepared.message_id(), &payload)
                .is_err()
        );
        assert!(
            scope
                .decode(
                    &prepared.subject(),
                    &prepared.message_id(),
                    &vec![0; MAX_EVENT_BYTES + 1]
                )
                .is_err()
        );
        assert!(
            DurableScope::new(
                "MARKET".into(),
                "bad.*".into(),
                Venue::Binance,
                "BTCUSDT".into()
            )
            .is_err()
        );
    }

    struct Transport {
        result: Result<PublishReceipt, String>,
        calls: AtomicUsize,
    }
    #[async_trait]
    impl DurablePublisher for Transport {
        async fn publish(&self, event: &PreparedEvent) -> Result<PublishReceipt, String> {
            assert_eq!(event.expected_stream(), "MARKET");
            assert_eq!(event.message_id(), "v1:feed-1:1");
            self.calls.fetch_add(1, Ordering::SeqCst);
            self.result.clone()
        }
    }

    #[tokio::test]
    async fn receipt_validation_and_no_hidden_retry() {
        let prepared = scope().prepare(1, event()).unwrap();
        for (result, ok) in [
            (
                Ok(PublishReceipt {
                    stream: "MARKET".into(),
                    stream_sequence: 7,
                    duplicate: true,
                }),
                true,
            ),
            (
                Ok(PublishReceipt {
                    stream: "OTHER".into(),
                    stream_sequence: 7,
                    duplicate: false,
                }),
                false,
            ),
            (
                Ok(PublishReceipt {
                    stream: "MARKET".into(),
                    stream_sequence: 0,
                    duplicate: false,
                }),
                false,
            ),
            (Err("ambiguous timeout".into()), false),
        ] {
            let transport = Transport {
                result: result.clone(),
                calls: AtomicUsize::new(0),
            };
            let actual = prepared.publish(&transport).await;
            assert_eq!(actual.is_ok(), ok);
            if ok {
                assert_eq!(actual, result);
            }
            assert_eq!(transport.calls.load(Ordering::SeqCst), 1);
        }
    }
}
