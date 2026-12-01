//! Opt-in JetStream implementation of the durable market-event publisher.
//! Connection establishment, authentication, TLS and reconnect policy are
//! controlled by the caller's NATS client, not this adapter.
use crate::durable::{DurablePublisher, PreparedEvent, PublishReceipt};
use async_nats::{HeaderMap, header};
use async_trait::async_trait;
use std::time::Duration;

/// Publishes one prepared event per call and awaits a real JetStream receipt.
/// Does not provision streams, retry publishes, or acknowledge consumers.
pub struct JetStreamPublisher {
    context: async_nats::jetstream::Context,
    timeout: Duration,
}

impl JetStreamPublisher {
    /// Accept an explicitly configured client. The deadline bounds both
    /// local queue/backpressure time and the wait for the broker receipt.
    /// A timeout after submission is ambiguous: it is not proof of rejection.
    pub fn new(client: async_nats::Client, timeout: Duration) -> Result<Self, String> {
        if !(Duration::from_millis(100)..=Duration::from_secs(30)).contains(&timeout) {
            return Err("JetStream publish timeout must be 100ms through 30s".into());
        }
        let mut context = async_nats::jetstream::new(client);
        context.set_timeout(timeout);
        Ok(Self { context, timeout })
    }
}

#[async_trait]
impl DurablePublisher for JetStreamPublisher {
    async fn publish(&self, event: &PreparedEvent) -> Result<PublishReceipt, String> {
        let mut headers = HeaderMap::new();
        headers.insert(header::NATS_MESSAGE_ID, event.message_id());
        headers.insert(header::NATS_EXPECTED_STREAM, event.expected_stream());
        let ack = tokio::time::timeout(self.timeout, async {
            let pending = self
                .context
                .publish_with_headers(event.subject(), headers, event.payload().to_vec().into())
                .await
                .map_err(|e| {
                    format!(
                        "JetStream publish submission failed (outcome may be ambiguous): {:?}",
                        e.kind()
                    )
                })?;
            pending.await.map_err(|e| {
                format!(
                    "JetStream publish acknowledgment failed (outcome may be ambiguous): {:?}",
                    e.kind()
                )
            })
        })
        .await
        .map_err(|_| "JetStream publish deadline elapsed (outcome ambiguous)".to_string())??;
        if ack.stream != event.expected_stream() || ack.sequence == 0 {
            return Err("JetStream publish acknowledgment mismatch".into());
        }
        Ok(PublishReceipt {
            stream: ack.stream,
            stream_sequence: ack.sequence,
            duplicate: ack.duplicate,
        })
    }
}
