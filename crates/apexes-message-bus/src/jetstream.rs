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

// The raw-message API uses the stream leader, not the consumer cursor or
// direct-read replica. It is a single selected sequence, never a scan.
#[cfg(unix)]
impl JetStreamPublisher {
    pub(crate) async fn verify_retained(
        &self,
        scope: &crate::durable::DurableScope,
        prepared: &PreparedEvent,
        stream_sequence: u64,
    ) -> Result<(), String> {
        if stream_sequence == 0
            || prepared.expected_stream() != scope.stream()
            || prepared.subject() != scope.subject()
        {
            return Err("invalid retained publication selection".into());
        }
        tokio::time::timeout(self.timeout, async {
            let stream = self
                .context
                .get_stream(scope.stream())
                .await
                .map_err(|_| "retained publication stream lookup failed".to_string())?;
            crate::jetstream_policy::validate_stream(&stream.cached_info().config, scope)?;
            let raw = stream
                .get_raw_message(stream_sequence)
                .await
                .map_err(|_| "selected retained publication unavailable".to_string())?;
            verify_retained_message(
                prepared,
                stream_sequence,
                raw.sequence,
                raw.subject.as_str(),
                &raw.headers,
                &raw.payload,
            )
        })
        .await
        .map_err(|_| "retained publication lookup deadline elapsed".to_string())?
    }
}

#[cfg(unix)]
fn verify_retained_message(
    prepared: &PreparedEvent,
    selected: u64,
    actual: u64,
    subject: &str,
    headers: &HeaderMap,
    payload: &[u8],
) -> Result<(), String> {
    fn exact_header(headers: &HeaderMap, name: async_nats::HeaderName, expected: &str) -> bool {
        let mut values = headers.get_all(name);
        values.next().is_some_and(|v| v.as_str() == expected) && values.next().is_none()
    }
    if selected == 0
        || actual != selected
        || subject != prepared.subject()
        || payload != prepared.payload()
        || !exact_header(headers, header::NATS_MESSAGE_ID, &prepared.message_id())
        || !exact_header(
            headers,
            header::NATS_EXPECTED_STREAM,
            prepared.expected_stream(),
        )
    {
        return Err("selected retained publication identity or bytes differ".into());
    }
    Ok(())
}

#[cfg(all(unix, test))]
#[path = "jetstream/retained_tests.rs"]
mod retained_tests;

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
