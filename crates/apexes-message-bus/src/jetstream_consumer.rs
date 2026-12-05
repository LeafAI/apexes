//! Explicit pull consumer for a pre-provisioned durable JetStream subscription.
use crate::durable::DurableScope;
use apexes_core::MarketEvent;
use async_nats::{
    HeaderMap, header,
    jetstream::{
        self,
        consumer::{AckPolicy, DeliverPolicy, PullConsumer},
        stream::{DiscardPolicy, RetentionPolicy, StorageType},
    },
};
use futures::StreamExt;
use std::{marker::PhantomData, time::Duration};

/// Bind only to a caller-owned durable consumer. No creation or configuration
/// changes are performed. The caller must ensure exclusive consumer ownership.
pub struct JetStreamConsumer {
    consumer: PullConsumer,
    scope: DurableScope,
    durable: String,
    timeout: Duration,
}

impl JetStreamConsumer {
    /// The configured consumer must retain unacknowledged messages for retry
    /// (unlimited deliveries), use explicit ack, and allow one pending ack.
    /// The caller must provision a durable file-backed limits-retention stream,
    /// retain messages long enough for recovery and avoid external reconfiguration.
    pub async fn bind(
        client: async_nats::Client,
        scope: DurableScope,
        durable: String,
        timeout: Duration,
    ) -> Result<Self, String> {
        if durable.is_empty()
            || durable.len() > 64
            || !durable
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
            || !(Duration::from_secs(2)..=Duration::from_secs(30)).contains(&timeout)
        {
            return Err("invalid durable consumer name or timeout".into());
        }
        let mut context = jetstream::new(client);
        context.set_timeout(timeout);
        let consumer: PullConsumer = tokio::time::timeout(timeout, async {
            let stream = context
                .get_stream(scope.stream())
                .await
                .map_err(|_| "JetStream stream lookup failed".to_string())?;
            let config = &stream.cached_info().config;
            if config.storage != StorageType::File
                || config.retention != RetentionPolicy::Limits
                || config.discard != DiscardPolicy::New
                || config.no_ack
                || config.max_messages <= 0
                || config.max_bytes <= 0
                || config.max_age.is_zero()
            {
                return Err("incompatible durable stream configuration".into());
            }
            stream
                .get_consumer(&durable)
                .await
                .map_err(|_| "JetStream durable consumer lookup failed".to_string())
        })
        .await
        .map_err(|_| "JetStream consumer bind deadline elapsed".to_string())??;
        let info = consumer.cached_info();
        let c = &info.config;
        if info.stream_name != scope.stream()
            || info.name != durable
            || c.durable_name.as_deref() != Some(durable.as_str())
            || c.deliver_subject.is_some()
            || c.filter_subject != scope.subject()
            || !c.filter_subjects.is_empty()
            || c.ack_policy != AckPolicy::Explicit
            || c.deliver_policy != DeliverPolicy::All
            || c.max_ack_pending != 1
            || c.max_deliver != -1
            || c.headers_only
            || c.memory_storage
            || !c.inactive_threshold.is_zero()
            || !c.backoff.is_empty()
            || c.ack_wait < Duration::from_secs(1)
        {
            return Err("incompatible durable pull consumer configuration".into());
        }
        Ok(Self {
            consumer,
            scope,
            durable,
            timeout,
        })
    }

    #[cfg(unix)]
    pub(crate) fn identity(&self) -> (&DurableScope, &str) {
        (&self.scope, &self.durable)
    }

    /// Request at most one delivery; no implicit acknowledgement. Dropping
    /// the returned value leaves it unacknowledged. An empty batch is not
    /// proof of stream completeness. Errors never acknowledge poison data.
    pub async fn next(&mut self) -> Result<Option<Delivery<'_>>, String> {
        let expires = self.timeout - Duration::from_secs(1);
        let message = tokio::time::timeout(self.timeout, async {
            let mut batch = self
                .consumer
                .batch()
                .max_messages(1)
                .expires(expires)
                .messages()
                .await
                .map_err(|_| "JetStream pull request failed".to_string())?;
            batch
                .next()
                .await
                .transpose()
                .map_err(|_| "JetStream delivery failed".to_string())
        })
        .await
        .map_err(|_| "JetStream pull deadline elapsed".to_string())??;
        let Some(message) = message else {
            return Ok(None);
        };
        let info = message
            .info()
            .map_err(|_| "invalid JetStream delivery metadata".to_string())?;
        if info.stream != self.scope.stream()
            || info.consumer != self.durable
            || info.stream_sequence == 0
            || info.consumer_sequence == 0
            || info.delivered <= 0
        {
            return Err("JetStream delivery identity mismatch".into());
        }
        let stream_sequence = info.stream_sequence;
        let deliveries = info.delivered;
        let headers = message
            .message
            .headers
            .as_ref()
            .ok_or("missing durable event headers")?;
        let stream = single_header(headers, header::NATS_EXPECTED_STREAM)?;
        if stream != self.scope.stream() {
            return Err("durable event expected stream mismatch".into());
        }
        let id = single_header(headers, header::NATS_MESSAGE_ID)?;
        let (sequence, event) = self.scope.decode(
            message.message.subject.as_str(),
            id,
            &message.message.payload,
        )?;
        Ok(Some(Delivery {
            #[cfg(unix)]
            scope: &self.scope,
            #[cfg(unix)]
            durable: &self.durable,
            event,
            sequence,
            stream_sequence,
            deliveries,
            message,
            timeout: self.timeout,
            _owner: PhantomData,
        }))
    }
}

fn single_header(headers: &HeaderMap, name: async_nats::HeaderName) -> Result<&str, String> {
    let mut values = headers.get_all(name);
    let value = values.next().ok_or("missing durable identity header")?;
    if values.next().is_some() {
        return Err("duplicate durable identity header".into());
    }
    Ok(value.as_str())
}

/// A failed confirmation does not establish whether the broker applied the ACK.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AckFailure {
    DeadlineElapsed,
    BrokerOrTransport,
}

impl std::fmt::Display for AckFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::DeadlineElapsed => "JetStream ack deadline elapsed (outcome ambiguous)",
            Self::BrokerOrTransport => "JetStream ack failed (outcome may be ambiguous)",
        })
    }
}

impl std::error::Error for AckFailure {}

/// Borrowing the consumer prevents overlapping pulls through this handle.
/// Ack only after the application has durably and idempotently processed the
/// event. A separate process could still bind the same durable; the API does
/// not provide a distributed ownership lock or extend the server's ack wait.
pub struct Delivery<'a> {
    #[cfg(unix)]
    scope: &'a DurableScope,
    #[cfg(unix)]
    durable: &'a str,
    event: MarketEvent,
    sequence: u64,
    stream_sequence: u64,
    deliveries: i64,
    message: jetstream::Message,
    timeout: Duration,
    _owner: PhantomData<&'a mut JetStreamConsumer>,
}

impl Delivery<'_> {
    #[cfg(unix)]
    pub(crate) fn identity(&self) -> (&DurableScope, &str) {
        (self.scope, self.durable)
    }

    #[cfg(unix)]
    pub(crate) fn payload(&self) -> &[u8] {
        &self.message.message.payload
    }

    pub fn event(&self) -> &MarketEvent {
        &self.event
    }
    pub fn sequence(&self) -> u64 {
        self.sequence
    }
    pub fn stream_sequence(&self) -> u64 {
        self.stream_sequence
    }
    pub fn deliveries(&self) -> i64 {
        self.deliveries
    }

    /// Await the broker's confirmation of an explicit ack. Timeout or error
    /// is ambiguous; do not assume either delivery or acknowledgment failed.
    pub async fn ack(self) -> Result<(), String> {
        self.ack_observed()
            .await
            .map_err(|failure| failure.to_string())
    }

    /// Typed version of the same explicit broker-confirmed ACK operation.
    /// No retry or negative acknowledgment is issued on failure.
    pub async fn ack_observed(self) -> Result<(), AckFailure> {
        confirm_ack(self.timeout, self.message.double_ack()).await
    }
}

async fn confirm_ack<E>(
    timeout: Duration,
    ack: impl std::future::Future<Output = Result<(), E>>,
) -> Result<(), AckFailure> {
    tokio::time::timeout(timeout, ack)
        .await
        .map_err(|_| AckFailure::DeadlineElapsed)?
        .map_err(|_| AckFailure::BrokerOrTransport)
}

#[cfg(test)]
mod ack_tests {
    use super::*;

    #[tokio::test]
    async fn typed_ack_confirmation_preserves_success_and_masks_transport_details() {
        assert_eq!(
            confirm_ack(Duration::from_secs(1), async { Ok::<(), ()>(()) }).await,
            Ok(())
        );
        let mut calls = 0;
        let failure = confirm_ack(Duration::from_secs(1), async {
            calls += 1;
            Err::<(), _>("private endpoint and credential")
        })
        .await
        .unwrap_err();
        assert_eq!(calls, 1);
        assert_eq!(failure, AckFailure::BrokerOrTransport);
        assert_eq!(
            failure.to_string(),
            "JetStream ack failed (outcome may be ambiguous)"
        );
    }

    #[tokio::test]
    async fn typed_ack_timeout_is_ambiguous_and_distinct_from_transport_error() {
        let failure = confirm_ack(
            Duration::from_millis(10),
            std::future::pending::<Result<(), ()>>(),
        )
        .await
        .unwrap_err();
        assert_eq!(failure, AckFailure::DeadlineElapsed);
        assert_eq!(
            failure.to_string(),
            "JetStream ack deadline elapsed (outcome ambiguous)"
        );
        assert_ne!(failure, AckFailure::BrokerOrTransport);
    }
}
