//! Explicit pull consumer for a pre-provisioned durable JetStream subscription.
use crate::{durable::DurableScope, jetstream_policy};
use apexes_core::MarketEvent;
use async_nats::{
    HeaderMap, header,
    jetstream::{
        self,
        consumer::{AckPolicy, DeliverPolicy, PullConsumer},
    },
};
use futures::StreamExt;
use sha2::{Digest, Sha256};
use std::{
    marker::PhantomData,
    sync::atomic::{AtomicBool, Ordering},
    time::Duration,
};

/// Bind only to a caller-owned durable consumer. No creation or configuration
/// changes are performed. The caller must ensure exclusive consumer ownership.
pub struct JetStreamConsumer {
    consumer: PullConsumer,
    scope: DurableScope,
    durable: String,
    timeout: Duration,
    guard: Option<PolicyGuard>,
}

impl JetStreamConsumer {
    #[cfg(unix)]
    pub(crate) fn selected_policy_sha256(&self) -> Option<&str> {
        self.guard
            .as_ref()
            .and_then(|guard| guard.selected_sha256.as_deref())
    }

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
        Self::bind_inner(client, scope, durable, timeout, false, None).await
    }

    /// Opt-in point-in-time policy guard. Recheck the admitted stream and
    /// consumer before and after each pull, and before explicit ACK.
    /// A failed check permanently refuses this handle. Requires the same
    /// read-only INFO permissions as bind, on every guarded operation.
    /// Not a distributed ownership lock or a broker-atomic fence.
    pub async fn bind_guarded(
        client: async_nats::Client,
        scope: DurableScope,
        durable: String,
        timeout: Duration,
    ) -> Result<Self, String> {
        Self::bind_inner(client, scope, durable, timeout, true, None).await
    }

    /// Rebind to the independently selected original stream/consumer
    /// incarnation and serialized policy. Never learn a new pin on a
    /// mismatch. A successful rebind is still only a point-in-time
    /// observation, not an atomic broker fence or distributed lock.
    pub async fn bind_guarded_pinned(
        client: async_nats::Client,
        scope: DurableScope,
        durable: String,
        timeout: Duration,
        expected_sha256: &str,
    ) -> Result<Self, String> {
        validate_policy_sha256(expected_sha256)?;
        Self::bind_inner(client, scope, durable, timeout, true, Some(expected_sha256)).await
    }

    /// Observe the currently admitted identity again, without issuing a
    /// pull or ACK. Retain the resulting pin independently of the local
    /// journal; it is not an attestation of broker provenance or completeness.
    pub async fn observe_policy_sha256(&self) -> Result<String, String> {
        let guard = self
            .guard
            .as_ref()
            .ok_or("guarded consumer required for policy observation")?;
        guard.check().await?;
        guard.expected.sha256(&guard.scope, &guard.durable)
    }

    /// Read the currently selected durable's ACK floor without issuing a
    /// pull or ACK. Requires the independent policy pin and scoped raw
    /// message read permission. This is not an atomic broker snapshot.
    #[cfg(unix)]
    pub(crate) async fn read_ack_floor(&mut self) -> Result<AckFloorReadback, String> {
        let guard = self
            .guard
            .as_ref()
            .ok_or("pinned policy required for ACK floor audit")?;
        if guard.selected_sha256.is_none() {
            return Err("pinned policy required for ACK floor audit".into());
        }
        let fence = OperationFence::new(Some(guard));
        let result = tokio::time::timeout(self.timeout, async {
            let before = AckProgress::from_info(&guard.checked_info().await?)?;
            let first = guard.retained_floor(&before).await?;
            let between = AckProgress::from_info(&guard.checked_info().await?)?;
            if before != between {
                return Err("JetStream ACK progress changed during observation".into());
            }
            let repeat = guard.retained_floor(&between).await?;
            let after = AckProgress::from_info(&guard.checked_info().await?)?;
            if before != after || first != repeat {
                return Err(
                    "JetStream ACK progress or retained bytes changed during observation".into(),
                );
            }
            Ok(AckFloorReadback {
                progress: after,
                retained: repeat,
            })
        })
        .await
        .unwrap_or_else(|_| Err("JetStream ACK floor audit deadline elapsed".to_owned()));
        if result.is_ok() {
            fence.complete();
        }
        result
    }

    /// Scan the exact selected subject from stream sequence one twice.
    /// This is a bounded comparison of retained data, not historical
    /// completeness or an ACK proof. Caller holds the local journal lock.
    #[cfg(unix)]
    pub(crate) async fn read_retained_prefix(
        &mut self,
        payloads: &[String],
    ) -> Result<(AckProgress, Vec<RetainedPrefixRow>), String> {
        if !(1..=1024).contains(&payloads.len()) {
            return Err("invalid retained prefix count".into());
        }
        let guard = self
            .guard
            .as_ref()
            .ok_or("pinned policy required for retained prefix audit")?;
        if guard.selected_sha256.is_none() {
            return Err("pinned policy required for retained prefix audit".into());
        }
        let fence = OperationFence::new(Some(guard));
        let result = tokio::time::timeout(self.timeout, async {
            let before = AckProgress::from_info(&guard.checked_info().await?)?;
            let first = guard.scan_prefix(payloads).await?;
            let between = AckProgress::from_info(&guard.checked_info().await?)?;
            if before != between {
                return Err("JetStream progress changed during retained prefix audit".into());
            }
            let repeat = guard.scan_prefix(payloads).await?;
            let after = AckProgress::from_info(&guard.checked_info().await?)?;
            if before != after || first != repeat {
                return Err("JetStream progress or retained prefix mapping changed".into());
            }
            Ok((after, repeat))
        })
        .await
        .unwrap_or_else(|_| Err("JetStream retained prefix audit deadline elapsed".into()));
        if result.is_ok() {
            fence.complete();
        }
        result
    }

    async fn bind_inner(
        client: async_nats::Client,
        scope: DurableScope,
        durable: String,
        timeout: Duration,
        guarded: bool,
        expected_sha256: Option<&str>,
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
        let (stream_info, consumer) = tokio::time::timeout(timeout, async {
            let stream = context
                .get_stream(scope.stream())
                .await
                .map_err(|_| "JetStream stream lookup failed".to_string())?;
            jetstream_policy::validate_stream(&stream.cached_info().config, &scope)?;
            let consumer: PullConsumer = stream
                .get_consumer(&durable)
                .await
                .map_err(|_| "JetStream durable consumer lookup failed".to_string())?;
            Ok::<_, String>((stream.cached_info().clone(), consumer))
        })
        .await
        .map_err(|_| "JetStream consumer bind deadline elapsed".to_string())??;
        validate_consumer(consumer.cached_info(), &scope, &durable, timeout)?;
        let guard = guarded.then(|| PolicyGuard {
            context,
            scope: scope.clone(),
            durable: durable.clone(),
            expected: PolicyIdentity::new(&stream_info, consumer.cached_info()),
            #[cfg(unix)]
            selected_sha256: expected_sha256.map(str::to_owned),
            refused: AtomicBool::new(false),
            timeout,
        });
        if let Some(pin) = expected_sha256 {
            let guard = guard
                .as_ref()
                .ok_or("guarded consumer required for policy pin")?;
            if guard.expected.sha256(&scope, &durable)? != pin {
                return Err("JetStream independently selected policy pin differs".into());
            }
            guard.check().await?;
        }
        Ok(Self {
            consumer,
            scope,
            durable,
            timeout,
            guard,
        })
    }

    #[cfg(unix)]
    pub(crate) fn identity(&self) -> (&DurableScope, &str) {
        (&self.scope, &self.durable)
    }

    /// Request at most one delivery; no implicit acknowledgement. Dropping
    /// the returned value leaves it unacknowledged. An empty batch is not
    /// proof of stream completeness. Errors never acknowledge poison data.
    /// A guarded handle latches on interruption or invalid delivery; an
    /// explicit rebind and reconciliation are required before another pull.
    pub async fn next(&mut self) -> Result<Option<Delivery<'_>>, String> {
        if let Some(guard) = &self.guard {
            guard.check().await?;
        }
        let fence = OperationFence::new(self.guard.as_ref());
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
        if let Some(guard) = &self.guard {
            guard.check().await?;
        }
        let Some(message) = message else {
            fence.complete();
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
        fence.complete();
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
            guard: self.guard.as_ref(),
            _owner: PhantomData,
        }))
    }
}

fn validate_consumer(
    info: &jetstream::consumer::Info,
    scope: &DurableScope,
    durable: &str,
    timeout: Duration,
) -> Result<(), String> {
    let c = &info.config;
    if info.stream_name != scope.stream()
        || info.name != durable
        || c.durable_name.as_deref() != Some(durable)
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
        || !jetstream_policy::compatible_pull_expiry(c.max_expires, timeout)
    {
        return Err("incompatible durable pull consumer configuration".into());
    }
    Ok(())
}

/// Only canonical lowercase SHA-256 selections are accepted.
pub fn validate_policy_sha256(value: &str) -> Result<(), String> {
    if value.len() != 64
        || !value
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    {
        return Err("invalid JetStream policy SHA-256 selection".into());
    }
    Ok(())
}

const MAX_POLICY_BYTES: usize = 256 * 1024;

fn digest_policy(mut value: serde_json::Value) -> Result<String, String> {
    // Config metadata maps can arrive in arbitrary key order. Recursively
    // sort object keys, while preserving semantically significant arrays.
    value.sort_all_objects();
    let bytes = serde_json::to_vec(&value).map_err(|_| "encode JetStream policy selection")?;
    if bytes.len() > MAX_POLICY_BYTES {
        return Err("JetStream policy selection exceeds byte bound".into());
    }
    Ok(format!("{:x}", Sha256::digest(bytes)))
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct PolicyIdentity {
    stream_created_ns: i128,
    consumer_created_ns: i128,
    stream_config: jetstream::stream::Config,
    consumer_config: jetstream::consumer::Config,
}

impl PolicyIdentity {
    fn new(stream: &jetstream::stream::Info, consumer: &jetstream::consumer::Info) -> Self {
        Self {
            stream_created_ns: stream.created.unix_timestamp_nanos(),
            consumer_created_ns: consumer.created.unix_timestamp_nanos(),
            stream_config: stream.config.clone(),
            consumer_config: consumer.config.clone(),
        }
    }

    fn sha256(&self, scope: &DurableScope, durable: &str) -> Result<String, String> {
        // Encode timestamp nanoseconds as strings to avoid cross-language
        // integer truncation. Scope includes venue and symbol, not just
        // stream/subject names. Only supported client config fields enter
        // the pin; unknown future server fields cannot be attested.
        let value = serde_json::to_value((
            "apexes-jetstream-consumer-policy-v1",
            scope.identity()?,
            durable,
            self.stream_created_ns.to_string(),
            self.consumer_created_ns.to_string(),
            &self.stream_config,
            &self.consumer_config,
        ))
        .map_err(|_| "encode JetStream policy identity")?;
        digest_policy(value)
    }
}

struct PolicyGuard {
    context: jetstream::Context,
    scope: DurableScope,
    durable: String,
    expected: PolicyIdentity,
    #[cfg(unix)]
    selected_sha256: Option<String>,
    refused: AtomicBool,
    timeout: Duration,
}

/// Refuse a guarded handle if an admitted operation exits without a complete
/// outcome (including cancellation or unwinding). In particular, dropping a
/// pull future does not cancel a request already waiting at the broker, and
/// dropping an ACK future does not establish whether the broker applied it.
struct OperationFence<'a> {
    refused: Option<&'a AtomicBool>,
}

impl<'a> OperationFence<'a> {
    fn new(guard: Option<&'a PolicyGuard>) -> Self {
        Self {
            refused: guard.map(|guard| &guard.refused),
        }
    }

    fn complete(mut self) {
        self.refused = None;
    }
}

impl Drop for OperationFence<'_> {
    fn drop(&mut self) {
        if let Some(refused) = self.refused {
            refused.store(true, Ordering::Release);
        }
    }
}

/// Bounded consumer progress projection. Stream, consumer and producer
/// sequences are different namespaces; never compare them as counts.
#[cfg(unix)]
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct AckProgress {
    pub ack_floor_consumer_sequence: u64,
    pub ack_floor_stream_sequence: u64,
    pub delivered_consumer_sequence: u64,
    pub delivered_stream_sequence: u64,
    pub num_ack_pending: usize,
    pub num_redelivered: usize,
    pub num_pending: u64,
}

#[cfg(unix)]
impl AckProgress {
    fn from_info(info: &jetstream::consumer::Info) -> Result<Self, String> {
        let value = Self {
            ack_floor_consumer_sequence: info.ack_floor.consumer_sequence,
            ack_floor_stream_sequence: info.ack_floor.stream_sequence,
            delivered_consumer_sequence: info.delivered.consumer_sequence,
            delivered_stream_sequence: info.delivered.stream_sequence,
            num_ack_pending: info.num_ack_pending,
            num_redelivered: info.num_redelivered,
            num_pending: info.num_pending,
        };
        value.validate(info.num_waiting)?;
        Ok(value)
    }

    fn validate(&self, waiting: usize) -> Result<(), String> {
        if waiting != 0
            || self.num_ack_pending > 1
            || self.ack_floor_consumer_sequence > self.delivered_consumer_sequence
            || self.ack_floor_stream_sequence > self.delivered_stream_sequence
            || (self.ack_floor_consumer_sequence == 0) != (self.ack_floor_stream_sequence == 0)
        {
            return Err("JetStream ACK progress is contradictory or a pull is waiting".into());
        }
        Ok(())
    }
}

#[cfg(unix)]
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct RetainedFloor {
    pub(crate) producer_sequence: u64,
    pub(crate) payload: Vec<u8>,
}

#[cfg(unix)]
pub(crate) struct AckFloorReadback {
    pub(crate) progress: AckProgress,
    pub(crate) retained: Option<RetainedFloor>,
}

/// Exact producer-to-stream mapping for one observed retained payload.
#[cfg(unix)]
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct RetainedPrefixRow {
    pub producer_sequence: u64,
    pub stream_sequence: u64,
    pub payload_sha256: String,
}

impl PolicyGuard {
    async fn check(&self) -> Result<(), String> {
        self.checked_info().await.map(|_| ())
    }

    async fn checked_info(&self) -> Result<jetstream::consumer::Info, String> {
        if self.refused.load(Ordering::Acquire) {
            return Err("JetStream policy guard latched; explicit rebind required".into());
        }
        // A cancelled check must not leave the handle admitted. The only
        // path that clears the latch is a complete successful observation.
        self.refused.store(true, Ordering::Release);
        let checked: Result<jetstream::consumer::Info, String> =
            tokio::time::timeout(self.timeout, async {
                let stream = self
                    .context
                    .get_stream(self.scope.stream())
                    .await
                    .map_err(|_| "JetStream policy stream lookup failed".to_owned())?;
                jetstream_policy::validate_stream(&stream.cached_info().config, &self.scope)?;
                let consumer: PullConsumer = stream
                    .get_consumer(&self.durable)
                    .await
                    .map_err(|_| "JetStream policy consumer lookup failed".to_owned())?;
                validate_consumer(
                    consumer.cached_info(),
                    &self.scope,
                    &self.durable,
                    self.timeout,
                )?;
                let actual = PolicyIdentity::new(stream.cached_info(), consumer.cached_info());
                if actual != self.expected {
                    return Err(
                        "JetStream admitted stream or consumer identity/policy changed".into(),
                    );
                }
                Ok(consumer.cached_info().clone())
            })
            .await
            .map_err(|_| "JetStream policy check deadline elapsed".to_owned())?;
        let info = checked?;
        self.refused.store(false, Ordering::Release);
        Ok(info)
    }

    #[cfg(unix)]
    async fn scan_prefix(&self, payloads: &[String]) -> Result<Vec<RetainedPrefixRow>, String> {
        let stream = self
            .context
            .get_stream(self.scope.stream())
            .await
            .map_err(|_| "JetStream retained prefix stream lookup failed".to_owned())?;
        jetstream_policy::validate_stream(&stream.cached_info().config, &self.scope)?;
        if stream.cached_info().created.unix_timestamp_nanos() != self.expected.stream_created_ns
            || stream.cached_info().config != self.expected.stream_config
        {
            return Err("JetStream retained prefix stream identity/policy changed".into());
        }
        let subject = self.scope.subject();
        let mut rows = Vec::with_capacity(payloads.len());
        let mut next = 1;
        for (index, local) in payloads.iter().enumerate() {
            let raw = stream
                .raw_message_builder()
                .sequence(next)
                .next_by_subject(subject.clone())
                .send()
                .await
                .map_err(|_| "selected retained prefix message unavailable".to_owned())?;
            if raw.sequence < next
                || raw.subject.as_str() != subject
                || single_header(&raw.headers, header::NATS_EXPECTED_STREAM)? != self.scope.stream()
            {
                return Err("retained prefix stream or subject identity differs".into());
            }
            let (producer, _) = self
                .scope
                .decode(
                    raw.subject.as_str(),
                    single_header(&raw.headers, header::NATS_MESSAGE_ID)?,
                    &raw.payload,
                )
                .map_err(|_| {
                    "retained prefix producer identity or canonical bytes differ".to_owned()
                })?;
            if producer != index as u64 + 1 || raw.payload.as_ref() != local.as_bytes() {
                return Err("retained prefix producer sequence or exact local bytes differ".into());
            }
            rows.push(RetainedPrefixRow {
                producer_sequence: producer,
                stream_sequence: raw.sequence,
                payload_sha256: format!("{:x}", Sha256::digest(&raw.payload)),
            });
            next = raw
                .sequence
                .checked_add(1)
                .ok_or("retained stream sequence exhausted")?;
        }
        Ok(rows)
    }

    #[cfg(unix)]
    async fn retained_floor(
        &self,
        progress: &AckProgress,
    ) -> Result<Option<RetainedFloor>, String> {
        let sequence = progress.ack_floor_stream_sequence;
        if sequence == 0 {
            return Ok(None);
        }
        let stream = self
            .context
            .get_stream(self.scope.stream())
            .await
            .map_err(|_| "JetStream ACK floor stream lookup failed".to_owned())?;
        jetstream_policy::validate_stream(&stream.cached_info().config, &self.scope)?;
        if stream.cached_info().created.unix_timestamp_nanos() != self.expected.stream_created_ns
            || stream.cached_info().config != self.expected.stream_config
        {
            return Err("JetStream ACK floor stream identity/policy changed".into());
        }
        let raw = stream
            .get_raw_message(sequence)
            .await
            .map_err(|_| "selected ACK floor retained message unavailable".to_owned())?;
        if raw.sequence != sequence
            || single_header(&raw.headers, header::NATS_EXPECTED_STREAM)? != self.scope.stream()
        {
            return Err("retained ACK floor stream identity differs".into());
        }
        let (producer_sequence, _) = self
            .scope
            .decode(
                raw.subject.as_str(),
                single_header(&raw.headers, header::NATS_MESSAGE_ID)?,
                &raw.payload,
            )
            .map_err(|_| {
                "retained ACK floor producer identity or canonical bytes differ".to_owned()
            })?;
        Ok(Some(RetainedFloor {
            producer_sequence,
            payload: raw.payload.to_vec(),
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
    /// A guarded admission check failed; this call did not send an ACK.
    PolicyRefusedBeforeAck,
}

impl std::fmt::Display for AckFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::DeadlineElapsed => "JetStream ack deadline elapsed (outcome ambiguous)",
            Self::BrokerOrTransport => "JetStream ack failed (outcome may be ambiguous)",
            Self::PolicyRefusedBeforeAck => {
                "JetStream policy refused before ACK (no ACK sent by this call)"
            }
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
    guard: Option<&'a PolicyGuard>,
    _owner: PhantomData<&'a mut JetStreamConsumer>,
}

impl Delivery<'_> {
    #[cfg(unix)]
    pub(crate) fn selected_policy_sha256(&self) -> Option<&str> {
        self.guard
            .as_ref()
            .and_then(|guard| guard.selected_sha256.as_deref())
    }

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
    /// No retry or negative acknowledgment is issued on failure. A guarded
    /// handle latches on interrupted or unconfirmed ACK after admission.
    pub async fn ack_observed(self) -> Result<(), AckFailure> {
        if let Some(guard) = self.guard {
            guard
                .check()
                .await
                .map_err(|_| AckFailure::PolicyRefusedBeforeAck)?;
        }
        let fence = OperationFence::new(self.guard);
        let result = confirm_ack(self.timeout, self.message.double_ack()).await;
        if result.is_ok() {
            fence.complete();
        }
        result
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

    #[test]
    fn operation_fence_completion_cannot_clear_existing_policy_refusal() {
        let refused = AtomicBool::new(false);
        OperationFence {
            refused: Some(&refused),
        }
        .complete();
        assert!(!refused.load(Ordering::Acquire));
        let fence = OperationFence {
            refused: Some(&refused),
        };
        refused.store(true, Ordering::Release);
        fence.complete();
        assert!(refused.load(Ordering::Acquire));
    }

    #[tokio::test]
    async fn operation_fence_latches_on_cancelled_future_after_admission() {
        use std::future::pending;
        let refused = AtomicBool::new(false);
        let mut future = Box::pin(async {
            let _fence = OperationFence {
                refused: Some(&refused),
            };
            pending::<()>().await;
        });
        // Poll until a timer wins; cancellation has to drop the live token.
        tokio::select! {
            () = &mut future => panic!("unexpected completion"),
            () = tokio::time::sleep(Duration::from_millis(10)) => {}
        }
        assert!(!refused.load(Ordering::Acquire));
        drop(future);
        assert!(refused.load(Ordering::Acquire));
    }

    #[tokio::test]
    async fn uncertain_ack_latches_after_admission_but_confirmed_ack_does_not() {
        let refused = AtomicBool::new(false);
        for outcome in [Ok(()), Err("transport")] {
            refused.store(false, Ordering::Release);
            let fence = OperationFence {
                refused: Some(&refused),
            };
            let result = confirm_ack(Duration::from_millis(50), async { outcome }).await;
            if result.is_ok() {
                fence.complete();
            } else {
                drop(fence);
            }
            assert_eq!(refused.load(Ordering::Acquire), outcome.is_err());
        }
        refused.store(false, Ordering::Release);
        let fence = OperationFence {
            refused: Some(&refused),
        };
        let result = confirm_ack(
            Duration::from_millis(10),
            std::future::pending::<Result<(), ()>>(),
        )
        .await;
        assert_eq!(result, Err(AckFailure::DeadlineElapsed));
        drop(fence);
        assert!(refused.load(Ordering::Acquire));
    }

    #[test]
    fn operation_fence_latches_during_unwind_and_is_noop_without_guard() {
        let refused = AtomicBool::new(false);
        let unwind = std::panic::catch_unwind(|| {
            let _fence = OperationFence {
                refused: Some(&refused),
            };
            panic!("interrupted operation");
        });
        assert!(unwind.is_err());
        assert!(refused.load(Ordering::Acquire));
        OperationFence::new(None).complete();
        drop(OperationFence::new(None));
    }

    #[cfg(unix)]
    #[test]
    fn ack_progress_refuses_contradictory_counters_and_waiting_pull() {
        let valid = AckProgress {
            ack_floor_consumer_sequence: 1,
            ack_floor_stream_sequence: 20,
            delivered_consumer_sequence: 2,
            delivered_stream_sequence: 30,
            num_ack_pending: 1,
            num_redelivered: 0,
            num_pending: 5,
        };
        assert!(valid.validate(0).is_ok());
        assert!(valid.validate(1).is_err());
        let mut changed = valid.clone();
        changed.ack_floor_consumer_sequence = 3;
        assert!(changed.validate(0).is_err());
        changed = valid.clone();
        changed.ack_floor_stream_sequence = 31;
        assert!(changed.validate(0).is_err());
        changed = valid.clone();
        changed.num_ack_pending = 2;
        assert!(changed.validate(0).is_err());
        changed = valid.clone();
        changed.ack_floor_consumer_sequence = 0;
        assert!(changed.validate(0).is_err());
        changed.ack_floor_stream_sequence = 0;
        assert!(changed.validate(0).is_ok());
        changed = valid;
        changed.ack_floor_stream_sequence = 0;
        assert!(changed.validate(0).is_err());
    }

    #[test]
    fn policy_hash_canonicalizes_nested_object_keys_but_not_arrays() {
        let first: serde_json::Value =
            serde_json::from_str(r#"{"z":{"b":2,"a":1},"a":[1,2]}"#).unwrap();
        let reordered: serde_json::Value =
            serde_json::from_str(r#"{"a":[1,2],"z":{"a":1,"b":2}}"#).unwrap();
        let changed: serde_json::Value =
            serde_json::from_str(r#"{"a":[2,1],"z":{"a":1,"b":2}}"#).unwrap();
        let expected = format!("{:x}", Sha256::digest(br#"{"a":[1,2],"z":{"a":1,"b":2}}"#));
        assert_eq!(digest_policy(first).unwrap(), expected);
        assert_eq!(digest_policy(reordered).unwrap(), expected);
        assert_ne!(digest_policy(changed).unwrap(), expected);
        assert!(digest_policy(serde_json::json!("x".repeat(MAX_POLICY_BYTES))).is_err());
    }

    #[test]
    fn canonical_policy_selection_rejects_missing_or_noncanonical_digest() {
        assert!(validate_policy_sha256(&"0123456789abcdef".repeat(4)).is_ok());
        for value in [
            "".into(),
            "0".repeat(63),
            "0".repeat(65),
            "A".repeat(64),
            "g".repeat(64),
            "é".repeat(32),
        ] {
            assert!(validate_policy_sha256(&value).is_err());
        }
    }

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
