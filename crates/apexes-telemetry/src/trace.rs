//! Opt-in, best-effort tracing. Only fixed operation names and internally
//! generated identifiers enter the exporter; arbitrary tracing fields do not.
use std::future::Future;
use std::sync::OnceLock;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use serde_json::{Value, json};
mod queue;
use queue::{QueueCounts, TraceReceiver, TraceSender};
use tracing::Instrument;
use uuid::Uuid;

const QUEUE: usize = 1024;
const BATCH: usize = 64;
const MAX_RESPONSE_BYTES: usize = 16 * 1024;
const COLLECTOR: &str = "http://127.0.0.1:4318/v1/traces";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Context {
    trace: [u8; 16],
    span: [u8; 8],
}

impl Context {
    pub fn root() -> Self {
        Self {
            trace: *Uuid::new_v4().as_bytes(),
            span: Self::new_span(),
        }
    }

    fn new_span() -> [u8; 8] {
        let mut span = [0; 8];
        span.copy_from_slice(&Uuid::new_v4().as_bytes()[8..]);
        span
    }

    pub fn child(self) -> Self {
        Self {
            trace: self.trace,
            span: Self::new_span(),
        }
    }

    pub fn traceparent(self) -> String {
        format!("00-{}-{}-01", hex(&self.trace), hex(&self.span))
    }

    /// Strict W3C version-00 sampled context. Unsampled/unsupported contexts
    /// are deliberately not admitted by this sampled-only exporter.
    pub fn parse_sampled(value: &str) -> Option<Self> {
        let mut fields = value.split('-');
        if fields.next()? != "00" {
            return None;
        }
        let trace = decode(fields.next()?)?;
        let span = decode(fields.next()?)?;
        if fields.next()? != "01" || fields.next().is_some() {
            return None;
        }
        Some(Self { trace, span })
    }
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn decode<const N: usize>(s: &str) -> Option<[u8; N]> {
    if s.len() != N * 2
        || !s
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    {
        return None;
    }
    let mut bytes = [0; N];
    for (i, byte) in bytes.iter_mut().enumerate() {
        *byte = u8::from_str_radix(&s[i * 2..i * 2 + 2], 16).ok()?;
    }
    (bytes != [0; N]).then_some(bytes)
}

#[derive(Clone, Copy)]
pub enum Service {
    Engine,
    MarketGateway,
}

impl Service {
    fn name(self) -> &'static str {
        match self {
            Self::Engine => "apexes-engine",
            Self::MarketGateway => "apexes-market-data-gateway",
        }
    }
}

#[derive(Clone, Copy)]
pub enum Operation {
    EmsDispatch,
    OmsSubmit,
    ExchangeSubmit,
    GatewayStream,
    EngineCommand,
}

impl Operation {
    fn name(self) -> &'static str {
        match self {
            Self::EmsDispatch => "ems.dispatch",
            Self::OmsSubmit => "oms.submit",
            Self::ExchangeSubmit => "exchange.submit",
            Self::GatewayStream => "gateway.stream",
            Self::EngineCommand => "engine.command",
        }
    }
}

#[derive(Debug)]
struct Record {
    context: Context,
    parent: Option<Context>,
    operation: &'static str,
    start_ns: u128,
    duration_ns: u128,
    completed: bool,
}

impl Record {
    fn otlp(&self) -> Value {
        let mut span = json!({
            "traceId": hex(&self.context.trace),
            "spanId": hex(&self.context.span),
            "name": self.operation,
            "kind": 1,
            "startTimeUnixNano": self.start_ns.to_string(),
            "endTimeUnixNano": self.start_ns.saturating_add(self.duration_ns).to_string(),
            "attributes": [{"key": "apexes.completed", "value": {"boolValue": self.completed}}]
        });
        if let Some(parent) = self.parent {
            span["parentSpanId"] = json!(hex(&parent.span));
        }
        span
    }
}

fn payload(service: Service, batch: &[Record]) -> Value {
    json!({"resourceSpans": [{
        "resource": {"attributes": [{"key": "service.name", "value": {"stringValue": service.name()}}]},
        "scopeSpans": [{"scope": {"name": "apexes.telemetry"}, "spans": batch.iter().map(Record::otlp).collect::<Vec<_>>() }]
    }]})
}

static SENDER: OnceLock<TraceSender> = OnceLock::new();
static EXPORT_FAILED: AtomicU64 = AtomicU64::new(0);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Delivery {
    Confirmed { rejected: usize },
    Unconfirmed,
}

#[derive(Default)]
struct DeliveryMetrics {
    active: AtomicBool,
    in_flight: AtomicU64,
    confirmed: AtomicU64,
    rejected: AtomicU64,
    unconfirmed: AtomicU64,
    batches: AtomicU64,
}

static DELIVERY: DeliveryMetrics = DeliveryMetrics {
    active: AtomicBool::new(false),
    in_flight: AtomicU64::new(0),
    confirmed: AtomicU64::new(0),
    rejected: AtomicU64::new(0),
    unconfirmed: AtomicU64::new(0),
    batches: AtomicU64::new(0),
};

impl DeliveryMetrics {
    fn record(&self, submitted: usize, outcome: Delivery) -> usize {
        self.batches.fetch_add(1, Ordering::Relaxed);
        match outcome {
            Delivery::Confirmed { rejected } if rejected <= submitted => {
                self.confirmed
                    .fetch_add((submitted - rejected) as u64, Ordering::Relaxed);
                self.rejected.fetch_add(rejected as u64, Ordering::Relaxed);
                rejected
            }
            _ => {
                self.unconfirmed
                    .fetch_add(submitted as u64, Ordering::Relaxed);
                submitted
            }
        }
    }
}

struct WorkerGuard<'a>(&'a DeliveryMetrics);
impl Drop for WorkerGuard<'_> {
    fn drop(&mut self) {
        self.0.active.store(false, Ordering::Relaxed);
        self.0.in_flight.store(0, Ordering::Relaxed);
    }
}

struct BatchGuard<'a> {
    metrics: &'a DeliveryMetrics,
    failed: &'a AtomicU64,
    submitted: usize,
    outcome: Delivery,
}
impl Drop for BatchGuard<'_> {
    fn drop(&mut self) {
        let failed = self.metrics.record(self.submitted, self.outcome);
        self.failed.fetch_add(failed as u64, Ordering::Relaxed);
        self.metrics.in_flight.store(0, Ordering::Relaxed);
    }
}

pub fn dropped_spans() -> u64 {
    SENDER.get().map_or(0, |sender| sender.counts().dropped())
}

pub fn failed_export_spans() -> u64 {
    EXPORT_FAILED.load(Ordering::Relaxed)
}

/// Call after constructing the service runtime. No external URL, proxy,
/// redirects, credentials, retries, disk spool or unbounded queue.
pub fn start_local_export(service: Service, runtime: &tokio::runtime::Handle) {
    if !std::env::var("APEXES_OTLP_LOCAL").is_ok_and(|value| value == "1") {
        return;
    }
    let Ok(client) = local_client() else {
        tracing::warn!("local trace exporter initialization failed");
        return;
    };
    let (sender, receiver) = queue::channel(QUEUE);
    if SENDER.set(sender).is_err() {
        return;
    }
    runtime.spawn(export_worker(
        client,
        COLLECTOR,
        service,
        receiver,
        &DELIVERY,
        &EXPORT_FAILED,
    ));
}

async fn export_worker(
    client: reqwest::Client,
    endpoint: &str,
    service: Service,
    mut receiver: TraceReceiver,
    metrics: &DeliveryMetrics,
    failed: &AtomicU64,
) {
    metrics.active.store(true, Ordering::Relaxed);
    let _worker = WorkerGuard(metrics);
    while let Some(record) = receiver.recv().await {
        let mut batch = Vec::with_capacity(BATCH);
        batch.push(record.into_record());
        while batch.len() < BATCH {
            match receiver.try_recv() {
                Ok(next) => batch.push(next.into_record()),
                Err(_) => break,
            }
        }
        metrics
            .in_flight
            .store(batch.len() as u64, Ordering::Relaxed);
        // Cancellation during an HTTP request cannot establish delivery.
        let mut guard = BatchGuard {
            metrics,
            failed,
            submitted: batch.len(),
            outcome: Delivery::Unconfirmed,
        };
        guard.outcome = send_batch(&client, endpoint, service, &batch).await;
    }
}

fn local_client() -> Result<reqwest::Client, reqwest::Error> {
    reqwest::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(Duration::from_secs(2))
        .build()
}

/// OTLP JSON uses decimal strings for int64 fields; accept exact JSON
/// integers as well. Never retain the collector's diagnostic message.
// Deserialize directly into structs: unlike a JSON Value map this refuses
// duplicate fields, including equivalent JSON-escaped field names.
#[derive(serde::Deserialize, Default)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct ExportResponse {
    #[serde(default, deserialize_with = "object_only")]
    partial_success: PartialSuccess,
}

#[derive(serde::Deserialize, Default)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct PartialSuccess {
    #[serde(default)]
    rejected_spans: RejectedCount,
    #[serde(default, rename = "errorMessage")]
    _error_message: String,
}

#[derive(serde::Deserialize)]
#[serde(untagged)]
enum RejectedCount {
    Integer(u64),
    Text(String),
}

impl Default for RejectedCount {
    fn default() -> Self {
        Self::Integer(0)
    }
}

// Serde-derived structs also support positional sequences by default.
// OTLP responses must be JSON objects, never positional arrays.
fn object_only<'de, D, T>(deserializer: D) -> Result<T, D::Error>
where
    D: serde::Deserializer<'de>,
    T: serde::Deserialize<'de>,
{
    struct ObjectVisitor<T>(std::marker::PhantomData<T>);
    impl<'de, T: serde::Deserialize<'de>> serde::de::Visitor<'de> for ObjectVisitor<T> {
        type Value = T;

        fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            formatter.write_str("an OTLP response object")
        }

        fn visit_map<M: serde::de::MapAccess<'de>>(self, map: M) -> Result<T, M::Error> {
            T::deserialize(serde::de::value::MapAccessDeserializer::new(map))
        }
    }
    deserializer.deserialize_map(ObjectVisitor(std::marker::PhantomData))
}

fn rejected_spans(body: &[u8], submitted: usize) -> Option<usize> {
    let mut parser = serde_json::Deserializer::from_slice(body);
    let response: ExportResponse = object_only(&mut parser).ok()?;
    parser.end().ok()?;
    let rejected = match response.partial_success.rejected_spans {
        RejectedCount::Integer(value) => usize::try_from(value).ok()?,
        RejectedCount::Text(value) => {
            if value.is_empty() || !value.bytes().all(|b| b.is_ascii_digit()) {
                return None;
            }
            value.parse::<usize>().ok()?
        }
    };
    (rejected <= submitted).then_some(rejected)
}

async fn send_batch(
    client: &reqwest::Client,
    endpoint: &str,
    service: Service,
    batch: &[Record],
) -> Delivery {
    let Ok(mut response) = client
        .post(endpoint)
        .json(&payload(service, batch))
        .send()
        .await
    else {
        return Delivery::Unconfirmed;
    };
    if response.status() != reqwest::StatusCode::OK {
        return Delivery::Unconfirmed;
    }
    if response
        .content_length()
        .is_some_and(|size| size > MAX_RESPONSE_BYTES as u64)
    {
        return Delivery::Unconfirmed;
    }
    let mut body = Vec::new();
    loop {
        match response.chunk().await {
            Ok(Some(chunk)) if chunk.len() <= MAX_RESPONSE_BYTES - body.len() => {
                body.extend_from_slice(&chunk);
            }
            Ok(None) => break,
            _ => return Delivery::Unconfirmed,
        }
    }
    rejected_spans(&body, batch.len()).map_or(Delivery::Unconfirmed, |rejected| {
        Delivery::Confirmed { rejected }
    })
}

tokio::task_local! {
    static CURRENT: Context;
}

pub fn current() -> Option<Context> {
    CURRENT.try_with(|context| *context).ok()
}

struct SpanGuard {
    sender: TraceSender,
    context: Context,
    parent: Option<Context>,
    operation: &'static str,
    start_ns: u128,
    started: Instant,
    completed: bool,
}

impl Drop for SpanGuard {
    fn drop(&mut self) {
        let record = Record {
            context: self.context,
            parent: self.parent,
            operation: self.operation,
            start_ns: self.start_ns,
            duration_ns: self.started.elapsed().as_nanos(),
            completed: self.completed,
        };
        self.sender.send(record);
    }
}

/// Explicitly scoped futures propagate context through awaited calls, not
/// through spawned tasks or messages. Completion means the future returned,
/// not that its domain operation succeeded. Cancellation is recorded on drop.
pub async fn observe<T>(operation: Operation, future: impl Future<Output = T>) -> T {
    let Some(sender) = SENDER.get() else {
        return future.await;
    };
    observe_with(sender, operation, future).await
}

/// Explicitly attach a caller-selected parent across a task or process
/// boundary. Parsing a traceparent does not authenticate its origin.
/// Only use contexts admitted by the application's trust policy.
/// The selected parent overrides the ambient task context for this span.
/// When export is disabled, the future runs unchanged.
pub async fn observe_from<T>(
    parent: Context,
    operation: Operation,
    future: impl Future<Output = T>,
) -> T {
    let Some(sender) = SENDER.get() else {
        return future.await;
    };
    observe_with_parent(sender, Some(parent), operation, future).await
}

async fn observe_with<T>(
    sender: &TraceSender,
    operation: Operation,
    future: impl Future<Output = T>,
) -> T {
    observe_with_parent(sender, current(), operation, future).await
}

async fn observe_with_parent<T>(
    sender: &TraceSender,
    parent: Option<Context>,
    operation: Operation,
    future: impl Future<Output = T>,
) -> T {
    let context = parent.map_or_else(Context::root, Context::child);
    let mut guard = SpanGuard {
        sender: sender.clone(),
        context,
        parent,
        operation: operation.name(),
        start_ns: SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos(),
        started: Instant::now(),
        completed: false,
    };
    let span = tracing::info_span!("operation", operation = operation.name(), traceparent = %context.traceparent());
    let value = CURRENT.scope(context, future.instrument(span)).await;
    guard.completed = true;
    value
}

/// Fixed-name counters for the protected metrics endpoints.
pub fn render_export_metrics() -> String {
    let queued = SENDER.get().map_or(0, TraceSender::queued);
    let counts = SENDER
        .get()
        .map_or(QueueCounts::default(), TraceSender::counts);
    format!(
        concat!(
            "# TYPE apexes_trace_dropped_spans_total counter\napexes_trace_dropped_spans_total {}\n",
            "# TYPE apexes_trace_failed_export_spans_total counter\napexes_trace_failed_export_spans_total {}\n",
            "# TYPE apexes_trace_export_worker_active gauge\napexes_trace_export_worker_active {}\n",
            "# TYPE apexes_trace_export_queued_spans gauge\napexes_trace_export_queued_spans {}\n",
            "# TYPE apexes_trace_export_inflight_spans gauge\napexes_trace_export_inflight_spans {}\n",
            "# TYPE apexes_trace_export_confirmed_spans_total counter\napexes_trace_export_confirmed_spans_total {}\n",
            "# TYPE apexes_trace_export_rejected_spans_total counter\napexes_trace_export_rejected_spans_total {}\n",
            "# TYPE apexes_trace_export_unconfirmed_spans_total counter\napexes_trace_export_unconfirmed_spans_total {}\n",
            "# TYPE apexes_trace_export_batches_total counter\napexes_trace_export_batches_total {}\n",
            "# TYPE apexes_trace_queue_admitted_spans_total counter\napexes_trace_queue_admitted_spans_total {}\n",
            "# TYPE apexes_trace_queue_full_spans_total counter\napexes_trace_queue_full_spans_total {}\n",
            "# TYPE apexes_trace_queue_closed_spans_total counter\napexes_trace_queue_closed_spans_total {}\n",
            "# TYPE apexes_trace_queue_abandoned_spans_total counter\napexes_trace_queue_abandoned_spans_total {}\n"
        ),
        counts.dropped(),
        failed_export_spans(),
        u8::from(DELIVERY.active.load(Ordering::Relaxed)),
        queued,
        DELIVERY.in_flight.load(Ordering::Relaxed),
        DELIVERY.confirmed.load(Ordering::Relaxed),
        DELIVERY.rejected.load(Ordering::Relaxed),
        DELIVERY.unconfirmed.load(Ordering::Relaxed),
        DELIVERY.batches.load(Ordering::Relaxed),
        counts.admitted,
        counts.full,
        counts.closed,
        counts.abandoned
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn context_roundtrip_and_strict_refusal() {
        let parent = Context::root();
        let child = parent.child();
        assert_eq!(parent.trace, child.trace);
        assert_ne!(parent.span, child.span);
        assert_eq!(Context::parse_sampled(&parent.traceparent()), Some(parent));
        for value in [
            "00-00000000000000000000000000000000-1111111111111111-01",
            "00-11111111111111111111111111111111-0000000000000000-01",
            "00-11111111111111111111111111111111-1111111111111111-00",
            "01-11111111111111111111111111111111-1111111111111111-01",
            "00-11111111111111111111111111111111-1111111111111111-01-extra",
            "00-AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA-1111111111111111-01",
        ] {
            assert_eq!(Context::parse_sampled(value), None);
        }
    }

    #[tokio::test]
    async fn awaited_ems_oms_exchange_chain_exports_only_allowlisted_fields() {
        let (sender, mut receiver) = queue::channel(8);
        let secret = "PRIVATE-EXCHANGE-TOKEN";
        let result = observe_with(&sender, Operation::EmsDispatch, async {
            let parent = current().unwrap();
            let result = observe_with(&sender, Operation::OmsSubmit, async {
                tokio::task::yield_now().await;
                assert_eq!(current().unwrap().trace, parent.trace);
                observe_with(&sender, Operation::ExchangeSubmit, async { secret }).await
            })
            .await;
            assert_eq!(current(), Some(parent));
            result
        })
        .await;
        assert_eq!(result, secret);
        assert_eq!(current(), None);
        let exchange = receiver.try_recv().unwrap().into_record();
        let oms = receiver.try_recv().unwrap().into_record();
        let ems = receiver.try_recv().unwrap().into_record();
        assert_eq!(exchange.parent, Some(oms.context));
        assert_eq!(oms.parent, Some(ems.context));
        assert_eq!(ems.parent, None);
        assert!(exchange.completed && oms.completed && ems.completed);
        let encoded = payload(Service::Engine, &[exchange, oms, ems]);
        let spans = encoded["resourceSpans"][0]["scopeSpans"][0]["spans"]
            .as_array()
            .unwrap();
        assert_eq!(spans.len(), 3);
        assert_eq!(spans[0]["traceId"], spans[2]["traceId"]);
        assert_eq!(spans[0]["parentSpanId"], spans[1]["spanId"]);
        assert!(spans[2].get("parentSpanId").is_none());
        assert!(!encoded.to_string().contains(secret));
    }

    #[tokio::test]
    async fn selected_parent_overrides_ambient_and_restores_it_after_await() {
        let (sender, mut receiver) = queue::channel(8);
        let remote = Context::root();
        let ambient = Context::root();
        CURRENT
            .scope(ambient, async {
                let returned =
                    observe_with_parent(&sender, Some(remote), Operation::GatewayStream, async {
                        let local = current().unwrap();
                        assert_eq!(local.trace, remote.trace);
                        assert_ne!(local.span, remote.span);
                        observe_with(&sender, Operation::EngineCommand, async {
                            assert_eq!(current().unwrap().trace, remote.trace);
                            tokio::task::yield_now().await;
                            42
                        })
                        .await
                    })
                    .await;
                assert_eq!(returned, 42);
                assert_eq!(current(), Some(ambient));
            })
            .await;
        assert_eq!(current(), None);
        let nested = receiver.try_recv().unwrap().into_record();
        let local = receiver.try_recv().unwrap().into_record();
        assert_eq!(local.parent, Some(remote));
        assert_eq!(nested.parent, Some(local.context));
        assert!(local.completed && nested.completed);
        assert!(receiver.try_recv().is_err());
    }

    #[tokio::test]
    async fn explicit_parent_survives_spawn_and_cancellation_without_context_leak() {
        let (sender, mut receiver) = queue::channel(8);
        let remote = Context::root();
        let task = tokio::spawn(async move {
            assert!(current().is_none());
            let timeout = tokio::time::timeout(
                Duration::from_millis(10),
                observe_with_parent(&sender, Some(remote), Operation::GatewayStream, async {
                    assert_eq!(current().unwrap().trace, remote.trace);
                    std::future::pending::<()>().await;
                }),
            )
            .await;
            assert!(timeout.is_err());
            assert!(current().is_none());
        });
        task.await.unwrap();
        let record = receiver.try_recv().unwrap().into_record();
        assert_eq!(record.parent, Some(remote));
        assert_eq!(record.context.trace, remote.trace);
        assert!(!record.completed);
    }

    #[tokio::test]
    async fn full_queue_does_not_block_operation_and_cancelled_span_is_recorded() {
        let (sender, mut receiver) = queue::channel(1);
        observe_with(&sender, Operation::OmsSubmit, async {}).await;
        let returned = observe_with(&sender, Operation::OmsSubmit, async { 42 }).await;
        assert_eq!(returned, 42);
        assert!(receiver.try_recv().unwrap().into_record().completed);
        assert!(receiver.try_recv().is_err());
        let timed = tokio::time::timeout(
            Duration::from_millis(1),
            observe_with(
                &sender,
                Operation::ExchangeSubmit,
                std::future::pending::<()>(),
            ),
        )
        .await;
        assert!(timed.is_err());
        assert!(!receiver.try_recv().unwrap().into_record().completed);
        assert_eq!(current(), None);
    }

    #[tokio::test]
    async fn admission_full_queue_and_closed_queue_are_independent() {
        let (sender, mut receiver) = queue::channel(2);
        for _ in 0..2 {
            observe_with(&sender, Operation::GatewayStream, async {}).await;
        }
        assert_eq!(sender.queued(), 2);
        assert_eq!(
            sender.counts(),
            QueueCounts {
                admitted: 2,
                ..Default::default()
            }
        );
        let result = observe_with(&sender, Operation::EngineCommand, async { 42 }).await;
        assert_eq!(result, 42);
        assert_eq!(sender.counts().full, 1);
        assert_eq!(sender.counts().dropped(), 1);
        let consumed = receiver.try_recv().unwrap().into_record();
        assert!(consumed.completed);
        drop(consumed);
        assert_eq!(sender.counts().abandoned, 0);
        observe_with(&sender, Operation::OmsSubmit, async {}).await;
        assert_eq!(sender.counts().admitted, 3);
        drop(receiver);
        assert_eq!(sender.queued(), 0);
        assert!(sender.is_closed());
        assert_eq!(sender.counts().abandoned, 2);
        observe_with(&sender, Operation::ExchangeSubmit, async {}).await;
        assert_eq!(
            sender.counts(),
            QueueCounts {
                admitted: 3,
                full: 1,
                closed: 1,
                abandoned: 2
            }
        );
        assert_eq!(sender.counts().dropped(), 2);
    }

    #[tokio::test]
    async fn never_polled_worker_abandons_all_queued_spans_without_export_attempt() {
        let (sender, receiver) = queue::channel(4);
        for _ in 0..4 {
            observe_with(&sender, Operation::GatewayStream, async {}).await;
        }
        let metrics = DeliveryMetrics::default();
        let failed = AtomicU64::new(0);
        let worker = export_worker(
            local_client().unwrap(),
            COLLECTOR,
            Service::MarketGateway,
            receiver,
            &metrics,
            &failed,
        );
        drop(worker);
        assert_eq!(sender.counts().admitted, 4);
        assert_eq!(sender.counts().abandoned, 4);
        assert_eq!(sender.counts().dropped(), 0);
        assert_eq!(sender.queued(), 0);
        assert!(!metrics.active.load(Ordering::Relaxed));
        assert_eq!(metrics.batches.load(Ordering::Relaxed), 0);
        assert_eq!(metrics.unconfirmed.load(Ordering::Relaxed), 0);
        assert_eq!(failed.load(Ordering::Relaxed), 0);
    }

    #[tokio::test]
    async fn cancellation_with_a_full_batch_and_queued_tail_reconciles_separately() {
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};
        let collector = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/slow"))
            .respond_with(ResponseTemplate::new(200).set_delay(Duration::from_secs(5)))
            .mount(&collector)
            .await;
        let (sender, receiver) = queue::channel(BATCH + 3);
        for _ in 0..BATCH + 3 {
            observe_with(&sender, Operation::GatewayStream, async {}).await;
        }
        observe_with(&sender, Operation::GatewayStream, async {}).await;
        let metrics = DeliveryMetrics::default();
        let failed = AtomicU64::new(0);
        let endpoint = format!("{}/slow", collector.uri());
        let mut worker = Box::pin(export_worker(
            local_client().unwrap(),
            &endpoint,
            Service::MarketGateway,
            receiver,
            &metrics,
            &failed,
        ));
        tokio::select! {
            _ = &mut worker => panic!("worker ended unexpectedly"),
            _ = async { while metrics.in_flight.load(Ordering::Relaxed) == 0 {
                tokio::task::yield_now().await;
            } } => {}
        }
        assert_eq!(metrics.in_flight.load(Ordering::Relaxed), BATCH as u64);
        assert_eq!(sender.queued(), 3);
        observe_with(&sender, Operation::EngineCommand, async {}).await;
        drop(worker);
        observe_with(&sender, Operation::EngineCommand, async {}).await;
        let counts = sender.counts();
        assert_eq!(
            counts,
            QueueCounts {
                admitted: BATCH as u64 + 4,
                full: 1,
                closed: 1,
                abandoned: 4
            }
        );
        assert_eq!(metrics.unconfirmed.load(Ordering::Relaxed), BATCH as u64);
        assert_eq!(failed.load(Ordering::Relaxed), BATCH as u64);
        assert_eq!(metrics.batches.load(Ordering::Relaxed), 1);
        assert_eq!(metrics.confirmed.load(Ordering::Relaxed), 0);
        assert_eq!(metrics.rejected.load(Ordering::Relaxed), 0);
        assert_eq!(
            counts.admitted,
            counts.abandoned + metrics.unconfirmed.load(Ordering::Relaxed)
        );
        assert_eq!(sender.queued(), 0);
        assert_eq!(metrics.in_flight.load(Ordering::Relaxed), 0);
        assert!(!metrics.active.load(Ordering::Relaxed));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_producers_and_receiver_drop_reconcile_every_attempt() {
        let (sender, receiver) = queue::channel(32);
        let barrier = std::sync::Arc::new(tokio::sync::Barrier::new(5));
        let mut tasks = Vec::new();
        for _ in 0..4 {
            let sender = sender.clone();
            let barrier = barrier.clone();
            tasks.push(tokio::spawn(async move {
                // Ensure some queued observations before concurrent shutdown.
                for _ in 0..8 {
                    observe_with(&sender, Operation::OmsSubmit, async {}).await;
                }
                barrier.wait().await;
                for i in 0..256 {
                    assert_eq!(
                        observe_with(&sender, Operation::OmsSubmit, async { i }).await,
                        i
                    );
                    tokio::task::yield_now().await;
                }
            }));
        }
        barrier.wait().await;
        drop(receiver);
        for task in tasks {
            task.await.unwrap();
        }
        let counts = sender.counts();
        assert_eq!(counts.admitted, 32);
        assert_eq!(counts.abandoned, counts.admitted);
        assert_eq!(counts.admitted + counts.dropped(), 4 * (8 + 256));
        assert!(counts.closed > 0);
        assert_eq!(sender.queued(), 0);
    }

    #[tokio::test]
    async fn cancelled_span_is_admitted_and_abandoned_like_completed_span() {
        let (sender, receiver) = queue::channel(2);
        let timed = tokio::time::timeout(
            Duration::from_millis(1),
            observe_with(
                &sender,
                Operation::EngineCommand,
                std::future::pending::<()>(),
            ),
        )
        .await;
        assert!(timed.is_err());
        observe_with(&sender, Operation::EngineCommand, async {}).await;
        assert_eq!(sender.counts().admitted, 2);
        drop(receiver);
        assert_eq!(sender.counts().abandoned, 2);
        assert_eq!(sender.counts().dropped(), 0);
    }

    #[tokio::test]
    async fn worker_batches_and_distinguishes_explicit_rejection_from_uncertainty() {
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};
        let collector = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/partial"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_json(json!({"partialSuccess":{"rejectedSpans":"1"}})),
            )
            .expect(2)
            .mount(&collector)
            .await;
        let (sender, receiver) = queue::channel(QUEUE);
        for _ in 0..(BATCH + 2) {
            observe_with(&sender, Operation::GatewayStream, async {}).await;
        }
        let counts = sender.counts();
        assert_eq!(counts.admitted, (BATCH + 2) as u64);
        assert_eq!(counts.abandoned, 0);
        drop(sender);
        let metrics = DeliveryMetrics::default();
        let failed = AtomicU64::new(0);
        export_worker(
            local_client().unwrap(),
            &format!("{}/partial", collector.uri()),
            Service::MarketGateway,
            receiver,
            &metrics,
            &failed,
        )
        .await;
        collector.verify().await;
        assert_eq!(metrics.batches.load(Ordering::Relaxed), 2);
        assert_eq!(metrics.confirmed.load(Ordering::Relaxed), BATCH as u64);
        assert_eq!(metrics.rejected.load(Ordering::Relaxed), 2);
        assert_eq!(metrics.unconfirmed.load(Ordering::Relaxed), 0);
        assert_eq!(failed.load(Ordering::Relaxed), 2);
        assert!(!metrics.active.load(Ordering::Relaxed));
        assert_eq!(metrics.in_flight.load(Ordering::Relaxed), 0);
        assert_eq!(metrics.record(3, Delivery::Unconfirmed), 3);
        assert_eq!(metrics.unconfirmed.load(Ordering::Relaxed), 3);
        assert_eq!(metrics.record(3, Delivery::Confirmed { rejected: 3 }), 3);
        assert_eq!(metrics.rejected.load(Ordering::Relaxed), 5);
        assert_eq!(metrics.unconfirmed.load(Ordering::Relaxed), 3);
    }

    #[tokio::test]
    async fn cancelled_worker_accounts_for_inflight_without_claiming_delivery() {
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};
        let collector = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/slow"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_delay(Duration::from_secs(5))
                    .set_body_json(json!({})),
            )
            .mount(&collector)
            .await;
        let (sender, receiver) = queue::channel(QUEUE);
        observe_with(&sender, Operation::GatewayStream, async {}).await;
        let metrics = DeliveryMetrics::default();
        let failed = AtomicU64::new(0);
        let endpoint = format!("{}/slow", collector.uri());
        let mut worker = Box::pin(export_worker(
            local_client().unwrap(),
            &endpoint,
            Service::MarketGateway,
            receiver,
            &metrics,
            &failed,
        ));
        tokio::select! {
            _ = &mut worker => panic!("worker ended unexpectedly"),
            _ = async { while metrics.in_flight.load(Ordering::Relaxed) == 0 { tokio::task::yield_now().await; } } => {}
        }
        assert!(metrics.active.load(Ordering::Relaxed));
        assert_eq!(metrics.in_flight.load(Ordering::Relaxed), 1);
        drop(worker);
        assert!(!metrics.active.load(Ordering::Relaxed));
        assert_eq!(metrics.in_flight.load(Ordering::Relaxed), 0);
        assert_eq!(metrics.unconfirmed.load(Ordering::Relaxed), 1);
        assert_eq!(metrics.confirmed.load(Ordering::Relaxed), 0);
        assert_eq!(failed.load(Ordering::Relaxed), 1);
        assert!(sender.is_closed());
    }

    #[test]
    fn partial_rejection_counts_are_exact_and_bounded() {
        for (body, expected) in [
            (r#"{}"#, Some(0)),
            (r#"{"partialSuccess":{}}"#, Some(0)),
            (
                r#"{"partialSuccess":{"rejectedSpans":"0","errorMessage":"warning"}}"#,
                Some(0),
            ),
            (r#"{"partialSuccess":{"rejectedSpans":"2"}}"#, Some(2)),
            (r#"{"partialSuccess":{"rejectedSpans":3}}"#, Some(3)),
            (r#"{"partialSuccess":{"rejectedSpans":"4"}}"#, None),
            (r#"{"partialSuccess":{"rejectedSpans":-1}}"#, None),
            (r#"{"partialSuccess":{"rejectedSpans":1.5}}"#, None),
            (r#"{"partialSuccess":{"rejectedSpans":true}}"#, None),
            (
                r#"{"partialSuccess":{"rejectedSpans":"184467440737095516160"}}"#,
                None,
            ),
            (r#"{"partialSuccess":{"rejectedSpans":"+1"}}"#, None),
            (r#"{"partialSuccess":{"rejectedSpans":null}}"#, None),
            (r#"{"partialSuccess":{"errorMessage":42}}"#, None),
            (r#"{"partialSuccess":[]}"#, None),
            (r#"{"partial_success":{"rejected_spans":1}}"#, None),
            (r#"{"partialSuccess":{"rejected_spans":1}}"#, None),
            ("null", None),
            ("", None),
        ] {
            assert_eq!(rejected_spans(body.as_bytes(), 3), expected, "{body}");
        }
    }

    #[test]
    fn duplicate_response_fields_never_hide_rejected_spans() {
        for body in [
            r#"{"partialSuccess":{"rejectedSpans":3},"partialSuccess":{}}"#,
            r#"{"partialSuccess":{"rejectedSpans":3,"rejectedSpans":0}}"#,
            r#"{"partialSuccess":{"rejectedSpans":3,"rejected\u0053pans":0}}"#,
            r#"{"partialSuccess":{"errorMessage":"a","errorMessage":"b"}}"#,
            r#"{"partialSuccess":{},"partial\u0053uccess":{}}"#,
        ] {
            assert_eq!(rejected_spans(body.as_bytes(), 3), None, "{body}");
        }
    }

    #[test]
    fn response_requires_objects_and_strict_field_types() {
        for body in [
            "[]",
            "[{}]",
            r#"{"partialSuccess":[0,"warning"]}"#,
            r#"{"partialSuccess":null}"#,
            r#"{"partialSuccess":{"errorMessage":null}}"#,
            r#"{"partialSuccess":{"rejectedSpans":0.0}}"#,
            r#"{"partialSuccess":{"rejectedSpans":""}}"#,
            r#"{"partialSuccess":{"rejectedSpans":" 0"}}"#,
            "{} {}",
            "{} null",
        ] {
            assert_eq!(rejected_spans(body.as_bytes(), 3), None, "{body}");
        }
        assert_eq!(
            rejected_spans(br#"{"partialSuccess":{"rejected\u0053pans":"2"}}"#, 3),
            Some(2)
        );
    }

    #[tokio::test]
    async fn otlp_http_delivery_and_failure_are_distinct() {
        use wiremock::matchers::{body_json, method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let (sender, mut receiver) = queue::channel(1);
        observe_with(&sender, Operation::GatewayStream, async {}).await;
        let batch = [receiver.try_recv().unwrap().into_record()];
        let collector = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/v1/traces"))
            .and(body_json(payload(Service::MarketGateway, &batch)))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({})))
            .expect(1)
            .mount(&collector)
            .await;
        Mock::given(method("POST"))
            .and(path("/unavailable"))
            .respond_with(ResponseTemplate::new(503))
            .expect(1)
            .mount(&collector)
            .await;
        let client = local_client().unwrap();
        assert_eq!(
            send_batch(
                &client,
                &format!("{}/v1/traces", collector.uri()),
                Service::MarketGateway,
                &batch,
            )
            .await,
            Delivery::Confirmed { rejected: 0 }
        );
        assert_eq!(
            send_batch(
                &client,
                &format!("{}/unavailable", collector.uri()),
                Service::MarketGateway,
                &batch,
            )
            .await,
            Delivery::Unconfirmed
        );
        collector.verify().await;
    }

    #[tokio::test]
    async fn http_partial_success_and_invalid_responses_count_failed_spans() {
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let (sender, mut receiver) = queue::channel(3);
        for _ in 0..3 {
            observe_with(&sender, Operation::GatewayStream, async {}).await;
        }
        let batch = [
            receiver.try_recv().unwrap().into_record(),
            receiver.try_recv().unwrap().into_record(),
            receiver.try_recv().unwrap().into_record(),
        ];
        let collector = MockServer::start().await;
        let client = local_client().unwrap();
        for (route, response, failed) in [
            ("/partial", ResponseTemplate::new(200).set_body_json(json!({"partialSuccess":{"rejectedSpans":"1","errorMessage":"private collector diagnostic"}})), 1),
            ("/warning", ResponseTemplate::new(200).set_body_json(json!({"partialSuccess":{"errorMessage":"warning"}})), 0),
            ("/malformed", ResponseTemplate::new(200).set_body_string("not JSON"), 3),
            ("/duplicate", ResponseTemplate::new(200).set_body_string(r#"{"partialSuccess":{"rejectedSpans":3,"rejectedSpans":0}}"#), 3),
            ("/array", ResponseTemplate::new(200).set_body_string(r#"{"partialSuccess":[0,"warning"]}"#), 3),
            ("/oversized", ResponseTemplate::new(200).set_body_string(" ".repeat(MAX_RESPONSE_BYTES + 1)), 3),
            ("/no-content", ResponseTemplate::new(204), 3),
            ("/redirect", ResponseTemplate::new(302).insert_header("location", "/partial"), 3),
        ] {
            Mock::given(method("POST")).and(path(route)).respond_with(response).expect(1).mount(&collector).await;
            assert_eq!(send_batch(&client, &format!("{}{route}", collector.uri()), Service::MarketGateway, &batch).await, if failed == 3 { Delivery::Unconfirmed } else { Delivery::Confirmed { rejected: failed } });
        }
        collector.verify().await;
    }
}
