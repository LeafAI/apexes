//! Opt-in, best-effort tracing. Only fixed operation names and internally
//! generated identifiers enter the exporter; arbitrary tracing fields do not.
use std::future::Future;
use std::sync::OnceLock;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use serde_json::{Value, json};
use tokio::sync::mpsc;
use tracing::Instrument;
use uuid::Uuid;

const QUEUE: usize = 1024;
const BATCH: usize = 64;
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
    if s.len() != N * 2 || !s.bytes().all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)) {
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

static SENDER: OnceLock<mpsc::Sender<Record>> = OnceLock::new();
static DROPPED: AtomicU64 = AtomicU64::new(0);
static EXPORT_FAILED: AtomicU64 = AtomicU64::new(0);

pub fn dropped_spans() -> u64 {
    DROPPED.load(Ordering::Relaxed)
}

pub fn failed_export_spans() -> u64 {
    EXPORT_FAILED.load(Ordering::Relaxed)
}

/// Call after constructing the service runtime. No external URL, proxy,
/// redirects, credentials, retries, disk spool or unbounded queue.
pub fn start_local_export(service: Service, runtime: &tokio::runtime::Handle) {
    if std::env::var("APEXES_OTLP_LOCAL").as_deref() != Ok("1") {
        return;
    }
    let Ok(client) = reqwest::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(Duration::from_secs(2))
        .build()
    else {
        tracing::warn!("local trace exporter initialization failed");
        return;
    };
    let (sender, mut receiver) = mpsc::channel(QUEUE);
    if SENDER.set(sender).is_err() {
        return;
    }
    runtime.spawn(async move {
        while let Some(record) = receiver.recv().await {
            let mut batch = Vec::with_capacity(BATCH);
            batch.push(record);
            while batch.len() < BATCH {
                match receiver.try_recv() {
                    Ok(next) => batch.push(next),
                    Err(_) => break,
                }
            }
            let delivered = client
                .post(COLLECTOR)
                .json(&payload(service, &batch))
                .send()
                .await
                .is_ok_and(|response| response.status().is_success());
            if !delivered {
                EXPORT_FAILED.fetch_add(batch.len() as u64, Ordering::Relaxed);
            }
        }
    });
}

tokio::task_local! {
    static CURRENT: Context;
}

pub fn current() -> Option<Context> {
    CURRENT.try_with(|context| *context).ok()
}

struct SpanGuard {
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
        if let Some(sender) = SENDER.get()
            && sender.try_send(record).is_err()
        {
            DROPPED.fetch_add(1, Ordering::Relaxed);
        }
    }
}

/// Explicitly scoped futures propagate context through awaited calls, not
/// through spawned tasks or messages. Completion means the future returned,
/// not that its domain operation succeeded. Cancellation is recorded on drop.
pub async fn observe<T>(operation: Operation, future: impl Future<Output = T>) -> T {
    if SENDER.get().is_none() {
        return future.await;
    }
    let parent = current();
    let context = parent.map_or_else(Context::root, Context::child);
    let mut guard = SpanGuard {
        context,
        parent,
        operation: operation.name(),
        start_ns: SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_nanos(),
        started: Instant::now(),
        completed: false,
    };
    let span = tracing::info_span!("operation", operation = operation.name(), traceparent = %context.traceparent());
    let value = CURRENT.scope(context, future.instrument(span)).await;
    guard.completed = true;
    value
}
