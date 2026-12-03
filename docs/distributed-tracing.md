# 10.1 — Scoped trace correlation and local OTLP export

## Enable deliberately

Engine and market-data gateway processes support opt-in trace export:

```sh
APEXES_OTLP_LOCAL=1 APEXES_LOG_FORMAT=json RUST_LOG=info <existing-command>
```

Run an approved OpenTelemetry-compatible collector on the same network
namespace at `http://127.0.0.1:4318/v1/traces`. For containers, host
loopback is not container loopback; do not assume a host collector is
reachable. Default is off. The exporter is a minimal OTLP/HTTP JSON
producer, not the OpenTelemetry Rust SDK or an arbitrary log exporter.
No new network listener, remote endpoint, redirects, proxy use, API key
or configuration secret is introduced. A trusted local collector is
required; local HTTP is not TLS.

## Trace boundaries

Version-00 sampled W3C traceparent identities use random nonzero
128-bit trace and 64-bit span IDs. Task-local context scopes awaited
futures and is restored on completion or cancellation. JSON tracing
spans carry traceparent for correlation with existing log events.

Instrumented boundaries:

- Engine command handling (including local authorization/forwarding).
- PostgreSQL EMS child dispatch through the awaited child sink.
- OMS common order submission, including risk/persistence.
- Exchange submission round trip (including bounded spot buys).
- Market-data gateway forwarding task lifetime.

An awaited EMS -> OMS -> exchange submission shares one trace ID and
distinct parent-linked spans. A gateway stream is a lifecycle span,
exported only when it completes or is dropped, not a per-event span.
Engine command queue delivery, spawned scheduler tasks, upstream feed
events, network WebSocket/NATS messages and recovery across restarts do
not yet carry parent context. Independently created roots must not be
interpreted as a full causal trace across services. The strict parser
only admits sampled version-00 contexts and is not wired to untrusted
remote headers. Domain result/error and execution intent IDs are not
exported. Completion means the awaited future returned, not successful
execution or order acceptance.

## Resource and confidentiality boundary

Queue limit 1,024 completed spans, batch limit 64, one async HTTP worker
per process, two-second request timeout, no retry or disk spool. A
saturated or disconnected queue drops spans without blocking the
trading path. Transport errors, non-200 status, malformed/unsupported JSON and responses
over 16 KiB count the whole batch as unconfirmed. A valid OTLP JSON
response reports the exact rejected span count, including decimal-string
int64 values. Zero rejected spans with a diagnostic warning is accepted;
diagnostic text is never logged or retained. Only the canonical lower
camel case response fields are supported; unknown fields, duplicate fields
(including equivalent escaped keys), positional arrays and explicit nulls
are refused. The complete response must be one JSON object; trailing JSON
values are not accepted.
HTTP success does not prove collector storage. Best effort
only, with no guaranteed shutdown flush. Export uses fixed service and
operation names, trace/span identifiers, times and a completion flag.
No request/response, arbitrary tracing fields, errors, trade details,
credentials or environment contents enter OTLP payloads. Existing
ordinary logs and audit records are not globally sanitized by this
change; protect those independently.

The existing protected metrics endpoints expose
`apexes_trace_dropped_spans_total` and
`apexes_trace_failed_export_spans_total`. Retention and access controls
at the collector must be explicitly configured before production use.
No trade or risk decision depends on exporter success.

## Verification

```sh
cargo test --locked -p apexes-telemetry
```

Tests exercise strict traceparent parsing, nested awaited scopes,
cancellation, queue saturation, safe payload fields, HTTP delivery and
collector failure, partial rejection, invalid and oversized replies using
a mock local endpoint. Full workspace CI
compiles the production integration. Actual EMS/OMS/exchange and
cross-process transport correlation, deployment collector retention,
end-to-end log redaction audit and measured overhead remain open.
Feature 10.1 stays not started in the authoritative feature table
until its remaining scope is qualified.

## Export delivery diagnostics

The existing protected metrics endpoints additionally expose
`apexes_trace_export_worker_active`, `apexes_trace_export_queued_spans`,
`apexes_trace_export_inflight_spans`, and counters with the prefix
`apexes_trace_export_` and suffixes `confirmed_spans_total`,
`rejected_spans_total`, `unconfirmed_spans_total`, and `batches_total`.
A valid collector response distinguishes explicitly rejected spans from
confirmed non-rejected spans; malformed replies, transport failures and
cancellation during a batch remain unconfirmed. Confirmation is protocol
acknowledgement, not proof of durable retention. The existing failed export
counter remains the sum of rejected and unconfirmed processed spans.
Worker and queue gauges are diagnostic snapshots, not a transactional
conservation record or readiness gate. Shutdown can still discard queued
spans without a guaranteed flush. No additional payload fields, network
endpoints, retries or disk spool are introduced.

2026-12-03: all 12 telemetry tests passed, including two-batch partial
rejection accounting and in-flight cancellation accounting. Strict
all-target telemetry Clippy and formatting passed. Cross-process context
propagation, deployment retention and actual collector qualification remain
outstanding.
