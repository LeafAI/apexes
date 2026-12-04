# 10.1 — Synthetic OTLP HTTP exporter qualification

Refs #272. The existing production exporter and its endpoint remain
unchanged. The new offline example invokes the actual public telemetry
API on four synthetic awaited futures, and a loopback-only HTTP fixture
checks the payloads and the delivery accounting. This is not an actual
EMS/OMS/exchange operation or a production collector.

## Scope

Each fresh subprocess starts the existing opt-in local exporter. Three
nested awaited synthetic operations use the EMS, OMS and exchange fixed
operation names; context restoration is checked as the futures return.
A separate engine-command future is cancelled by timeout. The example
waits for the four selected spans to settle, with a bounded deadline,
and emits the existing export metrics. It never assumes a shutdown flush.

For each subprocess the fixture exclusively binds 127.0.0.1:4318.
Do not run it in a network namespace with a real collector or alongside
another instance of the qualification. Binding an occupied port refuses
the run before the child is launched. No remote collector, proxy,
credentials, database, account or deployment is contacted.

Four independent runs return the following responses:

- HTTP 200 with an empty JSON object.
- HTTP 200 with one rejected span per actual batch (decimal-string count).
- HTTP 200 with an unsupported explicit null partial-success object.
- HTTP 503.

The batch grouping is not prescribed. All four cases require the same
complete selected graph across actual HTTP requests: distinct nonzero
trace/span identifiers, the awaited parent chain, an independent
cancelled root and the completion attributes. Closed payload field
sets, exact resource/scope names, bounded request bodies, timestamps and
the selected endpoint are checked. Unknown attributes, duplicate fields
or additional operations refuse qualification. Parent/child clock
interval nesting is not asserted because the wall clock can step.

The checker reconciles the exact counts expected from the observed
batches and chosen replies with the child's settled exporter gauges and
counters. It requires no drops, no queued or in-flight spans, and an
active worker at the selected observation point. It does not generalize
that selected quiescent snapshot to concurrent production workloads.

## Run

From the repository root, on an isolated host with a free local port:

```sh
python3 -B -W error::ResourceWarning -m unittest discover -s scripts \
  -p test_qualify_trace_export.py -v
cargo build --locked -p apexes-telemetry --example qualify_trace_export
python3 -B scripts/qualify_trace_export.py \
  --binary target/debug/examples/qualify_trace_export
```

The wrapper trusts the caller-selected executable. It restricts the child
environment, disables stdin, bounds stdout and runtime, and uses a
temporary directory. It is not a sandbox. The receipt includes actual
batch sizes, response statuses, body hashes and observed metrics hashes,
not arbitrary diagnostic content or raw trace identities. A refused run
prints no positive receipt. Ordinary CI runs deterministic fixture tests
and the actual example and retains its synthetic receipt.

## Limits

This qualifies selected synthetic HTTP exchange and accounting, not
an OpenTelemetry SDK, production collector compatibility or durable
retention. It does not establish cross-process causality, actual
EMS/OMS/exchange correlation, production log redaction, measured
overhead, or deployment authorization. No operation names, exporter
policy, network endpoint or trading behavior have been changed.
Issue #272 remains in progress.
