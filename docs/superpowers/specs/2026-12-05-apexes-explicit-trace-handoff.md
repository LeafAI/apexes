# 10.1 — Explicit cross-process sampled trace handoff

Refs #272. The existing exporter emits fixed operation names and
internally generated trace identifiers. Awaited calls inherit a
task-local context; spawned tasks and messages do not. The optional
observe_from API permits a caller to explicitly select a parent for a
new operation. Existing observe behavior, exporter admission,
destination and bounded queue are unchanged.

## Context contract

A caller can serialize a selected Context as a W3C version-00 sampled
traceparent, pass the value across a trusted boundary, and parse it
with Context::parse_sampled. Syntax validation is not authentication
or authorization. The application must establish its own trust policy
before accepting propagated context. There is no new automatic
ingestion of network headers, no baggage, and no credential transport.

When export is enabled, observe_from creates a child in the selected
trace, overriding any ambient context for that operation only.
Awaited nested operations inherit the new local child. On completion
or cancellation, the task-local scope is restored. Cancellation emits
the existing incomplete record; completion does not establish domain
success. With export disabled the future runs unchanged, like observe.

## Synthetic process fixture

The qualification runs a trusted compiled Rust example twice per
response case under separate runtimes, with the actual exporter enabled.
The producer exports one EngineCommand root, waits for the bounded
exporter's counters to settle, and emits the synthetic traceparent.
The Python harness passes exactly that 55-byte value through stdin to
a fresh consumer process. The consumer parses it and exports an
explicit GatewayStream child, a nested awaited GatewayStream, and a
cancelled sibling attached to the same root. It also emits the local
child's traceparent. The processes are sequential; no wall-clock
interval nesting or network propagation latency is asserted.

A strict loopback HTTP fixture accepts only the two expected resource
labels and the fixed span schema. It verifies the exact selected root
and child identities, common trace, distinct span IDs, direct parent
links, nested link and cancelled sibling. For accepted, partial,
malformed and unavailable collector replies it reconciles confirmed,
rejected, unconfirmed, failed, queued and in-flight metrics separately
for each exporter. A receipt binds payload digests, handoff digest,
metrics digests and response counts, without retaining raw identifiers.
A refused invocation emits no positive receipt.

The collector binds the existing loopback port and refuses an occupied
port; the trusted example runs with bounded output, isolated working
directory, minimal environment and subprocess timeout. This is not a
sandbox for arbitrary binaries.

## Verification

```sh
cargo test --locked -p apexes-telemetry
cargo build --locked -p apexes-telemetry --example qualify_trace_handoff
python3 -B scripts/qualify_trace_handoff.py --binary target/debug/examples/qualify_trace_handoff
python3 -B -W error::ResourceWarning -m unittest discover -s scripts -p test_qualify_trace_handoff.py -v
```

Unit tests cover context restoration, explicit override, spawn and
cancellation. Python tests cover the closed graph, strict schemas,
per-process accounting, response cases, exact handoff and loopback
fixture requests. Hosted CI retains a synthetic summary for 30 days.

No actual engine/gateway business operation is executed. Production
HTTP/WebSocket/bus propagation, authenticated context admission,
collector durability, cross-host clock alignment and full-chain
production qualification remain open. Issue #272 remains in progress.
