# 10.1 — Trace queue admission and shutdown accounting

Refs #272. The existing opt-in local OTLP exporter records bounded
nonblocking enqueue failures and collector delivery outcomes. A worker
shutdown could previously discard admitted spans still waiting in its
queue without an accounting outcome. Distinguish that loss from both
queue refusal and an attempted collector delivery.

## Queue contract

The fixed 1,024-record queue and 64-record maximum batch are unchanged.
Each successfully reserved and published record is admitted once.
A full queue refuses a new observation without waiting. A closed queue
or concurrent receiver teardown refuses it as closed. The instrumented
operation's returned value and context behavior are unchanged.
Completion/cancellation of the observed operation is independent of
admission; both produce records when their guard is dropped.

Each admitted record has an owned abandonment guard. Dequeue consumes
that guard before transfer to the existing batch accounting guard, with
no intervening await. Receiver drop counts all remaining admitted records
as abandoned, including a worker future destroyed before its first poll.
A shared admission gate prevents the receiver's final drain racing a
reserved but not-yet-published record. Producers use try_read, never
wait for teardown; multiple producers may hold the shared guard
concurrently. The receiver takes the exclusive guard only at destruction,
waiting for already executing synchronous admission operations. There is
no lock across an await, HTTP request or user operation.

Once a batch is dequeued, cancellation of the export worker records it
as unconfirmed via the existing batch guard. Abandonment is not an
HTTP attempt or a collector rejection. Shutdown still does not drain
to the collector, restart the exporter or make delivery durable.

## Metrics

Four additional fixed-name counters are exposed on the existing
protected metrics endpoints, with no labels or raw record data:

- apexes_trace_queue_admitted_spans_total
- apexes_trace_queue_full_spans_total
- apexes_trace_queue_closed_spans_total
- apexes_trace_queue_abandoned_spans_total

The legacy dropped counter remains the sum of full and closed enqueue
refusals; the legacy failed-export counter remains rejected plus
unconfirmed spans in attempted batches. Neither legacy counter absorbs
abandonment, so existing meanings are preserved.

After producers and worker settle, admitted spans reconcile with
confirmed, rejected, unconfirmed and abandoned spans plus any still
queued/in-flight spans. Observation attempts reconcile with admitted
plus full plus closed. A scrape is not an atomic transaction across
these counters, queue capacity and worker gauges. Reservation and
dequeue transitions may cause transient discrepancies. Do not enforce
exact equality on an arbitrary concurrent production scrape.
No observation is recorded when export was never enabled.

## Verification

```sh
cargo test --locked -p apexes-telemetry
cargo build --locked -p apexes-telemetry --example qualify_trace_queue
python3 -B scripts/qualify_trace_queue.py --binary target/debug/examples/qualify_trace_queue
python3 -B -W error::ResourceWarning -m unittest discover -s scripts -p 'test_qualify_trace*.py' -v
```

Five new Rust regressions cover full/closed admission, a never-polled
worker, a cancelled full batch with queued tail, concurrent producer
shutdown, and cancelled operation spans. Existing delivery and handoff
qualification now require exact admitted counts and zero queue losses
in their small settled fixtures. The additional actual synthetic
process uses separate current-thread runtimes: the exporter is never
polled, 1,024 records are queued, three are refused as full, runtime
destruction abandons those 1,024, and two more observations are refused
as closed. No collector is contacted in this case. The bounded Python
wrapper verifies all public counters and retains a digest-bound summary
in CI, with three additional parser/refusal regressions.

This qualifies synthetic accounting, not crash-proof loss reporting,
production throughput, remote collector persistence, authentication
or complete business-operation tracing. Issue #272 remains in progress.
