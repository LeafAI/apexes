# 8.4 — Bounded relay cache loopback network qualification

Refs #269. The previous cache tests cover book accounting and in-process
broadcast behavior. This slice exercises the actual authenticated
WebSocket gateway and protected metrics endpoint with synthetic input.
It does not change cache policy, memory budgets, or production behavior.

## Workloads

Three independent integration tests bind ephemeral IPv4 loopback ports,
connect one mock provider, and use separate fixture bearer values for
market and metrics requests. The selected budgets are four books, 64
retained levels per book, 256 levels total and a broadcast ring of 64.
Each book uses 32 bids and 32 asks with deterministic prices, sequence
numbers and timestamps. The client reconstruction uses sorted vectors
rather than the production price-level maps.

- Four peers receive initial snapshots and 256 incremental updates
  across 32 bounded batches. Sixteen connections are replaced during
  the workload. Every active peer reconstructs the exact reference
  state after each batch; each replacement receives the latest
  complete snapshot. Protected counters must match 20 subscriptions,
  80 book copies, 5,120 level copies and the selected occupancy.
- Sixteen subscription/update races verify a new peer either receives
  the previous snapshot followed by the delta or the updated snapshot
  with no duplicate delta. A subsequent tick acts as an ordered
  boundary marker, not a sleep-based assertion of absence.
- A delta grows an established book past the per-book budget.
  Existing peers must receive an invalidation and the next orphan
  delta must be refused. New peers receive only the remaining books.
  A complete new snapshot recovers the book without evicting another.
  Provider closure invalidates all remaining books on existing sockets;
  subsequent subscriptions construct no stale snapshots.

All stages use bounded asynchronous waits. No network I/O occurs
outside loopback. A metrics counter is read at a quiescent observed
boundary; metric snapshots are not claimed to be transactional.

## Reproduce

```sh
cargo test --locked -p apexes-market-data-gateway --test cache_network_load -- --nocapture
```

The integration test participates in the existing workspace suite.
The churn case prints elapsed wall time and, on Linux when available,
two process-wide RSS samples from procfs. These are diagnostics only:
RSS includes the client fixture, other concurrent tests, runtime and
allocator behavior. The observations are not peak RSS, a byte-level
cache budget, an isolated production measurement or a latency SLA.
No timing or RSS threshold is asserted.

## Remaining scope

The existing deterministic in-process lag regression remains in place.
This workload does not force a real TCP slow-reader buffer to saturate;
OS socket backpressure and disconnect timing remain a separate
qualification. Live feed and production subscriber sizing, distributed
cache coherence, multi-relay HA and durable source recovery remain
open. No Redis deployment, exchange account, external market feed or
actual trading service is used. Issue #269 remains in progress.
