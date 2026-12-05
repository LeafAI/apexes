# 8.4 — Bounded market-data relay cache

## Consistency and ownership

The existing gateway is one shared in-process market-data relay with a
single upstream provider. It supplies complete reconstructed depth snapshots
to new WebSocket clients. Previously its book count and retained levels
were unbounded, and upstream termination only cleared local state.
This increment chooses a bounded process-local cache, not Redis or
cross-process shared memory. The upstream adapter remains authoritative
for source continuity; final sequence IDs alone cannot prove that no
source delta was missed. No orders, balances, configuration, or
risk decisions are stored in this cache.

Default bounds per gateway:

| Budget | Limit |
| --- | ---: |
| Book identities (venue + symbol) | 128 |
| Symbol UTF-8 bytes | 128 |
| Input levels per depth event | 20,000 |
| Retained levels per book (both sides) | 20,000 |
| Total retained price levels | 200,000 |

Deployments can reduce these ceilings at startup with
`--cache-books`, `--cache-levels-per-book`, and `--cache-total-levels`.
For example, `--cache-books 8 --cache-levels-per-book 4000
--cache-total-levels 16000` limits the shared relay to eight identities
and 16,000 retained levels. Omitted options preserve the original defaults.
Zero, values above the original ceilings, and aggregate limits smaller than
one per-book limit are rejected before starting the runtime or connecting
upstream. The aggregate can be smaller than the product of books and
per-book levels: capacity is shared and existing invalidation semantics apply.
Library callers can use `CacheLimits::try_new` and `Gateway::with_cache_limits`;
`Gateway::new` retains the existing defaults. Budgets are immutable for the
life of the process. Lower values can refuse exchange snapshots: tune against
expected feed depth and monitor rejected updates and cache invalidations.

These are cardinality limits, not byte-accurate heap limits. A candidate
can transiently contain the old book plus one bounded update. The
latest metadata does not retain a second copy of the last update.
Snapshot construction and the broadcast ring also allocate separately;
the limits do not bound arbitrary upstream messages, raw persistence
buffers, overall process memory or downstream client count.

The existing mutex serializes cache mutation, broadcast and atomic
snapshot subscription. Accounting uses a running total, not a global
scan on every delta. For each affected book, B-tree operations cost
logarithmic time in levels; snapshot construction costs linear time in
the retained levels. No network operation occurs under the cache lock.

## Failure and recovery policy

- Unknown deltas and non-increasing known sequences are refused.
- New books that do not fit are refused; unrelated valid books are
  never evicted. Invalid prices/quantities, malformed source-range
  metadata and oversized updates are refused.
- If a formerly valid book cannot retain a new update, remove that
  whole book and broadcast the existing empty snapshot invalidation
  protocol to all subscribed clients. Never silently trim price levels
  or keep serving an obsolete book. A fresh upstream snapshot is
  required before forwarding further deltas for that identity.
- Explicit source invalidation removes the corresponding cached book.
  Upstream normal stream termination invalidates all remaining books
  for existing subscribers and clears the cache. A new process starts
  empty. There is no stale disk snapshot fallback.
- A lagged WebSocket client still follows the existing disconnect
  policy. Exchange timestamps are preserved, not refreshed on read.
  Cache residency does not imply live feed freshness; existing
  connectivity, stale-data and execution controls remain necessary.
- Existing raw-event persistence remains separate: generated relay
  invalidations are not represented as original exchange events.

Fixed-cardinality metrics on the existing protected metrics endpoint:
`apexes_gateway_cached_books`, `apexes_gateway_cached_levels`,
`apexes_gateway_cache_invalidations_total`. The last counts locally
generated invalidations, not original upstream invalidations.
`apexes_gateway_depth_rejected_total` counts refused depth inputs.

## Verification

Required workspace CI executes the book and gateway tests. To reproduce:

```sh
cargo test --locked -p apexes-market-data-gateway --lib book_cache::tests
cargo test --locked -p apexes-market-data-gateway --lib subscribers_receive_capacity_and_stream_end_invalidations_before_recovery
cargo test --release --locked -p apexes-market-data-gateway --lib bounded_delta_churn_preserves_exact_occupancy -- --nocapture
```

Tests cover book admission, per-book/aggregate overflow, independent
book preservation, malformed metadata, restart/stream termination,
snapshot-only recovery, existing versus newly subscribed clients and
20,000 incremental updates on a 4,001-level book with exact occupancy
and final-state assertions. The churn test prints wall-clock elapsed
time without claiming a portable latency SLA.

The single-relay bounded cache, snapshot consistency/invalidation, process
restart recovery, failure tests, deterministic load qualification and live-feed
smoke measurement are covered. Distributed cache coherence/HA for a multi-relay
deployment and durable source recovery remain open; the authoritative feature
status remains unchanged until full scope is qualified.

## Synthetic multi-book load qualification (#490)

The workspace suite additionally exercises 2,048 incremental updates across
8 books with 1,024 retained levels, 512 forwarded updates across 64
snapshot-subscription cycles, deterministic receiver lag at ring capacity
4, fresh snapshot recovery, aggregate capacity reclamation and complete
multi-book invalidation after upstream closure. Test observations use
bounded receives rather than sleep-based scheduling assumptions. Elapsed
wall time is diagnostic only, not a portable performance threshold.

```sh
cargo test --locked -p apexes-market-data-gateway --lib book_cache::tests
cargo test --locked -p apexes-market-data-gateway --lib gateway::tests
```

These in-process fixtures do not measure physical network throughput,
WebSocket client backpressure, allocator RSS or live exchange performance.
Production cache sizing and multi-relay coherence remain open.

## Consistency, recovery and live-load measurements

One gateway process owns the cache; all authenticated WebSocket subscribers
share immutable per-book snapshots. Cache identity includes network and symbol,
so testnet/mainnet books cannot collide. Snapshot construction and receiver
registration share one cache-lock boundary: a subscriber sees one complete
snapshot followed by every later delta, with no replay gap or duplicate at the
subscription boundary. Sequence gaps, invalid/orphan updates, upstream stream
termination and capacity pressure invalidate the affected book; the gateway
never treats a stale partial book as current. A fresh upstream snapshot is the
only path back to a valid book. Per-book and aggregate ceilings bound retained
levels; invalidation reclaims only the affected book's current references and
preserves unrelated books.

A replacement process intentionally starts cold. It does not load stale books
from a local file or another relay; it waits for fresh upstream snapshots. The
restart regression seeds a prior gateway, drops it, verifies zero cached books
in the replacement, and then reconstructs the exact books from fresh snapshots.
The existing stream-end and capacity-pressure tests separately verify that
connected clients receive invalidation before recovery and that healthy books
remain available.

The deterministic loopback test records per-round fan-out latency percentiles
and normalized process peak RSS in addition to hard cache bounds. CI runs the
256-update / 1,024-peer-delivery scenario with `--nocapture` and uploads the
measurement log as `bounded-market-data-cache-performance`. Reproduce it with:

```sh
cargo test --locked -p apexes-market-data-gateway --test cache_network_load \
  authenticated_network_churn_reconstructs_exact_books_and_counts_copies -- \
  --exact --nocapture --test-threads=1
```

An opt-in live Binance Spot test exercises the real public depth feed with four
WebSocket subscribers and records exchange-source timestamp age percentiles,
cache occupancy and process peak RSS. It selects the provider's public capture
transport on TLS port 443 and needs no credentials. Run it with:

```sh
cargo test --locked -p apexes-market-data-gateway --test cache_live_feed -- \
  --ignored --nocapture --test-threads=1
```

A local qualification on 2026-12-05 collected 400 depth samples across four
subscribers in 9.988 s: source-age p50 1 ms, p95 7 ms, p99 15 ms; cached depth
levels grew from 1,998 to 2,124, and process peak RSS grew from 24,150,016 to
26,820,608 bytes. The deterministic loopback run processed 256 updates and
1,024 peer deliveries in 43 ms, with per-round fan-out p50/p95/p99 of
1,694/2,269/2,390 μs and peak RSS of 17,645,568 to 18,071,552 bytes. These are
reproducible observations, not cross-machine performance guarantees or trading
latency SLAs. The manual `Market Data Cache Live Qualification` workflow repeats
the public-feed run and retains its log artifact.

## Capacity and snapshot workload diagnostics

The protected metrics endpoint also reports the immutable configured ceilings
(`cache_book_limit`, `cache_levels_per_book_limit`, `cache_total_levels_limit`),
process-lifetime retained peaks (`cache_peak_books`, `cache_peak_levels`),
and cumulative snapshot construction workload (`cache_snapshot_subscriptions_total`,
`cache_snapshot_books_total`, `cache_snapshot_levels_total`), all with the
`apexes_gateway_` prefix. Snapshot counters are recorded within the same
cache lock as snapshot construction and receiver subscription, including empty
subscriptions. They count constructed copies, not network deliveries. Peaks
survive invalidations until process restart; individual metric reads are not
an atomic cross-metric snapshot. No instrument labels or raw payloads are added.
These cardinality diagnostics do not measure heap/RSS or live network latency.

2026-12-03: 32 gateway library tests passed, including capacity/peak/copy
counter regression; strict library Clippy and formatting passed. Distributed
coherence, live-load memory and latency qualification remain open.

## Retained performance receipts

The synthetic and manual live qualification workflows retain combined stdout
and stderr, including the actual measurement, and a digest-bound JSON
review of the exact successful test. The reviewer rejects missing, ambiguous,
or malformed measurements, incorrect workload counts and inconsistent
percentile/RSS observations. See the
[receipt contract](superpowers/specs/2026-12-05-apexes-cache-performance-receipts.md)
for offline reproduction and the limits of the evidence.
