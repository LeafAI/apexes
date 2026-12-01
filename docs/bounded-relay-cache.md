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

Remaining: deployment-specific configurable budgets and measured
RSS/latency under actual feed and subscriber load, distributed cache
coherence/HA if a deployment needs multiple relays, and durable
source recovery qualification. The authoritative feature status remains
unchanged until full scope is qualified.
