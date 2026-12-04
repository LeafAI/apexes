# 8.4 — Reuse immutable per-book subscription snapshots

Refs #269. The existing cache reconstructs each retained book from
its bid and ask maps for every live subscription. Concurrent reconnects
can repeat the same work while holding the lock that also protects
live publication. Share the immutable reconstructed event for the
current revision of each retained book instead.

## Cache and publication contract

The mutable book remains the sole authoritative retained state.
The cached snapshot is an optional Arc of a synthesized MarketEvent,
built lazily under the existing book lock. A subscription clones
only these references for books whose current snapshot is already
materialized. An accepted depth update clears the changed book's
snapshot, including an update with unchanged quantities but a new
sequence or timestamp. Other books are unaffected. Rejecting an
orphan or nonadvancing delta leaves the existing snapshot intact.
Malformed or over-capacity updates invalidate the affected book
under the existing admission policy. Explicit invalidation and source
closure remove the corresponding cached references.

Each subscription still constructs the snapshot list and obtains
its broadcast receiver inside the same critical section as the
cache update and live send. An old view held by a subscriber
cannot be mutated by the next update. Subsequent subscriptions
cannot select that obsolete generation. Bids and asks retain their
prior ordering, sequence and exchange timestamp, and the synthesized
snapshot has no native source range. Cross-book order remains
unspecified. No network or serialization work is moved under the lock.

The WebSocket handler borrows the shared event while encoding and
sending each snapshot. It retains the existing write deadline,
lag-close and replay semantics. A history request bypasses this
snapshot path as before. Neither the bare event wire format nor
the public subscribe method changes.

## Memory and observability

The current cache may retain one extra immutable representation
per book, bounded by the existing book and total-level limits.
The mutable maps remain allocated. Unchanged subscriptions share
the price-level vectors rather than cloning them. Older snapshots
can survive while a subscriber is sending its bootstrap, and are
released when their final reference drops. There is no new global
subscriber admission cap, exact allocator byte budget or historical
generation cache. In particular, changing every book between every
subscription can still require the same materialization work as before.

The existing subscription, snapshot-books and snapshot-levels
counters retain their numeric semantics: count the logical contents
of each constructed subscription snapshot, not acknowledged delivery.
Their help text now says included, not copied. Three new counters
distinguish actual materialization work from reference reuse:

- apexes_gateway_cache_snapshot_built_books_total
- apexes_gateway_cache_snapshot_built_levels_total
- apexes_gateway_cache_snapshot_reused_books_total

After completed subscriptions, logical book counts equal built
plus reused book counts. Concurrent metric scrapes are not atomic
across counters. Built levels count copies only during materialization,
not bytes serialized or sent to peers. No new labels are introduced.

## Verification

```sh
cargo test --locked -p apexes-market-data-gateway --lib
cargo test --locked -p apexes-market-data-gateway --test cache_network_load
```

New cache tests check allocation identity under repeated subscriptions,
per-book invalidation, immutability and release of obsolete references,
quantity-neutral metadata updates, rejected inputs, capacity recovery
and full invalidation. An actual authenticated loopback test compares
eleven subscriptions with the independent book reconstruction and
reconciles logical versus materialized counts, including an isolated
book update and a rejected stale delta. Existing cache churn, snapshot
seam, lag, capacity and stream termination tests remain in place.

The pointer identity and exact work counters demonstrate reuse, not
a measured improvement in production RSS or latency. Real network
backpressure, aggregate subscriber memory and multi-relay HA still
require separate qualification. Issue #269 remains in progress.
