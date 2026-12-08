# Live depth callback and wall-clock freshness (F04.03 / #253)

The live executor now uses `LiveDepthCache`, a bounded strategy-context
cache for selected Binance depth, rather than retaining only successfully
materialized books. Top-of-book ticker observations also require the
independent wall clock to agree with the callback clock.

A depth source timestamp must not be later than either clock, and must be
within the existing inclusive 1,000 ms freshness window on both clocks.
The decision clock must not be ahead of wall time. The callback observation
retains its original source and decision timestamps, not the wall time.
Wall time is sampled inside the cache lock. A regressing wall clock revokes
all current books and fences new admissions at the previous wall watermark;
a regressing decision clock revokes the selected book. An invalidation or
refused update leaves a timestamp tombstone, and a later callback cannot
revive it with an equal or older snapshot. A strictly newer valid snapshot
can establish a new chain. Valid advancing native ranges sharing one
timestamp remain admissible. While a book is active, same-source snapshots
must advance their sequence; reconnect/source changes need a new snapshot.

Both active books and recent tombstones occupy the same 32-scope capacity.
Expired scopes are removed only according to monotonic wall freshness.
Saturation never evicts a fresh book; a refused untracked update fences
subsequent new scopes through its wall boundary. Scoped invalidation
revokes the matching product and ambiguous legacy scope; unscoped
invalidation revokes all corresponding products and fences new scoped
snapshots. A product-less callback refuses to guess between recent scope
entries (including tombstones). A legacy update cannot displace recently
selected explicit product evidence.

Native incremental books may grow as new levels appear. Exceeding the
existing 1,000-level per-side bound invalidates the chain rather than
silently dropping deeper retained levels. This avoids presenting a
known-incomplete continuation after nearer levels disappear. The original
source-specific sequence checks and source distinctions remain.

The cache is intentionally conservative: after clock regression,
capacity pressure or ambiguous evidence, context can be unavailable
until fresh snapshots arrive or tombstones expire. No market-data
provider, admission, matching, order submission or actual settlement
behavior is changed. Detached callback values remain observations at
their original decision boundary, not a live quote after callback return.
No real exchange or account qualification is implied.

Tests cover exact age edges, delayed snapshots, wall/decision regression,
reconnect invalidation, duplicate and advancing sequences, source switches,
product isolation, bounded capacity, native overflow and ticker freshness.
