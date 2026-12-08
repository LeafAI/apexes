# Live depth elapsed-time fence (F04.03 / #253)

Live depth callbacks must observe a valid selected book and its exact
source sequence. Source and decision time are bounded by actual UTC.
The live adapter now samples a monotonic clock under a nonblocking
cache lock, as well as UTC. The effective freshness clock is the
maximum of wall time and the previous effective time plus elapsed
monotonic time. A stalled wall clock or repeated source timestamp
cannot extend the inclusive 1,000 ms source-age budget. New snapshots
and deltas must satisfy the same bound, including after a clock jump.

An elapsed-expired book releases its price levels. Receipt-time
product identity and invalidation tombstones retain their existing
wall-based horizon; elapsed expiry cannot prematurely remove the
ambiguity evidence or free a slot for a conflicting product. Capacity
refusals record an effective-time source fence and a separate actual
receipt marker, so a projected future timestamp never invalidates the
receipt-time ambiguity test. Existing books are not evicted to admit
another scope.

A wall or monotonic regression revokes all retained books and fences
source admission for both existing and new scopes through the preceding
effective watermark. Recovery needs a strictly newer source and a valid
snapshot, not a delta. Future callback decisions never become a source
clock. The bounded scope count, explicit product transitions and native
range-continuity checks are preserved.

The wall-only entry point remains available for deterministic fixtures;
the production adapter supplies both clocks. The effective clock is
deliberately conservative when actual UTC slows. This is local freshness
and source-chain evidence, not proof of exchange authenticity, executable
liquidity, or production qualification. No order admission or network
behavior changes.

Regression tests cover exact elapsed boundaries, source lag, sequence
advancement, wall jumps and rollback, unseen scopes, scope saturation,
future callbacks, and retained product ambiguity.
