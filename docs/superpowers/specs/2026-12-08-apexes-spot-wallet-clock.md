# Spot wallet dual-clock freshness and exact instrument identity (F04.03 / #253)

The live Spot wallet projection is an authenticated account observation,
not an allocation or order-admission calculation. The cache retains
only the selected pair balances and does not infer missing assets as zero.

A refresh now records both UTC wall time and monotonic time when its
single-flight ticket starts. The age limit is 30 seconds from that
ticket, including any wait for the OMS request handle. The source
response additionally retains the existing five-second request and
30-second source-age limits. Both clocks are sampled under the short
cache lock, never during network I/O. The callback uses a nonblocking
try-lock; a busy cache yields unavailable evidence.

When either clock regresses, the cache drops all retained financial
amounts, preserves its timestamp watermark and revokes any outstanding
refresh. Clock recovery cannot revive the old projection. A subsequent
refresh must have a source request timestamp strictly newer than the
pre-regression wall watermark. Monotonic or wall expiry similarly
drops all old amounts rather than leaving them available to a later
backward clock read. A future or pre-receipt decision timestamp yields
no observation without changing valid source evidence.

Detached Spot wallet observations now retain private tick and lot
metadata in addition to the exact bounded symbol and asset split.
The canonical Binance Crypto Spot unit-multiplier instrument must
have positive increments, and all identity fields must match on
attachment. The balance quantities are unchanged; a new observation
can be constructed for changed valid instrument metadata, but an old
detached observation cannot be relabeled as that metadata.

The existing single-flight, scope-change, cancellation and partial
refresh semantics remain intact. No new polling or order-admission
behavior is introduced. Qualification uses deterministic clock
fixtures and local tests; it does not establish production venue
reachability or account ownership.
