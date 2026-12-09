# Live wallet elapsed-time and wire evidence qualification

F04.03 read-only Spot and USD-M strategy context; not account allocation,
trade admission, a settlement receipt or a claim of actual venue availability.

The two caches use the same conservative local UTC projection. A valid clock
sample is at least the current wall time and at least the previous projected
time plus monotonic elapsed time. A backwards sample or time arithmetic
overflow revokes the cached amounts and any in-flight ticket. Recovery
requires a new request timestamp strictly after the last effective clock
boundary, including after Spot scope replacement. The 30-second inclusive
budget begins at local ticket creation, including waiting for the OMS request
handle. A new receipt cannot reset elapsed clock history. The effective clock
cannot admit a receipt in the actual wall clock's future. No network call or
OMS lock is held for cache reads.

Both read-only signed wallet methods retain their product separation and bound
the request to five seconds of wall and monotonic elapsed time. Spot uses a
separate strict account snapshot decoder: named records, exact plain decimal
strings, duplicate known-field and duplicate-asset refusal, nonnegative
balances and bounded payload/cardinality. USD-M similarly requires named
balance objects and retains its existing signed balance/liability semantics.
Existing order preflight and account accounting paths are unchanged.

Local synthetic tests qualify exact boundary, forward jump followed by stall,
backward clock, stale response and scope replacement refusal, missing balance,
future receipt, nonblocking reader behavior, and malformed wire evidence.
These tests do not authenticate a real account or prove exchange-side freshness.
