# Live prospective funding elapsed-time and settlement fence (F04.03 / #253)

A prospective USD-M funding estimate is indicative, not a settled
payment or evidence of available margin. The live cache now samples
wall and monotonic time under its nonblocking lock. It maintains a
conservative effective UTC watermark: the maximum of actual wall
time and the previous effective time advanced by monotonic elapsed
time. The source and decision still must be causal against actual UTC.
Age and the exclusive next funding boundary are also tested against
the effective watermark. A stalled clock therefore cannot preserve
an expired rate or admit a new frame that restores an already crossed
settlement boundary.

Wall or monotonic regression revokes all retained snapshots and
requires strictly newer mark timestamps than the preceding effective
watermark. This covers new and previously seen scopes. A missing,
invalid, duplicate or stale mark still refuses its scope. The
32-symbol bound is preserved; saturation records a new-scope
watermark without evicting existing slots. Elapsed-time-expired
snapshots release their retained evidence; timestamp tombstones
remain until the wall retention horizon permits pruning. A future
decision never becomes an accepted source timestamp.

The configured instrument must have positive increments, and
explicitly incompatible depth product identity cannot inherit a
funding observation. The wall-only entry points remain for controlled
deterministic callers; the production executor supplies real
monotonic time. The effective watermark is intentionally conservative
when the wall clock slows or stops. None of these checks verifies
exchange settlement, realized payments, source authenticity, or live
venue reachability. No polling, order submission, risk admission,
or simulator behavior is changed.

Deterministic regressions exercise exact age and settlement
boundaries, delayed and newer marks, clock rollback and forward
jumps, invalid product metadata, bounded capacity and recovery.
