# Live top-of-book ticker freshness fence (F04.03 / #253)

A live ticker remains a current callback quote, not a retained depth
book or a sequence-verified order book. The adapter now tracks only
timestamps for at most 32 venue/symbol scopes, never quote prices or
quantities. Non-tick callbacks cannot retrieve previous tick quotes.

The source and decision timestamps must be causal and within the
existing inclusive 1,000 ms freshness limit. The first receipt of a
source timestamp records wall and monotonic time. Its initial wall
age plus monotonic elapsed time must also remain within that limit.
Repeated or changed quotes at the same timestamp do not extend this
budget; no ordering or source sequence is inferred for equal-timestamp
updates.

Invalid quote values, an older source or decision timestamp, or
future timestamps revoke the selected slot. Recovery requires a
strictly advancing source timestamp. A future source timestamp is
bounded to the current wall for the refusal fence rather than trusted
as a clock. A wall or monotonic regression clears all slots and sets
the new-scope boundary to the preceding wall watermark. Quotes at or
before that boundary cannot seed new evidence, even after clock recovery.

Wall-expired slots can be removed because a backward wall read is
fenced independently. A monotonic-expired slot retains its timestamp
tombstone until its source is wall-expired. Capacity refusal never
evicts a fresh slot, and a refused unknown scope cannot be admitted
at or before the saturation wall time. The cache remains bounded if
the wall clock stops. Callback access uses a nonblocking lock and
samples both clocks only after acquiring it.

This does not add product identity to legacy tick events or prove
venue authentication, liquidity, sequence completeness or execution
readiness. It does not change order submission, risk admission,
simulation, or exchange networking. Qualification uses synthetic
events and the existing private PostgreSQL adapter fixture.
