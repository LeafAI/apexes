# F04.03  exact margin-aware local capital and separate wallet evidence

For a unique perpetual event instrument, the local ledger capital view
now explicitly partitions active allocations into cross and isolated
margin in the selected quote currency. Both amounts and counts are
exposed; the active event position's mode is optional and is not
inferred from another position. Flat positions do not contribute.
Spot and other-quote positions do not contribute. Malformed or
unmanaged allocations retain the existing fail-closed policy.

The exact nonnegative accumulators align normalized decimal scales in
bounded u128 arithmetic, independent of map iteration. Partial sums
need not fit Decimal, but each mode total and their combined amount
must be representable. Bounded intermediate overflow is conservatively
unavailable. Local Spot unreserved and margin unallocated/shortfall
calculations require exact nonnegative complementary differences.
Nonzero rounding is not evidence of exact local capital.

The same callback can independently attach the qualified USD-M wallet
observation for the full selected instrument and decision time. It
retains venue-reported signed values, its source and timestamps.
It never supplies a missing ledger balance, substitutes for allocation
data, or computes exchange spendable capital. A missing/stale/wrong
instrument wallet remains absent while valid local capital persists.
The standalone wallet view remains independent of local capital.

Native values are exact decimals; Drift numbers retain the existing
numeric presentation semantics. The native and script views keep
historical replay wallet evidence absent. No trading admission,
pre-trade reserve accounting, margin settlement, exchange request or
matching changes are made. Actual venue verification remains outstanding.
