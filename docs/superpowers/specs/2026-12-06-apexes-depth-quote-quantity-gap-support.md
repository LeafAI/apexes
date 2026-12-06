# Gap-conditioned best-quantity observations (#248)

The independent retained depth book reviewer adds a separate quantity diagnostic
for the fixed observation-gap buckets and transition kinds used for the price
diagnostic. Input receipts and collection behavior are unchanged.

A side's best level is classified by price down/up, same-price quantity down/up,
or unchanged. Quantity differences are accumulated only when the best price is
identical at both endpoints; a different best price does not establish a
comparable quantity change, even if the numeric quantities happen to match.

Each cell retains the full 25 bid/ask top-class pairs and the exact same-price
quantity movement counts, signed and absolute totals, and largest absolute
difference. The same-price movements on each side are also partitioned by the
opposite side's top class. Every conditioned inventory reconciles with the
joint class matrix and with the unconditioned quantity movements. The joint
class projection onto price directions and its margins reconcile against the
independent gap-price report in each cell. The overall top classes and exact
quantity movements reconcile with the separately accumulated quote transitions.

Empty support has null extrema, distinct from a real zero change. Equal
timestamps still describe observed adjacent endpoints. Invalidation closes
the segment; no cross-reset quantity comparison is made. The two markets
remain independent and all arithmetic uses exact fractions.

These are not measurements of executions, order additions or cancellations,
exchange latency or unseen liquidity. The reviewer does not claim continuous
coverage, independent exchange authenticity or deployment authorization.
