# F03.02 — Revision-scoped estimated queue overlap

Part of #247. Resting simulated orders retain an estimated external queue
ahead at admission. Their at-or-better estimates are cumulative, and an
eligible print supplies a single shared quantity budget. Previously the
budget credited all same-side orders with external consumption allocated to
earlier orders during that print, irrespective of changes in the observed
book between admissions. An overlap assumption across different observations
can prematurely deplete a later order's estimate.

## Conservative model change

Track a local revision for each side of a reconstructed book. Accepted full
snapshots and invalidation change both revisions; a nonempty accepted delta
changes its affected side. Simulated taker consumption changes the opposite
side's revision when quantity is nonzero. Read-only observations, ignored
updates and opposite-side-only changes do not change the selected side.
Revisions are local counters, not native exchange sequences, and do not
certify that the source is complete.

Store the corresponding side revision when a passive order is admitted,
including any resting remainder of a crossing limit. Within a single eligible
print, external-volume credit is reusable only within that revision cohort.
Distinct cohorts charge their estimated external queue from the same
remaining quantity budget without assuming overlapping external liquidity.
Price-time priority, causal eligibility, maker pricing and fee calculation
are unchanged. Own fills do not provide external-volume credit; a rejected
own fill releases its proposed quantity without refunding external
consumption. No credit is carried from one print to the next, although each
order's depleted estimate remains. Zero queue factor remains ordinary
price-time allocation without a credit-map allocation.

The per-print credit map is bounded by the number of eligible resting orders.
It has no persistent history or exchange identifiers.

## Example

Two same-price orders, each of quantity one, are admitted with external
estimates of five and four respectively, separated by a new snapshot. A
print of eight first consumes five and fills the first order for one. The
remaining two are charged to the second cohort, leaving that order with
two external units ahead. The prior model would have reused the earlier five
as credit for the later four and prematurely filled the second order.

This is deliberately conservative accounting, not a proof that actual
external queues are disjoint. Identical retained observations on different
revisions may describe the same physical liquidity. The heuristic may
therefore delay fills. Isolated single-order calibration is unaffected;
previous multi-order simulation results need not be numerically identical.
Empirical maker labels and independently verified market-depth coverage
remain required. No live execution or exchange matching behavior changes.

## Verification

Tests exercise both maker sides, changed snapshots, same-revision
price-time allocation, interleaved cohorts, rejected own fills,
side-specific deltas, simulated taker consumption, ignored updates,
invalidation and expiration, and zero queue factor.
