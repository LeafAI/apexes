# Selected symbol endpoint-hull support (#236)

For each retained admitted observation epoch, independently reconstruct
the first and last observed elapsed nanosecond of AAPL and IBM from the
normalized rows. Their closed endpoint hulls are not continuous activity
or source coverage. A single observation has a zero-length hull. An
absent symbol has no hull, not an observed zero-length hull.

Partition the recorded observation duration by the lengths inside only
one hull, both hulls, and neither hull. Distinguish a refused epoch (no
partition), an admitted empty epoch, and single-symbol observations.
With both hulls present, distinguish separated intervals, zero-length
intersection (including a singleton inside an interval), positive
overlap, and identical endpoints. Preserve exact first/last ordering,
absolute endpoint distances and between-hull gaps, with null distances
for missing symbols. Retain repeated rows.

Aggregate integer count, sum, squared sum and extrema by selected epoch,
collection, mode, stop and relation. Independently reconcile the
cadence row counts, endpoint times, span totals, and observation budget
duration moments. No synthetic observations of unstarted reconnect
slots, no cross-epoch monotonic-clock comparisons, and no imputation
between observed rows. This is additive offline evidence diagnostics,
not verified exchange activity, representative source coverage, or
external deployment qualification.

Regression tests compare all small integer interval pairs against a
discrete oracle, test maximum duration arithmetic, mixed admissions,
selected campaign fixtures and independent reconciliation failures.
Issue #236 remains open pending genuine source qualification.
