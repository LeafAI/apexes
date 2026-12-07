# Complete-case threshold and interval timing errors (#247)

The fixed landmark reviewer already accounts for nested maker-fill
thresholds, censored observations, and matched threshold pairs. A
lower-threshold pair can have a larger matched denominator than the
full-order pair. Subtracting moments from those different populations
does not identify how timing errors propagate through a single sample.

## Selected population

At each predeclared landmark, include a sample only when its entire
observation window reaches that landmark and both observed and
fixed-factor predicted full-order thresholds have crossed by the
inclusive landmark boundary. Nesting then supplies the first-positive
and half-order crossing times from the same sample. No alternate
factor, threshold or horizon is selected from holdout results.

Every complete case has six signed integer coordinates. The first
three are predicted minus observed crossing times at first-positive,
half-order and full-order. The remaining three are predicted minus
observed durations for first-to-half, half-to-full and first-to-full.
These are differences of nonnegative durations, not extrapolated
crossings. All coordinates are bounded by plus or minus horizon-1.

## Retained evidence

The additive triad_error_support field retains:

* The complete-case denominator and signed-magnitude distributions
  for each coordinate, including count, absolute sum, square sum and
  extrema separated by negative, zero and positive sign.
* All fifteen distinct signed cross-products, in squared nanoseconds.
  Negative products and exact zero errors remain distinguishable.
* Sparse cells for the 27 possible threshold sign triplets and nine
  adjacent-interval sign pairs, with the same six-coordinate moments
  and cross-products. Empty cells are not retained.

The fixed-size accumulators do not retain individual sample rows.
An empty complete-case cohort has zero counts, sums and products
and null extrema. Lower-threshold-only matches remain represented
in the existing reports, not the complete-case cohort.

## Reconciliation

Check both ordinary and centered Cauchy-Schwarz bounds on each
pair. For each of the four linear identities relating crossing
errors and interval errors, verify the signed sums and all six
cross-moment projections. In particular the first-to-full error is
the sum of the two adjacent interval errors on the identical
complete-case denominator, and its second moment includes twice
the signed product of those adjacent errors.

The two sparse partitions must independently reconstruct every
aggregate magnitude, signed product, count and extremum. Threshold
sign pair counts, signed products and all six marginal distributions
must agree with the existing full-order/full-order stage cell.
Compare the complete-case denominator separately against the
overall first-to-full pair report. Reconcile the overall receipt
with the existing passive-side partition, including sparse cell
inventory, moments and extrema.

## Limits

The result diagnoses alignment and cancellation of timing errors
on the selected fully matched cohort. It does not estimate fill
probability, imply representative complete cases, infer unobserved
crossings or establish causation. No production depth-feed integrity,
empirical calibration, or trading authorization is claimed.

The independent test oracle recomputes elapsed durations and
products directly from synthetic sample rows. It exercises all
threshold and adjacent sign patterns, exact-boundary crossings,
short and unilateral windows, large integer products, side
partitions and corrupted reference and internal moment inventories.
Hosted CI runs this with the existing source-landmark review suites.
Issue #247 remains in progress.
