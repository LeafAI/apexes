# Censored timing support across adjacent fixed landmarks (#247)

The fixed-landmark source review retains the existing independently accumulated
timing-error and outcome inventories. It adds an exact, streaming decomposition
of the one-sided outcomes for the same retained samples at adjacent landmarks.

For each threshold and observed-only or predicted-only direction:

- Persisting one-sided samples contribute their earlier and later censored
  lower bounds. The later bound is the earlier bound plus the fixed difference
  in horizons. Counts, sums, squared sums and extrema obey that exact shift.
- Resolved one-sided samples contribute their earlier censored lower bound,
  offset of the second crossing after the earlier horizon, and observed actual
  error magnitude. Their error magnitude equals the earlier bound plus the
  positive offset. The cross-product sum preserves the exact squared-moment
  identity without assuming independent components.
- Newly one-sided samples (neither crossed at the earlier horizon) contribute
  only their supported later lower bound. No earlier error or bound is invented.

The three groups use the existing monotone retained-transition matrix for counts.
The earlier persistent and resolved groups reconcile with the separately
accumulated earlier retained lower-bound support. The later persistent and newly
one-sided groups reconcile with the later fixed-landmark lower-bound support.
The resolved magnitudes match the independently computed newly matched
directional support. Every group also reconciles across the passive-side
partition, including mixed products, moments and extrema.

Short windows remain excluded at the later landmark even if both crossings
occurred before the observation ended. Crossings after a selected landmark are
not used. A missing extremum is null; a supported zero bound is zero.

These are exact descriptive statistics for the selected, fully observed windows,
not representative fill probabilities, estimates of the unobserved crossing,
proof of noninformative censoring or evidence of model improvement. The training
factor and input receipt formats are unchanged.
