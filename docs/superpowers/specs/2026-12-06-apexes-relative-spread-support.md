# Exact retained relative spread support (#248)

Use the relative spread in basis points, 20000*(ask-bid)/(ask+bid),
with fixed inclusive band lower bounds 0, 1, 5, 10, 25 and 100.
All comparisons use exact fractions and multiplication, without
accumulating ratios with potentially unbounded unrelated denominators.
The underlying positive best prices and quantities are already verified.

For every within-segment adjacent observation, retain the relative spread
direction and before/after bands, including movements inside a band.
The joint direction table also records absolute spread, doubled midpoint
and best-quantity imbalance directions. Direction constraints follow from
positive numerator and denominator; when both absolute spread and midpoint
move in the same nonzero direction, either relative direction is possible.

The exact observed gap moments (count, sum, squared sum, zero count,
extrema) are conditioned on relative spread direction, transition kind
and fixed gap bucket. Empty support has null extrema. Independent
absolute spread/midpoint direction projections by imbalance direction,
existing gap marginals and the per-segment initial/terminal/observed
band inventories reconcile with the report. Neither invalidations nor
reset-to-snapshot boundaries enter any transition. No cross-market
aggregation, time weighting, unobserved path, or execution prediction
is asserted.

The new report is an additive reviewer diagnostic, not a new collector
schema or qualification of genuine source completeness. Tests cover
exact boundary inclusion, joint directions, large integer gap moments,
reset separation, independent reconciliation, both market fixtures,
and retained selected byte pinning. Issue #248 remains open.
