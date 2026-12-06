# F03.02 — Adjacent-horizon timing support decomposition

Refs #247. Fixed-horizon timing errors are conditional on two observed
crossings and a fully observed window. A change in the mean between
horizons can reflect changing membership instead of changing errors
for the same orders. The selected landmark reviewer now reconciles
those effects without selecting an alternative model or factor.

For each adjacent pair of the seven fixed horizons, and for each
fill threshold, partition the earlier timing support into the samples
retained at the later horizon and the samples excluded by its longer
window requirement. Samples already ineligible at the earlier horizon
have no timing support in either group. Retained and excluded earlier
statistics reconcile with every independently accumulated earlier
moment, direction, censored bound and extrema.

A retained pair matched at both horizons has the same crossing times
and exact error at each. A newly matched pair at the later horizon
must have been observed-only, predicted-only, or neither at the earlier
horizon. Report separate exact matched error distributions for each.
For the one-sided cases the newly reached crossing must be strictly
after the earlier horizon, with the corresponding error direction.
For the neither case both crossings must be strictly after it.
The later matched counts and moments reconcile exactly with the
earlier retained matched cohort and the three new cohorts, including
directional minima and maxima. No new crossing is inferred for a
shortened window or a crossing beyond the later horizon.

All partitions also reconcile independently across passive sides
within training and holdout. The same frozen factor and existing
crossing scan are used. The added state is bounded by the fixed
horizon, threshold, and outcome inventories rather than sample count.
Selected-byte closure continues to govern the source review.

This is a descriptive decomposition, not a measure of model improvement,
population calibration, censoring independence, or source completeness.
No order identities or absolute timestamps are emitted.

Run the regression suite with:
```sh
python3 -B -W error::ResourceWarning -m unittest discover -s scripts -p 'test_*queue*.py'
```
