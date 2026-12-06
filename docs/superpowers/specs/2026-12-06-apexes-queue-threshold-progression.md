# Fixed-landmark nested fill progression support (#247)

For each selected fixed landmark, retain the joint highest observed and
predicted threshold reached. The four stages (none, first positive, half,
full) produce sixteen cells whose projections must match all three
independently accumulated threshold outcomes. Short windows remain excluded
even if all thresholds were reached before their end.

For adjacent nested thresholds, retain completed interval support separately
for each side, unilateral completions and paired completions. A completed
interval requires both crossings no later than the selected landmark. A
single event may cross multiple thresholds, producing a valid zero interval.
No incomplete interval is assigned a duration.

Exact integer endpoint and interval moments include counts, sums, squared
sums, extrema and the mixed product of the lower crossing and interval.
Unilateral upper crossing moments reconcile with independent censored
lower bounds. Paired upper timing reconciles with the independent landmark
matched timing support. The paired lower timing belongs only to the cohort
that also completed the upper threshold; its error need not equal the
error for every sample matching the lower threshold.

The predicted-minus-observed interval difference is the change in paired
crossing-time error on the same cohort. Its squared magnitude reconciles
with the two interval squared sums and their mixed product. All moments
and joint cells reconcile across passive-side partitions. No float
arithmetic, unobserved crossing imputation, representative performance
or alternative holdout factors are introduced. Genuine source-selected
execution evidence is still necessary to close #247.
