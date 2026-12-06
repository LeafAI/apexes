# F03.02 — Source-bound fixed-horizon maker-fill comparisons

Refs #247. The threshold-crossing reviewer compares first positive,
half-order and full-order crossing times, including right-censored
observations. A horizon-wide reached-count comparison can nevertheless
mix orders with different observation durations. This additional
diagnostic compares model and recorded outcomes at common fixed
elapsed windows.

## Fixed landmarks

The seven predeclared horizons are 1, 10 and 100 milliseconds,
1, 10, 60 and 300 seconds. They do not depend on training or holdout
results. Both use the same previously selected training factor.

For each sample and each landmark, the sample is eligible only when
its full retained observation duration is at least the landmark.
Shorter windows are excluded from both model and observed denominators,
even if the threshold had already been reached during that window.
No outcome is imputed beyond the retained observation end. An event
at the exact landmark is included, and an event one nanosecond later
is not. Crossing arithmetic and equal timestamp grouping are inherited
from the existing selected-source crossing diagnostic.

For each threshold, the paired outcome is one of both reached,
recorded only, predicted only, or neither reached at the landmark.
The counts sum to the eligible sample inventory. Observed and predicted
marginals and the both-reached count cannot increase across higher
quantity thresholds within a landmark. The eligible inventory cannot
increase as the landmark grows, but outcome counts need not be
monotonic across landmarks because the eligible cohort changes.

Report training and holdout separately, with independent passive
buy/sell strata and exact additive reconciliation. Empty cohorts
produce zero counts, never invented percentages. No raw order IDs,
fill IDs or absolute event timestamps appear in the diagnostic.

## Offline verification

```sh
python3 -B scripts/review_queue_source_landmarks.py /path/to/selection --sha256 <selected-digest>
python3 -B -W error::ResourceWarning -m unittest discover -s scripts -p test_review_queue_source_landmarks.py -v
```

All source closure and digest checks precede the diagnostic. Selected
inputs remain pinned through the final review. A modified, missing or
nonregular selected source fails closed without a partial report.

This is a descriptive conditional comparison of selected complete
windows, not a representative probability estimator or survival model.
Noninformative censoring, exchange clock equivalence, actual queue
position, live execution, independently attested upstream completeness,
and production qualification are not established. No alternative
holdout factor or horizon is optimized. The issue remains In Progress.
