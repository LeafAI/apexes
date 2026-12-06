# F03.02 — Adjacent-horizon support accounting

Refs #247. The existing source-bound landmark comparison deliberately
includes only samples with the full required observation duration.
Consequently, counts from two different landmarks may not describe
the same orders, even though both use the same selected training factor.
A smaller reached count at the later landmark is not evidence that a
previous crossing disappeared.

## Retained and excluded cohorts

For each adjacent pair of the seven fixed landmarks, report three
mutually exclusive duration groups:

- Already ineligible: observation ends before the earlier landmark.
- Excluded between landmarks: the earlier landmark is fully observed,
  but the later landmark is not.
- Retained: both landmarks are fully observed, including exact boundary
  equality.

For each of the three existing fill thresholds, classify the excluded
group only at the earlier landmark. Do not infer a later outcome, even
when a threshold was reached before observation ended.

For the retained group, report the exact joint transition counts from
the earlier paired outcome to the later paired outcome. Recorded and
predicted threshold flags cannot revert to false within a retained
sample; the four paired states therefore permit nine transitions.
Never classify a missing crossing as one that occurred after the
window ended.

Reconcile the retained row and column marginals against the earlier
and later landmark counts: the earlier counts comprise retained
earlier outcomes and excluded earlier outcomes. Later counts consist
solely of retained later outcomes. Reconcile every joint cell and
attrition cell across passive buy and sell strata, separately for
training and holdout. No individual order identity or absolute event
time is emitted. The existing selected source and fixed-factor checks
remain unchanged; crossing computation is not repeated.

## Verification and limitations

The offline tests cover all nine transitions with an independent
enumeration, nanosecond boundaries at each fixed horizon, empty and
changing cohorts, impossible and tampered transition counts, source
mutation during final reconciliation, and deterministic CLI output.

This is selected-cohort descriptive accounting, not a correction for
censoring bias. No noninformative attrition, representative probability,
independent source attestation, or production calibration is claimed.
