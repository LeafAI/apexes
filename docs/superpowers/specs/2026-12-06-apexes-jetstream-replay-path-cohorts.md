# JetStream outage replay boundary cohorts (#240)

The repeated same-host outage reviewer now retains the exact selected receipt
ordinal, final pre-replay stream and durable-consumer labels, post-replay labels,
and (when present) fresh replay admission label and creation elapsed time.
This is additive reviewer output; the input receipt and manifest schemas are
unchanged. It does not add new broker operations.

## Support and reconciliation

- Version 1 supports only the pre-replay boundary. Its missing post-replay and
  admission observations are represented by null values, not invented labels.
- Version 2 supports pre/post comparisons but does not support fresh admission.
- Version 3 supports both comparisons and the recorded creation elapsed time.
- The campaign preserves original selection ordinals and the exact version
  inventory. Neither repeated labels nor identical durations identify trials.
- The index independently rebuilds the cohort view by joining the already
  validated receipt-local, post-replay and admission inventories on selection
  ordinal. It rejects inconsistent observations even if all of their derived
  totals have been recomputed, as well as malformed aggregate types and claims.

For each retained role, the pre-to-post matrix includes all nine label pairs.
The admission replay label is compared to the two earlier final-boundary labels;
the terminal replay label is compared to the two post-replay labels. Each is
classified as matching both, stream only, durable only, or neither. The two
relations and the change/no-change of the replay endpoint label produce 32
explicit joint cells. Cohorts preserve redelivery-attempt counts and exact integer
nanosecond count, sum, minimum and maximum. Empty cells have zero count and sum
but null extrema; a recorded zero duration is a supported observation.

## Limits

These are comparisons of discrete observations from a selected synthetic receipt,
not simultaneous snapshots, continuous leadership paths, physical node identity
across runs, causal explanations of redelivery, representative sampling,
availability SLOs or independently observed repeated failures. No production
qualification or deployment authorization follows from these diagnostics.

The existing selected-byte pinning, strict receipt versions and post-replay
admission checks remain authoritative. The reviewer never joins different
campaigns and does not change collection or publication behavior.
