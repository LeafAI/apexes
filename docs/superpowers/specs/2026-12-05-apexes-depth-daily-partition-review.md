# F03.03 — Selected daily depth partition reconciliation

Part of #248. The offline daily reviewer extends the selected paired
depth inventory review with exact UTC calendar partition diagnostics.

## Invocation

```sh
python3 -B scripts/review_depth_daily.py evidence/capture \
    --sha256 "$EXPECTED_PAIR_SHA256"
```

The selected digest must be supplied independently of the evidence
directory. The descriptor-pinned closure is retained throughout both
market reviews. Journal segmentation, instrument-grid alignment,
normalized batch/replay/partition hashes and inventory conservation
are prerequisites, not optional inputs to the CLI.

## Accounting

Use half-open UTC days and integer nanosecond timestamps. Each
event belongs to exactly one day, including invalidation records.
Equal timestamps do not collapse events. Each nonempty partition
retains its first and last timestamp and half-open event index range.
Empty partitions have null event boundaries. The manifest count and
chronological indices must agree with the reconstructed event stream.

Count empty-day runs, report their longest length, and include at
most 32 chronological examples. Separate the sum of within-day
first-to-last observation spans from the spans between consecutive
nonempty days. The two must add up to the recorded observation span.

Split each validated segment's first-to-last increment span at UTC
midnight. A segment with one increment contributes zero duration.
A last increment at midnight belongs to the new day as an event,
but contributes no duration to that day. Report segment starts
(snapshot day), ends (last increment day), cross-day segment count
and support pieces. All allocated durations must reconcile to the
existing bridged-support result. Invalidation gaps are not bridged.

An empty intermediate day may have allocated support if two retained
increments bracket it within the same segment. This is an arithmetic
observation span, not evidence that a book was observed on that day.
No upstream empty-day, live coverage, frame completeness, historical
instrument attestation or execution equivalence claim follows.

## Evidence and regression checks

The manual paired qualification workflow retains daily-review.json
alongside the selected closure and prerequisite reports. The ordinary
CI workflow runs synthetic fixture regressions; no exchange access is
needed for these tests. A digest mismatch, inconsistent partition
count, timestamp regression or late artifact replacement refuses the
review with no positive report. The report keeps the two markets
separate; no cross-market liquidity or time coverage is inferred.

Genuine collector and independent reference acquisition remain
outstanding; this review does not close issue #248.
