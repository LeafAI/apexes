# Retained depth journal batch-boundary reconciliation (F03.03)

Issue #248 remains in progress. This offline reviewer partitions the
existing selected depth journal and native-range accounting by collector
persistence boundaries. It is not a new data acquisition or exchange
coverage attestation.

## Invocation

Retain the paired selection digest independently and run:

```sh
python3 -B scripts/review_depth_batch_boundaries.py "$selected_root" \
  --sha256 "$retained_pair_digest"
```

The review reuses the descriptor-pinned paired selection, instrument
alignment, normalized book reconstruction, journal accounting and
independent normalized payload/replay/partition hash recomputation.
Every diagnostic is computed inside the pinned review. A failed
validation or late replacement refuses the whole report.

## Accounting contract

Each intent/commit pair defines a nonempty contiguous retained batch.
The original ordered events are partitioned into these batches, never
reordered. The batch size histogram and event composition counts must
conserve batch count and event count. Observation spans are the difference
between first and last retained event timestamps in each batch; singleton
batches contribute zero.

Each adjacent pair of events belongs to exactly one class: within a batch
or across the boundary between consecutive batches. Each class records
the existing five observation transition kinds, exact interval extrema
and sums, and numeric native-range overlap, adjacency or gap. The native
advance identity is preserved separately for both classes, and totals
must agree with the previously reconstructed observation support.
No sequence linkage is inferred across an invalidation/reset.

Each synchronized segment records its inclusive first and last batch
indexes, touched batches and increments crossing a boundary. Every
contiguous invalidation group likewise records its batch extent. The
segment and gap event indexes reconcile with the independent journal
segmentation. Segments must have an advancing bridge. Batches may span
multiple segment/gap boundaries, and one segment or gap may span multiple
batches. There is no implicit reset at a batch boundary.

For N retained events and B nonempty batches, exactly B-1 adjacent
transitions cross a batch boundary and N-B remain within batches.
The sum of within-batch observation intervals equals the sum of all batch
observation spans. Native increments crossing boundaries reconcile to
the per-segment crossing counts.

All integer quantities are exact. Native sequence label arithmetic is
reported as decimal strings to retain large integers. Empty classes
have zero counts and null interval extrema. Market reports remain
separate; no sequence-label comparison is performed across markets.

## Limits and interpretation

The existing journal, event, level, and canonical payload budgets apply.
The new pass scans events once and retains bounded segment and
invalidation inventories plus constant-size batch/transition summaries.
It does not execute replay, contact a provider, or place orders.

A collector batch boundary is not an exchange frame boundary. A
recorded interval is not measured persistence latency. Numeric gaps
do not establish missing exchange frames. Successful reconciliation
does not establish independent batch atomicity, original exchange frame
authenticity, historical instrument metadata, upstream completeness,
continuous availability or deployment authorization.

Tests exercise both markets, all 256 batch partitions of a nine-event
fixture, singleton/whole-run batches, tied timestamps, linked perpetual
numeric gaps, invalidation groups, independent arithmetic reconciliation,
payload refusal, descriptor replacement and redacted CLI failures.
Synthetic fixtures are not genuine collector evidence.
