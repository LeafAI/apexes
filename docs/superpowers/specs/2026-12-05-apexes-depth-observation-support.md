# F03.03 — Retained paired depth observation support

Part of #248. The existing selected journal, book and instrument grid
review verifies the retained normalized stream. This diagnostic describes
its recorded time support and native sequence-label geometry, without
inferring availability of the original market feed.

## Offline selection

```sh
python3 -B scripts/review_depth_availability.py evidence/capture \
    --sha256 "$EXPECTED_PAIR_SHA256"
```

The existing paired closure, journal accounting, book reconstruction
and exact selected instrument grid checks remain required. Each
instrument and normalized event is read from the pinned selection.
The existing event and level budgets apply.

## Time accounting

Each adjacent retained event interval belongs to exactly one category:
snapshot to first advancing increment, between increments, last increment
to invalidation, between invalidations, or invalidation to snapshot.
Counts sum to event count minus one and durations sum to the first-to-last
recorded timestamp span. Report exact nanosecond counts, zero intervals,
sums, extrema and rational means. No intervals are added before the
first or after the last retained event.

For each synchronized segment, separate the snapshot-to-first-increment
span from the first-to-last-increment span. The latter is called bridged
observation support here; a single increment has zero duration. The
sum of both spans reconciles with the existing reconstructed segment.
Equal recorded times do not establish additional duration. None of these
spans asserts continuous availability, freshness, receipt latency or
the actual instant at which the live book became usable.

## Native sequence labels

Within each segment, classify an advancing native range as overlapping,
adjacent or numerically separated from the previous final sequence.
Count first-bridge and later-increment cases separately. Retain exact
integer sums of sequence advances, inclusive range widths, labels
at or below the prior sequence and numeric gaps. Width minus overlap
plus numeric gap equals advance. Do not compare sequence numbers across
invalidations or markets. Existing Spot and perpetual linkage contracts
are unchanged. In particular a perpetual range can be linked by its
previous-final pointer even when its first label leaves a numeric gap.
Neither the width nor the gap is a count of exchange messages, missing
frames or actual trades.

## Pair support

Compute the intersection and union of the recorded half-open first-to-last
increment spans with a linear two-list scan. Touching endpoints contribute
no duration. Report the intersection over the union, and over the
intersection of both markets' first-to-last recorded timestamp spans;
zero denominators yield null. These are timestamp arithmetic only, not
proof of clock synchronization or simultaneous market availability.

Ordinary CI runs deterministic tests. The optional paired qualification
workflow retains the new report alongside the prior selected evidence.
No actual capture, independent reference data, production continuity,
execution replay equivalence or deployment authorization is established
by these tests. #248 remains in progress.
