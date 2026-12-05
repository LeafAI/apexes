# F03.03 — Paired selected daily depth support

Part of #248. This offline review extends the selected daily partition
and inventory conservation review with a cross-market calendar comparison.
It does not close historical dataset qualification.

## Invocation

```sh
python3 -B scripts/review_depth_paired_daily.py evidence/capture \
    --sha256 "$EXPECTED_PAIR_SHA256"
```

Supply the pair digest independently of the retained directory. The existing
descriptor-pinned journal, grid, payload, inventory and daily reviewers remain
mandatory prerequisites; no derived JSON report is accepted as input.
The command reads retained evidence only and never requests exchange data.

## Calendar definition

The reporting horizon begins at the earliest selected UTC calendar day and
ends after the latest selected UTC calendar day, even when the two selections
have no calendar overlap. Each day has exactly 86,400,000,000,000 nanoseconds
under the existing UTC partition convention.

Selected calendar scope is distinct from measured support. A selected empty
partition reports zero events; an unselected market/day reports null, not zero.
Days in the gap between disjoint selected calendars are explicitly classified
as outside both selections. This gap is not proof of missing data.

The union calendar is limited by the existing partition budget. Invalid,
overlapping, reversed or out-of-calendar intervals are refused. The algorithm
splits intervals at UTC midnight and merges ordered endpoints without iterating
individual nanoseconds. Adjacent intervals in the same state coalesce.

## Four support states

A market's support interval is the half-open range from its first to its last
retained bridged increment in a reconstructed segment. Single-increment or
equal-time segments contribute no positive duration. Intervals never bridge
invalidation boundaries or extrapolate before/after retained increments.

For each day the reviewer partitions the entire calendar into:

- both markets have retained bridged support;
- only spot has retained bridged support;
- only USD-M perpetual has retained bridged support;
- neither has retained bridged support.

Each state includes exact duration, coalesced piece count and longest piece.
Pieces are scoped to the day; a piece crossing midnight becomes a piece on
each day. The intersection-to-union ratio is an exact reduced fraction or
null if the union is empty. No floating point rounding is used.

## Conservation and refusal

Daily state durations must sum to one full UTC day. Spot and perpetual
marginals must reproduce the selected single-market daily support totals.
The sum of daily intersections and unions must reproduce the existing
whole-pair support calculation, and all states must cover the exact calendar
horizon. Any discrepancy refuses the report. Selected files remain pinned
during the underlying full evidence verification, with final identity checks.
The CLI emits no report on refusal.

## Explicit limits

Neither support nor selected event presence measures exchange availability.
A gap is not evidence of exchange downtime, a missing message or a missing
upstream partition. Intersection is not evidence of synchronized market
clocks, simultaneous execution availability or comparable market liquidity.
This review does not execute replay, verify original exchange frames, attest
historical completeness, approve deployment or qualify production execution.
All existing negative qualification flags are preserved.

## Verification

The ordinary CI and paired public evidence workflow run the reviewer tests.
The opt-in public evidence workflow also retains the derived comparison
report alongside the previously retained single-market daily report.

Tests exercise a unit-grid independent oracle, exact midnight boundaries,
disjoint calendars, empty selections, full and partial support, marginal and
global mismatches, bounded calendar allocation, digest mismatch, late file
replacement, deterministic output and explicit qualification limitations.
