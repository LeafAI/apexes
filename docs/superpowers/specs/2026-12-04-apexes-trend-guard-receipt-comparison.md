# F05.02 — Receipt-reconciled V1/V2 comparison

## Context

The offline Trend Guard comparison already sealed observation order, pinned
both compiled strategy sources, and ran V1 and V2 with one plan. Collection
coverage was optional, so an otherwise valid comparison could be produced
without reconciling the source collector's declared time windows and counts.
That is useful for exploratory synthetic runs but is too weak to distinguish
an exploratory comparison from a receipt-reconciled dataset evaluation.

## Change

Keep `TrendGuardComparisonPlan::compare` as the exploratory mode only when
the dataset's source identity is exactly `synthetic`. Any other source ID
requires an explicit `SourceCoverage` member even through the original API
and CLI; a caller cannot relabel synthetic observations as a historical source
and retain coverage-free admission. Add `compare_with_receipts` as a separate
entry point which additionally emits a receipt-reconciliation summary. Both
paths verify all declared streams and complete windows against the exact
manifest and ordered events before running the same V1/V2 comparison path.
Any missing stream, incomplete or overlapping window,
duplicate receipt, wrong bar interval, count mismatch, sequence mismatch,
manifest substitution or replay-order change fails before either strategy
runs.

Both candidate reports must retain the exact same `CoverageReport`, including
its evidence and window/sequence counters. The comparison output adds a
`receipt_reconciliation` summary with mode `caller_receipts_reconciled`.
The existing `compare` CLI and JSON remain compatible and omit this field;
the new `compare-with-receipts` CLI subcommand requires coverage.

## Trust boundary

A sealed manifest proves that the supplied bytes match the manifest. A
`SourceCoverage` proves that the caller-supplied collection windows, event
counts and optional contiguous sequence ranges reconcile with those bytes.
Neither mechanism authenticates the collector or venue, and sparse trades
cannot be used to infer missing events from timestamp gaps. Accordingly,
the summary explicitly keeps `receipts_independently_attested=false` and
`upstream_completeness_verified=false` even after successful reconciliation.
The source ID remains a caller-declared label.

This does not replace the independent public capture and source qualification
work in F03.03 (#248), does not change either strategy source, and does not
claim historical-data qualification or unseen-market performance. The F05.02
feature remains In Progress until genuine source evidence is available and
compared under the same V1/V2 assumptions.

## Qualification

- The exact `source_id: synthetic` exploratory comparison remains usable
without receipts and does not emit a receipt-reconciliation claim.
- Any non-synthetic source identity is rejected without receipts through both
the original library API and original CLI command; mismatched receipt identity
is rejected even when a `Some(SourceCoverage)` value is supplied.
- Receipt mode refuses absent coverage and incomplete, missing, substituted,
wrong-interval, wrong-count or otherwise mismatched collection evidence.
- A successful two-candidate run retains equal `CoverageReport` values in
both reports, and emits an explicit non-attestation summary.
- The CLI exposes the distinct mode, produces deterministic fingerprints,
and emits no success JSON when validation fails.
- Synthetic fixture receipts test the contract only; they are not real
exchange collection evidence.
