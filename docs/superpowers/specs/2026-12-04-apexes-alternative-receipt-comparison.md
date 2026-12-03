# F05.03 — Receipt-reconciled four-candidate comparison

## Context

The F05.03 offline comparison pins all four compiled reference candidate
sources and runs them independently against the same two-instrument sealed
observation sequence and common risk/cost/execution plan. The plan's optional
coverage field previously let any source identity omit collection receipts.
That was appropriate for the explicit synthetic fixture, but too permissive
for a source-labelled historical comparison.

## Admission and execution

Only the exact `source_id: "synthetic"` may use the coverage-free exploratory
path. Any other source identity must provide `SourceCoverage`, and the normal
comparison API and CLI verify it against the exact selected manifest and event
sequence before any candidate runs. A mismatched identity is rejected even
when a coverage object is present.

A second `compare_with_receipts` API and CLI subcommand
`compare-with-receipts` additionally emits a receipt-reconciliation summary.
The summary is generated only after all four candidates have executed under
the same selected assumptions and every report has retained exactly the same
`CoverageReport`, including its underlying receipt evidence. Candidate count
must equal the four compiled references.

Receipts must cover every declared stream over the complete half-open selected
range with adjacent, non-overlapping, complete windows and unique receipt IDs.
Per-window event counts must match the exact events; bars must retain the
interval-specific receipt contract. The existing verifier also checks any
declared contiguous sequence ranges and rejects gaps/overlaps. Explicit empty
windows, including the tail of a requested range, are retained rather than
inferred from the absence of later events.

## Trust boundary

This verifies consistency of caller-supplied collection claims against sealed
input bytes. It does not authenticate the exchange/provider, collector or
receipt provenance. The report therefore always leaves
`receipts_independently_attested=false` and
`upstream_completeness_verified=false`. No sparse-trade timestamp inference is
used to invent missing events. Synthetic fixtures qualify the reconciliation
contract only, not real historical source coverage or strategy performance.
No candidate is ranked, promoted, optimized or made live by this change.

## Qualification

- Existing exact synthetic four-candidate comparison remains available and
  its legacy report omits the new receipt summary.
- Non-synthetic plans without coverage receipts fail closed through both the
  existing API and CLI; substituted receipt identity also fails.
- Receipt-reconciled mode verifies four-candidate report identity and equal
  retained coverage evidence, and emits deterministic summary/report bytes.
- Tests reject incomplete or missing streams, wrong bar interval, count
  mismatches, reordered event sequences and payload tampering.
- Tests use synthetic two-instrument data and synthetic receipts only; no
  independent exchange completeness is claimed.
