# F11.2 — Selected recorded audit chronology

## Scope

Use the existing fixed engine/gateway audit evidence set, including its
independently selected manifest SHA-256, both logs and both credential-free
policy manifests:

```sh
python3 -B scripts/review_audit_chronology.py evidence/audit-set \
  --sha256 "$EXPECTED_AUDIT_SET_SHA256"
```

This extension keeps the original selected closure pinned through
semantic review, chronology computations, and final digest/identity
checks. The existing component validators run before each record is
counted. The base evidence-set review remains unchanged by default.

## Clock diagnostics

Normalize the already validated RFC3339 timestamps to exact signed
integer nanoseconds relative to the Unix epoch, preserving up to nine
fractional digits and the recorded numeric UTC offset. Do not use
floating-point conversion or microsecond rounding. Preserve original
JSONL file order rather than sorting by timestamp.

For each stream independently, report first and last recorded timestamps,
minimum, maximum, span, and count/minimum/maximum/sum of adjacent
signed timestamp differences. Count advances, ties and regressions and
report the largest backward step when one exists. These are recorded
wall-clock observations, not monotonic elapsed intervals or proof
of write causality. Concurrent operations and wall-clock adjustments
may legitimately produce regressions; they are not new admission failures.

Report the same diagnostics for each fixed action subsequence, expected
engine role (including unlisted and anonymous-request categories), and
gateway route. Adjacent values in a subsequence need not be adjacent
in the file. Reconcile action and role/route counts with the original
component review. Action extrema and totals are independently reconciled.
No actor identifiers are exported in the added diagnostics.

## Gateway session observations

Only the existing validated UUID pairing is used to calculate
close minus open wall timestamps. Retain signed differences, including
negative and zero values, and summarize by fixed close reason, actor
category and replay-request flag. Reconcile all paired and missing
counts and distribution totals. Do not fabricate closure timestamps
for open-only sessions or infer live duration from a selection boundary.
Do not pair access/upgrade records with session UUIDs or correlate them
with engine records. Session IDs are not exported in the added report.

No cross-service clock offsets, overlap duration, causality, actual
elapsed session time, audit completeness, runtime policy attestation
or production readiness is established. The scope is descriptive offline
evidence only; F11.2 remains in progress.

## Verification

Synthetic regression tests exercise nanosecond clock and offset handling,
out-of-order and equal timestamps, empty categories, signed session
differences, unclosed sessions, component report preservation, original
schema refusal and mutation of selected bytes during review.
Normal CI runs without contacting a deployment.
