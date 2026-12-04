# F04.04 — Selected completed-replay lifecycle review

Refs #254. The existing lifecycle archive is a final local correlation
snapshot, not an ordered callback journal. This optional reviewer
makes that distinction explicit and provides a small deterministic
summary for separately selected report and archive bytes.

## Usage

Retain the SHA-256 commitments to the exact report and archive files
separately from their candidate copies.

```sh
cargo run --locked -p apexes-backtest --bin review-lifecycle-archive -- \
  report.json <report-file-sha256> archive.json <archive-file-sha256>
```

Both files must be nonempty regular inputs no larger than 64 MiB each.
The CLI refuses symlinks at the initial leaf check. The operator must
control the ancestors and keep the inputs immutable; the reader is not
a hostile-filesystem sandbox or a cross-file atomic snapshot. The exact
bytes read are hashed and passed directly to the existing typed report
and archive validator, without reopening the files. The separately
selected byte digests complement the archive's existing canonical
report and payload digest checks.

## Summary contract

The review distinguishes recorded known and unavailable direct intent,
parent intent and child owner identities. Counts refer to the final
records, not to actual submitted, completed or outstanding orders.
A direct/child collision can appear in both record counts; these
record families must not be added to infer a distinct order count.

Each report fill is assigned exactly one final association category:
direct known intent, direct unavailable intent, child known intent,
child unavailable intent, child unavailable owner, or unrecorded
order. A recorded child entry takes precedence over the direct
entry, even when the child owner is unavailable. The known-child
category does not imply that the parent's progress is valid.

Parent progress counts are separately partitioned into available,
recorded unavailable, unrecorded, and ambiguous (ambiguity takes
precedence). Missing quantities are not zero. The notified fill-ID
count is checked against unique report fills by the existing validator.
No per-fill identifiers or financial quantities are exported in the
summary. Exact file digests, canonical report digest, replay namespace
and allocated intent ordinal are retained in the receipt.

Successful output is deterministic JSON. A refused input produces no
positive receipt. The library also offers a byte-based verification
entry point and a selected-review function for offline callers.

## Verification and boundaries

New regressions exercise all six fill categories, record collisions,
parent ambiguity and overflow, no-fill reports, byte-selection
mismatch, rehashed malformed evidence, reader bounds and a real CLI
invocation inside the existing sealed two-parent replay test.

```sh
cargo test --locked -p apexes-backtest --lib lifecycle_archive
cargo test --locked -p apexes-backtest --bin review-lifecycle-archive
cargo test --locked -p apexes-backtest --test risk_integration
```

No archive format, matching, admission, strategy execution or callback
dispatch changes. No complete earlier callback history, durable
callback delivery, exchange provenance, atomic recovery or deployment
permission is asserted. Issue #254 remains in progress.
