# F04.05 — Independently selected checkpoint series review

Refs #255. This is a read-only review of selected checkpoint samples,
not a continuation package, warm-up replay, or durable checkpoint chain.
The existing strategy envelope and publication formats are unchanged.

## Select and review

Retain the receipt for each desired checkpoint independently of its
candidate envelope. Assemble those receipts in ordinal order into a JSON
manifest with schema_version 1 and checkpoints (an array of existing
CheckpointReceipt objects). Retain the SHA-256 of the exact manifest
bytes separately. The caller must establish the trusted receipt
selection; this tool does not generate it from untrusted envelopes.

Place each exact envelope in a controlled private directory under the
name checkpoint-<ordinal>.json (decimal ordinal, without leading zeros).
The manifest contains no file paths. Invoke:

```sh
cargo run --locked -p apexes-strategy --bin review-checkpoint-series -- \
  selection.json <selected-manifest-sha256> /private/checkpoints
```

The manifest is limited to 256 KiB and 2–128 selected receipts. Each
envelope is limited to the existing 7 MiB wire bound, with a 64 MiB
aggregate budget. The CLI reads one candidate at a time and validates
its exact selected digest and canonical envelope using the existing
strategy verifier. It does not interpret or restore payloads.

Before reading any candidate, the reviewer validates all receipt
metadata, requires identical strategy identity (including revision,
configuration, scope and payload version), strictly increasing nonzero
ordinals and nondecreasing observation timestamps. Equal timestamps
are allowed because distinct observations may share a timestamp.
Missing, malformed, substituted or inconsistent samples fail closed.
The CLI initially rejects nonregular files and symlink leaves; the
caller must control ancestors and keep inputs immutable. This is not
a hostile-directory sandbox or cross-file atomic snapshot.

## Receipt

Successful output records the manifest and identity commitments, first
and last cursors, each selected envelope digest and encoded byte size,
total bytes and counts of equal-time and adjacent-ordinal transitions.
Skipped ordinal count is the number of ordinal values strictly between
selected samples that were not selected. It is descriptive, not
evidence of missing market observations. No payload or raw identity
strings are printed. Output is deterministic; a refused review emits
no positive receipt.

The summary verifies each exact selected envelope, not causal state
continuity between them. Even adjacent ordinals do not establish
callback delivery, durable publication, valid warm-up or recovery
authority. No strategy, database, execution service or network is
accessed. Publication, provenance and managed recovery remain open.

## Verification

```sh
cargo test --locked -p apexes-strategy --lib checkpoint::series_review
cargo test --locked -p apexes-strategy --test checkpoint_series_review
```

The unit regressions cover digest/schema selection, all identity fields,
ordering and metadata refusal before candidate reads, byte substitution,
canonical validation, read budgets and the maximum ordinal gap. The
CLI integration tests use the actual native checkpoint capture API,
check deterministic receipts and refuse missing, nonregular and
substituted files and injected path fields. Synthetic samples only.
Issue #255 remains in progress.
