# F05.01 — Pinned runtime identity and portable replay

## Scope

Keep version-1 research experiment receipts unchanged. Add an opt-in
version-2 experiment that references a typed, immutable Runtime artifact.
The manifest commits the SHA-256 of the exact executor binary and Cargo
lockfile bytes, the Rust toolchain label, build target and sorted enabled
feature set. Runtime artifacts are content-addressed like strategies,
datasets, hypotheses and configurations.

`RuntimeManifest::from_files` streams the two selected files into SHA-256,
requires regular nonempty files and enforces a bounded size. The manifest
stores the digests, not executable bytes or dependency source. The caller
must retain the matching build and dependency environment outside the
research store.

## Execution contract

Version-1 `Experiment::new`, closure-based `ResearchStore::run` and
`verify` retain their existing caller-supplied runtime-label behavior.
Version-2 experiments reference a Runtime artifact ID and can only run or
replay through `ResearchExecutor`. Before invoking its callback, the store
resolves all four input artifacts plus the Runtime artifact, validates
kinds/content identities/schema, decodes the manifest and compares it for
exact equality with the executor's reported runtime manifest. The legacy
closure API explicitly refuses version-2 experiments so callers cannot
skip this comparison.

Successful results preserve the full version-2 experiment manifest and
exact output bytes. Replay requires byte-for-byte equality; a changed
executor identity is rejected before execution, and a matching identity
whose output diverges is rejected as a replay mismatch.

## Transfer and compatibility

Portable closure schema version 1 remains byte-compatible for legacy
experiments. Version 2 adds exactly one required typed Runtime artifact.
Inspection verifies it against the experiment's independently selected
runtime artifact ID; import and `copy_result_to` retain it alongside the
four existing inputs, and replay remains possible after the source store
is removed. Missing, substituted, wrong-kind or tampered Runtime members
fail before the destination result is published.

## Trust boundary

The manifest is an integrity identity, not a signature or hardware
attestation. `ResearchExecutor::runtime_manifest` is a caller assertion
and its implementation must truthfully identify the executable that
performs the work. The research store checks consistency between this
assertion and the immutable experiment record; it cannot prove that an
arbitrary callback uses the identified binary, obeys the seed or consumes
all inputs. The build files must be read from trusted, quiescent paths.
No live orders, exchange credentials or production recovery authority are
introduced.

## Qualification

Tests cover exact executable/lockfile hashing, canonical feature sets,
version-1 compatibility, refusal before invoking a mismatched executor,
replay divergence, Runtime artifact substitution/tampering, portable
version-2 closure transfer and replay after source-store removal. The
existing V1 Trend Guard integration test is migrated to the typed runtime
contract and continues to execute the unchanged Drift script through the
real unified backtest loop with synthetic prices and explicit fees.
