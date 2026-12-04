# F05.04 — Pinned executor identity for constrained search

## Problem

F05.01 added version-2 experiments whose Runtime artifact commits the exact
executor binary and dependency-lock hashes plus toolchain, target and enabled
features. The constrained optimizer still rebuilt each per-trial experiment
with the legacy version-1 constructor, using the version-2 Runtime artifact ID
as an unchecked free-form runtime label. Its replay path and transitive closure
transfer therefore did not preserve the runtime identity established by the
base experiment. The walk-forward `rebind` helper had the same potential
downgrade when creating experiments for each period.

## Constrained search

Add `PinnedTrialExecutor`, which reports its `RuntimeManifest` and evaluates a
`TrialInput`. `SearchPlan::run_pinned` accepts only a version-2 base, resolves
and validates the exact Runtime artifact, compares the executor manifest before
any trial callback, and then creates every trial as a version-2 `Experiment`
referencing the same Runtime artifact. The trial configuration wrapper
continues to bind search-plan identity, fixed configuration identity and
parameter values; the trusted executor receives the retained fixed execution
configuration and current parameter set as distinct fields. Evaluator failures
are retained as deterministic refused trial outcomes, as they are in the
version-1 path.

The legacy closure-based `SearchPlan::run` refuses version-2 bases. This avoids
an identity bypass while preserving all existing version-1 callers and receipts.
`SearchReceipt::load` verifies the trial experiment schema matches the base
schema and verifies the Runtime artifact via normal research-store receipt
resolution. Legacy read-only replay refuses version 2; `replay_check_pinned`
and `verify_pinned` require the same runtime manifest before running any trial.
The version-2 complete closure copy includes the Runtime artifact, and its
aggregate is published last so independent-store replay remains possible.

## Walk-forward boundary

The current F05.05 stage runner rebinds version-1 `Experiment` values and its
callback is a plain closure. Until each training, forward, final-training,
holdout and stress stage can use a runtime-attesting executor, `ValidationPlan`
rejects a version-2 template with `RuntimeIdentityRequired` before executing
any evaluator. It does not silently downgrade the runtime identity. Version-1
walk-forward functionality remains unchanged. A future F05.05 extension must
carry and validate the same Runtime artifact across every period and stage.

## Trust boundary

`PinnedTrialExecutor::runtime_manifest()` is a caller assertion. The store
checks exact equality with the immutable Runtime artifact before invoking the
callback; it cannot prove that arbitrary callback code invokes the binary
whose bytes were hashed. The caller must use the identified executable and
lockfile from trusted, quiescent paths, preserve the feature/target/toolchain
coordinates, and keep trial execution offline and independent. No live,
promotion or strategy-deployment authority is added.

## Qualification

- Tests build the manifest from the actual optimizer integration-test binary
  and workspace `Cargo.lock` using the project-pinned Rust 1.99.0 toolchain.
- A mismatched runtime is refused before any trial callback; matching runtime
  creates version-2 results for every trial and retains refused/failed outcomes.
- A forged version-1 trial result with the same runtime string cannot be
  substituted into a version-2 search receipt.
- Legacy replay rejects version 2; pinned replay checks every exact output
  without publishing artifacts and refuses a mismatched executor first.
- Complete search transfer retains the Runtime artifact and supports replay
  after removal of the source store.
- A version-2 walk-forward plan is refused before any stage callback until
  its stage APIs support the pinned executor contract.
