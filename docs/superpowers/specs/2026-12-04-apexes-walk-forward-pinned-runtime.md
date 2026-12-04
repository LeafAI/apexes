# F05.05 — Pinned runtime identity across walk-forward stages

## Context

F05.04 adds version-2 `Experiment` manifests and `PinnedTrialExecutor` for
constrained search. Walk-forward plans contain multiple nested searches and
rebind the base experiment to chronological training, forward, final-training,
holdout and stress datasets. Until this work, the stage runner only used the
version-1 closure executor and therefore refused version-2 templates to avoid
silently downgrading their Runtime artifact identity.

## Execution contract

`ValidationPlan::run_pinned` accepts only a version-2 template. It resolves the
Runtime artifact and checks the supplied executor manifest before storing the
validation plan or invoking the first evaluation. Period rebinding creates new
version-2 experiments referencing the exact same Runtime artifact. Every
nested `SearchPlan::run_pinned` rechecks the executor before the search and
before each trial. The existing fixed execution configuration, search grid,
selection rule, fees, latency and parameter constraints remain unchanged.

Execution order remains chronological: each fold's training search is
completed and selected before its forward period runs; final training is
completed and frozen before the holdout is exposed; cost and regime stress
runs follow the frozen final selection. A missing feasible training selection
retains the training results and explicitly marks dependent forward/holdout/
stress cases NotEvaluated rather than invoking them.

## Replay and transfer

Version-2 `ValidationReceipt::replay_check_pinned` validates the complete
retained closure and runtime identity before replaying stages in original
execution order. Each nested search performs exact byte replay using the same
runtime. A divergent stage is marked Diverged and all subsequent evaluated
stages are Blocked; originally skipped stages remain NotEvaluated. A runtime
identity mismatch refuses before any callback. `verify_pinned` requires all
executed stages to reproduce exactly.

Legacy version-1 `run`, `replay_check` and `verify` remain unchanged but
explicitly refuse version-2 receipts. Pinned APIs reject version-1 templates,
so neither API family can silently downgrade or upgrade an experiment.

`ValidationReceipt::copy_to` includes the Runtime artifact and every template,
fold, forward, final-training, holdout and stress input, even when an evaluation
was skipped. All selected nested search closures and the frozen selection are
copied before the aggregate result is published last. The copied receipt is
read back and verified, allowing pinned replay after the source store is
removed.

## Trust boundary

The executor manifest is a caller assertion, not hardware attestation or a
cryptographic signature over the callback. The supplied executor must truthfully
report the executable/dependency identity it actually uses and execute each
trial offline with fresh strategy/engine/risk state. No holdout or stress input
may influence training, selection or the frozen candidate. The tests use
synthetic observations to qualify identity propagation, chronological stage
ordering and closure integrity; they do not prove historical source
completeness, unseen-market effectiveness, profitability or production
suitability. No candidate is promoted and no live authority is added.

## Qualification

- A version-2 run is refused through the legacy closure API with no writes;
  a version-1 base is refused through `run_pinned`.
- Runtime mismatch is rejected before a plan or any stage result is written.
- Every nested trial in folds, forward tests, final training, holdout and stress
  retains the same version-2 schema and Runtime artifact ID.
- Final training is frozen before holdout/stress execution; no-training
  selection skips dependent stages but retains their input periods and Runtime.
- A replay divergence in the first training stage blocks forward, later folds,
  holdout and stress without exposing those inputs to the executor.
- Complete transfer retains all Runtime/input/stage closures and supports exact
  pinned replay in an independent store after source deletion.
- Version-1 walk-forward tests continue to pass unchanged.
