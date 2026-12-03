# F05.05 — Retained walk-forward validation

The opt-in `apexes_optimize::walk_forward` module composes the F05.04
constrained search with chronological out-of-sample replay. It is an
offline qualification increment, not a promotion mechanism.

## Precommit the experiment

Construct a `ValidationPlan` containing a search template, ordered folds,
final training period, exclusive final holdout, stress scenarios, an
embargo in milliseconds and explicit acceptance thresholds. The template
must bind the final training data. Every period names independently retained
observation-ordered dataset bytes and half-open timestamps. Reject mixed
windows, crossing bars, nonmonotonic observations, overlapping forward
windows, invalid embargo boundaries and an excessive evaluation budget
before invoking the adapter. Training may roll or expand; an earlier
forward period may subsequently become training data.

The plan requires at least one cost and one regime stress. Cost stress
reuses exactly the holdout events with a distinct fixed configuration,
nondecreasing fees and latency, and a strict increase in at least one.
Regime stress uses separate chronologically ordered periods after the
holdout. The adapter must preserve every non-cost setting in a cost
scenario and construct fresh strategy, capital, risk and engine state.
Configuration bytes and replay evidence are retained, but the generic
adapter cannot prove equivalence of arbitrary opaque configuration
semantics or independence of data collection.

## Execute without retuning on validation evidence

1. Retain the immutable plan.
2. For each fold search only its training window. Select from the feasible
   Pareto frontier by highest net P&L, then smallest drawdown, turnover
   and canonical grid index. Evaluate exactly that candidate on the
   forward period, with fresh state and baseline costs.
3. Search only the declared final training period and persist a frozen
   selection receipt binding the plan and the selected training receipt.
4. Evaluate that single candidate on the final holdout and on every
   precommitted stress case. No post-holdout parameter search is performed.
5. Accept only if every forward, holdout and stress case satisfies the
   pinned minimum net P&L, maximum drawdown/turnover and minimum trade
   count. Missing feasible candidates are explicitly not evaluated and
   reject the aggregate. A refused or constraint-failing case rejects it
   without selecting a replacement candidate.

Use `ValidationReceipt::load` to verify the aggregate, nested search
receipts, fixed selection, case assumptions, and verdicts. Use
`ValidationReceipt::verify` to rerun the full plan and compare the exact
aggregate identity. Retain the complete artifact store including all
nested reports and the frozen-selection artifact.

## Qualification boundary

The synthetic Drift tests in `constrained_search.rs` exercise two rolling
folds, final holdout, higher-cost replay and a separate regime, exact
replay, non-feasible training, invalid splits/budgets/costs, and forged
aggregate refusal. Run:

```sh
cargo test --locked -p apexes-optimize --test constrained_search
```

The executor is a trusted offline adapter, not a sandbox. It must not
access holdout data during training or retain cross-trial state, and
operators must independently pin genuine unseen datasets, regimes,
configuration, and runtime before tuning. Synthetic acceptance does not
demonstrate historical profitability, source completeness or live
readiness. Real historical walk-forward and independently selected final
holdout qualification remain open. Changing a plan after seeing a holdout
requires a new, genuinely unseen holdout, not reusing the prior one.

## Independent read-only reproduction

`SearchReceipt::replay_check(store, result_id, execute)` validates the complete
selected search closure before running the executor, then compares each fresh
trial's exact retained outcome bytes. The returned evidence includes the search
and plan identities, canonical trial indices, parameter sets, retained result
identities and per-trial match flags. Refused and infeasible trials are checked
as well as feasible trials. `SearchReceipt::verify` requires all trials to match;
neither method publishes new artifacts or changes the selected search result.
The caller remains responsible for using the pinned offline executor without
external side effects.

`SearchReceipt::copy_to(source, result_id, destination)` validates the source
closure, transfers the fixed configuration, training dataset, strategy,
hypothesis, search plan and every trial closure, and publishes the aggregate
last. Destination readback checks the complete closure. Identical imports are
idempotent; failure may leave reusable artifacts, not an atomic rollback.
The expected aggregate identity must be retained independently of the candidate
store. No unrelated artifacts or holdout data are transferred by this method.

`ValidationReceipt::verify` now reproduces the retained training searches and
frozen forward/holdout/stress cases in their original execution order without
publishing results. A training mismatch stops reproduction before its associated
forward observations or any subsequent holdout observations reach the executor.
This is a reproduction check, not a second optimization or a new promotion
verdict. The caller-supplied executor and synthetic fixture inputs remain
explicit trust limitations.

2026-12-03: all 27 optimization tests passed, including independent transfer
and replay, mismatch localization, unchanged artifact inventories, and
training-divergence refusal before forward evaluation. Strict all-target Clippy
and formatting passed. No independent market-source validation is claimed.
