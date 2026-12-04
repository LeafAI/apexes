# F05.04 — Retained training grid sensitivity review

Refs #259. The bounded constrained search retains the training-only
experiment closure and reconstructs its metrics, constraints and Pareto
membership during inspection. This read-only API adds a local view of
the already evaluated parameter grid, not another optimizer.

## Selection and interpretation

Call `apexes_optimize::constrained::review_selected_trial(store,
result_id, trial_index)` with an independently selected retained
search result ID and a zero-based canonical trial index. The complete
retained search closure is validated by SearchReceipt::load before
summarizing, including unsuccessful and infeasible trials. Both legacy
and pinned-runtime results are supported; the pinned-runtime flag
describes the retained experiment schema, not verification of the
currently installed executable. No executor is accepted or invoked.

For each axis in sorted name order, the review identifies the
immediate lower and upper candidate values in numeric order, keeping
all other coordinates fixed. Canonical mixed-radix grid indices
identify the exact neighboring retained trials. Missing directions at
boundaries and singleton axes are null, never wrapped or replaced
by more distant feasible points. Nonuniform spacing is preserved.
At most twice the existing 32-axis bound of neighbors is returned.
The original grid's trial bound remains unchanged.

Each neighbor retains its trial index, result ID, value, status
(refused, infeasible or feasible), metrics, and membership in the
verified Pareto front. The axis and metric deltas are neighbor minus
selected; checked Decimal subtraction uses the library's arithmetic
and may be unavailable for overflow. Trade-count differences use a
signed i128. Metrics unavailable for either trial produce no metric
delta. No unit normalization, finite-difference derivative, confidence
interval, smoothing or interpolation is attempted.

Only two feasible evaluated trials receive an objective relation:
neighbor dominates, selected dominates, equal objectives, or trade-off.
The directions are higher net P&L, lower drawdown and lower turnover,
exactly as in the existing grid Pareto comparison. Trade count affects
constraint feasibility, not dominance. A refused or infeasible anchor
can be inspected but receives no objective comparisons. Counts of
neighbor statuses and relations are separate.

## Verification and limits

```sh
cargo test --locked -p apexes-optimize --lib constrained::sensitivity
cargo test --locked -p apexes-optimize --test constrained_search
```

Unit tests cover interior and boundary indexing, asymmetric spacing,
fixed axes, failures, objective ties/trade-offs, checked arithmetic,
invalid selections and a maximum-size grid compared with an independent
coordinate lookup. Existing retained real-interpreter integration
fixtures exercise both runtime schemas, missing artifacts and the
absence of any new execution or publication during review.

This is descriptive local sensitivity on retained training trials.
It cannot certify robustness, continuity between candidates, global
optimality beyond the grid, out-of-sample behavior, independent
data provenance, or execution profitability. No holdout is read or
evaluated, no new winner selected and no promotion or deployment is
authorized. Issue #259 remains in progress.
