# F05.04 — Selected training-grid axis feasibility profile

Refs #259. The retained constrained search already verifies individual
training trials and their global feasible Pareto front. The local
sensitivity review inspects immediate one-axis neighbors of a selected
trial. This separate view groups the entire verified grid by one
explicitly selected parameter axis so a researcher can inspect the
coverage and binding constraints at each tested level.

## Selection and integrity

Call the read-only constrained::profile_selected_axis API with a
ResearchStore, an independently selected retained search result ID and
an exact declared axis name. It first uses SearchReceipt::load to
verify the complete retained training closure, including refused and
infeasible trials, fixed configuration, dataset window, execution
assumptions, report-derived metrics and retained Pareto front.
Both legacy runtime labels and pinned runtime artifacts are supported;
the receipt explicitly distinguishes them.

The result is ordered by normalized numeric parameter values, independent
of the original axis declaration order. Every canonical trial contributes
exactly once to the overall summary and to its selected axis level.
Each level has the same number of planned combinations because the
verified search is a complete Cartesian grid. The existing 4,096 trial
and 32 axis bounds apply. No new search, interpolation, sampling,
constraint adjustment or data extraction outside the retained training
closure is performed.

## Summary contract

Refused trials have no evaluated metrics and are counted separately.
Evaluated trials are feasible exactly when the existing inclusive
maximum drawdown, maximum turnover and minimum trade count constraints
are satisfied. Each infeasible trial contributes to exactly one of
seven exclusive violation combinations. Constraints are not softened
or inferred from metric extrema. Counts of refused, infeasible and
feasible trials sum to the planned trials at each level and overall.
The seven violation counts sum to infeasible trials.

The profile includes independent minima and maxima for P&L, drawdown,
turnover and trade count in two groups: all evaluated and feasible only.
No arithmetic aggregation, synthetic joint objective vector or
implicit zero filling is used. A group without applicable observations
has no metric ranges. The count of Pareto members refers to membership
in the complete retained grid's original feasible Pareto front, not a
new conditional front, score or ranking within the level. Equal
objective vectors remain distinct trials.

The result binds the selected search and plan IDs, selected axis,
existing constraints, runtime mode, group size and ordered level
summaries. The profile does not identify an optimum, certify
robustness, use holdout data, re-execute strategies or authorize
promotion/deployment. Correlated parameter interactions and sample
selection bias remain possible; conditional counts do not establish
causal effects of a parameter.

## Verification

```sh
cargo test --locked -p apexes-optimize --lib constrained::profile
cargo test --locked -p apexes-optimize --test constrained_search
```

Six new unit tests cover all exclusive violations, inclusive bounds,
refusals, sorted conditional levels, global Pareto membership,
independent extrema including Decimal extremes, invalid inputs,
and 4,096 retained levels. Existing real interpreter search
integration tests additionally verify both runtime modes, exact
trial correspondence, deterministic read-only inspection, and
refusal when a retained trial is removed.

Issue #259 remains in progress. No live strategy or execution
qualification is established by this offline projection.
