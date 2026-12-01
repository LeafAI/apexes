# F05.04 — Retained constrained training search

The opt-in `apexes_optimize::constrained` API extends the existing scalar
grid/external-process interfaces without changing either of them, the
strategy registry or live promotion. Use `SearchPlan::run` with a trusted
offline backtest adapter and `SearchReceipt::load` / `verify` for inspection
and exact replay. No external optimizer or randomness is needed.

## Immutable inputs and selection

- A base F05.01 experiment identifies strategy bytes, training dataset,
  hypothesis, fixed execution/risk configuration, runtime build identity
  and seed. Retain the exact observation-ordered JSON `Vec<MarketEvent>`
  as a dataset artifact. The half-open millisecond training window
  rejects every observation outside it, including a bar whose open
  precedes the start or whose close reaches the exclusive cutoff.
  Reject regressions instead of sorting or silently slicing a mixed
  dataset. The evaluator receives only the validated training events;
  it receives no holdout ID or holdout bytes.
- Define named decimal axes and a maximum number of trials (1–4096).
  Reject empty/duplicate axes and over-budget products before allocation.
  Sort axis names and decimal values, preserving deterministic parameter
  enumeration and normalizing equal decimal representations.
- Pin the simulated fee schedule and positive event-time latency.
  The adapter must reconstruct fresh strategy, capital, risk, and engine
  state from the exact configuration on each trial, enable deterministic
  replay identity, and verify an observation-order manifest. An eligible
  report must match the fees, latency and training event manifest, have
  zero time regressions and contain no equity/fill timestamp outside the
  training window.
- Evaluate three objectives from the actual report: maximize total net
  P&L; minimize maximum drawdown (fraction, not percentage); minimize
  turnover. Use a common quote unit and fixed starting capital across
  trials. Apply maximum drawdown, maximum turnover and minimum trade
  count as inclusive constraints before computing the nondominated
  frontier. Preserve objective ties and original grid order. Return
  an empty frontier when no trials are feasible; do not invent a winner.

## Retention and reproducibility

Store the plan before executing trials. Each trial's F05.01 configuration
artifact binds the plan, original configuration and exact parameters.
Each trial result receipt retains the full canonical report or a stable
refusal code, including infeasible and failed trials. Raw evaluator error
strings are not persisted because they can contain transient or sensitive
data. The aggregate receipt names every trial receipt in grid order and
the Pareto indices. Inspection validates all linked input/result identities,
training membership, report metrics and the frontier. Verification reruns
the same plan and compares the aggregate content identity, covering every
trial's exact result. Missing inputs fail closed; a divergent rerun is not
a successful verification. Preserve the entire store (the aggregate's
transitive links extend beyond a single F05.01 result closure).

## Qualification

```sh
cargo test --locked -p apexes-optimize --test constrained_search
```

The synthetic fixture exercises a real retained Drift script with four
threshold candidates, fresh engine state, frozen fees, causal latency,
deterministic matching IDs and an exact observation manifest. It verifies
the repeatable search, failed/infeasible trials, missing evidence refusal,
changed executor, grid bounds, objective ties, holdout and bar-boundary
refusal, and mismatched report assumptions. These are implementation
qualification tests, not a claim that any parameter is profitable.

The trusted adapter is not a sandbox: it must not read external data,
leak holdout information via strategy/configuration/hypothesis, mutate risk
constraints or use future observations during execution. Dataset identity
is not independent upstream completeness evidence. Runtime identity must
pin actual build and dependencies in real research; the test fixture uses
a fixed synthetic identity. Historical and walk-forward evaluation,
independent holdout selection (F05.05), and promotion remain separate.
