# 9.5 — Interactive retained backtest report

## Launch

```sh
cargo run --locked -p apexes-ui --bin apexes-backtest-report -- \
  --store /path/to/research-artifacts --result <64-character-result-id>
```

Optionally provide `--compare <other-result-id>`. The local standalone
viewer does not run a strategy, connect to an exchange, change registry
pointers, or authorize promotion. The operator supplies the exact immutable
experiment result ID rather than a mutable current-version pointer.

## Evidence and semantics

The loader calls `ResearchStore::inspect_result` to validate the result
artifact and all four typed input artifacts (strategy, dataset, hypothesis,
configuration). The view exposes their retained identities, runtime and
seed. It does not execute the experiment again or independently assert
source coverage, economic accuracy or profitability. A trusted local store
and independently chosen IDs are required.

The supported result shape is the existing BacktestReport economic
projection, including the deterministic report variant that strips random
order and fill IDs. It requires overall performance fields, an equity
curve and chronological trades. Other research outputs, such as scalar
optimization objectives or validation-plan receipts, are refused.
Unknown additional report fields are not visualized; no identities are
invented. Bounds: 16 MiB decoded output, 100,000 equity samples and
100,000 fills, in addition to the research store's own artifact bound.

The viewer supports zoom/pan and hover on equity and drawdown plots,
normalization to the first positive recorded sample, exact decimal
inspection by sample index, and a paginated symbol-filterable fill table
with native fee amounts and explicit fee currency (or unrecorded).
Drawdown is computed over the retained sample sequence as
100 * (equity - running maximum) / running maximum. The reported maximum
drawdown is shown separately as the source value, without assuming
its convention. A nonpositive initial sample, regressing timestamps,
invalid fill quantities/prices or unrepresentable decimal arithmetic
are refused. Equal timestamps preserve input ordering. Negative later
equity is retained, not clipped. Plot coordinates alone use f64;
the sample inspector retains decimal values.

Comparisons require distinct exact result IDs, equal dataset identity,
runtime, seed and the entire sequence of equity timestamps. Strategy
and configuration may differ and are displayed separately. Overlays
always use change from first sample and percentage drawdown, not raw
equity across possibly different denominations. This is descriptive,
not a controlled causal attribution or a performance ranking.
Fills for either selected run can be inspected separately.

## Verification and remaining scope

```sh
cargo test --locked -p apexes-ui --test backtest_report
```

The test suite builds actual immutable research receipts with synthetic
economic outputs, verifies exact drawdown and return values, checks
comparison and invalid input refusal, and drives a headless egui render
of the comparison. Required workspace CI provisions the headless renderer.
This is not a real-data or manual visual qualification. Integration
with the operator launcher, full performance attribution/benchmark and
walk-forward views, producer-specific schema versioning, large-report
render latency and real-run visual review remain open. Feature 9.5
is not marked done.

## Comparative performance and fill attribution

The retained performance table exposes source P&L, Sharpe, Sortino, Calmar,
maximum drawdown, win rate, profit factor, turnover and trade count beside
change from the first recorded equity sample. These are descriptive values,
not cross-currency comparisons or a ranking. Reported trade count remains
separate from the number of executed fill rows.

The fill table supports combined symbol, side and optional inclusive UTC
sample-window filtering for either selected run. Equal-time fills at either
boundary remain included. Unfiltered mode still includes fills outside the
recorded equity interval. Native fee totals are grouped by recorded currency,
preserve signed rebates, and exclude fills with unknown currency while counting
them separately. Overflow makes totals unavailable rather than fabricating a
value. The viewer opens an existing store without creating it.

2026-12-03: all five report integration tests passed, including headless
comparison rendering, exact time boundaries, multiple native fee currencies,
rebates, unknown currency and overflow refusal. Strict Clippy for the report
binary and integration target passed. Manual visual review and large-report
render performance remain outstanding.
