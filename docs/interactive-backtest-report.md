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

The operator desktop shell also exposes a **Backtest reports** tab beside the
launcher and open session consoles. It accepts an existing research-store
directory, an exact primary result ID and an optional comparison result ID.
Receipt verification and report decoding run on a dedicated background worker,
separate from supervisor launch/stop work; switching between reports and
session consoles does not close or reset a running session. The shell opens the
store read-only and refuses to create a missing store directory.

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
This is not a real-data or manual visual qualification. Full performance attribution/benchmark and walk-forward views,
producer-specific schema versioning, large-report render latency and real-run
visual review remain open. Feature 9.5 is not marked done.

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

2026-12-05: the operator shell gained a dedicated Backtest reports tab. It
loads exact immutable result IDs on a worker separate from supervisor actions,
refuses missing stores and incompatible comparisons, and embeds the same
headless-tested report view without affecting open session consoles. The
operator workspace, worker refusal paths and embedded headless render are
covered by shell and report-workspace tests.


## Trade activity visualization

The retained report view now includes two direction-aware trade-activity
visualizations for the currently selected equity-sample window. The cumulative
chart shows buy and sell fill counts independently for the primary result and,
when present, the comparison result. A second density chart shows per-bucket
fill counts, with active-bucket and peak-bucket summaries. Both views use fill
rows rather than the report's source trade-count metric. They report activity
only: they do not infer notional, position size, realized P&L, fee conversion
or causal fill-to-equity attribution.

The projection is bounded to 256 time buckets per result, even when a retained
report contains the maximum 100,000 fills. Bucket counts reconcile exactly to
selected buy/sell totals; the peak is the maximum combined per-bucket count.
Fills are assigned to buckets using their recorded UTC timestamps and the
selected inclusive sample window. When the selected window has only one
timestamp, all same-time fills are aggregated at that timestamp rather than
assigned an artificial order. The existing symbol-substring and side filters
also apply to both activity charts and their summaries, with primary and
comparison receipts projected independently. Empty activity remains explicitly zero and does
not imply missing or unrecorded fills. Stress coverage exercises 20,000 fills
and verifies monotonic cumulative counts, bucket-volume reconciliation and
bounded point counts. The existing paginated fill table remains the exact
row-level inspection path; changing the
sample window updates the activity chart and fill filters without modifying
retained evidence.


2026-12-06: the current retained-report branch passes all 19 report integration tests, including large comparison rendering (12,000 samples and fills per report across repeated headless frames), bounded 20,000-fill activity projection, exact fee attribution and comparison guards. Feature 9.5 is now recorded In Progress. Manual visual review against a real retained run, production-scale latency profiling and producer schema evolution remain open; no production-readiness or profitability claim is made.

## Benchmark and walk-forward receipts

The report's **Benchmark evidence** section renders retained single-instrument
Spot/leveraged and portfolio benchmark evidence, including explicit unavailable
reasons, quote currency, method, returns, excess returns, observed horizon and
per-instrument portfolio contributions. It does not turn unavailable evidence
into zero, combine currencies, or imply that distinct benchmark methodologies
are interchangeable.

New `BacktestReport` producers should serialize through
`BacktestReport::versioned_output_value`, which records producer
`apexes-backtest` and schema version `1`. The viewer accepts that exact pair;
unknown producers, unknown versions and partial producer/version metadata are
refused. Payloads with both metadata fields absent are treated as legacy v1
for backwards compatibility. A future incompatible producer must increment
its version and add an explicit viewer decoder before publication.

Walk-forward results have a separate receipt viewer:

```sh
cargo run --locked -p apexes-ui --bin apexes-walk-forward-report -- \\
  --store /path/to/research-artifacts --validation <64-character-result-id>
```

The viewer calls `ValidationReceipt::load` for the exact result ID. This
verifies the retained plan, frozen final selection, every nested constrained
search receipt, and recomputed aggregate verdict before displaying anything.
It then loads each referenced search receipt and displays per-trial net P&L,
drawdown, turnover, trade count and feasibility alongside fold-forward,
holdout and stress verdicts. Not-evaluated and rejected stages remain explicit.
This is research evidence only, not a promotion decision.

2026-12-07: the headless large-comparison smoke test measured 94 ms for five
render frames with two synthetic reports of 12,000 equity samples and 12,000
fills each (24,000 samples and 24,000 fills across the comparison). This
measurement is a renderer smoke baseline, not a production SLA or a substitute
for profiling at the 100,000-sample/fill safety limits. Manual visual review
against a retained real historical run remains outstanding because no
suitable real historical research result was available in this runner session.
