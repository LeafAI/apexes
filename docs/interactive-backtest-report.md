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

Walk-forward results have a separate receipt viewer and are also selectable
from the operator shell's **Backtest reports** tab (via the **Walk-forward
validation** kind selector, using the same bounded read-only background worker):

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
This is research evidence only, not a promotion decision. The standalone
walk-forward viewer renders inside `theme::page` with vertical scrolling and
formats trial metrics with `number_format`.

2026-12-07: the headless large-comparison smoke test measured 94 ms for five
render frames with two synthetic reports of 12,000 equity samples and 12,000
fills each (24,000 samples and 24,000 fills across the comparison). This
measurement is a renderer smoke baseline, not a production SLA or a substitute
for profiling at the 100,000-sample/fill safety limits. Manual visual review
against a retained real historical run remains outstanding because no
suitable real historical research result was available in this runner session.

### Full retained benchmark inspection

The benchmark section keeps primary and comparison result receipts separate.
Each expanded detail panel identifies its exact result ID and admitted
producer schema. Legacy outputs are admitted only when both producer and
schema-version fields are absent. An explicit compatibility marker, partial
version pair, null or unsupported producer/version is refused; it cannot
masquerade as a historical unversioned report.

The single-instrument view distinguishes the cash-funded Spot reference
from the synthetic fixed-unit leveraged reference. It retains the configured
symbol, reference-age budget, exact observed horizon and final reference
timestamp, start/end prices, initial/final strategy equity and every retained
return/excess value. The leveraged variant also shows the configured leverage,
entry/exit/holding cost assumptions in basis points, fixed units, opening and
closing notional, gross reference P&L, each synthetic cost, final benchmark
equity and unleveraged price return. No synthetic holding charge is labelled
as observed funding.

The portfolio view retains the configured quote currency, age budget,
allocation weights, cash weight/capital, initial and final strategy and
reference equity and all retained portfolio/cash/excess returns. Allocation
and per-instrument observations are independently paged, 16 records per page.
Each instrument can be expanded to inspect its venue, weight, capital,
reference timestamps and prices, contribution and final holding value.
Primary and comparison pagination are independent and keep source ordering.
Unavailable evidence retains the configured policy and reason; absence or
unavailability never becomes a zero return.

Rates, weights and contributions are displayed in their exact fractional
units (0.1 = 10%), not rounded percentages. Only the displayed reference age
is derived from the two retained timestamps. These panels do not validate
market-source completeness, recompute benchmark methodology, compare across
quote currencies or authorize promotion. The previously established immutable
receipt closure remains the admission boundary. Unit tests cover full field
projection, exact decimal display and bounded paging over 100,000 rows.
Physical display review of a real historical report remains outstanding.

### Frame-cost and capacity qualification

The trade activity and density plots previously rebuilt their bounded
projections on every rendered frame, including frames that only moved
the sample inspector or changed a fill page. The viewer now retains one
activity projection per immutable receipt, keyed by its exact result ID,
inclusive sample range, symbol substring and selected side. A changed key
rebuilds only that receipt's projection; an invalid range discards the old
projection rather than returning stale results. No unbounded history of
filter results is retained. Projection construction no longer allocates
a temporary vector proportional to the number of selected fills: it
counts only up to the bucket ceiling, then streams the filtered rows into
the same exact bucket calculation. Equal-time and zero-fill semantics,
inclusive windows and bounded chart point counts are unchanged.

The primary and comparison exact fill selections also use separate
single-entry caches. Switching between receipts with unchanged filter
values no longer redoes the complete per-symbol fee attribution and
breakdown. Changing filters invalidates the corresponding entry. Cached
rows, native fee groups and Decimal totals remain tied to the immutable
report identity; nothing in the retained receipts is modified. Shared
symbol and side controls now precede the activity charts, so one edit
affects both activity plots and the exact fill table in the same frame.
The fill table's optional UTC window remains independent of the plot
window.

The ordinary unit suite uses independently retained receipt identities
and checks exact-key cache reuse, all invalidation dimensions, separate
comparison counts, empty filters, invalid ranges and exact fill/fee
selection parity. Run the opt-in capacity test on the intended host:

```sh
cargo test --locked -p apexes-ui --test backtest_report \
  retained_report_independent_capacity_limits -- --ignored --exact --nocapture
```

It retains and loads two aligned synthetic reports for each case:
100,000 equity samples with 20,000 fills per result, and independently
40,000 fills with four equity samples per result. Both cases obey the
16 MiB per-output admission cap and the research store’s distinct 64 MiB
encoded-artifact cap. A 100,000-fill compact payload fits the viewer byte
limit but was refused by the upstream encoded-artifact cap on the runner;
we do not weaken that cap or claim full retained 100,000-fill qualification. It checks exact count reconciliation and
filtered-fill parity before measuring initial app/frame cost and twenty
unchanged frames. Measurements include headless layout and rendering
preparation, not physical-display presentation or GPU latency. The
retention/load cost is reported separately; no machine-dependent
latency threshold is used as a correctness assertion. This qualification
uses synthetic research receipts, not a historical performance claim.

2026-12-08 runner-racknerd, unoptimized test build, private temporary
directory on the root filesystem (milliseconds, one observed run):

| Per-result samples | Per-result fills | Retained output bytes | Pair retention | Pair load | App initialization + first frame | 20 warm frames |
|---:|---:|---:|---:|---:|---:|---:|
| 100,000 | 20,000 | 6,060,190 | 22,967 | 20,429 | 225 | 160 |
| 4 | 40,000 | 5,020,332 | 19,990 | 17,680 | 191 | 174 |

The temporary filesystem initially ran out of space; use a dedicated
temporary directory with sufficient storage for the encoded research
artifacts. The measured retention and admission cost remains substantial
and is distinct from repeated frame cost. Physical display, real
historical receipts and the full retained fill ceiling remain unqualified.

2026-12-09 runner-macos, unoptimized test build, one unmeasured warm-up
and three profiled loads per receipt. Values below are p50 / maximum of
three sequential samples in milliseconds (the maximum is also the nearest-rank
p95 for this three-sample set). The test emits exact raw nanosecond samples for
reproducibility; these measurements are local observations, not a cold-cache
benchmark or production SLA.

| Scenario / receipt | Output bytes | Receipt verification p50 / max | Output decode p50 / max | Validation + projection p50 / max | Total load p50 / max |
|---|---:|---:|---:|---:|---:|
| 100k samples + 20k fills / primary | 6,060,190 | 2,669.1 / 2,670.4 | 251.7 / 252.2 | 17.1 / 17.2 | 2,938.0 / 2,939.7 |
| 100k samples + 20k fills / comparison | 6,060,190 | 2,671.3 / 2,676.2 | 251.3 / 252.2 | 17.1 / 17.1 | 2,939.8 / 2,943.9 |
| 4 samples + 40k fills / primary | 5,020,332 | 2,352.6 / 2,363.3 | 136.3 / 138.0 | 2.2 / 2.3 | 2,491.1 / 2,503.7 |
| 4 samples + 40k fills / comparison | 5,020,332 | 2,359.4 / 2,373.9 | 135.6 / 139.9 | 2.2 / 2.4 | 2,497.2 / 2,516.2 |

For the same run, both aligned reports together took 96ms to initialize and
render the first headless frame plus 51ms for twenty unchanged frames in the
100k-sample case; the 40k-fill case took 68ms and 43ms respectively. Switching
the displayed receipt to comparison fills took 13.042ms / 11.178ms and enabling
the inclusive equity-sample-window filter took 12.960ms / 11.246ms for the two
cases. Pair retention was 6,953ms / 6,148ms and the subsequent ordinary pair
load was 5,915ms / 4,974ms. Receipt verification dominates both load cases;
these numbers include full result and typed-input artifact verification and do
not justify bypassing immutable evidence checks. The synthetic fixtures stay
under the 16 MiB output cap and do not qualify real historical data, physical
display presentation, release-build latency, or the upstream 100k-fill
encoded-artifact ceiling.

The [selected-period exact summary](superpowers/specs/2026-12-08-apexes-exact-report-period.md)
computes local return, local running-peak drawdown and extrema from the
full inclusive plot-range samples, not chart reductions. It also counts
all fills at the inclusive UTC boundaries and links exact indices to the
sample inspector. Separate primary/comparison caches retain only one
selected range per receipt.

The operator workspace uses a [bounded report-only verification worker](superpowers/specs/2026-12-08-apexes-report-request-fence.md).
Changing the selection or discarding a pending report invalidates its
display request; a previous completion cannot reappear as the new result.
A failed reload does not leave earlier evidence visible. Discarding a
pending load does not interrupt filesystem verification; the single
worker slot remains occupied until the completion is consumed.

## Profiling exact receipt verification and report loading

A selected retained result can be profiled without generating a new report or
running a strategy:

```sh
cargo run --locked -p apexes-ui --bin apexes-report-profile -- \\
  --store /path/to/research-artifacts \\
  --result <64-character-result-id> \\
  --warmup-loads 1 --samples 7
```

The command opens an existing store (it does not create one) and measures the
exact selected result repeatedly. An optional `--compare` profiles a second
distinct exact result and applies the same dataset/runtime/seed/timestamp
compatibility guard used by the interactive viewer. It emits JSON with the raw
per-load samples and nearest-rank minimum, p50, p95 and maximum timings for
each receipt. `receipt_verification`
includes reading, hashing and validating the result artifact and all typed
experiment input artifacts. `output_decode` measures decoding the retained
backtest output JSON. `validation_projection` includes producer/schema
admission, series bounds and chronology checks, and the derived equity-return
and drawdown arrays. Store-open time and exact output/sample/fill counts are
reported separately.

Warmups are bounded to 0–10 and measured loads to 1–100 per receipt. Each result
ID must be an exact lowercase SHA-256 digest, and primary/comparison IDs must be
distinct. Every sample must have identical decoded output size, equity-sample
count and fill-row count; a shape change aborts the profile. The command is
read-only: it does not publish artifacts, rewrite
receipts, execute the experiment, or connect to an exchange. Its timings cover
the `ReportModel` load path, not the GUI worker queue, headless frame rendering
or physical display. Sequential samples have uncontrolled OS/filesystem cache
state; the first measured sample is not guaranteed to be a cold-disk read.
These local observations are diagnostic evidence, not a production SLA.
