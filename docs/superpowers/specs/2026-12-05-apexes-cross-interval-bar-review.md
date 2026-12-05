# F03.03 — Selected cross-interval bar reconciliation

Part of #248. The existing selected bar/trade reviewer reconstructs
one bar interval from retained trades. The new opt-in cross-interval
review compares coarse bars with complete sets of retained finer bars
in the same sealed observation dataset. It requires no trade stream,
new collection request, or execution replay.

## Selected inputs

```sh
review-bars --cross-interval manifest.json "$MANIFEST_DIGEST" \
  events.json coverage.json "$COVERAGE_SHA256" scope.json
```

Use the existing independently selected manifest digest (the manifest's
defined canonical commitment, not a hash of arbitrary file formatting),
the independently selected raw coverage SHA-256, and the original
normalized observation-ordered events. The scope contains venue,
symbol, fine and coarse intervals, for example:

```json
{"venue":"Binance","symbol":"BTCUSDT","fine":"OneMinute","coarse":"FiveMinutes"}
```

Both interval-specific receipt scopes are mandatory. The manifest
and every source receipt must reconcile with the original ordered
dataset before aggregation. A selected scope with equal or inverted
intervals or a nonintegral interval ratio is refused. The ordinary
six-argument bar/trade CLI and its report are unchanged.

## Reconciliation

Require exact UTC-grid boundaries and valid OHLCV on both selected
intervals. Group finer bars by the containing coarse UTC interval,
using half-open intervals. Finer bar open times are unique and
aligned; the expected count is coarse seconds divided by fine
seconds. An equal count therefore establishes all expected fine
slots in that observed bucket. Sort the constituents by open time.
Reconstruct open from the first constituent, close from the last,
high and low from extrema and volume by the existing exact decimal
sum. Overflow or any required rounding refuses the review.

Compare only complete constituent sets against recorded coarse bars.
Classify all observed buckets into six disjoint categories: matched,
mismatched, complete fine only, partial fine only, partial fine with
coarse, and coarse only. A partial set is not a reconstructed coarse
bar and does not establish a value mismatch. Missing constituent slots
are counted, never filled with synthetic zero-volume bars. Report
first and last retained constituent open times, and differing fields
for actual value mismatches. A zero-volume recorded bar is still an
observation, not a missing bar.

No buckets absent on both sides are inferred. A positive agreement
requires at least one observed bucket and every observed bucket to
have a complete fine set and matching coarse bar. A negative but
internally valid result remains a successful diagnostic command.
Report examples are chronologically ordered and bounded to the
existing 128-example limit; full counts and omitted count remain
available. The existing event, receipt and bucket budgets apply.
Constituents are borrowed rather than cloned, and no dense time
grid or missing-slot array is allocated.

## Limitations and validation

This compares retained normalized values on fixed UTC grids. It
does not infer trading sessions, venue bar construction policy,
upstream completeness, independent provenance or deployment
authorization. Even agreement on every observed bucket cannot prove
that all upstream bars were retained. Genuine collection and
independent reference coverage are still required for #248.

Run the three targeted integration suites:

```sh
cargo test --locked -p apexes-backtest --test cross_interval_bar_review \
  --test bar_trade_review --test interval_bar_coverage
```

The ten new tests cover exact rollup, all six bucket categories,
missing interior slots, empty receipt scopes, invalid boundaries and
values, interval and receipt refusal, manifest/replay binding, zero
volume and exact capacity, bounded examples and CLI compatibility.
