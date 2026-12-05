# Selected interval bar/trade reconciliation (F03.03, #248)

The read-only `review-bars` command compares recorded bars with OHLCV
reconstructed from retained normalized trades. It is a diagnostic for a
specific selected venue, symbol and bar interval, not a new bar producer,
a trading gate or an assertion that upstream coverage is complete.

## Selection and admission

Use an observation-ordered schema-2 dataset manifest in the existing
canonical selected-manifest encoding, with its independently selected
domain-separated digest. Select the original source coverage JSON with
its independently retained raw SHA-256 digest. The coverage must be
schema 2 with both the selected trade stream and explicit bar-interval
stream present. The existing manifest and receipt verifier reconciles
all streams and collection windows against the normalized event array
before the new diagnostic processes the selected market.

The scope is an explicit JSON object (e.g.
`{"venue":"Binance","symbol":"BTCUSDT","interval":"OneMinute"}`).

```sh
cargo build --locked -p apexes-backtest --bin review-bars
target/debug/review-bars selected-manifest.json "$MANIFEST_DIGEST" \
    events.json coverage.json "$COVERAGE_SHA256" scope.json > bar-review.json
```

The manifest digest follows the selected-manifest contract, **not**
plain sha256sum; the coverage digest is plain SHA-256. Select both from
a trusted independent record, not by simply self-hashing suspect
replacement files. The event input is verified as normalized events
against the manifest, not raw original JSON bytes. The CLI reads regular
files with byte limits (32 MiB manifest and coverage each, 128 MiB
events and 4 KiB scope); it is not an adversarial filesystem pin or
a simultaneous snapshot of the files. The library accepts at most
500,000 total events and 100,000 populated comparison buckets.

## Reconstruction and results

Each trade is assigned by its source timestamp to a fixed, epoch-aligned
UTC interval using half-open boundaries. A trade exactly at a prior
bar's close belongs to the next bucket. Only the selected listing
venue/symbol/interval is compared. No market-session schedule or special
exchange alignment is inferred. All selected bars require the exact
scheduled duration, whole-second grid alignment, positive consistent
OHLC and nonnegative volume. Selected trades require positive prices
and quantities and no leap-second representation. Invalid or duplicate
selected bars are refused. Equal trade timestamps retain sealed input
order for open and close; no sorting by trade ID, inferred eligibility,
synthetic empty bars, gap filling or deduplication occurs.

Volume uses checked aligned integer decimal coefficients and removes
trailing zeros before conversion. Inputs whose exact sum cannot be
represented, or whose intermediate coefficient exceeds the arithmetic
budget, are refused rather than silently rounded.

The report accounts for retained trades, recorded bars, trade buckets,
matched and mismatched pairs and both types of one-sided buckets.
The first 128 differences in chronological order include recorded and
reconstructed OHLCV where available and exact differing field names.
Other differences are counted, not emitted. Empty-on-both-side buckets
are never synthesized or counted. An empty selection is not a positive
agreement. The positive agreement flag requires at least one matched
bucket and no mismatch or one-sided bucket.

A diagnostic difference is not a process failure; read the report.
Malformed/unverified inputs produce a nonzero exit with redacted error
and no success output. The report does not establish trade eligibility,
correctness of auction/session rules, raw-wire fidelity, independence
of source provenance, actual observation completeness or authorization.
Differences may arise from partial retained trades or provider-specific
bar construction. Actual independent reference coverage remains open.

## Regression checks

```sh
cargo test --locked -p apexes-backtest --test bar_trade_review
cargo test --locked -p apexes-backtest --test interval_bar_coverage
```

Synthetic tests cover exact OHLCV, half-open boundaries, equal-time
order, one-sided buckets, malformed bars/trades, exact overflow refusal,
selected manifest/receipt mismatch, independent scope/interval isolation,
bounded examples and CLI refusal. Issue #248 remains in progress.
