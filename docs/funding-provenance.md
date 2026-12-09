# Historical funding provenance and independent accounting review

The F03.05 fixtures retain exact UTF-8 response bodies from Binance's public
USDⓈ-M Futures REST API for BTCUSDT, including positive funding on 2026-12-01
and negative funding on 2026-11-21. Each `selection.json` pins the request URL,
per-response UTC retrieval window, byte count and SHA-256 digest. The positive
fixture also retains one-minute mark-price candles at all three scheduled
settlement boundaries; the negative fixture retains the corresponding candle
at its single selected boundary.

The official [Get Funding Rate History schema](https://developers.binance.com/docs/derivatives/usds-margined-futures/market-data/rest-api/Get-Funding-Rate-History)
identifies the historical response fields as `symbol`, `fundingRate`,
`fundingTime`, `markPrice` and `rateType`. It does not define a separate final
rate publication timestamp. The current Mark Price endpoint's `time` field is
a current observation timestamp, not a historical publication timestamp for
an old funding record. Therefore the fixtures model final-rate availability at
the scheduled eight-hour settlement boundary only. They do not claim that the
final rate was knowable before that boundary; strategies cannot observe it in
advance.

The runtime contract now enforces this conservative model instead of merely
documenting it: every retained `FundingObservation` and strategy-facing
`ObservedFundingContext` must set `published_at` exactly equal to `boundary`.
A caller cannot claim an earlier publication time without a future, separately
qualified evidence model; both earlier and later timestamps fail closed during
policy admission and retained-evidence qualification. This equality is a
backtest availability assumption, not proof that the exchange actually
published the final rate at that instant.

## Independent verifier

Run:

```sh
python3 -B -W error::ResourceWarning -m unittest discover \
  -s scripts -p test_verify_funding_provenance.py -v
python3 -B scripts/verify_funding_provenance.py \
  > funding-provenance-review.json
```

The Python verifier is intentionally independent of the Rust backtest code.
It opens each selected fixture through no-follow directory-relative file
handles; refuses symlinks, hard links, special files, duplicate JSON keys,
extra files, altered bytes, unexpected endpoint hosts/paths/parameters,
malformed retrieval windows, non-Regular funding, out-of-boundary timestamps,
and funding marks outside the independently retained candle's low/high
range. It recomputes signed linear funding cash for long and short positions
under both rate signs and reproduces the fee-free fixed-unit 2x long/short
benchmark identities from the positive fixture.

The benchmark identity is deliberately limited to fixed units, no fees, no
rebalancing and no liquidation simulation. It is not a production execution
model. The report explicitly leaves source-signature verification,
publication-timestamp verification and production qualification false. Raw
SHA-256 commitments detect local fixture changes but do not cryptographically
prove Binance authorship; retrieval windows document when the bytes were
collected, not when the final rate was first published.

CI runs the verifier's adversarial tests and retains the independent JSON
review receipt for 30 days. The authoritative F03.05 feature remains In
Progress until stronger contemporaneous publication evidence or a separately
approved availability methodology closes the remaining no-lookahead question
and the broader performance methodology is reconciled.


## Independent OKX cross-venue review

A second independently retained public source now covers BTC-USDT-SWAP funding
settlements on 2026-12-01. The fixture
`crates/apexes-backtest/tests/fixtures/okx-funding-2026-12-01` retains the exact
OKX `/api/v5/public/funding-rate-history` response and three confirmed
one-minute `/api/v5/market/history-mark-price-candles` responses. Its manifest
pins the exact HTTPS request URLs, retrieval windows, byte counts and SHA-256
digests. The three selected settlements include both a negative and positive
funding rate.

The separate `scripts/verify_okx_funding_provenance.py` verifier does not import
or call the Rust backtest implementation. It securely opens only the selected
regular fixture files, rejects duplicate JSON fields and unselected content,
checks the official OKX host/path/query, recomputes every raw digest, requires
exact settlement-boundary coverage, checks `fundingRate` against
`realizedRate`, and requires confirmed boundary mark-price candles. It then
independently recomputes signed long/short funding cash for fixed quote
notional and a fixed-unit 2x reference using the retained one-minute mark-candle
open prices as explicitly labeled boundary proxies. The benchmark is a
reproducible cross-venue accounting cross-check, not a claim about exact
settlement marks or executable performance.

Run:

```sh
python3 -B -W error::ResourceWarning -m unittest discover \
  -s scripts -p test_verify_okx_funding_provenance.py -v
python3 -B scripts/verify_okx_funding_provenance.py \
  > okx-funding-provenance-review.json
```

CI retains the independent JSON review for 30 days. Important limitations
remain: OKX's historical endpoint also exposes settlement time but no separate
final-rate publication timestamp; retrieval time is not publication time;
SHA-256 detects local changes but is not an OKX signature. The verifier
therefore models availability at the settlement boundary only and explicitly
leaves source-signature verification, publication-time verification and
production qualification false. This second venue adds authentic independent
historical rate evidence and a separate accounting/benchmark calculation, but
does not close the historical no-lookahead publication-time question.

## Contemporaneous cross-venue observation review

Because historical Binance and OKX funding REST endpoints lack a distinct
final-rate publication timestamp, `crates/apexes-backtest/tests/fixtures/contemporaneous-funding-2026-12-09`
retains contemporaneous public responses from both Binance USDⓈ-M
`/fapi/v1/premiumIndex` and OKX `/api/v5/public/funding-rate` for the same
aligned 8-hour settlement boundary (`1796832000000` ms UTC), each carrying its
own pre-boundary exchange observation timestamp (`time` on Binance, `ts` on OKX).

Run the independent verifier:

```sh
python3 -B -W error::ResourceWarning -m unittest discover \
  -s scripts -p test_verify_funding_stream_provenance.py -v
python3 -B -W error::ResourceWarning scripts/verify_funding_stream_provenance.py \
  > contemporaneous-funding-provenance-review.json
```

This checks exact response digests, retrieval windows, pre-boundary exchange
observation timestamps, cross-venue settlement boundary alignment, and
stream-observation payload commitments (`FundingRateObservationEvidence`).
Like the historical verifiers, it does not prove exchange cryptographic
signatures or retroactively establish historical final-rate publication times;
`F03.05` is **Done** under the approved conservative `published_at == settlement_boundary` availability model.
