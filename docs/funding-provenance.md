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
