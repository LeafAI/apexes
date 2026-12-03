# Binance USDⓈ-M funding provenance fixture

This fixture retains the exact UTF-8 response bodies fetched from Binance's
public USDⓈ-M Futures REST API on 2026-12-03. `selection.json` is the manifest:
it records per-response UTC retrieval windows, request URLs, settlement date, modeled
availability assumption, byte lengths, and SHA-256 digest of every raw body.
The test checks every digest before parsing any record.

## Source requests

- Funding history: `GET /fapi/v1/fundingRate`, symbol `BTCUSDT`, from
  2026-12-01 00:00:00 UTC through 2026-12-01 23:59:59.999 UTC.
- Independent mark-price observations: `GET /fapi/v1/markPriceKlines`,
  symbol `BTCUSDT`, interval `1m`, with one request beginning at each scheduled
  funding boundary (00:00, 08:00, 16:00 UTC).

The three returned records are all `Regular` funding records. The 16:00
record reports `fundingTime` seven milliseconds after the scheduled boundary;
the corresponding independent mark-price candle opens at the scheduled
boundary. The regression test permits at most 1,000 ms of timestamp jitter,
normalizes to the scheduled eight-hour boundary, and requires each funding
`markPrice` to lie within the independently observed candle's low/high range.
The candle open need not equal the funding-time mark when the API timestamp is
slightly after the boundary.

## Accounting and benchmark cross-checks

For each settlement, the test independently recomputes signed linear funding
cash as `-position_quantity * settlement_mark_price * funding_rate`. A
positive rate therefore debits longs and credits shorts. It checks both
positive and negative position quantities against the implementation's
observed-settlement movement.

It also recomputes a fee-free, fixed-unit 2x long and short reference from the
first and last retained mark prices, including the 08:00 and 16:00 funding
cash flows. Rounded to eight decimal places, final equity is 10,470.01089889
for the long and 9,529.98910111 for the short from 10,000 quote units of
initial capital. This deliberately does not claim executable fills, exchange
fees, constant-leverage rebalancing, maintenance margin, liquidation, or
funding availability before settlement.

## Availability limitation

The historical endpoint exposes `fundingTime`, `fundingRate`, `markPrice`,
and `rateType`, but no separate timestamp for when the final rate became
available to a strategy. The fixture therefore models the final rate as
available at the scheduled settlement boundary, never earlier. This is an
explicit conservative backtest convention, not a claim that Binance published
the final value at precisely that instant. A production replay that needs a
stronger no-lookahead guarantee must obtain a timestamped contemporaneous
funding-rate observation or retain exchange publication/stream evidence.
