# Live Spot fee context

The live strategy context can expose a read-only Binance Spot account commission
observation. It is deliberately separate from the frozen simulated fee schedule
used by backtests and paper trading.

## Source and refresh

`OrderManagerExecutor` refreshes configured Binance Spot symbols through the
execution gateway's authenticated, signed
`GET /api/v3/account/commission?symbol=...` observation method. Refreshes run in
a background task every 60 seconds, outside the OMS mutex, with at most four
concurrent requests, a five-second per-request timeout, and a 32-symbol bound.
A gateway that does not implement the read-only fee source reports unavailable;
it must not synthesize a zero fee.

The returned schedule uses the maximum buy/sell commission for each role:
maker and taker. The strategy's `estimate_fee` function uses those undiscounted
worst-case rates. This is conservative and avoids assuming a maker fill or a
third-asset discount before an order is submitted.

## Context fields

- `source`: `live_binance_account_commission` for a live observation;
  `frozen_simulated_fees` for a session-frozen model.
- `observed_at`: local UTC time after the authenticated exchange response was
  parsed. A live observation is exposed only when it precedes the callback's
  decision time and is no more than five minutes old.
- `maker_fee_bps` / `taker_fee_bps`: undiscounted worst-case role rates across
  buy and sell sides.
- `fee_estimate_basis`: explicitly identifies the conservative rate basis.
- `discount_asset`, `discounted_maker_fee_bps`, and
  `discounted_taker_fee_bps`: informational account/symbol discount evidence.
  `discount_balance_verified` is always `false` here; the context does not
  prove that the account has spendable discount-token balance or that a future
  order will pay fees in that asset.
- `funding_rate_bps`: remains unavailable for this live Spot source. Frozen
  simulated funding assumptions are never attached to a live fee observation.

If the source is unsupported, refresh fails, the observation is future-dated,
or it exceeds the five-minute freshness budget, `costs` is `null`. Unknown is
not represented as zero.

## Limits

This is a current account/symbol fee observation, not historical fee provenance
or a signed source archive. It does not authenticate the exchange's publication
time, guarantee a future fee tier, verify discount-token balance, estimate
full-depth market impact, or qualify a production account. The context only
supports Binance Spot; other venues and perpetual instruments remain
unavailable unless they provide their own validated source. F04.03 remains
In Progress pending broader live-service, depth, slippage/funding, and
historical-rule qualification.

## Verification

- Wiremock tests verify the signed account-commission route, side-specific
  parsing, conservative worst-case role rates, discount metadata, and refusal
  for non-Spot instruments.
- Strategy tests verify source labeling, timestamp ordering, five-minute
  freshness, scope restrictions, and explicit unavailable discount balance.
- Live adapter tests verify that only configured gateway evidence enters the
  cache and an unsupported source remains unavailable. Those adapter tests use
  the isolated PostgreSQL service provided by CI.
