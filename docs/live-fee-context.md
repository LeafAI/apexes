# Live Spot and USD-M fee context

The live strategy context can expose a read-only Binance Spot or linear USD-M account commission
observation. It is deliberately separate from the frozen simulated fee schedule
used by backtests and paper trading.

## Source and refresh

`OrderManagerExecutor` refreshes configured Binance Spot and supported
USD-M perpetual symbols through the execution gateway's authenticated, signed
`GET /api/v3/account/commission?symbol=...` or
`GET /fapi/v1/commissionRate?symbol=...` observation method. Refreshes run in
a background task every 60 seconds, outside the OMS mutex, with at most four
concurrent requests, a five-second per-request timeout, and a 32-symbol bound.
A gateway that does not implement the read-only fee source reports unavailable;
it must not synthesize a zero fee.

The Spot schedule uses the maximum buy/sell commission for each role:
maker and taker. The strategy's `estimate_fee` function uses those undiscounted
worst-case rates. This is conservative and avoids assuming a maker fill or a
third-asset discount before an order is submitted.

The USD-M path requires an explicitly configured Binance Crypto perpetual,
unit multiplier, known distinct base and USDT/USDC quote currencies, and
an exact native base-plus-quote symbol. Spot-only gateways, inverse or
dated contracts, malformed/missing/duplicate required rate fields, symbol
mismatch, negative rebates and rates outside [0,1) are refused. Actual
zero is admitted only when the response explicitly reports zero. The
signed Futures GET uses the gateway's already-selected endpoint and
credentials; it never changes leverage, margin, position or orders.
Only maker and taker commission fractions are used. RPI, funding,
discounts, and actual commission-asset settlement are not inferred.
The read is bounded to five seconds, with local receipt time as the
availability boundary, not an exchange publication timestamp.

The shared 32-symbol cap applies to both products together. Ambiguous
symbol selections are not queried or retained, and every cached
observation must match the exact instrument's venue, asset class,
base/quote currency and multiplier. A failed refresh may retain its
prior matching observation only within its existing freshness window.

## Context fields

- `source`: `live_binance_account_commission` for Spot or
  `live_binance_usdm_commission` for USD-M;
  `frozen_simulated_fees` for a session-frozen model.
- `observed_at`: local UTC time after the authenticated exchange response was
  parsed. A live observation is exposed only when it precedes the callback's
  decision time and is no more than five minutes old.
- `maker_fee_bps` / `taker_fee_bps`: undiscounted worst-case role rates across
  buy and sell sides for Spot, account role rates for USD-M.
- `fee_estimate_basis`: `undiscounted_worst_case_roles` for Spot,
  `account_usdm_quote_notional_roles` for USD-M.
- `discount_asset`, `discounted_maker_fee_bps`, and
  `discounted_taker_fee_bps`: informational account/symbol discount evidence.
  `discount_balance_verified` is `false` for a reported Spot discount; the context does not
  prove that the account has spendable discount-token balance or that a future
  order will pay fees in that asset. USD-M discount fields are null.
- `funding_rate_bps`: remains unavailable for both live commission sources. Frozen
  simulated funding assumptions are never attached to a live fee observation.

If there is no supported matching observation, it is future-dated,
or it exceeds the five-minute freshness budget, `costs` is `null`. Unknown is
not represented as zero.

## Limits

This is a current account/symbol fee observation, not historical fee provenance
or a signed source archive. It does not authenticate the exchange's publication
time, guarantee a future fee tier, verify discount-token balance, estimate
full-depth market impact, or qualify a production account. The context only
supports Binance Spot and the explicit linear USD-M subset; other venues,
contracts and unsupported gateways remain unavailable. F04.03 remains
In Progress pending broader live-service, depth, slippage/funding, and
historical-rule qualification.

## Verification

- Wiremock tests verify the signed account-commission route, side-specific
  parsing, conservative worst-case role rates, discount metadata, and refusal
  for non-Spot instruments. USD-M tests cover the distinct signed GET,
  exact role rates, malformed evidence, explicit zero and Spot-only refusal.
- Strategy tests verify source labeling, timestamp ordering, five-minute
  freshness, scope restrictions, and explicit unavailable discount balance.
  USD-M costs cannot be mistaken for simulated crossing assumptions.
- Live adapter tests verify that only configured gateway evidence enters the
  cache and an unsupported source remains unavailable. Those adapter tests use
  the isolated PostgreSQL service provided by CI.

## Bounded live next-funding context

Live sessions using the owned order-manager executor may expose the
most recent validated indicative USD-M funding mark on intervening
callbacks for the exact configured instrument. The original event time,
receipt time, next funding boundary, mark, rate and payload digest are
retained. The callback decision timestamp is updated; age is not
refreshed by a tick, depth update, bar or trade. The original five-second
event-age limit and strictly future settlement boundary remain mandatory.
The Drift next_funding object has retained_live=true on the owned live
cache path; a directly decoded mark callback in simulation has false.
The estimate remains hypothetical, not a final settled payment.

Only explicit unit-multiplier Binance Crypto perpetual instruments with
canonical native USDT/USDC pair identities qualify. The cache admits
at most 32 symbol/venue slots, never evicting fresh evidence to admit an
extra symbol. Invalid, missing-rate, duplicate or reordered marks clear
the snapshot; a newer causal mark is required. A clock regression clears
the affected snapshot. The retained event watermark prevents an old
frame from resurrecting an invalidated estimate within its freshness
window. Unseen non-mark callbacks do not allocate a slot. No durable
cache, replay forward fill, inferred zero, settlement inference,
exchange signature, funding authority or trading authorization is
introduced. Other executors keep their direct mark-only behavior.
Real feed and service qualification remains outstanding.
