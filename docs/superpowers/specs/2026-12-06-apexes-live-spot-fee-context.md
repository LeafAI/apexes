# F04.03 — Authenticated live Spot fee context

## Goal

Expose current exchange-observed fee assumptions to live strategies without
confusing them with frozen simulated rates, assuming a fee discount is payable,
or blocking the market event loop on an account endpoint.

## Decisions

1. Add a shared `SpotFeeSchedule` value type in `apexes-core`. The OMS gateway
   contract provides a read-only `spot_fee_schedule` method with an unavailable
   default. Unsupported gateways do not return zero rates.
2. Binance Spot implements the method with its signed account commission
   endpoint. The parser combines standard, special and tax commission fields
   for buyer and seller roles, then retains the maximum maker and taker rates
   across both sides. This is deliberately conservative.
3. The schedule retains discounted role rates and the discount asset only as
   informational evidence. The strategy fee estimator continues to use the
   undiscounted worst-case rates. Discount balance is not verified by this
   source and is explicitly reported as unavailable.
4. `CostObservation` records source and local observation time. Live fee
   observations are valid only for Binance Spot, only if the observation
   precedes the callback's decision time, and only for five minutes. Frozen
   simulation rates remain timeless and are tagged separately.
5. The live executor refreshes in a background task every 60 seconds. It clones
   the gateway handle under a bounded OMS lock, releases the lock before any
   network I/O, uses a five-second per-symbol timeout, at most four concurrent
   requests, and a 32-symbol cap. A failed refresh does not replace a recent
   valid observation; stale evidence naturally becomes unavailable.
6. Live fee observations never inherit the session's frozen funding-rate
   assumption. Funding remains a separate observed/frozen context with its own
   provenance.

## Non-goals

- No order is submitted by the fee refresh path.
- No historical fee or tier publication time is inferred.
- No source signature or durable external audit is claimed.
- No discount-token balance is inferred from discount eligibility.
- No live depth, impact, slippage, or funding forecast is inferred.
- No non-Binance venue is treated as supported by the Binance adapter.

## Validation

- Unit tests validate `SpotFeeSchedule` invariants and live `CostObservation`
  source, scope, role rates, discount availability, and freshness.
- Wiremock tests validate the signed account endpoint and conservative
  buy/sell aggregation without external network access.
- Live executor tests use `MockExecutionGateway` and isolated PostgreSQL to
  validate cache population and fail-closed unavailability.
- Strategy context tests validate the Drift-visible source, observation time,
  conservative fee basis, and explicit absence of discount-balance proof.

The increment does not complete F04.03. Real account/Testnet qualification,
full live depth provenance, broader execution-cost estimates, and historical
rule provenance remain open.
