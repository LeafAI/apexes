# Live depth crossing cost context (F04.03 / #253)

The new read-only Rust `LiveDepthCostContext::for_event` and Drift
`ctx.live_depth_cost` combine two separately admitted live observations.
This is a Spot-only, unit-multiplier Binance estimate. It does not change
order submission, risk policy, reservation, strategy parameters or exchange
connection behavior.

## Admission and unavailable values

The event must resolve uniquely to a configured Spot instrument; its exact
symbol, venue, base and quote currency must match the fee observation. The
depth book must be valid at the callback decision instant, not future-dated
and at most one second old. The undiscounted authenticated account commission
schedule must be no older than five minutes and not future-dated. Each
boundary is inclusive. A simulated fee schedule, missing input, wrong
product, ambiguous symbol or invalid book yields no context. The existing
simulated crossing context remains independent. No fee-discount balance is
inferred.

The object retains the depth source/integrity, sequence as a decimal string,
both observation timestamps, decision timestamp, symbol, venue, quote
currency and undiscounted taker basis points. Barter-synchronized L2 is
not represented as native range-verified L2.

## Estimation

Call `ctx.live_depth_cost.estimate("buy", quantity)` (or `"sell"`).
The estimate walks the retained ask or bid levels in price priority up
to the requested base quantity. It refuses insufficient retained liquidity,
nonpositive input, overflow and arithmetic that erases an entire positive
notional or cost component. The midpoint is the average of the best bid
and ask. The returned fields are quantity, VWAP, midpoint, quote notional,
midpoint crossing cost, slippage in basis points relative to midpoint
notional, undiscounted taker fee quote equivalent, and their combined
quote equivalent. The fee uses the conservative taker rate across buy/sell.
A known zero fee is different from absent fee evidence.

The estimate is hypothetical and detached at callback time. Actual fee
assets, per-fill fee rounding, latency, other orders, market impact and
subsequent market changes are not modeled. The book cannot reserve liquidity.
Do not treat the combined number as a guaranteed maximum cost or an
admission decision. Decimal calculations use checked arithmetic at the
native library's finite precision; Drift numbers follow existing floating
point conversion conventions. Invalid argument shape or side returns
undefined; an unavailable numeric estimate returns null.

## Verification

Run `cargo test --locked -p apexes-strategy --lib`. Unit coverage includes
buy/sell multi-level quantities, fee rate selection, fractional and boundary
quantities, absent versus zero fees, independent time boundaries,
instrument mismatch, malformed depth, source preservation, arithmetic
refusal and Drift function invocation and null semantics.

Live account and real-service qualification remain open. No live order or
exchange request is introduced by this implementation.
