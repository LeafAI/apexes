# Modeled multi-level depth cost (F04.03 / #253)

The strict simulator now exposes a detached estimate of crossing its
remaining depth, not an independent reconstruction or a live quote.
Rust callbacks use `ModeledDepthCostContext::for_event(event, ctx)`;
Drift callbacks use `ctx.modeled_depth_cost.estimate("buy", quantity)`
or `estimate("sell", quantity)`. Missing context or insufficient depth
is null; incorrect argument shape or side is undefined.

Admission requires a unique configured unit-multiplier Spot instrument,
a valid strict depth chain and an explicitly frozen fee schedule. The
callback's separate top-of-book and fee observations must agree with the
selected snapshot. The snapshot carries the exact instrument and decision
clock; stale, future, crossed, empty, one-sided and malformed observations
are refused. Only remaining levels in the same simulator consumption
overlay are materialized. Both sides must fit the 1,000-level cap; larger
books refuse rather than truncate. An explicitly non-Spot update in the
strict chain suppresses the Spot projection until a compatible snapshot.
Legacy unscoped historical rows remain modeled evidence, not proof of
historical product identity or independent feed completeness.

The estimate walks the chosen side best first for the full requested
quantity. It exposes levels_used, quantity, VWAP, midpoint, quote
notional, midpoint crossing cost, slippage in basis points, frozen taker
fee at walked notional, and combined quote cost. Decimal overflow and
positive components erased by rounding refuse. A known zero taker rate
remains zero. Drift numbers use its existing floating-point representation.
The source is `simulated_remaining_depth_and_frozen_taker_fee`; sequence,
book integrity, quote asset, source and decision timestamps and level
counts are included. No authenticated commission or live depth is mixed
into this projection. The existing top-of-book estimate remains unchanged.

This is a hypothetical fully covered immediate walk, not a partial-fill
prediction, an IOC limit or trading-rule check, reservation, queue or
latency model, exchange execution guarantee, or actual fill fee receipt.
The estimator does not consume any liquidity; a later actual simulated
fill or depth delta can change subsequent observations. It cannot validate
real venue performance. The existing matching and order-admission policies
are unchanged.

Verification includes deterministic Rust and Drift arithmetic and refusal
regressions plus execution-adapter tests comparing a multi-level estimate
against an actual simulated market fill, the remaining book, replacement
delta, strict age boundary, product mismatch and sequence-gap refusal.
