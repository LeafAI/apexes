# Indicative next funding callback context (F04.03 / #253)

The native `NextFundingContext::for_event(event, context)` and Drift
`ctx.next_funding` expose a hypothetical next-boundary payment, based on
the current mark-price event with its complete retained Binance USD-M
funding observation. This does not change the ledger, settlement policy,
risk gates, launch scope, or trading authority. It is not the existing
historical final settlement observation or the fixed simulated funding rate.

## Admission

The callback must resolve a unique explicitly configured Binance linear
perpetual, with unit multiplier, nonempty base and explicit USDT/USDC quote
asset matching the native symbol. Only a MarkPrice callback can admit the
context: no forward fill into trades, ticks, timers or other symbols.
The exchange event timestamp must be at or before local receipt time;
receipt must be at or before the actual callback decision timestamp.
Event age is at most five seconds, inclusive. The next funding boundary
must still be in the future. An event-time replay that has not yet reached
the retained receipt time deliberately receives null rather than lookahead.

The retained combined stream payload (maximum 4096 bytes) must have the
expected stream and event type, exact symbol, mark, indicative rate, event
timestamp, funding boundary and byte SHA-256. Typed decoding refuses duplicate
relevant fields. Missing, malformed, ambiguous, future, stale or inconsistent
observations are unavailable, not a zero rate. The rate range is [-1,1]
in fractional units, mark must be positive, and funding boundary has
whole-second precision. The raw digest is a local byte commitment, not
venue authentication or evidence of a complete feed.

## Estimates

Call `ctx.next_funding.estimate_payment(signed_base_quantity)`.
For the hypothetical unchanged mark and indicative rate:

    quote payment = signed base quantity * observed mark * indicative rate

A positive value is paid, a negative value received. Positive quantity
means long; negative quantity means short. No leverage or margin scaling
is applied. A known zero rate returns zero for a valid nonzero quantity.
Invalid argument shape returns undefined; missing inputs, zero quantity,
overflow or erased positive/negative arithmetic return null. Native
arithmetic uses checked Decimal operations; Drift follows existing numeric
conversion conventions.

The object includes source and source ID, symbol, venue, quote currency,
event/receipt/decision timestamps, next boundary, mark, fractional rate,
basis points and payload digest. It is a detached read-only callback view,
not a guaranteed future rate, actual funding movement, risk reservation,
settlement price or advice to open a position. The exchange can change
the rate, price and boundary after observation. Real-service qualification
and external funding provenance remain outstanding.

## Verification

`cargo test --locked -p apexes-strategy --lib` covers exact wire binding,
causality, freshness boundaries, signed and zero rates, invalid products,
overflow, missing/duplicate payload fields and Drift invocation/null semantics.
