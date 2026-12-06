# Verified demo symbol rules in flat startup (#825)

The read-only Futures demo preflight now obtains public exchangeInfo
from the same fixed demo host as the account inventory. Both startup
samples must agree on the selected contract's rules as well as collateral,
account mode, position/order emptiness and symbol margin configuration.

Admit only an exact, uniquely identified, trading Binance USDT perpetual
with market/limit/GTC support. The initial narrow policy refuses disabled
or missing required filters, duplicate required fields, unknown selected
filters and reported position risk restrictions. The rule inventory
preserves anchored price and limit quantity grids, a distinct market lot
grid, minimum notional, mark-relative percent filter, market-take bound
and maximum open orders. The instrument metadata now comes from actual
exchange rules; it is not the relay's quote-only placeholder metadata.

Use DemoFlatInventory::validate_opening_intent for exact preflight of
an explicit fixed-route opening order. It requires matching startup
leverage/margin terms and a caller-provided fresh demo mark. Limit prices
must be on their anchored grid and satisfy the directional mark band.
Market quantities use the market lot filter and the mark for minimum
notional. The explicit local notional cap (at most 1000 USDT) is limited
further by the observed exchange leverage notional limit. Market-order
notional admission uses a conservative mark/market-take-bound estimate;
a limit order uses the larger of its price and mark. These estimates
are not guaranteed execution or aggregate exposure bounds. No rounding,
conditional orders or reduce-only lifecycle is introduced.

The check is read-only, not a submission authorization or proof that a
caller actually obtained its mark from the qualified product. Account
ownership, fresh account state, current position/risk admission, exact
order lifecycle and authorized external qualification remain required.
The existing Spot engine guard stays intact.

Reference: Binance USD-M Futures public endpoint definitions:
https://developers.binance.com/en/docs/products/derivatives-trading-usds-futures/common-definition
and exchange information in its USD-M market data REST API.

Offline tests cover selected metadata, changed rules, anchored distinct
grids, mark freshness, price bands, minimum and conservative maximum
notional, exact startup term agreement, restricted/unknown filters and
no silent fallback. No authenticated request or order was executed.
