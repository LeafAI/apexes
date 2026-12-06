# Explicit reduce-only order contract (#825)

The native OrderIntent and durable Order models now carry a reduce_only
flag. Legacy constructors explicitly default false; historical JSON
without the flag still decodes as false and false is omitted in serialized
orders to retain existing identity bytes. The flag is not inferred merely
from a sell or the current local position.

Scope: Binance USDT perpetual, direct fixed-route market or limit order,
positive exact quantity, positive limit price where required, no trigger
orders or hedge-side flag. Normal native OMS admission requires an
opposing signed position, matching observed margin terms and sufficient
owned closing quantity, no other working order for that instrument, no
Spot-managed inventory or parent/child routing, and a gateway explicitly
supporting exchange-enforced reduction. The halt flatten path already
reads exchange positions and now requires explicit protection for
perpetual closes. Unsupported paths refuse rather than silently open.

OMS migration 5 adds the boolean to orders and pre-trade risk-refusal
evidence with a false default. Baseline migrations remain immutable.
The database refuses an invalid protective order shape and the upsert
cannot change the persisted flag. Row recovery and execution report
serialization retain protection. Push and bulk-order observations lack
the full identity, so reducing orders require an independent client-ID
lookup before updates are accepted.

The Binance wire path emits reduceOnly=true and positionSide=BOTH.
It never changes leverage or margin mode while reducing and never
rounds the requested quantity or limit price. Successful submit,
cancel and order lookup must confirm the original client ID, exchange
ID (when known), symbol, side, order type, quantity, price, one-way
position side and reduce-only flag; a malformed successful mutation
response is uncertain, not permission to resubmit. Existing Spot
and legacy non-reducing order requests retain their wire shape.

The shared strategy loop, simulated matching and EMS reduction are not
yet qualified and refuse reduce-only. Drift continues to refuse a true
reduce-only request, rather than making it an opening intent. This is a
native OMS/gateway and protective flatten milestone, not permission to
start an exchange-connected Futures strategy. Actual demo account
ownership, user-stream recovery and operator/engine integration remain
required. No real exchange order was submitted in development.

Tests cover native closing admission, durable row/JSON compatibility,
immutable persisted flags, unprotected flatten refusal, wire flags,
absence of leverage/margin mutations, invalid scope before HTTP,
malformed acknowledgments and cancel/query protection. Database and
workspace CI must pass before merge.
