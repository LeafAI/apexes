# Pair-scoped Spot capital and callback wallet revalidation

The Spot wallet accessor now requires the callback decision timestamp,
matching the existing USD-M wallet interface. A detached InstrumentContext
can be copied or reused, but that must not extend the wallet request-age
budget or reveal a future receipt. Native event_spot_wallet and Drift
use the same actual event and callback time, refusing mismatched scope.
The cache retains its independent effective wall/monotonic clock.

New native spot_capital and Drift ctx.spot_capital expose base/quote
identity and three independent optional components: local base reservation
row, local quote reservation row and the qualified authenticated Spot
wallet. Local rows require a matching current session ledger balance and
exact reservation/shortfall arithmetic. Missing or invalid rows stay
absent; other assets and non-Spot or ambiguous instruments are excluded.
If all three components are absent the view is unavailable. Known zero and
shortfall remain distinct. Venue free/locked values are never summed into
local spendable balances or used to synthesize local reservation rows.

Existing ctx.capital map/get and ctx.spot_wallet script shape remain
unchanged except for the corrected wallet read-time validity check. Rust
callers of InstrumentContext::spot_wallet must supply the decision time.
Native values remain exact; Drift retains numeric presentation semantics.
No trading, admission, reserve, balance or settlement changes. The new
view is observational only; it does not prove account ownership, funds
allocation or live trading authority. External exchange qualification
remains outstanding.
