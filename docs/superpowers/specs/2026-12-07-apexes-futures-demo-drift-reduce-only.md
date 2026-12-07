# Dedicated Futures demo Drift reduce-only intents (#825)

The core order model and dedicated USD-M Futures demo OMS/dispatch
lifecycle already support explicit native reduce-only orders. The
ordinary Drift converter deliberately refused that field, however,
so the retained script could not request a reduction after a terminal
opening fill. This closes that strategy-to-order boundary without
changing the generic interpreter's contract.

## Selected mode

Only the exact-source constructor used by FuturesDemoPlan admits
the canonical boolean `reduce_only: true`. This is a distinct,
immutable interpreter construction path. It requires the independently
selected source hash, Binance USDT perpetual symbol, integral leverage
1 through 5, and selected margin mode. It is not a runtime parameter,
automatic product discovery, generic or promoted strategy capability,
or an exchange account authorization.

The dedicated converter accepts one positive market or limit
reduce-only intent with explicit leverage and margin mode. A callback
must not mix a reduction with another intent. Its symbol, venue,
contract terms and market event must match the selected scope; the
context must contain exactly the matching nonzero position with
positive entry basis and allocated margin, and no working order or
EMS parent. A long reduction must sell, a short reduction must buy,
and the requested base quantity must not exceed the actual settled
absolute quantity. The existing engine and exchange admission layers
independently recheck direction, terms, freshness, risk limits and
durable ownership.

Unsupported aliases, close-position requests, hedge-mode fields,
trigger orders, untyped or contradictory flags and malformed terms
refuse the whole callback result. The ordinary file, source-verified,
promoted, scoped-checkpoint, backtest, Spot and mainnet interpreter
paths keep rejecting a true reduce-only field. No fallback to a
plain order is performed. Invalid callback results remain empty
according to the existing strategy API; this is not a retry.
The exact plan/owner digest definitions stay unchanged to preserve
original marker inspection and recovery compatibility. Independently
select the native binary/version for every new session.

## Example

`deploy/strategy.futures-demo.example.drift` is a deliberately small
one-attempt demonstration, not a profitable strategy or an
automatic flatten/resume mechanism. It produces no order by default.
The operator must explicitly select enabled=1, a positive base
quantity consistent with authenticated symbol rules, and leverage
matching the reviewed plan. Optional short=1 selects a short opening;
cross=1 selects cross margin and must match the plan. Defaults are
long and isolated. No quantity, fee, or margin capacity is assumed.

For a dedicated, originally flat and never-armed session the example
requests at most one opening order. On a later eligible trade event
after the actual terminal position is reconciled, it requests at most
one opposite reduce-only order sized from that position, not from
the requested opening quantity. A partial terminal opening therefore
cannot induce an oversized reduction. There is no second opening,
no automatic retry after a refusal or cancellation, no position
adoption, and no repeated close after an incomplete reduction.
The runtime may refuse or stop before the close. Do not assume a
flat result; inspect unresolved ownership and follow the recovery
procedure. The operator must independently select sufficient duration,
market-event and order bounds and review the demo account and plan.
This example never overrides those bounds or automatically releases
the armed marker, even if the local position reaches zero.

Use the existing native offline rehearsal and preparation paths first.
Authenticated execution is separate, requires authorized demo access,
and has not yet been qualified against Binance in this task.
Mainnet Futures remains unavailable.

## Verification

The strategy tests execute actual source through the interpreter and
cover positive partial/full, long/short and limit reductions, wrong
scope, wrong side, absent/oversized position, malformed protection
fields, mixed intents, working order, wrong digest and generic-mode
refusal. The sample is inert by default and cannot reopen or retry
after a zero-fill or incomplete close. The engine fixture loads the
actual example through the independently pinned plan and commits
a synthetic terminal partial opening, latches the resulting exact
reduce-only close, and verifies flat/wallet projection for both sides.
The fixture is offline and does not submit orders or reserve an owner.
