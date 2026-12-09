# Scoped USD-M position-risk observation

The read-only `ExecutionGateway::usdm_position_risk(&instrument)` method
selects exactly one configured Binance linear unit-multiplier USDT/USDC
perpetual and the signed `GET /fapi/v2/positionRisk?symbol=...` route.
Unsupported gateways and Spot-only configurations refuse without an
HTTP request. The legacy account-position mapper used by startup and
recovery is unchanged.

The response must contain exactly one named row for the selected symbol,
with `positionSide=BOTH`, known cross/isolated mode, explicit positive
integer leverage, all selected exact decimal-string fields, and a
non-future update timestamp (zero means absent). Missing, hedge-side,
duplicate, extra, malformed or oversized rows refuse. Nonzero positions
require positive entry and mark prices and signed notional in the same
direction as the position. Flat rows require explicit zero quantity,
notional, entry, break-even and unrealized P&L. The observation retains
the venue's reported fields without recomputing prices, P&L, margin or
liquidation. Conservative shape refusal is not an exchange error or a
proof that the account is unsafe.

The five-second elapsed request and causal wall-time bounds apply;
the 30-second readback age is measured from request start, not venue
update time. A venue update timestamp is preserved separately and may
predate the request. The 64 KiB decoded-response bound, strict decimal
parsing and generic errors prevent accidental projection of incidental
private response fields or error bodies.

`OrderManager::usdm_position_risk_request` exposes an owned future for
a running managed non-Spot session. It rejects unsupported scope and
rechecks the gate at poll and completion, requalifies exact instrument
and timestamp, and never holds the manager lock across transport.
The owned refresh/cache below consumes this request.

An executor can attach the acquired observation using
`InstrumentContext::with_usdm_position_risk`. Native readback and
`ctx.usdm_position_risk` in Drift independently recheck the actual
callback time and exact instrument. No attached observation, invalid
scope or stale evidence yields null, never inferred flat. Native
quantities retain Decimal precision; Drift uses existing floating-point
projection. All venue fields remain separate from local position,
working exposure, wallet, and simulated margin. Neither position
coverage, actual account reconciliation nor trading authority is
asserted. Actual authorized service qualification remains separate work. No order dispatch, leverage setting,
margin mutation, settlement, or admission behavior changes.

## Session-owned live refresh

A supported all-USD-M configured instrument inventory now enables an
independent read-only refresh every ten seconds (missed ticks are
skipped). The inventory is immutable, unique by symbol and bounded
to 32 instruments; mixed and unsupported sessions stay unavailable.
The live executor obtains the owned requests under a two-second
manager acquisition bound and releases the lock before network I/O.
At most eight reads run concurrently, five seconds per read and a
25-second total local refresh budget. No strategy callback waits
for transport.

The previous projection is withdrawn when a refresh begins. Every
selected exact instrument must return a valid row; partial, duplicate,
unselected, failed, cancelled, timed-out, stale or halted refreshes
never publish partial results. Each instrument's request/receipt high
watermark is retained. A shared conservative wall/monotonic clock
revokes on regression and ages the entire projection from the
earliest local refresh start (30 seconds maximum). A fresh request
must cross any retained regression boundary. Callbacks recheck the
gate, exact instrument and actual decision/readback time; a busy
cache is unavailable. This is an observational batch of independent
requests, not an atomic venue account snapshot.

The unified loop attaches the selected cache observation through
the optional executor method. Simulated or unsupported executors
default to no observation; local positions, wallet and working-order
exposure remain separate. Polling does not change order admission,
recovery, accounting or settlement. Authenticated real-service
qualification remains external.
