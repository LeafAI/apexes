# Capability-qualified bulk open-order query health

The existing managed OMS bulk query slots recorded every method return
as transport evidence. A Spot-only Binance gateway can return an empty
USD-M list without touching the network. Unsupported asset classes can
also route through a legacy API-family fallback. Such results must not
qualify product-scoped health.

Introduce explicit ExecutionGateway::supports_open_order_query, default
false. Binance opts in for Spot and enabled USD-M perpetual only; the
foreign-order method shares that exact route capability. The two actual
OMS bulk call sites (periodic reconciliation and startup unknown-order
inventory) use one tracking wrapper. Unsupported calls clear only the
requested slot and invalidate its previous generation. Existing method
calls/results remain unchanged; no new polling or changes to startup
admission, reconciliation or the submission gate.

A successful supported method describes its return, not complete account
inventory: the legacy Binance decoder deliberately skips non-UUID or
unmapped-status rows. Empty qualified results do not imply absence of
foreign orders, durable local identity or settled fills. Managed missing
slots remain null, unmanaged groups remain null; native and Drift output
shape is unchanged. Mock and other gateways must explicitly opt in to
transport evidence. No change to their legacy return contract.

Regression tests cover both real manager paths, independence of product
and foreign query kinds, capability removal and cancellation, signed
Spot/USD-M routes, disabled Futures with no network IO, mixed/all
unmapped rows and HTTP/decode failures. External service qualification
still requires authorized actual venue evidence.
