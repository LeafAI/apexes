# Reconciled USD-M demo account context (#253)

A narrow read-only account observation is now exposed at the owned
Futures demo strategy callback boundary. It is not the strategy ledger,
reserved capital, current free collateral or an order admission decision.

## Source and lifetime

The actual demo dispatch session retains the most recent successful
authenticated flat startup or terminal account reconciliation. The snapshot
records local request-start and reconciliation-completion times, exact
native symbol, wallet and available USDT, isolated wallet USDT, and signed
position quantity. No new network requests or background polling are made.
A partial fill, an unresolved working order, private-stream backlog,
draining or ended state cannot expose this context. The same existing
quiescent projection must match the callback's local wallet and signed
quantity. The strategy lifecycle still checks market freshness and private
stream quietness after the callback; neither this observation nor an
intent bypasses the authoritative dispatch checks.

An observation is available only within 30 seconds of the beginning of
the selected reconciliation, inclusive, and not before completion. Clock
reversal, slow reconciliation, malformed scope, negative wallet amounts,
or inconsistent flat state yield no observation. This age is a conservative
local observation bound, not an exchange timestamp or a promise that the
venue still reports those values. No refresh is synthesized after expiry.
The account is restricted to Binance linear USDT perpetual instruments,
with exact native base and quote identity and unit multiplier. Spot,
other instruments and historical replay receive no account context.

## SDK and Drift

Rust: `ctx.market.and_then(|m| m.demo_account(ctx.now))`.
Drift: `ctx.demo_account` (null when unavailable). Fields:

- source: demo_flat_startup or demo_terminal_reconciliation
- symbol, quote_currency (USDT)
- requested_at, received_at (UTC local timestamps)
- wallet_usdt, available_usdt, isolated_wallet_usdt, position_quantity

Native amounts preserve Decimal; Drift follows existing number conversion.
Known zero remains distinct from null. Available USDT can exceed wallet
USDT for a profitable nonflat account; it is not a strategy allocation.
Existing ledger balance, position basis, margin, health and capital
projections are unchanged. No synthetic liquidation or maintenance
margin estimate is introduced. No Spot, mainnet or new execution route
is enabled. Real demo-account qualification remains outstanding.

Tests cover the observation validity/freshness boundaries, exact contract
scope, native and Drift null/zero semantics, callback projection mismatch
and the existing restricted PostgreSQL/wiremock dispatch fixture's startup,
working and reconciled terminal boundaries.
