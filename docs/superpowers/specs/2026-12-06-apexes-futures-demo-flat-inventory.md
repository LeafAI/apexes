# Futures demo flat-account startup inventory (#825)

The initial strategy-launch path must start with a dedicated, flat USD-M
demo account. This component does not adopt exchange positions or open
orders into a Spot ledger. It exposes an explicit typed startup policy
and a read-only account observation to the future engine integration.

Use the dedicated HTTPS demo endpoint only. Never select mainnet or
Spot from this client, follow redirects, accept a caller URL, or forward
credentials through an environment proxy. Use a fresh bounded server
clock check for each signed GET. Bound each request, total startup time
and decoded response bytes. Error diagnostics do not expose response
bodies, request URLs, credentials, or signatures.

The observation requires:

- A tradable, one-way, single-asset account.
- Exact selected USDT symbol configuration, matching explicitly requested
  leverage (1–5) and margin mode, with auto-add-margin disabled.
- Zero unrealized P&L, reservations, initial and maintenance margin, and
  isolated funds in account/position inventories.
- No existing orders across the account, including conditional algo
  orders on other symbols. The account-wide inventory is never filtered
  to the selected symbol.
- Exact USDT wallet, margin and available-collateral agreement, and
  positive caller-specified minimum available collateral.
- Two complete matching observations within the startup time budget.

Relevant documented Binance REST routes:
https://developers.binance.com/en/docs/catalog/core-trading-derivatives-trading-usd-s-m-futures/api/rest-api/account
https://developers.binance.com/en/docs/catalog/core-trading-derivatives-trading-usd-s-m-futures/api/rest-api/trade

Run the independent Rust preflight example with dedicated demo credentials
in the environment (never command-line secrets):

    cargo run -p apexes-gateway-binance --example futures_demo_preflight -- BTCUSDT 2 isolated 100

The environment variables are APEXES_FUTURES_DEMO_API_KEY and
APEXES_FUTURES_DEMO_API_SECRET. The example never consults Spot or mainnet
credential variables.

A matching pair of REST observations is not an atomic snapshot, does
not establish exclusive writer ownership, and is not order authorization.
The returned exchange maximum notional is not a local trading limit.
The live engine guard stays intact. Nonflat restart recovery, authenticated
user-stream reconciliation, durable scope ownership, symbol-rule
validation and reduce-only order propagation must still be implemented
before strategy execution. Real demo connectivity is not yet qualified.
