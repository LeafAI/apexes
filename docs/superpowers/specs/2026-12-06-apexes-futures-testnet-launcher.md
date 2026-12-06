# USD-M Futures demo launcher: first-stage manual qualification

The current operator supervisor, engine launch validation, credentials
resolver, startup inventory/recovery and market-data gateway are Spot-only.
The lower-level Binance execution gateway and accounting types do not
make the current operator session safe for derivatives. Do not weaken
those checks or use Spot market data for futures execution.

## Stage 1: independent demo qualification utility

Use `scripts/run-futures-testnet.sh` (Python 3 and PyYAML). It does not
start the operator app, engine, database or strategy, and does not
execute on mainnet. The only host is the documented USD-M Futures demo
REST endpoint, demo-fapi.binance.com. No endpoint override, redirect,
automatic mutation retry or implicit environment fallback is supported.

Create a dedicated demo HMAC API key and a private configuration file
at ~/.apexes/binance-futures.yaml, chmod 600, with this structure:

    futures-testnet:
      hmac-sha256:
        api-key: "YOUR_DEMO_API_KEY"
        secret-key: "YOUR_DEMO_SECRET"

An alternate file can be selected by --config or
APEXES_BINANCE_FUTURES_CONFIG. Never supply real-funds credentials.
Default / --check performs read-only authentication, clock, symbol,
one-way position mode, single-asset mode and collateral checks.

    scripts/run-futures-testnet.sh --check --symbol BTCUSDT

To validate a hypothetical limit order without matching, supply explicit
side, quantity, price and unique client ID using --test-order. Example
values are illustrative and must be adjusted to demo exchange filters:

    scripts/run-futures-testnet.sh --test-order --symbol BTCUSDT \
      --side BUY --quantity 0.001 --price 80000 --client-id demo-check-1

Only an explicit --submit-demo in place of --test-order submits one
virtual limit order. It first checks ID availability and outstanding
orders, applies decimal exchange filters, and requires the test-order
endpoint to accept the payload. --reduce-only is required when reducing
an observed position; it is sent to the exchange. No implicit flip.
The default requested limit notional cap is 100 USDT, configurable
up to 1000; it is not an aggregate exposure or executed-notional limit.
No margin/leverage changes are made. Use a dedicated demo account
without competing order writers; the preflight is not an atomic
exchange-side transaction or exclusive account lease.

Use --query or --cancel-demo with --symbol and the same --client-id
to inspect or cancel an order. An uncertain mutation returns exit 2:
query the same client ID before any further submission. Never retry
blindly. Acknowledgement is not a fill. The script does not close
positions automatically.

## Stage 2: actual strategy sessions (not implemented here)

1. Explicit product-family identity in network, credentials, supervisor,
   launch configuration and data gateway handshake/cache identity.
2. Demo futures trade, ticker and mark-price streams with freshness
   monitoring; instrument metadata and exact symbol rules.
3. Isolated futures account/position recovery, durable order ownership,
   and reconciliation of margin, positions, funding and fills.
4. One-way reduce-only propagation and protective close behavior; no
   silent position flips, no unqualified mainnet route.
5. Operator futures selection, Drift strategy contract semantics,
   and explicit demo launcher analogous to the Spot run-testnet.sh.
6. Offline integration tests and authenticated demo end-to-end
   qualification before declaring strategy launch supported.

The stage-1 utility does not qualify the Apexes futures engine or
replace the OMS/EMS lifecycle. No actual order was submitted during
offline regression testing.
