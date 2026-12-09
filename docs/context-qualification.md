# F04.03 selected live-context qualification

This read-only operator workflow exercises the production Binance market-data
provider, authenticated gateway, managed OMS transport-health observation,
and owned live executor caches together. It does not start a trading strategy,
recover a production session, submit/cancel orders, acquire a user-data
listen key, or change margin or leverage. The qualification gate is an
isolated test gate, not a claim that the production account is ready to trade.

## Real-service qualification

Use an authorized, eligible host and a dedicated read-only HMAC key for
the selected account/product. Do not bypass venue eligibility restrictions
or reuse a production trading credential. Use a fresh disposable PostgreSQL
cluster for each invocation; its socket must be private, with no TCP
listener, database `postgres`, role `qualification`, schema `public`
and no pre-existing user relations. The command refuses other databases
before migration. It binds only the disposable Spot inventory.

Independently select the exact configured instrument, currency pair,
tick/lot increments and hypothetical order quantity. Example shape (the
illustrative increments and quantity are not a current exchange-rule claim):

```json
{
  "instrument": {
    "symbol": "BTCUSDT",
    "market_type": "Crypto",
    "venue": "Binance",
    "asset_class": "Spot",
    "base_currency": "BTC",
    "quote_currency": "USDT",
    "tick_size": "0.1",
    "lot_size": "0.001",
    "multiplier": "1"
  },
  "order_quantity": "0.001",
  "funding_boundary_quantity": null
}
```

For USD-M, select `asset_class: "Perpetual"` and an explicit positive
`funding_boundary_quantity` to evaluate both long and short hypothetical
exposures. The selection must match the supported linear unit-multiplier
contract and actual instrument metadata. Retain the exact selection bytes
and their independently recorded SHA-256. A separate disposable cluster
and separate selection are required for the other product.

Provision the following environment variables through a local secret
manager or a private shell, without including values in command history,
logs, evidence, or issue comments:

- `APEXES_CONTEXT_QUALIFICATION_POSTGRES_URL`
- `APEXES_CONTEXT_QUALIFICATION_API_KEY`
- `APEXES_CONTEXT_QUALIFICATION_API_SECRET`

Run from the selected revision:

```sh
umask 077
cargo run --locked -p apexes-engine --bin apexes-context-qualification -- \
  --mainnet-read-only \
  --selection selected.json --selection-sha256 "$SELECTION_PIN" \
  > context-receipt.json
```

Only the explicit Binance mainnet routes are used. The command obtains
one scoped wallet and commission refresh and, for USD-M, position-risk
refresh concurrently, then drives the production depth, ticker and
retained indicative mark caches for up to twenty seconds or 50,000 events.
Account transport, fee validity, wallet/position freshness, synchronized
depth and cost estimates must qualify **together at one callback**.
A separately observed fresh top of book is also required; it is never
substituted for synchronized depth. A snapshot-only book is insufficient.
USD-M additionally requires fresh retained funding and exact long/short
funding and execution scenarios, for both hypothetical order sides.

A redacted receipt preserves the selected scope, source timestamps,
depth sequence/source/integrity, funding payload digest, transport outcome,
availability and termination. No wallet/position amounts, commission rates,
secret values or private error bodies are emitted. Exit 0 indicates
the selected read-only source observations qualified; exit 2 retains an
unavailable or partial receipt; exit 1 refuses setup or malformed inputs.
Unavailable, unsupported, stale, invalid and snapshot-only inputs never
produce an affirmative complete receipt. This does not independently
authenticate an exchange payload or establish production account ownership,
ledger reconciliation, realized P&L, actual funding or order authority.

## Historical rule provenance and closure evidence

Separately retain the historical V2 Spot rule selection, its independent
commitment, the archive declaration with independent SHA-256, and exact
contemporaneous exchangeInfo bytes. Use the existing
[archived Spot rule source review](live-fee-context.md#archived-spot-rule-source-review)
command to qualify modeled fields. Current exchangeInfo cannot be relabeled
as a historical archive. The source verifier does not independently
establish genuine publication/effective continuity; retain the provenance
from an independently authorized archival source as well.

The issue's full acceptance requires actual authorized Spot and USD-M
receipts, the independently sourced historical archive evidence, and green
CI. A synthetic fixture is not a substitute for actual service qualification.
Local ledger context and the venue wallet/position observations remain
distinct; a selected-source receipt is not a production-session
reconciliation certificate. Retain the selected revision, independent
selection/receipt hashes and the actual verification outputs privately.
If the real service refuses access, record unavailability without bypassing
the restriction or declaring the feature qualified.

## Reproducible isolated fixture

```sh
python3 -B scripts/qualify_live_context.py --pg-bindir "$(pg_config --bindir)"
```

The fixture uses a dedicated socket-only PostgreSQL cluster, the actual
managed executor and explicitly scoped synthetic gateway/provider. It
exercises both products, native Spot range and USD-M synchronized depth,
fresh account/commission transport and position risk, funding digest
validation, and the refusal paths (missing wallet, commission, position,
funding, wrong product, snapshot-only and insufficient retained depth).
Its gateway panics on order/recovery operations. The CI job runs this
fixture independently from the shared database-backed tests.
