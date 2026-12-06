# F04.04 credentialed Testnet reconciliation qualification

## Purpose

Retain reproducible evidence that a credentialed Binance Spot Testnet lookup for a nonexistent exchange order is treated as missing evidence, not terminal evidence, by the real OMS reconciliation path.

## Qualification boundary

- Uses the production `BinanceExecutionGateway` against Binance Spot Testnet with the user's HMAC credentials.
- Performs only the signed read-only `GET /api/v3/order` lookup for the deliberately nonexistent order ID `9223372036854775807`.
- Requires the gateway to return `Ok(None)`; authentication, transport, rate-limit, and malformed-response errors fail the test rather than being accepted as absence.
- Runs the actual `OrderManager::reconcile` against a disposable PostgreSQL schema containing three synthetic local `New` orders with distinct deliberately nonexistent exchange IDs. The adapter isolates open-order enumeration and rejects every submit/cancel call, so no exchange orders are created, cancelled, or modified.
- Verifies two consecutive reconciliation generations return no changes and all in-memory and persisted OMS states remain `New` after the exchange reports no order records. Counts status lookups and asserts that the adapter never attempts a submit or cancel.

## Run

Start local PostgreSQL with the `apexes` database and role, then provide `APEXES_BINANCE_TESTNET_API_KEY` and `APEXES_BINANCE_TESTNET_API_SECRET` without printing them. With credentials in `~/.apexes/binance.yaml`, the launcher credential reader can be used:

```sh
CREDENTIALS="$(python3 scripts/spot_testnet_preflight.py credentials "$HOME/.apexes/binance.yaml")"
APEXES_BINANCE_TESTNET_API_KEY="${CREDENTIALS%%$'\n'*}" \
APEXES_BINANCE_TESTNET_API_SECRET="${CREDENTIALS#*$'\n'}" \
cargo test --locked -p apexes-engine --test real_testnet_reconciliation -- --ignored --test-threads=1
```

The test is ignored by default because it requires credentialed external Testnet access. The run on 2026-12-06 passed against the configured Spot Testnet account for all three missing IDs, including two consecutive OMS reconciliation generations. It is intentionally not a live-order placement or cancellation test.
