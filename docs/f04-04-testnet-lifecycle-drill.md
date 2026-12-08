# F04.04 Real Testnet Order Lifecycle Drill Runbook

## Purpose and Approval Gate

This runbook prepares the approval-gated real Binance Spot Testnet order
create, cancel, and restart lifecycle drill for
[F04.04 (#254)](https://github.com/LeafAI/apexes/issues/254).

- **Do not execute this drill until explicit approval is recorded on #254.**
- **Spot behavior is unchanged and mainnet stays fail-closed.** The drill is
  hard-wired to `BinanceNetwork::Testnet` (`https://testnet.binance.vision`)
  and refuses any mainnet endpoint or production credential.
- **Reconciliation invariant:** `OrderManager::reconcile()` must never infer a
  terminal state from an order's absence (`Ok(None)` / HTTP 400 `-2013`).
  Missing exchange records leave local and persisted OMS orders non-terminal
  (`New`).

## Existing References (Reused, Not Duplicated)

- Read-only Testnet missing-order reconciliation qualification (PR #822):
  [`docs/superpowers/specs/2026-12-06-apexes-f04-04-testnet-reconciliation.md`](superpowers/specs/2026-12-06-apexes-f04-04-testnet-reconciliation.md)
  and [`crates/apexes-engine/tests/real_testnet_reconciliation.rs`](../crates/apexes-engine/tests/real_testnet_reconciliation.rs)
- Non-executing Spot Testnet fee/filter preflight and credential helper:
  [`docs/spot-fee-testnet-qualification.md`](spot-fee-testnet-qualification.md)
  and [`scripts/spot_testnet_preflight.py`](../scripts/spot_testnet_preflight.py)
- Coherent EMS/OMS recovery and parent callback lifecycle rules:
  [`docs/ems-coherent-recovery.md`](ems-coherent-recovery.md)
- General operational runbook: [`docs/RUNBOOK.md`](RUNBOOK.md)
- Evidence template for this drill:
  [`docs/f04-04-testnet-lifecycle-drill.template.json`](f04-04-testnet-lifecycle-drill.template.json)

## Preconditions and Credentials

Verify all preconditions before running any order-creating step:

1. **Explicit approval:** Confirm an approval comment is recorded on
   [LeafAI/apexes#254](https://github.com/LeafAI/apexes/issues/254) and copy its
   URL into the evidence file.
2. **PostgreSQL:** Start local PostgreSQL with the `apexes` database and role
   and create a fresh disposable schema for the drill run.
3. **Testnet credentials (never print or commit):** Load Spot Testnet HMAC
   credentials via `scripts/spot_testnet_preflight.py credentials`:

   ```sh
   CREDENTIALS="$(python3 scripts/spot_testnet_preflight.py credentials "$HOME/.apexes/binance.yaml")"
   export APEXES_BINANCE_TESTNET_API_KEY="${CREDENTIALS%%$'\n'*}"
   export APEXES_BINANCE_TESTNET_API_SECRET="${CREDENTIALS#*$'\n'}"
   ```

4. **Read-only reconciliation preflight:** Run the existing non-mutating
   missing-order qualification first and confirm it passes:

   ```sh
   cargo test --locked -p apexes-engine --test real_testnet_reconciliation -- --ignored --test-threads=1
   ```

5. **Non-executing Spot preflight:** Run `scripts/spot_testnet_preflight.py`
   for `BTCUSDT` and verify Testnet connectivity, `exchangeInfo` filters, and
   that `BinanceNetwork::Testnet` (`https://testnet.binance.vision`) is
   selected.
6. **Clean exchange baseline:** Query `GET /api/v3/openOrders?symbol=BTCUSDT`
   and record the pre-drill open-order count (expected `0`).
7. **Bounded order parameters:** Use a single small `LIMIT` `BUY` order on
   `BTCUSDT` priced well below the current market (for example, `50%` below
   top-of-book, `quantity = 0.001`, rounded to `tick_size` / `lot_size` and
   above `MIN_NOTIONAL`) so it rests open without filling.

## Exact Create / Cancel / Restart Sequence

Copy `docs/f04-04-testnet-lifecycle-drill.template.json` to an evidence file
under `docs/evidence/` before starting, and record every `before` and `after`
snapshot in that JSON file.

### Step 0: Baseline Snapshot

- **Capture before:**
  - Exchange: `GET /api/v3/openOrders?symbol=BTCUSDT` count and order IDs.
  - Local OMS: `OrderManager` open/tracked order list (empty).
  - Persisted OMS: PostgreSQL `orders` and `fills` row counts in the drill
    schema (`0` rows).

### Step 1: Create Resting Testnet Order

1. Construct `OrderManager` #1 backed by the disposable PostgreSQL `OrderStore`
   and `BinanceExecutionGateway::for_network(BinanceNetwork::Testnet, ...)`.
2. Submit the bounded far-from-market `LIMIT` `BUY` order for `BTCUSDT`.
3. **Capture after:**
   - Local OMS: `OrderId` (client UUID), `client_order_id`,
     `exchange_order_id`, `status = New`, `filled_quantity = 0`.
   - Persisted OMS: PostgreSQL `orders` row matching `id`,
     `exchange_order_id`, `status = 'New'`, `filled_quantity = 0`, `fills = 0`.
   - Exchange: `GET /api/v3/order` response (`status = NEW`, `executedQty = 0`).

### Step 2: Restart Before Cancel and Reconcile

1. Drop `OrderManager` #1 cleanly without cancelling the resting order.
2. Construct `OrderManager` #2 against the same PostgreSQL `OrderStore` and
   `BinanceExecutionGateway::for_network(BinanceNetwork::Testnet, ...)`.
3. Run `OrderManager::reconcile()` across two consecutive generations.
4. **Capture before and after:**
   - Before reconcile: rehydrated local OMS order (`status = New`,
     `exchange_order_id` preserved) and persisted PostgreSQL `orders` row
     (`status = 'New'`).
   - After reconcile: local OMS order (`status = New`), persisted PostgreSQL
     `orders` row (`status = 'New'`), exchange `GET /api/v3/order`
     (`status = NEW`), and confirm zero synthetic terminal transitions.

### Step 3: Cancel Resting Order via Restarted OMS

1. Cancel the resting order through `OrderManager` #2 (`cancel_order`).
2. **Capture before and after:**
   - Exchange: `DELETE /api/v3/order` response (`status = CANCELED`) and
     subsequent `GET /api/v3/order` (`status = CANCELED`).
   - Local OMS: order `status = Cancelled`, `filled_quantity = 0`.
   - Persisted OMS: PostgreSQL `orders` row (`status = 'Cancelled'`,
     `updated_at` advanced, `fills = 0`).

### Step 4: Post-Cancel Restart and Terminal Verification

1. Drop `OrderManager` #2 and construct `OrderManager` #3 against the same
   PostgreSQL `OrderStore`.
2. Run `OrderManager::reconcile()` across two consecutive generations.
3. **Capture before and after:**
   - Local OMS: order remains `Cancelled` (no duplicate cancel attempts).
   - Persisted OMS: PostgreSQL `orders` row remains `Cancelled`.
   - Exchange: `GET /api/v3/openOrders?symbol=BTCUSDT` returns `0` drill orders.
   - Callback/EMS (if parent tracking is enabled): parent callback phase is
     `Cancelled` matching the OMS terminal state.

## Expected Terminal States

| Scenario | Exchange state | Local OMS state | Persisted PostgreSQL `orders` state |
| --- | --- | --- | --- |
| Cancelled drill order (Steps 3-4) | `CANCELED` | `Cancelled` | `Cancelled` |
| Missing order lookup (`Ok(None)` / `-2013`) | Absent | Remains `New` | Remains `New` |
| Unexpected market fill | `FILLED` | `Filled` | `Filled` (triggers abort & cleanup) |

Reconciliation **must never** infer `Cancelled`, `Rejected`, or `Filled` from
an order's absence (`Ok(None)`).

## Abort Conditions

Abort the drill immediately and proceed to Cleanup if any of the following
occur:

- Explicit approval on #254 is missing, unclear, or revoked.
- Endpoint or network resolves to anything other than `BinanceNetwork::Testnet`
  (`https://testnet.binance.vision`).
- Read-only `real_testnet_reconciliation` or `spot_testnet_preflight.py` fails.
- Unexpected pre-existing open orders exist on `BTCUSDT` that cannot be
  isolated from the drill.
- The drill order fills (partially or fully) instead of resting `NEW`.
- Any create, cancel, or reconcile step returns an unrecoverable exchange or
  database error, or local OMS state diverges from PostgreSQL `orders`.

## Cleanup of Resulting Exchange Orders

After Step 4 or on any abort:

1. Query `GET /api/v3/openOrders?symbol=BTCUSDT` on Testnet.
2. For any remaining drill order, issue `DELETE /api/v3/order` using its
   `orderId` or `origClientOrderId`.
3. Re-query `GET /api/v3/openOrders?symbol=BTCUSDT` and confirm `0` drill
   orders remain open.
4. Record all cancelled/filled cleanup order IDs in the `cleanup` section of the
   evidence JSON, and drop the disposable PostgreSQL schema.
