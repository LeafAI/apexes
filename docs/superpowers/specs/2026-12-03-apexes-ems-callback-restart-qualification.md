# F04.04 EMS callback restart qualification

## Status and scope

This qualification joins durable EMS dispatch repair to the production live-runner callback path. It uses the real PostgreSQL schemas, `PostgresEms`, the `OrderManagerChildOrderSink`, `OrderManager`, and `run_live_trading`. The exchange gateway and market-data transport are deterministic mocks; this is not Binance Spot Testnet or external venue evidence.

The tests exercise three restart boundaries:

1. **OMS child persisted; EMS link write interrupted.** A POV parent reserves a dispatch, the OMS accepts and durably records its child, then a database constraint deliberately aborts the parent/child link write. A fresh live runner constructs `PostgresEms`, which repairs the exact link without submitting a duplicate child. After a positive exchange fill/terminal update, the live strategy receives the child's fill callback followed by its terminal callback. Both callback identities must match the recovered child, parent and original dispatch ID.
2. **Dispatch reservation persisted; OMS child absent.** A fresh live runner finds the durable pending-dispatch marker with its exact quantity but no OMS child. Startup repair submits exactly one child with the same dispatch ID and persisted quantity. The positive fill/terminal update then yields the same ordered callback contract and the single durable child link.
3. **Recovered child has no exchange-side record.** Restart uses a new empty gateway, so the previously accepted exchange order cannot be found. EMS still repairs the already-persisted child association, but OMS reconciliation leaves the order `New`, creates no terminal marker, emits no fill or terminal batch, and keeps the managed health gate engaged. EMS terminal attribution remains `Unavailable` until OMS has positive terminal evidence; a durable child link alone is not terminal evidence.
4. **OMS fill/terminal commit precedes strategy callback return.** A child fill and terminal marker are committed by OMS, then the process is dropped with a durable fill batch pending and no ledger or callback acknowledgement. A reopened manager reconstructs the historical inventory and child attribution, advances its recovered fill/terminal baselines, leaves both callback-return watermarks unknown, and does not replay either batch. Startup remains in `Reconciling` and submissions stay blocked. This is explicit evidence of the still-open atomic strategy-state/callback boundary, not a claim that lost callbacks are recovered exactly once.

## Qualification harness

Run the lifecycle suite as an unprivileged user:

```sh
python3 scripts/qualify_strategy_timer_recovery.py \
  --pg-bindir "$(pg_config --bindir)" --suite lifecycle
```

The harness provisions a separate disposable PostgreSQL cluster with a private Unix socket and runs each named case in isolation. It refuses TCP listeners, selects the exact test names, and records only exact single-test passes. The normal CI Postgres-backed integration job also executes the ignored tests serially.

## Safety boundaries retained

- No missing exchange lookup is treated as cancellation, rejection, fill, or any other terminal outcome.
- A repaired dispatch marker establishes OMS/EMS child ownership only. A terminal callback still requires the OMS's positive terminal marker and required fill prefix.
- The process-local callback-return watermarks are not promoted into an exactly-once callback protocol across process crashes. After a crash, strategy state that depends on a callback is not proven continuous by these tests.
- Coherent strategy checkpoint publication remains direct-managed-Spot-only and refuses EMS parent/child execution history. This qualification does not widen that boundary, create an EMS-aware atomic strategy-state checkpoint, or grant repeatable restore authority.
- Real exchange user-stream/reconciliation qualification remains outstanding. The mocks make the interruption schedule deterministic but cannot prove venue behavior, network recovery or external execution identity.

F04.04 therefore remains **In Progress**. The dispatch/callback restart path now has four explicit real-PostgreSQL interruption scenarios and eight total lifecycle qualification cases; the EMS-aware atomic strategy-state/callback checkpoint design and external real-service lifecycle qualification remain open.
