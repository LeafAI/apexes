# Explicit USD-M demo operator execution (#825)

The existing `plan`, `inspect-db`, `provision`, and `observe` commands
remain nontrading. The new `execute` subcommand is explicit and never a
fallback from a failed observation. It consumes the same retained,
source-pinned Drift strategy instance, exact product, runtime database,
credential identity, and bounded dispatch configuration already qualified
by the earlier operator plan. It is only for the fixed isolated Binance
USD-M demo endpoints; Spot and mainnet remain unavailable.

## Operator boundary

First review `scripts/run-futures-demo-operator.sh plan CONFIG.json` and
independently verify the demo owner and runtime database identity. The
operator must supply all three canonical SHA-256 pins (owner, runtime DB,
and exact retained plan stdout) and the exact
product `binance-usdm-demo`, all execution bounds, an explicit market
source, and one explicit drain policy. These flags have no defaults. The offline
`prepare-execute` action accepts the same selection without credentials or
network access. The
selected plan is reloaded and verified before acquiring ownership. Source,
parameters, risk policy and credential mismatches fail closed. A changed
runtime database also requires independent confirmation. Credentials and
runtime DB URL are taken only from the dedicated demo environment variables;
relay token is taken only from `APEXES_FUTURES_DEMO_RELAY_TOKEN` when the
explicit loopback source is chosen. The migration role is not used to run.

**This is a trading-capable demo command, not a test command.** Only an
operator with an independently reviewed demo account and plan should invoke
it. This increment does not claim authenticated end-to-end qualification.
Use the read-only commands instead for validation without order submission.

```
run-futures-demo-operator.sh execute CONFIG.json \
  --confirm-product binance-usdm-demo \
  --confirm-owner-sha256 REVIEWED_OWNER_SHA256 \
  --confirm-runtime-db-sha256 REVIEWED_RUNTIME_DB_SHA256 \
  --confirm-plan-sha256 REVIEWED_PLAN_STDOUT_SHA256 \
  --duration-seconds N --drain-seconds N \
  --max-orders N --max-market-events N \
  --market-source direct --drain-policy observe-only
```

For a separately authenticated local relay, explicitly select
`--market-source loopback-relay --relay-port PORT`; no direct fallback.
`cancel-owned-order` is an explicit alternative to `observe-only` and can
attempt at most one owned cancellation during drain. Neither policy
flattens positions or clears armed ownership. The engine retains the
existing hard risk, freshness, one-way account, ownership and reconciliation
boundaries. Execution is Unix-only until other signal handling is qualified.

## Shutdown and reporting

Register SIGINT and SIGTERM before claiming the owner. A signal latches
stop and does not cancel an in-flight owned transaction. Check the signal
at each startup boundary and, where possible, release only the positively
verified never-armed read-only lease. Once the event loop begins, its
submission guard checks the stop latch and deadline again before the
one-shot POST. The launcher never automatically restarts an armed session.

Emit a structured identity/stop/drain/cancellation/callback/count report
with the last local snapshot; never include credentials or the database URL.
The local snapshot is not an exchange absence attestation. Exit 0 means a
normal unarmed/read-only release (or a stop before claim); exit 3 means a
normal but armed run requiring authenticated recovery, even if locally flat;
exit 1 means a refused, failed or unresolved run. Inspect the original owner
marker after failure, ambiguity or forced termination. No automatic recovery
or production fallback is permitted. A failed market startup may attempt
only read-only release; the report explicitly distinguishes success/failure.

Offline validation covers every required flag, product and identity
confirmation, bounds, relay selection, actual plan identity drift, reporting
and recovery exit codes. `bash scripts/test-futures-demo-operator-wrapper.sh`
checks the shell argument boundary using a fake cargo executable; it never
connects to an exchange. Full compiled/CI and integrated offline execution
fixture remain required; authenticated demo qualification is separate and
must be performed with an explicitly authorized demo account, runtime DB and
reviewed strategy configuration. No PLAN.md changes.
