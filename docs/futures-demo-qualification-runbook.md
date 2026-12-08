# USD-M Futures demo authenticated qualification

Checklist for the remaining authenticated end-to-end drill on
[issue #825](https://github.com/LeafAI/apexes/issues/825). It prepares
the drill so an authorized operator can run it when demo venue access
exists. Following this page does **not** qualify a session, does not
enable mainnet Futures, and does not close #825.

Do not duplicate the procedures linked below. Run the documented
command, keep its exact output, and stop when a linked document says
the action is read-only or not yet a recovery authorization.

## Identity (no production fallback)

Use one dedicated Binance USD-M **demo** account. The only product pin
is `binance-usdm-demo`. The manual utility's only host is
`demo-fapi.binance.com`. There is no endpoint override, redirect,
proxy hop to another venue host, Spot host, or mainnet host.

Two stores must refer to that same demo key. They are not
interchangeable with Spot or mainnet variables:

| Use | Where the secret lives | Must not use |
|---|---|---|
| Manual preflight and one-off virtual orders | `~/.apexes/binance-futures.yaml` section `futures-testnet`, mode `0600`. See the [manual launcher](superpowers/specs/2026-12-06-apexes-futures-testnet-launcher.md). | `APEXES_CRED_BINANCE_MAIN_*`, a Spot `testnet` section, real-funds keys |
| Operator observe / execute / recovery audit | `APEXES_FUTURES_DEMO_API_KEY` and `APEXES_FUTURES_DEMO_API_SECRET` only. See the [operator plan](superpowers/specs/2026-12-06-apexes-futures-demo-operator-plan.md) and [native environment policy](superpowers/specs/2026-12-08-apexes-futures-demo-native-environment.md). | Spot credentials, generic `DATABASE_URL`, `PG*` connection defaults |

Database URLs are the dedicated migration and runtime URLs in that
native environment policy. Do not point this drill at the Spot
`apexes` or `apexes_live` databases.

Mainnet Futures stays unavailable. Do not set `APEXES_NETWORK=mainnet`
for this drill, and do not confirm `MAINNET` in the Spot launcher.

If `demo-fapi.binance.com` answers HTTP 451, or the host cannot reach
it, **stop**. Do not route around the restriction. Record the status
code and the fact that no order was sent.

## Manual preflight and test order

This utility does not launch the engine, strategy, database, or Spot
operator. Steps and refusal rules are in the
[manual launcher](superpowers/specs/2026-12-06-apexes-futures-testnet-launcher.md).

1. `scripts/run-futures-testnet.sh --check --symbol BTCUSDT`
   (or the symbol pinned in the plan). Read-only.
2. `--test-order` with an explicit side, quantity, price, and a new
   client id. This validates a limit payload and does not match it.
3. Do not pass `--submit-demo` in this phase. A matched virtual order
   is a separate approval, used only in the halt section below.

Exit 2 means the mutation outcome is unknown. Query that same client
id and do not submit again. The script does not close positions and
does not change margin or leverage.

## Before any order-capable session

Complete these existing non-trading gates. Each link is the procedure;
do not restate its flags here.

1. Stage the native binary and record its SHA-256 independently:
   [native deployment](superpowers/specs/2026-12-06-apexes-futures-demo-native.md).
   Optional offline rehearsal:
   [rehearsal workspace](superpowers/specs/2026-12-07-apexes-futures-demo-rehearsal-workspace.md).
2. Offline `plan`, then `inspect-db` for both roles, then `provision`
   only with the reviewed migration pin:
   [operator plan](superpowers/specs/2026-12-06-apexes-futures-demo-operator-plan.md).
3. Read-only database check, no exchange access:
   [native setup check](superpowers/specs/2026-12-08-apexes-futures-demo-native-setup-check.md).
4. Offline `prepare-execute` and `check-runtime`:
   [explicit execution](superpowers/specs/2026-12-06-apexes-futures-demo-execute.md).
   Success is not permission to execute.

`scripts/run-futures-demo-operator.sh --help` lists the current
actions. Prefer the staged native launcher once the binary pin is
recorded. There is no automatic progression from plan to execute.

## Qualification sequence

Run the four observations in order. Do not wrap them in a script that
submits orders. After each step, retain the evidence in the table
below before starting the next one.

### 1. Startup from flat inventory

The account must already be one-way, single-asset, and flat: no
position, no working order, and no conditional order on any symbol.
Required observations are in
[flat-account startup](superpowers/specs/2026-12-06-apexes-futures-demo-flat-inventory.md).

- Manual `--check` shows `position_quantity` of zero and
  `mutations_submitted` of zero.
- The read-only Rust example in that document, with the dedicated
  demo environment variables, agrees with the plan's symbol,
  leverage, margin mode, and minimum collateral.
- Operator `observe` (never `execute`) claims only an idle baseline,
  checks the flat account, and releases a never-armed session.
  `strategy_execution_enabled` stays false. See the operator plan.

A matching REST pair is not exclusive ownership and is not an order
authorization. If the account is not flat, cancel or reduce nothing
from this step: stop and reconcile out of band before any observe.

### 2. Websocket drop

Stream death does not cancel, flatten, or release ownership. That
boundary is in
[drain and cancellation](superpowers/specs/2026-12-06-apexes-futures-demo-operator-cancel.md).
The Spot gateway reconnect notes in [RUNBOOK.md](RUNBOOK.md) do not
apply to this operator and are not a fallback feed.

Only after step 1 retained a clean observe, an operator who has
approved a bounded demo session may start `execute` with every
confirmation flag, explicit duration and order caps, and
`--drain-policy observe-only`. That invocation is the approval gate.
Do not replace it with `--submit-demo`. See
[explicit execution](superpowers/specs/2026-12-06-apexes-futures-demo-execute.md).

On the qualification host, interrupt connectivity to
`demo-fapi.binance.com` only (interface down or a host firewall rule
for that name). Do not redirect the process at `fapi.binance.com`,
Spot, or mainnet, and do not change the binary's host.

Expect the session to stop without a cancel-all and without a
flatten. Exit 0 is acceptable only when the report shows a stop
before claim or a verified never-armed release. Exit 3 means armed
ownership was retained. Exit 1 is a refusal or an unresolved run.
Then follow
[native recovery inspection](superpowers/specs/2026-12-07-apexes-futures-demo-native-recovery.md)
and, only when the marker is `execution_unresolved`, the
[authenticated audit](superpowers/specs/2026-12-07-apexes-futures-demo-native-authenticated-audit.md).
Review the three outputs offline with
[recovery review](superpowers/specs/2026-12-07-apexes-futures-demo-recovery-review.md).
A passing review does not authorize resume.

Remove the network block before any later step. Do not start a second
`execute` while the marker is armed.

### 3. Restart with open orders

A new session must not adopt an exchange order the durable owner does
not already know. Restart recovery that clears an unresolved marker
is **not** an implemented operator action (see drain and
cancellation). Do not delete the marker, release ownership by hand,
or point the Spot startup reconciler at this account.

What to record instead:

- If step 2 left a working owned order or exit 3, stay on the
  read-only inspection and authenticated audit path above.
- Attempting another `observe` or `execute` against that marker must
  refuse. Retain that refusal. A refusal is the successful
  observation for this step.
- Do not cancel the working order from the manual utility unless the
  halt section below has been separately approved. Absence of an
  order in one response is not proof it was never accepted.

### 4. Halt and flatten

Halt, for this operator, is the drain latch: stop new submissions
without dropping the private stream or the lease. SIGINT/SIGTERM
latch stop and do not cancel an in-flight owned transaction. See
explicit execution and drain and cancellation.

`cancel-owned-order` may cancel at most one owned order during
drain. It does not flatten a position and does not clear armed
ownership. There is no Futures-demo `Halt` with `flatten: true`.
Do not send the Spot engine flatten command at this account.

If a demo position is still open after the halt:

- Stop automated action and retain the operator report.
- A single reducing virtual order is allowed only when an operator
  has approved that one order, `--check` still shows the position,
  and the manual utility is invoked with explicit `--submit-demo`
  **and** `--reduce-only`, a new client id, and a notional inside
  the utility cap. That flag is the approval gate. Do not omit it,
  do not flip the position, and do not loop.
- Exit 2: query the same client id and stop.
- If the position remains, record flatten incomplete and leave it.
  Do not place a second order to "finish."

## Evidence

Keep artifacts in a private directory, mode `0600`, outside the git
checkout, CI, and issue comments. Never store API keys, secrets,
database URLs, or raw exchange bodies.

| Step | Retain |
|---|---|
| Identity | Product pin, host name used, binary SHA-256, and a statement that Spot and mainnet variables were unset. No secret material. |
| Manual `--check` and `--test-order` | Argv (no secrets), exit code, exact stdout bytes and SHA-256. |
| Flat startup | Preflight and `observe` stdout, exit codes, plan stdout SHA-256. |
| Websocket drop | Execute argv redacted to flags and digests, exit code, exact report, whether the network block was removed, then inspection and audit stdout with the exit codes fed to recovery review. |
| Restart refusal | The refusing command, exit code, and stderr diagnostic. Do not treat a missing stdout file as a clean release ([startup evidence](superpowers/specs/2026-12-06-apexes-futures-demo-startup-evidence.md)). |
| Halt / flatten | Drain report, and if a reduce-only order was approved, its client id, `--query` stdout, and whether a position remained. |

Synthetic or mocked output is not qualification evidence. Do not
label any file `production_qualified`.

## Abort

Stop the drill, keep what you already retained, and do not retry
automatically when any of these are true:

- HTTP 451 or any other venue block. Do not circumvent it.
- Any host other than `demo-fapi.binance.com`, or any use of Spot
  market data, Spot credentials, or mainnet.
- A missing confirmation pin, or a wish to skip `prepare-execute` /
  `check-runtime` / `observe` before `execute`.
- The flat-start account is not flat, or another writer is using it.
- Manual utility exit 2, operator exit 3, or an armed marker, until
  the read-only recovery path has been followed. Exit 3 is not a
  prompt to execute again.
- The next action would delete a marker, replay an order, release
  ownership, or invent a restart.
- Flatten would require more than the one approved reduce-only
  order, or that order's outcome is uncertain.

## After the drill

File the retained digests in the private operator record. Comment on
#825 with the evidence location and the four step results. Leave
#825 open until that authenticated evidence and the merged code
together meet its acceptance criteria. This runbook is not that
evidence.
