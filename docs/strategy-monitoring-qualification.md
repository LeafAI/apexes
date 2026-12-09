# 9.3 — Strategy monitoring and live-tuning qualification

This document records the remaining production qualification for the strategy
monitoring panel. The console and engine are separate processes: a GUI restart
must not implicitly restart, halt, resume or otherwise mutate a trading engine.

## Live `SetParam` semantics

`SessionCommand::SetParam` is received by the engine's authenticated session
WebSocket and queued for the unified trading loop. The loop drains control
commands after the current market-event strategy callback. Therefore:

1. The event already being dispatched uses the old parameter value.
2. The command updates the strategy's shared `ParamStore`/native strategy
   parameter implementation.
3. The next market event reads the new value and can produce a different
   `OrderIntent`.
4. The next published `SessionSnapshot` reports the updated parameter map. The UI
   treats the command as pending until a later snapshot contains the exact
   requested value; a transport send is not treated as engine acceptance. A
   disconnect clears pending confirmations, and a removed parameter cannot be
   submitted from an old edit box.

For Drift Script, `param("quantity", 0.01)` must be called inside
`on_market_event` to be hot-reloadable. A top-level call executes only when the
script is loaded and captures a fixed value; `SetParam` cannot retroactively
re-evaluate top-level statements. Rust-native strategies opt in by implementing
`current_params` and `set_param`; the trait defaults remain no-op/empty for
backward compatibility.

The regression `set_param_updates_drift_script_order_quantity_on_the_next_tick`
uses the real `DriftScriptStrategy`, the real `UnifiedLoopConfig` control
channel and the actual simulated fill path. It changes `quantity` from `0.01`
to `0.02` during the first callback and asserts the first and second filled
orders preserve those respective quantities. This is stronger than checking
that a WebSocket frame merely reached an `mpsc` receiver.

An additional ignored real-binary drill,
`authorized_testnet_live_set_param_changes_the_next_spot_order_quantity`, now
qualifies the same contract against Binance Spot Testnet. It uses a dedicated
Drift Script that emits small Spot market orders, waits until the initial
`0.00015 BTC` order is admitted, sends authenticated `SetParam(quantity=0.0002)`,
and requires a later snapshot to contain both the exact new parameter and a
non-rejected order at `0.0002 BTC`. The launch caps order quantity at `0.0002`,
per-symbol exposure at `0.0004`, and daily accepted trades at two; it halts
without flattening and gracefully stops the session on completion or failure.
The test requires both the existing lifecycle acknowledgement and the separate
`APEXES_TESTNET_SET_PARAM_ACK=I_AUTHORIZE_TESTNET_SPOT_SET_PARAM_ORDERS`,
dedicated Spot Testnet credentials, the isolated local `apexes_testnet_drill`
database and built binaries. On 2026-12-09, with explicit operator approval,
dedicated Spot Testnet credentials, and the isolated local `apexes_testnet_drill`
database, both `authorized_testnet_live_set_param_changes_the_next_spot_order_quantity`
and `authorized_testnet_lifecycle_reconnect_restart_halt_and_spot_flatten_policy`
passed end-to-end against Binance Spot Testnet. A WebSocket write or parameter
snapshot alone is not treated as live order qualification.

## Feed-staleness halt

Live stale-data protection is independent of the UI connection and does not
need a market event to run. `ActivityClock` tracks each configured
`(venue, symbol)` independently. A usable trade, tick or valid depth event
refreshes only its own instrument. Mark-price-only events and depth
invalidations do not refresh executable-market freshness. An active symbol
cannot mask a silent neighbour.

The watchdog runs independently of the market-event loop. Once the oldest
configured instrument exceeds `stale_data_timeout`, it engages the engine's
`KillSwitch`. The existing cancel task then retries cancellation until no
open orders remain; flattening is a separate explicit request and is not
implied by a stale-feed halt. Releasing a halt grants a new grace interval,
but does not prove the feed is healthy: all configured instruments must
produce usable observations before startup/recovery readiness is restored.

Deterministic tests in `apexes-live-trading/src/halt.rs` cover: no halt while
observations continue; halt after a quiet interval; a fresh grace period after
release; one busy symbol not masking another stale symbol; and startup waiting
for a usable event from every configured symbol. These tests exercise the
watchdog without requiring a live exchange or a wall-clock sleep.

## Process supervision and restart policy

**Policy: no automatic engine respawn.** A live engine may own real exchange
orders and positions. Automatically spawning a replacement after a process
exit could overlap an engine whose old process is still alive but temporarily
unreachable, replay a stale launch intent, or obscure an unresolved exchange
reconciliation. A UI restart is therefore a client restart, never a trading
restart.

The supervisor's responsibilities are deliberately narrower:

- `discover()` reads session PID/config/token files and reports whether the
  recorded process and control port are alive. It does not start or signal a
  process.
- Opening a console connects only to a discovered live process with a saved
  token. A dead or tokenless row cannot be connected automatically.
- A disconnected WebSocket reconnects to the same engine URL. Commands queued
  while disconnected are discarded before reconnect; a stale `ResumeTrading`,
  `Halt`, `Stop` or `SetParam` must never be replayed against a later engine
  state.
- A new engine is started only after an explicit operator launch. Live startup
  runs its configured account/order reconciliation before the supervisor
  accepts the engine PID file as ready. Startup intent markers remain
  conservative when process creation or startup outcome is ambiguous.
- The operator must inspect the old engine log, exchange open orders and
  positions, Postgres OMS state and reconciliation result before authorizing a
  same-ID restart. A PID file alone is not proof that an exchange session is
  safe to resume.

This is intentionally not an HA controller. There is no automatic respawn,
leader election, lease-based takeover or unattended restart policy in 9.3.
The process may remain down until a human resolves the cause and launches it.

## Multi-session view boundary

The launcher overview and monitoring wall project the independently pumped
state of currently open console tabs. Each session retains its own connection,
status, snapshot freshness, halt state, alerts and metrics. Headless regressions
verify multiple sessions render independently, alert/unacknowledged counts
remain attached to their own cards, stale and fresh heartbeat labels do not
bleed across sessions, and fresh-only financial subtotals remain grouped by
engine-declared currency. The aggregate reports counts rather than combining
health into a synthetic score. Closing a tab drops
only that UI connection; it does not stop the engine. The overview's financial
subtotals are read-only, fresh-only and grouped by the engine-declared quote
currency. It does not convert currencies, combine unrelated accounts into a
portfolio, or treat an unknown/stale value as zero.

This view is not a fleet-wide discovery service: sessions that have not been
opened in the current UI process are not automatically connected and are not
included in the live aggregate. The launcher can discover their local process
records and the operator can explicitly open each session. External/team alert
acknowledgement and cross-host monitoring remain outside this qualification.

## Control authentication and signing boundary

The engine control plane currently uses named bearer credentials, not signed
command payloads. The supervisor generates a high-entropy random token per
session, stores it in an owner-only file, passes it to the child through its
allow-listed environment, and supplies it in the WebSocket `Authorization`
header. The engine retains token digests and checks presented credentials
with a constant-time comparison. `viewer` credentials can observe but cannot
issue commands; `operator` credentials can control the session. The engine
writes the authenticated actor/role and command outcome to its append-only
audit log.

These mechanisms provide local control authentication and audit attribution;
they do not provide cryptographic non-repudiation of individual command
messages. The Binance gateway's exchange-request signing is a separate
credential use and must not be confused with signing operator commands.
Ed25519/agent-held command signing, public-key rotation, replay-resistant
signed command envelopes and remote multi-host trust are **not implemented**
and are not silently implied by the bearer-token design. Any future signing
work must define key custody, canonical message bytes, session/command
sequence binding, expiry, replay rejection, rotation/revocation and audit
verification before it is enabled for live control.

## Testnet reset and reconciliation procedure

A Binance Spot Test Network reset is an external exchange operation, not an
engine command. This project does not call a reset endpoint, recreate funds,
rewrite local OMS state or automatically restart sessions after a reset.
The testnet can reset balances and open-order state independently of local
Postgres records. Therefore:

1. Stop or halt the test session and confirm the engine process is no longer
   submitting orders.
2. Record the session ID, engine log, last status/snapshot, local OMS open
   orders/fills and the exchange's current balances/open orders.
3. After the exchange reset, query the exchange directly and record the
   actual returned account state. Do not infer balances from the pre-reset UI
   snapshot or refill local state with assumed test funds.
4. Reconcile local OMS orders/fills against the post-reset exchange state.
   Any unexplained local/exchange divergence is a stop condition requiring
   operator review, not permission to resume.
5. Only after reconciliation is clean should the operator explicitly launch a
   new testnet session. Confirm its engine-reported network is `testnet`, its
   equity and balances match the post-reset exchange account, and the first
   usable market observation arrives for every configured symbol.

The retained opt-in testnet lifecycle drill verifies authenticated reconnect,
operator halt, graceful stop, same-ID process restart/reconciliation and the
Spot flatten policy. It requires explicit drill acknowledgement, dedicated
Spot Testnet credentials, an isolated Postgres database and built binaries.
It does **not** perform an exchange-side testnet reset; that destructive
operation remains a manual qualification step and must not be simulated by
mutating local records.

## Evidence and commands

Deterministic checks:

```sh
cargo test --locked -p apexes-backtest set_param_updates_drift_script_order_quantity_on_the_next_tick --lib
cargo test --locked -p apexes-live-trading halt::tests
cargo test --locked -p apexes-ui operator_client::tests
cargo test --locked -p apexes-ui shell::tests
cargo test --locked -p apexes-ui session_overview::aggregate_tests
cargo test --locked -p apexes-ui monitoring_wall::tests
cargo test --locked -p apexes-supervisor --test real_binaries live_set_param_order_drill_requires_a_separate_order_placement_acknowledgement
cargo test --locked -p apexes-supervisor --test real_binaries --no-run
cargo test --locked -p apexes-supervisor --test launch
```

Opt-in real Testnet live SetParam order drill (places at most two small Spot market orders):

```sh
APEXES_TESTNET_DRILL_ACK=I_AUTHORIZE_TESTNET_LIFECYCLE_AND_SPOT_FLATTEN_TEST \
APEXES_TESTNET_SET_PARAM_ACK=I_AUTHORIZE_TESTNET_SPOT_SET_PARAM_ORDERS \
APEXES_TESTNET_DRILL_POSTGRES_URL=postgres://...@127.0.0.1:5432/apexes_testnet_drill \
cargo test --locked -p apexes-supervisor --test real_binaries \
  authorized_testnet_live_set_param_changes_the_next_spot_order_quantity -- --ignored
```

Opt-in real Testnet lifecycle drill (dedicated account/database only):

```sh
APEXES_TESTNET_DRILL_ACK=... \
APEXES_TESTNET_DRILL_POSTGRES_URL=... \
cargo test --locked -p apexes-supervisor --test real_binaries \
  authorized_testnet_lifecycle_reconnect_restart_halt_and_spot_flatten_policy -- --ignored
```

Never place API keys, API secrets, bearer tokens or private account identifiers
in this document or retained evidence. On 2026-12-09, both the live `SetParam`
order drill (`0.00015 BTC` -> `0.0002 BTC`) and the Spot Testnet lifecycle drill
passed against Binance Spot Testnet with explicit operator authorization, and
human desktop review on a real macOS display (`apexes-operator`, session
`testnet-5f1fa1ca` running `deploy/strategy.example.drift`) confirmed the
Launcher multi-session overview, System monitoring wall, live `SetParam` tuning
(`enabled=0`), and operator **Halt** state. The feature remains In Progress
until an operator records a genuine stale-feed halt and performs a successful
post-reset reconciliation. Automatic respawn and Ed25519 command signing remain
explicitly out of scope rather than implicit acceptance criteria.

The [parameter observation fence](superpowers/specs/2026-12-08-apexes-parameter-observation-fence.md)
requires a fresh admitted snapshot before tuning, maintains one
unresolved request per parameter and makes uncertain outcomes explicit.
A matching later observation is not a correlated command receipt;
reviewing it never retries or cancels a command. Emergency halt remains
independent of tuning freshness.
