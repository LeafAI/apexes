# Apexes operations runbook

Covers running the live engine and market-data gateway under Docker Compose,
what the safety machinery does, and how to respond when it trips.

## Quick start: a Binance Spot **testnet** session from the GUI

The Spot Test Network is a separate system from your Binance account: its own
keys, virtual funds, periodic resets. Use it first.

1. **Keys.** Log in at <https://testnet.binance.vision/> with GitHub and
   generate an HMAC key. Put it where the app can read it as environment
   variables, never in the launcher or a config file:
   `APEXES_CRED_BINANCE_MAIN_TESTNET_API_KEY` and
   `APEXES_CRED_BINANCE_MAIN_TESTNET_API_SECRET` (`binance-main` is the
   default credentials name; the network is part of the variable name, so
   testnet and mainnet keys can never be confused).
2. **Postgres** (order store): `docker compose up -d postgres`.
3. **Build:** `cargo build --release -p apexes-engine -p apexes-market-data-gateway -p apexes-ui`.
4. **Run:** `target/release/apexes-operator`. The launcher defaults to Testnet and
   conservative limits. Pick the symbols and strategy (`deploy/strategy.example.drift`
   is a trivial demo, not a recommendation), press **Launch on TESTNET**, then
   **Open console**.

The launcher starts a market-data gateway and an engine as **detached
processes**: closing the window never stops a session, and reopening the app
finds running sessions again. A launch only counts as started once the engine
has passed startup recovery; if it refuses, the launcher shows its log.
Everything the app starts is logged under `~/.apexes/` (`*.log`, mode 0600),
alongside a per-session control token it generates itself.

Gateways are per symbol set, not one per network: a session reuses a running
gateway that carries all its symbols (the smallest such one), otherwise a new
gateway starts for exactly its symbols, so a BTCUSDT session and an ETHUSDT
session run side by side and neither is restarted. Each engine receives only its
own symbols. Gateway files live in `~/.apexes/gateways/<network>-<id>.*`; files
of a gateway that has been dead for 10 minutes are tidied at the next launch.
Reuse also requires the current gateway executable's SHA-256 identity and a
verified process command line, so two checkouts with different builds do not
attach new sessions to each other's gateway. Existing sessions are not killed
during a build change. See the [gateway identity and upgrade contract](supervisor-gateway-identity.md) before manually cleaning up gateway files.

**Mainnet** is the same flow with the Network switched and the word `MAINNET`
typed to confirm. It trades real funds; do not use it until a testnet run has
behaved the way you expect.

### Binance changed its user-data API (2026-02-20)

The old listenKey user-data stream is gone (`POST /api/v3/userDataStream`
answers **HTTP 410**). Spot order updates now come from the WebSocket API's
`userDataStream.subscribe.signature`, which this system uses (HMAC keys work;
no Ed25519 is needed). If a session dies at startup with
`user-data subscription rejected`, the message carries Binance's own error
code (`-2015`: key, IP restriction or permissions; `-1021`: your clock is off).

### Network gotcha: a dead address in the testnet's DNS

`testnet.binance.vision` resolves to several addresses, and at the time of
writing one of them accepts no connections. A client that waits for it stalls
about 30 s per request, which turns signed requests into `-1021` (outside
`recvWindow`) rejections. The Binance client here connects with a 4 s
timeout per address so it moves on to a working one. If testnet requests are
slow or failing with `-1021`, test `curl -w '%{time_connect}' https://testnet.binance.vision/api/v3/ping`
a few times first.

## Binance USD-M Futures demo (separate native operator)

The dedicated Futures demo operator is distinct from the Spot GUI and
the generic engine deployment. Build and stage the exact native binary
for the local host, then run the explicit plan/prepare/observe/execute
workflow with independently reviewed account, database and risk pins.
See [native deployment](superpowers/specs/2026-12-06-apexes-futures-demo-native.md).
For a portable private configuration and offline native preparation before
any authorized setup, see the [rehearsal workspace](superpowers/specs/2026-12-07-apexes-futures-demo-rehearsal-workspace.md).
The deployment path does not qualify authenticated trading or enable
mainnet Futures. When an authorized demo network is available, follow
[authenticated qualification](futures-demo-qualification-runbook.md).
That checklist does not itself qualify a session or enable mainnet.

The [demo-only Drift example and reduction boundary](superpowers/specs/2026-12-07-apexes-futures-demo-drift-reduce-only.md)
exercises one explicitly enabled opening and one reduce-only request; it is nontrading by default.

## Deploy

```sh
cp deploy/launch-config.example.json deploy/launch-config.json   # edit instruments, mode params
cp my-strategy.drift deploy/strategy.drift

# Named, role-scoped control tokens (>= 16 chars each); at least one of these
# two is REQUIRED for live. Operators may send commands; viewers are read-only.
export APEXES_CONTROL_TOKENS="alice:operator:$(openssl rand -hex 24),bob:viewer:$(openssl rand -hex 24)"
# export APEXES_CONTROL_TOKEN=$(openssl rand -hex 32)             # legacy single shared operator token
export APEXES_GATEWAY_TOKEN=$(openssl rand -hex 32)               # recommended
export APEXES_NETWORK=testnet                                     # testnet | mainnet; gateway AND engine must agree
export APEXES_CRED_BINANCE_MAIN_TESTNET_API_KEY=...               # credentials_ref "binance-main", per network
export APEXES_CRED_BINANCE_MAIN_TESTNET_API_SECRET=...

docker compose up -d                       # postgres, clickhouse, market-data-gateway
docker compose --profile live up -d engine # the live engine
```

Ports are published on `127.0.0.1` only: engine `9100`, gateway `9001`. The
default engine listener remains loopback HTTP. Before remote exposure, use
either the qualified mTLS edge/VPN or enable the engine's native mTLS listener
with all four `APEXES_ENGINE_TLS_*_FILE` settings (see `docs/network-mtls.md`).
The market-data gateway still requires its separately qualified network
boundary; do not expose either upstream directly.

### Environment

| Variable | Used by | Meaning |
|---|---|---|
| `APEXES_CONTROL_TOKENS` | engine | `name:role:token[,...]` bearer tokens for `/session/ws` and `/metrics`; `role` is `operator` (may send commands) or `viewer` (read-only). Tokens must contain at least 16 visible ASCII characters; names are unique and appear in the audit log. Every credential must be distinct, including the legacy shared token. |
| `APEXES_CONTROL_TOKEN` | engine | Legacy single shared operator token (audited as `shared`). Combine with, or use instead of, the above. **Live sessions refuse to start with neither.** |
| `APEXES_CONTROL_TOKEN_ROTATIONS` | standalone engine / compose | Optional startup-only overlapping replacements: `name:token[,...]`, one per existing named actor, inheriting its role. An explicitly empty value is invalid. All primary, shared and replacement credentials must be distinct. Unset after promoting replacements into the primary configuration. Supervisor-created sessions do not inherit it. |
| `APEXES_AUDIT_LOG` | engine | Append-only JSONL audit trail (default `~/.apexes/audit-<session>.jsonl`). **Live sessions refuse to start if it cannot be opened.** New Unix audit files are created with mode 0600 (subject to umask). Secure the existing file and its parent directory yourself; existing modes are not changed. Monitor `FAILED to write audit record` errors: a record may be incomplete, and control actions are not rolled back. |
| `APEXES_ENGINE_BIND` | engine | Listen address (default `127.0.0.1:0`; the image sets `0.0.0.0:9100`). |
| `APEXES_GATEWAY_TOKEN` | gateway, engine | Bearer token for the gateway's `/market`; the engine sends it. |
| `APEXES_POSTGRES_RUNTIME_ROLE_REQUIRED` | UI, supervisor, engine, compose | Set exactly `1` after separately migrating the dedicated `apexes` schema and granting its DML-only runtime role. Runtime startup then refuses migration owners, superusers and excessive/missing grants; unset/`0` keeps the migration-capable development path. |
| `APEXES_NETWORK` | compose | `testnet` or `mainnet`: passed to the gateway as `--network`. Must equal the launch config's `network`. Required (no default). |
| `APEXES_CRED_<REF>_<NETWORK>_API_KEY/_SECRET` | engine | Exchange credentials for `credentials_ref` on that network, e.g. `APEXES_CRED_BINANCE_MAIN_TESTNET_API_KEY`. The network is part of the name; the old un-suffixed names are no longer read. Testnet keys come from `https://testnet.binance.vision/` (GitHub login), not from your Binance account. |
| `RUST_LOG`, `APEXES_LOG_FORMAT=json` | all | Log filter / JSON lines. |

## What happens at startup (live)

1. Tokens and the audit log are validated (refuse otherwise).
2. Local open orders are reconciled with the exchange. Orders the exchange
   never received are marked `Rejected` after 60 s; fills missed while down are
   recorded.
3. The engine **refuses to start** (non-zero exit) if the exchange has open
   orders it has no record of, open orders that were **not placed through this
   system** (e.g. entered by hand — cancel them first), or a local order that
   cannot be resolved.
4. Balances and positions are then read from the exchange and seed the ledger;
   `initial_balances` in the launch config is ignored in live mode.

A refusal under `restart: unless-stopped` retries with Docker's backoff. If
`docker compose ps` shows the engine restarting, read its logs
(`docker compose logs engine`) — do not just wait. Typical causes: an order
placed manually on the account (cancel it), credentials/API outage, Postgres
down.

## Kill switch

Engages automatically when no market data arrives for
`stale_data_timeout_secs` (launch config), or manually with a `Halt` command on
`/session/ws`. While engaged: all new orders are rejected, every open order is
cancelled (retried until none remain), strategy dispatch is paused.
`/healthz` stays 200 (do **not** restart a halted engine — it loses nothing, but
it is not a fault); `/readyz` returns 503.

```
# message frames are JSON; authenticate with the Authorization header
{"type":"Command","Halt":{"reason":"operator: investigating"}}
{"type":"Command","Halt":{"reason":"exchange incident","flatten":true}}
{"type":"Command","ResumeTrading":null}
```

Resuming never happens automatically. Managed live sessions require
reconciliation and restart after halt; only legacy unmanaged sessions
can release with `ResumeTrading`.

### Flatten

`"flatten":true` additionally **closes open futures positions** once the
cancel-all sweep has finished: opposite-side market orders sized from the
exchange's own position report (not the local ledger), re-polled every 2 s
for up to 10 rounds, never re-ordering a symbol whose closing order is still
working. These orders deliberately bypass the halt and the pre-trade risk
checks — reducing exposure must not be blockable.

- Spot balances are **not** sold: they are holdings, not exposure, and
  liquidating them is a decision for you.
- If it cannot finish (exchange errors, a position in a symbol missing from
  the launch config, rounds exhausted) the engine logs
  `flatten INCOMPLETE -- positions still open` and
  `apexes_unflattened_positions` stays above zero: **close them manually**.
- The automatic stale-data halt does not flatten (a dead feed is a poor moment
  to fire market orders unattended); send a `Halt` with `flatten` if you want it.
- **After a stale-data halt a managed live engine stays halted until you
  reconcile and restart**, even once data is flowing again. In-process
  Resume is refused for managed sessions; feed recovery alone cannot grant
  new trading authority. The gateway now
  replaces a connection that goes quiet for 30 s (trades: 120 s) by itself, so the
  feed normally recovers within a minute; if the halt reason shows a long gap, check
  the gateway log for `the connection looks dead, reconnecting`. A gateway that was
  started **before** this fix cannot recover from a silent connection: stop it and
  its sessions and start them again.

## Operator shutdown policy

There are three deliberately different operations. None implies that the
account is flat.

| Command | New submissions | Resting orders | Positions and Spot holdings |
| --- | --- | --- | --- |
| `Stop` (legacy console/launcher/supervisor) | Engine exits | May remain at venue | Unchanged by Stop |
| `StopAndCancel` (managed live console/API) | Immediately blocked | Cancel managed orders, require scoped empty readback before exit | Unchanged |
| `Halt { flatten: true }` | Blocked | Cancel managed orders | Explicit futures closing attempt; never sells Spot holdings |
| `UnwindSpot { symbol }` | Blocked | Cancel managed orders | Explicit Spot unwind of tracked strategy inventory (`symbol: null` unwinds all) |

`Stop` remains the process lifecycle operation for backwards compatibility
and for deliberate interrupted/recovery checkpoint workflows. It is not a
cancel instruction. The operator and launcher confirmation state this
explicitly. Do not assume a stopped process is a clean exchange account.

Use **Cancel + stop…** in a connected managed live console, with an operator
token and a second confirmation, for an orderly cancel-only shutdown. The
same authenticated WebSocket command is:

```json
{"type":"Command","StopAndCancel":null}
```

The endpoint refuses paper/backtest, startup recovery, and a session with
a prior flatten request. It latches a managed halt without waiting for
market ticks. A later flatten request is refused; an already requested
flatten must be assessed separately. The worker retries cancellation and
fresh readback of every configured product: the local in-memory and
durable working-order sets must be empty, and both qualified known-order
and foreign-order queries must succeed with empty results. A missing
capability, foreign order, unresolved cancellation, failed read or lost
inventory lease keeps the engine halted, not successfully stopped.
Foreign orders are never cancelled by the worker. The operator may
inspect the account and resolve them independently. The engine status
reason indicates pending scoped cancellation readback.

For stale-market-data halts, `LiveConfig.stale_data_halt_policy` defaults to
`StaleDataHaltPolicy::HaltOnly` (latch halt and cancel working orders without
flattening). `StaleDataHaltPolicy::HaltAndFlatten` must be explicitly configured
to trigger derivative flattening on a stale-data halt. Spot positions are never
sold by `Halt { flatten: true }` or `HaltAndFlatten`; use an explicit
`{"type":"Command","UnwindSpot":{"symbol":null}}` command when an operator
intends to unwind strategy-tracked Spot inventory.

When the readback completes, the existing out-of-band stop path exits
even with no market events. A natural stream end or explicit legacy Stop
that interrupts an incomplete cancel-and-stop exits with an error, not
a successful cancellation claim. A process kill or crash cannot guarantee
cancellation; normal startup reconciliation is still required. This is
only a scoped observation using the gateway's supported product routes,
not an atomic account-wide exchange snapshot, permission to submit,
or a guarantee that an external actor cannot place orders after readback.

**Spot unwind policy:** do not add a bulk sell-all operation. Spot assets
may include long-term holdings and assets outside the session's owned
inventory. An operator who intends to sell a specific owned quantity must
use the existing explicitly confirmed, risk-checked manual Spot order
workflow in a reconciled live session; no bypass or automatic sale is
introduced. Futures flatten remains explicit. Automatic stale-data halt
blocks new orders and retries cancellations, never triggers unattended
market flatten; stale prices are not a basis for automatic liquidation.

## Operator console

`apexes-operator` is a desktop console for a running engine: connection and
halt state, equity/PnL, positions (with margin ratio), open orders, balances,
editable strategy parameters, and the controls.

```sh
APEXES_CONTROL_TOKEN=<an operator or viewer token> \
  apexes-operator --engine ws://127.0.0.1:9100/session/ws
```

(Use the environment variable, not a `--token` argument: command lines are
visible to other users of the machine. The engine port is published on
`127.0.0.1` only; reach a remote engine through an SSH tunnel or VPN.)

What it does and does not let you do:

- **HALT TRADING** is one click, always available to operators: stopping must
  never be behind a dialog. **Resume trading**, **Halt + flatten** and **Stop
  session**, and **Cancel + stop** ask for a second, explicit confirmation,
  and say what they will do.
- A **viewer** token sees everything but every control is disabled; the engine
  enforces this too (a modified client is refused and the attempt audited).
- Nothing is sent while disconnected, and anything clicked against a dead link
  is discarded on reconnect, so an old click can never fire later.
- A red **TRADING HALTED** banner shows the reason (and when a flatten is in
  progress); an amber **NO CONNECTION** banner means everything below it may
  be out of date; **snapshot Ns old** turns amber after 5 s. The engine only
  pushes snapshots as market data arrives, so an old snapshot usually means a
  stalled feed, which is exactly when the halt state above still updates.
- A console that connects late shows the engine's last known state
  immediately. "Waiting for the first snapshot" means the engine has not
  pushed a real one yet (it never shows a fake all-zero account).

The window has a **Launcher** tab (start, find, stop sessions) and a **Console**
tab (this section). The console always opens with a banner from the *engine's
own* report: `TESTNET (virtual funds)`, `MAINNET - REAL FUNDS`, or
`ENVIRONMENT UNKNOWN` if the engine says nothing (never assume testnet). Below
the controls is an **Evaluation** view: an equity timeline with its running
peak, PnL, drawdown, exposure, fees, trades, time in market, and how close each
risk limit is to being hit (amber from 70 %, red from 90 %). Live sessions
carry pre-trade risk limits (order size/notional, position size, trades per
day) that are required in the launch config; an engine will not start without
them.

`apexes-operator --engine ws://...` still opens just the console, for an engine
started elsewhere.

Not in the console yet: placing or cancelling individual orders, editing risk
limits, and watching several sessions at once.

## Monitoring

The operator desktop also provides a read-only multi-session telemetry wall; see [monitoring-wall.md](monitoring-wall.md) for scrape authentication, freshness semantics and displayed rates.

Prometheus scrapes `http://<engine>:9100/metrics` (send
`Authorization: Bearer <any valid token, viewer included>`). Ready-to-load rules are in
`deploy/prometheus/alerts.yml` (same thresholds as below). An importable Grafana dashboard is in
`deploy/grafana/apexes-engine.json` (Dashboards → Import; pick your Prometheus
data source).

### Opt-in local monitoring overlay

Use the same Compose project as the engine. This overlay does not start the engine,
gateway, or databases when explicitly starting just the two monitoring services.
Prepare the following files **outside the repository**: a viewer-only engine bearer
token (the exact token already configured for the engine, not its name or role),
a strong unique Grafana admin password, and a new generated dashboard JSON.

```sh
# Set absolute paths to your existing private credential files.
export APEXES_MONITORING_TOKEN_FILE=/absolute/path/metrics-viewer-token
export APEXES_GRAFANA_PASSWORD_FILE=/absolute/path/grafana-admin-password
export APEXES_MONITORING_DASHBOARD_FILE=/absolute/path/apexes-engine.json
python3 scripts/prepare_monitoring_dashboard.py "$APEXES_MONITORING_DASHBOARD_FILE"

# APEXES_NETWORK must match the separately configured engine.
export APEXES_NETWORK=testnet
docker compose -f docker-compose.yml -f docker-compose.monitoring.yml \
  --profile monitoring up -d prometheus grafana
```

On native Linux, file-backed Compose secrets are bind mounts: permissions must
allow the Prometheus image's non-root user (UID 65534) to read the viewer token
and Grafana's user (UID 472) to read its initial admin password. Keep these files
private (for example, a restricted directory and 0400 files owned by the respective
container UIDs, or equivalent ACLs). Docker Desktop and rootless UID mappings
may require different ownership; verify the actual container can read its file.
The generated nonsecret dashboard must also be readable by Grafana. The
preparation helper checks the bounded repository JSON source and expected
Prometheus dashboard/target identities before generating output. It publishes
a complete synced 0644 file via an exclusive same-directory hard link, never
overwriting an existing file or symlink. The immediate source and output
parents are pinned without following symlinks; the writer retains the
original descriptor through a final exact-byte read and parent directory
sync, refusing observed name or identity changes. Use trusted directories
and ancestors on a local filesystem supporting hard links and directory
sync. A crash may leave a staging file, and a post-publication failure
retains the final output for inspection; use a fresh path for retry. This
is not an atomic filesystem snapshot or a guarantee against hardware
failures or untrusted directory writers. This is structural validation, not Grafana
runtime rendering or PromQL qualification. Never use
operator or exchange credentials for scraping. Do not put tokens or passwords in
the dashboard, environment values, Compose command line, or version control.
Grafana's password file initializes a **new** database only; rotate existing
Grafana credentials using its authenticated administration workflow.

Open http://127.0.0.1:3000 (admin login, provisioned Apexes dashboard) and
http://127.0.0.1:9090/targets (Prometheus). The ports bind to loopback only;
use a trusted local host, as Prometheus has no UI authentication. Prometheus
scrapes the same-project `engine:9100`; a missing engine, an invalid token or
a disconnected engine yields a failing scrape rather than simulated data.
Engine startup remains a separate explicit operation. Avoid exposing these ports
to an untrusted network; remote access requires a separate secure deployment.

Stop only monitoring with the same Compose files and profile, using
`stop prometheus grafana`, not `down` (which can affect the rest of the project).
Data is persisted in named volumes; retention is 15 days for Prometheus.
Alert rules evaluate locally; this overlay does **not** deliver notifications
to an external pager. External alert routing and production degraded-service drills remain open. Run `bash scripts/check_monitoring.sh` for configuration,
dashboard transformation and synthetic alert tests (no trading services are started).

### Missing monitoring telemetry

The required engine job pages after one minute without any observed `up`
series (`ApexesEngineTargetMissing`). A present target with `up=0` instead
uses the existing scrape-failure alert. For successful scrapes, the engine
feed idle gauge and both gateway feed idle/stream-active gauges must be
present with samples no older than 45 seconds. Missing or stale required
metrics for one minute page per instance, not across an aggregate.
Recovery clears the alert at the next evaluation. The optional gateway
job does not page solely because it is absent; once configured and observed,
its failed scrape or incomplete feed metrics are actionable.

Prometheus lookback and stale-marker behavior affect when a removed target
becomes absent. These rules do not establish exchange connectivity, detect
all missing metrics, or monitor Prometheus itself. Inspect scrape discovery,
credentials, exporter logs and metric freshness before interpreting a healthy
scrape as healthy service. Synthetic `promtool` tests cover absence, failed
scrapes, stale telemetry, recovery and independent instances; external alert
delivery and production degraded-service drills remain unqualified.

### Optional gateway metrics

The gateway's `/metrics` route is absent by default. Configure
`APEXES_GATEWAY_METRICS_TOKEN_FILE` with the path of a private file
containing a separate random bearer token (at least 16 visible ASCII
characters; a terminal newline is accepted). Invalid configured files
refuse gateway startup. The token does not change `/market` authentication,
and must be different from the market-stream and engine tokens. Healthz
remains an unauthenticated liveness check.

For Compose, use the existing two monitoring files plus
`docker-compose.gateway-metrics.yml`. Set the host path to the new
secret before invoking Compose:

```sh
export APEXES_GATEWAY_METRICS_TOKEN_FILE=/absolute/path/gateway-metrics-token
docker compose -f docker-compose.yml -f docker-compose.monitoring.yml \
  -f docker-compose.gateway-metrics.yml --profile monitoring config --quiet
```

The secret file must be readable by both the gateway's non-root
container user and the Prometheus user, using restricted ownership
or ACLs appropriate to your Docker UID mapping. Do not make it
world-readable or commit it. During an approved maintenance window,
recreate the gateway using the three Compose files and then recreate
Prometheus with the same overlay. Do not restart a gateway serving a live
session without coordinating recovery; a monitoring-only start does
not start or reconfigure the gateway. After the restart, verify that
`apexes-gateway` is UP at Prometheus /targets. The Grafana engine
dashboard remains unchanged; inspect gateway metrics in Prometheus.

The gateway reports aggregate, per-process counters (no symbol/user labels):
received provider events, accepted broadcasts (including those with no
receivers), rejected depth events, active/total WebSocket handlers,
lagged clients and skipped receiver events. The stream-active gauge
tracks the forwarding task, not proof of exchange transport connectivity.
Idle seconds use monotonic time since the stream start or last accepted
event; they cannot establish per-symbol freshness. Scrapes are
observations of individual atomics, not transactional snapshots.
Gateway-down, inactive forwarding, idle and client-lag alerts evaluate
locally; no notifications are routed. These signals do not replace the
engine's own safety checks.

| Condition | Metric |
|---|---|
| Halted | `apexes_kill_switch_engaged == 1` |
| Positions left open after a flatten | `apexes_unflattened_positions > 0` for > 1 min while halted |
| Stream down | `apexes_stream_connected == 0` for > 1 min |
| Reconnect storm | `rate(apexes_stream_reconnects_total[10m]) > 3` |
| Feed stale | `apexes_market_data_idle_seconds > 15` |
| Missed state | `increase(apexes_reconcile_changes_total[1h]) > 0` (push stream dropped events) |
| Reconcile failing | `increase(apexes_reconcile_runs_total{result="error"}[10m]) > 0` |
| Rejects / uncertain | `rate(apexes_orders_submitted_total{result=~"rejected|uncertain"}[10m])` |
| Rate limited | `increase(apexes_rest_rate_limited_total[10m]) > 0` |
| Order latency | `histogram_quantile(0.99, apexes_order_submit_latency_seconds_bucket)` |

## Audit log

`docker compose exec engine cat /var/lib/apexes/audit.jsonl` — one JSON object
per line: `ts`, `actor` (the token's name, e.g. `alice`; `shared` for the
legacy token; `anonymous` for rejected requests), `action` (`ws_connect`,
`command`, `command_denied` for a viewer's attempt, `unauthorized_request`),
`detail`.
It lives on the `apexes-engine-data` volume; back it up.

## Not covered yet

High availability / failover, TLS/mTLS, KMS-held keys, and
post-trade compliance reporting are tracked in the production-readiness epic.

### Trading decision diagnostics (F00.02)

Engine and supervisor-launched sessions can emit structured decision traces
to the existing session log. Set `APEXES_LOG_FORMAT=json` and
`RUST_LOG=info,apexes::decision=debug` before launching the engine or
supervisor. Use INFO for order-producing decisions only; DEBUG records
zero-intent and paused decisions as well, which can be high-volume.

Filter JSON log records by target `apexes::decision`. The fields
`run_id`, `event_seq` and `intent_ordinal` identify a decision/intent;
`order_id` joins later fills and `parent_id` joins EMS child orders.
`ledger_result` distinguishes applied fills from ledger failures.
Supplemental exchange fills do not have a causal event sequence.
Reason codes are allowlisted rather than raw exchange error messages.
Logs contain trading data: restrict access and manage retention. A ledger
failure requires reconciliation; the diagnostic record alone does not repair
account state.

### Binance exchange clock (F01.01)

Signed REST and gateway-managed Spot WebSocket requests use a cached
server-time sample (per API family, refreshed on demand every 60 seconds).
The default receive window is 5000 ms. To override it for engine,
supervisor or compose launches, set `APEXES_BINANCE_RECV_WINDOW_MS`
to a valid integer from 1 through 60000. Prefer the default unless a
measured requirement justifies a change.

Look for `Binance server clock synchronized` with `family`, `rtt_ms`
and `offset_ms`. A failed or stale preflight prevents the signed
request from being sent; retries of clock sampling are throttled.
An explicit HTTP 400 / -1021 rejection permits one re-signing retry
using the same client order ID. A timeout or ambiguous response is not
permission to retry an order. Reconcile it before taking further action.
The clock layer does not guarantee recovery when network delays exceed
the receive window, and does not replace the session health controls.

### Reliable order submission (F01.02)

The OMS persists the client UUID and submission state before sending an
order. Inspect the existing order ID, exchange order ID and submission
state when investigating an interrupted or timed-out submission.
Submitting and Uncertain orders without a known exchange ID block further
orders (including flatten attempts) for that venue/asset class/symbol.
Reconciliation looks up the original client ID; it never issues a
replacement submission. A negative lookup does not release the guard,
regardless of how old the order is.

If an unresolved order persists, investigate the exchange's order/fill
history and account balances before attempting manual recovery. Do not
blindly delete the record, mark it rejected, or resubmit. A prior version
may already have marked a lost-acknowledgement order rejected; the migration
does not infer its actual exchange outcome. Account-wide risk and
operator-assisted recovery are later enhancements.

### Market-data recovery (F01.03)

Live staleness monitoring tracks the worst age of configured venue/symbol
pairs, not just aggregate activity. A heartbeat timeout, malformed frame,
relay queue overflow, lost broadcast events or explicit depth invalidation
can halt normal submissions even when another symbol is active. Inspect
the kill-switch reason and market-data idle metric. The gateway attempts
reconnection with bounded backoff, sends cached validated depth snapshots
on reconnect, and resumes incremental updates. Reconnection does not
automatically authorize new trading. Check data freshness, depth, open
orders and positions before releasing the halt; do not release it merely
because a socket has reconnected. Binance testnet depth remains unavailable.
Full operator recovery gating is planned in F01.05.

### EMS database outage and recovery (F01.04)

The live EMS uses a durable-backed POV index and bounded worker rather
than querying PostgreSQL on each inactive trade. A database probe failure,
queue overflow/staleness or child persistence failure latches an EMS
fault and engages the shared OMS halt. The market-event loop remains
available for monitoring. Do not release the halt simply because the
database is reachable again. Reconcile the original OMS client IDs,
exchange orders/fills and parent_order_children records before restart.
A parent_orders row with dispatch_pending=true may represent an accepted
child whose acknowledgement could not be recorded. The engine refuses
automatic EMS recovery in that case. Do not blindly clear the marker or
resubmit: determine the actual outcome and reconcile the record first.
The marker is not a complete cross-process attribution ledger. Explicit
session recovery controls are planned for F01.05.

### Managed live session health (F01.05)

The live engine reports Initializing, Reconciling, Running, Degraded and
Halted independently of market snapshots. /readyz returns 503 until
recovery and usable market data for every configured venue/symbol are
established; /healthz remains a liveness endpoint. The PID readiness
marker is published only after the startup gate passes. An unspecified
live staleness limit defaults to 30 seconds.

A fault or operator halt latches the session and blocks new ordinary
orders. Reconnection alone is not sufficient to authorize trading.
Halted means the cancel sweep completed, not necessarily that the
account is flat. For this iteration managed ResumeTrading is refused
even for a manual halt. Check the reason, reconcile exchange orders,
fills, balances, positions and EMS pending dispatches, then explicitly
restart only after reviewing the results. A fresh session repeats
startup recovery; the health latch itself is not persisted across
processes. Pause and Resume of strategy evaluation remain independent.
The existing explicit flatten procedure is unchanged; never infer a
safe flatten quantity from an unresolved order outcome.

### Persistent spot position recovery (F02.01)

The live engine restores strategy-owned spot quantity and weighted average
entry price from durable order/fill history. Account balances are fetched
separately; historical fills are not applied to wallet balances twice.
Use one dedicated PostgreSQL schema per credential, network, strategy
and configured instrument set. The owner binding is independent of the
ephemeral session ID. A second managed engine using the same schema is
refused; loss of the ownership lease halts new ordinary trading.

For initial recovery, reconcile and explicitly resolve any working orders
or relevant locked funds before starting. Do not interpret wallet holdings
as strategy inventory. Missing inventory, incomplete history, unowned
sales or conflicting ownership refuse startup. A pre-existing unbound
database requires audited migration from exchange history; do not delete
orders/fills or blindly set the owner marker. Credential changes and
instrument-set changes also require review. Automatic legacy adoption,
continuous reservations and account-wide coordination are not implemented
in this iteration. Existing data is preserved.

### Authoritative fill reconciliation (F02.02)

Managed Spot sessions verify cumulative execution quantity and persist
fills and order status atomically. Repeated partial fills and executions
that race with cancellation are included in the durable journal.
Ordinary order submission waits for ledger acknowledgement. Contradictory
or incomplete exchange evidence, late executions preceding applied
history, or rejected ledger applications latch session health.
Do not treat an acknowledgement failure as a rejected exchange trade;
inspect persisted fills, exchange order/trade history and wallet balances.
Reconcile the discrepancy and restart explicitly. Startup reconstructs
from the complete durable journal; the acknowledgement watermark is
process-local. Do not delete records or advance the cursor manually.
Automatic historical pagination and online cost-basis correction remain
outside this iteration.

### Spot fee and P&L attribution (F02.03)

The report and evaluation snapshot expose spot_pnl by symbol and quote
unit, including gross realized/unrealized contribution, native fee
amounts, execution-time cost, marked fee value, fee revaluation and net
contribution. The operator details group these by quote currency.
Never subtract fees again from already fee-adjusted wallet equity.
Untracked fee assets are reported as external costs, not fictitious
wallet balances. Unpriced costs are unknown, not zero.

Base fees use the execution price and quote fees use unit value. A
third-asset conversion requires an observed direct same-venue pair at
or before execution, at most five minutes old, retained in bounded
history. If that observation is unavailable, historical fee valuation
remains unknown; current marked P&L may be priced separately. Current
marks are latest observations rather than a synchronized account
snapshot.

The live engine now also publishes lifetime_spot_pnl from the bound
durable fill journal. A separate worker resolves missing direct Binance
Spot conversions using public exchangeInfo and closed one-minute klines,
persisting the fee asset, quote asset, observation timestamp and rate on
each fill. It reuses immutable evidence on restart and obtains separate
fee-only marks without exposing new assets to strategy execution.
The console labels lifetime net contribution, fee cost, journal fill count
and mark timestamp separately from session P&L. An unavailable pair
or price remains unpriced; no stablecoin parity or future candle is
assumed. This is journal contribution, not lifetime tax basis or proof
of all external account funding. The refresh scans the journal and
limits each cycle to 16 historical lookups and 32 direct mark pairs;
large-history performance and multi-hop conversion are not qualified.
The worker does not retroactively rewrite session-only attribution.

### Protective exits (F02.04)

A verified, immediate fixed-route Binance Spot market sell within
strategy-owned long inventory is exempt from daily count/volume and
position-ceiling entry budgets. It still counts as an accepted order.
Per-order limits, equity floor, other configured risk checks, market
rules, unresolved orders, ledger acknowledgement and health gates
remain active. Managed sells require durable owned inventory and
exchange free base balance; an inventory shortfall latches health.
Do not treat an unrelated wallet balance as strategy inventory.
Managed Spot flatten cannot bypass health. Native derivative reduce-only
protection and continuous fee-aware reservations are not provided here.

Trend Guard evaluates stop-loss, take-profit and disabled-state exits
before entry warm-up and spacing. Trend exits require ready fast/slow
indicators; the independent exit_retry_trades parameter (default five)
paces repeated exit attempts. A working order still prevents another
order. Reconcile and explicitly restart a halted managed session rather
than attempting to override its safety gates.

### Dynamic managed Spot rules and reservations (F02.05)

Managed market and limit orders are conformed against current exchange
filters at OMS submission, with fresh spendable wallet balances and
notional validation. Missing metadata or a failed preflight refuses the
order. Orders sharing a spend asset cannot overlap while a reservation
is active; pending proceeds are not treated as spendable. Buy reserves
use estimated notional plus one percent headroom, not a hard price or
fee cap. The durable inventory and fill acknowledgement guards remain.
EMS children must already match current lot size; a rounded child is
refused rather than contradicting its parent's dispatch record.
Reservations are persisted with the pre-dispatch order record and restored
by the OMS after restart. Terminal reconciliation releases the active
reservation but retains its audit evidence. Unknown recovered reservations
block submission; the managed engine still requires quiescent startup.
Cumulative execution spend including spend-asset fees is checked against
the original reservation. An overrun preserves actual fills and durably
latches a fault. Review orders, executions, fees and wallet balances
before any audited recovery; no automatic breach-clear path is provided.
Managed Spot market-buy intents now use bounded LIMIT IOC rather than
unrestricted MARKET. The cap is the last observed price rounded down to
the valid tick; base quantity never increases. Persist the cap before
dispatch, keep the original client ID, and reconcile partial execution or
expiry before releasing capital. There is no slippage allowance: a buy
can expire without filling. Principal is bounded by quantity times cap;
the current undiscounted account commission rate replaces the fixed
1% quote-fee headroom. Any above-cap fill or
cumulative reservation breach is recorded and durably halts trading.
No fallback to MARKET or stop-order/derivative extension is supplied.

Managed Spot preflight now reads signed account commission rates for
the symbol. Missing or malformed evidence refuses submission. The
OMS budgets using the larger of combined maker/taker rates for the
order side, including standard, tax and special fees, with no discount
assumed. The rate, local observation time and possible discount asset
are persisted with the pre-dispatch reservation. A possible discount
asset is held exclusively against competing working orders until
terminal reconciliation; a possible base-asset fee on sales must fit
owned and free inventory. Cross-symbol managed base fee attribution
is refused. Legacy working orders without commission evidence block
new submissions until reconciled. A full sale of the discount asset
may require disabling the discount or reducing the sale quantity.
External fee-token quantities are not numerically reserved; discounts
may fall back to received-asset charges. Rate changes, actual fee
rounding and future conversion prices remain uncertain. Actual spend
breaches still halt durably.

Managed EMS parents now reserve a whole Spot budget before scheduling.
The parent holds its spend, receipt and potential discount assets
exclusively against competing parent and direct orders. The admission
quantity must satisfy current single-order filters exactly. A child
revalidates current rules, free funds, fees and risk, and consumes its
reservation and submitted quantity from the durable parent budget in
the same transaction as the child's pre-dispatch OMS record. The
allocation is conservative: cancelled, rejected or partially filled
children do not restore budget automatically. Completion still means
all intended slices submitted, not all filled. Release is requested
only after terminal scheduler status; working children retain the lock,
and pending ledger acknowledgement continues to block submissions.
Recovery verifies the scheduling journal against the allocation and
linked durable orders. Missing evidence or unresolved dispatch stops
recovery; a crash before parent insertion can leave an orphan lock
that needs audited reconciliation. Do not clear it automatically.

### Simulated execution fees (F03.01)

Backtest and paper launch JSON accepts optional `simulated_fees`:

```json
{"simulated_fees":{"kind":"flat","maker_bps":"5","taker_bps":"10"}}
```

Other policies: `{"kind":"zero"}` and
`{"kind":"binance_spot_vip","tier":4}` (only Binance Spot instruments).
One basis point is 0.01%; rates must be nonnegative and below 10,000
bps, and VIP tiers must be 0–9. Missing policy preserves legacy zero
fees and the console explicitly labels it. Do not interpret a zero-fee
run as an economically realistic result. Reports contain the frozen
rates for configured venues; old reports lacking this field have
unknown assumptions. Live sessions reject any simulated fee policy;
actual exchange fill commissions remain authoritative. The cost model
does not add an artificial spread or causal latency in this increment.

### Simulated liquidity and expiry (F03.02)

Backtest and paper market orders consume remaining displayed depth
for their venue and symbol. Direct orders and simulated EMS children
share that book. Accepted snapshots replace available depth, and accepted
deltas replenish only their updated levels; older timestamps and
non-advancing sequenced deltas are ignored. A market order cannot use
a book observed after its submission time. Any unfilled remainder
expires as Cancelled; the actual executed quantity is retained.
Triggered stop-market orders also cease working after execution or
expiry. StopLimit conversions retain their original identity.
Simulated child fills use the latest observed matching event time when
available, and the current event is processed before EMS dispatch.
Historical snapshots/absolute updates are not a counterfactual market
impact model. Strict stale-book limits and causal order-arrival latency
remain open. Do not treat the unrestricted-market benchmark as a
realistic live execution forecast.

### Bounded Spot IOC simulation

Backtest and paper launch JSON accepts an optional policy, for example:

```json
{"simulated_execution":{"kind":"bounded_spot_ioc","max_reference_age_ms":1000,"rules":{"BTCUSDT":{"quantity_step":"0.001","min_quantity":"0.001","max_quantity":"100","price_tick":"0.01","min_notional":"5"}}}}
```

These rules are illustrative, not current exchange metadata. Supply
appropriate historical rules for every configured Binance Spot symbol.
Buys use the latest observed causal trade price rounded down to the
tick and execute only against eligible asks. Missing, future or stale
trade references refuse the buy. Unfilled remainder expires; child
quantities must conform exactly. Bounded mode excludes unsupported
venues, asset classes, stop orders and non-fixed routing. Market sells
retain the existing behavior. The policy and supplied rules are saved
in reports. Missing launch policy or explicit `{"kind":"unrestricted_market"}`
selects the legacy benchmark. Live launch rejects simulation policies.
This models the live price bound, not all dynamic exchange filters,
fees, inventory controls or order-arrival latency.

### Strict simulated depth integrity

Backtest and paper launch JSON can independently select strict depth:

```json
{"simulated_depth":{"max_age_ms":1000,"sequence":"contiguous"}}
```

Use `contiguous` only for a source whose incremental sequence advances
exactly one per update. For full snapshots use `snapshot_only`, which
invalidates the book on unexpected deltas. Binance update IDs may span
ranges; a final sequence alone is insufficient to establish continuity.
Do not apply contiguous assumptions to arbitrary exchange update IDs.
A positive age limit is measured in simulated event time. No fills or
new working orders are allowed without fresh valid depth. Invalid,
crossed, gapped or expired books require a new nonolder snapshot;
duplicates cannot replenish an active chain. Existing simulated resting
and trigger orders are discarded on integrity loss rather than assuming
queue continuity. This is a conservative simulation cancellation
assumption, not an exchange cancellation instruction. Reports record
the policy. Omission preserves legacy depth behavior; live sessions
reject this setting.

### Event-time direct-order latency

Backtest and paper launch JSON accepts:

```json
{"event_latency":{"delay_ms":500}}
```

The positive fixed delay is independent of the depth and IOC policies.
A direct strategy intent is scheduled after current pretrade checks;
at the first observed event at or after its deadline, that event is
processed, then the intent is rechecked against current rules, risk
and balances and submitted before the next strategy decision.
No wall-clock sleep is used. One intent per venue/symbol may be in
flight, with a bounded FIFO; duplicates are refused. Regressing event
timestamps are skipped, bar timestamps use close time, and equal
timestamps retain input order. Pending intents at the end are counted
without execution. Reports distinguish scheduled, arrived, refused
and expired intents; arrival does not guarantee acceptance or fill.
This observation-time model does not interpolate between events.
EMS parent intents now use the same admission delay and pretrade
recheck. TWAP and VWAP anchor at admitted event time; subsequent events
dispatch slices, with explicit event timestamps. TWAP does not burst
missed slices; VWAP scales cumulative fractions to the requested
duration and requires as-of history from prior complete UTC days.
POV requires matching venue/symbol and positive trade quantity.
Causal mode requires fixed routing and valid positive parameters.
Children are submitted on the observed dispatch event, without a
separate network delay. Parent completion tracks submitted quantity,
not executed quantity. Independent child risk, capital reservations,
and full historical provenance are not supplied by this model.
Automatic liquidation and de-risking remain immediate. Live launch
rejects the policy. Omission retains prior simulation timing behavior.
Crossing-limit and queue calibration remain open.

### Optional gateway access audit

Set `APEXES_GATEWAY_AUDIT_LOG=/absolute/private/path/gateway-audit.jsonl` before gateway startup to record access decisions and HTTP status for /market and enabled /metrics. The gateway refuses startup if the configured file cannot be opened. Omit the variable to retain prior behavior. New Unix files use 0600 (subject to umask); protect existing files and parent directories yourself. Health is excluded; an HTTP 101 record is not a completed session. No raw bearer, query or request headers are recorded. Runtime append failures are traced and do not change authorization. Each append is synced before returning the response; account for scrape volume, storage capacity and latency. Use distinct audit files per gateway; no automatic rotation or tamper resistance is supplied.

When enabled, established market WebSockets additionally emit
`gateway_session_open` and `gateway_session_close`. These records use the
same fixed actor labels as access audit, with a server-generated UUID
`session_id`, fixed route `market`, and boolean `replay_requested`.
Close records include a fixed `reason`: `peer_close`, `peer_eof`,
`receive_failed`, `send_failed`, `serialization_failed`,
`replay_unavailable`, `replay_failed`, `lagged`, or `source_closed`.
No replay timestamp, frame contents, client close text or bearer value
is included. Existing HTTP audit records retain their original schema.

Correlate lifecycle records by session ID, not actor or timestamps.
The open record describes a successful upgrade, not successful replay.
A close reason describes an observed forwarding termination, not proof
that the peer received a close frame. A missing close can indicate
process termination, task cancellation or an audit write failure;
never synthesize successful closure. Session records are best effort
and do not authorize requests. Subscription precedes the opening
audit append so events are buffered during the sync; the ordinary
lagged-client closure rule continues to apply.

Offline regression commands:

```sh
cargo test --locked -p apexes-market-data-gateway --test gateway_access_audit
cargo test --locked -p apexes-market-data-gateway --test gateway_session_audit
cargo test --locked -p apexes-market-data-gateway --lib session_audit
```

These cover loopback sessions, denied/malformed upgrades, replay without
storage, abrupt disconnects, distinct identifiers, ping/pong, and
runtime path replacement; fixed-reason serialization is tested
separately. They do not establish production audit completeness or
exercise every real replay-storage failure. DEX routes retain their
existing HTTP-only access audit.
