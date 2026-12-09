# F07.02 — Operator monitoring

The existing operator console now distinguishes transport heartbeat,
trading-loop snapshot freshness, order refusal context and valuation
availability. These are read-only indicators, not trading authorization.

## Independent freshness

The authenticated session WebSocket sends its existing Status envelope
on connection and state change, and at least every two seconds while
the server is responsive. No market event is required. Older clients
can parse the unchanged envelope. The console treats a status receipt
older than five seconds as stale using local monotonic time, and
separately flags a missing, disconnected, future-dated or more-than-five
second old snapshot. A responsive server does not imply a healthy feed.
An older engine without periodic status frames may be reported stale.

The existing managed health, halt reason, and reconciliation-required
banner remain authoritative. A stale transport or snapshot is a reason
to inspect connectivity, feed and clocks before making decisions.
The console retains last-known values when offline and labels the
monitoring summary accordingly. Reconnection resets delta attribution.

## Refusals and evaluation

The summary displays the count of rejected orders in the bounded recent
order window and the latest reported reason (or reason unavailable).
This is not a lifetime count and does not classify every exchange
rejection as a risk block. Limits at or above a positive configured
threshold are identified by name. These are actionable informational
alerts; no automated halt, resume or notification is introduced.

For two strictly ordered, priced snapshots of the same identified
session, show the change in account and strategy P&L separately.
A duplicate does not create a new interval. Missing identity, unavailable
valuation, regressing timestamps, session changes and reconnects reset
the comparison. The interval delta is hidden when heartbeat or snapshot
is stale. Session P&L is not lifetime strategy attribution.

## Multi-session aggregation

The launcher overview keeps each console row independent and adds a read-only
health rollup across currently open tabs. It counts fresh, stale, offline and
waiting heartbeats separately, and reports halted, resume-blocked, unknown
halt-state and unpriced sessions as overlapping categories rather than
compressing them into one synthetic health score. It also counts active and
unacknowledged condition alerts across the open consoles while preserving each
alert's session-scoped identity; these are local acknowledgements, not shared
team acknowledgements.

Financial subtotals are grouped by the explicit `equity_currency` in each
engine's session identity. The engine reports that field only when all session
instruments share one non-empty quote currency; older or mixed-quote sessions
leave it absent. No FX conversion is attempted. A row contributes only when
its heartbeat and snapshot are fresh and the snapshot says equity is priced.
Stale, offline and unpriced sessions with a known last currency are counted as
omitted; sessions with unknown currency are counted separately and never
summed. If an account/strategy P&L component is missing from any included row,
or checked decimal addition overflows, that component is unavailable rather
than a partial total. These open-tab subtotals do not represent all supervised
sessions or a reconciled consolidated account.

Identity admission is shared by the financial overview and monitoring wall.
Every occurrence of a duplicate engine-reported session ID is excluded,
even if the consoles disagree on currency, network or current values.
The system never picks the newest or highest-priced alias. A stale or
offline row retaining its last snapshot identity still blocks its matching
fresh alias; that retained identity is explicitly labeled as last reported,
not current. A transport reset clears the retained observation. Missing,
blank or control-character IDs and inconsistent current/retained IDs
cannot contribute. The overview shows row-level admission reasons and
duplicate/missing-current counts while preserving individual console
navigation, values and alert state. Health totals count open consoles,
not unique engines. Duplicate exclusion is local display admission only;
it does not prove that distinct engines use different accounts, authorize
commands, or establish a consolidated account valuation.


## Operational metrics

The Prometheus endpoint includes the new
`apexes_operator_status_frames_total` counter. This counts successful
status sends across all clients, not unique sessions, and is not a
standalone liveness probe. Existing order outcome, latency, reconciliation,
stream connection, idle market data, halt and P&L metrics remain available.
Use the existing health/readiness endpoints for process and trading
readiness; the engine is alive even when deliberately halted.

## Qualification

```sh
cargo test --locked -p apexes-telemetry
cargo test --locked -p apexes-engine --test session_ws
cargo test --locked -p apexes-ui --test operator_console
cargo test --locked -p apexes-ui session_overview::aggregate_tests
cargo test --locked -p apexes-engine identity_reports_a_common_equity_currency
cargo test --locked -p apexes-backtest session_identity_round_trips_the_explicit_equity_currency
```

The WebSocket test verifies periodic identical status without a new
snapshot. Deterministic console tests cover stale heartbeat versus stale
feed, duplicate and session-bound P&L, missing valuation, offline
refusal context and exhausted risk limits. The headless console test
exercises the actual rendered alerts.

## Remaining production scope

Local alert acknowledgement is now persisted in UI preferences and retained
only while the same session-scoped condition remains active; a cleared alert
can be raised and acknowledged again if it recurs. Delivery of external alerts,
shared/team-wide acknowledgement and cross-session aggregation remain open.
Local freshness thresholds are also persisted as UI preferences, but both
thresholds and acknowledgements remain display-only and do not alter engine
readiness.
The heartbeat is receipt-time based, not a signed sequence or guarantee
of trading-loop progress. Live exchange and multi-host incident drills
are not qualified here. The authoritative feature row records this partial status.

## Local freshness thresholds and diagnostics

The operator console provides a local display-only settings panel with
independent heartbeat (3–60 seconds) and snapshot (1–60 seconds) thresholds.
Defaults remain five seconds. Thresholds and local alert acknowledgements are
persisted in `~/.apexes/ui.json` and survive application restarts. Acknowledged
conditions are pruned when they clear; a new rejection uses its own order ID.
These are local display preferences only. The diagnostics
panel separates monotonic status-receipt age from wall-clock snapshot age,
and distinguishes disconnected, awaiting a new snapshot, future-dated,
stale and fresh observations. Exact boundaries are inclusive; even a
sub-millisecond future timestamp is classified as future-dated. Conflicting
P&L values at an identical session timestamp invalidate the interval delta.
None of these controls changes the engine's health, risk limits, command
authorization or halt/resume behavior.

2026-12-03: all 38 operator-console integration tests and 188 UI library tests
passed, including independent
threshold boundaries, reconnect reset, future timestamps, conflicting duplicate
samples and existing headless alert rendering. Strict Clippy for the operator
binary and integration target passed. External alert delivery, shared/team-wide acknowledgement, cross-session
aggregation and multi-host operational qualification remain open.

## Multi-session monitoring overview (9.3)

The launcher includes a collapsible read-only table of already open console
sessions. Every row is projected from that console's independently pumped
state at the same local observation time. It displays the console identifier,
reported engine identity, mode/network, strategy, independent heartbeat and
snapshot freshness, reported halt/health/resume-blocked state, priced equity,
account and strategy P&L, and recent rejection count. Missing or stale status
is not interpreted as an unhalted engine; stale snapshots, missing identities
and unpriced valuation do not produce financial values. No cross-session
financial totals or currency conversions are computed. Inspect only focuses
an existing console; no new connection, supervision action, or trading command
is generated. Closed/unopened sessions are not monitored by this view.

2026-12-03: 176 UI unit tests, 36 operator console tests and 11 shell
integration tests passed (one existing shell test ignored). Headless overview
rendering and independent session state/valuation checks passed; strict
Clippy for the UI library, operator binary and integration targets passed.
Live SetParam behavior, managed supervision and real multi-engine deployment
qualification remain outstanding.

## Read-only open order evidence inspection (9.4)

The operator console includes a collapsible inspection panel for reported
local open orders. Each row preserves the local identifier, symbol, side,
status, exact quantities and price. Remaining quantity is shown only when
status, quantity, identity, side, price and creation timestamp are locally
consistent and both heartbeat and snapshot are fresh, with an engine
identity present. Duplicate identifiers invalidate every corresponding row.
Terminal or inconsistent status, overfilled orders, negative quantities,
missing limit prices and future creation timestamps are flagged rather than
silently normalized. An empty snapshot is not evidence of no exchange orders.
This is descriptive local evidence, not an exchange reconciliation result,
capital reservation or executable quantity. No new commands or risk-limit
editing are introduced; existing HALT controls remain unchanged.

2026-12-03: 176 UI unit and 36 operator console tests passed, including
headless inspection rendering, exact partial-fill arithmetic and inconsistent
row refusal. Strict Clippy for the library, operator binary and console
integration target passed. Individual order command authorization, validated
risk-limit editing and live audit qualification remain outstanding.

The existing risk-limit card now classifies reported values by exact decimal
comparison: below, at, exceeded, invalid/ambiguous, or stale. Empty reports
are not treated as proof that risk is unrestricted. Duplicate names,
nonpositive limits and negative usage do not produce utilization bars.
Freshness requires a reported engine identity and current heartbeat and
snapshot. The utilization percentage uses checked arithmetic; even a ratio
outside decimal capacity retains its exact breach classification without
panicking or fabricating a percentage. This is display-only and never changes
engine risk or admission policy.

2026-12-03: 176 UI unit tests and 37 operator console tests passed, including
headless malformed, stale, duplicate, exact-boundary and extreme-ratio risk
report cases. Strict targeted Clippy and formatting passed.


2026-12-05: multi-session overview now exposes fresh-only subtotals partitioned
by engine-declared quote currency. It never converts currencies, excludes stale,
offline and unpriced sessions while showing omitted counts, refuses unknown
currency, and suppresses partial P&L or overflow totals. Backward-compatible
session identity decoding, common/mixed quote identity, deterministic subtotal
and rendered operator-console tests passed. External alert delivery, shared
acknowledgement and live/multi-host incident drills remain outstanding.

## Operator order and risk controls

The live operator console exposes confirmed manual Market/Limit order entry,
per-order cancellation, and runtime editing of the active live risk limits.
These controls are available only to authenticated operators on live sessions;
viewers see the monitoring/position/order views but no mutation controls.
Manual entry currently supports configured Spot instruments only. Perpetual
orders are refused until explicit leverage and margin-mode controls are
provided; the UI must not silently turn a spot-style order into a leveraged
contract request.

Manual orders are not a second execution path. The unified event loop resolves
the symbol against the session's configured instruments, validates the
Market/Limit price shape, conforms quantity and price to exchange symbol rules,
checks the registered pre-trade risk checker and market-condition gate, then
submits through the same live OMS. The OMS kill switch and its independent
pre-trade checks remain authoritative. Simulated executors refuse operator
manual orders by default. Cancellation resolves a client order ID against the
live OMS, which rejects missing, terminal, or exchange-unidentifiable orders;
a cancellation acknowledgement is not represented as a fill or final
exchange state because fills may race with cancellation.

Risk-limit updates require positive configured order-quantity, order-notional,
per-symbol-position and daily-order-count limits. An optional minimum balance
floor may be zero or greater, and optional daily volume must be positive.
Updates are validated before the registered live `LimitChecker` is changed;
its accepted-order daily counters are retained, so tightening limits takes
effect against the already accumulated count/volume rather than resetting the
budget. The UI requires a second confirmation for manual orders, cancellations
and risk-limit updates. The engine audits authenticated command requests
before forwarding them, records unauthorized attempts as denied, and returns
operator-visible acceptance/refusal notices in the next session snapshot.

The multi-session monitoring wall remains read-only: it aggregates session
identity, heartbeat/snapshot freshness, health, alerts, and engine metrics. It
does not issue orders or combine separate session balances into one account.

## Shared session alert acknowledgement API (#265)

Authenticated paper/live engines expose `GET /session/alerts` and
`POST /session/alerts/acknowledge` on their existing session HTTP listener.
The GET response is a session ID and a bounded list of observed conditions
with random occurrence UUIDs, first-observed UTC times and optional
acknowledgement actor/time. Viewer and operator tokens can read; only named
operators can acknowledge. Open authentication and the legacy shared
credential cannot acknowledge. A configured durable audit sink is required.

POST a JSON object containing exactly `session_id` and `occurrence` from
the latest GET response. The first named operator wins, and retrying the
same active occurrence returns the original acknowledgement without
appending another audit entry. A cleared or replaced occurrence or different
session returns 409; absent evidence or audit failure returns 503. Viewer
or legacy shared-token mutation returns 403. Unauthenticated requests to a
protected listener return 401. The request body is limited to 1024 bytes.
Successful responses are not cacheable.

The engine observes snapshot channel closure, stale/future-dated snapshots,
halt and degraded managed health, unavailable valuation, the newest
reported recent rejection, and reached risk limits. Snapshot-dependent
conditions use a fixed five-second freshness budget; stale evidence cannot
establish current valuation, rejection or risk status. The latest rejection
and reached-limit set are occurrence-specific. Repeated samples retain the
same occurrence until a clear or evidence change is observed. Initial
placeholder/unknown identity and backtest snapshots are not admitted.
Acknowledgement is process-local, shared among clients of that engine,
not restored on restart; a restart creates new occurrence IDs. Audit rows
retain session, mode, network, actor, occurrence and observation times.
They never contain tokens or raw rejection/limit details.

Observation samples a coalescing watch channel and periodically checks
health; it is not an exhaustive incident journal. An unobserved transient
clear cannot establish a new occurrence. Acknowledgement does not clear
a condition, release a halt, submit orders, alter risk, or send an engine
command. Existing UI-local acknowledgements are unchanged; native UI
integration, external delivery and multi-host incident drills remain open.

## External shared-alert delivery (#265)

`scripts/relay_session_alerts.py` is an opt-in, one-shot delivery worker
for the authenticated shared session alert API. Run it periodically with
a scheduler on the engine host. Use one independently configured worker
state directory per session and destination. The source must be the
explicit loopback address and port of the read-only alert endpoint; the
destination must be an HTTPS webhook with a valid certificate and no URL
credentials, query or fragment. Configure a viewer credential for the
source and a distinct webhook credential through
`APEXES_ALERT_SOURCE_TOKEN` and `APEXES_ALERT_WEBHOOK_TOKEN`.
Neither credential is written to the outbox or report. Protect the
configuration and state directory; the latter must be private (0700),
absolute, and owned by the service user. The relay does not use proxies
or follow redirects. Example configuration (trusted local file):

```json
{
  "schema_version": 1,
  "session_id": "explicit-engine-session-id",
  "source": "http://127.0.0.1:8765/session/alerts",
  "webhook": "https://alerts.example.org/apexes"
}
```

```sh
python3 scripts/relay_session_alerts.py --config /trusted/alerts.json \
  --state-dir /trusted/private/session-alerts
```

Every new unacknowledged occurrence is committed to a SQLite outbox before
delivery. The POST body contains only the schema version, event type,
session ID, alert kind, occurrence UUID and first-observed UTC timestamp.
The webhook receives a stable `Idempotency-Key` header derived from the
configured scope and occurrence. A 2xx response records acceptance,
not downstream notification or operator acknowledgement. Failures and
uncertain delivery outcomes are retried with the identical key and body.
The receiver must deduplicate that key; a crash after a successful POST
but before the local commit may otherwise cause duplicates.

Already-acknowledged occurrences first observed by the relay are retained
as suppressed tombstones. Previously queued events are not deleted on
later acknowledgement or clearing, because their delivery may already
have occurred. No operator identity is sent to the webhook. Changes in
session, source or webhook require new state; do not delete the old outbox
merely to retry. The scope retains at most 10,000 occurrence records and
drains at most eight pending events per invocation, in insertion order.
An exhausted state directory refuses new records without silently
evicting the deduplication history. Plan controlled archival and rotation
before capacity is exhausted. A local lock prevents overlapping invocations.

The worker validates a bounded, exact source snapshot; it never fabricates
alerts on a failed poll. Previously queued events can still be delivered
during source failure. Exit 0 means the poll and drain succeeded with no
pending events; exit 2 means polling/delivery failed or work remains;
exit 1 means configuration/state admission or processing failed. Monitor
these exits independently. A poll cannot recover occurrences that clear
before observation; this is not an exhaustive incident journal. The relay
never acknowledges alerts, changes engine health, alters risk controls,
or executes orders. Tests cover restart retry, bounded durable state,
credential separation, real loopback HTTP, and TLS-verified local HTTPS
delivery. Real external recipient setup and multi-host incident drills
remain deployment qualification tasks.

### Native console shared alerts

The standalone operator console and each launcher-owned console now include
a separate **Shared engine alerts (audited)** panel below the environment
banner and trading controls. This panel uses the exact engine's authenticated
HTTP session alert API, not the local alert acknowledgement preferences.
Existing locally acknowledged conditions remain local and are not copied
to the shared server state.

A dedicated asynchronous worker per console polls once per second when the
session WebSocket is connected. Requests are bounded to two seconds and
64 KiB; the display requires a matching paper/live session identity and
an observation no older than three seconds. Disconnected, expired,
malformed, mismatched, unauthenticated or unavailable observations cannot
produce an acknowledgement action. HTTPS is derived from WSS; cleartext HTTP
is admitted only for a literal loopback WS endpoint. No redirects or
environment proxy settings are followed, and the bearer header is marked
sensitive. Unknown alert kinds or duplicate occurrence/kind identities
refuse the complete observation rather than inventing a state.

Clicking **Acknowledge on engine** submits the selected session and
occurrence UUID only. The worker re-fetches and validates the exact active
occurrence before posting. The engine still enforces named operator
authorization and durable audit-before-ack. The UI does not optimistically
mark the condition acknowledged; it refreshes and displays the server's
actor and acknowledgement timestamp. Uncertain responses are not replayed;
review the refreshed state before making another request. A bounded
one-command channel, click expiry, and task cancellation when the console
closes prevent accumulation of delayed actions. This panel does not issue
trading commands, change risk controls or release HALT.

Deterministic tests exercise endpoint admission, strict schema parsing,
freshness and session/occurrence isolation, and actual local HTTP
poll/acknowledgement with an authenticated response fixture. Physical display
review and deployment against an actual live engine remain separate.

## Authenticated selected-session fleet observations

A separate headless monitoring surface, GET `/session/observation`,
returns a versioned minimal observation for an identified paper or live
session. A configured named viewer or operator token is required; open
development mode and shared-token identities are refused. It exposes
neither account balances nor raw order or health messages. It has no
control or acknowledgement method. The response is explicitly
`Cache-Control: no-store`.

The engine distinguishes a closed snapshot channel, future-dated,
stale and fresh snapshots. Financial components are provided only
for a fresh priced snapshot with a valid explicit equity currency.
Health flags describe the local gate observation, not the state of all
external dependencies or trading authorization.

Prepare a private independently selected configuration:

```json
{
  "schema_version": 1,
  "sessions": [
    {
      "session_id": "alpha",
      "mode": "paper",
      "network": null,
      "endpoint": "http://127.0.0.1:8765/session/observation",
      "token_env": "APEXES_FLEET_TOKEN_ALPHA"
    },
    {
      "session_id": "beta",
      "mode": "live",
      "network": "testnet",
      "endpoint": "https://monitor.example:443/session/observation",
      "token_env": "APEXES_FLEET_TOKEN_BETA"
    }
  ]
}
```

Provision distinct named viewer credentials in the referenced protected
environment variables. Select at most 16 sessions with unique session
IDs, endpoints and credential references. Use a literal loopback
address for HTTP; remote endpoints require TLS with the system trust
store and explicit ports. Redirects, environment proxies, query
strings and URL credentials are refused. Pin the configuration bytes
before use:

```sh
umask 077
python3 scripts/collect_fleet_observations.py \
  --config fleet.json --config-sha256 "$FLEET_CONFIG_SHA256" > fleet-observation.json
```

The collector samples all selected endpoints concurrently and checks
the exact session identity, mode and network, schema, response size,
clock and freshness. It uses short connection/read timeouts and
rejects slow completed observations. Clocks must be synchronized;
future observations and observations older than five seconds refuse.
Snapshot age is checked again at rollup completion. Failed sessions
remain visible as unavailable without old financial values.

Subtotals group by mode, network and explicit currency, with included
and omitted counts. Exact signed decimal arithmetic does not round or
convert currencies. Missing P&L from any included session makes that
component unavailable rather than silently partial. Health counts
remain independent. Exit 0 indicates all selected sessions supplied
fresh priced observations, exit 2 indicates partial/unavailable
financial coverage, and exit 1 refuses the configuration or invocation.
Exit 0 does not mean every session is healthy.

These are selected-session observations, not consolidated account
balances: overlapping accounts or allocations are not independently
verified, and the snapshot is not atomic across sessions. Neither the
rollup nor its output grants trading authorization. The command does
not control an engine. Actual remote TLS deployment, account
non-overlap and multi-host incident qualification remain open.

### Direct mutual-TLS engine observations

Version 2 of the fleet configuration supports the engine's existing
direct mutual-TLS listener (see [network-mtls.md](network-mtls.md)).
Version 1 retains ordinary HTTPS with system trust and loopback HTTP.
In version 2, every HTTPS selection requires its own explicitly
selected server CA and client certificate/key bundle. Local HTTP
selections must set `tls` to null; a TLS identity cannot be used for
an HTTP endpoint. There is no fallback from mutual TLS to ordinary
HTTPS or HTTP.

For example, the remote selection can be configured as follows (replace
the example paths and digests with independently provisioned values):

```json
{
  "schema_version": 2,
  "sessions": [
    {
      "session_id": "alpha",
      "mode": "live",
      "network": "testnet",
      "endpoint": "https://monitor.example:443/session/observation",
      "token_env": "APEXES_FLEET_TOKEN_ALPHA",
      "tls": {
        "server_ca": {
          "path": "/private/fleet/alpha/server-ca.pem",
          "sha256": "<SHA-256 of the selected CA PEM bytes>"
        },
        "client_cert": {
          "path": "/private/fleet/alpha/client.pem",
          "sha256": "<SHA-256 of the selected client chain PEM bytes>"
        },
        "client_key": "/private/fleet/alpha/client-key.pem"
      }
    }
  ]
}
```

Pin the CA and client chain's exact PEM bytes independently (the
fingerprints are of files, not DER certificate fingerprints), and pin
the full configuration as before. The client key must match the leaf
certificate. Use a named viewer token for application-layer authorization;
the client certificate does not replace the token. A private CA bundle
is used exclusively for the selected remote session, not combined with
the system trust roots. TLS 1.2 or newer and hostname verification are
mandatory. The existing engine listener enforces its dedicated client
CA and current client CRL; the collector does not perform additional
server-certificate revocation or SPKI pinning. Reprovision the selected
CA bundle and its pin when the server trust authority changes.

All bundle files must be absolute, caller-owned singly linked regular
files (at most 256 KiB each), with no symlink at the leaf or immediate
parent, and in a caller-owned private directory. Keep their ancestors
trusted. The key must be mode 0400 or 0600. Before any network request,
the collector reads and checks all selected bundles and verifies the
certificate/key pairing through the TLS library. Python's SSL API loads
client identity from files: a private temporary directory holds exclusive
0600 copies of the checked certificate and key, unlinked before the TLS
context is used. This is not secure erasure; use a trusted temporary
filesystem, preferably memory-backed, where required by credential policy.
Encrypted keys are refused rather than prompting. Python cannot guarantee
zeroization of private-key bytes in process memory. No TLS key log is
enabled, including when SSLKEYLOGFILE is set. Do not reuse deployment
keys in tests.

The version-2 result retains the same financial and health semantics
and adds the selected transport and public certificate/CA file digests
for each selected session. These identify the configured trust and
client identity, not proof of successful authentication for unavailable
rows. Paths, key bytes and bearer tokens are not emitted. A bad bundle
refuses the entire collection before contacting any endpoint. A
connection, certificate, hostname, revocation or bearer refusal marks
that session unavailable and retains the usual partial-coverage status.
Version-1 output remains unchanged.

Tests exercise disposable OpenSSL certificates, real mutually
authenticated HTTP, bad CA/hostname/client identity, credential
admission, no redirects or proxy use, and a direct Rust engine listener
with its existing client CRL and named-token observation endpoint. No
external hosts or production certificates are contacted. Real multi-host
deployment, certificate rotation and account non-overlap qualification
remain separate acceptance work.

### Durable selected-fleet incident history

Use the same independently selected fleet configuration and read-only
viewer credentials with `scripts/record_fleet_incidents.py`. Each invocation
records exactly one new sweep in a private local SQLite database. No
historical account values are carried forward, and there is no action
against an engine, acknowledgement endpoint or order gateway.

```sh
umask 077
mkdir -m 700 /private/fleet/history
python3 scripts/record_fleet_incidents.py record \
  --config selected-fleet.json --config-sha256 "$FLEET_PIN" \
  --history /private/fleet/history/incidents.sqlite
```

The configured endpoint scope, transport and credential checks are the
same as the one-shot collector, including optional pinned mTLS. The
new history records only selected session identity, health state,
snapshot-valuation freshness and the digest of the exact sweep receipt.
Raw account amounts, strategy parameters, bearer values, certificate
paths and endpoint URLs are not persisted. Retain the original
observation receipt separately if a later reviewer needs to establish
the preimage of its digest.

Each sweep has local start/completion timestamps, a consecutive
sequence number, previous sweep digest and separately derived changes
on two axes. Health is one of unavailable, unknown, halted, blocked,
degraded, initializing, reconciling or running. The snapshot axis
distinguishes unavailable, not fresh, fresh but unpriced and fresh
priced. An absent or unauthorized endpoint becomes unavailable, not
running, and never a fabricated recovery. A transition from unavailable
to running is only an observed state on the next successful sweep; its
actual event time is unknown. A gap exceeding 30 seconds is explicitly
marked. No interval between samples is claimed as continuous coverage.

The database admits at most 4,096 sweeps, each bounded to 32 KiB,
with a 160 MiB file/page ceiling. A private caller-owned directory
and singly linked regular 0600 database are required. SQLite's
DELETE rollback journal and FULL synchronous transaction are used.
A write lock is obtained before polling any endpoint; concurrent
collectors serialize or refuse without collecting. Failed collection,
noncausal or overlapping wall clocks, incorrect configuration, corrupt
history and capacity exhaustion fail closed. All valid committed
observations, including completely unavailable sweeps, return exit zero;
the exit code is not an all-healthy indicator. A refusal returns one.
No automatic deletion, compaction or rotation discards old entries.

Independently retain each committed head digest. On the next append
use it as a compare-and-append guard:

```sh
python3 scripts/record_fleet_incidents.py record \
  --config selected-fleet.json --config-sha256 "$FLEET_PIN" \
  --history /private/fleet/history/incidents.sqlite \
  --head-sha256 "$PREVIOUS_HEAD"
```

The initial head is 64 zeros. A mismatched head refuses before
sending network requests. To review the complete retained history
offline, with no viewer credentials or network requests:

```sh
python3 scripts/record_fleet_incidents.py inspect \
  --config selected-fleet.json --config-sha256 "$FLEET_PIN" \
  --history /private/fleet/history/incidents.sqlite \
  --head-sha256 "$RETAINED_HEAD"
```

Inspection replays the full bounded sequence and recomputes the
domain-separated digests, timestamps, configuration scope and derived
changes. If a head is supplied, it must match exactly. Without an
independent head pin, local hash chaining cannot detect deletion of
a valid suffix or deliberate rewriting of the entire history.
A config change or full history requires a new separately retained
database; there is no implicit migration or preservation claim across
files. Keep ancestors trusted and do not replace or edit the database
while a collector is active. A hot rollback journal after an interrupted
writer may need a subsequent read/write record invocation to recover;
read-only inspection refuses if SQLite cannot recover it read-only.

This is a local incident observation history, not an immutable external
archive, complete source event log, regulatory account consolidation,
proof of network authenticity, or authorization. Independent custody,
multi-host incident response, actual deployment/certificate rotation
and physical operator display remain to be qualified. The integration
tests use only disposable local HTTP sessions and SQLite stores; they
exercise repeated sweeps, distinct scope, unauthorized/unavailable
states, recovery observations, concurrent serialization, actual
uncommitted process exit, invalid inputs and chain/head tampering.

#### Optional exact fleet receipt archive and offline review

The ordinary incident journal deliberately excludes account amounts.
Its sweep receipt digest alone cannot establish the preimage. To retain
the exact collector output used for each new sweep, explicitly opt into
a separate private receipt archive. **Unlike the incident journal, the
archive contains sensitive account and strategy financial projections.**
It is not encrypted by this implementation. Use an appropriately
protected filesystem, restricted access and a custody/retention policy
appropriate for those values. Do not use a public or shared directory.

```sh
umask 077
mkdir -m 700 /private/fleet/receipts
python3 scripts/record_fleet_incidents.py record \
  --config selected-fleet.json --config-sha256 "$FLEET_PIN" \
  --history /private/fleet/history/incidents.sqlite \
  --head-sha256 "$PREVIOUS_HEAD" \
  --receipt-archive /private/fleet/receipts
```

Use this option from the first sweep of a new history if full preimage
review will be required. Existing histories are not rewritten or filled
with invented receipts. Without the option, the previous minimal
history and credential behavior is unchanged. The record result now
reports whether that invocation retained its preimage.

Each archived file contains the exact canonical collector receipt bytes
named by their SHA-256 digest plus `.json`. The archive is private,
caller-owned, non-symlinked, with only singly linked regular 0600
receipt files. Its bounds are 4,096 files, 256 KiB per receipt and
512 MiB total; the recorder conservatively reserves the maximum next
receipt size before sending network requests. The same selected
configuration and original completion timestamp govern validation.
Selected transport pins are retained, not bearer tokens, private keys,
credential paths or endpoint URLs. Identical receipts (for example,
multiple completely unavailable sweeps) may share one content-addressed
file without conflating their distinct history timestamps and sequence
numbers.

While holding the existing history write transaction, the recorder
validates the emitted receipt, creates its private file exclusively,
synchronizes the file and directory, and only then appends the digest
reference. An identical existing preimage is checked and synchronized,
never replaced. A failed receipt write prevents the history commit.
A failed database commit can leave an unreferenced file; this is not an
acknowledged observation. A partially written or corrupt archive file
fails closed and requires operator review. No automatic deletion or
replacement takes place. The two filesystems are not a distributed
atomic transaction. Keep the directory and ancestors trusted, dedicate
one archive to one history, and prevent unrelated writers or directory
replacement. Durable local storage is not proof of independent custody.

Review the full nonempty history and all referenced preimages offline
using its independently retained head:

```sh
python3 scripts/record_fleet_incidents.py review-archive \
  --config selected-fleet.json --config-sha256 "$FLEET_PIN" \
  --history /private/fleet/history/incidents.sqlite \
  --head-sha256 "$RETAINED_HEAD" \
  --receipt-archive /private/fleet/receipts
```

The reviewer requires the exact history head and configuration,
verifies the complete chain, opens each referenced receipt by its
digest, verifies canonical bytes and the selected instrument-independent
session identity and transport, and reproduces the complete rollup
using the original sweep completion time. It recomputes counts, exact
native-currency subtotals and financial freshness rather than trusting
stored totals. It then independently reproduces both incident-state
axes and compares them to the journal. The original emitted receipt
has already suppressed stale/unpriced amounts; the reviewer never
reconstructs those omitted values or claims to validate original HTTP
response bytes. Unavailable observations remain unavailable.

A successful review emits only summary counts and selected digests,
not the archived financial values, with explicit non-claims about
continuous coverage, external authenticity, independent custody and
trading or acknowledgement authorization. Missing preimages, modified
bytes, unsafe filesystem entries, invalid selected transport, incorrect
subtotals, forged incident states and unmatched heads refuse without a
positive report. Unreferenced files are counted, not interpreted as
observations or fully semantically validated. A history recorded
without source retention cannot pass a full archive review unless its
exact original preimages are independently available. Actual external
custody and multi-host incident response remain outstanding.

The new integration suite exercises disposable authenticated local
HTTP collection, private exact preimage retention, credential-free
CLI review, repeated unavailable receipts, archive admission and
capacity, rollback with a retained orphan, incorrect totals and incident
projections, and selected mTLS metadata without reading private keys.

#### Selected-fleet incident delivery

The separately selected [fleet incident webhook delivery workflow](superpowers/specs/2026-12-08-apexes-fleet-incident-delivery.md)
notifies an explicitly configured HTTPS recipient of exact observed
health/snapshot changes after an independently selected history
baseline. It preserves a private durable outbox with immutable
idempotency keys, does not poll or command engines, and does not
export financial receipt preimages. HTTP acceptance is not downstream
notification or recovery attestation.

#### Shared signed incident acknowledgements

The [shared acknowledgement journal](superpowers/specs/2026-12-08-apexes-fleet-incident-ack.md)
records an independently signed observation-specific operator acknowledgement.
Separate health and snapshot occurrences do not inherit acknowledgements after
a state change or observation gap; the workflow cannot suppress delivery,
resolve an incident or grant trading authority.

The [portable fleet acknowledgement review](superpowers/specs/2026-12-08-apexes-fleet-ack-portable.md)
allows an independent recipient to replay both selected journals and verify
every signature without opening the source SQLite databases. It reports only
the selected historical observation, not current health or recovery authority.

The [hard-deadline fleet sweep](superpowers/specs/2026-12-08-apexes-fleet-hard-deadline.md)
uses an all-worker credential preflight barrier, isolated read-only
fetch workers and a shared monotonic network deadline. Stalled peers
are unavailable; completed healthy observations still undergo the normal
freshness and scope checks. Receipt and incident-history formats are unchanged.

The [bounded fleet delivery worker](superpowers/specs/2026-12-08-apexes-fleet-delivery-deadline.md)
limits each selected HTTPS attempt to five seconds within one 15-second
batch budget. An uncertain event remains pending; an explicit retry
uses its unchanged idempotency key and body. Previously committed
acceptances are retained and no later event is sent after refusal.

The [selected fleet delivery inventory review](superpowers/specs/2026-12-08-apexes-fleet-delivery-review.md)
replays exact selected history and verifies the durable outbox inventory
without attempting delivery. A pinned portable inventory distinguishes
recorded accepted, pending and not-yet-enqueued events, including a
no-change history suffix. It does not attest receiver acceptance or
downstream notification.

#### Independently signed receiver acceptance claims

The receiver may independently retain one row per accepted idempotency key
from its own delivery ledger (not from the sender's preview). To compare
that evidence with a selected local outbox export, use
`scripts/review_fleet_receiver.py`. This is an offline comparison, not an
automatic acknowledgement, delivery retry or receiver implementation.

The receiver inventory is canonical JSON (ASCII, sorted keys, compact
separators, one trailing LF) with the following fields:

- `schema_version`: integer 1; `kind`: `fleet_receiver_acceptance_inventory`.
- `fleet_config_sha256`, `delivery_config_sha256`,
  `baseline_head_sha256`, `selected_head_sha256`: independently selected
  lowercase SHA-256 digests; `selected_sequence`: selected history sequence.
- `accepted_events`: strictly increasing rows, each containing exactly
  `sequence` (sweep sequence), `idempotency_key` and `body_sha256`
  (SHA-256 of the exact received HTTP body). Repeated retries of the same
  event do not create new rows. Empty and sparse inventories are allowed;
  omission is not a negative acknowledgement.

The receiver independently checks the selected scope and exports only its
own recorded acceptance claims within that scope. It then prepares the
domain-separated message and signs it with its separately controlled
Ed25519 key, e.g.:

```sh
python3 scripts/review_fleet_receiver.py prepare \
  --receiver-inventory receiver.json --receiver-inventory-sha256 "$RECEIVER_PIN" \
  --output receiver-message.bin
openssl pkeyutl -sign -inkey receiver-private.pem -rawin \
  -in receiver-message.bin -out receiver.sig
```

The prepare tool validates the exact inventory shape and digest; it does
not itself inspect the receiver ledger or authenticate the supplied claims.
Do not transfer the signing private key. Separately retain the receiver
inventory digest and selected public key's SHA-256 SPKI DER fingerprint.

Export the local sender inventory with `review_fleet_delivery.py export`
using the selected fleet, delivery configuration and history head. Then
verify the two independently selected inventories:

```sh
python3 scripts/review_fleet_receiver.py verify \
  --config selected-fleet.json --config-sha256 "$FLEET_PIN" \
  --history /private/fleet/history/incidents.sqlite --head-sha256 "$HEAD" \
  --delivery-config delivery.json --delivery-config-sha256 "$DELIVERY_PIN" \
  --sender-inventory sender.json --sender-inventory-sha256 "$SENDER_PIN" \
  --receiver-inventory receiver.json --receiver-inventory-sha256 "$RECEIVER_PIN" \
  --public-key receiver.pem --receiver-key-sha256 "$RECEIVER_KEY_PIN" \
  --signature receiver.sig --output comparison.json
```

The verifier needs neither the live outbox nor network/engine credentials.
It replays the selected history and derives exact event keys and body
digests, checks the selected sender inventory, verifies the receiver
signature and refuses an invented event, scope or changed digest. It
distinguishes matching sender-recorded acceptance, sender-recorded
acceptance without a receiver claim, pending events with or without
receiver claims, and not-yet-enqueued events with or without claims.
These may be asynchronous snapshots; a disagreement is not proof of
receiver loss or sender corruption. Exit 0 is a valid comparison without
a disagreement (not necessarily complete delivery), exit 2 a valid
comparison with disagreement, and exit 1 a refusal without a new output.
Existing outputs are never overwritten.

The signature authenticates only the selected key's statement. The
comparison does not establish receiver ledger completeness, latest state,
independent custody, downstream notification, incident resolution or
authorization to resend or trade. No receiver deployment or live-network
qualification is implied. The synthetic local HTTPS regression retains
the actual wire bytes and idempotency key, responds with an uncertain
status, then verifies an exact retry and the independently signed receiver
inventory before and after sender acceptance. Physical multi-host drills
and operational receiver provenance remain outstanding.

#### Receiver-owned accepted wire-body ledger

The optional offline `scripts/retain_fleet_receiver.py` tool provides
a durable receiver-side source for the signed acceptance inventory. It is
not an HTTP server or a replacement for the receiver's authenticated
application transaction. The receiver operator must record only exact
bodies it has independently accepted, using the actual Idempotency-Key
header and body digest; do not populate it from a sender preview.

Initialize a new ledger under a receiver-owned directory (mode 0700).
The three independently selected pins identify the fleet, delivery
configuration (including recipient), and baseline history head:

```sh
umask 077
python3 scripts/retain_fleet_receiver.py initialize \
  --ledger /private/receiver/claims.sqlite \
  --config-sha256 "$FLEET_PIN" --delivery-config-sha256 "$DELIVERY_PIN" \
  --baseline-head-sha256 "$BASELINE"
```

Retain the returned `receiver_ledger_head_sha256` separately. After an
application acceptance, record the exact original body from the receiver:

```sh
python3 scripts/retain_fleet_receiver.py record \
  --ledger /private/receiver/claims.sqlite \
  --config-sha256 "$FLEET_PIN" --delivery-config-sha256 "$DELIVERY_PIN" \
  --baseline-head-sha256 "$BASELINE" --receiver-head-sha256 "$RECEIVER_HEAD" \
  --body /private/receiver/accepted-body.json --body-sha256 "$BODY_PIN" \
  --idempotency-key "$RECEIVED_KEY"
```

The ledger checks canonical wire structure, bounds, flags, scope and the
exact delivery-domain key. SQLite uses private files, a full synchronous
transaction, bounded capacity and rollback journaling. Each claim commits
its scope, arrival ordinal, prior ledger head, sweep sequence, key and
body digest. Exact retries do not append or change the head; a different
body for the same sequence refuses. A stale head pin refuses rather than
silently advancing. Retain the returned new head independently after
each append. `inspect` accepts the same scope and head pins to revalidate
without recording or exporting. The ledger does not solve the external
atomicity problem between application acceptance, local retention and
independent head-pin publication; an interrupted handoff requires
operator reconciliation, not an automatic retry or a new trusted pin.

When the independently selected fleet history is available on the
receiver, export the canonical inventory for the existing signing flow:

```sh
python3 scripts/retain_fleet_receiver.py export \
  --ledger /private/receiver/claims.sqlite \
  --config-sha256 "$FLEET_PIN" --delivery-config-sha256 "$DELIVERY_PIN" \
  --baseline-head-sha256 "$BASELINE" --receiver-head-sha256 "$RECEIVER_HEAD" \
  --config selected-fleet.json --delivery-config delivery.json \
  --history selected-history.sqlite --head-sha256 "$HEAD" \
  --output receiver.json
```

The exporter replays the exact pinned receiver chain and selected history,
requires byte-for-byte correspondence of every retained claim within the
selected suffix, and emits sorted key/digest rows only. It refuses
claims outside the selected history instead of silently filtering them;
sparse and empty inventories remain explicit. It never modifies either
database or overwrites an existing output. Retain the returned inventory
digest and follow the separate receiver-key signing and comparison steps.
Neither the ledger nor the signature independently proves that a real
HTTP request arrived, that the receiver's inventory is complete, or that
downstream delivery, recovery, acknowledgement, or trading is authorized.
The local HTTPS drill now uses the actual durable receiver ledger and
signs its exported claims after an uncertain response and an exact retry.
Deployment-specific custody, authenticated receiver integration and
multi-host qualification remain external.

#### Signed receiver checkpoint continuity

For repeated independent reviews, the receiver can also export an ordered
checkpoint rather than just the sorted acceptance inventory. The new
`scripts/review_fleet_receiver_checkpoint.py` tool uses the existing ledger
chain domain and the existing immutable body digests. It exports each
arrival ordinal, sweep sequence, delivery key, body digest and chain head,
not the private database or raw body bytes. At export it first checks
the private ledger and exact wire bodies against the selected history.
A verifier later reconstructs the chain and independently reconstructs
the matching canonical event bodies from that selected history.

Retain a prior verified receiver head **and** its claim count independently.
For the first checkpoint use the initialized genesis head and count zero.
For subsequent checkpoints, use the prior independently verified head and
claim count; do not read the prior pin from the new checkpoint itself.
The new head must also be independently selected. An unchanged head is
valid as a no-new-claims checkpoint, not an affirmative delivery claim.

For all three commands, use the same independently chosen scope and head
pins (the Bash array below avoids accidentally changing the scope):

```sh
pins=(
  --config-sha256 "$FLEET_PIN"
  --delivery-config-sha256 "$DELIVERY_PIN"
  --baseline-head-sha256 "$BASELINE"
  --head-sha256 "$HEAD"
  --prior-receiver-head-sha256 "$PRIOR_RECEIVER_HEAD"
  --prior-claim-count "$PRIOR_COUNT"
  --receiver-head-sha256 "$RECEIVER_HEAD"
)
history_args=(
  --config selected-fleet.json --delivery-config delivery.json
  --history selected-history.sqlite
)
python3 scripts/review_fleet_receiver_checkpoint.py export "${pins[@]}" \
  "${history_args[@]}" --ledger /private/receiver/claims.sqlite \
  --output checkpoint.json
python3 scripts/review_fleet_receiver_checkpoint.py prepare "${pins[@]}" \
  --checkpoint checkpoint.json --checkpoint-sha256 "$CHECKPOINT_PIN" \
  --output checkpoint.message
# Sign checkpoint.message with the independently held receiver Ed25519 key.
# Transfer checkpoint.json, raw signature and public key to the reviewer.
python3 scripts/review_fleet_receiver_checkpoint.py verify "${pins[@]}" \
  "${history_args[@]}" \
  --checkpoint checkpoint.json --checkpoint-sha256 "$CHECKPOINT_PIN" \
  --sender-inventory sender.json --sender-inventory-sha256 "$SENDER_PIN" \
  --public-key receiver.pem --receiver-key-sha256 "$RECEIVER_KEY_PIN" \
  --signature checkpoint.sig --output checkpoint-review.json
```

The receiver signing message is domain-separated from the original
acceptance inventory; signatures are not interchangeable. The verifier
requires the exact selected checkpoint, public-key fingerprint, sender
inventory, baseline, fleet/delivery scope, selected history and both
receiver head pins. It rejects a validly signed alternative arrival
order or rewritten prefix even if the new final head is independently
selected, unless the old independently pinned prefix also matches.
All rows, including the retained old prefix, must correspond to actual
events in the selected suffix. Sparse claims and out-of-sweep-order
arrival remain explicit; export and review never silently discard
claims. The verifier reports disagreements with exit two, refusal with
exit one and no new receipt, and no disagreement with exit zero.

Checkpoint verification is a commitment-continuity check, conditional
on the independently retained prior head and new head. It is not proof
of a complete receiver inventory, physical custody, simultaneous
capture, authenticated HTTP origin, downstream delivery, recovery,
acknowledgement or retry/trading authorization. Signing preparation
checks the chain and pins but does not verify the selected history.
The reviewer need not possess the receiver SQLite file or private key.
Independent head publication and authenticated application acceptance
are still deployment responsibilities. The local HTTPS test now checks
a signed checkpoint after an uncertain response and a second extending
checkpoint after an exact retry and new accepted event.

#### Mutual-TLS webhook delivery and end-to-end qualification drill

`scripts/deliver_fleet_incidents.py` also supports `schema_version: 2`
delivery configurations with an explicit `tls` selection validated by
`scripts/fleet_mtls.py` (`server_ca`, `client_cert`, `client_key`). When
present, `scripts/fleet_delivery_worker.py` admits the pinned private CA
and client certificate inside the isolated one-shot delivery worker and
passes the resulting `ssl.SSLContext` to `WebhookTransport`.

`scripts/qualify_fleet_multihost_drill.py` exercises the full operator
monitoring pipeline end to end over mutual TLS: `schema_version: 2`
session observation collection with currency-bounded subtotals (`USDT` and
`USDC`), durable sweep recording, `schema_version: 2` mTLS webhook delivery
with slow-response retry, independent receiver ledger retention, Ed25519
signed receiver inventory and checkpoint continuity verification, and
Ed25519 signed shared operator acknowledgement with portable offline
verification.
