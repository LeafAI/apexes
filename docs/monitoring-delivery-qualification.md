# Synthetic Prometheus notification delivery (#585)

The offline monitoring checks now include a disposable Prometheus 3.16.0
process with the repository's exact alert rules, a synthetic loopback
metrics exporter, and a loopback HTTP fixture implementing the Alertmanager
v2 alert submission endpoint. The configuration is generated in a private
temporary directory and includes only the selected local addresses, a fake
viewer credential, and the repository rule bytes. No engine, gateway,
exchange account, real Alertmanager or external pager is started.

The qualification verifies the following in sequence:

1. The authenticated exporter is scraped successfully while its synthetic
   kill-switch metric is zero.
2. A deliberate HTTP 401 response causes the selected scrape's `up` to be
   zero; restoring the exporter produces a new authenticated scrape.
3. Engaging the synthetic kill-switch yields the actual repository
   `ApexesKillSwitchEngaged` firing notification, with the expected
   `job`, `instance`, `severity=page` and alert name.
4. Clearing the metric yields a resolved notification for the same alert
   start timestamp, after the firing observation.

The test uses one-second scrape and evaluation intervals and a short resend
interval to bound execution. It does not change the production intervals,
thresholds or rule expressions. HTTP bodies, observed alert records and
process waits are bounded. The fixture refuses malformed submissions,
unexpected selected alert labels and invalid lifecycle timestamps. The
child process is terminated and reaped, and temporary data is removed.

Run against a trusted pinned binary locally:

```sh
python3 -m unittest discover -s scripts -p test_qualify_monitoring_delivery.py -v
python3 scripts/qualify_monitoring_delivery.py --prometheus /path/to/prometheus
```

In hosted CI, `check_monitoring.sh` extracts the executable from the
already digest-pinned monitoring image without starting a container, then
runs the drill. The emitted JSON records the rule-file SHA-256 and selected
synthetic assertions. This is a loopback protocol qualification, not a
real Alertmanager routing/grouping/inhibition test, delivery SLA,
production credential validation, or production network isolation guarantee.
Use a trusted local host and binary; other local processes are outside the
fixture's trust boundary. Actual external notification routing, pager
configuration, operator acknowledgement and deployment signoff remain open.

## Real Alertmanager routing drill (#244)

The separate `scripts/qualify_alertmanager_routing.py` drill runs a trusted
Alertmanager 0.35.1 executable with an ephemeral JSON/YAML configuration,
loopback HTTP listeners, private temporary storage and clustering disabled.
It submits synthetic v2 alerts directly, rather than changing the existing
Prometheus scrape/notification drill. It does not load deployment
configuration, credentials, trading processes or external notification URLs.

The test policy groups by job and instance, routes page and warning
severity to distinct webhook paths, and inhibits warnings only while the
same job/instance has a firing kill-switch alert. This is an illustrative
test policy, not a recommendation to suppress real trading warnings.

The drill verifies:

- The two page alerts are delivered together in one firing notification.
- A warning for the same instance is suppressed after the source alert
  is established; a different instance's warning is delivered.
- Both page alerts produce resolved notifications with the original start
  times and the selected resolution boundary.
- The formerly inhibited warning is subsequently delivered, and both
  warnings produce resolved notifications.
- Receiver names, group labels, timestamps, bounded webhook sizes and
  fixed alert identities are checked; malformed or unexpected notifications
  fail the drill rather than count as successful delivery.

Run locally with a trusted pinned binary:

```sh
python3 -B -m unittest discover -s scripts -p test_qualify_alertmanager_routing.py -v
python3 -B scripts/qualify_alertmanager_routing.py --alertmanager /path/to/alertmanager
```

Hosted monitoring CI downloads the upstream Linux amd64 0.35.1 release
archive, checks its pinned SHA-256 before extracting the selected
executable, and performs the drill. A receipt includes the exact
generated configuration hash, observed notification count and the
qualification flags. The hash varies with the ephemeral webhook port.
No external delivery, live end-to-end Prometheus-to-pager integration,
production inhibition policy, operator acknowledgement, HA or deployment
authorization is claimed. The local host and executable are trusted;
loopback is not a sandbox against other local processes.

## Retry after a temporary webhook receiver failure (#244)

The retry drill uses the same pinned Alertmanager binary and loopback-only
webhook parser as the routing drill. It submits a synthetic page for engine A
and a warning for engine B through the local v2 API. The test policy has no
inhibition, a 15-second group interval and a one-hour repeat interval; these
are qualification parameters, not deployment settings. The entire exercise
is bounded to 80 seconds, plus process startup and teardown.

For each of the page's firing and resolved phases, the receiver deliberately
returns HTTP 503 to the first two valid requests, then HTTP 200. The warning
route returns HTTP 200 without consuming the page's failure budget. Before
resolution is submitted, both firing phases must have received a 200 from the
fixture. Each subsequent resolved phase must preserve its original start time
and satisfy the chosen resolution boundary. All selected retry attempts must
preserve the same route, instance, alert, status and lifecycle timestamps.
Malformed payloads return 400 and invalidate the entire run rather than
consume a synthetic failure. The attempt limit is shared across both routes
and both lifecycle phases; concurrent requests cannot race the failure budget.

Run locally against the same trusted release:

```sh
python3 -B -W error::ResourceWarning -m unittest discover -s scripts -p test_qualify_alertmanager_retry.py -v
python3 -B scripts/qualify_alertmanager_retry.py --alertmanager /path/to/alertmanager
```

The receipt binds the generated configuration by SHA-256 and records the
selected response sequences, identities, lifecycle times and counts of 503
and 200 responses separately. A 200 records the fixture's response decision,
not proof of a remote consumer's durable commit. Further identical successful
attempts are retained rather than silently deduplicated. The test does not
establish exactly-once delivery, recovery across process restart, durable
notification storage, arbitrary HTTP error retry semantics, external paging,
or production deployment readiness. No external destination or real trading
process is used.

## Exact synthetic silence and release (#244)

The independent silence drill starts a fresh pinned Alertmanager 0.35.1
with loopback-only HTTP, disabled clustering and a private temporary
store. Its test configuration disables inhibition so silence is the
only selected suppression mechanism. It never loads deployment
configuration, production alerts or external webhook destinations.

It creates a bounded five-minute silence through the v2 API using
four **exact positive** matchers: alert name
`ApexesReconcileFoundMissedState`, severity `warn`, job
`apexes-engine` and instance `engine-a`. No regex or negative
matcher is permitted. The returned UUID is validated and the active
silence is read back before the synthetic alerts are submitted.
Alertmanager normalizes a past start to creation time and serializes
silence timestamps at millisecond resolution; the drill bounds the
normalized start by the observed POST interval and verifies the
selected expiry. The silence is not allowed to expire naturally
during the bounded drill.

A same-instance kill-switch page and another instance's warning
must both deliver while the selected warning is suppressed. The
active-alert API must identify exactly the selected silence as the
suppression source, with no inhibition. The drill samples this state
for at least three monotonic seconds after both control deliveries,
also refusing a selected webhook notification before release.
It then explicitly expires only the selected UUID via DELETE,
verifies expired silence state and the selected warning's return to
active, and requires the released firing notification with its
original start timestamp. Finally all three alerts must resolve
with the original starts and the chosen resolution boundary.

Run against the trusted pinned binary:

```sh
python3 -B -W error::ResourceWarning -m unittest discover -s scripts -p test_qualify_alertmanager_silence.py -v
python3 -B scripts/qualify_alertmanager_silence.py --alertmanager /path/to/alertmanager
```

Hosted CI uses the existing checksum-pinned Alertmanager archive.
The receipt records the selected exact matcher set, configuration
digest, suppression sampling minimum and poll count, release and
resolution boundaries, and selected notification lifecycle times.
The 45-second drill deadline and bounded HTTP bodies and notification
counts are test-harness limits. The checks are observations of a
local synthetic run, not proof of continuous production suppression,
exactly-once delivery, human acknowledgement, external paging, HA
or deployment authorization. No production silence policy is proposed.

## Offline selected Alertmanager receipt review (#244)

Retain the three synthetic routing, retry and exact-silence outputs as
`routing.json`, `retry.json` and `silence.json` in one selected directory.
Obtain each expected SHA-256 from an independently trusted selection
(e.g. an operator-approved record from the acquisition step). Computing the
hash from an untrusted replacement proves only self-consistency.

```sh
python3 -B scripts/review_alertmanager_receipts.py \\
    --root /path/to/selected-receipts \\
    --routing-sha256 "$ROUTING_SHA256" \\
    --retry-sha256 "$RETRY_SHA256" \\
    --silence-sha256 "$SILENCE_SHA256"
```

The offline reviewer requires all three roles, schema versions, pinned
Alertmanager version, exact field sets, bounded counts and independently
selected digests. It refuses unknown fields, duplicate JSON keys, incorrect
role assignment and symlink or hardlink receipt aliases. All selected file
descriptors stay open across review and a final content/identity recheck;
this detects observed replacements but is not a filesystem snapshot or
protection against a malicious local host.

For retries it reconstructs the selected four lifecycle identities, validates
two deliberate HTTP 503 responses before successful page delivery in each
phase, checks independent warning acceptance and recomputes response totals.
Duplicate successful attempts remain counted. For silence it checks the
exact four matchers, suppression sampling summary and three distinct lifecycle
identities, including control delivery before release and the selected
warning's delivery after release. All retained timestamps are explicit UTC;
starts are shared within each drill and resolution boundaries must be ordered.

The routing receipt contains only summary flags and a count, so the reviewer
does not reconstruct unretained events. The silence receipt does not retain
raw suppression samples. Configuration hashes are validated as identifiers,
not matched against unavailable configuration bytes. The report therefore
does not attest to independent execution, producer authenticity, external
paging, human acknowledgement, exactly-once delivery or deployment approval.
CI selects the fresh synthetic outputs by digest to exercise the complete
producer-to-reviewer interface, not to establish independently trusted
operational evidence. No real service or external destination is contacted
by the reviewer.

## Offline selected Prometheus delivery and outage review (#244)

Retain the three successful synthetic drill outputs as `delivery.json`,
`chain.json`, and `outages.json`, together with the exact original
`alerts.yml` used during acquisition, in one private evidence directory.
Retain the expected four digests in a separately trusted selection. CI
selects the newly produced synthetic outputs for producer compatibility;
self-hashing an untrusted replacement is not independent selection.

```sh
python3 -B scripts/review_monitoring_chain_receipts.py --root /path/to/evidence \
    --rules-sha256 "$RULES_SHA256" \
    --delivery-sha256 "$DELIVERY_SHA256" \
    --chain-sha256 "$CHAIN_SHA256" \
    --outages-sha256 "$OUTAGES_SHA256"
```

This complementary offline reviewer requires three exact receipt roles,
pinned Prometheus and Alertmanager versions, closed schemas, bounded
typed counts, explicit UTC lifecycle times, and the same selected
rule-file digest in every receipt. All four descriptors are held across
semantic checks and final rehash. Configuration digests remain labels:
the underlying generated configurations are not retained by these drills.
The rule file is checked for selected bytes, size, UTF-8 and absence of
NUL, not independently executed or interpreted. Existing promtool and
real synthetic drills still qualify rule behavior separately.

The direct Prometheus delivery receipt retains only summary flags.
The two-process chain retains ordered, non-overlapping kill-switch
and stale-data incident boundaries. The sustained outage receipt retains
the ordered EngineDown and EngineHealthTelemetryMissing incidents,
including each pending and firing observation (a bounded monotonic
elapsed value) and explicit degradation, alert-start, recovery and
resolution times. The reviewer requires the original 60-second hold
and rejects premature firing. It reports exact decimal-string elapsed
differences, including the recorded recovery-to-resolution interval.
Monotonic elapsed values and wall-clock intervals remain separate:
no clock synchronization, precise rule evaluation timestamp, or
continuous degraded-state sample stream is inferred.

The reports do not prove producer authenticity, independent execution,
raw scrape or notification contents, a live stack, external paging,
human acknowledgement or deployment readiness. The two receipt reviewers
cover different synthetic evidence sets. Issue #244 remains in progress.
