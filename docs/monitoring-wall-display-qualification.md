# 9.6 production display and feed qualification

This runbook is the outstanding human/deployment qualification for the
monitoring wall. Automated PromQL, exporter-load and query-load checks are
necessary but do not qualify a deployed Grafana wall, a physical multi-screen
installation, a real exchange feed, or external alert delivery. Keep issue
#271 In Progress until the required evidence is retained and reviewed.

## Preconditions and safety

- Use a dedicated non-trading or explicitly approved test deployment. Do not
  change trading, risk, reconciliation, kill-switch or account state to make a
  dashboard look healthy.
- Record the exact Apexes commit, Grafana and Prometheus versions, image
  digests, dashboard JSON hashes, recording-rule hash and deployment config
  hash. The dashboard/rule hashes must match the versions actually provisioned.
- Use read-only viewer credentials. Do not place bearer tokens, passwords,
  private URLs containing credentials, API keys or account identifiers in the
  receipt, screenshots, shell history or this repository.
- Keep Grafana and Prometheus bound to approved private interfaces. Remote
  viewing must use the approved authenticated tunnel/access gateway; never
  expose anonymous Grafana or Prometheus ports to the public Internet.
- Select deployment-specific thresholds with the operations owner before
  collecting data. The synthetic CI limits are not production thresholds.

## Physical display review

Review the execution, market-data/gateway and risk/reconciliation dashboards
on separate physical displays or the actual intended kiosk devices. If the
deployment uses fewer displays, document the intended layout and review every
dashboard at its production window size. At minimum inspect 1920x1080 and the
actual deployment resolution, browser zoom 100%, kiosk/full-screen mode and
normal operator viewing distance.

For each screen verify:

1. The correct dashboard UID and title are visible, the time range is 30
   minutes, refresh is 15 seconds, and the data source is the approved
   Prometheus source.
2. No panel overlaps, clips units/labels, hides legends, truncates instance
   identity, or requires scrolling for the primary operational signals.
3. Multiple engine/gateway instances remain separately identifiable. No
   cross-account, cross-venue or cross-instance aggregation is mistaken for a
   single healthy service.
4. Healthy, degraded, missing, stale and unauthorized states are visually
   distinguishable. Unknown/missing data must not appear as a healthy zero.
5. Histogram p99 and rate panels show their documented units and caveats; an
   absent or incomplete histogram must not display a plausible latency value.
6. The dashboard remains readable after refresh, browser reconnect, time-range
   change and a normal Grafana page reload.

Capture a screenshot per screen at the intended resolution. Record each
screenshot's relative evidence path and SHA-256 in the qualification template.
Redact account IDs, private hostnames, tokens and any user-identifying data.

## Real-feed and multi-process observation

Use at least two independent engine instances and one gateway, with actual
approved market-data traffic. Keep instance labels stable and verify each
series maps to the intended process. Observe for at least 30 minutes after
warm-up; extend the period to cover the deployment's normal high-volume
window. Record:

- event, order-attempt, fill and gateway forwarding throughput;
- order-submit histogram p50/p95/p99, with the histogram bucket/count
  integrity and metric freshness visible;
- accepted/rejected/uncertain outcomes and the separately defined technical
  error/nonaccepted rates;
- scrape success, scrape duration, scrape gaps, exporter response sizes,
  missing metrics and stale samples;
- CPU, memory, Prometheus series/cardinality, query latency and dashboard
  refresh duration at the expected process count;
- reconnects, rate limits, market-data idle, gateway lag and recovery time.

Compare every measured value with the thresholds approved before the run.
Record the sample interval, warm-up exclusion, process count, data source,
observed sample count and any gaps. A low error rate during an idle market is
not evidence of capacity. A successful synthetic query or scrape is not a
real-feed observation.

## Degraded-state and recovery review

Under an approved test window, observe each of the following without placing
orders or disabling risk controls:

- one engine scrape becomes unauthorized while another engine remains healthy;
- one required feed metric is absent, then restored;
- one feed metric becomes stale while the scrape endpoint remains reachable;
- a gateway scrape fails and later recovers;
- one engine/gateway process restarts and reappears with its own instance label;
- Prometheus or Grafana temporarily becomes unavailable and then reconnects.

For every case verify that the affected signal becomes unknown/degraded within
the documented freshness bound, unrelated instances remain unchanged, stale
throughput is suppressed, and recovery requires a fresh successful sample.
Record the observed start/end UTC times and screenshots or metric-query
captures. Do not interpret a recovered scrape as exchange/account
reconciliation.

## Alert routing and remote access

Verify approved page and warning routes using a non-production receiver and
synthetic alert identities. Record receiver identity, firing and resolved
observations, acknowledgement and operator handoff. Do not send test pages to
real pagers or public webhook destinations without explicit authorization.
Verify the viewer role cannot mutate dashboards, data sources, alert rules or
trading controls. Verify anonymous access is denied and remote access is only
through the approved tunnel/gateway. Record the tested route and policy hash,
not credentials or private connection strings.

## Offline evidence verifier (schema v2)

The template is `monitoring-wall-display-qualification.template.json` (schema
version 2). Keep the completed receipt, approved threshold manifest and
screenshots in an access-controlled evidence directory outside this Git
worktree. Do not commit production screenshots, private deployment values,
account identifiers, viewer tokens or receiver details.

For each execution, gateway and risk dashboard entry, record the physical
display identifier and native resolution, then retain exactly two reviewed
captures: `reference_1920x1080` and `deployment_native`. Both captures must be
PNG or JPEG files beneath the evidence root, at 100% browser zoom and kiosk or
full-screen mode, with their SHA-256 digests. Paths are relative to the evidence
root; the verifier refuses absolute paths, traversal and symlinks. When fewer
than three physical displays are available, complete the explicit
`layout_exception` with the intended review layout and reviewer instead of
reusing a display silently.

Copy `monitoring-wall-display-thresholds.template.json` into the private
evidence directory and have the operations owner approve its limits before the
observation starts. The manifest must bind to the exact Apexes commit and
include an approval reference, approving owner, approval timestamp and every
required minimum/maximum. The receipt records the manifest file's SHA-256 and
reference. Do not use synthetic CI values as deployment thresholds.

Run the verifier from a checkout of the exact deployed Apexes commit:

```sh
python3 -B scripts/verify_monitoring_wall_display_qualification.py \
  --receipt /secure/evidence/monitoring-wall-display-qualification.json \
  --thresholds /secure/evidence/approved-thresholds.json \
  --evidence-root /secure/evidence/screenshots \
  --repo-root /path/to/apexes-at-deployed-commit
```

Exit code `0` means the declared evidence bundle is complete for independent
review; exit code `2` means one or more checks are missing or failed. The JSON
summary lists check names but does not echo screenshot paths, display IDs or
reviewer/owner names. The verifier binds all four dashboard JSON files, the
recording rules and the monitoring Compose overlay to the exact source commit;
checks pinned Prometheus/Grafana image digests and authenticated access mode;
validates screenshot hashes and resolutions; and checks the post-warm-up
observation duration, instance/sample counts, approved metric limits, degraded
recovery results, alert-route observations and independent sign-off.

This is a structural and integrity check of the submitted receipt, not an
attestation that screenshots depict the real deployment or that metric sources
are authentic. The threshold approval and human sign-off fields are not
cryptographically authenticated. The verifier always emits
`production_qualified=false`, `deployment_authorized=false` and
`trading_authorized=false`, even when all evidence checks pass. Independent
operations review and the actual deployment decision remain external gates.
The regular monitoring CI runs the verifier's adversarial unit tests; it does
not supply production evidence or run this verifier against a real receipt.

## Evidence and decision

Fill the schema-v2 `monitoring-wall-display-qualification.template.json` with
the exact versions/hashes, physical display IDs, native and 1920x1080 screenshot
hashes, observation window, real-feed source class, threshold-manifest digest,
measurements, degraded-state results, alert-route observations and reviewer
signoff. Store the completed receipt, threshold manifest and screenshots in
the approved private evidence location; do not commit production screenshots
or sensitive deployment details to this repo. Run the offline verifier above
before submitting the evidence for independent review.

A pass requires every applicable screen, real-feed load, degraded/recovery,
alert-route and remote-access check to pass against pre-approved thresholds.
Missing evidence, a failed check, an unknown threshold, an unavailable signal
or an unreviewed screenshot is **not qualified**. Keep 9.6 In Progress and
`production_qualified=false` until the evidence is independently reviewed by
the operations owner. This runbook and the synthetic CI receipt alone do not
complete issue #271.
