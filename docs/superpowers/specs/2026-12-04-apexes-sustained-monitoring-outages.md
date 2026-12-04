# 10.2 — Sustained synthetic engine degradation

Refs #244. The earlier delivery-chain drill recovers a brief HTTP 401
scrape outage and exercises immediate kill-switch and stale-data alerts.
This separate drill uses the same pinned Prometheus 3.16.0 and
Alertmanager 0.35.1 binaries, isolated configuration and synthetic
loopback listeners to exercise two delayed repository rules.

## Selected incidents

1. Keep the synthetic engine's authenticated scrape endpoint in
   refusal mode. Observe rejected scrapes and the selected target's
   up=0. Observe ApexesEngineDown in pending state, then its firing
   time series and real page webhook. Restore the exporter, observe
   a fresh accepted scrape and up=1, and match the resolved webhook
   to the same firing start. Confirm the alert becomes inactive.
2. Keep the endpoint authenticated and up=1 but omit the idle-age
   metric from subsequent successful scrapes. Observe the missing
   time series, ApexesEngineHealthTelemetryMissing pending and
   firing, and its actual page webhook. Restore the idle metric and
   verify a fresh successful healthy scrape, matching resolution
   and inactive alert.

The drill uses the unmodified repository rule bytes, including both
one-minute hold durations. Its temporary scrape/evaluation intervals
are one second. It requires a pending observation before accepting
firing and checks a monotonic elapsed minimum of sixty seconds from
the selected mode transition. The opposite selected rule must be
absent during each incident. Wrong identities, unexpected webhook
alerts, overlapping selected incidents, malformed responses and
premature firing observations refuse the qualification.

## Run

Use trusted local binaries, or run the existing monitoring CI script
which obtains the digest-pinned binaries and invokes this drill after
the immediate delivery drill.

```sh
python3 -B -W error::ResourceWarning -m unittest discover -s scripts \
  -p test_qualify_monitoring_outages.py -v
python3 -B scripts/qualify_monitoring_outages.py \
  --prometheus /path/to/prometheus --alertmanager /path/to/alertmanager
```

The drill uses a shared 190-second deadline for both incidents after
process startup; each request and process cleanup is bounded by the
existing helpers. The positive receipt binds rule and generated
configuration hashes, selected alert identity, recorded pending and
firing observation delays, lifecycle timestamps and scrape/webhook
counts. Failed invocations emit no successful receipt. The synthetic
clock unit test exercises both complete paths without waiting for
real alert evaluation.

## Boundaries

These are synthetic service conditions on loopback, not an actual
engine termination, a production credential failure, or a full
deployment test. The timestamps of observed states are polling
observations, not an independent continuous availability record or
an alert delivery SLA. The fixture does not authenticate the host,
binary build or external delivery. Production Grafana, gateway
degradation, externally routed paging, acknowledgment and HA remain
open. No live trading process, account, production database or
pager is contacted. No production rule threshold or routing policy
is changed.
