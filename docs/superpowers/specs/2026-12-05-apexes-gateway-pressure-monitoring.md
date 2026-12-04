# 10.2 / 9.6 — Gateway cache and client pressure signals

Refs #244. The gateway already exports validated retained book and
level occupancy, configured limits, local invalidations, receiver lag,
and outbound WebSocket write deadline counters. This change exposes
these separately in the existing monitoring wall and alerts. It
does not modify gateway execution, capacity or timeout settings.

## Recording rules and display

The gateway wall retains its existing seven-panel footprint. The
depth-refusal panel also shows locally generated invalidations.
The cache panel shows separate book and total-level utilization
percentages instead of an absolute level count. The client pressure
panel separates lagged-client closures from outbound write-timeout
operations. These are distinct observations, not additive counts
of unique failed clients. The absolute cache gauges remain available
at the protected metrics endpoint.

Each series is per job and instance; no aggregation across gateways
or zero fill is used. Rates require a five-minute range and at least
two samples as required by Prometheus. Freshness requires an observed
successful scrape and a latest metric sample no more than 45 seconds
old. The cache ratios additionally require matching fresh limit
gauges, positive limits and usage between zero and the limit,
inclusive. Missing, stale or inconsistent inputs produce no sample.
This is not per-book capacity or overall exchange health.

## Alerts

ApexesGatewayClientWriteTimeout warns on an observed increase in
the write-timeout counter over five minutes with fresh telemetry.
ApexesGatewayCacheBooksPressure and ApexesGatewayCacheLevelsPressure
warn after valid utilization remains at or above 90% for one minute.
These are initial operational warning thresholds, not an SLA or
automatic intervention. The existing gateway lag, feed-health and
scrape-failure alerts are unchanged. Missing pressure metrics do not
produce a zero or a pressure warning, and no new mandatory target
is introduced for older gateways or absent optional gateways.

The alerts can load independently of the optional wall recording
rules. Both use per-instance freshness predicates; a cached observation
at exactly 45 seconds is still eligible. A pressure warning can
therefore remain eligible briefly after the last successful metric
sample. An invalid or stale sample does not establish recovery.

## Verification

```sh
promtool check rules deploy/prometheus/alerts.yml deploy/monitoring/wall/rules.yml
promtool test rules deploy/monitoring/prometheus/alerts.test.yml
promtool test rules deploy/monitoring/wall/rules.test.yml
python3 -B scripts/test_monitoring_wall.py
```

New synthetic tests exercise distinct instances, threshold entry
and resolution, counter resets, absent and stale telemetry, failed
scrapes, invalid and missing limits, a wrong job, true zero rates,
and the exact freshness boundary. Dashboard regressions verify
stable footprint, units, distinct legends and unknown handling.

No production scrape, real network backpressure, remote alert
delivery or capacity tuning is qualified by this change.
Issue #244 remains in progress.
