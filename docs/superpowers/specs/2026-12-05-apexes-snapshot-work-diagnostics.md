# 9.6 — Gateway snapshot-work diagnostic dashboard

Refs #271. PR #658 shares immutable per-book snapshots across
subscriptions and exports logical contents and actual work counters.
Operators need to distinguish repeated subscription contents from
actual materialization and reference reuse. This adds a separate
authenticated read-only Grafana dashboard at
`/d/apexes-gateway-snapshot-work`. The three existing seven-panel
wall screens and engine dashboard are unchanged.

## Signals

All recording rules use the gateway job and retain instance identity.
Six five-minute rates expose constructed subscriptions, logical books,
logical levels, built books, built levels and reused books. A rate
requires a fresh successful scrape and a metric sample no more than
45 seconds old; it must be finite and nonnegative. Missing metrics,
including new counters absent from an older gateway, remain unknown.
Observed zero rates remain zero. Prometheus applies normal counter
reset handling; no cross-instance sums or invented denominator values
are introduced.

Two descriptive percentages compare observed work:
- Reused books / logical books, only when logical book rate is positive,
  reused rate is at most logical rate, and built plus reused rate
  reconciles to logical rate within a relative 1e-9 tolerance for
  floating-point arithmetic.
- Built levels / logical levels, only when logical level rate is
  positive and built rate does not exceed logical rate.

Counters are independently updated atomics; a scrape is not a
transaction. Rate extrapolation and resets may also cause transient
inconsistency. The dashboard suppresses inconsistent percentages
rather than clipping them. Raw observed rates remain separately
available. The percentages are not an exact per-subscription
accounting proof. The first describes reference reuse, the second
describes copied price-level work, not bytes, allocation overhead,
network throughput, measured latency improvement or delivered data.

## Provisioning

The new model uses the existing protected Prometheus datasource and
15-second refresh, with four nonoverlapping time-series panels.
The monitoring-only Compose overlay and disposable Grafana
qualification both mount the exact same read-only model. The
qualification now expects five dashboards and seven refused anonymous
protected API routes. No new credentials, public port, control
endpoint or trading service is introduced.

## Verification

The complete Prometheus 3.16.0 wall rule suite includes synthetic
reuse, rebuild, empty and idle subscriptions, missing and stale
counters, older exporter versions, mismatched rates, failed and stale
scrapes, wrong jobs, reset handling and the exact freshness cutoff.
The dashboard contract regression verifies all eight queries, units,
bounds, instance legends, no-value handling and layout. The existing
Grafana fixture tests verify the additional selected model and anonymous
access boundary. Run:

```sh
promtool test rules deploy/monitoring/wall/rules.test.yml
python3 -B scripts/test_monitoring_wall.py
python3 -B -m unittest discover -s scripts -p test_qualify_wall_provisioning.py -v
```

Hosted Docker-backed provisioning and real browser rendering remain
separate qualifications. Production gateway load, memory and latency
improvements are not established by these synthetic measurements.
Issue #271 remains in progress.
