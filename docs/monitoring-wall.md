# 9.6 — Multi-screen system monitoring wall

The monitoring-only Compose overlay provisions three read-only wall
Grafana dashboards and a separate gateway snapshot-work diagnostics dashboard. It retains the original engine dashboard, authentication,
loopback bindings, pinned images and secrets. No trading process is started
by the wall. All screens and diagnostics use the existing Prometheus data source.

## Display

Start the existing monitoring profile according to the runbook. On separate
display computers or browser windows use the authenticated Grafana URLs:

- Screen 1, execution: `/d/apexes-wall-execution`
- Screen 2, market data: `/d/apexes-wall-gateway`

Use each browser's full-screen or Grafana kiosk mode. Default time range
is 30 minutes; refresh and scrape/evaluation intervals are 15 seconds.
Grafana must remain reachable only through an approved authenticated
access path (for remote viewers, use an approved tunnel rather than
publishing the loopback ports). Optional gateway metrics require the
existing gateway scrape overlay. No anonymous access is added.

## Signals and boundaries

Every series is per instance, not a cross-account or cross-venue
aggregation. The feed state is an instant query:

- 0 / UNKNOWN: target absent, scrape failed or older than 45 seconds,
  or required feed metric missing/stale.
- 1 / DEGRADED: fresh metrics report idle over 15 seconds, or the
  gateway forwarding task reports inactive.
- 2 / WITHIN FEED THRESHOLD: fresh metrics are within the above checks.
  This does not attest connectivity, per-symbol freshness, exchange
  state or ability to trade. In particular startup idle gauges may
  be zero before the first event.

Prometheus recording rules derive order attempts per second, nonaccepted
percentage, order submit p99, gateway received events per second and
refused depth inputs per second. Rates use observed 5-minute counter
windows (including Prometheus reset handling). A zero/absent order
denominator yields no percentage. The numerator includes rejected,
uncertain, risk-rejected and halted attempts; it is not solely a
transport error rate. Lazily created counter series need enough samples
to contribute a rate. Zero is only relative to observed rates; not
proof of complete event instrumentation. The latency quantile is an
approximate histogram statistic, not a raw percentile or end-to-end
latency; no submissions observed means no point.

Panel queries gate on scrape freshness and current metric timestamps.
No zero-fill or interpolation across missing samples. Per-instance
labels disambiguate concurrent engines/gateways. State is not an
authorization signal; existing watchdogs, alerts and risk enforcement
remain unchanged. Browser/Prometheus connection failures must be treated
as unknown, not as healthy cached visuals.

## Verification

```sh
python3 scripts/test_monitoring_wall.py
bash scripts/check_monitoring.sh
```

The latter uses the existing pinned Prometheus image to validate both
Compose configurations and test the synthetic recording rules:
fresh/degraded/missing/stale/recovered feeds, per-instance isolation,
positive throughput, a 25% nonaccepted example, denominator zero,
scrape failure and no-observation latency. The structural checks
validate both 24-column layouts, non-overlap, instant state mapping,
data source, refresh and read-only mounts. CI starts no trading
service.

Remaining qualification: real Grafana rendering and multi-display
kiosk review, sustained actual feed load/latency and error coverage,
deployment-specific thresholds, alert routing and remote access
qualification. This increment does not mark 9.6 done.

### Histogram integrity (#497)

The wall p99 requires all eleven fixed telemetry bucket rates (ten finite
bounds plus +Inf) to have recent samples within 45 seconds and usable
five-minute rates. The count must be fresh and positive, the infinity
rate must equal the count rate, and cumulative bucket rates must be
nonnegative, nondecreasing and no greater than the count. Invalid or
incomplete observations suppress the latency point instead of allowing
Prometheus to repair a nonmonotonic histogram into a plausible percentile.
Exact comparisons intentionally favor unknown over potentially misleading
latency; independently extrapolated rates can be refused. The fixed schema
must track the engine histogram definition. These checks do not prove
complete scrape history or actual end-to-end latency.

Synthetic rule tests cover a positive observation, missing bucket, stale
bucket and recovery, count mismatch, and nonmonotonic bucket rates.

### Screen 3 — risk and reconciliation

The additional authenticated dashboard `/d/apexes-wall-risk` retains the
same 15-second refresh, protected data source and read-only provisioning.
It shows reported kill switch, user-stream connectivity by family, positions
remaining after flatten, reconciliation runs by result, corrections,
reconnects and REST rate limiting. Each signal is scoped to its original
instance and labels and gated on current scrape and metric freshness.
Missing metrics remain unknown; a reported disconnected stream is distinct
from a missing stream. A reported disengaged kill switch or connected stream
is not a green readiness verdict. No aggregate across accounts, control
command or automatic incident response is introduced.

2026-12-03: all three offline dashboard structure/provisioning tests passed.
Container-backed Prometheus/Compose qualification remains required; the local
Docker daemon was unavailable. Physical display and live telemetry review
remain outstanding.

The risk-screen qualification now includes 28 synthetic PromQL assertions
covering all seven exact dashboard expressions (counter rates checked for
positive versus observed zero), two independent engine instances, a missing
metric instance, failed scrape, stale metrics after scrape recovery, and
fresh metric recovery. The structural test binds these expressions to the
fixture so dashboard query changes cannot silently bypass coverage. The
PromQL assertions are prepared for the pinned Prometheus CI runner; local
execution remains blocked by the unavailable Docker daemon.
