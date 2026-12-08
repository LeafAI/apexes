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
python3 -B -W error::ResourceWarning -m unittest discover -s scripts -p test_qualify_monitoring_dashboards.py -v
python3 -B scripts/qualify_monitoring_dashboards.py --prometheus /path/to/prometheus-3.16.0
bash scripts/check_monitoring.sh
```

The monitoring check uses the existing pinned Prometheus image to validate both
Compose configurations and test the synthetic recording rules. It also runs
every expression from the four provisioned Grafana dashboards against a real
Prometheus 3.16.0 process with two synthetic engine instances and one gateway.
The runtime query drill checks healthy/degraded/unauthorized/missing/stale feed
states, per-instance isolation, nonaccepted percentage, complete histogram
p99, cache ratios and snapshot reuse. It records the dashboard/rule digests and
uses a one-second test-only recording interval while preserving the exact
production PromQL expressions. It does not start Grafana or an Apexes service.

The synthetic recording-rule cases cover:
fresh/degraded/missing/stale/recovered feeds, per-instance isolation,
positive throughput, a 25% nonaccepted example, denominator zero,
scrape failure and no-observation latency. The structural checks
validate both 24-column layouts, non-overlap, instant state mapping,
data source, refresh and read-only mounts. CI starts no trading
service.

The same `scripts/check_monitoring.sh` run also starts an isolated Compose
project containing only the pinned Prometheus and Grafana services. It never
starts an Apexes engine, gateway, Postgres, ClickHouse or trading process.
`scripts/qualify_monitoring_grafana.py` checks the live Grafana 13.3.2 API for
the exact five provisioned dashboard UIDs and titles, read-only Prometheus
datasource, required authentication, panel identities/types, exact query
expressions/ref IDs/datasource UIDs, unchanged grid coordinates, non-overlapping
24-column layouts, and dashboard refresh/time-range settings. The test tears
down the isolated Compose project and its volumes even when qualification
fails.

Its machine-readable synthetic receipt includes hashes of all dashboard JSON
and Grafana provisioning YAML, counts the 40 panels and 52 query targets, and
explicitly records `production_qualified=false`. The provisioned monitoring
wall and snapshot-work dashboards are read-only. The pre-existing `apexes-engine`
overview dashboard is deliberately reported as editable because its checked-in
source says `editable=true`; this existing behaviour is not silently rewritten.
A successful Grafana API check is not a screenshot or pixel-level visual
review. It does not close the physical display, real-feed, alert-routing or
remote-access qualification gates.

Remaining qualification: real Grafana rendering and multi-display
kiosk review, sustained actual feed load/latency and error coverage,
deployment-specific thresholds, alert routing and remote access
qualification. Follow `docs/monitoring-wall-display-qualification.md`,
complete the schema-v2 evidence and approved-threshold templates, and run
`scripts/verify_monitoring_wall_display_qualification.py` before independent
operations review. The verifier checks receipt integrity only and never marks
production qualified. This increment does not mark 9.6 done.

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

2026-12-03: the offline dashboard structure/provisioning tests passed. The
pinned Prometheus/Compose check remains the CI integration gate; the local
Docker daemon was unavailable. Physical display and live telemetry review
remain outstanding.

The risk-screen qualification includes 28 synthetic PromQL assertions
covering all seven exact dashboard expressions (counter rates checked for
positive versus observed zero), two independent engine instances, a missing
metric instance, failed scrape, stale metrics after scrape recovery, and
fresh metric recovery. The structural test binds these expressions to the
fixture so dashboard query changes cannot silently bypass coverage. The new
runtime query qualification in `check_monitoring.sh` executes every panel query
against the pinned Prometheus CI runner; local execution remains blocked by
the unavailable Docker daemon.

## Operator desktop monitoring view

The desktop operator shell also exposes a **Monitoring wall** tab beside the
Launcher and per-session consoles. It renders one read-only card per open
console; switching views does not close sessions. Closing a console aborts
its telemetry poller as well as its WebSocket client. This in-window view
complements the authenticated Grafana screens above; it does not replace them
or provide a detachable native window.

Each open console starts an independent poller against its engine's `/metrics`
endpoint. The poller derives the HTTP(S) origin from the configured `ws://` or
`wss://` control URL, discards the WebSocket path/query, and sends the same
bearer token used by the console. Redirects are disabled. Scrapes run every
two seconds after the preceding request completes, with a three-second timeout
and a streamed 2 MiB response bound. A malformed, oversized, unauthorized or
unavailable response is surfaced as degraded; the last good sample remains
visible with its age instead of being replaced with zeros. Samples older than
six seconds are stale. Counter resets suppress the corresponding throughput
rate until a new baseline is available.

The desktop cards show order-submit p95 latency from the histogram bucket
upper bound; order submissions and fills per second from counter deltas; an
order error percentage (rejected and uncertain outcomes divided by accepted,
rejected and uncertain outcomes); REST 4xx/5xx percentage; market-data idle
time; user-data stream connectivity/reconnect totals; REST rate limits; open
orders/positions; kill-switch state; and the existing heartbeat/snapshot
freshness. Risk-policy rejections and kill-switch blocks are excluded from the
desktop technical order-error rate, though the Prometheus/Grafana dashboards
above retain their separately documented nonaccepted-outcome definition.

Automated desktop coverage includes Prometheus parsing, malformed/oversized
payload refusal, histogram quantiles, counter resets, throughput/error-rate
calculation, WebSocket-to-HTTP URL derivation, bearer-token propagation,
401/403 degradation, stale-sample handling, multi-session rendering, missing
metric presentation, and tab/console lifecycle. The complete UI crate test
suite and strict Clippy run are required CI gates. A successful scrape is not
proof of exchange connectivity or account reconciliation; manual visual review
at production screen sizes and multi-process deployment qualification remain
operational follow-up evidence.


### Runtime dashboard query qualification (#271)

`scripts/qualify_monitoring_dashboards.py` starts the trusted Prometheus 3.16.0
executable against three authenticated loopback-only synthetic exporters: two
engines and one gateway. It loads the repository's wall recording rules and
executes every PromQL target extracted from the execution, gateway, risk and
snapshot-work dashboards through the actual Prometheus query API. All panel
queries must return data before the state-transition checks begin.

The drill verifies per-instance engine isolation, gateway isolation, healthy
feed state, degraded idle state, unauthorized scrape, missing health metric,
stale health sample, and suppression of stale throughput. It also checks the
observed nonaccepted order percentage, complete histogram p99, gateway cache
book percentage and snapshot book-reuse percentage. The receipt binds exact
JSON dashboard bytes and the source recording-rule file. The fixture
accelerates only the recording-rule evaluation interval to one second; every
PromQL expression remains byte-for-byte unchanged. It does not run Grafana,
verify rendered pixels, use real feeds or establish production thresholds.

The runtime drill now also performs a bounded synthetic scrape-load phase
against three engine fixtures (including one stale-health fixture) and one
gateway fixture, with 16
concurrent authenticated scrape workers and 32 requests per target. It records
per-target payload size, p50/p95/maximum scrape latency and aggregate request
rate, refusing missing requests, unauthorized targets or oversized bodies.
While Prometheus continues its one-second scrapes, eight concurrent query
workers exercise six high-value panel/recording expressions for five seconds.
The receipt records request throughput, p50/p95/maximum query latency, query
counts by expression and per-target scrape progress. The synthetic gate
requires at least 20 successful queries, query p95 below 1.5 seconds,
scrape p95 below 1.5 seconds, each request below two seconds, and at least
two fresh scrapes per target during the query phase. These thresholds are CI regression bounds for this small synthetic
fixture, not production SLOs or real-feed capacity claims.

The qualification transport deliberately uses direct literal IPv4 loopback
HTTP, with neither environment proxy discovery nor redirect following.
The fixture listen queue is explicitly sized for the 16-worker budget and
concurrent background Prometheus scrapes instead of inheriting a
Python-version-specific default. The load schedule interleaves all four
targets so that it exercises simultaneous cross-role load, not just a
burst against the first listener. The single-listener regression test
separately retains the original full 16-worker burst and the same latency
thresholds. Neither the request timeout nor the p95/max acceptance
thresholds have been relaxed.

The response reader enforces the original 2 MiB metrics-body bound and a
separate 4 MiB bound for query JSON; malformed HTTP framing, ambiguous
lengths, non-identity content encoding, redirects, non-200 status and
truncated or oversized payloads fail closed. Connections and responses
are closed even on errors. The socket timeout is an inactivity bound, not
an independently enforced whole-response deadline. Only trusted local
synthetic peers are supported by this transport.

Each direct metrics response must carry exactly one valid role-specific
counter divisible by its fixture increment. The derived positive scrape
ordinal must be distinct within that target's observation set and fall
between its pre/post fixture counters. Interleaved background scrapes may
create gaps, but duplicate responses, cached samples and wrong-role
counters cannot silently satisfy the load gate. Each target receipt now
records distinct sample counts, first/last ordinals and total fixture
scrapes during the load. Duplicate/empty target selection is refused.
Query coverage must include every configured load expression as well as
the existing total-query and scrape-progress checks.

The new transport and load-contract tests use real local HTTP peers and
verify malformed framing, timeout, duplicate observations, unauthorized
targets, proxy isolation, redirect refusal, full single-target bursts
and concurrent background scrapes. These tests exercise synthetic fixture
correctness, not externally deployed service performance.

2026-12-08 runner-racknerd qualification: Prometheus 3.16.0 was obtained
from the upstream Linux amd64 release archive with independently checked
release asset SHA-256
`68727009472a2c02e1ff7f062fd5b3e637285bffc8fc2d340c76fb449d6e0f34`.
The actual Prometheus dashboard drill passed all 32 targets/expressions,
including per-instance degraded/missing/unauthorized/stale state checks.
It completed 128 distinct authenticated direct scrapes, with worst
per-target p95 25.49 ms and maximum 25.59 ms. The five-second query load
completed 11,342 queries across all six expressions, p95 6.45 ms and
maximum 21.07 ms, with five background scrapes per target and zero query
errors. The full receipt is retained at
`docs/evidence/monitoring-wall-isolated-load-2026-12-08.json`.
These are one local observation, not a guarantee of CI or production
latency. The hosted CI path still uses the digest-pinned container; the
release binary used locally is not claimed to be that exact container
artifact. Physical multi-screen presentation and live-feed qualification
remain outstanding.


2026-12-07 runtime load observation: the pinned Prometheus 3.16.0 executable
was extracted from the digest-pinned image and the complete dashboard query
drill passed on the runner. The synthetic exporter phase completed 128
authenticated scrapes across four loopback targets with 16 workers at 102.82
requests/second; the slowest target p95 was 1,239 ms and the maximum observed
request was 1,239 ms. The five-second Prometheus query phase completed 54,269
instant-vector queries with eight workers (10,852 requests/second), p95 1.73 ms,
maximum 9.28 ms and zero errors; each target continued scraping five times.
These are synthetic local observations on the runner's two-vCPU Colima VM,
not real feed, Grafana rendering, physical-display, production-capacity or
service-level evidence. The exact receipt is retained at
`docs/evidence/monitoring-wall-synthetic-load-2026-12-07.json` and correctly
retains `production_qualified` false.

The [native wall's fresh-only scope metrics and navigation](superpowers/specs/2026-12-08-apexes-wall-fresh-coverage.md)
display per-metric coverage and independent environment subtotals,
exclude duplicate identities, and page the read-only session cards.
Retained stale scrapes do not appear as current metric values.

The [comparable scrape-interval projection](superpowers/specs/2026-12-08-apexes-metric-series-window.md)
uses consecutive successful scrapes, per-series counter deltas and
validated histogram deltas. First scrapes, failed scrapes, resets and
changed series membership do not manufacture interval throughput, error
percentages or p95 values. Native wall latency is a bucket upper bound,
not an exact per-order duration or pooled fleet percentile.

The [connection-generation telemetry fence](superpowers/specs/2026-12-08-apexes-metrics-epoch-fence.md)
discards HTTP metrics and rate baselines on each WebSocket reconnect.
The first new sample has no derived interval rate. Retained samples
from other transport generations are not displayed as current.
