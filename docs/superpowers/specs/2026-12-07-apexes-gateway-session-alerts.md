# Gateway session lifecycle alerts (#244)

The existing authenticated gateway metrics endpoint exports a coherent
copy of the process-local session ledger. The optional gateway scrape
now has three warnings based on that contract. They do not change
gateway behavior, the alert routing policy or any engine control state.

## Expected accounting telemetry

The recording rule apexes_gateway:session_ledger_ready emits one series
per gateway scrape target and mode only when all selected accounting
series are present in the same successful scrape. The two modes are
live and replay_requested. For each mode require one started counter,
one active gauge, all ten distinct known termination reasons, one
duration histogram count and one +Inf bucket. Duplicate expected
series within a target/mode (or target/mode/reason) are not considered
complete. Unknown modes or reasons do not substitute for missing
expected series.

A source sample must have the same timestamp as the successful up
sample for that job and instance. The latter must be no older than
45 seconds, matching the existing freshness policy. This relies on
Prometheus assigning timestamps to the gateway's untimestamped samples.
The rule does not infer a healthy zero for a missing family. It checks
the accounting fields only, not all finite histogram buckets or the
duration sum.

ApexesGatewaySessionLedgerMissing warns after one minute when a
successfully scraped gateway has fewer than both current ready modes.
Older exporters lacking these metrics, metric filtering, duplicates,
partial scrapes and stale metric samples can all cause this warning.
An absent optional gateway target or an unsuccessful/stale scrape
does not fire it; use the existing gateway scrape alerts separately.

ApexesGatewaySessionLedgerInconsistent warns after one minute when a
complete current mode violates any of the following:
- started = active + sum of known terminated counts
- duration count = sum of known terminated counts
- +Inf duration bucket = duration count

Only compare the same target and mode from the same admitted scrape.
Each warning identifies the affected mode. A partial mode cannot
produce an arithmetic conclusion. The Prometheus numeric representation
is floating point; these checks are observational diagnostics, not a
cryptographic proof or a substitute for the native integer ledger.

## Abnormal terminations

ApexesGatewaySessionAbnormalTermination warns when a five-minute
counter increase is observed for serialization_failed, replay_failed,
source_closed or handler_dropped. It preserves the fixed mode and
reason labels, requires a current successful scrape and expires when
the increase leaves the window. The recording rule is not required for
this alert: a missing unrelated ledger series must not hide an
otherwise observed failure. Counter resets without an observed increase
do not fire. Peer closure, routine replay unavailability and lag/write
deadline events are excluded from this alert; the latter have their
own existing monitoring. An abnormal termination is a diagnostic
signal, not necessarily an exchange or network outage, and source
closure may occur during planned maintenance.

## Verification and operations

The separate session-ledger.test.yml fixture exercises same-scrape
admission, mixed target and mode isolation, missing and duplicated
reasons, unsupported labels, individual arithmetic discrepancies,
recovery, coherent process reset, failed/stale scrapes, zero counters
and abnormal versus ordinary reasons. The existing monitoring
qualification invokes the pinned Prometheus image's promtool for both
the original alert fixture and this new fixture.

These warnings use existing warn routing. No external delivery,
production target availability, complete session history, audit
integrity, restart authority or production thresholds are qualified
by synthetic Prometheus fixtures. Keep the feature issue in progress.
