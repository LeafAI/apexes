# F01.2.1 — Sustained baseline observation evidence

Refs #231. The existing candidate-field probe requires expanded
unverified book fields, and can fail without giving evidence about the
already observed quote fields. This independent baseline workflow uses
the exact field set requested by the Rust observed quote adapter, without
interpreting candidate prices or sizes. It reuses the existing parser,
receipt byte limits and exclusive private publication helper.

## Scope and bounded policy

The fixed scopes are Shanghai 600000 and Shenzhen 000001. Each has
six logical attempts; every attempt, including a failed one, is followed
by at least five monotonic seconds before the next request, across the
scope boundary too. Each successful original response is checked for
request-bound code, positive consistent OHLC, scale, and source time
within the existing 60-second age and five-second future tolerance.

Each scope must have at least three successful responses and two
strictly advancing source timestamps. Identical timestamp/field tuples
are counted as duplicates; changed values at the same timestamp and
regressed timestamps are refused even across a transient failure.
A maximum of two consecutive transient failures is tolerated.
The only selected HTTP retry statuses are 408, 500, 502, 503 and 504;
selected timeout and connection errors are also transient. HTTP 429,
redirects, TLS errors, malformed payloads and unclassified failures
are not retryable. No retry is hidden outside the fixed attempt budget.

A final failed attempt refuses qualification. If failure follows a
successful observation, the sequence must eventually produce a strictly
advancing observation before ending. Initial failures followed by success
are counted separately from advancing continuity after a prior success.
Multiple failure sequences before an advance can share that advance:
the counts describe observed sequences, not independent reconnect tests.

## Run and review

Schedule the manual **Eastmoney sustained baseline observations** workflow
on a reviewed revision during an active market session. It is independent
of the candidate-field workflow and ordinary CI. Closed markets, inaccessible
public endpoints, stale data or insufficient progress fail the manual run.
No successful receipt is uploaded from a failed run.

To execute locally on an authorized host:

```sh
umask 077
mkdir evidence
python3 -B scripts/qualify_eastmoney_sustained.py qualify evidence/baseline.json
```

Retain the returned SHA-256 in a separately trusted location. Review with
no network access:

```sh
python3 -B scripts/qualify_eastmoney_sustained.py verify evidence/baseline.json \
  --sha256 <trusted-receipt-sha256>
```

The closed versioned schema binds each attempt's scope, ordinal,
recorded monotonic start and end, receipt wall time and outcome.
Successes retain exact response bytes and their SHA-256; selected
transient failures retain only a fixed classification and status
(no arbitrary exception text). The reviewer replays every recorded
transition from the original successful body bytes, refuses a wrong
digest, noncanonical JSON, malformed envelope, wrong policy or
incomplete sequence, and checks file identity during bounded read.
Only successful invocations and separately trusted digests are evidence;
the destination is exclusive and never reused.

## Trust limits

This is a bounded Python HTTP baseline qualification, not execution
of the Rust polling adapter, a source signature, authenticated historical
provenance, proof of a TCP reconnection, or proof of sustained live cadence
beyond the selected interval. Recorded clocks and failure classification
remain assertions of the acquisition host; offline review cannot establish
the authenticity of the remote source or failed transport. There is no
forced fault, and a healthy sequence never proves failure recovery.
It does not qualify candidate bid/ask fields, MarketEvent emission,
exchange identity independent of the request, deployment or trading.
Both source and reconnect qualification remain in progress.

Ordinary CI runs deterministic regressions with a synthetic clock and
responses. No live Eastmoney query is performed by these tests.

## Selected multi-window campaign review

Use the offline campaign reviewer to compare independently retained
successful sustained baseline receipts across distinct acquisition
windows. Copy the original canonical receipts into one private
directory and create a versioned selection manifest in that directory.
Use separately retained SHA-256 digests, not values derived from
untrusted replacement files. For example, with placeholder digests:

```json
{
  "schema_version": 1,
  "windows": [
    {"file": "window-01.json", "sha256": "<first-selected-sha256>"},
    {"file": "window-02.json", "sha256": "<second-selected-sha256>"}
  ]
}
```

Replace placeholders with the actual lowercase hexadecimal digests and
retain the manifest SHA-256 independently. Then run:

```sh
python3 -B scripts/review_eastmoney_campaign.py evidence/campaign.json \
  --sha256 <selected-manifest-sha256>
```

The manifest selects 2 to 16 receipts in strictly increasing order of
recorded attempt-receipt wall times; equal or overlapping endpoints
are refused. Monotonic clocks can restart between windows and are
checked only within each original receipt. The reviewer replays the
unchanged sustained validation contract, including all fixed scopes,
cadence, original response bodies, success/failure classification and
source freshness checks. It refuses duplicate filenames or digests,
missing files, unsupported schemas and noncanonical receipts. Only
bounded ASCII JSON basenames are accepted; no nested paths, traversal,
absolute paths or arbitrary acquisition URLs.

The report binds the exact manifest and each original receipt digest.
It aggregates successful responses, failures, duplicate observations,
advancing observations and recovery counts strictly **within** windows.
Per-scope boundary diagnostics separately compare the last successful
observation of one selected window with the first successful
observation of the next: advanced, duplicate, conflicting or regressed
source timestamp. For equal source timestamps, a conflict means a
change to the parsed baseline tuple, not a difference in raw response
format. Discrepancies remain visible in the report. Neither advancement
nor a matching tuple proves uninterrupted delivery during the gap.
Recorded receipt-time gaps are not measured network downtime or
market-session durations. In particular, an initial failure in a new
window cannot be promoted into a recovery after a preceding window.

The manifest is bounded to 16 KiB, each receipt to 2 MiB, and the
review holds at most 18 descriptors (directory, manifest, 16 receipts).
All selected leaves are pinned before receipt semantic validation.
The final streaming digest and identity checks cover all retained
leaves and the containing directory, refusing observed late mutation
or replacement. These sequential checks do not provide an atomic
filesystem snapshot; keep the directory and ancestors controlled and
immutable during review. Relocating an unchanged selection preserves
the report; raw response bodies and selected filenames are omitted
from the report, and refusals print no positive receipt.

This tool compares selected successful observation windows, not all
acquisition attempts, and does not authenticate wall clocks or remote
source identities. Missing windows and rejected live acquisitions are
not represented. It does not establish a continuous feed, reconnect
qualification, market event validity, exchange field semantics or
authorization to trade/deploy. No network access is required.

Ordinary CI runs the synthetic campaign tests alongside the existing
Eastmoney observation regressions. These tests validate the offline
review contract rather than live market behavior.

## Selected campaign timing and recovery diagnostics

The same independently selected campaign can be inspected without network
access:

```sh
python3 -B scripts/review_eastmoney_timing.py evidence/campaign.json \
  --sha256 <selected-manifest-sha256>
```

This optional report preserves the existing window validation and descriptor
pinning through all timing calculations and final content checks. It reports
per-scope and per-window request duration, idle time, receipt gaps, signed
source age, successive successful source timestamp differences, and receipt
gap minus source timestamp difference. Distributions are count, minimum,
maximum and sum in seconds as decimal strings (empty extrema are null).
Numbers are derived from the validated recorded JSON clock values; this
does not restore precision lost in the original recording.

For successive attempts, the wall receipt gap minus the monotonic end
delta is reported separately. An absolute discrepancy greater than one
second is counted as a diagnostic, not a new admission policy or proof of
clock synchronization. Scope-transition pairs are separate from within-scope
pairs. No monotonic subtraction crosses window boundaries; those boundaries
retain the original campaign classification and recorded wall gaps.

Each consecutive transient failure run is identified by attempt ordinal.
The report distinguishes the request span from first failed request start to
successful request end, the receipt span from first failure to recovery,
and the span until the first source timestamp advancing beyond the preceding
success. Leading failures lack a preceding source observation and are not
credited with source advancement. Recovery may return a duplicate; separate
failure runs may share the same later advancing observation. These are
per-run diagnostics, not counts of independent source advances, and no
inference of connection reconnection is made. Failure classifications are
limited to the existing selected transport/HTTP categories.

Negative source ages within the original accepted clock tolerance are
retained, not corrected. Neither the recorded timestamps nor the response
bodies prove source authenticity, clock synchronization, continuous coverage,
market event emission, reconnect qualification or deployment authorization.
Ordinary CI uses synthetic test fixtures only. Issue #231 remains in progress.
