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
