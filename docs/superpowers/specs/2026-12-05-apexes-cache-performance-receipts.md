# 8.4 — selected bounded cache performance receipts

## Scope

The cache qualification tests already assert exact synthetic book reconstruction
and workload bounds, and the opt-in public Binance Spot feed test reports
exchange-source age and process peak RSS. Both tests print their measurements
on stderr. Previously the CI and manual workflows piped only stdout to the
retained artifact, so the test could pass while the actual measurements were
missing from its retained log.

This change binds each retained measurement to its selected combined-stream
log and the exact successful test. It does not add a second market-data
provider, cross-process invalidation, durable recovery, or a production
performance SLA. The 8.4 project item remains in progress.

## Capture and review

Both workflows disable terminal colors, use pipefail, merge stdout and stderr
before tee, and review the selected log only after the cargo command succeeds.
The uploaded artifact contains the raw text and a versioned JSON review. The
manual workflow remains opt-in: it requires access to the public Binance Spot
feed and no trading credentials.

To review a retained artifact offline, supply its independently selected
lowercase SHA-256 (from the associated trusted artifact inventory):

```sh
python3 -B scripts/review_cache_performance.py \
  --kind synthetic --log bounded-cache-load.txt --sha256 SELECTED_DIGEST
python3 -B scripts/review_cache_performance.py \
  --kind live --log live-binance-cache.txt --sha256 SELECTED_DIGEST
```

The workflow's locally computed digest binds the review to the artifact bytes;
it is not a signature or proof of an external operator's identity. Selecting a
digest from an untrusted log after the fact does not establish provenance.

## Contract

* Only one exact test name, one measurement, and one successful single-test
  result are accepted. Both inline libtest output and independently flushed
  stdout/stderr lines are supported; stdout-only, duplicate, failed, ignored,
  truncated, wrong-test, and mixed synthetic/live logs fail closed.
* Input is a bounded regular UTF-8 file, with a selected SHA-256 of the exact
  bytes parsed. Symlinks, FIFOs, oversized input and control characters are
  rejected. The JSON output omits local filesystem paths.
* Synthetic evidence must record 256 updates, 1,024 peer deliveries and 32
  rounds. The live case must record BTCUSDT, four subscribers, exactly 400
  nonnegative source-age samples, and positive retained level counts within
  the existing 20,000-per-book safety ceiling.
* Percentiles must be unsigned ordered values; both process peak RSS
  observations must be available, positive and nondecreasing. The report does
  not infer allocator occupancy, a latency SLA, a synchronized clock, or a
  portable performance threshold. The source-age sample count does not imply
  400 distinct exchange updates, as multiple peers observe a common feed.
* Receipt review emits a versioned JSON result on success and exits nonzero
  with no JSON on failure. Workflow publication renames the temporary JSON
  only after review success; the manual workflow retains its raw log even if
  the live test or review fails.

## Qualification

```sh
python3 -B -W error::ResourceWarning -m unittest discover \
  -s scripts -p test_review_cache_performance.py -v
```

The Python regression suite covers stream layouts, digest selection and
tampering, bounded regular-file admission, invalid encodings, absent and
duplicate measurements, test identity and completion, field schema, numeric
overflow, exact workload counts, cache bounds, RSS and percentile invariants,
and CLI success/failure. The hosted synthetic test validates the real combined
Rust harness output; the manual live workflow remains the route for a fresh
public-feed observation. Distributed coherence and HA remain unqualified.
