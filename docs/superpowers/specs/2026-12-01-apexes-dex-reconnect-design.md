# Bounded finalized DEX journal polling and reconnect (1.1.2, #230)

Both V2 and V3 pollers expose an opt-in `run_journal` session. Existing
finite polling and delivery APIs keep their string errors, one-attempt
semantics and caller-owned cursor. The new session checks the journal's
source and reloads its committed snapshot before requesting anything.
It repeatedly validates whole finalized ranges, then commits the events
and next anchor through the existing atomic journal. Empty caught-up
polls do not append a batch; empty finalized blocks still advance the
journal. The caller owns the future and may cancel it by dropping it;
synchronous journal publication is not interruptible mid-call.

Explicit limits: 1–8 blocks per poll, 1–1024 successful cycles (including
caught-up polls), 0–8 consecutive retries, and 1 ms–60 s idle and backoff
delays. The initial backoff cannot exceed the cap. An unsuccessful poll
never consumes a cycle or updates the journal. Consecutive transient
failures sleep with capped exponential backoff, reset after success,
and fail once the retry budget is exhausted. Caught-up polls sleep before
the next cycle; backlog drains without that idle delay. Callers can run
another bounded session to continue. No detached task, endpoint switching,
unbounded storage, or automatic journal pruning.

Only request/connection/timeouts, body transport failures, and HTTP
408/429/500/502/503/504 qualify for retry. Other HTTP statuses, malformed
RPC envelopes/results, chain/anchor discontinuity, metadata mismatch,
normalization errors and journal failures terminate the session. Retry
classification is internal and typed rather than based on error strings.
Error messages do not expose endpoint credentials. Retries reread the
whole range and metadata at the last committed anchor; a failure late in
acquisition cannot publish partial events. The journal remains the only
progress authority, including on restart after an ambiguous disk error.

Regression tests use the existing complete public V2 block/log and
hash-pinned metadata fixture, replayed through wiremock. Exercise 503 and
429 recovery, restart and caught-up cycles, late metadata transport
failure, finite exhaustion, permanent HTTP refusal, invalid metadata,
invalid session budget, and missing committed state. No live outage or
production downstream consumer is qualified by these tests. Local pinned
format checks are available; local compilation was attempted but the
runner lacks a C linker. Hosted CI remains the execution gate.
