# Eastmoney candidate-field evidence probe (#231)

Run `timeout 180s python3 scripts/probe_eastmoney_quotes.py --samples 3` during the SSE/SZSE continuous trading session, or dispatch the `Eastmoney candidate-field evidence` Actions workflow. No credentials or private endpoint are needed. The exact public endpoint and two scopes are fixed. Two to six logical requests per exchange, sequential five-second spacing after completion, ten-second per socket operation timeout, no redirect or application retries, 64 KiB response cap, and a process deadline in the documented command/workflow bound the probe. On an error it stops that scope but still samples the other. The probe does not bypass HTTP failures or rate limits.

The script validates the previously observed price/identity/scale/timestamp fields, freshness (60 seconds past, five seconds future), strict JSON key uniqueness and integer representations. It records candidate fields f19/f20/f39/f40/f107 verbatim as integers without asserting the side, price scale, lot/share unit or exchange-ID meaning. It retains selected fields, source age, UTC receipt time, request elapsed time and SHA-256 of the received response, not the complete original body. Each scope requires the full requested sample count and at least one strictly advancing timestamp without regression or conflicting same-timestamp values. Both scopes must pass for exit zero. Identical samples do not count as advancement. This is a sampled candidate-field prerequisite, **not** live Rust polling/reconnect qualification, continuous market availability, bid/ask validation, or permission to emit a MarketEvent. The output explicitly leaves `market_event_qualified` and `reconnect_qualified` false.

Ordinary CI executes deterministic Python tests only; the separate manual workflow retains logs even on failed probes. Local runner tests passed, including refusal of stale/future/mismatched/malformed/oversized responses, duplicate-only observations, conflicting/regressed timestamps, and failure of one exchange without skipping the other.

## Actual observation

2026-12-01T03:36:21Z, racknerd runner: the two-sample probe returned HTTP 502 on the first request for both `1.600000` and `0.000001`, exit 1, `both_scopes_observed: false`. No candidate values were obtained, and no live source qualification is claimed. The earlier historical observed-quote fixtures are unchanged. Issue #231 and feature 1.2.1 remain in progress. The legacy generic subscription remains empty until real book field semantics, live stream cadence and reconnect are independently established.

## Retained original response evidence and offline review (#592)

The existing stdout-only probe remains available. A successful selected
observation sequence can now optionally retain all original response bytes:

```sh
timeout 180s python3 scripts/probe_eastmoney_quotes.py --samples 3 \
  --receipt /private/new-eastmoney-observations.json
```

The receipt is not produced when either scope fails or does not advance.
The successful run prints a SHA-256 digest of the complete receipt. Retain
that digest independently, using a separate trusted channel or storage.
The receipt contains only accepted responses, up to 12 bodies of 64 KiB
each, exact base64 encodings, body digests, scope and sample indexes, wall
receipt timestamps and monotonic request boundaries. It has a 2 MiB limit.
The retained file is exclusively created with mode 0600, reread and synced
along with its immediate parent. A failed publication can leave ambiguous
bytes; never treat a failed invocation as a successful receipt. Preserve the
file and use a fresh path on retry. Trusted private directories, immutable
ancestors and a filesystem supporting directory sync are required.

Offline review selects the same sample count and the independently retained
digest. It performs no HTTP requests:

```sh
python3 scripts/probe_eastmoney_quotes.py --samples 3 \
  --read-receipt /private/new-eastmoney-observations.json \
  --sha256 "$EXPECTED_RECEIPT_SHA256"
```

The verifier refuses unexpected envelope fields, noncanonical JSON/base64,
unsafe files, digest mismatches, incomplete or reordered samples, invalid
clock values, recorded cadence under five seconds (including across the
scope boundary), regressed receipt times and regressed/conflicting source
timestamps. It reruns the existing candidate-field parser against each
retained body at its original recorded receipt time, requiring advancement
in both scopes. The immediate parent and opened/named leaf identities are
checked through review. These are sequential checks, not an atomic snapshot
or defense against hostile directory writers.

The original body bytes and recorded observation contract are validated;
source authenticity, truth of recorded clocks, independent provenance,
current freshness, exchange size units, live reconnect and market-event
qualification are not established. A selected receipt is not permission to
trade or deploy. No live request is made by the regression tests. The
manual workflow keeps the raw receipt and same-run review when successful,
and retains the original probe log even on failure. Same-run hashing is
not independent producer authentication. Ordinary PR CI tests synthetic
fixtures only and never depends on external Eastmoney availability.

## Complete bounded candidate attempt receipts

The original successful-only receipt contract remains unchanged. The new
opt-in attempt collector retains complete negative observations as well,
including a refused scope, invalid response body, duplicate-only source
sequence, or an access refusal before either scope succeeds.

```sh
umask 077
timeout 180s python3 -B scripts/review_eastmoney_attempts.py --samples 3 \
    --receipt /private/new-attempts.json
```

The two existing fixed scopes and candidate fields are used. Each scope
has two to six attempts, at least five seconds after the preceding request
finishes. There are no retries. A bounded retained body is parsed using
the existing exact candidate parser; invalid bodies, regressing timestamps
and conflicting same-timestamp data stop the current scope. Identical
observations are counted but cannot qualify as advancement.

An HTTP 408/500/502/503/504 stops the current scope; the second scope may
still be attempted once according to its own selected budget. All other
HTTP status failures, including 401, 403 and 429, stop the entire
collection. An unclassified request failure or an unretained response
also stops the entire collection. Error messages and HTTP error bodies
are not retained. Bounded original response bodies, including malformed
responses, are retained verbatim in base64 and may contain arbitrary
untrusted public response content; handle them in private evidence
storage and do not execute or render them as active content. The raw
bytes of an unavailable or oversized response are not asserted to exist
in the receipt.

The collector emits its digest-bound review and exits zero only if both
scopes complete with an advancing source timestamp. Exit one may mean a
complete negative receipt or a refused/incomplete invocation; inspect the
report and independently retain the emitted digest. A process timeout
or a failed write may leave no complete receipt. Do not accept partial
or ambiguous bytes. Use a new private path for every explicit collection.
The command does not automatically retry or reopen a refused scope.

```sh
python3 -B scripts/review_eastmoney_attempts.py \
    --read-receipt /private/new-attempts.json --sha256 "$EXPECTED_SHA256"
```

Offline review checks the selected regular file and its directory with
pinned descriptors, final content rechecks, canonical JSON/base64, the
fixed envelope, bounded samples, source and wall-clock ordering, recorded
monotonic cadence, exact body hashes and the stop policy. The complete
recorded attempt sequence is reconstructed: omitted required attempts,
additional attempts after terminal failures, fabricated body digests
and inconsistent scope order are refused. A valid negative receipt
returns zero in review mode, meaning the recorded contract was checked,
not that collection succeeded. Per-scope summaries classify only
recorded observations; candidate integers remain semantically unqualified.

The separate manual Actions workflow retains positive or negative
receipts, same-run offline review and original collector exit status.
It still fails qualification for negative collection results. Ordinary
PR CI runs only synthetic tests. Neither same-run digest selection nor
these observations establish actual request execution, exchange identity,
book-field semantics, executable quotes, continuous coverage, reconnect
qualification or deployment authorization. Feature 1.2.1 and #231 remain
in progress.

## Runtime polling attempt stream

The Rust observed-quote poller exposes an opt-in finite
`EastmoneyQuotePoller::into_attempt_stream(max_attempts, max_consecutive_retries)`
for callers that need all completed logical fetch outcomes, rather than
only advancing quote snapshots. This does not change the legacy
`into_observation_stream` result or the direct `poll` interface.

Each record contains a one-based attempt ordinal, monotonic start/end
offsets from construction of the finite stream, remaining fetch budget,
the current consecutive transient failure count, an outcome, and the
local continuation disposition. An updated outcome carries the accepted
normalized quote. An exact duplicate is unchanged. Failed outcomes
carry only the fixed transient or fatal class: no arbitrary error text,
endpoint URL or upstream error body is returned in the new interface.

A successful fetch (including an exact duplicate) resets the consecutive
transient count. A transient failure increments it, including a final
failed attempt; it is retried only if both the remaining attempt and
consecutive retry budgets permit. Fatal failures stop the stream even
if budget remains. A final transient failure records either attempt
limit or retry limit, with attempt limit taking precedence if both
apply. A final successful attempt records attempt limit. A fatal
failure preserves the preceding consecutive transient count without
classifying itself as transient.

Both stream interfaces use the same bounded state machine, retaining
the existing per-fetch transport classification and source-age and
identity checks. The quote-only stream filters unchanged records and
intermediate transient retries, and still returns terminal error
messages. The attempt stream does not return the legacy error string.
A disposition of Continue or Retry describes what the stream would
do if polled again; it does not assert another request happened.

NotDue waits do not consume a fetch or emit a record. The existing
monotonic completion-based network cadence remains in force; record
completion includes local validation and may follow the deadline
anchor slightly. Offsets are not network latency or source time.
Polling is pull-driven and single-instrument; no background task,
cross-instrument rate gate, or automatic restart is introduced.
Dropping the stream stops further requests. In-flight cancellation or
process interruption may leave an attempt unrecorded.

The existing workspace tests exercise the actual loopback HTTP
transport. New regressions cover every outcome, retry-reset after
duplicates, final-attempt exhaustion, fatal refusal with budget
remaining, no speculative requests, budget validation, and an
existing pending deadline. These records are local normalized
observations, not raw HTTP receipts, independently authenticated
exchange evidence, executable market data, or deployment approval.
