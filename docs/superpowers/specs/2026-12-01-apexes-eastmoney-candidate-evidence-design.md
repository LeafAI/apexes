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
