# Opt-in public DEX RPC retry/restart qualification (1.1.2, #230)

Run from the repository root with a historical-state-capable Ethereum mainnet HTTP(S) endpoint:

```sh
APEXES_DEX_RPC_URL=https://ethereum-rpc.publicnode.com python3 scripts/qualify_dex_rpc_reconnect.py
```

The endpoint is explicit, never a production default. The script first builds the ignored Rust integration test, then binds a loopback read-only forwarding proxy. It limits request count and body sizes, rejects redirects and write RPC methods, and deliberately returns HTTP 503 once on the final hash-pinned quote-token decimals read in the retained Uniswap V2 fixture block. All other replies come from the selected real endpoint. The test uses the production V2 poller and durable journal: it requires the retained trade identity, side, exact quantity and expected price precision, then reconstructs the poller and reopens the journal before processing the actual next finalized block. It asserts continuity and unique trade IDs across both batches. The proxy independently requires exactly one injected failure, a retry beginning at chain ID, two reads of the fixture block logs and exactly one read of a different successor block. Both Rust assertions and the proxy evidence gate must pass for `qualified: true`.

This is a bounded HTTP retry and journal recovery test, not a demonstration of unfinalized subscription reconnect, arbitrary outage tolerance, endpoint trust or complete chain history. External availability, archive state retention, provider quotas and local build prerequisites can cause failure; ordinary CI compiles the ignored test without depending on the public endpoint. The deterministic proxy test runs with `python3 -m unittest discover -s scripts -p test_qualify_dex_rpc_reconnect.py`.

## Retained runner observation (not a Rust test pass)

At `2026-11-30T23:47:20.912829+00:00`, the runner directly queried `https://ethereum-rpc.publicnode.com` for chain ID (`0x1`), finalized tip (`0x194d647`), the fixture parent and block (all four header fields exact), the fixture logs (exact array), the successor (`0x66498fb62d632da6633ed7824a68e15223b0101580b8c86bcb100d28af040bf2`, parent `0x0c6080d74126ffea7292d1cd7e87c42ae503e367188e26866237382037ac5e9a`), and both pool token identities and both token decimal words via EIP-1898 hash-pinned calls (all matched). No RPC errors were observed. This verifies the endpoint prerequisites for the historical fixture, not execution of the Rust retry/restart test. Local compilation remains blocked by missing `cc`; full live qualification remains outstanding until a successful script run is retained.

## Hosted qualification and retained evidence

The separate `DEX public RPC qualification` Actions workflow can be dispatched manually and runs for same-repository PRs changing the qualification harness. It uses the explicit public mainnet endpoint above, the workspace-pinned Rust toolchain and read-only repository permissions. It retains `live-dex-rpc.log` as a run/attempt-specific artifact for 30 days, including the actual checked-out commit, UTC timestamps, endpoint, Rust version, test output and proxy evidence. A failed attempt remains a failed check (pipefail preserves the Rust/script exit status); retained logs are not proof of success unless the workflow succeeds and the final JSON says `qualified: true`. No secret endpoint or upstream response body is printed. Ordinary workspace CI runs the deterministic proxy test without public network dependence.

This workflow is a way to obtain the missing Rust execution evidence on a runner with a linker. Until the hosted run succeeds, the retained runner prerequisite probe is still the only live evidence.

## Hosted V2 qualification result and V3 extension

The [hosted qualification run 46556679046, attempt 1](https://github.com/LeafAI/apexes/actions/runs/46556679046) succeeded on commit `c5184330679cab1b4453e44521d24275af37e676` at `2026-12-01T01:52:23Z`. GitHub reports success for the deterministic proxy check, Rust retry/restart step, and evidence upload. Artifact `dex-rpc-qualification-46556679046-1` (ID `15443627606`, SHA-256 `12904a094894758c0e0f1d2bf21bf8e3fd588e5bfd602ba416f2f7dac104da2e`) was verified present and unexpired through the Actions API. This records the successful V2 run and artifact metadata, not an independent download of the artifact contents. [Ordinary CI](https://github.com/LeafAI/apexes/actions/runs/46556679290) also succeeded at that head.

The harness now accepts `--protocol v2` (the backward-compatible default) or `--protocol v3`, selecting exactly one corresponding ignored Rust test and a fresh proxy. Both protocols must independently satisfy the same injected-failure, full-poll retry, journal recovery and duplicate-ID gates in the hosted workflow. V3 additionally checks both retained adjacent headers and their exact trade identities, and checks the first trade side, quantity and price against the existing normalization fixture. Each protocol has a separate bounded request budget and reports its protocol in the success JSON.

On `2026-12-01T02:07:46.214955+00:00`, a read-only runner prerequisite probe against `https://ethereum-rpc.publicnode.com` matched chain ID 1, finalized tip `0x194d903` (beyond both fixture blocks), all fields of the three retained V3 headers, the complete one-log arrays for each block (all retained fields), and all eight EIP-1898 metadata calls in `v3-block-metadata.json`. The successor is `0xfcc1179e1f9300edc0b7c83ad26d42abf88a70f7afacc3e2ce5b435e220c54b1`. This is a prerequisite probe only; V3 Rust retry/restart qualification requires the new hosted run.

## Final acceptance evidence for issue #230

The [V2/V3 hosted qualification run 46559977974, attempt 1](https://github.com/LeafAI/apexes/actions/runs/46559977974) succeeded on `25c6a30fef01ee65896da2620685e5cd6a2b8734` at `2026-12-01T02:18:27Z`. The deterministic proxy check, live Rust qualification step (both protocols, with pipefail), and evidence upload all succeeded. The Actions API confirmed artifact `dex-rpc-qualification-46559977974-1`, ID `15445381343`, size 958 bytes, SHA-256 `5dc5775782c29202739359e4520419a6449ff7821eeccf1a4197a55b0691423e`, not expired at verification. This is verified run/job and artifact metadata, not an independent read of the archive bytes. The [ordinary CI run 46559977989](https://github.com/LeafAI/apexes/actions/runs/46559977989) passed on the same revision. PR #340 merged as `07c080529972cea4b94da0209535236f3a9d94df`.

| Remaining acceptance criterion | Evidence |
|---|---|
| Live RPC and block/log continuity | Retained V2/V3 finalized fixtures, hash-pinned metadata, real endpoint prerequisite probes and live tests at the verified revision |
| Bounded poll-and-emit of normalized trade events | Explicit V2/V3 pollers, acknowledged batches, bounded durable journal, capture companion, verified ClickHouse archive and authenticated ordinal history/live gateway; ordinary CI passed |
| Reconnect, duplicate suppression and real source evidence | Both live Rust tests inject a late HTTP 503, retry the full poll, reopen the durable journal, verify successor continuity and unique trade IDs; deterministic regression checks and hosted evidence retained |
| Reproducible verification | Explicit protocol commands above, pinned Rust version, CI and artifact identifiers, source fixtures retained in git; hosted run logs have finite retention |

The scoped remaining work in issue #230 is qualified through the opt-in finalized, single-pool V2/V3 capture path. The legacy `DexMarketDataProvider::subscribe()` is still an empty-stream placeholder, not the qualified delivery API; use the explicit capture companion and gateway routes instead. No The Graph client, unfinalized/reorg subscription, arbitrary multi-pool orchestration, or automatic journal retention is claimed. These are separate extensions, not prerequisites of the enumerated finalized polling acceptance criteria. A hosted qualification success is not a guarantee of future RPC availability or general production readiness.

## Exact historical retry trace and independent receipt review (#599)

The proxy now requires the complete selected request sequence, not just
three log reads. Each poll starts with chain ID, finalized tip, exact anchor
and next header, and a single pool/topic log query pinned to the selected
block hash. For a nonempty log result it then requires pool token0/token1,
base and quote decimal reads in order, pinned to the canonical block.
The first poll injects its single 503 at the final quote decimal read;
all other observed responses must be HTTP 200 with valid JSON-RPC result
envelopes. The retry starts from the same anchor and the successor poll
requires an adjacent header with the expected parent; an empty successor
has no metadata requests. Unexpected requests or malformed responses latch
refusal, even if the caller subsequently succeeds. This intentionally
qualifies exactly one controlled failure rather than arbitrary extra
upstream retries. Rust retains the semantic trade and journal assertions.

The test subprocess has bounded output and execution time, requires the
exact named libtest pass rather than merely an exit code, and captures
rather than prints test output. The build remains a separate bounded-time
Cargo invocation. The trusted local build environment is required; the
explicit endpoint is removed from the child environment. No new endpoint
or production configuration is introduced.

Optionally retain the exact trace evidence after successful qualification:

```sh
python3 scripts/qualify_dex_rpc_reconnect.py --protocol v2 \
  --receipt /private/new-v2-trace.json
```

Save the printed receipt digest independently. The canonical receipt binds
the selected fixture bytes, exact requests, sanitized header/log-count/
metadata summaries, statuses, response byte lengths and SHA-256 digests,
and the exact named Rust test output commitment. It does not retain raw
responses, credentials, endpoint URLs or raw test output. Exclusive private
publication is synced and reread; a failed publication can leave ambiguous
bytes, so use a new path and trust only successful invocations.

Offline review uses the same source revision and protocol:

```sh
python3 scripts/qualify_dex_rpc_reconnect.py --protocol v2 \
  --read-receipt /private/new-v2-trace.json --sha256 "$EXPECTED_RECEIPT_SHA256"
```

It requires the independently selected receipt digest, verifies the strict
canonical schema and replays the recorded trace contract without Cargo or
RPC access. It cannot independently verify the original response bodies,
Rust output, actual execution or endpoint authenticity. No deployment or
trading authority follows. Trusted immutable input directories and ancestors
are required; the descriptor identity checks are not an atomic snapshot.
Hosted qualification retains both protocol receipts and same-run offline
reviews; same-run hashing is not independent producer authentication.
Ordinary workspace CI still runs only synthetic proxy fixtures.

### Historical provider availability (2026-12-03)

Run 47101226055 failed after compilation. A separate read-only prerequisite
probe reproduced PublicNode RPC error 4444 on both selected historical
pool metadata calls (pruned history unavailable). The fixed historical
fixtures are unchanged. The hosted workflow now explicitly selects
`https://eth-mainnet.public.blastapi.io`: a separate runner prerequisite
probe passed the complete V2 (23 requests) and V3 (27 requests) selected
trace contracts against that endpoint. This is not a Rust execution pass.
The alternative dRPC public endpoint returned rate-limit errors during
that probe. No automatic failover is introduced; both live Rust tests
must pass against the explicitly selected archive-capable endpoint.
Provider availability may change. Fixed failure categories and poll/step
counts are logged without upstream messages or captured test output.
