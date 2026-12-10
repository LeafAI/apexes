# F07.03 — Production validation and evidence handoff

This is a fail-closed **dossier completeness checker**, not a deployment
approval, exchange execution tool or substitute for operator review.
Do not treat synthetic recovery, hosted headless rendering or ordinary CI
as production qualification.

## Evidence requirements

Bind evidence to the exact full Git commit and SHA-256 of the intended
release manifest (binary digests, runtime/configuration identity, target
environment and dependencies). Keep sanitized evidence in a private
operator-controlled directory; do not store API keys, credentials,
private balances or raw production database dumps in Git or CI artifacts.

The release dossier has schema version 1, fields `commit`,
`release_sha256`, and `gates`. Each key in
`scripts/production_release_gate.py:GATES` must appear exactly once.
Each gate has `kind`, `status`, `reviewer`, `evidence` (relative path)
and `sha256` (exact file digest). A distinct reviewed, nonempty evidence
file is required per gate. Use blocked status for unqualified work, never
invent passing evidence. The checker does not authenticate reviewers,
verify evidence semantics or assert that a typed category is truthful.

| Gate group | Evidence and review boundary |
| --- | --- |
| Workspace CI | Exact-head successful required checks and retained run ID |
| Binance testnet startup/reconnect/restart/halt/flatten | Separately authorized isolated testnet run, actual session and exchange reconciliation, before/after observations |
| Stop, Spot unwind, stale-feed flatten policies | Explicit approved policy and qualification against unchanged or newly approved behavior |
| Physical GPU | Hardware, driver, backend, render tests and observed result; not lavapipe |
| Live network | Approved endpoint and bounded fault/recovery observation; no mainnet trading implied |
| PostgreSQL and ClickHouse recovery | Deployment-specific backup inventory, fresh isolated restore, verified application data and reconciliation, recovery time and data-loss bounds |
| Release review and critical defects | Independent review, unresolved critical defect inventory and explicit disposition; no unresolved critical defects |

Example for a single gate (illustrative; not passing evidence):

```json
{
  "kind": "authorized_testnet",
  "status": "blocked",
  "reviewer": "operator-review-pending",
  "evidence": "testnet-startup.txt",
  "sha256": "<64 lowercase hexadecimal characters>"
}
```

Run the offline check against an independently supplied expected release:

```sh
python3 scripts/production_release_gate.py private-evidence/dossier.json \
  --commit "$EXPECTED_COMMIT" --release-sha256 "$EXPECTED_RELEASE_SHA256" \
  --manifest-sha256 "$EXPECTED_MANIFEST_SHA256"
```

Exit 0 means structural completeness and file integrity only; 1 means
a gate failed; 2 means malformed/unreadable dossier or wrong identity.
Even a complete result always reports deployment_authorized=false.
The expected manifest SHA-256 must be selected independently from the
reviewed exact manifest bytes, not calculated from an untrusted dossier
at verification time. The CLI requires this additional argument and
returns the verified manifest digest in its receipt. Evidence paths must
be canonical relative paths with at most 32 components; nested directories
and leaf files are opened relative to the pinned dossier descriptor without
following symlinks. Nonregular or multiply linked files, oversized inputs
and observed file metadata changes are refused. The manifest is limited to
1 MiB and each evidence file to 64 MiB.
The directory and its ancestors must be trusted and immutable for the
duration of checking; these reads do not constitute an atomic filesystem
snapshot or protect against privileged concurrent writers.
Retain the checker output with the independently reviewed evidence.

### Selected hosted CI attempt evidence

For the workspace_ci gate, retain the exact GitHub Actions run-attempt
response and its complete attempt-specific job inventory, not only a
screenshot or an aggregate success label. Select the repository name
and immutable numeric ID, workflow ID, full PR head SHA, run ID, exact
attempt, event, and required native policy independently. For an approved
read-only GitHub CLI session, collect the original response bytes:

    umask 077
    gh api "repos/$REPOSITORY/actions/runs/$RUN/attempts/$ATTEMPT" > run.json
    gh api "repos/$REPOSITORY/actions/runs/$RUN/attempts/$ATTEMPT/jobs?per_page=100" > jobs.json

Review and retain the exact response SHA-256 pins through an independent
channel. Do not commit private repository metadata or credentials.

    python3 scripts/review_hosted_ci.py \
      --repository "$REPOSITORY" --repository-id "$REPOSITORY_ID" \
      --workflow-id "$WORKFLOW_ID" --head "$HEAD_SHA" --run-id "$RUN" \
      --attempt "$ATTEMPT" --event pull_request --native "$NATIVE_POLICY" \
      --run-sha256 "$RUN_PIN" --jobs-sha256 "$JOBS_PIN" retain \
      --run-response run.json --jobs-response jobs.json --output ci-evidence.json

Select native policy as required (both ARM64 and x86_64 must succeed)
or not-required (the native matrix placeholder must be skipped).
A successful aggregate is insufficient: the complete same-attempt
inventory, expected job statuses, exact run/head identity, successful
native-selection and aggregate gate steps, and causal job timestamps
are checked. A partially rerun attempt that contains only failed-job
retries cannot borrow earlier attempt jobs; select a complete successful
attempt instead. Unexpected or paginated inventories refuse.

The private receipt embeds exact API response bytes, not a rewritten
JSON projection; its emitted SHA-256 is a separate independent pin.
The offline review subcommand uses the same selection arguments and
pins plus --receipt ci-evidence.json --receipt-sha256 "$RECEIPT_PIN"
--output ci-review.json. It replays the evidence and byte-compares the
canonical receipt. There is no network access or GitHub credential
requirement in either command. Bounds are 512 KiB run, 4 MiB jobs,
7 MiB receipt, and 512 steps per job.

This verifier checks a selected local GitHub response's integrity and
the current Apexes CI job contract, not GitHub-origin cryptographic
attestation, latest-attempt status, workflow definition authenticity,
or the actual tested checkout tree. A PR workflow may checkout a
synthetic merge commit different from the API head_sha. The evidence
does not independently establish the release binary's build identity;
retain release provenance and reviewer selection separately. Native
CI success is not physical production GPU or live venue qualification.
No production, deployment or trading authority is granted.


## Synthetic PostgreSQL recovery

The standard CI runs an unprivileged local-only drill using actual OMS
order/fill DDL extracted from the checked-out Rust source. Two independent
temporary PostgreSQL clusters communicate only via private Unix sockets.
The source is seeded with synthetic OMS order/fill, account catalog,
EMS parent/child dispatch and account capital state/journal rows, dumped
and stopped. The target restores transactionally and checks exact values
across nine tables, twelve SQL constraint refusals and two synthetic
relationship checks. See [relational storage](relational-storage.md)
for scope and limitations. Temporary clusters and
dump are removed after the run. Only the sanitized result with backup and
DDL hashes is uploaded by CI. The PostgreSQL version is recorded.

```sh
python3 -m unittest discover -s scripts -p test_production_release_gate.py -v
python3 scripts/qualify_postgres_backup.py --pg-bindir "$(pg_config --bindir)"
```

Run as an ordinary non-root user with server and client binaries installed.
No production connection, credentials or inherited database environment is
used. This tests orders/fills and catalog rows, not complete live journal or checkpoint
restore; the result explicitly reports deployment_recovery_qualified=false.

## Operator decision boundaries

Existing [runbook](RUNBOOK.md) behavior remains unchanged. No stop-policy
change, automatic Spot holdings sale, automatic stale-feed flatten,
mainnet orders or exchange drill is authorized by this PR. Before an
actual drill, record approval, isolated testnet account and risk bounds,
expected resting orders, stop/restart/reconciliation procedure and
cleanup responsibility. Confirm actual order/fill and inventory state
from the authorized exchange, not merely a local status frame. Retain
sanitized evidence and report incomplete cleanup rather than resuming.

Physical GPU, live-network and testnet execution, production-like complete
PostgreSQL/ClickHouse recovery, explicit policy decisions and independent
release review remain open. This increment does not change the
authoritative F07.03 feature row.

## Initialize an explicitly blocked dossier

Create a fresh private directory from the independently selected intended
release identity, without collecting evidence or claiming any gate passed:

```sh
python3 scripts/initialize_production_dossier.py /private/review/new-dossier \
  --commit "$EXPECTED_COMMIT" --release-sha256 "$EXPECTED_RELEASE_SHA256"
```

The destination must not exist, and its parent and ancestors must be trusted.
The initializer creates a mode-0700 directory, mode-0600 distinct placeholder
files and a manifest with all 15 gates blocked. It never overwrites an existing
destination and never contacts exchange or deployment services. Its receipt
binds the initial manifest digest and explicitly reports incomplete dossier and
no deployment authorization. The initial receipt is not an independently
reviewed manifest commitment: after real qualification, replace the blocked
placeholders only with reviewed evidence and select the final manifest digest
independently. An interrupted initializer can leave an incomplete directory;
inspect it before retrying at a new destination. The gate checker returns exit
1 for the successfully initialized blocked dossier, as intended.

2026-12-03: all five initializer tests and all eleven existing gate tests passed.
CI runs both suites. Actual testnet drills, physical GPU, live network and
independent policy and production release reviews remain unqualified.

## Physical Metal rendering smoke qualification

On an authorized macOS workstation with a physical GPU, run:

```sh
cargo test --locked -p apexes-ui --test charts_and_layout \
  physical_metal_operator_chart_render -- --ignored --exact --nocapture
```

This opt-in test selects only the Metal backend and an integrated or discrete
GPU. It refuses CPU, virtual and unknown adapters. Three synthetic operator
console cases (light/dark 1500x1250 and narrow light 760x1700) require actual
render/readback, exact output dimensions and nonuniform pixels. It reports the
adapter, backend, device type and available driver fields. The existing hosted
software-rendering gate is unchanged. The test is headless and never sends
trading commands or connects to an exchange.

2026-12-03: all three cases passed on a physical Apple M5 Pro integrated GPU
using Metal (system hardware report: Metal 4). Wgpu did not report driver
strings. Strict Clippy for the charts/layout target passed. This is a
synthetic physical-GPU smoke result, not independent visual acceptance or
qualification of an exact production release manifest. The physical GPU gate
remains blocked until the intended release and hardware are independently
reviewed; no other production gate is cleared by this test.

### Dossier identity checks (#555)

The verifier retains each nested evidence directory descriptor while hashing
its leaf, and checks the named file and traversed directory identities after
reading. The manifest and dossier root remain pinned and are checked before
returning a result. Manifest JSON must be UTF-8. Observed path replacement
or metadata change is refused, including replacement with identical bytes.
This does not form an atomic snapshot across evidence files: all dossier
contents and ancestors must remain trusted and immutable throughout review.
No gate is cleared by these synthetic checks, and deployment authorization
remains false.

### Blocked dossier publication checks (#562)

Initialization now checks caller ownership, exact private permissions,
opened and named directory/file identities, and rereads the complete expected
inventory before syncing the dossier directory and its parent. A successful
receipt follows those syncs. Unexpected entries, observed replacements and
sync failures refuse acknowledgement and retain the incomplete or ambiguous
output for operator reconciliation; retry only at a fresh destination. A
restrictive umask may cause refusal rather than a usable output. Trusted
ancestors and an immutable destination under a cooperating writer remain
required. These checks do not guarantee storage hardware durability or an
atomic snapshot against hostile writers. Every initialized gate stays blocked.

### Review-wide evidence revalidation (#572)

The verifier retains bounded identity records for previously passed gates
and checks their named directory and leaf identities again after all gate
reads. No second full hash pass is required. Observed late changes refuse
completeness; invalid Unicode path errors use fixed diagnostics. Manifest
JSON rejects noninteger and nonfinite numbers. Trusted immutable inputs
and ancestors are still required: the checks are sequential, not an
atomic snapshot, and cannot establish evidence authenticity or authorize
any deployment.

## Explicit isolated Spot user-stream qualification (#607)

This manual probe sends a real **Testnet-only** limit order with virtual
funds, so do not run it as part of ordinary CI or against a shared account.
Obtain approval for an isolated Testnet account and confirm no other
session or operator is trading on it. Install the reviewed WebSocket
client (`python3 -m pip install websockets==15.0.1`); the redirect refusal
hook is version-specific. Both REST and WebSocket transports refuse
redirects and disable configured proxies. Provide the HMAC Testnet keys
via `APEXES_TESTNET_API_KEY` and `APEXES_TESTNET_API_SECRET` securely, never
on the command line. Select an existing private directory and unused path.

```sh
python3 scripts/smoke_binance_testnet_userstream.py \
  --approve-isolated-testnet --intent /private/new-userstream-intent.json
```

The probe checks account trade eligibility and zero account-wide open
orders, then subscribes using the signed Spot WebSocket API. It selects
a fixed 0.001 BTC limit BUY priced at 60% of the observed ticker price,
capped at 100 USDT notional; a non-matching order-test validates current
filters before submission. **No resting price guarantees no fill.**
If the candidate violates filters or exceeds the cap, the test refuses;
it does not increase size or relax the bound. It checks account-wide
open orders again before publishing a private exclusive intent file
containing the selected client and cancel IDs and order parameters.

Only after intent publication succeeds does the probe submit once.
Both execution reports must match the selected subscription, symbol,
order ID, original client ID and exact order parameters, with zero
execution. The cancellation uses the selected exchange order ID and
preselected cancellation client ID. The final REST observations must
establish terminal CANCELED status, zero cumulative execution and an
empty account-wide open-order list. A missing or ambiguous lookup is
not proof of cleanup. The probe never retries order submission, cancels
another order, cancels all orders, or tries to sell any unexpected fill.

On failure, preserve the private intent even if no response was received.
Before any retry, have the authorized operator independently look up the
original and cancellation client IDs on Testnet, verify the selected
parameters and exchange order ID, cancel only the selected order if it
is still open, check cumulative fills and balances, and reconcile the
account-wide open-order inventory. Unexpected fills need separate
operator disposition, not automatic unwind. A crash or prolonged
provider failure can leave an outstanding order despite the bounded
cleanup attempts. Never interpret the intent file as successful evidence.

The successful JSON output contains only fixed qualification assertions;
the retained intent has no credentials but contains account-specific
order identifiers and must remain private. REST calls use finite body and
time budgets; WebSocket observations are bounded in time, message size
and count. These checks are a narrow manual order/event/cleanup smoke,
not an engine restart/reconnect test, fill/fee qualification, independent
account attestation, risk-policy approval or deployment authorization.
Ordinary CI uses synthetic REST and stream fixtures plus a local loopback
redirect test; it never makes Testnet orders.

## Runtime Spot order-response identity (#609)

The Binance Spot gateway now binds a successful order submission to its
requested symbol, original client UUID and positive exchange order ID.
A successful HTTP response with a missing or inconsistent identity is
uncertain, not an explicit refusal: the exchange might have executed the
request, so reconciliation must resolve it rather than resubmit.

Spot cancellation sends both the selected exchange order ID and original
client order ID. Binance documents that both identifiers must match when
both are supplied (see the
[Spot REST cancellation contract](https://developers.binance.com/docs/binance-spot-api-docs/rest-api/trading-endpoints)).
This intentionally trades a small amount of cancellation latency for an
exchange-side identity check. The cancellation acknowledgement must
identify that same symbol, original client UUID, exchange order ID and
CANCELED state. Neither a mismatched acknowledgement nor an uncertain
response establishes that the order is terminal.

Runtime status and cumulative-execution queries now share the same
strict Spot snapshot parser. The selected symbol, exchange ID, side and
original wire quantity must agree, and the cumulative execution must
be nonnegative, bounded by the selected quantity and consistent with
the reported status. Non-CANCELED snapshots require the original
client UUID. A canceled order's client identifier can change at the
exchange; that query is bound to the previously established exchange
order ID, symbol, side and original quantity, not a guessed replacement
client ID. Only HTTP 400 with the specific -2013 error qualifies as
a negative exchange-ID lookup; server or transport errors do not.

The runtime Spot trade query requests at most 1,000 entries and uses
the same strict parser as offline terminal evidence. It refuses
saturated pages, duplicate trade IDs, different order/symbol/side,
nonpositive prices or quantities, invalid fees or fee assets, invalid
timestamps, and totals exceeding the selected wire quantity. It does
not claim a nonsaturated page is complete. The managed OMS still
compares the received trades with independent cumulative execution;
offline terminal recovery still requires exact quantity coverage.
Missing, contradictory or incomplete evidence requires reconciliation.

The selected Spot symbol must be uppercase alphanumeric and the
exchange order ID must be a canonical positive integer. These changes
are scoped to Binance Spot and retain the prior Futures paths. The
local HTTP regression suite exercises success, refusal and uncertain
responses without making an exchange request. Real Spot Testnet
reconciliation, restart qualification, exchange price bounds for
third-asset-funded sells and deployment authorization remain separate
acceptance gates.

## Stale-process launch refusal

The Spot Testnet launcher rebuilds the release binaries before opening the
operator UI. A previously started engine or market-data gateway continues to
execute the binary image it loaded at process start, and the UI can reuse an
existing gateway for a new session. The launcher therefore runs
`scripts/testnet_process_guard.py` after the build and before showing the UI.

The guard compares the start time of each managed process whose executable is
in the exact release directory with the modification time of the corresponding
freshly built binary. If any process predates its binary beyond the two-second
process-time granularity allowance, both `--check` and normal launch refuse.
An incomplete process listing, invalid identity for a managed process, missing
release binary or failed `ps` inspection also refuses; uncertainty is not
silently treated as a clean process state. Unrelated binaries and copies from
other release directories are ignored.

This is an observation-only guard. It never sends signals, kills a process,
restarts a gateway or changes a session. The operator must inspect affected
sessions in the Launcher, stop the owning session through its normal Stop path,
and rerun the preflight before launching against the rebuilt code. In
particular, do not use a broad `pkill` command against a gateway that may still
serve a live session. Unit and launcher integration tests cover stale, fresh,
unrelated, duplicate, malformed and uninspectable process states, and assert
that refusal does not stop or replace the running process. This guard reduces
stale-code reuse risk but is not itself a Testnet lifecycle or production
qualification result.

## Explicitly authorized Spot Testnet lifecycle drill

The ignored supervisor integration test
`authorized_testnet_lifecycle_reconnect_restart_halt_and_spot_flatten_policy`
exercises the real supervisor, engine, gateway and authenticated session
WebSocket through startup, client reconnect, operator halt, graceful stop,
same-session-ID restart/account reconciliation and an explicit
`Halt(flatten=true)` request. It uses a temporary no-op Drift strategy, so it
never creates a Spot order. The Spot flatten policy is deliberately
non-liquidating: the existing flatten implementation targets derivative
positions only, and the test asserts that Spot balances remain byte-for-byte
equal across the flatten request. This does not qualify derivative flattening
or prove exchange-side reconciliation beyond the observed session snapshot.

This is an opt-in testnet action, not part of CI. It refuses to start unless
the operator supplies all of the following for a dedicated disposable Spot
Testnet account and isolated Postgres database:

```sh
export APEXES_TESTNET_API_KEY='...'
export APEXES_TESTNET_API_SECRET='...'
export APEXES_TESTNET_DRILL_POSTGRES_URL='postgres://apexes:apexes@localhost:5432/apexes_testnet_drill'
export APEXES_TESTNET_DRILL_ACK='I_AUTHORIZE_TESTNET_LIFECYCLE_AND_SPOT_FLATTEN_TEST'
cargo test --locked -p apexes-supervisor --test real_binaries \
  authorized_testnet_lifecycle_reconnect_restart_halt_and_spot_flatten_policy \
  -- --ignored --exact --test-threads=1 --nocapture
```

The test itself refuses a non-loopback database host or a database name other
than `apexes_testnet_drill`. The dedicated account must have no unrelated
working orders, and the database must not be shared with unit/integration test
suites or another live session.
The test stops and forgets its sessions and stops its gateway through the
supervisor cleanup guard, including on assertion failure. Cleanup attempts only
the graceful Stop path; if it cannot verify process exit, it retains the private
home and gateway for operator reconciliation rather than sending a signal to a
possibly live trading process. Never substitute mainnet credentials or a
production database. This code change adds the
reproducible drill harness only; it does not execute it or claim testnet
qualification. A separate approved run must retain sanitized session logs,
engine identity, before/after balances, order reconciliation and the exact
commit as private evidence. A deterministic guarded-subscriber test also asserts that a stale market-data
event engages the halt without setting `flatten_requested`; this is a synthetic
fault injection, not a live feed-loss drill. Exchange-side resting-order policy,
physical GPU, live network and production recovery gates remain separately
unqualified.

### Sanitized testnet evidence handoff

A completed manual drill is evidence for one exact commit and one dedicated
virtual-funds account only. Retain the evidence in a private operator-owned
directory with restrictive permissions; never commit it or upload it as a
public CI artifact. The minimum record should include:

| Artifact | Required observation |
| --- | --- |
| `release-identity.txt` | Full Git commit, binary SHA-256 values, target OS/architecture and toolchain |
| `environment.json` | Explicit `testnet`, account label chosen by the operator, isolated Postgres database name, UTC start time; no key or secret |
| `startup.json` | Supervisor session ID, engine-reported `testnet` identity, strategy source digest, positive priced equity, empty/known open-order inventory |
| `reconnect.json` | Second authenticated WebSocket connection, same engine session ID, current status/snapshot and no process restart |
| `halt.json` | Operator Halt acknowledgement, halt reason, `flatten_requested=false`, outstanding-order reconciliation |
| `restart.json` | First process stopped, same session ID relaunched, new process identity and reconciled account snapshot |
| `spot-flatten-before.json` | Exact asset balances and open-order inventory immediately before the explicit flatten-policy request |
| `spot-flatten-after.json` | Halt acknowledgement with `flatten_requested=true`, unchanged Spot asset quantities, post-request open-order inventory |
| `cleanup.json` | Final process/gateway state, exchange open-order check, account balance observation and any unresolved discrepancy |
| `sha256sums.txt` | SHA-256 for each sanitized evidence file and the exact release manifest |

The supervisor integration test automates the local process and authenticated
WebSocket observations. It does not independently query the exchange after
cleanup, prove that the exchange has no unknown orders, or establish that the
operator's selected account is dedicated. The operator must independently
reconcile exchange open orders and balances before and after the drill, then
record those observations in the private evidence directory. If the test
account contains unrelated working orders, unexpected inventory or a
non-empty order journal from another session, stop before launching and
reconcile it separately.

A run passes only when all of the following hold: the engine itself reports
Testnet; the authenticated reconnect returns the same session identity; the
first process exits cleanly; the restarted process adopts the same session
identity and a reconciled account; Halt is acknowledged; the explicit Spot
flatten request does not change Spot asset quantities; no unexpected order is
created by the no-op strategy; and the operator's independent exchange check
matches the recorded local state. A timeout, missing snapshot, unknown order,
non-empty unexplained inventory, database mismatch, process that cannot stop,
or any balance/order discrepancy is a failed drill. Preserve partial evidence
and describe the failure; do not edit it into a passing result or retry over
the same evidence directory.

### Current stop and flatten decision boundary

The code's conservative defaults are observable but are not a final
operator-approved production policy:

- A graceful supervisor Stop requests engine shutdown and waits for process
  exit; it does not authorize an automatic Spot asset sale. Never force-kill a
  live engine merely to make a drill pass.
- A live Halt engages the kill switch, blocks new submissions and repeatedly
  cancels open orders. A plain Halt leaves positions/holdings in place.
- An explicit `flatten=true` request runs the configured derivative-position
  flatten routine after the cancel sweep. Spot balances are not positions for
  this routine and are not automatically unwound.
- A stale market-data watchdog engages the kill switch and cancel sweep. It
  does not implicitly request flattening. Whether stale data should flatten
  derivatives or unwind Spot must be a separately approved policy decision.
- A stopped session is not automatically respawned. Restart requires an
  operator-visible new launch and successful startup reconciliation.

The opt-in Spot drill verifies only the existing Spot-preserving behavior; it
does not decide whether a future product should offer a separate, explicitly
confirmed Spot unwind. Resting-order cancellation and exchange-side reconciliation
must still be verified against the dedicated account. Do not change these
defaults or infer an authorization from a successful testnet run.

### Signed gate reviews

The [gate-scoped signed dossier review](superpowers/specs/2026-12-08-apexes-signed-production-gates.md)
optionally verifies every gate against the independently pinned reviewer
registry, release, dossier and signature bundle. This authenticates
selected signatures, not production qualification or deployment authority.

### Portable exact signed dossier review

The portable production dossier exports the complete exact signed
release-gate selection to one private, bounded file. It includes the
original manifest, reviewer registry, signature bundle and all 15
selected evidence preimages. It does not include private signing keys
or credentials as separate inputs; evidence itself may be sensitive,
so review and protect it before transfer.

Export (the selected digests must be retained independently):

    python3 scripts/portable_production_dossier.py \
      --commit "$COMMIT" --release-sha256 "$RELEASE_PIN" \
      --manifest-sha256 "$MANIFEST_PIN" --registry-sha256 "$REGISTRY_PIN" \
      --bundle-sha256 "$SIGNATURE_PIN" export \
      --manifest /private/dossier/manifest.json \
      --registry /private/registry.json --bundle /private/signatures.json \
      --output /private/selected-dossier.bin

The export verifies the copied preimages and all gate signatures before
exclusive publication. Retain the emitted archive_sha256 independently.
The recipient needs only the archive, original selection pins and archive
pin; no source file access, exchange connection or signing keys:

    python3 scripts/portable_production_dossier.py \
      --commit "$COMMIT" --release-sha256 "$RELEASE_PIN" \
      --manifest-sha256 "$MANIFEST_PIN" --registry-sha256 "$REGISTRY_PIN" \
      --bundle-sha256 "$SIGNATURE_PIN" review \
      --archive /private/selected-dossier.bin --archive-sha256 "$ARCHIVE_PIN" \
      --output /private/portable-review.json

The format starts with the APEXES-PRODUCTION-DOSSIER-V1 magic line.
Each subsequent frame is a nonempty unsigned 64-bit big-endian length
and exact bytes: manifest, registry, signature bundle, then evidence
in the fixed production_release_gate.GATES order. There are no archive
member names, compression or trailing data. The total bound is 256 MiB,
including framing; existing individual metadata/evidence limits still
apply. Larger dossiers require an independently selected alternate
retention mechanism and are not silently truncated.

Verification stages evidence in a temporary private directory using
only the pinned manifest's strictly validated relative paths; the
manifest.json path is reserved. Path traversal, conflicting paths,
symlinks/hard links at source and archive admission, missing/extra frames,
mismatched pins, and invalid signatures refuse. Files are streamed
in 64 KiB blocks, with no large evidence in memory. Verification needs
temporary storage for the evidence in addition to the archive. Use
trusted parent directories, sufficient disk, and restricted access
to both archive and staging location. Exclusive output is not an
external immutable custody system; a host crash can leave a private
temporary file requiring operator cleanup.

The resulting report establishes exact selected preimage integrity and
gate-specific Ed25519 signature verification only. It cannot establish
the truth of the evidence, independent human review, external custody,
production qualification, deployment permission or trading authority.
Actual authorized testnet, GPU, live-network and recovery drills remain
outstanding.

## Runner-macos safe qualification snapshot (2026-12-09)

The following are repeatable local observations from source commit
`8a8436ca3939b83b4b1b9999f0186abb9c652216`. They are deliberately not
substitutes for an independently reviewed release dossier or any of the
15 production gates. All synthetic recovery receipts keep their explicit
non-authorizing fields; no dossier gate is changed by this snapshot.

| Area | Local observation | Qualification boundary |
| --- | --- | --- |
| Physical GPU | Apple M5 Pro, 16-core integrated GPU, Metal 4; `physical_metal_operator_chart_render` passed light/dark 1500x1250 and narrow light 760x1700 readback cases | The built-in display was online but asleep. This is synthetic headless Metal rendering, not physical-screen visual review or exact-release hardware qualification |
| PostgreSQL backup/restore | PostgreSQL 16.15; synthetic dump/restore, exact retained rows, EMS/OMS relationships and constraint-refusal matrix passed | Receipt reports `deployment_recovery_qualified=false` |
| PostgreSQL named PITR | Base-backup manifest verified; 4 WAL segments archived; named target reached; 2 synthetic rows restored; one local startup observation was 223.09 ms | Receipt reports `deployment_rpo_qualified=false` and `deployment_rto_qualified=false`; one synthetic local run does not set deployment objectives |
| PostgreSQL runtime role | Restricted runtime positive and refusal matrix passed, including DDL/truncate/sequence mutation and migration-owner boundaries | Receipt reports `production_qualified=false`; real supervisor/engine lifecycle is separate |
| PostgreSQL EMS restart | Three synthetic restart regressions passed for retained child ordering, missing-child refusal and non-contiguous journal refusal | Receipt reports `exchange_account_reconciled=false`, `live_execution_authorized=false` and `production_qualified=false` |
| Spot Testnet network | Read-only `/api/v3/time` probe returned a midpoint offset observation of -236 ms | No credentials, account query, user stream, order submission or cancellation occurred; this does not qualify execution or exchange reconciliation |

The selected offline Python suites passed 311 tests on this runner:

- Production release dossier, signed gates, initializer and portable transfer: 55 tests.
- Spot Testnet preflight and user-stream fixture contract: 26 tests.
- PostgreSQL fixture, PITR/runtime-role and recovery receipt verification: 64 tests.
- ClickHouse recovery, archive and bounded process harness: 23 tests.
- Futures demo launcher, native package, offline recovery and macOS package tests: 143 tests.

On the current `4d9041a8`-based tree, `cargo test --locked -p
apexes-supervisor` also passed: 46 supervisor library tests, 34 launch
integration tests, 2 non-ignored `real_binaries` authorization/loopback-WebSocket
tests, and 7 new Spot Testnet read-only observer tests. The observer mocks
verify the HMAC signature and GET-only request surface, and exercise account,
open-order, trade-history and lifecycle-reconciliation refusal paths. Strict
`cargo clippy --locked -p apexes-supervisor --all-targets -- -D warnings`
passed. The opt-in network lifecycle remains ignored and was not executed.

The test run includes local-only mocked and fixture paths. It is not a testnet
order lifecycle run. The two macOS portability adjustments are confined to
test fixtures: preserve the selected OpenSSL 3 executable when the portable
Ed25519 dossier test clears other environment variables (system
`/usr/bin/openssl` is LibreSSL on this host), and resolve the temporary root
used by the native Futures product-launcher test before comparing child cwd
and argv. Neither change modifies runtime trading or authorization behavior.

The runner has Docker and Podman clients but neither a running Colima Docker
daemon nor a running Podman machine. Therefore the container-backed native
ClickHouse restore was not run locally; its offline archive/process tests do
not replace that drill. No actual Binance Testnet lifecycle was run because
there is no recorded operator approval and no isolated account credential
set was supplied. The opt-in Rust lifecycle test is now strengthened with a
separate Spot Testnet observer pinned to the Testnet REST endpoint. Its only
operations are public server-time GET and signed account, account-wide open-
orders, and configured-symbol trade-history GET requests. Before launch it
requires `canTrade=true`, captures every returned balance, confirms that the
entire account has no open orders, and fixes a bounded trade-history start
window. It repeats those observations after startup, authenticated reconnect,
halt, graceful stop, same-ID restart, `Halt(flatten=true)` and final stop.
Reconciliation fails closed on balance drift, any open order, a new or missing
trade ID, changed history coverage, permission loss, saturated trade-history
pages, malformed/duplicate account data, or clock regression. The observer
contains no order/cancel operation. Its local mock suite verifies the HMAC
signatures and that every captured request is GET-only. This is code and mock
coverage only: the ignored real Testnet lifecycle has not been run, and no
exchange-side reconciliation result is claimed. The observation is limited to
trade history for the exact configured strategy symbols; account balances and
open orders are account-wide.

No mainnet credential, order, cancellation or Spot unwind was used. The
existing Spot-preserving halt/flatten defaults were not changed.

F07.03 remains **In Progress**. Remaining external acceptance includes an
explicitly approved dedicated Testnet lifecycle drill with independent
exchange-side order/balance reconciliation, container/deployment-specific
ClickHouse recovery, independent physical-screen review against the intended
release, and signed release/policy review. Do not infer that any production
or deployment gate passed from this workstation snapshot.

### Local synthetic ClickHouse recovery on macOS (2026-12-09)

The native ClickHouse backup/restore drill now also runs on the runner's
local Colima Docker context. The harness resolves the selected context and
pins every Docker operation to its verified local Unix socket; TCP/SSH,
missing sockets, symlink socket paths, and malformed context inventories
are refused. Temporary read-only server configuration is staged below the
user home directory so Colima's default home mount can expose it to the VM.
The containers remain network-isolated and resource-bounded, and the image
must already be present locally (no implicit pull).

The 2026-12-09 run used ClickHouse `25.12.11.4` and image
`sha256:8a790dd3468db22b1d4e7b18a176f378ff5ff6053b9c48dd4ea1fa71a24c5ba6`.
It created a native backup in one fresh container, transferred it to a
second fresh container, restored it, and compared the seven-table inventory,
ordered schema metadata, and ordered RowBinary rows byte-for-byte. The
31,878-byte archive digest is
`4aa5fa354866e7fe5f0cd1c4e524ecbbfe6c76b6411b5027d74b773919def8c7`;
the DDL digest is
`fdefbc466701a731132c6844ac5cb3cc9e7ff2c8df1ddf870dbe40ea76d618da`.
The independently selected receipt digest is
`f505da58add4c794d14d155748d1e12a8daa1b1305958e6e6b5cf18524702a37`.
The receipt and synthetic archive are retained in a mode-0700 private local
directory, not in Git or CI artifacts. The offline archive reviewer verified
the receipt schema and archive size/digest. Its `archive_contents_validated`,
`restore_executed`, `retention_authorized`, and
`deployment_recovery_qualified` fields remain false: the offline review does
not repeat the restore, and synthetic local recovery is not deployment-specific
recovery, production RPO/RTO, or authorization evidence.

### Stop, Spot unwind, and stale-data policy alignment (2026-12-10)

PR #1153 (`#1146`) implemented the explicit operator policies tracked by the
`graceful_stop_policy`, `spot_unwind_policy`, and `stale_data_flatten_policy`
gates:

- `StopAndCancel` performs fail-closed managed order cancellation and scoped
  empty-order readback before process exit.
- `SessionCommand::UnwindSpot { symbol }` provides an explicit, separate Spot
  unwind path targeting strategy-tracked Spot inventory; `Halt { flatten: true }`
  never auto-sells Spot holdings.
- `LiveConfig::stale_data_halt_policy` preserves `StaleDataHaltPolicy::HaltOnly`
  as the deliberate default (`HaltAndFlatten` requires explicit opt-in).

On `2026-12-10` at commit `4f3fef99`, `physical_metal_operator_chart_render`
passed on `runner-macos` (`Apple M5 Pro`, `Metal`, `IntegratedGpu`) across
`1500x1250` Light/Dark and `760x1700` Light layouts, and the 51 Python release-gate/guard
tests plus 63 backup/recovery unit tests passed. Remaining `F07.03` gates
(`authorized_testnet_lifecycle_reconnect_restart_halt_and_spot_flatten_policy`
on an isolated Testnet account/database, stopping stale gateway PID 25060 via
the Launcher after operator confirmation, live-network fault observation,
deployment-specific backup/recovery, and signed operator release review) remain
open until explicitly authorized.

### Authorized Spot Testnet preflight and lifecycle drill (2026-12-10)

On `2026-12-10` at commit `559a27a2`, after operator confirmation to stop the
pre-existing stale `apexes-market-data-gateway` process (`PID 25060`), both
operator-authorized Spot Testnet checks passed on `runner-macos`:

- `./scripts/run-testnet.sh --check` passed (`ok` private Testnet HMAC
  credential file format, Binance Testnet clock offset `-137 ms`, default
  `apexes_live` database/role verified, release binaries built, no stale
  managed process).
- `authorized_testnet_lifecycle_reconnect_restart_halt_and_spot_flatten_policy`
  passed (`45.39s`) against the isolated `apexes_testnet_drill` PostgreSQL
  database with explicit `APEXES_TESTNET_DRILL_ACK`, verifying real-binary
  startup, authenticated WebSocket reconnect, operator halt, graceful stop,
  same-session-ID restart/reconciliation, Spot-preserving `Halt(flatten=true)`,
  and read-only exchange-side open-order/balance reconciliation.

Deployment-specific PostgreSQL/ClickHouse backup/restore with RPO/RTO sign-off,
live-network fault observation, and final signed operator release dossier
review (`scripts/production_release_gate.py`) remain separate acceptance gates.
