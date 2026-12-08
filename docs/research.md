# F05.01 — Versioned research artifacts

## Design and scope

`apexes-research` is an offline Rust library, independent of exchange credentials,
ClickHouse and the strategy registry's mutable current-version pointer. It retains
strategies, datasets, hypotheses, configurations and experiment results in one
local content-addressed store. It does not introduce another trading loop, change
risk defaults, promote strategies, optimize parameters or qualify live execution.

Each artifact has schema version 1, a kind, logical name, caller-supplied revision,
sorted string metadata and exact content bytes. Its identity is SHA-256 of the
compact serialized envelope, including all those fields. Changing bytes, revision,
name, kind or provenance creates another identity; publishing identical content is
idempotent. Revisions are labels, not incrementing counters: distinct content may
share a label, so references must always use content identities. Metadata insertion
order does not affect identity. Arbitrary binary content is supported.

An experiment pins four typed artifact identities, a runtime identity and a seed.
`ResearchStore::run` validates schema, hashes and kinds before invoking an executor.
Successful nonempty output is stored as a Result artifact containing the complete
experiment manifest and exact result bytes. Failed executions produce no result
receipt. `verify` reloads that manifest and all inputs, invokes the supplied executor
again and requires byte-for-byte equal output. Multiple different results for the
same inputs are retained rather than overwritten; verification detects divergence.

The caller must pin an actual executor/build and dependency identity in `runtime`,
check it in the executor, honor the supplied seed, and decode all execution options
from the retained configuration. Include fees, latency, liquidity policy, instrument
rules, initial balances, risk settings, data filtering and experiment date ranges.
The library validates references and bytes, not application-specific configuration
semantics or whether an executor truthfully used the inputs. It cannot make a
nondeterministic or dishonest callback reproducible. For trading experiments, call
the existing `apexes_backtest::run_backtest` / unified loop, not a research-only
simulator. Source-coverage and data-quality receipts remain separate qualifications;
a dataset hash alone is not evidence of clean or complete market data.

## API usage

```rust,ignore
use apexes_research::{Artifact, ArtifactKind, Experiment, ResearchStore};
use std::collections::BTreeMap;

let store = ResearchStore::new("./research-artifacts")?;
let retain = |kind, name, bytes| {
    store.put(&Artifact::new(kind, name, "1", BTreeMap::new(), bytes)?)
};
let strategy = retain(ArtifactKind::Strategy, "candidate", strategy_bytes)?;
let dataset = retain(ArtifactKind::Dataset, "history", dataset_bytes)?;
let hypothesis = retain(ArtifactKind::Hypothesis, "cost-aware-edge", hypothesis_bytes)?;
let configuration = retain(ArtifactKind::Configuration, "simulation", config_bytes)?;
let experiment = Experiment::new(strategy, dataset, hypothesis, configuration,
    "<executor-build-digest>;<dependency-lock-digest>", 42)?;
let result_id = store.run(&experiment, execute_retained_inputs)?;
store.verify(&result_id, execute_retained_inputs)?;
```

`execute_retained_inputs` accepts `&ResolvedExperiment` and returns
`Result<Vec<u8>, String>`. It receives all four verified artifacts, runtime identity
and seed. Return deterministic serialized economic results: canonicalize maps,
exclude wall-clock durations, and normalize randomly generated correlation IDs
without discarding prices, quantities, fees or timestamps. `get(result_id)` exposes
the retained envelope and JSON receipt bytes for audit/export. Retain the result ID
and its complete artifact closure together; copying only a result file omits inputs.
Keep the matching executor build and dependency environment available separately:
the store records their identity, not their binaries or installation environment.
No CLI, database migration or automatic engine integration is required.

## Inspect and transfer a retained result

`inspect_result(result_id)` verifies the result identity, receipt schema,
nonempty output and all four typed input identities. It returns the immutable
manifest and exact output bytes without running the executor. Inspection is
integrity evidence, not proof of repeatable execution.

```rust,ignore
let receipt = store.inspect_result(&result_id)?;
let destination = ResearchStore::new("./research-transfer")?;
store.copy_result_to(&result_id, &destination)?;
destination.verify(&result_id, execute_retained_inputs)?;
```

The transfer copies exactly the four referenced artifacts and the original result
artifact, not the entire source store. All source artifacts are verified before
any destination write; inputs are published first and the result last. Identical
existing artifacts are reused, while corrupt or conflicting destination entries
are refused without replacement. A failed transfer may leave reusable inputs;
it is not a transaction or a rollback mechanism. Retrying after correcting the
underlying storage problem is safe. Both stores require trusted local roots;
this API does not transport executor binaries or authenticate the sender.

## Storage and safety

The store creates/canonicalizes an explicitly supplied root. Names and revision
labels are never filesystem paths: only validated lowercase 64-character hex IDs
become `<id>.json`. Reads verify regular files, size, schema and content identity;
symlink artifact entries, unknown fields and unsupported schemas are rejected.
Text fields and metadata counts are bounded. Both encoded files and reads are
limited to 64 MiB; JSON byte-array encoding means usable content can be smaller.
Large datasets should be partitioned before retention; remote/chunked stores are
not part of this implementation.

Writes use an exclusive temporary file, file sync, atomic same-directory hard-link
publication without replacement, and directory sync. Concurrent identical writes
converge on one artifact; a corrupt existing entry fails rather than being silently
repaired. A crash can leave `.pending-*` files, which are never treated as artifacts.
A storage error does not imply rollback: publication can precede a sync or cleanup
failure. Repeating `put` with the same artifact is safe; experiment callbacks must
be safe to rerun and must not place live orders.
Keep the root owned by a trusted user with appropriate filesystem permissions.
Concurrent hostile filesystem replacement is outside the threat model. Do not
store credentials or personal data. This is an integrity store, not encryption,
signature authentication or an access-control service. The persistence contract
requires a Unix-like filesystem with hard links and directory fsync; Windows and
filesystems lacking those operations are not qualified and return I/O errors.

## Reproducible verification

Use Rust 1.99, as in workspace CI:

```sh
cargo test --locked -p apexes-research -- --test-threads=1
cargo clippy --locked -p apexes-research --all-targets -- -D warnings
cargo test --locked -p apexes-backtest --test trend_guard_baseline -- --test-threads=1
cargo fmt --all --check
```

Optional coverage (requires `cargo-llvm-cov` and the Rust `llvm-tools-preview`
component):

```sh
cargo llvm-cov --locked -p apexes-research --summary-only -- --test-threads=1
```

The research tests cover stable identities, version changes, metadata ordering,
round trips, concurrent publication, byte corruption, invalid references, wrong
kinds, schema validation, symlinks, failures and replay divergence. The
`research_receipt_replays_retained_strategy_dataset_and_costs` integration test
retains the unchanged V1 Drift script, synthetic prices, hypothesis and nonzero
fee configuration, then reopens the store and executes retained inputs through
the existing Drift runtime and unified backtest loop. Its runtime label hashes the
executing binary, fixture harness and dependency lock; remaining backtest constants are defined by
that harness, not a generic BacktestConfig serializer. It compares the existing
normalized economic report (random correlation IDs removed), including fees and
equity. The fixture also copies the complete closure to an independent store,
removes the original store and verifies replay using the unchanged executor. Synthetic results are reproducibility evidence, not profitability, verified
historical-source coverage, production readiness or external-service qualification.

## Portable offline result closure

Transfer a complete experiment between independent workstations without requiring
both stores to be mounted. Retain the expected result identity separately from
the transported bundle (for example, in an independently maintained experiment
record). The receiving workstation must not derive its expected result identity
from an untrusted candidate bundle.

```sh
cargo run --locked -p apexes-research --bin research-artifacts -- \
  export-result ./research-artifacts "$RESULT_ID" > result-bundle.json
cargo run --locked -p apexes-research --bin research-artifacts -- \
  inspect-bundle "$RESULT_ID" result-bundle.json
cargo run --locked -p apexes-research --bin research-artifacts -- \
  import-result ./independent-store "$RESULT_ID" result-bundle.json
```

The version-1 bundle contains exactly the retained result and four typed input
artifacts; no unrelated objects or executable installation files are included.
`ResearchClosure::decode` bounds the wire input to 128 MiB before decoding and
checks the independently selected result identity, receipt schema, nonempty
output, and each exact typed input identity. Encoding is bounded while writing.
The original per-artifact limits still apply. Export opens an existing store
without creating it; inspection is storage-independent and read-only. The CLI
validates the bundle before creating an import destination. Import verifies the
complete closure, publishes inputs first and the result last, and verifies
readback. Identical imports are idempotent; corrupt existing entries are refused.
A storage failure may leave reusable inputs, not an atomic rollback. An error
writing redirected output may leave a partial file, which must not be treated as
a valid bundle; verify the command exit status and inspect before importing.

The inspection receipt reports the selected result ID, experiment manifest,
output size and SHA-256 of the retained output bytes. It is integrity evidence,
not proof of execution, source authenticity or profitability. Run the existing
`ResearchStore::verify` using the pinned executor separately. The retained V1
Drift integration test now exports, encodes, decodes and imports this portable
closure, removes the original temporary fixture store, and independently reruns
the actual backtest with the retained inputs. No live orders or production data
are accessed. On 2026-12-03, all 24 research tests and 17 Trend Guard integration
tests passed, with strict Clippy for both targets. Synthetic inputs and the
caller-provided executor identity remain explicit limitations.

### Hosted CI coverage

The repository CI workflow includes this qualification in its normal pull-request
checks, not only in a local or manually dispatched workflow. PR #615's hosted
workflow passed all `lint`, `test`, `docker` and aggregate `CI Checks` jobs; its
workspace test job includes all 24 research tests and the retained-input Trend
Guard integration suite. The `lint` job runs
`cargo clippy --workspace --all-targets --locked`, which includes
`apexes-research` and the backtest integration crate. The `test` job's
`Remaining workspace tests` step runs `cargo test --workspace --locked` while
excluding only `apexes-chart`, `apexes-oms`, `apexes-ems`, and
`apexes-live-trading`; therefore it includes all `apexes-research` tests and the
`trend_guard_baseline` retained-input replay suite. The latter exercises
versioned V1 strategy inputs, synthetic dataset, hypothesis, nonzero frozen
fees, exact runtime/seed/config identity, result receipt inspection, portable
closure transfer to a separate store, deletion of the original store and replay
with the unchanged executor. These are reproducibility and integrity checks over
synthetic data, not external historical-source or trading-profitability evidence.
The F05.01 implementation and qualification scope is complete; the documented
synthetic-data, provider-authenticity and caller-declared executor limitations
remain explicit and are not promoted to stronger claims.

## Compact result receipt revision 2

The original result artifact ("experiment-result", revision "1") wraps
the experiment manifest and output bytes in a JSON object, then stores
that JSON as a numeric byte array in the artifact. Large output bytes can
therefore expand twice. This can exceed the existing 64 MiB encoded
artifact limit even when a retained backtest report fits the viewer's
16 MiB output limit.

The writer now computes the exact encoded size of the legacy envelope
without constructing its nested byte arrays. If it fits the original
limit, publication uses the identical revision-1 representation and
produces the same content ID as previous releases. Otherwise it attempts
the compact result revision "2". The outer Artifact schema, identity
algorithm, 64 MiB encoded-artifact cap and 128 MiB closure cap are
unchanged. The new revision is specific to experiment results, not a
change to any input artifact or to Experiment schema 1/2.

The compact content bytes consist of the following fixed framing:

| Offset | Content |
|---:|---|
| 0 | Eight ASCII bytes `APXRSLT2` |
| 8 | Unsigned 32-bit big-endian manifest byte length |
| 12 | Unsigned 64-bit big-endian result byte length |
| 20 | Exact canonical JSON encoding of the Experiment |
| 20 + manifest length | Exact original output bytes |

The manifest must be nonempty and at most 32 KiB; the output must be
nonempty. Both lengths must account for the entire envelope without
trailing bytes. The manifest must pass the existing experiment
validation and re-encode to the exact retained JSON bytes. The compact
artifact has the exact result name and empty metadata. Unknown result
revisions, wrong magic, truncated/overflowing lengths, noncanonical
manifest and malformed input identities are refused. Legacy revision-1
decoding is retained. Older applications cannot decode new revision-2
result receipts; upgrade all result readers/importers before relying on
the new large-result publication path.

Publication, inspection, pinned runtime replay, portable closure
export/import and copying use the same result decoder. The portable
closure schema still describes the presence or absence of a pinned
runtime member independently of the result revision. Replaying a compact
result compares the original output bytes, not the compact wrapper.
Receipt inspection and closure integrity verification do not invoke an executor.
The store computes the artifact ID from the same bounded encoded bytes
that it publishes, avoiding a second serialization. It checks exact
encoded length before allocation and also bounds the serialization
writer; arbitrary oversized results remain refused without weakening
the existing limits. No existing result is rewritten or migrated.

Run the explicit capacity qualifications on a host with enough disk
space in its private temporary directory:

```sh
cargo test --locked -p apexes-research --test research \
  compact_result_preserves_pinned_replay_and_portable_closure -- --ignored --exact
cargo test --locked -p apexes-ui --test compact_report -- --ignored --nocapture
```

These use disposable retained results: an arbitrary binary output that
requires the compact encoding, with pinned runtime and independent
portable transfer/replay, and a synthetic report containing 100,000
actual fill rows through the unchanged viewer admission and projection
paths. They are capacity/integrity qualification, not historical
source authenticity, physical display or production trading evidence.


Observed on runner-racknerd on 2026-12-08, unoptimized test build:
the 100,000-fill synthetic report retained 12,050,311 output bytes in
a 40,502,460-byte encoded artifact, with 4,979 ms publication,
7,158 ms viewer admission and 243 ms initial headless rendering.
The separate pinned binary replay/portable closure qualification passed.
The earlier nested representation was rejected by the same 64 MiB cap;
this result does not increase either cap or assert that every report
with 100,000 fills fits all applicable byte limits.

## Bounded streaming artifact publication and identity

The store preserves the exact original schema-1 canonical JSON wire
representation and SHA-256 content identity, including both result
revisions. It no longer needs a full encoded JSON copy when computing
an artifact ID or publishing its bytes. A small serialized metadata
header uses the existing field order and escaping; the numeric content
array is emitted in bounded 16 KiB chunks using the exact decimal
representation of each possible byte. The writer checks the predicted
encoded length before allocating a pending file, refuses sizes above
64 MiB, and checks the actual emitted byte count against the predicted
length. The metadata header has its existing independent field/count
bounds. No encoding version, input identity or content cap is changed.

Publication feeds the same chunks to both the file and SHA-256. It
checks the resulting file size, synchronizes the pending file and
publishes via the existing same-directory atomic non-replacing hard
link. Existing destinations are still verified for canonical identity
and exact artifact equality. Concurrent identical publications agree
on the same ID; corrupt destinations are never overwritten. A failed
publication removes its pending file when possible. Store directory
synchronization and all previous trusted-directory assumptions remain.

Canonical local reads now recognize only the exact trailing numeric
byte-array grammar emitted by the existing writer. The bounded decoder
first reconstructs an empty-array header and compares it byte-for-byte
with the typed canonical serialization; the array accepts only minimal
decimal spellings of bytes, with exact separators and no trailing
tokens. The full artifact is still validated. Only after this proof
may the store hash the original bounded file buffer directly, avoiding
another serialization of its payload. The selected SHA-256 identity
must match, and no file is rewritten.

Historically accepted noncanonical JSON (including reordered fields,
alternate escapes and whitespace) falls back to the original serde
parser and canonical hashing. The raw digest of a noncanonical file is
not its artifact identity. Unknown/duplicate fields, unsupported
versions, invalid values and wrong content hashes still fail closed.
Revision-1 result receipt decoding uses the same restricted grammar
and typed header check; the original legacy parser remains the
compatibility fallback. Compact revision-2 parsing and complete typed
input verification are unchanged. No encoding, artifact ID, replay
semantics or size limit changes. This is still a bounded in-memory
read, not a constant-memory parser or a portable closure format change.

Ordinary tests independently compare the streamed bytes with the
derived serde JSON representation across every possible byte value,
all artifact kinds, mixed payloads, escaped/unicode metadata,
chunk-boundary positions and large metadata. They exercise sink
failure, canonical identity versus a noncanonical raw-file hash,
concurrent publication, oversized preflight and existing-file
corruption. Run the explicit capacity checks with sufficient private
temporary storage:

```sh
cargo test --locked -p apexes-research --lib \
  artifact::streaming_tests::exact_encoded_limit_is_admitted_and_one_byte_more_refused \
  -- --ignored --exact
cargo test --locked -p apexes-research --test research \
  compact_result_preserves_pinned_replay_and_portable_closure -- --ignored --exact
cargo test --locked -p apexes-ui --test compact_report -- --ignored --nocapture
```

The first test admits an exact 64 MiB canonical representation, then
refuses the oversized variant. The others qualify the retained compact
result replay/portable closure and actual 100,000-fill synthetic
report admission through the store. These are storage and headless
rendering checks, not historical market performance, production
execution or physical-display claims.

Observed on runner-racknerd on 2026-12-08, unoptimized test build:
the same synthetic 100,000-fill report retained 12,050,311 output bytes
and 40,502,460 encoded artifact bytes. Publication took 3,685 ms,
viewer admission 5,472 ms and first headless frame 202 ms. The earlier
compact-receipt qualification recorded 4,979 ms, 7,158 ms and 243 ms
respectively. Both observations passed all retained report checks;
these single-run timings are not a controlled benchmark or production
latency guarantee. Exact-boundary and compact portable replay
qualifications also passed.
