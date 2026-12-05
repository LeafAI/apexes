# F03.03 — Paired public depth acquisition qualification

Refs #248. This slice composes the existing single-market capture and offline
selection review. It does not change exchange transport, storage schemas,
replay semantics, or trading behavior.

## Hosted qualification

After review and merge, manually dispatch **Paired public depth qualification**
from GitHub Actions on the reviewed revision. It creates an ephemeral
ClickHouse 25.12 service in a hosted job, builds both Rust executables with the
pinned toolchain and runs separate 30-second BTCUSDT Spot and USD-M perpetual
captures. Each capture must complete, reconcile its receipts by directly
reading the isolated store and pass the actual offline no-order replay.
The workflow reviews the retained selections once more without the store URL.
External connectivity is not a mandatory PR gate. Any network or store
failure fails the manual workflow rather than synthesizing successful evidence.

The instrument files are explicit positive-valued fixtures for **no-order**
replay; they are not current exchange instrument metadata or evidence of
execution quality. No account credentials or orders are needed. The workflow
does not upload stderr, incomplete captures, or arbitrary input files. Its
successful artifact includes the five selected files per market, both selection
markers, the pair marker and two identical offline review reports. The
workflow run and step summary record the selected pair digest. Retain that
digest separately before using the artifact.

## Local operation

Build the collector and manifest CLI from the same reviewed revision:

```sh
cargo build --locked -p apexes-market-data --bin raw-depth-collect
cargo build --locked -p apexes-backtest --bin historical-manifest
umask 077
mkdir evidence
python3 scripts/prepare_paired_depth_instruments.py evidence
```

Set APEXES_CAPTURE_CLICKHOUSE_URL to an explicitly authorized, dedicated
capture store; never point this workflow at a production trading database.
Use trusted binaries and a private, quiescent output parent. Then execute:

```sh
python3 scripts/qualify_paired_depth.py qualify \
  --collector target/debug/raw-depth-collect \
  --manifest target/debug/historical-manifest \
  --spot-instrument evidence/spot.json \
  --perpetual-instrument evidence/usd_m_perpetual.json \
  --symbol BTCUSDT --duration-seconds 30 --output evidence/capture
```

Use the reported pair_sha256 from a trusted copy, not a digest freshly
calculated from an untrusted download:

```sh
python3 scripts/qualify_paired_depth.py verify evidence/capture \
  --sha256 <trusted-pair-sha256>
```

Both instruments are validated before output creation. Each market receives
its own immutable input copy, capture directory and run ID. A failure in
either market refuses to publish a successful pair. Retain incomplete
directories for private diagnosis; never resume or overwrite them. A failed
publication can leave a partial or complete pair marker; a marker from a
failed invocation is not success evidence. Only use successful invocations
and separately trusted digests.

## Review contract

The pair marker has a versioned, closed schema, fixed market ordering,
distinct run IDs, distinct child selection digests, a shared symbol and
positive per-market event counts. Review independently checks the exact
selected bytes of each child through the existing pinned per-market verifier,
matches the retained instrument's symbol, venue, market class and positive
decimal fields, and checks both child results against their pair entries.
The original receipt paths are labels, not locators; a copied tree is
reviewable without contacting the capture store.

The paired reviewer opens the capture root and both market directories by
pinned directory descriptors, reads both independently selected markers,
and opens all twelve selected child leaves before either semantic review.
It holds these and the pair marker until both market reviews complete. The
full closure is rechecked against its original descriptor and directory
entry identities; each successfully read file is also streamed through
SHA-256 again, retaining no second large artifact. This catches late
observable same-byte replacements and changed bytes even when filesystem
timestamps coalesce. The paired closure holds 18 descriptors in total;
the fixed depth, child and leaf limits reject unbounded directory traversal.
All descriptors close on success, validation failure, and partial open
failure. The acquisition path also performs the shared review before
publishing the pair marker and reviews it again after publication. The
receipt format and existing byte limits remain unchanged.

The requested duration is recorded but not independently measured. The
captures are sequential, not synchronized; this is not a cross-market clock
or price comparison. The pair is not a signature, independent attestation,
proof of exchange completeness, production coverage, permission to deploy,
or evidence of fill realism. It does not execute replay during offline
review. Review assumes trusted, quiescent directories. The final checks
are sequential, not an atomic filesystem snapshot; they do not establish
that bytes were never transiently changed and restored between observations,
that indistinguishable same-byte in-place rewrites never occurred, or that
files remain unchanged after the final check. Use isolated evidence storage
and a separately retained trusted digest.

## Validation

The deterministic tests exercise distinct synthetic run IDs, refusal of a
second-market failure and repeated run IDs, exact selected digests, relocation,
schema and instrument mismatch, changed artifacts, missing and symlinked
child directories, pair mutation and CLI error behavior. Additional
regressions cover descriptor lifetime and cleanup, unsafe file types,
strict component and capacity limits, final streaming digest checks,
late cross-market replacements, and failure before or after marker
publication. These fixtures
establish orchestration and review behavior only. A real hosted run must
succeed before claiming durable public-market qualification. F03.03 remains
in progress.

## Independent retained journal accounting

For a successful selected pair, optionally run the stricter offline
accounting review against the same separately retained pair digest:

```sh
python3 -B scripts/review_depth_journal.py evidence/capture \
  --sha256 <selected-pair-sha256>
```

The reviewer retains the existing paired verification contract and
pins both market closures before either semantic review. During each
qualified bundle read it checks the original schema-v1 JSONL journal
independently: one selected header, contiguous intent/commit pairs,
bounded batch sizes, valid declared payload digest syntax, successful
terminal and no trailing records. Each batch's selected event count
and invalidation count must reconcile with the corresponding slice
of the original qualified event array.

It then derives the observed segment and gap boundaries from the
ordered retained depth events. It preserves nanosecond timestamp
ordering, checks the selected symbol and venue, and applies the
distinct Spot and USD-M perpetual advancing native-range link rules.
A synchronized snapshot must have at least one advancing increment.
Explicit invalidations close segments and retain leading, intermediate
and trailing gaps. The derived segment and gap lists (including event
indices, observed timestamps and sequence endpoints) must match the
recorded report with strict field types. The header start, committed
batch count and total invalidations must also match.

All checks share the existing pinned descriptor closure and final
streaming digest checks; the additional scanner does not run another
large bundle parse or access a broker or database. Its report
identifies the pair and each selected market digest, observed endpoints
and accounting totals. The scanner verifies the structure of the
declared batch digest fields but **does not recompute canonical Rust
batch payload hashes**, validate price-level contents independently,
reexecute replay, authenticate upstream data, prove complete exchange
coverage, or establish the requested acquisition duration. Native
Rust reconciliation and replay remain required. Sequential descriptor
checks are not an atomic filesystem snapshot.

Ordinary CI exercises synthetic accounting fixtures, including
reselected contradictory segment reports. The opt-in paired capture
workflow runs this reviewer on actual retained evidence before upload
and retains its separate report. A failed accounting review prevents
successful artifact publication.

## Independent normalized retained book reconstruction

```sh
python3 -B scripts/review_depth_book.py evidence/capture \
  --sha256 <selected-pair-sha256>
```

The stricter reviewer retains the journal accounting and paired selection
checks while reconstructing each market's normalized depth with a fresh
price map per snapshot. Bid and ask changes are absolute upserts; zero
delta quantity deletes a level (an absent delete is counted separately).
Snapshot quantities must be strictly positive. It checks exact bounded
decimal values, unique sorted prices, native links, nonempty uncrossed
books after applying both sides, and the collector's per-side book limit.
Invalidations discard both maps; no state is carried across segments.

The report includes level-operation counts, snapshot and increment counts,
per-segment depth level extrema, best-price and best-level change counts,
last top levels, spread extrema and recorded observation spans/gaps in
nanoseconds. Exact fractions are reduced numerator and positive denominator
strings. Best-level changes include quantity-only changes; snapshot resets
are not credited as changes across segments. A repeated observation time
can produce a zero gap. No missing observations are imputed.

The bounded review accepts up to 500,000 events and two million normalized
level rows per market, 1,000 snapshot levels per side, 100,000 delta
levels per side per event, and 20,000 active levels per side. Larger
evidence may be refused by this optional review even if otherwise valid.
The best-price heaps are compacted to keep lazy deletion metadata bounded.
Both selected market closures remain pinned through reconstruction and
final content checks. The opt-in paired qualification workflow retains
the successful review alongside the existing evidence.

This reconstructs only retained normalized levels, not original exchange
frames or unseen liquidity. It does not establish exchange tick/lot
alignment, continuous market coverage, Rust execution replay equivalence,
collector authenticity, upstream completeness or deployment authorization.
Ordinary CI tests synthetic evidence; actual paired acquisition and
independent reference coverage remain outstanding under #248.
