# F03.03 — Retained public-depth acquisition workflow

Issue #248. Compose the existing Rust collector, direct capture-store
qualification and no-order replay into a single opt-in workflow. No
new exchange transport, simulated fill policy or recovery authority.

## Operation

Build the two binaries from the same reviewed revision using the pinned
toolchain:

```sh
cargo +1.99.0 build --locked -p apexes-market-data --bin raw-depth-collect
cargo +1.99.0 build --locked -p apexes-backtest --bin historical-manifest
python3 scripts/acquire_depth_evidence.py \
  --collector target/debug/raw-depth-collect \
  --manifest target/debug/historical-manifest \
  --instrument instrument.json --symbol BTCUSDT --market spot \
  --duration-seconds 60 --output /path/to/new-acquisition
```

Set APEXES_CAPTURE_CLICKHOUSE_URL in the environment to an explicitly
authorized dedicated capture store. Supply a matching Instrument JSON
with venue, symbol, asset class, currencies and positive tick, lot and
multiplier. Use a new output directory under an existing private parent.
The script runs on Unix with Python 3, using only the standard library.
Use trusted binaries; this is not a sandbox for arbitrary executables.

The original receipt is retained byte-for-byte. Qualification must read
the capture store directly; its run, source, market, symbol, journal hash
and event count must match. Offline replay receives no store URL and
must observe every event without fills under verified-range depth policy.
The wrapper passes only an allowlisted environment to its children.
No account secrets or trading orders are required.

The private output retains stdout and stderr for each stage and the
instrument input. Treat diagnostics as sensitive because underlying
programs may emit connection details. The wrapper does not print them.
On timeout, interruption, mismatches or failure, keep the incomplete
directory and never resume or overwrite it. Successful acquisition requires an exclusively published and synced
selection.json, recording SHA-256 digests of all five evidence files.
Publication failure can leave a staging file or a final marker with
ambiguous durability; do not treat a marker from a failed invocation
as successful evidence. Retain it and use a fresh path for retry. Copy that selection to separate trusted storage before
any subsequent use; the selection itself is local evidence, not a
signature or independent upstream attestation. Keep the capture store
immutable and the original journal separately. This wrapper assumes
exclusive ownership of the directory and no concurrent modifications.
Output reads are bounded; choose short runs to avoid large artifacts.

## Verification and boundaries

Run `python3 -m unittest discover -s scripts -p test_acquire_depth_evidence.py -v`.
Subprocess fixtures check success, exact retained digests, no overwrite,
missing explicit store, environment separation and 15 failure scenarios.
CI runs these regressions in lint; the existing Rust integration suite
remains authoritative for real collector and replay semantics.

No genuine public-feed capture or ClickHouse execution is established by
these tests. Independent reference coverage, provenance for existing
recovery boundaries, production qualification and empirical execution
calibration remain separate. Do not mark F03.03 complete from this slice.

## Independently selected offline review (#590)

Preserve the successful selection's SHA-256 digest independently. The
reviewer can check an unchanged copy of the retained directory:

```sh
python3 scripts/verify_depth_selection.py /private/copied-acquisition \
  --sha256 "$EXPECTED_SELECTION_SHA256"
```

The expected digest is mandatory; do not compute it from untrusted
bytes at review time. The selection schema and exact five relative
artifact paths are checked before reading evidence. The original
completion path is only a provenance label, not a filesystem locator.
The reviewer pins the capture root and receipts directory, bounds
individual artifact reads using the existing limits, verifies the
selected raw digests and rechecks observed identities after validation.
It reruns the existing Python completion, bundle and no-order report
contract checks without starting a binary or accessing ClickHouse.
The instrument must be a JSON object; its deeper semantic validation
remains the Rust replay's responsibility.

Acquisition itself now checks previously observed leaf identities across
stages and publishes its marker with an exclusive same-directory link,
exact-byte reread and parent sync. This requires a local filesystem with
hard-link and directory-sync support. The immediate evidence directories
and trusted ancestors must remain immutable during review; these
sequential checks cannot provide an atomic snapshot or defend against
a hostile directory writer. Stage diagnostic output remains sensitive
and is not part of the selected five-file commitment.

The offline receipt confirms selected bytes and retained Python contract
assertions, not actual replay execution, upstream completeness, publisher
authenticity, or deployment authority. No real capture or trading is
performed by the regression tests.
