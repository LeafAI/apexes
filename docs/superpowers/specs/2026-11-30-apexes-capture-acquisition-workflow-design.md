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
directory and never resume or overwrite it. Only success publishes the
synced selection.json, which records exact SHA-256 digests of all five
evidence files. Copy that selection to separate trusted storage before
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
