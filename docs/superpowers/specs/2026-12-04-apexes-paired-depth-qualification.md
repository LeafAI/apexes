# F03.03 — Paired public-depth qualification

Issue #248. This opt-in qualification composes the existing single-market
collector, direct ClickHouse qualification, no-order replay, and offline
selection review for BTCUSDT Spot and USD-M perpetual markets.

## Hosted qualification

After merging, run the **Paired public depth qualification** workflow
manually from the reviewed revision. It provisions a fresh ClickHouse
25.12 service on the hosted runner and builds the two Rust binaries
from that revision with the pinned 1.99.0 toolchain. It requests a
30-second capture of each market sequentially. No exchange credentials
or orders are involved. Fixture instrument tick/lot values are explicit
replay inputs, not current exchange metadata.

External network or database availability can cause the qualification
to fail. This is intentionally not a normal pull-request merge check.
Ordinary CI runs the deterministic orchestration tests, without public
exchange access.

On success, the workflow retains the exact pair marker, both selections,
and their five committed artifacts each, plus the offline review. The
step summary gives the pair marker SHA-256. Diagnostic stderr and
intermediate input copies are not uploaded. Failed acquisition output
must not be treated as successful evidence.

## Local operation

Use trusted binaries built from the same revision and a dedicated,
explicitly authorized ClickHouse instance. Do not use a production
capture store for qualification.

```sh
cargo +1.99.0 build --locked -p apexes-market-data --bin raw-depth-collect
cargo +1.99.0 build --locked -p apexes-backtest --bin historical-manifest
mkdir -m 700 qualification-evidence
python3 scripts/prepare_paired_depth_instruments.py qualification-evidence
# Configure APEXES_CAPTURE_CLICKHOUSE_URL for the isolated store first.
python3 scripts/qualify_paired_depth.py qualify \
  --collector target/debug/raw-depth-collect \
  --manifest target/debug/historical-manifest \
  --spot-instrument qualification-evidence/spot.json \
  --perpetual-instrument qualification-evidence/usd_m_perpetual.json \
  --output qualification-evidence/capture --symbol BTCUSDT \
  --duration-seconds 30
```

The command prevalidates both instruments, creates a new private root,
runs the two captures sequentially, and checks their distinct run IDs,
market identity, event counts, and exact selection hashes. Both markets
must succeed before publishing pair.json. It never resumes an existing
root. A failed invocation may leave complete single-market evidence or
an ambiguously persisted pair marker; do not promote such a pair to
successful qualification. Retain diagnostics privately and retry in a
new directory.

Record the returned pair_sha256 outside the capture directory in trusted
storage. A subsequent review can use a relocated copy:

```sh
python3 scripts/qualify_paired_depth.py verify qualification-evidence/capture \
  --sha256 <externally-recorded-pair-sha256>
```

The verifier reads committed bytes, verifies both selected artifact sets
and their retained contract, checks both instrument identities, and
matches each result to the externally selected pair marker. It neither
runs subprocesses nor accesses the database. Review a quiescent copy:
individual selection review pins and rechecks its own files, but the
two reviews are sequential rather than a single atomic filesystem
snapshot. Unselected diagnostics and input copies are not evidence.
The pair duration records the requested duration; it is not an
independent wall-clock measurement. The captures are not simultaneous.

## Remaining qualification

A passing synthetic test suite establishes the wrapper contract, not
live-market reachability or actual durable capture. The hosted workflow
must actually succeed before claiming that both market paths were
qualified against a real store. This does not prove upstream coverage,
authenticity, independent attestation, fill calibration, or deployment
authorization. F03.03 remains In Progress.
