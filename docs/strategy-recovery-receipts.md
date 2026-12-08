# Isolated strategy recovery qualification receipts (#588)

The existing `qualify_strategy_timer_recovery.py` suite selector still
runs the same exact named Rust integration tests, each in a separate
socket-only disposable PostgreSQL cluster. This change does not expand
suite membership or alter trading or database behavior.

Each Cargo child runs in a new process session with a 240-second deadline
and an 8 MiB merged stdout/stderr budget. Reads stop at the cap plus one
sentinel byte; malformed UTF-8, output overflow, timeout and ambiguous
pass summaries refuse qualification. Failure kills the child process
group and reaps the leader before cluster cleanup. Deliberately detached
processes, operating system failures and a hostile local user are outside
this guarantee. Use a trusted checkout, toolchain, host and environment.
Cargo still inherits the local build environment with the database
selection overwritten by the existing harness. Use no live credentials.

Optionally retain an exclusive canonical JSON receipt after every selected
case has passed and its temporary cluster has closed:

```sh
python3 scripts/qualify_strategy_timer_recovery.py \
  --pg-bindir "$(pg_config --bindir)" --suite timer \
  --receipt /private/new-recovery.json
```

Save the printed digest independently. The receipt records the exact
ordered case names, package and target, bounded output byte counts and
SHA-256 digests, and exact-pass assertions. Raw Cargo output, connection
strings, temporary paths and credentials are not retained in the receipt.
A failed qualification never produces a successful receipt. A publication
failure may leave an incomplete or ambiguous output; retain it for review
and use a new path for retry. The output is exclusively created with mode
0600, exact bytes are reread and both file and parent are synced. The
immediate parent and leaf identities are checked; trusted immutable
ancestors are required.

Offline review must select the same suite and an independently retained
receipt digest:

```sh
python3 scripts/qualify_strategy_timer_recovery.py --suite timer \
  --read-receipt /private/new-recovery.json --sha256 "$EXPECTED_SHA256"
```

The reviewer does not start a database, Cargo or any integration test. It
requires exact canonical schema and current suite membership, bounded
singly linked regular input and pinned parent/leaf identities. Use the
matching source revision if the suite membership has changed. The output
verifies receipt structure and selected bytes, not the original captured
outputs, their authenticity or a live exchange execution. No production
recovery, deployment or trading authorization follows.

Hosted CI runs the pure harness, process and receipt regression tests;
the full isolated integration suites remain explicit operator drills.

## Offline operator review of original-source warm-up

`review-strategy-warmup` is an offline entry point for independently
selected recovery evidence. It reconstructs a fresh isolated Drift
interpreter against a selected checkpoint from the complete retained
observation prefix. It requires no account credentials, database or
order executor, never emits a replacement checkpoint, and does not
create or consume a startup claim.

At original capture, independently retain:

- The acknowledged canonical source-pinned `RecoverySelection` (version
  2, 3 or 4), including the original constructor parameters and source
  SHA-256, not parameters reconstructed from a current deployment.
- The canonical `OpeningObservationEvidence` for that exact owner and
  checkpoint, and its complete `ObservationTimingExport`. Retain the
  envelope and export digests separately using their existing APIs.
- The exact original configured instruments, encoded by
  `warmup_review::encode_instruments(&instruments)` in the live-trading
  library. Its canonical version-1 JSON contains the `schema_version`
  and `instruments` fields; all instrument fields and order are
  retained. No current-market discovery or sorting is performed.
- The original script, whose independently selected digest is already
  included in the recovery selection. Keep the original pins in a
  separate trusted custody system, rather than deriving them from a
  potentially altered recovery directory at review time.

Run using those independently retained lowercase SHA-256 values:

```sh
cargo run --locked -p apexes-live-trading --bin review-strategy-warmup -- \
  --selection selected-recovery.json --selection-sha256 "$SELECTION_PIN" \
  --opening selected-opening.json --opening-sha256 "$OPENING_PIN" \
  --instruments selected-instruments.json --instruments-sha256 "$INSTRUMENTS_PIN" \
  --observations retained-observations.json --observations-sha256 "$OBSERVATIONS_PIN" \
  --script original.drift
```

All four exact file digests are mandatory. Missing, duplicate or
unknown CLI options refuse; there is no discovery or fallback. Receipt
files use the existing 64 KiB bound and canonical validation; the scope
uses a 256 KiB bound, at most 128 distinct venue/symbol identities, valid
market/venue pairing and positive tick, lot and multiplier values.
The timing export uses its existing byte/record bounds and causal
history validation. The CLI rejects symlink leaves and empty/nonregular
files. The script has a 4 MiB preflight size limit and the existing
verified-source constructor checks the exact source bytes before
evaluation. The operator must control the directory and ancestors and
prevent concurrent mutation; the file checks are not a hostile-filesystem
sandbox. Only trusted original scripts suitable for no-order warm-up
should be selected.

The validated opening envelope and retained observations must bind the
same owner, exact checkpoint identity and causal history through its
cursor. The payload version selects the scoped V1 or explicit
exported-global V2 constructor; no cross-schema fallback is permitted.
The fresh interpreter must match the original configuration fingerprint
and reconstruct the exact independently selected checkpoint receipt.
A successful result is one deterministic JSON receipt with all four
input digests, the original source digest, checkpoint metadata, scope
size and replayed observation count. No raw input contents or paths are
included. Failure exits nonzero without a success receipt; the CLI
emits a generic refusal message, not source/credential contents.
The receipt is not itself a signature or durable custody attestation.

The result explicitly marks external source completeness/authenticity,
actual runtime continuity, database replay, startup authorization and
execution authorization as false. It does not qualify unexported
interpreter globals, the real strategy's account context, EMS/ledger
recovery, actual launch-policy or database connectivity, independent
historical data provenance or post-execution restart. An operator must
retain the original evidence and independently verify those conditions.

The normal live-trading test suite now exercises this exact CLI path
against real independently retained V1 and V2 scoped checkpoint
fixtures, including repeated byte-identical reviews, incorrect/missing
pins, substituted source and instrument contract, noncanonical selection,
legacy unpinned source, changed observation bytes and symlink refusal.
No live venue or database is contacted by the new tests.

## Wiring the reviewed receipt into runtime startup

`apexes-engine` accepts `--warmup-review-receipt <PATH>` alongside either
`--strategy-recovery-receipt <PATH>` (constructing
`StrategyStartup::RestoreWithWarmupReview`) or
`--coherent-recovery-selection <PATH>` (constructing
`StrategyStartup::RestoreCoherentWithWarmupReview`, or
`StrategyStartup::RestoreCoherent` when `--warmup-review-receipt` is
omitted), supporting V1 scoped and V2 exported-global checkpoints for
standard live Drift launches and promoted releases.

Before consuming the one-time durable recovery claim, runtime startup
verifies:

- canonical bounded receipt decoding (`WarmupReviewReceipt::read`,
  refusing missing, symlink, oversized, noncanonical, or authority-marked
  receipts),
- `IndependentLaunchPolicy` presence and match against the recovery
  selection,
- exact match of `selection_sha256`, `source_sha256`, `checkpoint`,
  and canonical `instruments_sha256` / `instrument_count` against the
  actual launch inputs, and
- matching strategy configuration and source digests on both `active`
  and `candidate` instances.

Any scope, policy, or provenance mismatch refuses before
`claim_strategy_startup`; the one-time claim restriction, Spot behavior,
and fail-closed mainnet guards remain unchanged.

