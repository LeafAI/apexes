# F04.05 successive exported-global warm-up qualification

## Purpose

Qualify deterministic, offline reconstruction of more than one successive
exported-global Drift checkpoint from the same original source and complete
observation prefix. This closes a test-coverage gap between (a) a single v2
checkpoint replay and (b) the separate multi-successor risk/ledger progression
fixtures. It does not add a new startup claim, recovery executor, exchange
operation, or permission to apply reconstructed state to a live strategy.

## Contract under test

- A v2 checkpoint carries the scoped symbol state and the explicitly exported
  mutable-global image under the v2 payload/configuration digest.
- A source-pinned warm-up must select the v2 constructor before it evaluates
  the script. A v1 scoped-only constructor is not an interchangeable fallback.
- The independently selected checkpoint receipt, original source digest,
  initial parameters, instrument scope, owner fingerprint, and complete
  observation history jointly bind the reconstruction.
- Each inspection constructs a fresh interpreter and discards it after exact
  checkpoint receipt comparison. A prior inspection cannot seed the next one.
- A later checkpoint is reconstructed from its complete cumulative history;
  a suffix beginning after an earlier checkpoint is not sufficient evidence
  for this baseline-replay path.
- A retained timing export is independently selected per checkpoint. The
  digest for one checkpoint cannot be substituted for another checkpoint's
  export, even when both exports are from the same source and strategy.
- Unknown payload versions fail before script loading/evaluation.

## Successive-checkpoint scenario

The qualification constructs two independent v2 checkpoints using one
instrument scope and the same initial parameters:

1. The first checkpoint is captured after two observations across BTCUSDT and
   ETHUSDT.
2. The second checkpoint is captured after five cumulative observations,
   including later updates to both symbols.
3. Each checkpoint is independently source-pinned and receives its own
   opening observation receipt.
4. Each checkpoint is reconstructed repeatedly from a fresh interpreter.
5. The first and second envelope digests differ, while their strategy identity
   and payload version remain compatible.
6. The second checkpoint is rejected when supplied only a suffix of its
   cumulative history.

The repeated inspections verify that global mutable state and per-symbol
scoped state are recomputed from the exact selected history rather than
leaking from an earlier candidate instance.

## Negative qualification matrix

The second checkpoint is refused for each of the following substitutions:

- missing first, middle, or final observations;
- reordered or duplicated observations;
- changed trade price or symbol;
- changed observation ordinal or event timestamp;
- wrong owner fingerprint;
- narrowed instrument scope;
- changed source digest;
- changed initial parameters;
- a suffix-only history;
- an export from the first checkpoint;
- a digest from the first checkpoint paired with the second export;
- a modified export whose bytes are re-hashed by the caller;
- a v1-only script selected for a v2 checkpoint, or the inverse;
- an unsupported payload version.

The export test restores the original selected bytes after tampering and proves
the exact original export remains replayable. Temporary files are isolated per
test and removed on successful completion.

## Verification

- `cargo test --locked -p apexes-live-trading --test no_order_warmup -- --test-threads=1`
- `cargo clippy --locked -p apexes-live-trading --test no_order_warmup -- -D warnings -A clippy::needless_bool`
- `cargo fmt --all -- --check`
- `git diff --check`

## Explicit non-claims

This is offline interpreter and evidence qualification only. It does not prove
that an external observation source is authentic or complete, does not restore
risk/ledger/EMS state into a running process, does not make startup claims
repeatable, and does not authorize live order creation, cancellation, or
modification. The one-time startup-claim restriction remains in force.
