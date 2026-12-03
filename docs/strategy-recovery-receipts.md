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
