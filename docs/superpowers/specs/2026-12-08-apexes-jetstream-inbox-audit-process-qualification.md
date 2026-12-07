# Actual inbox audit process qualification (#240)

The retained-prefix and ACK-floor library integration suites exercise
the local journal and NATS protocol directly. This additional qualification
executes the finite inbox operator as a separate process, with explicitly
restricted broker principals and no inherited external credentials.

## Disposable fixture

The pinned NATS 2.15.3 gate creates a temporary private store on IPv4
loopback and three synthetic users. The fixture administrator alone
creates the stream and consumer, publishes test messages, prepares the
local committed prefix, and injects deletion faults. It is not passed to
any audit invocation. The policy reader can only request the selected
stream and consumer INFO and subscribe to its own replies. The retained
reader has those same permissions plus the selected stream's read-only
message GET. Neither reader has pull, ACK, publish, resource mutation,
or general administrative permissions. This tests scoped access, not
physical machine isolation. Raw stream GET can expose other subjects
within the selected stream; production audit grants require separate
authorization.

Each operator child receives a cleared environment and only the
explicit synthetic loopback endpoint, user, and password where needed.
Local-only and pre-connection refusal cases have no NATS environment.
No actual deployment, exchange endpoint, trading credentials or external
application effects are involved.

## Process scenarios

- Observe the policy without creating the local journal, then prepare
  the fixture using the selected original policy. Observe and retain
  the local checkpoint without contacting NATS. Preserve uncertain
  staging throughout all subsequent audit commands.
- Verify exact scoped ACK-floor and retained-prefix receipts on three
  selected messages interleaved with other producer subjects. One
  committed event remains unacknowledged. Assert ordered producer and
  stream sequence mapping, exact payload hashes and explicit
  non-authority flags. Compare committed and staging bytes and
  independently observed broker progress before and after.
- INFO-only credentials can observe the policy but cannot read retained
  messages or successfully produce either raw audit receipt. No admin
  fallback is supplied. Assert no credential leakage in output.
- Missing or changed independent selections, absent journal, and held
  journal lock refuse before connection. No success JSON is emitted.
- Deleting the earlier selected message leaves the final ACK floor
  available: the floor audit succeeds, while the full retained-prefix
  audit refuses. Deleting the floor then refuses both. Compare the
  unchanged original journal and post-fault broker state after every
  attempt.

Run the actual Cargo-built process tests through the existing pinned
JetStream gate:

    scripts/check_jetstream.sh --rust

Or use an explicitly selected isolated NATS executable:

    APEXES_TEST_NATS_SERVER=/absolute/path/to/nats-server \
      cargo test --locked -p apexes-engine --test jetstream_inbox_audit_process \
      -- --include-ignored --test-threads=1

The pre-connection case also runs as an ordinary non-ignored workspace
test. The hosted gate runs the full Cargo-built binary; the same
process tests may be exercised with an exact-source standalone
CLI/adapter build when local disk is insufficient for the engine
workspace link. Such a standalone test is not full packaged or
multi-machine qualification. These receipts do not authorize cleanup,
restart, migration, or production deployment.
