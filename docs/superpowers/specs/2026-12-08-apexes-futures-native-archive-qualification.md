# Native Futures archive and finalization admission qualification (#825)

The archived finalization operator is available in the native package, but
local transaction tests and receipt review are not a substitute for testing
the actual compiled command, selected database roles, and installed loader.
This qualification runs on an isolated disposable PostgreSQL cluster only.
It never contacts the exchange, performs an authenticated finalization, or
authorizes a new session.

## Run

The hosted Linux test job provisions a fresh fixture in its existing
disposable PostgreSQL service, using the actual compiled operator:

    python3 -B scripts/qualify_futures_demo_archive_native.py \
      --ci-binary target/debug/futures-demo-operator

For a developer-provisioned **disposable** local PostgreSQL cluster listening
on loopback and its explicit absolute Unix socket directory, use:

    python3 -B scripts/qualify_futures_demo_archive_native.py \
      --local-binary target/debug/futures-demo-operator \
      --isolated-socket /absolute/disposable/socket --port 55479

The local port must not be 5432. Do not use a shared or real application
database. Each scenario creates its own randomly named database and two
restricted principals and removes only those fixture objects on exit. No
exchange credentials or arbitrary external database URLs are passed to
operator children. The harness provisions the real Rust OMS schema and
applies its ordinary runtime grants, rather than approximating the schema.

## Required scenarios

The empty journal and the two-order, two-fill flat terminal journal each
exercise original owner/epoch/session admission, held-lock refusal, separate
runtime/migration identity, fully available startup baseline, independently
selected archive digest, atomic refusal of unsafe default grants, archive
preservation, duplicate refusal, and private archive access boundaries.

Read-only commands execute both the compiled binary and its staged native
loader with the selected binary hash. Their successful receipt bytes must
match exactly. Refusals must yield no success stdout. The harness compares
original journal rows, sequence values, grants and archive contents before
and after each refused or read-only operation. The nonempty case also
checks that terminal timestamp drift invalidates the independently
selected archive digest.

The independent PostgreSQL readback verifies the exact stored archive
byte count and digest, original owner/baseline, all orders and fills,
delivery identities and migration database identity. Monetary JSON
numbers are interpreted as decimals, not binary floats.

The archive-backed audit and explicit finalization command must match
the exact original inspection before refusing absent exchange credentials.
No successful finalization receipt is fabricated. For a positive
independent readback test, the disposable fixture is deliberately
transitioned to a synthetic idle state by fixture SQL, preserving the
original archive and sequences. The actual native inspection must match
the selected original epoch, session, archive and counts. Replacement
epoch, contradictory selection, corrupted archive and duplicate
finalization attempts must refuse.

The Rust PostgreSQL tests separately exercise the actual transactional
finalization library. This native qualification does not establish that a
real authenticated finalization has occurred or that any remote account
is flat. Both fixture result objects explicitly deny these claims. A
separate authenticated demo end-to-end qualification remains necessary.
