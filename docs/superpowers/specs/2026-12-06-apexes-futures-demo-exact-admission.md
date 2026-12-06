# Exact Futures demo admission and cross-language process evidence (#825)

The earlier execution launcher binds the owner, source/configuration, and
runtime DB identity, and emits the exact plan digest in its report. However,
the operator could previously change the migration database fingerprint
while keeping the original owner and runtime DB pins. That changes the
selected plan, although it does not change the account or runtime owner.
A digest reported after admission cannot prevent such a stale selection.

## Required exact plan pin

The execute action now also requires --confirm-plan-sha256, a canonical
lowercase SHA-256 of the exact stdout bytes from the independently
reviewed plan action, including its final newline. Retain those bytes
without reformatting, wrapping, or stripping the trailing newline.
Use an independent digest utility (for example, sha256sum on Linux or
shasum -a 256 on macOS). Do not recompute the expected digest from a
changed configuration at execution time and treat it as prior approval.

All three digests and the explicit product are mandatory. The admission
path validates bounds, reads the pinned configuration and retained source,
reconstructs the exact plan stdout via the shared serialization path,
and compares the complete selected identity before reading execution
credentials, connecting to a feed, or claiming durable ownership. A
migration-only change now refuses the old plan pin even if the owner
and runtime pins are unchanged. Invalid source/configuration and wrong
product continue to fail closed. Numerically equivalent configurations
with identical canonical plan output do not require a new pin.

## Offline preparation

The new prepare-execute action accepts exactly the same explicit
selection and bounds as execute, including the new plan pin. It only
runs the shared offline admission path and prints the proposed report
identity and execution contract. It does not read the runtime or
migration database URL, exchange credentials, relay token, or signal
state, and does not initialize a network feed or acquire ownership.

Review its exact product, schema, owner, strategy, runtime DB, plan
digest, market source, relay port, limits, and drain policy. It is not
a credential validation, connection test, account-state observation,
authorization token, or execution receipt. It never authorizes restart,
release, or authenticated qualification. The execute action remains
separately explicit; it validates its own provided selection again.
Compare its eventual report identity to the independently retained
preparation identity. A preparation does not lock mutable files or
automatically authorize a later execution with different arguments.

The shell wrapper exposes both actions. Existing callers of execute must
supply the new plan digest; there is deliberately no compatibility
fallback that derives approval from the file being executed.

## Real-binary offline contract regression

Hosted CI compiles the actual operator executable and runs a Python
qualification harness against it with a cleared environment, exact
source-pinned fixture and fictional credentials. It compares the
canonical Rust plan against the independent Python identity
reconstruction, prepares both direct and relay selections, and exercises
a startup refusal using a deliberately invalid numeric loopback
PostgreSQL port. The returned real stdout and observed exit status
are packaged and reverified by the independent evidence bundler.
No successful database claim, authenticated venue request, or order is
part of this test. A migration-only mutation then refuses the previously
retained exact plan for both prepare-execute and execute.

The Rust process tests also cover missing/incorrect plan pins, altered
formatting, poisoned environment, relay admission, and migration-only
changes. The qualification harness is explicitly synthetic and offline;
a separate authorized authenticated demo run remains required for #825.
