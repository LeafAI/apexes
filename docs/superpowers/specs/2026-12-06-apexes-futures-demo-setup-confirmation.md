# Explicit Futures demo setup admission (#825)

Provision and observe are nontrading, but are not offline or
nonmutating. Provision creates a canonical schema's relations and
owner; observe acquires a durable lease before authenticated startup
and may retain an unresolved marker if interrupted. Both must use
the same reviewed plan identity as subsequent execution.

The launcher now shares a single exact-plan confirmation validator
among provision, observe, prepare-execute, check-runtime and execute.
All require the explicit product binance-usdm-demo, owner digest,
runtime database digest and SHA-256 of the independently retained
exact plan stdout (including newline). Provision additionally requires
--confirm-migration-db-sha256, matching the independently selected
migration principal's connected database identity. The migration
identity is part of the exact plan but not a substitute for the
separately reviewed migration confirmation.

For setup, use the same common confirmation arguments as execute,
without duration, order, market, relay or drain options. Supply the
extra migration confirmation only to provision. No implicit
confirmation, generic credential fallback or config-path-only setup
invocation remains. The shell wrapper requires the complete
space-separated setup flags, refuses duplicate/unknown flags, and
preserves configuration paths and arguments exactly. The Rust CLI
independently enforces these requirements.

All confirmations, including exact source and plan hashes, are
checked before database or venue environment access. The actual
database operations still independently verify the selected connected
identity, privileges and schema/owner constraints. A positive
setup receipt carries a separate version/action and selected product,
schema, owner, strategy, both database identities and exact plan
digest; it never authorizes execution, recovery, release or restart.
Provision still requires administrator-supplied restricted grants.
Observe still requires a positively verified never-armed read-only
release before a success receipt. A failed or interrupted operation
is not a clean state attestation: inspect the original owner/schema
before further action, never automatically reprovision or restart.

The CLI change is intentional; existing provision and observe callers
must supply the new explicit confirmations. Offline plan and inspect-db
remain available without setup confirmations. Execute, prepare-execute
and check-runtime retain their current flags and exact report contract.

Regression coverage includes required flags, duplicate or unsupported
options, canonical digest syntax, stale plan/owner/runtime/migration
pins, changed migration identity despite stable owner/runtime,
source/risk drift, reformatted plan stdout, legacy credential refusal,
and wrapper path/argument preservation. All refusal subprocesses use
synthetic credentials and a loopback sentinel, never an authenticated
venue. Authenticated demo qualification remains separate and outstanding.
