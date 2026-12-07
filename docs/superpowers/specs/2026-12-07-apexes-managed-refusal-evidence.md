# Managed Spot admission refusal evidence (#267)

## Scope

The existing pre-trade refusal journal previously retained only explicit
composite risk-checker violations. Managed Spot order and EMS parent
admission can refuse before reaching that checker: insufficient owned
inventory, unverified working reservations, stale commission, missing
preflight, session health, capital allocation or other safety gates.
These refusals now retain stable local classifications in the same journal.
They are not executions or new orders, and they are not necessarily
quantitative risk-limit breaches.

The typed classifications use the `managed_spot_` prefix. Each code is
bound to a fixed local detail, with no string matching against upstream
errors. The gateway preflight refusal and local inventory read failure have
separate generic codes. Raw gateway/database errors and operator HALT
messages are not copied into the journal. The caller-visible error remains
unchanged when audit persistence succeeds. No private credentials,
balances or inferred exchange rejection reason are added.

## Retention and refusal semantics

The managed order validator records the original requested intent, not a
quantity or price adjusted by preflight. The additional early health and
parent/child conformance gates also retain the attempted intent. Later
capital allocation checks retain the evaluated intent. The recorded time
is the local refusal observation, not an exchange execution timestamp.

Only inventory-bound managers use the new path. It reuses the existing
OMS refusal table and runtime role; no migration or new permissions.
Failure to write evidence keeps the request refused, returns the
persistence error, and faults managed session health. No submission or
flatten permission is added, and managed HALT is not released.

The existing report requires a nonempty symbol and positive quantity.
Malformed symbols (including more than 256 bytes) or nonpositive quantities
remain rejected but are not retained through this path. The journal is not
an exhaustive malformed-input, exchange-error or session incident log.
Other existing refusal paths, including unqualified reduce-only, final
submission/lease validation, and exchange rejection responses, are not
expanded by this change. Parent and child identifiers and exact failed
preflight payloads are not added to the existing row schema.

## Reports

Complete producer v3 and window producer v1 retain the new codes in their
existing refusal evidence arrays and window counts. The journal digest
still uses the existing ordered row commitment, including these new rows.
A normal refusal does not alone make a structurally sound journal
unreconciled. The report refuses unknown codes and changed managed fixed
details. Existing composite risk-checker codes and details remain admitted.
The report does not claim that every attempt was captured, that the
underlying balance or preflight observation was independently verified,
or that no other process wrote evidence. Schema-wide scope and existing
row/text bounds remain unchanged.

## Verification

Unit tests exercise unique stable code round trips and separation of raw
upstream details. Real PostgreSQL tests use isolated schemas and the mock
gateway to check owned inventory, free balance, preflight, commission,
operator HALT, parent health, malformed inputs, exact report/window
counts, and no created orders or fills. A forced audit insert failure
must fault health without submitting to the gateway. The test database
override accepts only a disposable socket-only qualification cluster.
Hosted CI also runs the existing authoritative fill suite.
