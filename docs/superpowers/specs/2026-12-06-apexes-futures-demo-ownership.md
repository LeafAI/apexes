# Dedicated Futures demo ownership boundary (#825)

The initial one-symbol USD-M demo session must not share a Spot OMS
schema. The canonical namespace is apexes_futures_demo_ followed by the
first 40 lowercase hex characters of the demo credential fingerprint.
Changing strategy, risk configuration or contract selection cannot
create an alternate namespace for the same credential. The owner digest
also pins the complete independently selected configuration digest,
symbol, leverage, margin mode and minimum available USDT.

The migration principal explicitly creates the canonical schema, selects
it as the sole explicit search-path entry and captures the independently
qualified connected database identity. It calls
provision_futures_demo_owner exactly once with the selected owner.
Provisioning refuses existing relations; it does not reset, adopt or
silently migrate Spot, legacy or dirty history.

A separate runtime login needs CONNECT, schema USAGE, table SELECT and
column UPDATE(epoch, phase, session_id). Do not grant table-wide UPDATE,
INSERT, DELETE, TRUNCATE, schema/database CREATE, role memberships or
ownership. Use independently pinned runtime database identity; the
migration identity is not interchangeable with the runtime identity.
No connection URL or secret is printed in ownership diagnostics.

The single non-pooled connection holds the cooperating schema advisory
lock and claims an incremented epoch and unique session UUID durably.
Only idle can be claimed. Before and after the existing two complete
flat REST observations, observe_flat_start_owned verifies the actual
lease, canonical namespace, database identity, immutable owner, runtime
role and row. The account fingerprint and policy must match. This is
read-only; it does not authorize execution or prove stream continuity.

A clean never-armed observation can explicitly return to idle. A lost,
canceled or dropped lease leaves the committed marker. The future
executor must persist execution_unresolved before its first potentially
mutating exchange operation. That transition is intentionally one-way
in this API: even a later flat REST snapshot cannot erase uncertainty.
Audited order/position reconciliation must be implemented before an
armed session can be recovered. Failed or canceled lease operations
poison the handle; it cannot reconnect/reacquire implicitly.

This is a cooperating application boundary within one selected
PostgreSQL database and credential, not protection from a malicious
database administrator or runtime deliberately issuing arbitrary SQL.
It does not identify another API key on the same exchange account,
provide cross-database exclusion or prevent external/manual writers.
A dedicated account, fixed database selection and exclusive external
writer policy remain required.

Tests cover identity, schema isolation, least privilege, exclusive
lease, durable session markers, immutable owner, lost lock and catalog
drift. Local PostgreSQL SQL smoke checks exercise the actual catalog
queries and transition statements inside a rolled-back test transaction.
No live execution is enabled. The next integration must bind private
stream observations to durable OMS identities and qualify the operator
and engine path. Actual authenticated demo qualification still requires
permitted connectivity.
