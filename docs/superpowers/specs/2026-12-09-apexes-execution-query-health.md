# F04.03  authoritative execution-query observations

Three additional bounded, read-only managed OMS query observations describe
the actual protective identity check for reduce-only updates, cumulative
execution snapshot lookup, and fill-history lookup. Each is distinct
from ordinary bulk, status and unresolved-client-ID recovery observations.
Spot and perpetual slots are independent. A managed but unobserved slot
is unavailable; unmanaged gates expose no observation group.

The new native fields and Drift health properties are
`protective_identity_queries`, `execution_snapshot_queries`, and
`fill_history_queries`. Their source tags identify the actual gateway
method path. A negative protective lookup is not found, distinct from an
error; an empty successful trade-history result is a method success,
not evidence of no fills or successful journal reconciliation.

All twelve slots share the existing conservative elapsed clock,
generation fences, inclusive 30-second freshness and rollback revocation.
Dropping an in-flight future records cancellation if it is still the
current generation. No order identifiers, quantities, fill payloads or
error strings are exposed. Gate readiness and reconciliation decisions
remain independent of these observations.

No additional network calls, retries, admission or persistence changes.
Foreign-order count is intentionally not claimed as a real transport
observation because the gateway trait's default returns a synthetic zero.
The managed real-update fixture creates a unique PostgreSQL schema in the
CI service (or an explicitly selected private socket-only cluster),
cleans it up after the test, and
uses a controllable mock gateway. It exercises protective, authoritative
execution and fill-history paths, including cancellation and failed
queries that leave the durable order uncommitted. Actual venue service
qualification remains outstanding.
