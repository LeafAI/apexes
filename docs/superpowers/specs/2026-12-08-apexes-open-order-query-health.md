# Scoped gateway open-order query health (F04.03 / #253)

Managed OMS health now carries a separate read-only observation of the
most recent actual gateway `query_all_open_orders` attempt for Spot and
perpetual products. The query is already used by startup's explicit
unknown-order inventory check and periodic reconciliation of tracked
orders. The observation does not initiate any extra network request.

Rust callers read `HealthObservation::open_order_queries`. Drift reads
`ctx.health.open_order_queries.spot` or `perpetual` with source
`oms_gateway_open_orders_query`. The existing OMS submission-gate
fields and managed readiness semantics are unchanged. Unmanaged gates
expose null for the whole query object; managed gates with no current
evidence expose null per product. Empty periodic reconciliation does
not fabricate a query or a successful response.

Each observation carries a typed outcome (pending, succeeded, failed,
cancelled), source start time, optional completion time, wall-clock
sampling time, elapsed milliseconds and age. The latest evidence
expires when its age exceeds 30,000 milliseconds
on either the monotonic or UTC wall clock. Elapsed and age report the
larger duration. Pending age starts at request dispatch; completion age
starts at the actual response or cancellation. A slow request may yield
a fresh response with a long elapsed time; no claim about service
latency thresholds is made. Clock regression invalidates both products
until clocks recover and a new attempt is observed.

Only two fixed product slots are stored. New requests replace previous
evidence; generation fencing prevents a delayed result or dropped
superseded guard from changing a newer attempt. Dropping an active
future records cancellation. No order IDs, credential material or
free-form errors enter script context. Managed health snapshot sampling
uses the same short mutex as gate readiness, and does not acquire the
network-held asynchronous OMS lock.

A successful gateway response is not a verified account reconciliation,
exchange reachability for every endpoint, availability of all products,
or permission to submit orders. The actual gateway may be a test or
simulation implementation. No gate transitions, risk admission, order
placement, failure handling or reconciliation policy have been changed.
The observation is sampled at wall time, not a historical market event
timestamp, and must not be treated as causal historical evidence.

Tests cover exact dual-clock freshness, independent products, pending
and cancellation, stale generation rejection, clock rollback, generation
exhaustion, and the Drift null/outcome projection. A private PostgreSQL
integration exercises the actual OMS startup/periodic query methods with
a controlled gateway (success, failure, cancellation and no-op
reconciliation). Actual exchange credentials, service coverage and
production availability have not been qualified.
