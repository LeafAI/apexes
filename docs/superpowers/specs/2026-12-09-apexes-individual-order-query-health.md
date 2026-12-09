# F04.03: individual OMS order-query observations

Managed OMS gate snapshots now include two additional product-scoped,
read-only observations for the actual gateway calls in reconciliation pass
two: exchange-ID status lookup and client-ID lookup for an unresolved
submission. The existing bulk open-order query observation remains separate.

Native fields are `order_status_queries` and `client_id_queries`, and the
Drift fields under `ctx.health` have the same names. Each group has explicit
Spot and perpetual entries; a missing group means an unmanaged gate, while
a missing entry means there is no current observation for that product.
Source tags identify the corresponding method, not the order or account.
A completed individual lookup with no order is `not_found`, distinct from a
failed call, a cancelled future, or a successful returned status. It is not
proof that an ambiguous submission never executed.

The six bounded slots share a conservative elapsed clock. Each clock
advance accumulates the larger wall and monotonic interval. A forward jump
followed by a stall cannot prolong an old observation. A regression in
either clock revokes all six slots and outstanding generations; a new query
must begin strictly beyond the retained raw wall boundary. Pending evidence
expires after 30 seconds without inventing a failure; an actual late
completion can still be observed with its full elapsed duration. All three
groups are sampled under the same gate lock and timestamp. Stale guards
cannot affect other products or lookup kinds.

No new requests, retries, admission or gate-transition rules are introduced.
No individual order identifiers, account data or gateway error bodies are
retained. A returned status is a method outcome, not a validated order
journal or proof of exchange health. Unsupported client-ID lookup returns
the existing gateway error; no capability or readiness is inferred.

Qualification includes deterministic dual-clock and generation tests,
native/Drift projection checks, and real OMS reconciliation with a synthetic
gateway and isolated PostgreSQL. External venue and live-service evidence
remain outstanding.
