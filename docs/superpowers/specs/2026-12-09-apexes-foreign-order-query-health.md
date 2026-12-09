# Foreign-order classification query health

## Scope

Expose a dedicated, product-scoped outcome observation in native strategy
health and Drift, without changing startup recovery or order ownership.
The existing foreign-order count method can return synthetic zero on
legacy gateways or on Binance's disabled Futures endpoint. Neither is
evidence of a remote query.

## Capability and observations

- The execution gateway opts in for an exact product only when its count
  method actually uses a remote endpoint.
- Default capability is false. Binance supports Spot and, when enabled,
  USD-M perpetuals. The legacy routing fallback for other asset classes
  is not an evidence capability.
- OMS continues to invoke the existing method and return the same result.
  The capability controls only observation recording.
- Missing capability clears the corresponding product slot, including
  invalidating a prior pending generation. It does not clear another
  product or query kind.
- Record pending, succeeded, failed and cancelled attempts with the
  existing conservative elapsed clock and 30-second observation expiry.
- An empty product selection does not generate an observation.
- The group is absent for unmanaged gates. An unsupported or unobserved
  product has no row, even if the compatibility count returns zero.

## Trust boundary

The Binance legacy classifier uses UUID syntax rather than durable
ownership; this patch does not authenticate that every UUID is local.
Neither a successful method outcome nor a zero count proves a complete
account inventory, absence of foreign orders, reconciliation, or admission
readiness. Expose only outcomes and time evidence, never an inferred
ownership flag or count in the health projection. Do not retain IDs,
raw responses, credentials or error strings.

## Qualification

Native tracker generation, expiry and clock rollback tests; isolated
PostgreSQL OMS paths for synthetic and remote zero, success, failure,
cancellation and capability revocation; Drift projection tests; signed
wiremock Spot and USD-M requests with disabled endpoint and malformed
response coverage. Actual external exchange-service verification remains
outstanding. No live trading requests are needed for these tests.
