# F04.05 — Atomic batch transport ambiguity and cancellation

## Qualification boundary

The controlled opt-in managed final-stop publication from PR #222 remains
unchanged. Exercise its actual SQLx/PostgreSQL transaction through a
test-only, loopback PostgreSQL protocol relay; exchange and market input
remain synthetic. Direct independent connections seed and inspect the
isolated database schema. The relay is not a production transport and
uses cleartext protocol 3.0 only with the disposable test database.

Recognize the batch-header INSERT in the actual frontend protocol, then
intercept the corresponding backend INSERT acknowledgement or frontend
COMMIT and backend COMMIT acknowledgement on that connection. Forward
unrelated traffic unchanged. Bound packet sizes, use an ephemeral loopback
listener, and terminate relay connections on scope exit. For each fault,
run the full managed two-fill, two-boundary fixture with the existing
independent candidate and prewrite intent selections.

| Fault | Server commit evidence | Reopened state |
| --- | --- | --- |
| Disconnect before forwarding COMMIT | None | OriginalUnchanged |
| Suppress successful COMMIT CommandComplete and close connection | One | Acknowledged |
| Cancel while batch INSERT acknowledgement is withheld | None | OriginalUnchanged |
| Cancel while frontend COMMIT is withheld | None | OriginalUnchanged |
| Cancel while successful COMMIT CommandComplete is withheld | One | Acknowledged |

The cancellation cases synchronize on the intercepted protocol packet,
drop the actual managed runner future, then release the relay to close
the socket. They do not infer cancellation from a delay or substitute an
application-level injected error for the PostgreSQL exchange.

## Assertions

Require exactly one targeted COMMIT attempt (zero for cancellation during
the batch INSERT) and the expected server commit count. The independent
intent and complete selected receipt files survive every interruption.
Both disconnection cases return Unknown, never a confirmed rollback.
Cancellation returns no acknowledgement. All five cases fault the health
gate; no fallback single-boundary writer is invoked. Durable inspection
verifies the original claim, exact current journal and complete selected
batch/head/boundary, or the exact original unchanged publication state.
Inspect twice, refuse wrong selection, refuse locked evidence, then
requalify after releasing the lock. Deliberately corrupt or partially
insert batch records and require unresolved errors. Recheck relay counts
after read-only inspection to detect another targeted write attempt.
The original ordinary and diagnostic publication cases remain covered.

These results qualify the stated protocol interruption points, not every
possible network, cancellation or crash interleaving. They do not
establish authenticated upstream evidence, real-exchange execution,
runtime state restoration, repeated startup authority or a guarantee
against privileged external database modification. No production behavior,
startup claims or runtime authorization are changed.

## Next

Independently review the actual publication and inspection transaction
lock ordering and managed final-stop cancellation/stop invariants. Extend
qualification of competing claim/head/journal/batch lockers and recovery
against unavailable or conflicting evidence as required by that review.
Retain one-time startup claims and all runtime restoration, source and
production authority gates.
