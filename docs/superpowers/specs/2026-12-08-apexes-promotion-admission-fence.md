# Promotion request admission and cancellation fencing (#264)

The promotion control service admits a single operation at a time. Its
previous handler-level semaphore was acquired after axum extracted JSON,
so multiple authenticated requests could hold incomplete body readers.
The semaphore also belonged to the HTTP waiter: dropping that waiter
during asynchronous evidence verification could release the permit even
while its blocking verification continued.

## Request boundary

The existing authentication middleware remains outside body processing.
After role and path authorization, all three handlers acquire an owned
single-operation permit without waiting. A concurrent authorized request
receives 503 before its body is polled. An unauthorized request remains
401 or 403, independent of service occupancy. Selection shares admission
with approval and activation. Only one authenticated body reader or
admitted backend operation can occupy the service at a time.

Approval and activation use the existing 4096-byte JSON body limit and
an absolute three-second Tokio deadline for extraction, including slow
partial uploads. An expired body returns 408. Invalid JSON, wrong content
type and oversize input retain the relevant extractor status but return
an empty no-store response rather than the extractor's payload details.
Invalid semantic inputs return 400. Timeout, rejection or cancellation
before complete valid extraction releases the permit without invoking
the journal backend.

## Admitted operation boundary

After complete authentication, body admission and request validation, the
backend task owns the permit through completion. Dropping its HTTP
waiter does not cancel verification or journal execution or release the
permit prematurely. A caller may disconnect after the operation was
admitted; it may still take effect. This is not an automatic retry or
a new operation identifier. A failed or missing response is not proof
that a journal mutation failed. Retry only with the same operation ID,
actor and evidence and reconcile the generation and durable decision
using the existing exact-operation semantics.

The task returns existing backend decisions; a join failure is unavailable,
not an applied decision. No new runtime or deployment authority is
introduced. The operation slot is deliberately retained if verification
or storage is still running; the existing database lock and statement
timeouts remain unchanged. This is an admission bound, not a guarantee
that every evidence dependency will terminate on time. Service/process
failure and independently qualified real deployment remain separate.

## Verification

Actual axum route tests cover the authorization-first busy response,
unpolled competing bodies, absolute deadline under partial chunks,
cancellation before admission, canceled admitted mutation and selection,
concurrent callers, malformed/oversized body redaction and backend
error/panic permit release. Existing digest binding, role separation
and journal-conflict tests remain unchanged. The targeted current
ingress module was compiled against compatible cached engine types and
dependencies, including strict Clippy. Full hosted CI is required before
merge. Live production promotion/rollback and position reconciliation
remain unqualified.
