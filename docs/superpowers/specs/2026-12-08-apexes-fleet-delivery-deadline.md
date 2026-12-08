# Bounded fleet incident delivery attempts (#265)

The durable fleet incident outbox retains independently selected
observation changes before calling its HTTPS recipient. A socket
inactivity timeout alone does not bound DNS resolution or continuously
arriving partial response headers. A stalled delivery could otherwise
hold the outbox lock for an indefinite period.

## Delivery budget

Each default fleet delivery attempt runs in its own worker process.
The existing HTTPS verification and redirect refusal remain unchanged.
The parent starts one 15-second monotonic batch budget on the first
attempt. Each individual attempt gets at most five seconds and never
more than the remaining batch budget. Worker startup, bounded message
exchange, response admission and successful exit are included in the
attempt. The existing eight-event limit remains unchanged.

The worker uses the existing fleet observation IPC helpers. It validates
the request and exact canonical body, including the existing 32 KiB
row limit. Its result must be a single canonical acceptance frame
containing the matching event key and body digest. The parent also
requires EOF and successful exit within the deadline. It rejects
missing, malformed, oversized, additional or mismatched responses.
Unfinished workers are terminated and reaped before returning.

Only the parent updates the durable outbox. Its complete selected
inventory is committed before the first worker starts. If an attempt
fails or expires, that exact event remains pending and later events
are not attempted. Previously committed acceptances remain intact.
A new explicit invocation retries the same immutable body and key.
A recipient may have received the event before the timeout; the
receiver must deduplicate the key. A timeout does not prove failure
at the recipient. No new automatic retry or downstream confirmation
is introduced.

## Scope and operational limits

The selected configuration, history scope, durable schema and receipt
format remain unchanged. Preview does not launch a worker. Successful
local HTTP acceptance still does not establish that a downstream
notification was delivered or that an incident recovered.

The budget governs the network attempt, not the entire invocation.
History verification, lock admission, SQLite operations and operating
system process cleanup are separate. An uninterruptible kernel operation
or host failure is outside the deadline guarantee. Multi-host incident
response qualification remains separate from these local checks.

## Verification matrix

| Boundary | Expected result |
| --- | --- |
| Correct canonical request | Exact body bytes preserved |
| Invalid or oversized request | Refused before sending |
| Incorrect event key or body digest | No acceptance |
| Nonzero worker exit | No acceptance |
| Missing or multiple terminal frames | No acceptance |
| Terminal frame followed by a stall | Timeout, event pending |
| Stalled worker input | Timeout and cleanup |
| Expired batch budget | No additional worker started |
| Slow HTTPS headers | Later pending events untouched |
| Retry after uncertain acceptance | Identical key and body |
| Invalid server trust | No acceptance |
| Previously accepted event | Not repeated |

Tests use actual child processes and an isolated localhost HTTPS
recipient. They exercise the production transport, including the
slow-header case that a socket inactivity timeout alone cannot bound.
Existing delivery, history, acknowledgement and archive regressions
remain part of the validation. The new worker tests run in hosted CI.

No real fleet recipient or live trading service is contacted by these
tests. The evidence is a bounded local delivery regression, not
production fleet qualification.
