# Hard-deadline selected fleet observation sweeps (#265)

The selected-session collector previously used concurrent threads and a
two-second urllib socket timeout. A timeout per socket operation does not
bound a name resolution stall or a peer that slowly sends headers. The
thread-pool join could delay every other selected session and the incident
recorder indefinitely. The production collector now isolates each fetch in
a short-lived local worker process.

## All-worker preflight barrier

The parent still admits the exact selected configuration and all distinct
bearer credentials before launching any workers. It launches at most 16
isolated Python interpreters, without a shell. Credentials are sent through
private anonymous stdin pipes, not command-line arguments or inherited
environment variables. The child inherits only locale, timezone and
system TLS trust override variables. The inherited environment cannot
inject Python modules or enable TLS key logging. Each child admits the
same exact selection and its own token; pinned explicit client certificate,
private key and CA bytes are admitted into its own SSL context before
reporting readiness. No remote fetch occurs until the parent has received
one canonical readiness frame from every selected worker. Failure or
timeout of any preflight refuses the whole sweep; a ready sibling does not
receive GO.

## Bounded concurrent network observation

A five-second monotonic preparation budget covers the worker launch
and ready-frame exchange. After readiness, the parent releases all workers
with GO and applies one shared three-second monotonic network/result
deadline, not a separate three-second wait per endpoint. The worker
retains the existing two-second socket timeout, no-proxy, no-redirect,
content-type/cache, size and freshness rules. The parent uses nonblocking
pipe multiplexing and bounded frames (64 KiB) rather than blocking on a
child or reading unbounded output. A terminal observation frame must be
canonical, complete, followed by EOF and successful worker exit. The
parent revalidates the exact selected identity, financial projection and
freshness independently. A malformed, timed-out or failed result is
unavailable, not zero or a reused historical value.

The parent signals all incomplete workers before reaping them, closes
their pipe handles and collects process exit. The hard network deadline
does not multiply by worker count. Normal process startup and operating
system kill/reap scheduling still have overhead; this is not a real-time
OS guarantee for an uninterruptible kernel operation. A completed healthy
peer is retained even when a different worker is timed out, subject to
the existing five-second freshness admission at sweep completion.

## Compatibility and boundaries

The existing configuration, rollup, receipt schema and exit-code
semantics remain unchanged. A partial observation sweep exits 2;
a preflight refusal exits 1 and emits no receipt. The incident recorder
and receipt archive use the same production collector without a new
configuration switch. Explicitly injected in-process fixture loaders
keep their existing interface and are not claimed to have hard deadlines.
This change adds no network endpoint, trading action, alert suppression,
credential authority or production qualification. Physical multi-host
incident-response qualification remains open.

Verification includes real loopback slow-header and healthy-peer requests,
CLI partial receipts, all-worker preflight refusal and timeouts, malformed
or oversized pipe messages, failed process exit, process reaping and
credential isolation. Existing HTTP, mutual TLS, incident history,
acknowledgement, archive and delivery regressions remain applicable.
