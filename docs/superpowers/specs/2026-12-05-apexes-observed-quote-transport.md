# 1.2.1 — Bounded Eastmoney observation transport

Refs #231. This change applies only to the opt-in timestamped quote
fetcher and finite observation stream. Legacy quote fetching and the
legacy subscription interface retain their existing behavior.

## Request policy

The observed path uses a separate reusable HTTP client with redirects
and reqwest protocol retries disabled. The finite stream is the only
owner of the application's logical retry budget; redirects are refused
without following their Location. Only HTTP 200 is eligible for quote
parsing. Status 408/500/502/503/504 remains retryable; other statuses
terminate the stream with an explicit error. Builder/redirect failures
are fatal; timeout, connection and request transport failures remain
bounded retry candidates, including response-body read failures.
This is not a count of TCP retransmissions or upstream proxy activity.

The existing ten-second request deadline and 64 KiB body limit remain.
A declared oversized body is refused before consuming its payload;
streamed/chunked bodies are checked against the same byte bound. An
incomplete HTTP body is never parsed as an accepted observation.
Complete invalid UTF-8 or JSON and invalid quote data remain fatal.
No new market event is synthesized from a quote.

## Cancellation and cooldown

The caller-owned poller now records its next monotonic deadline with a
drop guard surrounding the awaited fetch. Whether the fetch succeeds,
fails, or its future is dropped, the next logical attempt cannot begin
until one configured interval after that boundary. Cancelling before
the poll starts does not consume an attempt. A dropped finite stream
cannot schedule more fetches; there are no detached tasks.

The cooldown is local to a poller and is not a cross-process rate
limiter. Dropping the client future does not establish that the remote
server stopped processing the original request. Existing freshness,
duplicate suppression, conflict detection, scope validation and finite
budget semantics remain in force.

## Tests

```sh
cargo test --locked -p apexes-market-data-ashare --test observed_transport
cargo test --locked -p apexes-market-data-ashare --test observed_quote
```

The loopback suite checks redirects, non-200 responses, the retryable
status set, completion-based cadence, retry reset on updates and
duplicates, terminal failures, exact duplicate exhaustion, source
age/conflict/regression refusal, cancelled polling, pull-driven
lifecycle and independent SSE/SZSE scopes. Raw HTTP fixtures exercise
truncation, exact chunked byte limits, declared and chunked overflow
and complete invalid encoding or JSON. Test responses are synthetic.

No live Eastmoney availability, venue identity beyond request scope,
actual market-data freshness, executable book, MarketEvent emission or
production reconnect behavior is established. Issue #231 stays in
progress.
