# Connection-generation scoped monitoring-wall telemetry (#271)

The monitoring wall obtains engine status through the operator WebSocket
and telemetry through a separate HTTP poller. The independent poller
previously retained its counter baseline across a socket reconnect. If
the endpoint had switched engines, the next sample could be numerically
greater and pass ordinary counter-reset detection.

The launcher now starts a generation-aware metrics poller. No HTTP
scrape is initiated while the selected socket generation is zero. On
every generation transition it clears prior successes, errors, interval
baselines and the HTTP connection pool. A pending request or response
read is canceled when the generation changes. The first successful
sample in the new generation provides gauges, not interval rates or
histogram deltas. Later comparable samples within that generation use
the existing interval admission rules.

Each published result carries its original local generation. The
launcher independently admits it only when it matches the currently
rendered, connected transport generation. A change between processing
the console events and constructing the wall cannot relabel a retained
old result as new. Closed channels and disconnected transports are
unavailable. A new generation does not inherit an earlier authorization
failure. Missing samples remain absent rather than zero.

The standalone scrape API and its validation rules remain compatible.
This is a local transport fence, not cryptographic proof of server
identity or a guarantee that a proxy routes HTTP and WebSocket requests
to the same process. Existing identity, freshness and scope requirements
remain in effect; physical multi-display and live endpoint qualification
are separate.

Actual loopback HTTP regressions exercise disconnected waiting, higher
counters after reconnect, cancellation of in-flight headers and partial
bodies, discarded authorization errors, closed channels, and exact
display-generation admission. Operator view tests cover a transition
before the next UI pump. Existing metrics, console and wall regressions
remain applicable.
