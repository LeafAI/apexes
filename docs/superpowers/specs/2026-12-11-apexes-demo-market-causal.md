# USD-M demo causal market admission under dispatch backpressure (#1192)

The native owner polls the direct or loopback relay stream itself. The
same task can await an order dispatch between successive market polls.
Consequently the previous event-time-only timer could publish an already
buffered later event while an earlier socket message was ready but not
read. A short public-only timing sample showed mixed trade transaction
time and quote/mark publication time; the original stop is not proven
to be caused by this particular mechanism.

The gate retains the 250 ms exchange-time horizon and also requires
250 ms since each observation's actual monotonic ingress. The earliest
buffer key controls release, with stable ingress ties. Before any release,
a bounded immediate-ready drain polls the existing stream (no detached
task, reconnect or replay). A terminal stream or more than 256 consecutive
ready inputs is a continuity failure, not silent dropping. A full reorder
buffer remains an independent hard refusal. The release timer uses the
later of the two horizons and is bounded by existing feed coverage.

An observation behind the delivered watermark still stops the session;
its diagnostic reports the lag in milliseconds, separately from buffer
capacity, ingress burst and invariant errors. These are admission faults,
not automatic authority to restart, clear inventory, or submit another
order. Freshness, source identity, per-feed regression and duplicate
checks, session binding and observation expiry remain unchanged.

This is an incremental mitigation of caller backpressure, not a proof of
exchange-wide ordering or complete coverage. A socket message not yet
ready can still arrive behind the published watermark. Longer holds and
larger queues are intentionally not configured based on one brief sample.
The deterministic tests cover ready backlog, late observations, warmup,
bounded bursts and terminal streams. A public-only soak with the actual
native gate, dispatch-delay simulation and bounded metrics remains needed
before an authenticated rerun. No private endpoint or order is required
for that qualification.
