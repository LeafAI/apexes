# Fresh-only native monitoring wall with scoped coverage (#271)

The native operator wall displays current metrics from a common frame
clock, not historical values dressed as current metrics. A sample
requires a fresh console heartbeat, fresh console snapshot, successful
fresh scrape, and a nonfuture monotonic receipt time. A stale,
degraded, unauthorized or future-dated sample retains its status and
age when meaningful, but its numeric metrics are unavailable. Known
zero and unavailable are distinct. No engine command or readiness
decision is made by this projection.

The wall groups observations by the exact reported mode/network
environment. It refuses unknown environment or identity and excludes
all occurrences of a repeated reported engine identity, including
repetitions in distinct environments. An unidentified stale row might
represent the same engine as another row: the result is an observed
subtotal, not a proof of unique physical processes or independent
coverage of the deployment. Scope strings are console-reported
metadata, not a cryptographic endpoint binding.

Each metric has its own coverage denominator (contributors / scoped
tabs). Only finite nonnegative values contribute; percentages must be
at most 100. Unavailable values are not zero and overflow refuses a
numeric subtotal. Orders/s and fills/s are sums of the available
per-session observations, not synchronized total rates. The worst
observed individual-session p95 and error percentages are explicitly
not pooled quantiles or aggregate error rates. Independent summary
counts preserve exclusions for unknown scope, duplicate identity and
unavailable observations. A collapsed section exposes the breakdown
without overwhelming the normal card layout.

The wall orders tabs by stable display ID and limits card rendering to
12 per page. All-session, needs-attention and no-flagged-condition
filters are local view state; all selected tabs still contribute to
the independent summary. Filter changes reset the page and disappearing
tabs clamp the current page. Needs-attention is a display predicate
covering observation exclusions, known or unknown halted/block state,
operator alerts and observed idle, kill-switch or user-stream conditions.
"No flagged condition" does not mean engine readiness or authorization.
No acknowledgement, trading, tuning or supervision command is added.

Pure projection tests cover independent scopes and metric coverage,
duplicate and unknown identity, causal expiry, nonfinite/invalid
values, overflow, filter and paging behavior. Headless UI tests
exercise stale-value exclusion, independent fleet counts and bounded
card pages. Full hosted CI and physical multi-display review remain
separate from the targeted tests. No live telemetry endpoint is used.
