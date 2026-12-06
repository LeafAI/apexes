# Offline integrated orchestration qualification (#825)

The active loop, bounded wakeup selection, durable-update accounting,
shutdown, cancellation and release reporting run through a private static
adapter. The public entrypoint still accepts only the concrete owned demo
session, matching market feed and retained strategy, validates their
binding and fresh startup, and constructs the sole non-test adapter.
There is no public transport override, fixture receipt constructor,
network redirection, synthetic exchange credential or runtime test mode.
The owned adapter continues to process only sealed terminal receipts from
the real gateway and passes them to the existing lifecycle implementation.

The scripted test driver implements that private interface only under
`cfg(test)`. It exercises the same orchestration functions as production,
not a duplicate runner. The script asserts admission, one unresolved
intent, staged event ordering, exactly-once dispatch/cancel boundaries,
terminal durable evidence before notification, no callback while working,
no order during drain, and no release of armed ownership. It represents
external outcomes symbolically; it does not authenticate an exchange or
prove the real persistence/REST/private-stream transaction. The existing
component tests independently check actual plan, market, private pump,
position and receipt evidence logic.

The eleven scenarios cover:

- Order quota with partial fill, market suppression, terminal notification,
  and no second order after the quota is exhausted.
- Unknown POST acknowledgment followed by positive terminal evidence.
- Public stream failure with observe-only drain and terminal private event.
- Cancellation acknowledgment without terminal evidence; bounded timeout
  preserves the working order and unresolved marker.
- Already-settled lookup at cancellation, with no additional cancel or
  reconciliation attempt.
- Uncertain cancellation and successful authenticated-lookup outcome
  without retry (simulated at the adapter seam).
- Stop received during decision callback; abandon the latched intent and
  release only an unarmed session.
- Callback timeout prevents dispatch and strategy reuse.
- Failed terminal callback does not erase the receipt or replay the callback.
- Private stream loss retains ownership and refuses release.
- Market budget/no-intent path with a failed release, reported as failure.

Run `cargo test --locked -p apexes-engine futures_demo_run` on an installed
Rust toolchain. The scripted scenarios use Tokio paused time so timeout
paths neither sleep in real time nor connect to any venue. Exact compiled
CI evidence is required before merge. Separate authenticated demo
qualification with the reviewed account, pinned strategy, runtime database
and controlled execution authority remains necessary; a successful offline
run must never be described as authenticated exchange qualification.
