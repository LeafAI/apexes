# 1.4.1 — Explicit bounded Alpaca IEX reconnect observation

Part of #236. The ordinary provider continues to emit a terminal stream
failure once and then EOF. Neither that API nor the original single-window
observation automatically reconnects. An explicit offline-qualification
collector can now attempt a bounded fresh admission after a transient
post-admission failure, preserving separate normalized observation epochs.

## Invocation

The existing command accepts one new mutually exclusive mode:

```sh
alpaca-observe 30 1000 NASDAQ:AAPL,NYSE:IBM --reconnect-epochs 3
```

The operator must supply the existing explicit credential environment
variables. The production endpoint remains fixed. The campaign limits are
validated before credentials are read; no URL or credential is recorded.
An ordinary single-window invocation and --startup-trace retain their
existing report and exit semantics.

Two to four epochs are allowed. The requested duration and trade count
are per epoch, but their products with the epoch limit must not exceed
600 seconds and 10,000 trades respectively. Each fresh admission uses
the existing maximum three connection attempts, each bounded by eight
seconds, and the existing two/four-second startup retry delays. There
is a fixed two-second delay between eligible epochs, and no delay after
termination. At four epochs the configured admission-attempt budget is
twelve connections. These bounds exclude local scheduler delays and do
not establish a hard real-time completion guarantee. The full encoded
report is bounded to eight MiB, including its final LF, before any stdout
write. Invalid configuration or failed encoding emits no report.

## Continuation policy

A fresh admission is attempted only after an admitted observation ends
with Transport, Timeout or Disconnected. Its predecessor is dropped
before the delay, releasing the provider's connection permit. The same
provider and scope are used; no concurrent subscriptions, background
tasks, gap filling, deduplication or merging of epochs are introduced.
Another caller may acquire the provider between epochs; a Busy refusal
terminates the campaign. Cancellation can leave a partial unreported
experiment and does not schedule another admission.

Every admission refusal terminates the campaign, even when the existing
startup retry budget exhausted a transient failure. A normal duration
or count bound ends the campaign without forcing a disconnect. Protocol,
scope, authentication, entitlement, limit, slow-client, correction and
other nonretryable failures (including unexpected EOF) terminate without
another epoch. In particular no rate-limit bypass or automatic retry
after a rate-limit refusal is introduced.

## Evidence and exit status

The separate schema-v1 reconnect report contains every completed epoch's
ordinary observation report and startup trace from the very same admission.
It retains campaign-relative monotonic start/end offsets, the selected
next delay, epoch ordinal, terminal reason and number of fresh admitted
epochs after transient stream failure. Trade ordinals restart within each
epoch; duplicate IDs remain as recorded. Observed readmission is not proof
that a previous transport was restored or that no events were lost.

A zero exit status requires at least one successful fresh admission
and a final normally bounded window with all selected symbols observed.
An ordinary first window with no failure is a negative reconnect
experiment, not a failed single-window subscription. Refusals, exhausted
epochs and incomplete final symbol coverage also return a nonzero exit
status while preserving the completed report. No source completeness,
continuity, independent provenance or deployment claim is made.

## Verification

```sh
cargo test --locked -p apexes-market-data-usequity
```

Regression coverage includes aggregate bounds, normal first-window
termination, three transient classes, retry exhaustion, all terminal
refusals, incomplete final symbol coverage, cancellation, actual
loopback re-admission and CLI pre-credential validation. The loopback
server checks real auth/subscription frames and distinct startup traces
without any external service call. This is not a live Alpaca/IEX
qualification; authorized real data and independent evidence remain
necessary before closing #236.
