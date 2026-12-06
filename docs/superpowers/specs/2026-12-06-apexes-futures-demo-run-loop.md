# Bounded USD-M demo strategy execution orchestration (#825)

The isolated engine now has a run function consuming one fresh dispatch
session, its exact bound direct/relay market feed, and the retained strategy.
It does not provision, discover credentials, restart, adopt an armed owner,
select a Spot or production route, or add an operator CLI command. No demo
exchange actions are needed to run the offline tests of this increment.

## Active run

The caller chooses explicit bounded duration (at most one hour), order
attempt count (at most 100), market observation count (at most 100,000),
drain duration (at most 120 seconds), and drain policy. There is an additional
100,000-update private observation ceiling. An exhausted order budget waits
for the existing order's positive settlement, subject to all other bounds;
no subsequent order is dispatched. A closed stop channel is a stop, not a
permission to continue.

The biased select prefers shutdown, then the run deadline, then private
readiness, then public events. Only cancellation-safe waits participate.
The private pump retains one staged observation; a second readiness call
cannot consume another one and staging blocks quiet admission. Reconciliation
is processed outside the select and is fail-closed on cancellation. Public
market observations while the exact order remains unresolved are validated
but suppressed; no partial position state is passed to the script. The
actual callback/decision seam verifies quiet private ownership before and
after the callback. Slow durable work may cause public coverage to expire;
that is a stop, not permission to replay or infer missing data.

A returned intent is already latched by the lifecycle. The loop checks stop
and time again before dispatch; a strategy-specific monotonic decision
window of at most 15 seconds, also capped by the run deadline, is checked
before arming, through preflight, after preparation and immediately before
the one-shot POST. The gateway also checks the stop channel at these seams.
A signal arriving after the final pre-I/O guard cannot undo an in-flight
request. A refused/uncertain dispatch never retries; the prepared durable
identity remains unresolved if preparation already occurred. No automatic
compensating order or flattening is permitted. The gateway's own exact
contract, mark, risk, clock, private continuity and durable checks remain
mandatory.

## Drain and result

Once stopped, close public feed admission and irrevocably prohibit new
submissions. If the caller explicitly chose CancelOwnedOrder, reconcile the
known order and attempt at most one owned cancellation. ObserveOnly makes
no cancellation mutation. One additional authenticated pending-order lookup
and bounded private observation drain can establish terminal evidence, never
infer absence from a timeout or an acknowledgement. The drain budget limits
new waits and operations; an already-started, internally bounded gateway
transaction must finish rather than be canceled by a competing timer. At
most 1024 further staged updates are processed. A terminal receipt is
counted separately from successful strategy callback delivery. A callback
failure/timeout abandons the strategy and the loop may still reconcile
private durable evidence without replaying callbacks.

The report distinguishes requested stop, resource limits, market, gateway
and lifecycle failures, cancellation acknowledgement versus uncertainty,
terminal receipts versus notifications, local snapshot and drain outcome.
Only the actual successful never-armed read-only finish reports released
ownership. Armed ownership is retained even when locally quiet and flat;
this is not recovery qualification or a clean restart authorization. A
failed or interrupted run retains the original ownership marker as required.

Remaining: explicit operator launch/configuration and signal wiring, an
integrated offline session fixture and authenticated demo qualification.
No mainnet qualification, automatic recovery, or PLAN.md edits.
