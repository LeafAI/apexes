# Fresh-session Drift notification timers (F04.02, #252)

The existing opt-in native strategy timer scheduler now supports trusted
Drift scripts. A timer is a notification and not a market event, price,
fill or execution callback. A script may update its internal state on a
notification and use that state in a later ordinary market decision.

## Explicit contract

Scripts without the reserved top-level integer `apexes_timer_capacity`
retain their previous behavior. A script that opts in must select a
capacity of 1 through 1024 and supply synchronous functions
`on_timer_start(ctx)` and `on_timer(observation, ctx)`.
The optional `on_timer_market(event, ctx)` runs after the ordinary
market decision and before the decision's order intents are submitted.
Direct asynchronous callbacks are refused for timer-enabled scripts.

Example:

    let apexes_timer_capacity = 2;
    let elapsed = false;

    function on_timer_start(ctx) {
        return [{name: "wake", after_ms: 1000}];
    }

    function on_timer(observation, ctx) {
        if (observation.name == "wake") {
            elapsed = true;
        }
        return [];
    }

    function on_timer_market(event, ctx) {
        return [];
    }

    function on_market_event(event, ctx) {
        // Ordinary strategy decisions are still separate.
        return [];
    }

Each timer hook must return an array of exact operation objects or an
empty array. No orders or other operation shapes are admitted.

- `{name: "wake", after_ms: 1000}` registers a new one-shot timer.
- `{name: "wake", cancel: true}` cancels a still-pending named timer.

Names are 1–64 ASCII letters, digits, underscores, hyphens or dots.
A delay is a positive integer in milliseconds, at most seven days.
A batch is limited to 1024 operations and cannot repeat a name.
An existing pending name cannot be implicitly replaced; cancel first
in a different callback or register a different name. A fired name
can be registered again in its own callback and receives a new ID.
Unknown, cancelled or already-due siblings cannot be cancelled.

The runner supplies the logical observation watermark. Delays are
relative to that watermark, not the originally scheduled deadline,
wall-clock calls from the script, or an invented market event. The
context includes `now` (UTC RFC3339 with nanoseconds), `capacity`,
and `pending` (exact pending names, decimal-string IDs and UTC
deadlines, ordered by deadline and registration ID). The timer
observation includes `name`, `id`, `scheduled_at` and
`observed_at`. All entries due at a watermark are removed before
the first callback; none appear in the pending context. A due
sibling retains its identity until its callback is delivered.

The returned operation batch is validated and applied to a bounded
candidate schedule before publishing it. A failure leaves pending
schedule changes and allocated-ID watermark unchanged. A callback
failure or invalid operation poisons the strategy instance; future
market decisions and outcome notifications are suppressed. Arbitrary
interpreter global side effects are not rolled back, so discard the
failed instance. The runner receives the timer error and refuses the
session. This is not a sandbox for untrusted Drift code.

## Scope and limitations

This contract is for fresh, uncheckpointed strategy instances and the
existing explicit consumer-time timer paths. It does not enable
historical event-clock replay, controlled or managed recovery paths
that already reject timers, or the dedicated USD-M Futures demo
runner. Scoped V1/V2 checkpoint constructors reject timer opt-in:
the session-local name mapping is not checkpointed, so a schedule
snapshot alone is not sufficient recovery authority. The ordinary
legacy scripts, strategy checkpoint formats and Futures demo
admission rules are unchanged.

No real exchange access, durable managed restart, historical storage
capture or authenticated venue qualification is claimed. Timer hooks
receive the bounded timer context (and the real event for the
market hook), not a wallet or execution interface. The trusted script
can still run arbitrary supported interpreter operations; the
direct callback restrictions do not constitute a general async-code
sandbox.

## Verification

The Drift strategy integration suite tests real interpreter callbacks,
same-watermark due ordering, late wakes and successor scheduling,
named cancellation and market registration, exact atomic refusal
of partial operation batches and ID allocation, due-sibling refusal,
duplicate callbacks, poisoning, independent fresh initialization,
legacy compatibility, and refusal by checkpoint and dedicated demo
constructors. A real timer callback updates script state and changes
only the next real market decision. The existing 51 Drift regressions
are unchanged. Targeted local compilation and Clippy use compatible
cached dependencies; hosted full workspace CI is required.

The [actual shared-runner qualification](2026-12-08-apexes-drift-timer-session-qualification.md)
exercises this contract through the real consumer-time unified loop,
including quiet-market wakeups, market-driven timer changes, explicit
stop, pending capture and exact fresh-interpreter replay.
