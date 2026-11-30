# F04.05 — Synchronized claim/head wait cycles

Extend the existing actual atomic batch transport regression. For both
original-unchanged and acknowledged outcomes, an independent PostgreSQL
transaction holds the checkpoint head. The production outcome inspector
locks the startup claim and waits for the head. A third connection observes
the inspector's blocking PID through PostgreSQL before the head owner
requests the startup claim. Observe both blocking edges before accepting
that the cycle occurred. No sleeps or synthetic lock-order model establish
the cycle.

Require the inspector to refuse, the competing transaction to acquire the
released claim and roll back, and an exact reinspection to return the
original independently selected outcome. The ten-second outer test bound
is a failure condition, not evidence of refusal. The existing production
lock timeout breaks the exercised cycle; no production code is changed.

Also cancel the actual read-only inspector only after an independent
connection observes its head-lock wait. Release the blocker, reuse the
same owner-bound store to re-establish the exact selected outcome, and
independently acquire the original claim FOR UPDATE NOWAIT to confirm
that no abandoned inspection transaction retains it. Exercise both
acknowledged and original-unchanged outcomes. No write retry or replacement
lease is introduced.

The same observed wait-cycle harness also drives the actual OMS atomic
publication API with valid independently retained members and a qualified
completed execution prefix. Require confirmed rollback, engaged health gate,
and NotAttempted on a second writer call after the process-local claim is
consumed. Reopen the owner-bound store and resolve only the unchanged
original state with the sole durable startup claim preserved. This is a
controlled OMS fixture, not an additional end-to-end managed runner test. The same fixture also drops the real writer future during an independently observed head-lock wait, checks the cancellation guard faults the gate, refuses a second write with NotAttempted, and verifies the exact original-unchanged outcome on a reopened store. This cancellation is distinct from the wire interruption tests at INSERT and COMMIT.

Targeted PostgreSQL integration test (five transport scenarios including
the two observed cycles), Rust 1.99.0 locked integration-target strict
Clippy, formatting and diff checks passed locally. Hosted CI and independent
review remain required. This is not a global deadlock proof: other
publication-side wait schedules and managed cancellation interleavings remain open.
Do not enable repeatable startup claims or runtime restoration.

The new OMS writer cycle test, existing fresh-execution regression and
transport regression all passed locally with the shared wait harness.

Both OMS writer tests and the existing atomic batch transport/contention regressions passed locally after sharing the cancellation harness.

## Managed final-stop database-wait cancellation

The actual managed final-stop fixture now uses a test-only batch INSERT
trigger that waits on a schema-scoped advisory lock held by an independent
transaction. This leaves startup and periodic capture unaffected. A separate
observer confirms the PostgreSQL advisory wait edge before the runner is
dropped. Release the blocker and require the retained selected intent and
receipts, faulted health gate, original head and sole durable startup claim,
empty batch/member/boundary state, and exact read-only unchanged resolution.
No production code or retry authority is introduced. All six atomic integration
tests passed locally, with strict targeted Clippy, format and diff checks.
