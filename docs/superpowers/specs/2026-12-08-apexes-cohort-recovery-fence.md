# Durable gated shadow-cohort handoff (#274)

The single-process supervisor already writes a starting state before
opening its child execution gate. A cohort previously recorded that
identity only after the supervisor returned a running result. Controller
loss after gate release but before the cohort write could leave a live
shadow workload omitted from subsequent cohort stop operations.

## Exact durable handoff

The cohort holds its existing cohort lock. Each fresh workload starts
under the corresponding supervisor lock, against the exact initially
selected policy and an unused supervisor state. The supervisor forks a
child behind its existing one-byte execution gate. Before that gate can
open, it durably persists the starting supervisor state, then invokes
the cohort handoff callback with a copy of the exact starting identity.
The cohort checks the assigned release, first fence, PID, start token
and group, and durably replaces its receipt. Its started flag now means
a selected prepared process has been recorded; in a starting receipt
this does not establish that the artifact has executed.

After handoff, the supervisor rechecks the policy before writing the
gate byte. A refusal or persistence error never releases the gate. A
returned running state must match the previously retained selection.
No subsequent discovery of a replacement process can substitute for
that selection. No new credential or order execution path is added.

## Interrupted controller and stop evidence

A controller that disappears before gate release closes the pipe; the
gated child cannot execute the artifact. If the exact process was
retained, stop can reconcile its absence without sending a signal,
but only under the supervisor lock with the same selected fence and
identity and a verified empty group. If the recorded matching leader
is alive, the ordinary fenced group stop path applies.

A crash before durable handoff or a legacy incomplete cohort receipt
may expose a supervisor state for an entry without a retained selected
identity. Stop now checks inactive and unrecorded entries as well as
started entries. It refuses to adopt or signal an unrecorded child or
replacement. It preserves a partial-stop receipt and explicit errors
instead of claiming success; independent reconciliation is required.
An entry that has never launched and has no state directory is not
materialized merely to stop it. A previously stopped receipt is
rechecked on repeated stop; it cannot conceal a successor.

A missing or mismatched selected state, occupied group without matching
leader, changed fence or incomplete cleanup is not a successful stop.
Startup exception handling likewise retains the selected state if
the process group has not been verified absent. No unselected stale
leader is signalled. The original failure is still reported. An
explicit independently reviewed local recovery remains necessary for
unrecorded or ambiguous state; this does not auto-adopt any process.

These local controls do not constitute a distributed lease or proof
against arbitrary filesystem mutation, PID/group reuse or power loss
beyond existing durable file and gate semantics. An interrupted stop
may be retried only using the retained exact selection. Shadow workloads
remain order-disabled; real live canary routing, position reconciliation
and production rollback qualification remain outstanding.

## Verification

The regression suite checks durable supervisor/cohort identity at every
actual gate release, controller exits before handoff, after handoff and
after execution, failed receipt write, changed policy before release,
stopped-receipt replacement, legacy unrecorded process, missing inactive
directory, occupied group without a matching leader and failed startup
cleanup. Tests exercise disposable shadow processes and actual receipt
files; they do not start a live engine or contact an exchange.
