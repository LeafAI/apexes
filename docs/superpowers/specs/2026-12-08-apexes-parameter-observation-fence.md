# Strategy parameter observation fence (#242)

The legacy operator protocol carries a parameter name and decimal value,
without an operation identifier or a correlated application receipt.
Previously, an outstanding edit could be overwritten by another click,
and a duplicate or regressing snapshot could clear an outstanding
request merely because it contained the requested value.

## Local observation admission

Strategy tuning requires the current connection's operator role and a
fresh admitted snapshot. The source timestamp and monotonic local
receipt must each be at most ten seconds old. An exact duplicate of
the parameter projection does not renew the receipt; a future, stale,
regressing or conflicting equal-timestamp projection invalidates tuning
until a strictly newer valid observation arrives. These fixed tuning
bounds are independent of configurable monitoring display thresholds.

A changed session identity or transport clears local edits and pending
requests. A changed actor or role invalidates the observation and marks
outstanding requests uncertain. Drafts survive only while the observed
parameter value remains unchanged; another caller's edit or parameter
removal discards that draft. No parameter command is sent for a missing
parameter, unchanged value, stale observation or unresolved same-name
request. The direct action and the text editor use the same gate.
Emergency halt and other existing command policies are unchanged.

## Pending observation and uncertainty

Each parameter has at most one unresolved local request; different
parameters may be independently outstanding. A strictly newer admitted
snapshot containing the exact requested value resolves observation
waiting. This does not establish which caller caused that value, or
prove that a command was applied to an order. No wire field, automatic
retry, server-side compare-and-set, or new trading authority is added.

After ten seconds without observation, an uncorrelated engine error,
parameter removal or an invalid source projection, the UI describes
the outcome as uncertain. The operator can explicitly review a fresh
observation newer than the request's baseline and discard the pending
local record. This is acknowledgement of uncertainty, not cancellation,
rollback or proof of failure. A new explicit edit is then required.
A removed parameter is not editable.

Local queue refusal is distinguishable from a transport failure after
enqueue: the refused command and any unsent remainder of the frame
restore their exact drafts; previously queued requests remain pending.
A stale or dropped transport is still never replayed on a new socket.

These are local observation and interaction guards. A concurrent
operator can change a value after the snapshot; the engine retains
authority and the existing wire protocol provides no causal command
acknowledgement. The policy does not assert readiness, safe order
behavior, exchange acceptance or real testnet qualification.

## Verification

Deterministic timeline tests cover duplicate receipt age, source
regression/future/staleness, per-parameter single flight, exact
observation matching, timeout and explicit review, error ambiguity,
removed parameters, role/session/transport change and draft admission.
Actual bounded-channel tests exercise full/closed queues. Headless
operator controls verify Set is disabled during outstanding requests
and stale observations while HALT TRADING remains available. Full
hosted CI and authorized live SetParam/order behavior remain required.
