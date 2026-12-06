# F04.05 — Opt-in detached periodic coherent candidates

## Motivation

The actual reference-source acquisition gate remains blocked (PR #213).
The unified loop previously captured the completed observation prefix
only at stop, after supplemental fill quiescence. Periodic inspection
must not accidentally turn the single-use restoration into a repeatable
startup or make the most recent local strategy state authoritative.

## Contract

Add an explicit library-only live runner entry point
`run_live_trading_with_periodic_candidates_on_stop`, using the same
unified loop and stop publication path. A caller supplies fresh
`PeriodicCapture::new(every, limit)` output and an explicit restored
startup. Every is a positive completed-market ordinal interval relative
to the original predecessor, not wall time. Attempts are limited to
1–16, including refusals, and retained strategy envelope plus canonical
observation bytes are bounded to 32 MiB total. The existing complete
observation capture limits still apply; the periodic path does not
truncate the original stop capture. Legacy callers do not opt in.

After synchronous market callbacks, ledger/equity processing and
recording the completed observation/fill prefix, and before control
command drain, a due attempt clones the bounded current capture. It
inspects the current ledger and registered and local risk states,
configured margin tiers, actual opening risk and a closing inspection
timestamp. Serialize the strategy envelope and bounded observation
capture. Refuse invalid cursor/latency modes, known incomplete
supplemental callback delivery, failed snapshot encoding or capacity.
Retain typed refusal or detached candidate at that ordinal; no retry
at unrelated ordinals or implicit stopping. Successful candidate
requires independently inspected durable fill count matching the
applied observation prefixes.

The new optional executor inspection defaults to refusal. The managed
OMS adapter uses try-lock and a 250 ms asynchronous inspection deadline.
The manager checks its actual original claimed predecessor, healthy
running gate, direct Spot scope, no working orders, reservations or
delivery faults, no recovered prefix and no pending fill/notification/
terminal acknowledgements. Stale reservation entries for nonworking
orders are not pruned; the durable witness independently refuses
unresolved/working orders. The store checks the original one-time claim,
head and absence of a published boundary in a transaction, then uses
the existing locked journal witness to verify exact durable execution
progress and journal digest. Roll back on success as well as failure;
no head/boundary write, claim consumption, health fault or repair occurs.
Busy lease, timeout or unavailable evidence refuses the attempt.

Return a distinct `PeriodicCandidate` with original predecessor,
cursor, strategy envelope, canonical observation bytes and
`PeriodicExecutionPrefix` (run scope, intent/fill/terminal progress,
counts, journal digest). This is not a `CoherentCheckpointReceipt`,
and no candidate is published to the checkpoint tables. Candidates
remain accessible in the caller's output even if terminal publication
fails, for inspection only. Snapshot encoding and locked journal
inspection add bounded work to an opted-in loop; actual live latency
and sustained-load impact remain unqualified. The existing stop-only
quiescence, durable atomic publication and one-time claim stay unchanged.

## Verification cases

Managed no-order runs over four fresh observations exercise
two-observation cadence and bounded three-attempt cadence. Inject
failure of the first strategy candidate encoding, verify later
candidates and terminal publication remain valid. Decode each
candidate's exact observation prefix and envelope; compare original
predecessor and run scope; verify the final committed boundary and
single startup claim. A focused cadence test exercises invalid options,
ordinal-relative due points and refused attempts consuming the bound.

Extend the managed interrupted-fill/terminal fixture to inspect
the unpolled durable fill and each pending ledger/fill notification/
terminal callback state, refusing candidates without faulting the
gate. After all acknowledgements, inspect the completed prefix twice
and compare its journal digest and callback watermarks to the later
single terminal publication. Exchange/market transports are mocked;
PostgreSQL is real. This does not establish actual continuous live
market-source provenance or in-loop candidate coverage of continued
executed fills; the successful executed-prefix case is manager-level.

## Local verification

Rust 1.99.0 locked: 363 risk/OMS/EMS/live-trading tests passed with
disposable PostgreSQL, zero failures or ignored; 631 backtest/strategy
tests passed, zero failures, two ClickHouse-dependent tests ignored.
Strict workspace Clippy, formatting and diff checks passed. Full
workspace build/test, hosted CI, independent review and real-exchange
qualification remain outstanding.

## Limits and next

Detached in-memory snapshots are not durable intermediate boundaries,
not recovery receipts, not exchange attestations, and not authority
to restore actual risk/ledger state or submit/de-risk. No change to
startup claim restriction, runtime application, or authoritative
source acquisition. Next qualify managed continued execution across
periodic attempts and terminal publication, including filled callbacks,
working-order/lease refusal, earlier prefix extension and terminal
failure isolation. Establish what can actually be proved about older
journal snapshots when order rows evolve. Only then design atomic
multi-boundary acknowledgement, preserving all authority gates.

### Hosted recovery regression boundary

A bounded execution-prefix inspection may legitimately refuse on a busy
manager or database deadline, including at the final stop. A successful
terminal inspection with no earlier qualifying candidate is a separate
refusal. Deterministic classification tests check the exact precedence,
strictly earlier ordinals, unsuccessful attempts and explicit-stop gate.
The real database tests continue to require the exact capture failure
when injected, validate every retained successful candidate, and permit
only the documented execution-prefix refusal at the optional inspection.
The atomic test still requires no fallback, unchanged predecessor, no
boundary/batch/selection publication and an engaged health gate; the
non-atomic test still requires its ordinary coherent terminal boundary.
The production deadline and refusal semantics are unchanged.
