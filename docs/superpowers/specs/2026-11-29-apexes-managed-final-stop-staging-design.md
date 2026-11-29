# F04.05 — Managed final-stop rollback staging

## Contract

PR #219 qualified the rollback-only OMS transaction against the actual
owner-bound checkpoint tables, using separately constructed test
observation attachments. This slice exercises the same transaction
at the actual managed loop's final completed observation, without
enabling a commit branch.

The opt-in library runner accepts a fresh PeriodicCapture and
FinalStopStaging output with a caller-supplied existing private
directory. Ordinary runners retain their existing behavior. The
unified loop invokes the diagnostic only after dropping the
supplemental stream, quiescing its detached work and constructing the
actual final strategy envelope and canonical observation/ledger/risk
capture. The final candidate uses those exact bytes, not a second
strategy checkpoint invocation or reconstructed snapshot. Refuse a
known invalid periodic callback prefix or unavailable managed execution
inspection. The live diagnostic also requires that the explicit stop
oneshot actually delivered a value; a closed sender or control-only
stop is not proof of this contract.

Retain successful earlier periodic candidates strictly preceding the
final cursor. A same-cursor periodic attempt is not a second boundary;
the actual final capture replaces it for this diagnostic chain. Earlier
refusals remain visible in the original PeriodicCapture output.
Require at least one earlier successful candidate. Derive each
selected digest from the actual in-memory candidate before writing,
retain it separately in the output, write a create-new canonical
receipt and reopen using that selected digest. The final candidate
gets its own file. Retain at most 32 MiB aggregate framed receipt
bytes and the existing candidate/row/attempt limits. No overwriting or
automatic deletion. A failure can leave already written evidence
files; the outcome remains a refusal. These digests are independent
of the reopened files, not independent upstream provenance or proof
of collection time, and are not persisted automatically during the
running loop.

Compare the entire selected receipt chain, then acquire the same
manager and requalify the final acknowledged execution prefix under
the actual rollback-only OMS transaction. Preserve its claim/head
and journal lock ordering, exact attachment and manifest checks,
transaction-local member table, real final head and terminal boundary
staging, forced deferred constraints and mandatory rollback.
Outstanding orders, incomplete delivery/notification/terminal
acknowledgements, health faults or stale journal evidence refuse
through the existing manager preflight. Staging outcome is separate
from ordinary terminal publication; the diagnostic cannot change the
bytes passed to the publisher, and neither success nor refusal
authorizes recovery. The ordinary publisher retains its existing
independent preflight, transaction and failure gate. No intermediate
head, persistent batch member table, startup claim or restoration
authority is added.

## Qualification

Extend the actual managed two-fill fixture with registered and
separate local risk monitors, earlier periodic receipts and exact
final bytes. Verify reopened actual strategy, execution row evidence,
ledger, observation, opening/closing risk and callback prefix
continuity. The successful diagnostic's final capture bytes equal
the acknowledged terminal capture, including the final capture time;
the committed envelope and attachment digests agree. Exercise a
deferred trigger that refuses both diagnostic staging and ordinary
publication, then a separate trigger that allows staging but refuses
ordinary terminal commit: no fallback publication; original claim/head
unchanged and existing health gate engaged. Durable evidence survives.
Refuse a file collision without overwriting the file or preventing
ordinary terminal publication. Require actual explicit stop delivery
and an earlier distinct boundary; refuse a dropped stop sender and a
chain with only the final cursor while leaving ordinary publication
unchanged. The actual working-order stop refuses final execution
inspection and terminal publication. Existing manager-level pending
callback and rollback/lock/corruption tests remain required.

## Limits and next

This is an opt-in stop diagnostic for controlled databases, including
trusted transactional triggers only. Receipt file I/O is synchronous
at stop, not during ordinary trading; it is not a bounded-latency live
publication path. No callback is re-executed to produce the final
attachment. The stop signal and captured evidence do not authenticate
exchange or market sources. Successful rollback staging cannot prove a
future write will succeed, cannot undo external trigger side effects,
and cannot release the original one-time recovery claim. A successful
diagnostic followed by a failed commit is deliberately not an
acknowledgement.

Next design and qualify bounded persistent acknowledgement storage and
exact restart-safe inspection of the entire ordered batch. First
exercise the actual schema and attachment/member verification without
granting a production commit branch or selecting intermediate heads.
Require independent selected manifest, exact final head and terminal
boundary, original claim/owner, complete member set and attachments,
conflict/duplicate/corruption refusal, and rollback and disconnect
isolation; preserve existing single-boundary recovery behavior. Only
then design the opt-in production atomic commit and ambiguous-commit
recovery protocol.

Rust 1.99.0 locked: 366 risk/OMS/EMS/live-trading tests passed with
disposable PostgreSQL and 632 backtest/strategy tests passed; zero
failures, two ClickHouse-dependent tests ignored. Strict workspace
Clippy, formatting and diff checks passed. Full workspace build/test,
independent review, hosted CI and real exchange/source qualification
remain outstanding.
