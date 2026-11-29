# F04.05 — Rollback-only multi-boundary staging

## Scope

PR #218 qualified a bounded independently selected chain in a read-only
proposal and isolated PostgreSQL model. This slice integrates explicit
diagnostic staging against the actual owner-bound OMS checkpoint
transaction. It does not expose a commit branch, persistent acknowledgement
schema, automatic running-loop call, repeatable startup or recovery permit.
The final candidate remains caller-selected evidence; the managed final-stop
capture is not yet integrated.

The live wrapper qualifies exact historical observation, ledger, fill, fee,
risk and callback-prefix extension before passing borrowed member evidence
to OMS. OMS independently reconstructs the version-1 framed receipt header,
candidate commitment and batch manifest; validates canonical strategy
envelope, original predecessor and increasing cursor, exact attachment
bytes/hash, row identity/hash extension, common scope/owner and watermark
metadata. This deliberately duplicates the existing digest/framing contract
as an independent verifier across the crate boundary; changes to the wire
format must be versioned and qualified on both sides. The OMS diagnostic
alone does not decode canonical observations or prove live callback/source
provenance; use the live wrapper for the complete evidence comparison.

Require 2..17 total members and at most 32 MiB combined framed attachments.
The manager uses its existing conservative periodic preflight and
process-local acknowledged fill/terminal progress. The original stop writer
and existing inspection semantics remain unchanged.

## Transaction

Acquire the dedicated bound inventory connection, begin a transaction,
set local 250 ms lock timeout and 5 s statement timeout, require absent
terminal boundary, lock the exact original claim NOWAIT, validate and lock
owner/head via existing checkpoint helpers, then lock and hash the actual
journal using the existing witness. Compare the complete final execution
prefix, including all row commitments and owner fingerprint, against the
selected final member. The row-extension check means all earlier exact
terminal rows must be contained in this final witness.

Create a transaction-local temporary member table (ON COMMIT DROP, with
explicit pg_temp references). Stage the bounded ordered member metadata,
batch digest and exact framed attachments. Stage only the final head and
terminal boundary using the real checkpoint head helper and coherent
boundary table. Force deferred constraints immediately, verify the staged
terminal boundary using the existing locked verification path, compare
exact envelope/capture and every ordered staged member byte, and recheck
the unchanged original claim. Explicitly roll back on success and failure;
return only a diagnostic result. No commit function is called and the
temporary member table is not a durable schema or recovery lookup.

Use this diagnostic in controlled databases with trusted transactional
triggers only, not as a normal live-loop operation. SQL rollback does not
undo arbitrary external or nontransactional effects of triggers. Per-lock
and per-statement timeouts are not a bound on the entire multi-step
operation. A dropped database connection or cancellation still requires
connection/transaction recovery; the existing one-time startup claim is
not released. A successful diagnostic is not authority to commit in a
later transaction. No runtime de-risking or restoration is enabled.

## Qualification

The manager-level integration fixture uses real durable order/fill
callbacks, but independently constructed observation attachments rather
than actual final live-loop capture. Exercise the actual locked staging
twice, proving the original owner, claim, head receipt and envelope hash,
zero committed terminal boundaries and healthy gate survive. The temporary
table cannot persist across successful rollback (the next plain CREATE
must succeed). Challenge independent OMS batch digest and exact framing
with a rehashed modified attachment; challenge a structurally valid resealed
but false final row with fresh locked qualification. Refuse actual competing
claim and head row locks and exclusive journal table lock. Inject a
transactional trigger altering the actual staged boundary capture and a
deferred constraint trigger on the actual boundary. Verify refusals and
rollback without faulting the diagnostic gate; remove the corrupting trigger
and repeat exact successful staging. The existing terminal writer still
faults the gate on deferred commit failure and leaves the original claim/head
unchanged. Offline receipt comparison remains possible but fresh
qualification refuses after the gate faults.

Rust 1.99.0 locked: 365 risk/OMS/EMS/live-trading tests passed with
disposable PostgreSQL, and 632 backtest/strategy tests passed; zero
failures, two ClickHouse-dependent tests ignored. Strict workspace
Clippy, formatting and diff checks passed. Full workspace build/test,
independent review, hosted CI and real exchange/source qualification
remain outstanding.

## Next

Qualify actual managed final-stop capture and callback quiescence before
terminal publication, including independent durable periodic/final receipts,
exact actual strategy/ledger/risk/observation attachment and manager
preflight, and rollback-only staging from the quiescent loop. Refuse
pending or unsupported callback states, wrong final evidence, and stale or
incomplete stop. Preserve ordinary stop publication and the original
one-time claim. A future persistent acknowledgement schema, full write
transaction, idempotent commit-recovery protocol, and independent upstream
source qualification remain outstanding.
