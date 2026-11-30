# F04.05 checkpoint transaction qualification — review handoff

This is an implementation-side evidence index, not an independent review or
production recovery authorization. Baseline: PR #228 source plus the follow-up
branch `feature/f04-05-legacy-head-locks` through `d353105`. The authoritative
feature status remains in `docs/FEATURES.md`.

## Transaction contracts and evidence

All owner-bound checkpoint transactions explicitly begin READ COMMITTED.
Lock timeout is 250 ms and statement timeout is 5 s per statement, not a
whole-operation deadline. An actual database lock error is refusal, not proof
that an attempted commit rolled back. The existing dedicated inventory lease
is required; no replacement connection or automatic retry is authorized.

| Path | Qualification order / authority | Regression evidence |
|---|---|---|
| Exact head load | Shared head table, bound owner/head; rollback | `exact_head_load_refuses_unavailable_head_and_owner` |
| Legacy startup | Claim table, boundary, head table/owner/head, batch; empty checkpoint predicates | `legacy_startup_refuses_unavailable_checkpoint_predicates` |
| Plain head CAS | Same checkpoint locks; exact CAS and synchronous commit, no journal authority | `plain_head_publication_refuses_unavailable_checkpoint_predicates`, `acknowledged_head_survives_reopen_and_exact_retry` |
| Opening inspection / one-time claim | Claim table, boundary, owner/head, execution journal, batch; empty history and exact receipt | `opening_admission_refuses_unavailable_empty_evidence`, `opening_admission_rechecks_history_committed_during_owner_wait` |
| Detached periodic prefix | Claim row, shared boundary, owner/head, journal, shared batch; rollback only | `periodic_extension_requires_fresh_locked_execution`, `ordinary_terminal_and_periodic_prefix_refuse_ems_history_committed_during_head_wait` |
| Ordinary coherent terminal | Claim row, boundary, owner/head, journal, batch; one-time terminal write | `ordinary_terminal_publication_refuses_competing_checkpoint_writers`, `ordinary_terminal_and_periodic_prefix_refuse_ems_history_committed_during_head_wait` |
| Rollback staging / atomic writer | Claim row, boundary, owner/head, journal, batch; exact member/head/boundary readback; rollback-only or explicit one-shot commit | `periodic_extension_requires_fresh_locked_execution`, `atomic_writer_refuses_observed_claim_head_cycle`, `atomic_writer_cancellation_consumes_claim_and_preserves_head`, `atomic_writer_refuses_journal_committed_during_head_wait` |
| Exact atomic outcome | Claim row, boundary, owner/head, journal, batch; no mutation or retry | `atomic_batch_transport_faults_resolve_without_retry`, `atomic_batch_publication_refuses_competing_batch_writers` |
| Detached coherent verification / snapshot | Boundary, owner/head, journal; full snapshot first checks claim row | `completed_direct_callbacks_and_checkpoint_commit_as_one_exact_boundary` |
| Managed final stop | Independently persisted intent, explicit stop and earlier candidate, no fallback after atomic refusal | `atomic_final_stop_cancellation_during_database_wait`, `atomic_final_stop_refusal_never_falls_back_to_terminal_publication` |

Evidence lives in `crates/apexes-oms/tests/strategy_checkpoints.rs` and
`crates/apexes-live-trading/tests/strategy_recovery/`. The observed wait tests
use pg_blocking_pids and pg_locks rather than treating a sleep or client-side
timeout as evidence of a real lock wait. Snapshot regressions use inherited
REPEATABLE READ and SERIALIZABLE settings and commit independently selected
mutations during actual waits. Test-only inverse mutations restore fixtures;
there is no production journal repair facility.

## Remaining admission gates

- Hosted full workspace CI and independent review of the actual commit range.
- Atomic transaction schedules not covered by the matrix, including concurrent
  schema creation of lazily installed EMS relations, remain outside the claim.
  Existing EMS relation locks are covered, but cannot lock a nonexistent relation.
- A read-only snapshot proves only the locked selected database evidence, not
  the absence of unseen exchange activity after inspection. Independently
  acquired source/reference/coverage receipts and exchange reconciliation
  remain necessary; see the source acquisition audit (PR #213).
- Keep the original one-time claim and no-fallback semantics. No repeatable
  startup, intermediate authoritative publication, unresolved EMS recovery,
  automatic dispatch repair or live causal warm-up is authorized by this work.
- Retain existing external-fee, funding, scope, capital and risk restrictions.

The next engineering slice is to qualify the lazy EMS relation prerequisite
without silently treating concurrent schema creation as empty history. Do not
claim arbitrary DDL safety or require new recovery authority as a workaround.
