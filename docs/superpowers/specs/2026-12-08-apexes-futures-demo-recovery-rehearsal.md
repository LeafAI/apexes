# Offline Futures demo recovery rehearsal (#825)

This increment provides a deterministic, independently verifiable *hypothetical*
journal transition. It does not implement an authenticated recovery commit or
grant authority to release ownership or resume a strategy. The owner remains
in the original execution_unresolved phase even when the projection is flat.

## Select the original evidence

Use the exact original plan, unresolved inspection and full
audit-recovery-history stdout; keep the independent SHA-256 digests and
observed exit statuses. A known-order-only or income-only audit is insufficient.
Both observed exit statuses must be zero. The original private evidence bundle
can supply these exact files, but select the hashes, epoch, session and owner
independently rather than adopting its manifest.

From the matching trusted source or native installation, run:

    umask 077
    python3 -B rehearse_futures_demo_recovery.py rehearse \\
      --product binance-usdm-demo \\
      --plan /private/plan.stdout --plan-sha256 PLAN_SHA256 \\
      --inspection /private/inspection.stdout --inspection-sha256 INSPECTION_SHA256 \\
      --audit /private/audit.stdout --audit-sha256 HISTORY_SHA256 \\
      --owner-sha256 OWNER_SHA256 --runtime-database-sha256 RUNTIME_SHA256 \\
      --epoch EPOCH --session-id SESSION_UUID \\
      --inspection-exit-code 0 --audit-exit-code 0 > /private/rehearsal.stdout

Retain the SHA-256 of the exact canonical stdout independently. To verify,
replace rehearse with verify and add --rehearsal /private/rehearsal.stdout
and --rehearsal-sha256 REHEARSAL_SHA256 to the same original arguments.
The verifier reconstructs the full result and compares bytes, never relying
on the retained result as its source of selection or transition authority.

## Reconciliation semantics

- Revalidate the exact nested known-order, income and history evidence,
  matching the original plan, owner, runtime database, epoch and session.
- Recompute the durable prefix, hypothetical complete projection and exact
  signed quantity, realized PnL, fees and trade-count deltas.
- Require exact storage-compatible quantities, prices and fees for the
  NUMERIC(38,10) columns, bounded application timestamps and nonregressive
  terminal update time (the native two-second clock tolerance is retained).
  Realized PnL uses the existing unconstrained NUMERIC column semantics.
- Preserve historical terminal rows; only the original unresolved pending
  order may have a proposed terminal transition. Bind the canonical original
  order and missing trade suffix by digest, preserving the original evidence.
- A terminal cancellation with no new fills still requires an order
  transition and a terminal sequence. Never manufacture a fill or sequence.
- Distinguish flat and nonflat projections, but neither changes owner state.

The report contains sensitive session and financial projections; keep it
private. No generated SQL, UUID allocation, credentials, network, database
access or native binary invocation is required for the offline tool.

The actual exchange may change after the audit; the original bounded history
does not establish venue provenance, all-symbol conditional history or atomic
exchange completeness. Finalization must require fresh authenticated
reconciliation under the original owner lock and independent transactional
qualification. Never treat a rehearsal as an authorization to submit orders,
write missing fills, release ownership, or automatically restart.

Both native macOS architectures and Linux run the offline rehearsal tests.
The candidate-specific support allowlist includes the new tool; use the
matching trusted installer when staging or reinstalling.
