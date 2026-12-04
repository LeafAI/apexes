# 11.2 — Offline gateway audit review

Refs #245. The gateway records authorization decisions and WebSocket
lifecycle observations in the existing synced append-only JSONL format.
This tool reviews an exact selected file without starting the gateway or
changing authorization, credential handling or trading behavior.

## Operator procedure

1. Stop the writer or take a complete, consistent private snapshot of a
   dedicated gateway audit log from its beginning. Never rotate a running
   writer's file in place. Keep the original and record the SHA-256 digest in
   separate trusted storage.
2. Review that selection:

   ```sh
   python3 scripts/review_gateway_audit.py retained-audit.jsonl \
     --sha256 <trusted-sha256>
   ```

3. Inspect the route counts, status distributions, session counts, close
   reasons and aggregate discrepancies. Preserve the report with the
   original selected digest. A failed invocation emits no report.

The tool reads only a singly linked regular file, refuses symlink leaves
and detects observable file or containing-directory changes during review.
It streams the selected bytes with a 64 MiB file limit, 4096-byte line
limit, 250,000-record limit and 100,000-session limit. Larger logs need
an explicitly designed review scheme, not arbitrary slicing. Input must
be UTF-8 newline-terminated JSON with exactly the known fields. Mixed
engine/custody logs, empty selections, duplicate JSON keys, unknown actions,
invalid timestamps and unsupported schema are refused. The tool does not
echo offending input values.

## Interpretation

- Access observations must have the fixed route and actor labels emitted
  by market, metrics, DEX history and DEX live endpoints; denied access
  must have status 401. Authorized describes the authorization check, not
  a successful HTTP operation.
- The session reviewer requires canonical version-4 UUIDs, one open before
  a close, matching actor and replay flag, and one recognized terminal
  reason. It rejects reused IDs and orphan closes. An open without a
  recorded close is reported as such, not classified as an active
  connection, a crash or a clean shutdown.
- Upgrade and open counts are independent observations per actor. Their
  difference is a diagnostic only. HTTP access rows do not include the
  session UUID, and concurrent writers may interleave records. Matching
  counts do not establish one-to-one correlation.
- Timestamps are checked for valid format and calendar values, but their
  ordering is not a trusted clock. The reviewer follows file record order.
- The report contains aggregate counts, fixed labels and the selected digest;
  it omits individual session IDs, timestamps and arbitrary raw details.

This is a structural and selected-byte check, not independent attestation,
proof of audit completeness, source authenticity, authorization correctness,
or permission to deploy. In particular, a missing record cannot be detected
in general by reviewing a self-consistent log. Use a trusted digest and a
quiescent, private snapshot; this is not a defense against an adversarial
filesystem changing after review. Production qualification, user management
and token rotation remain open.

## Validation

Deterministic standard-library tests cover all route and termination labels,
concurrent lifecycle interleaving, malformed schema, mismatched identities,
truncation, exact byte selection, relocation, file substitution, nonregular
files, bounds, chunk boundaries and redacted CLI failure. Ordinary CI runs
these tests without requiring live credentials, network access or orders.
