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

## Compare against a separately selected route policy

Use the policy reviewer when the expected gateway configuration for the
selected audit scope is fixed and independently known. The policy is
credential-free and must not be inferred from the audit under review.
For example:

```json
{
  "schema_version": 1,
  "routes": {
    "market": "bearer",
    "metrics": "bearer",
    "dex-history": "absent",
    "dex-live": "absent"
  }
}
```

Every route is required. Supported modes are `bearer`, `absent`, and
`public` (market only). The installed metrics and DEX routers require
bearer authentication. An absent route means no observations are expected
in the selected audit scope; it is not a statement that a process cannot
serve the route under another configuration. Select a complete quiescent
log and a policy matching its deployment and scope. Retain both digests
independently and run:

```sh
python3 -B scripts/review_gateway_audit_policy.py retained-audit.jsonl \
  --sha256 <selected-audit-digest> --policy expected-policy.json \
  --policy-sha256 <selected-policy-digest>
```

The reviewer preserves the original structural report and adds access
record counts by route, actor, expected mode and mutually exclusive
outcome. A bearer route permits the route-specific shared actor and
authentication denials; anonymous authorized access is a discrepancy.
A public market permits anonymous authorized access, not shared actor
labels or denials. Any observation for an absent route is a discrepancy.
An HTTP error following a valid authorization decision is not itself a
policy mismatch. Market session-open and session-close observations are
compared separately with the expected actor. Existing lifecycle and
schema errors are still hard refusals rather than discrepancy counts.

The total discrepancy count counts records, not unique requests, sessions,
incidents or confirmed policy violations. Zero discrepancies do not prove
the configured tokens, enabled routes, completeness of logging, or the
absence of a breach; unobserved routes are reported with zero records.
The reviewer does not alter authentication or authorize a deployment.

The policy has a strict versioned schema and 4 KiB byte limit. Both
selected files and their immediate parent directories stay open throughout
comparison and a final streaming SHA-256 pass. Observable replacements,
unsafe file types and changed selected bytes refuse the review. These
sequential checks are not an atomic filesystem snapshot or protection
against changes after review; use private immutable evidence storage.
The output contains fixed aggregate categories and both selected digests,
not individual session IDs, tokens or raw request data. Invalid input
produces no positive receipt.

The ordinary CI runs the standalone Python policy tests and the real
loopback gateway access fixture. The latter emits audit observations for
public and protected configurations and invokes the actual reviewer on
those selected bytes. No production credentials or endpoints are used.
