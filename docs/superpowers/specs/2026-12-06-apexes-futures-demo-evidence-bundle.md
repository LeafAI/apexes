# Retained Futures demo process evidence (#825)

The operator and independent report reviewer bind a locally reported outcome
to an exact selected plan and execution contract. A real qualification run
also needs durable evidence of what happened when the process fails,
produces no report, or is interrupted. This tool packages previously
captured stdout and the externally observed process exit status. It never
launches the operator or reads credentials, databases, stderr, or venue data.

## Selection and storage

Retain the exact independently selected plan stdout bytes, report stdout
bytes (including an empty or malformed report), and observed shell exit
status. Determine their SHA-256 digests independently before packaging.
Explicitly select an absent report with --report-missing instead of
inventing a digest or substituting a successful report from another run.

Invoke scripts/bundle_futures_demo_evidence.py capture with --plan,
--plan-sha256, --report and --report-sha256 (or --report-missing without
--report), --observed-exit-code, the exact duration/drain/order/event
bounds and market/drain policy, and --output pointing to a new directory
under a trusted private parent. See --help for the full argument set.
The relay port is required only for loopback-relay mode. No exchange
credentials, database URLs, stderr or config/source files are included.
Raw stdout can contain unexpected data: keep the bundle private and
review it for sensitive data before any distribution.

The directory and files are created with owner-only modes (0700 and
0600); no existing path is overwritten. Regular files are bounded,
opened without following final symlinks or blocking on FIFOs, and the
manifest is written last. An interrupted write can leave an incomplete
directory; do not treat it as a completed receipt or overwrite it.
The manifest digest is returned in stdout and must be retained separately.

## Independent review

Use the same script's verify action with --bundle, the independently
selected --manifest-sha256, plan/report digests or explicit report absence,
observed process exit code and the original execution contract. It
reopens private regular files relative to the bundle directory descriptor,
refuses extra members, recomputes the report review from exact pinned
bytes and requires the canonical manifest to match the reconstruction.
This is integrity checking, not a signature or trusted execution attestation.

The result distinguishes local_consistent, report_missing and
report_unusable. An exit code of zero from the bundler means only that
retention or verification succeeded; it is not the original process
status or proof of clean ownership. Missing or unusable evidence
requires inspection of the original owner marker. Even a consistent
local release report never authorizes release or restart.

CI exercises retention and verification of success/refusal, interrupted
or missing output, independent pins, malformed JSON, exact byte
preservation, permissions, symlinks, hardlinks, FIFO and size bounds,
and forged manifests. Authenticated demo end-to-end evidence still
requires a separately authorized run from a supported network. No
synthetic or local consistency receipt closes #825.
