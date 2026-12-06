# Pinned non-execution process evidence retention (#825)

The setup reviewer distinguishes consistent positive receipts from failed,
missing and unusable outputs. The retention tool preserves all these outcomes
as exact-byte local evidence; failed observation is not proof of clean state.

Use scripts/bundle_futures_demo_setup.py capture to retain independently
selected plan stdout and receipt stdout in a **new** directory. Pass the
same action, plan digest, role-specific owner/database pins, external exit
status and action-specific execution contract as the setup reviewer.
With a receipt, provide both its path and SHA-256. For unavailable stdout,
select --receipt-missing explicitly without a path or digest. Empty stdout
is a distinct present artifact with its own SHA-256 and byte count.

The bundle contains plan.stdout, receipt.stdout only when present, and a
canonical manifest.json. The manifest binds the exact action, pins, external
status, selected execution contract and reconstructed local review outcome.
Record the returned manifest digest independently of the bundle directory,
together with the original independent selections. The manifest does not
supply those selections to the verifier.

Use verify with --bundle and --manifest-sha256 plus the original selection
flags (no input paths or output path). The tool checks private owner-only
directory permissions, exact member set, private regular single-link files,
bounded reads, independent digests and canonical reconstruction. It checks
membership before and after reading, never follows final symlinks, and
rejects FIFO files, extra members, tampered bytes and type-confused claims.
The verifier works without the original mutable input paths.

Capture validates before creating the directory, refuses pre-existing
destinations, writes member files exclusively, flushes members and writes
the manifest last. A failed write can leave an incomplete directory that
must not be automatically adopted, overwritten or retried in place.
Directory fsync and canonical completion markers are local filesystem
mechanisms, not an independent backup or a guarantee across hardware loss.
Use a trusted local parent directory and an independently retained pin.

A zero retention-tool exit indicates only successful capture or verification.
Inspect local_evidence_status and observed_exit_code for the actual process
outcome. A failed setup still requires original owner inspection. Successful
runtime preflight cannot reserve ownership; neither local consistency nor
bundle verification proves live database or exchange state or grants
recovery, release, execution, restart or authenticated qualification.

The tests cover all four receipt families, both execution contracts, empty
and missing artifacts, positive-looking nonzero process status, external pin
substitution, canonical and boolean/integer confusion, private paths, unsafe
member types, interrupted capture, and CLI status semantics. Hosted CI also
retains and rechecks real compiled-binary offline preparation and deliberately
refused setup/preflight output with fictional credentials and invalid
loopback database URLs. Authentic demo end-to-end qualification is separate.
