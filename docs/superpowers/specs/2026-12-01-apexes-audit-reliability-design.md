# Audit-log reliability (11.2, issue #245)

## Scope
The engine's existing append-only JSONL audit sink should create private files
on Unix and distinguish successful synced writes from failed writes. Existing
files must not be truncated or silently chmodded. Operators remain responsible
for securing existing files and their containing directory.

## Design
- Use Unix open mode 0600 for newly created files (subject to umask).
- Add a fallible `AuditLog::try_record` API. Serialize the complete JSON line
  before locking, append with `write_all`, then call `sync_data`.
- Convert a poisoned mutex into an I/O error instead of panicking. Keep the
  existing `record` wrapper and control-command behavior: log a failure and
  return without interrupting safety-critical actions, and emit the successful
  audit tracing event only after the append and sync succeed.
- Test private creation, unchanged existing permissions, successful JSONL
  append across reopen, a read-only descriptor and a poisoned lock, and
  concurrent writes through one shared sink.

## Boundaries
No change to authorization, control-command dispatch or audit JSON schema.
A failed write may leave a partial record; no automatic retry or repair.
No guarantee of multi-process atomicity, power-loss directory durability,
symlink-safe traversal, tamper evidence, remote audit storage, token rotation,
per-instrument policy or gateway-wide audit qualification. Non-Unix permission
behavior remains platform default. Hosted CI must validate the Rust tests.

## Descriptor and append hardening (#534)

Unix audit logs now require an effective-user-owned, singly linked regular
file. Existing owner-only files and group-read-only files (such as 0640)
are accepted without chmod; group write/execute, other access and special
permission bits are refused. Leaf opens do not follow symlinks or wait on
FIFOs. A retained absolute path is compared to the open inode before and
after each synced append. Rotation or replacement while a sink is open is
not supported: reconcile the old file and restart the sink deliberately.
A failed validation, append or sync latches the sink as unavailable until
it is reopened after operator reconciliation. This does not change the
best-effort control-action audit wrapper or make partial writes reversible.
Trusted parent directories, a single cooperating writer sink, secure group
membership and external retention remain required. No tamper-proof history,
atomic hostile-writer protection or hardware attestation is claimed.

## Bounded tail continuity and append acknowledgments (#245)

The cooperative writer now retains the exact bytes of the final validated
JSONL record (including its LF) at open, or an empty tail for an empty file.
Each append verifies the retained tail at its expected offset before
writing. The previous separator, when present, must still be LF. After
append and data sync, both the previous tail and the newly written
record are checked against the exact expected bytes, file length and
record boundaries. These checks catch persistent same-length edits to
the most recent record which length checks alone cannot detect.

All reads are bounded by the existing 4096-byte record limit, with
additional single-byte separator checks. No historical scan or
unbounded state is introduced. The mutex serializes checks, writes,
syncs, and acknowledgments for a shared writer. Existing cooperative
exclusive locking and Unix identity/permission checks remain in force.

For a caller that needs to retain the precise acknowledgment of a
successful append, the optional fallible API is:

```rust
let receipt = audit.try_record_with_receipt(
    "operator",
    "example",
    &serde_json::json!({"status": "observed"}),
)?;
```

The receipt contains the inclusive start offset, exclusive end offset
and lowercase SHA-256 digest of the exact JSON line including its LF.
Offsets are relative to this file, not global record identifiers;
a caller must separately identify the file and its retention context.
The receipt has no raw actor, action or detail fields. It does not
prove that an audited operation succeeded or that a principal was
authenticated. The existing fallible and best-effort wrappers use
the same append path without returning a receipt. File format and
authorization behavior remain unchanged.

Invalid caller record admission is still nonpoisoning. A detected
external modification, I/O failure or unsuccessful read-back latches
the writer; restoring bytes does not clear that latch. No receipt is
returned on failure, even if bytes were already written and synced.
There is no automatic retry, truncation or rollback. Reopening after
operator reconciliation establishes a new local tail baseline, not a
verification of historical receipts.

The bounded check is not tamper evidence for the whole file: same-length
edits to earlier records outside the last record and separator may go
undetected. A hostile writer racing or reverting changes between checks
can defeat observations, and the successful receipt is not a permanent
guarantee of future bytes. Trusted directories, cooperative writers,
secure storage and independent historical verification remain required.
Regression tests exercise exact receipts, Unicode/escaped content,
concurrent offsets, reopen, prior separators, maximum-size records,
refused and restored edits, and independent pre/post-append region checks.
