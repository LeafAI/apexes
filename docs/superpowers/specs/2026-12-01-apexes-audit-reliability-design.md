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
