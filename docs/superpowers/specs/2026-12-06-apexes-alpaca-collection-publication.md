# Atomic publication of selected Alpaca collections (#236)

The selected collection wrapper publishes a complete receipt directory
only after validating the collector output and independently reviewing
the digest-selected bytes. The final destination must not exist; a
failed or interrupted invocation must not expose a partial selection.

Allocate a private sibling staging directory using the existing
exclusive-directory publication primitive, with an Alpaca-specific
reserved prefix. Run the collector there, retaining bounded anonymous
stdout and stderr files. Credentials remain explicitly selected and
unrelated environment variables are not inherited. Keep the existing
binary fingerprint comparison before and after invocation. This does
not authenticate the binary executed by a hostile same-user process.

On successful validation, write the exact observation or reconnect
receipt, optional startup trace and selection manifest with exclusive
creation and file flushes. Independently reopen the selected bytes
inside the staging directory before committing. Verify the exact
named file inventory, regular single-link files, and the written
inode, mode, size, modification and change timestamps again after
the staging-directory flush. A changed or extra file is a refusal.

Publish with the operating system's exclusive directory rename
(Linux renameat2 with RENAME_NOREPLACE, or macOS renameatx_np with
RENAME_EXCL). Never fall back to a replacing rename. Flush the parent
directory after the rename. A collision at the final syscall preserves
the competing destination. A failure after publication does not
delete the complete directory; its bytes can be independently reviewed.

A valid negative admission or incomplete reconnect receipt remains
publishable with its original exit status. Invalid output, timeout,
unexpected diagnostics or contract refusal never creates the selected
destination. Remove only files and staging inodes owned by the
transaction; unexpected or substituted paths are deliberately left
for operator inspection rather than recursively deleted. A hard
process kill can leave private staging files and requires inspection.

The shared publication helper is used by both Alpaca and JetStream;
the manifest and receipt schemas are unchanged. This is a local
publication boundary under a trusted parent and trusted collector,
not a same-UID sandbox, authenticated execution or host power-loss
qualification. Live credentials and independent subscription evidence
remain necessary for completion of #236.

The regression tests use synthetic child programs and injected file,
review and publication failures. No live credential or API is needed:
```sh
python3 -B -W error::ResourceWarning -m unittest discover -s scripts -p 'test_*alpaca*.py'
```
