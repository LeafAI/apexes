# F03.03 — Bounded capture-stage subprocess diagnostics

Refs #248. The existing public depth acquisition workflow retains failed
runs for inspection and publishes a local SHA-256 selection only after
successful collection, direct-store qualification and no-order replay.
Before this change, all three child processes could write unlimited
stdout or stderr into retained files. Subsequent artifact size checks
did not protect the collector from exhaustion of the spool filesystem.

## Stage contract

The subprocess runner opens fresh private output files exclusively and
never follows a final-component symlink. It starts the trusted
executable once, with closed stdin, the existing allowlisted
environment and a separate POSIX process group. The offline replay
still receives no capture-store URL.

Both streams are drained concurrently with nonblocking bounded reads.
The retained stdout cap matches the existing artifact reader limit:
1 MiB for completion and 256 MiB each for qualification and replay.
Each stderr file has a 4 MiB cap. The exact prefix up to the cap is
retained; detecting even one excess byte fails that stage. The limits
are per stream per stage, not a combined acquisition quota. Empty
process output is allowed at this layer but still subject to the
existing semantic artifact validators.

The monotonic deadline includes pipe draining and process exit. A
timeout, limit violation, nonzero exit or other drain failure stops
the isolated process group without retrying the operation. Cleanup
waits for the direct child with a bounded timeout, closes its pipe
descriptors, and flushes and synchronizes the retained files. If a
descendant still holds a pipe after its leader exits, that pipe is
still subject to the original deadline.

A failure prevents subsequent qualification/replay stages and never
publishes a selection. The operator gets a bounded stage diagnostic,
not command arguments, connection strings or captured stderr. Failed
runs and their retained prefixes remain available for inspection;
never reuse their directories as successful acquisition evidence.

## Boundaries

This is trusted executable orchestration, not process sandboxing.
It does not limit writes made directly by the collector to its
journal or the database, nor prevent a process from intentionally
escaping its process group. Output limits do not establish disk
capacity, capture completeness, authentic exchange provenance,
filesystem power-loss durability or deployment authorization.
No selection format or successful artifact bytes change.

## Verification

The regression suite uses real local subprocesses and synthetic
collector/manifest CLI fixtures. It exercises concurrent large
binary streams, exact limits, overflowing streams, nonzero and
signal exit, timeouts with open or closed pipes, descendant cleanup,
exclusive creation, symlink refusals, sync failure, descriptor
cleanup and stage-specific no-selection behavior.

```sh
python3 -B -W error::ResourceWarning -m unittest discover -s scripts -p test_depth_capture_process.py -v
python3 -B -W error::ResourceWarning -m unittest discover -s scripts -p test_acquire_depth_evidence.py -v
```

Both normal CI and the dedicated paired-depth workflow run the new
regression suite. Genuine public collection, isolated database
qualification and independent upstream coverage remain outstanding.
Issue #248 remains In Progress.
