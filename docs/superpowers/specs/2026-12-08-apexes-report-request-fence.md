# Exact report workspace request fencing (#270)

The launcher already isolates report verification on its own thread,
but that thread previously used the generic supervisor job channel.
The report workspace did not bind completions to request identities and
could continue displaying an earlier result after a selection edit
or a failed replacement. Keep the existing thread separation and make
the report-only boundary explicit.

## Selected request

A selection contains the existing store path, exact lowercase 64-digit
primary result digest and optional distinct comparison digest. Normalize
only outer whitespace. Reject empty/oversized/control-character paths
and invalid digests before submission. A request additionally carries
a fresh local UUID. The selection is not a new research artifact identity;
the existing read-only retained-receipt verifier remains authoritative.

The separate worker accepts report requests only. Its one outstanding
slot covers a queued or executing request and an unread completion.
The request and result channels are bounded, and submission never waits
for a slot. Polling the completion releases admission. Worker
disconnection reports a failure for the outstanding request. A stopped
worker is not silently recreated. Supervisor jobs cannot enter this
worker and report requests cannot enter the supervisor worker.

## Display and cancellation

Selection edits invalidate the loaded report and any pending display
request. Reloading clears the previous success even when reselecting
the same digest. The operator may discard a pending report while
verification is in progress, but that does not cancel filesystem
verification or release the outstanding worker slot. The UI distinguishes
a current load from an abandoned load still finishing.

Only a completion matching both the active request UUID and its exact
normalized selection may update the workspace. The loaded report's
primary and optional comparison identities must also match. Stale
successes and stale failures cannot change the new view or its notice.
A current failure leaves no old report visible. Comparison incompatibility
and nonexistent stores remain read-only failures. No new artifact is
created and no strategy or exchange request is executed by loading.

This is cooperative local display/request fencing, not a security boundary
against a compromised process, filesystem, or independent artifact
producer. It does not forcibly interrupt a stalled filesystem read.
A stuck report verifier can withhold its single slot until the application
is restarted, while the independent supervisor thread remains available.

## Verification

The targeted report/workspace tests cover digest admission, exact
identity, selection edits, failed reload, bounded single-flight including
an unread result, abandoned requests, stale success/failure, identity
mismatch and disconnected worker. Existing actual backtest receipt
and headless operator workspace tests remain applicable. Full workspace
CI, physical display and independently acquired historical qualification
remain separate.
