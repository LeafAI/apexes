# Atomic external JetStream qualification bundles (#240)

External qualification generates a one-use synthetic-only PKI and
account configuration for three explicitly selected private addresses.
Generate the entire tree in a private scratch directory, then validate
each node's configuration, certificate purpose and address, key pairing,
shared manifest, CA and credentials before publication.

Copy only the exact fixed node and verifier inventories into an
owner-only sibling staging directory. Require bounded singly linked
regular files, reject symlinks and unexpected entries, and verify
observed source identities and fingerprints before closing descriptors.
Seal copied files with private modes and sync them. Recheck the staged
inventory and identities and sync all child directories before a single
exclusive no-replace directory rename. Unsupported exclusive rename
fails closed, as do destination collisions. The final requested name
does not expose incomplete bundles.

Destination writes and cleanup use directory-relative descriptors.
Before publication, cleanup removes only this invocation's known file
and directory identities; unrecognized or replaced entries are retained
rather than deleting unrelated files. After rename, a parent sync
failure reports an error but does not remove the complete destination.
The destination parent and scratch directory remain operator-controlled;
this is not a hostile same-UID sandbox, a guarantee of cleanup after
SIGKILL, or a power-loss qualification. No CA signing key is published.

The regression suite covers real generated PKI, incomplete generation,
cross-node credential mismatches, exact inventories, modes, file
replacement, parent and staging replacement, destination collision,
unsupported rename and sync failure. No real external multi-host
deployment or production qualification is asserted. Issue #240 remains
open.
