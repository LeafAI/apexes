# F03.03 — Selected capture retention through publication (#248)

The acquisition wrapper retains open descriptors for the new private root and
receipt directory before starting the collector. As each stage returns, its
selected file is opened relative to the pinned parent, checked as a singly
linked regular file, bounded, read and hashed. Exactly five selected leaves
are required, including a single canonical UUID-named receipt.

Unlike offline review, a running capture creates additional files, so directory
identity checks bind device/inode, mode and ownership rather than directory
size or modification time. Leaf identity checks retain full metadata and
reject observed replacements even when the replacement contains identical bytes.
The selected descriptors survive collector qualification and offline replay;
all previous identities are checked before proceeding to another stage.

Before selection staging and again after marker publication and directory
sync, the publisher independently streams every selected digest from its
original descriptor. A final identity sweep covers all selected leaves and
directories. Before linking the marker, the publisher checks identity again.
The opened publication directory must be the original pinned acquisition
root, not a different directory containing the same names and bytes.
The retained contract supplies the selection digest map directly; the
marker schema and offline review remain compatible.

An observed pre-link failure never authorizes a new selection marker.
A failure after link is ambiguous publication: return nonzero, retain the
marker and diagnostics rather than attempting rollback or overwrite, and
do not reuse the acquisition. A caller must require a successful acquisition
exit and independently select the digest for subsequent offline review.
The generic marker writer remains compatible with existing callers.

The checks are bounded, sequential local observations, not an atomic
filesystem snapshot or a sandbox for the child process. They do not
authenticate the collector executable, independently attest upstream
completeness, or protect evidence after successful return. The genuine
collector/source coverage acceptance requirements remain open.

Verification: synthetic subprocess replacement tests and deterministic
fault injection at staging sync, marker link and final directory sync;
descriptor cleanup, byte bounds and same-byte identity replacement tests.
The regular CI and paired depth qualification workflow execute the tests.
