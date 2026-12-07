# Explicit native transactional finalization (#825)

This increment implements the privileged finalization transaction and
its trusted native gateway adapter. It is not an operator command or an
automatic startup/retry path. Production and real demo credentials were
not used in qualification.

## Independent selection and fresh admission

The original unresolved epoch/session must have a privately preserved
exact archive. Independently confirm the archive candidate and original
owner/migration database identities. The operator must separately confirm
exclusive dedicated demo-account use; the bounded selected-symbol
conditional history cannot itself establish this assumption. A trusted
native caller acquires FinalizationLock using the exact archive candidate,
and invokes finalize_archived_flat with the independently selected archive
digest, previous complete history end and explicit dedicated-account
confirmation. Its verify_fresh callback must compare the fresh stable
history against the independently retained selection; it must not accept
arbitrary new evidence. Neither a cached report nor an offline receipt
is the authenticated proof.

The gateway performs fresh paired complete bounded history observations
under that very archive-backed guard, refuses overlapping observations or
selection drift, and requests another settled account observation. The
wallet and available balance must equal exact baseline plus realized PnL
minus fees, with zero position/isolated wallet. All current account-wide
ordinary and conditional open orders must be absent. The local transaction
requires the final observation and repeat history end to be at most 30
seconds old (with a bounded clock-skew allowance); it rechecks age before
commit. A typed native projection is not a cryptographic attestation:
arbitrary in-process callers are trusted, and must not manufacture it from
offline files. No user-facing finalization command is included yet.

## Transaction and independent readback

The single-use lock remains held through a SERIALIZABLE transaction and
post-commit readback. Before mutation the transaction locks the canonical
journal and auxiliary relations, verifies the migration identity, schema,
private archive ACL, original owner marker, exact original snapshot and
stored archive bytes. Unexpected user triggers, row security, inheritance,
rewrite rules or incoming foreign keys outside the canonical fills-to-orders
relationship refuse, including cross-schema cascades.

The transaction deletes exactly the archived fill and order counts,
then the single original startup baseline, and transitions only the
matching original unresolved owner to idle with a null session UUID.
Its epoch is retained. No new owner or epoch is claimed. The original
archive row is never updated or deleted. Both delivery sequence states
are compared before and after; neither is reset. Empty active journal,
absent baseline, unchanged archive bytes and exact idle epoch are
validated before and after commit under the original lock. The finalization
receipt never authorizes strategy restart.

An ambiguous commit or readback requires independent inspection via
inspect_finalized_archive with the original selected archive and
migration identity. This only recognizes the exact original idle epoch
with empty active journal, no baseline, and matching retained archive.
It does not adopt a replacement epoch or independently prove the previous
transaction occurred. A mismatch must not trigger automatic retry.
The existing runtime preflight and explicit claim remain separate actions
and must revalidate their own admission prerequisites.

## Qualification boundary

Synthetic PostgreSQL tests exercise a two-order/fill journal, exact
archive retention, unchanged sequence states, explicit next-epoch claim,
stale or contradictory projection refusal, cross-schema cascade refusal,
and archive drift. Gateway tests cover the exact projection and chronology
mapping. Actual authenticated venue qualification and the separately
confirmed native CLI/receipt workflow remain outstanding. Bounded history
is not evidence of atomic or complete all-symbol exchange history; the
operator must independently enforce dedicated account use.
