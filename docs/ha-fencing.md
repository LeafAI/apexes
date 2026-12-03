# 10.3 — Database fencing and frozen recovery qualification

This independent, opt-in SQL journal is groundwork for HA/DR. It is
not installed by engine startup or the existing OMS migrations. It
does not confer trading authority. The existing OMS inventory binding,
risk controls, recovery receipts and exchange reconciliation are
unchanged.

## Design

Use a selected single writable PostgreSQL primary as the serialization
boundary. Different scopes may have different owners, but a single
scope must never have two concurrent active writers. The scope is an
independently selected account/workload identity, not an arbitrary
host name. A trusted installer initializes a frozen genesis head and
matching ownership receipt with a stable scope UUID, epoch, owner
UUID and checkpoint digest. Do not automatically adopt old data.

All three operations lock the same scope row. An append requires the
current active epoch, owner, exact next sequence and prior digest;
the operation UUID permits an exact retry in the same active epoch.
A conflicting retry or stale epoch is refused. A freeze requires the
current owner and epoch and atomically disables subsequent appends.
Activation compares the exact frozen head, takes a strictly greater
epoch and never-reused owner UUID, and binds a witness digest.
Ownership transitions and accepted checkpoint links remain queryable.
Checkpoint digests are externally supplied commitments: the journal
does not calculate or verify underlying checkpoint bytes.

## Administrative boundary

Install only deliberately on a qualified database using
`deploy/ha/fenced-journal.sql`. Use a dedicated, trusted non-login
schema/function owner; never use a superuser as the application role.
Restrict schema usage, table privileges and EXECUTE on individual
functions. Grant an ordinary writer only the append function and
schema usage; reserve freeze and activation for a separately
authenticated coordinator. All functions revoke PUBLIC access and
use a fixed search path. Never grant direct writes to the journal or
head. The owner/epoch values are fence tokens, not authentication;
the database role and external coordinator must bind the claimed
owner to its authorized process. A compromised writer who knows
another token is outside this model. No live exchange adapter
currently consumes this fence.

## Handoff and recovery

1. Freeze the current scope and independently stop/fence the old
   executor at the exchange/credential/egress boundary. In-flight
   requests can outlive a database freeze.
2. Verify exact committed checkpoint bytes, journal, outstanding
   orders, fills, balances and strategy lineage against independently
   retained evidence. Refuse ambiguous state.
3. Preserve a frozen backup with independently retained digest and
   latest committed epoch/sequence. Restore only on an isolated
   destination. Do not activate an arbitrary active backup.
4. Establish exactly one authoritative primary. Verify the selected
   frozen head against the independent receipt and use an externally
   witnessed epoch greater than every previously granted epoch. The
   SQL function validates its CAS and increasing epoch, not the truth
   of that witness or global epoch freshness after rollback.
5. Reconcile again and obtain separate execution authorization before
   any real submission. Never use this qualification journal as a
   substitute for the existing startup and exchange protections.

## Reproducible qualification

```sh
python3 scripts/qualify_ha_fencing.py --pg-bindir "$(pg_config --bindir)"
```

Run as an unprivileged user. The drill creates two temporary,
Unix-socket-only PostgreSQL clusters with no production credentials
or services. It exercises competing activations and appends, exact
retries, identity conflicts, direct-write denial, rollback,
frozen backup/restore and stale epoch refusal after handoff.
CI retains a machine-readable synthetic result for 30 days.
The local activation duration measures one SQL request on the
restored cluster, not service recovery time or exchange failover.

## Synthetic WAL and named point-in-time recovery (#273)

Run `python3 scripts/qualify_postgres_pitr.py --pg-bindir "$(pg_config --bindir)"`
on an unprivileged host with PostgreSQL server tools. The drill creates a
private Unix-socket-only PostgreSQL cluster with WAL archiving enabled,
takes a streaming physical base backup, verifies its backup manifest with
`pg_verifybackup`, commits one row before a named restore point and a second
row after it, forces WAL archival, and restores the base backup through the
exact archived segment. The restored database
must report the requested restore point in its log, match the expected
pre-target rows, and exclude the later committed row. The evidence records
bounded file-inventory digests, target LSN and archived segment, replay LSN,
and local restore-startup duration. CI retains the synthetic receipt.

The drill rejects symlink/hardlink/special-file evidence trees and caps the
inventoried bytes. It uses disposable synthetic data and local storage only.
It does not measure production WAL transport lag, offsite durability,
continuous archive gaps, backup encryption, replica quorum, or end-to-end
recovery service time. `deployment_rpo_qualified` and
`deployment_rto_qualified` remain false; the local startup duration is not a
service SLA. Actual WAL/PITR on production infrastructure and independently
retained backup/restore receipts remain open.

## Remaining scope

Actual multi-host replication/consensus (including Raft), fencing
through the real order submission path, independently witnessed epoch
allocation, partition and failover drills, WAL/PITR and full durable
state recovery, actual RPO/RTO and sub-second end-to-end failover
qualification are still required. A database transaction cannot
prevent split brain between two independently writable primaries.
No production deployment or trading authorization follows from this
drill. Leave the authoritative feature row unchanged.

## Local supervisor interrupted startup (#495)

For cooperating supervisors sharing one trusted local HOME, an exclusive
`<session-id>.starting` marker is persisted before spawning an engine.
The marker and its containing directory are synced before spawn. A normal
successful startup (PID publication and settle) clears it; on startup
failure it is cleared only when the child has been reaped successfully.
An ambiguous spawn error or interrupted supervisor leaves it in place.
Even an empty marker blocks relaunch and forget before session side effects.
The existing stop path remains available for discoverable serving engines.

If a marker remains, do not delete it to force a restart. Stop all competing
supervisors, independently establish the exact engine/process and exchange
state, reconcile outstanding orders and credentials, and retain the marker
as evidence. Only after a qualified operator confirms that no unresolved
engine remains may the marker be removed in the trusted session directory.
No automatic recovery or signaling is introduced. This addresses the local
spawn/PID publication window, not gateway startup, existing post-startup
PID/port identity limitations, host power-loss guarantees, or multi-host
execution fencing. Use a private local filesystem that supports directory
sync; the marker is not an exchange-side fence.

```sh
cargo test --locked -p apexes-supervisor --test launch
cargo test --locked -p apexes-supervisor startup_intent::tests
```

### Local file identity hardening (#538)

Operation locks must be singly linked, effective-user-owned regular files
with mode 0600. Descriptor opens do not follow symlinks or block on FIFOs;
the named inode must match the acquired lock. A startup intent retains
its original descriptor and recorded metadata until cleanup. Observed
replacement, modification or unsafe permissions refuse marker removal.
The supervisor directory and its ancestors must remain private and trusted;
these checks cannot fence concurrent hostile directory writers or guarantee
atomic check-and-unlink. Do not replace or unlink held operation locks or
unresolved markers. Reconcile interrupted startup independently.

### Bounded PITR evidence inventory and offline review (#583)

The synthetic base backup and archived WAL inventory is descriptor-relative,
with no symlink traversal at the root or below it. The existing digest format
and sorted path ordering are preserved, including empty directories/files.
Each tree has a 512 MiB byte budget, at most 20,000 total entries, 32 path
components and 1,024 UTF-8 path bytes. Bounded leaf reads verify exact size,
single-link identity and metadata; a second metadata-only inventory walk
checks all previously observed names and identities. The root, inputs and
ancestors must remain trusted and frozen throughout; this is not a filesystem
snapshot or a substitute for PostgreSQL backup verification.

Review an independently selected synthetic receipt offline:

```sh
python3 scripts/verify_postgres_pitr_receipt.py /private/pitr.json \
  --sha256 "$EXPECTED_RECEIPT_SHA256"
```

The review uses strict UTF-8, unique JSON keys, an exact field set, bounded
receipt size, and a pinned receipt and immediate parent. It checks required
synthetic assertions, inventory digest syntax and count limits, the named
restore point and expected two rows, and the target WAL segment against the
LSN using this drill's default 16 MiB segment size (the prior segment at an
exact boundary). It accepts a null post-promotion replay LSN. The duration is
bounded sampled startup data, not a service SLA. The output binds the selected
receipt digest and inventory digest labels without opening actual backup or
WAL files. CI reviews its own generated receipt with a same-run hash and
retains both outputs; this does not independently authenticate the producer.
No production recovery, RPO/RTO, retention or deletion authority follows.

```sh
python3 -m unittest discover -s scripts -p 'test_*postgres_pitr*.py' -v
```

## Exact synthetic transition history and restored role isolation (#602)

The frozen handoff drill now verifies every field of the nine recorded
phase snapshots against fixed expected synthetic rows. It retains the
actual observed head, ownership and checkpoint entries, including genesis,
activation, first append, rolled-back transaction boundary, frozen head,
restored head, reactivation, final append and an independent freeze race.
Both possible activation and append winners are explicitly represented;
the restored head and prefix must exactly match the frozen source.

**Restore privilege boundary:** `pg_restore --no-privileges` does not
preserve the source revocations. In particular, PostgreSQL functions
normally grant EXECUTE to PUBLIC by default. Do not grant schema access
to runtime roles on a restored journal until an independently verified
deny-by-default privilege policy is installed. The isolated drill
restores into a private administrator-only destination and explicitly
revokes PUBLIC schema/table/function privileges before installing its
synthetic writer, coordinator and outsider roles. It verifies denied
function calls, reads and deletes with SQLSTATE 42501, even for an
outsider granted schema usage. The coordinator can activate and freeze
but not append; the writer cannot activate or freeze.

On a distinct synthetic scope, a writer append races a coordinator
freeze. Either the append commits before freeze or it is refused by
the fence. Freeze must succeed in both cases, leaving a frozen head
with exactly the expected zero or one entries. Post-freeze retry is
refused and the first scope remains unchanged. This demonstrates the
local database serialization boundary, not external execution fencing.

The receipt includes the integer nanosecond sample of the local
post-restore activation call and its truncated whole-millisecond
projection; neither is an end-to-end failover measurement. Save the
successful receipt digest independently and review using the same
checkout:

```sh
python3 scripts/verify_ha_fencing_history.py /private/fencing.json \
  --sha256 "$EXPECTED_RECEIPT_SHA256"
```

The offline verifier requires a bounded singly linked regular receipt,
a strict unique-key schema, the selected digest and matching schema
hash. It checks every retained phase against the selected winners and
race outcome, and requires the synthetic assertion flags. It does not
connect to PostgreSQL, verify dump bytes, independently authenticate
the producer or prove the claimed execution occurred. Trusted immutable
input directories and ancestors are required. Hosted CI retains its
same-run review; this is not independent producer authentication.
No production failover, exchange fencing or deployment authorization
is conferred.
