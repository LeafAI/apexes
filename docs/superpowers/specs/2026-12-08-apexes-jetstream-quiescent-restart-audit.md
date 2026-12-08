# Quiescent inbox audit comparison and controlled restart fixture (#240)

Two independently selected private inbox evidence bundles may be compared
after a controlled broker restart only when the selected prefix covers
the entire committed snapshot, every selected row is fully acknowledged,
and recorded pending and ACK-pending work are both zero. This is an
intentionally strict quiescent contract, not a resume protocol or an
inference about active recovery.

## Compare before and after

Retain the original independent policy and prefix checkpoint and the
manifest digest of each separately obtained bundle out of band. The
two selections must have the same scope and original checkpoint.
For example (replace placeholder pins with original selections):

    python3 -B scripts/compare_jetstream_inbox_quiescent.py \
      --before private/before BEFORE_MANIFEST_SHA256 \
      --after private/after AFTER_MANIFEST_SHA256 \
      --network testnet --symbol BTCUSDT \
      --stream binance-testnet-market --producer binance-testnet-feed \
      --durable worker --policy-sha256 ORIGINAL_POLICY_SHA256 \
      --checkpoint-count 3 --checkpoint-sha256 ORIGINAL_PREFIX_SHA256

The comparison independently re-reads both private bundles and
recomputes their reviews. Both directory identities and all file
descriptors remain pinned across the comparison and final digest
checks. The same directory may not stand for both observations.
No shared file inode is permitted. Equal content hashes are valid:
quiescent observations can be byte-identical, and neither matching nor
different hashes prove separate execution.

The selected checkpoint count must equal the local high-water; the
recorded ACK floor must map to the final selected producer index and
stream sequence, both delivered counters must match their floor, and
no recorded pending work is permitted. The original selected snapshot
and all three receipt hashes, retained payload mapping, staging
presence and recorded progress must agree exactly. Changing any
recorded counter or observation byte refuses rather than producing a
monotonicity-based success report. Do not use this command when the
selected prefix is partial, when ACKs are uncertain, or when the
broker or local journal is actively changing.

## Actual isolated qualification

The pinned JetStream CI gate executes the Rust finite inbox operator
against a disposable file-backed NATS server on loopback with
interleaved producer subjects. A synthetic admin seeds exactly three
committed and acknowledged events; the separate retained-reader
principal performs read-only audit subprocesses. The test retains
exact source stdout, snapshot bytes and process exit statuses in a
private bundle, then independently reviews the bundle with Python.
It sends SIGTERM to the fixture server, waits for controlled shutdown,
launches the same configuration and file store, and waits for the
original stream and durable to be accessible without recreating them.
The test checks independently observed stream and durable state
before and after, collects a second bundle via fresh CLI subprocesses,
and runs the comparison. The uncertain local stage remains intact.

A negative case deletes an earlier retained row after restart while
the final ACK floor is still present. A fresh retained-prefix audit
must refuse, and neither local staging nor broker progress may be
repaired by the read-only subprocess. A changed member in the
previously retained after-bundle must also refuse its original pin.

The isolated fixture observes a controlled restart of one disposable
broker and does not establish abrupt-crash or power-loss durability,
distributed ownership, physical multi-host operation, broker
provenance, complete ACK history, or production qualification.
The offline comparison does not independently establish that any
restart occurred. Neither output authorizes cleanup, resume or
deployment. No external broker or private credentials are involved.
