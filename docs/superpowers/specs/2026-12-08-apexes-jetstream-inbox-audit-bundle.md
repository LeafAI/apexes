# Private inbox audit evidence bundle (#240)

The independent offline inbox audit reviewer requires four original
selected byte digests, recorded exit statuses and the original independent
scope, policy and prefix checkpoint. This tool preserves those exact
inputs and the recomputed review together for private transfer. It does
not run the inbox CLI, read a live journal or contact NATS.

## Publish

Use a separately retained, quiescent copy of the committed snapshot and
exact stdout from each successful observation. Do not infer exit status,
re-select changed inputs, or substitute a newly observed policy or
checkpoint for the original. Keep the original pins out of band.

The destination must be a new directory under an existing, trusted,
operator-controlled publication parent, separate from all source file
parents. The implementation refuses to overwrite an existing destination.
Example (replace all placeholder digests with the independent originals):

    python3 -B scripts/jetstream_inbox_audit_bundle.py publish \
      --destination private-transfer/selected-audit \
      --snapshot source/consumer.json SNAPSHOT_SHA256 \
      --local source/local.json LOCAL_SHA256 --local-exit 0 \
      --ack source/ack.json ACK_SHA256 --ack-exit 0 \
      --retained source/retained.json RETAINED_SHA256 --retained-exit 0 \
      --network testnet --symbol BTCUSDT \
      --stream binance-testnet-market --producer binance-testnet-feed \
      --durable worker --policy-sha256 ORIGINAL_POLICY_SHA256 \
      --checkpoint-count 3 --checkpoint-sha256 ORIGINAL_PREFIX_SHA256

A successful result contains the manifest SHA-256. Retain that exact
value independently before transfer; a receiver must not calculate a new
pin from an untrusted bundle and treat it as an original selection.

The exact inventory is six fixed regular, singly linked files:

* snapshot.json, local.json, ack.json, retained.json: original bytes
* review.json: canonical offline review, recomputable from originals
* manifest.json: canonical bounded manifest with scope, policy, checkpoint,
  status and exact size/digest of every other member

The directory is mode 0700 and members mode 0600. Keep payload-bearing
files private; the CLI output contains no raw market payload or local path.
The publisher holds all source descriptors, verifies their selected hashes,
copies bytes into an exclusive private staging directory, independently
re-reads and re-reviews the complete staging inventory, and verifies source
custody again before exclusive no-replace rename. File and directory
fsync are attempted. An error after rename never silently removes the
published evidence. A failure before rename cleans only owned staging
entries. No automatic retry or removal of unrelated paths is performed.

## Independent review after transfer

Preserve the private modes when transferring the directory. Review with
the independently retained manifest SHA-256 and original scope, policy and
checkpoint, not newly selected values from the bundle:

    python3 -B scripts/jetstream_inbox_audit_bundle.py review \
      --bundle private-transfer/selected-audit \
      --manifest-sha256 ORIGINAL_MANIFEST_SHA256 \
      --network testnet --symbol BTCUSDT \
      --stream binance-testnet-market --producer binance-testnet-feed \
      --durable worker --policy-sha256 ORIGINAL_POLICY_SHA256 \
      --checkpoint-count 3 --checkpoint-sha256 ORIGINAL_PREFIX_SHA256

Review refuses missing or extra inventory, unexpected permissions,
symlinks, hard links, nonregular entries, malformed or noncanonical
manifest, changed size/digest, scope drift, inconsistent receipts, and
even a re-pinned fabricated report that does not match recomputation.
Directory and leaf descriptors remain pinned through the final digest
pass. Inputs, report and manifest have explicit size limits; directory
enumeration rejects the first unexpected entry.

This is evidence custody and internal consistency only. It does not prove
that the operator actually ran, that an independent collector retained
the input pins honestly, broker provenance, atomic observations, transport
authenticity, power-loss durability, distributed ownership, physical
multi-host qualification, or cleanup, resume and deployment authority.
The publication parent must remain operator-controlled; this is not a
sandbox against an adversary with the same UID. No live broker or private
credentials are needed for the regression suite.
