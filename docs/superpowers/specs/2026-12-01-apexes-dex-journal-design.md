# Durable finalized DEX batch journal (1.1.2, #230)

An opt-in local single-writer journal binds one Ethereum mainnet pool,
protocol, symbol, explicit orientation, token addresses/scales and initial
anchor. It persists ordered normalized event batches and the recovery
anchor together; no new feed or background task. The directory must
already exist and be owned exclusively by the caller. A second writer,
network filesystem and external file edits are unsupported.

Use a versioned JSON snapshot limited to 8 MiB and 1024 acknowledged
batches. Check continuity, bounded batch sizes, trade-only events,
identity, symbol, venue, timestamps, positive quantities/prices and
unique trade IDs. Refuse invalid or over-capacity input. A single
same-directory staging file is written and synced, renamed atomically,
and the directory synced before acknowledgment. An abandoned staging
file is discarded on exclusive reopen; the committed file is never
silently reset. Reopen checks the complete retained chain and source
identity. Exact replay of a retained range (ignoring a later finalized
tip observation) acknowledges without a second stored batch; conflicting
or differently segmented replays fail. After an ambiguous sync error,
reload committed state before retrying. Unix local filesystem semantics
are required; no claim of power-loss qualification on all filesystems.

Expose polling via explicit journal-bound delivery methods. Existing
caller-owned delivery APIs remain unchanged. Recovered batches are
available to a consumer; downstream side effects still need their own
idempotence. No unbounded disk growth, pruning, continuous subscription,
automatic reconnect or production storage integration is claimed.
