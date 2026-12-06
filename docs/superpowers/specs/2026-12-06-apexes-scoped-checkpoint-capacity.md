# F04.01 — Exact schema-V2 checkpoint payload admission

Refs #251. The checkpoint envelope has an existing 1 MiB payload
limit. Individually bounded symbol entries, parameter declarations
and exported globals can together exceed it. Reject a prospective
schema-V2 callback at the transactional boundary rather than emit
intents from state that cannot be captured.

The budget uses the exact compact JSON encoder, including escaping,
UTF-8 bytes, numeric representation, configuration, parameter
overrides and pending declarations, exported globals, entry delimiters
and array commas. A bounded counting writer does not allocate a
serialized payload. A dirty symbol entry is sized after the callback;
its old size is replaced, not added again. Unchanged admitted entries
retain derived size metadata, which is not serialized. Restoring a
validated V2 payload rebuilds those sizes and rechecks the total.
The checkpoint capture itself independently enforces the same limit.

Construction rejects an otherwise valid initial image above the byte
limit. Unsupported initial global values retain their previous
constructible-but-inadmissible behavior. Explicit operator parameter
overrides check the prospective complete image before acceptance. Market callbacks and
warmup check the staged state and global/parameter image before
committing; outcomes without symbol writes check the same budget.
Exactly 1 MiB is accepted; one additional byte refuses the candidate.
A refusal discards the existing staged domains, including time gates,
native indicators, exported globals, declarations and returned intents.
There is no eviction, truncation, implicit migration or automatic
parameter deletion. A later smaller update can succeed.

V1 checkpoint payload format and callback behavior, and the ordinary
unscoped constructor, are unchanged. Runtime-only sizes never appear
in either schema. This is an exact payload-size boundary, not a
memory-allocation sandbox for trusted scripts, a latency qualification,
or production recovery attestation. The budget scans the bounded
instrument inventory using cached sizes and serializes the changed
entry and remaining configuration/global/parameter image; large
admitted images still incur corresponding bounded CPU work.

Tests exercise exact byte boundaries, escaped strings, UTF-8, rejected
initial images and operator updates, pending declarations, multiple
instrument entries, same-clock retry and shrink, warmup, outcome
callbacks, restore parity and V1 compatibility. Run
`cargo test --locked -p apexes-strategy`. Issue #251 remains open.
