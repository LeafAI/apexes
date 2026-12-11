# V7 native public mark-history bootstrap (#1194)

The Rust replay in #1195 is an offline policy, not a runtime strategy.
This increment supplies a bounded, public-only mark-history reader for
BTCUSDT USD-M Demo. The fixed standard TLS REST host has no credentials,
redirects, proxy, alternate symbol, user-provided endpoint, or private
route. The no-argument diagnostic binary runs with
    cargo run --locked -p apexes-market-data --bin demo-mark-history

Bootstrap selects the previous 29 days of 15-minute intervals from a
bounded exchange-time bracket before requesting history. Only bars whose
intervals ended at least two seconds before that sample are eligible.
Pages cover exact half-open requested ranges and carry raw-body digests;
missing rows remain missing. Integer timestamps, exact Decimal OHLC,
canonical ordering and requested range are checked. A second time
bracket refuses clock regression or a capture made stale by a new
closed interval. No synthetic completion or trade-price substitution.

A missing mark resets continuous warmup. V7 needs at least 2,689
contiguous completed bars (28 days plus the current reference).
A bootstrap with inadequate coverage is retained but not ready. The
in-memory advance path is append-only, at most one day per fetch and
90 days total, and never fills an earlier gap or accepts overlapping
history. It exposes gaps and a contiguous tail, not trade authorization.

Recent settled funding is observed from the same demo public host.
Funding identities are checked against eight-hour boundaries, and each
observation records the conservative capture completion time.
Settlement time does not prove availability; settled_before requires
the observation and settlement strictly precede the requested decision
and the settlement is no older than eight hours plus one minute. First
observations remain immutable; a conflicting repeat refuses the
increment instead of modifying earlier context.

REST history is not an authenticated account ledger, exchange-wide
completeness proof, streaming bar receipt, order authorization, or
evidence that a historical observation was visible before capture.
Remaining work: causal bridge from captured history to decision time
and the shared native kernel, exact Decimal risk and settled OMS/equity
linkage, checkpoint/restart semantics, and paper/runtime qualification.
Fetching a bar after midnight cannot authorize a retroactive entry.

## Local public qualification (2026-12-11)

Aarch64 macOS: eight targeted tests passed and strict package Clippy
with all targets and warnings denied passed. The no-argument binary
successfully retrieved 2,784 contiguous completed marks (29 days), no
missing bars, and two recent settled funding records through the closed
boundary 2026-12-11 08:15 UTC. Three mark pages of 1000/1000/784 rows
were retained in the normalized capture. The selected receipt SHA-256
was 9dd9536bf2718eabc60669fb2b9c7dee91f8bdf4efcff4e790eeb3b6fcbd5f2c.
The receipt is retained on the operator's Mac; it is not independent
proof of exchange origin, durable live state, or executable prices.
