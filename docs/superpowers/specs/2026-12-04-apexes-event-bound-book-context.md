# F04.03 — Event-bound live top-of-book context

Refs #253. The existing live adapter only emits a best-bid/ask
observation for the current Tick. The shared strategy validator now
enforces that same source-specific contract at the callback boundary,
rather than treating all book sources as interchangeable.

## Contract

The shared BookObservation::from_live_tick constructor is used by the
live adapter. It copies the Tick identity, original timestamp, both
prices and displayed quantities, fixes the freshness budget to one
second, and sets TopOfBookQuote integrity with no sequence. Non-Tick
events, future or stale timestamps, empty symbols, crossed or locked
quotes and nonpositive prices or quantities are refused. The one-second
boundary is inclusive at nanosecond resolution.

BookObservation::matches_at still requires the event symbol and venue
and exact decision time. For live ticker observations it additionally
requires equality with the observation reconstructed from the current
Tick. A different price, quantity or source timestamp is not accepted,
even when the event has the same symbol and callback time. Identical
Tick values remain indistinguishable; no unique exchange event ID is
inferred. This validates internal consistency of the event and context,
not independent exchange authenticity.

The standalone freshness/level predicate rejects contradictory
source/integrity combinations. Live quotes require both levels,
no sequence and the fixed freshness budget. Simulated remaining
depth retains its snapshot-only, contiguous and verified-range modes.
Contiguous or verified-range observations require a sequence;
snapshot-only observations may carry or omit one. Empty or one-sided
remaining simulated depth remains valid because simulated fills can
consume liquidity. Hypothetical spread estimators still refuse
unavailable or insufficient selected levels.

## Strategy boundary

The shared loop and Drift context attachment already call matches_at.
They now inherit the source-specific validation without changing the
strategy API shape or execution/risk admission. Drift continues to
require a unique matching instrument; invalid book observations are
exposed as null rather than repaired, cached or replaced by previous
quotes. The simulated replay book remains independent of the current
Tick and is never required to match its quoted levels.

Detached observations are descriptive callback snapshots. Estimator
methods are checked against their own recorded decision time and do
not establish that an old saved object is valid at a later callback.
Native callers should use matches_at when evaluating context against
a specific event. This is not a security boundary against arbitrary
trusted Rust callers constructing other source labels.

## Verification

```sh
cargo test --locked -p apexes-strategy --test book_context_binding
cargo test --locked -p apexes-strategy --lib book_context
cargo test --locked -p apexes-live-trading --lib live_context
```

The eight new integration tests cover exact fields and freshness,
invalid quote values, same-callback event substitution, contradictory
metadata, legitimate simulated empty depth, actual Drift interpreter
visibility and estimator bounds, unique instrument scope, and
simulation/live source separation. Returned synthetic marker intents
are inspected in memory and never submitted.

No live feed, order, fee schedule, full depth synchronization, funding
estimate or production exchange data is acquired. The stricter
validator does not establish actual executable prices. The existing
adapter tests and workspace CI remain the execution validation
boundary; issue #253 stays in progress.
