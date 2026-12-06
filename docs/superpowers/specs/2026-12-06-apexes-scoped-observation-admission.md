# F04.01 — Scoped observation admission

Refs #251. Both explicit scoped checkpoint constructors (scoped state
and scoped state plus exported globals) now check market availability
against the engine-supplied decision clock before invoking the script.
This closes a path where scripts that never used a time gate could still
warm a native indicator, increment scoped counters, declare parameters,
modify exported globals or return intents based on future observations.

The existing time observation predicate is shared with the offline
no-order warmup hook. Trade, tick, depth and mark updates become eligible
at their timestamp; bars require a positive open-to-close duration and
become eligible at their close timestamp. Equality is permitted. Late
observations remain admissible; this is not a global replay-order or
deduplication protocol. Existing per-instrument time-gate ordering and
the caller's independent history verification remain necessary.

No checkpoint wire format, strategy source, deployment default, or
unscoped constructor semantics change. The existing configured instrument
scope and metadata checks continue to apply. Rejected observations
do not enter the interpreter, regardless of script behavior. This
contract does not prove exchange event authenticity or clock accuracy.

## Verification

```sh
cargo test --locked -p apexes-strategy --test scoped_observation_admission
cargo test --locked -p apexes-strategy
cargo fmt --all -- --check
```

The synthetic fixture deliberately never calls a time gate. Tests cover
all five market event variants, a one-nanosecond early boundary, exact
availability, malformed bar ranges, warmed intent refusal, interleaved
same-symbol/different-venue observations, checkpoint byte equality,
warmup parity, restore continuation and legacy constructor behavior.
The retained evidence is offline; no live or production qualification
is asserted. Issue #251 remains open.
