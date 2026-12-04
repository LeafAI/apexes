# F04.01 — Opt-in scoped relative-strength reference

Refs #251. The existing offline relative-strength reference has a
single ETHUSDT target and a BTCUSDT observation-only benchmark. Unlike
the independent trend, mean-reversion and breakout variants, this
reference requires explicit shared state. The new separate
research/strategies/reference_relative_strength_scoped.drift supports
BTCUSDT as benchmark and ETHUSDT and SOLUSDT as targets. It does not
replace the existing reference, comparison manifest or deployment
defaults.

## State contract

Select distinct Binance USDT Spot instruments with multiplier one.
Only these three named symbols and closed one-minute bars are admitted;
prices must be positive and at most 1e12. BTCUSDT never emits an order,
including when a position or disabled flag is present.

The four explicitly exported mutable globals retain the last benchmark
close, interval start/end and adjacent-close return. Only an accepted
benchmark bar updates them; a missing previous adjacent close clears
the return. These are deliberately shared across targets, not a generic
cross-instrument state accessor. The latest benchmark interval is the
only one retained. No future or old interval is substituted.

Each target has its own previous close, interval end and entry-intent
counter via ctx.state_get/state_set. The existing instrument-local
closed-bar and cooldown gates continue to apply. A target decision
requires an adjacent prior target close and the exact matching benchmark
interval already observed in callback order. If a target arrives before
its benchmark, no later callback retrospectively revises the decision.
A duplicate accepted interval cannot authorize a new intent. Missing
bars break adjacency; the other target cannot warm a missing history.
The reference fee hurdle, market intent sizing, exit conditions and
cooldowns are preserved for the supported input domain. The existing
15-intent cap applies separately to each target. It is not an aggregate
account limit, and shared capital/risk checks remain essential.

## Checkpoint contract

Use DriftScriptStrategy::from_file_with_scoped_global_checkpoints,
or its verified-source counterpart with an independently selected
source digest, for this explicit offline example. Use payload version
2 and the exact scoped configuration digest in StateIdentity.
The ordinary scoped-only checkpoint constructor does not retain the
benchmark globals and is not sufficient for this variant.

The four global values are bounded primitives. The existing exported
global checkpoint mechanism captures them along with scoped data and
time gates; restore uses a fresh isolated candidate. This does not add
general atomic rollback for arbitrary interpreter globals. The benchmark
branch performs simple assignments and returns no intents; target
branches do not write the exported globals. No concurrent callbacks,
automatic historical replay or live restore are introduced.

## Verification

```sh
cargo test --locked -p apexes-strategy --test scoped_reference_strategies
```

Nine new synthetic integration regressions compare actual interpreter
intents with two independent legacy references. For SOL only the
hardcoded ETH target guard is replaced, and the exact resulting source
digest is passed to the verified-source constructor. They exercise
interleaved scales, fee-independent exits, late/missing benchmark,
target gaps, working orders, fee evidence, entry cooldown and caps,
observation-only benchmark, duplicate/early/non-bar refusal, checkpoint
restoration between benchmark and target callbacks, and cold start.

The synthetic accounts and callbacks do not represent executions,
exchange behavior, production profitability or durable recovery.
Issue #251 remains in progress.
