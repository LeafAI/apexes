# F04.01 — Recovery observations for scoped Trend Guard V2 and relative strength

Part of #251. Extend the isolated no-order warm-up contract to the opt-in
scoped Trend Guard V2 and relative strength research scripts. The original
single-symbol scripts and scoped Trend Guard V1 remain unchanged. No live
strategy selection or recovery authority changes.

## Observation and decision separation

Both migrated scripts use one observation helper in their ordinary and
warm-up callbacks. The helper applies the same Binance USDT Spot, one-minute
bar, closed-bar time and price guards as the original scoped callback.
Ordinary callbacks use their existing session instrument context. Warm-up
callbacks use only the detached constructor metadata supplied by the
existing recovery hook. Neither new hook evaluates orders, positions,
costs, or risk decisions.

Trend Guard V2 reconstructs its per-instrument fast and slow EMAs,
dispersion and accepted-bar counter. This counter advances exactly as
the ordinary observation path does; it does not fabricate a previous
exit, reset the counter to zero, add entry budget consumption, or set
entry/exit cooldowns. Parameter declaration follows the ordinary flat,
unblocked observation path.

Relative strength requires the existing scoped-global checkpoint mode
(payload v2). It reconstructs the explicitly shared BTCUSDT benchmark
price, interval and adjacent-return fields in exported globals. ETHUSDT
and SOLUSDT histories remain per instrument. Benchmark-only observations
do not declare target parameters or emit intents. The helper does not
backfill a missing or late benchmark interval, substitute another target,
or synthesize account-dependent trading decisions.

The shared closed-bar time gate retains its existing semantics. A duplicate
observed at the same time does not advance state. A late duplicate may
advance the observation clock while refusing to admit a second bar; it
must not update indicators or overwrite the retained benchmark return.
Wrong intervals and non-bar events are ignored, and future observations
are refused by the host. Unsupported or ambiguously resolved instrument
metadata does not warm the strategy.

## Exact recovery boundary

A verified flat, unblocked, no-order observation history, with the same
initial parameters, metadata, source and observed order, can reconstruct
exact checkpoint bytes. Tests capture and restore those bytes at a
mid-interval benchmark boundary and continue without replaying an extra
benchmark callback. Ordinary continuation retains existing fee gates,
lot rounding, risk exits and instrument-local cooldowns.

A no-order hook cannot reconstruct a history containing actual entry or
exit decisions merely from price observations. In particular, the V2
counter reset on exit and relative-strength entry budgets/cooldowns
must not be guessed. The existing receipt comparison must refuse any
checkpoint mismatch. Source digests change for the two opt-in scripts;
earlier-source receipts require explicit new source-pinned qualification.
The relative-strength scoped-only payload is not a supported recovery
format for its exported benchmark state.

## Verification

Thirteen new regressions cover asymmetric histories, enabled overrides,
exact byte parity, parameter declaration, restore and continuation,
non-reconstruction of order effects, duplicate/future/unsupported events,
late duplicate clock semantics and metadata constraints. The original
legacy comparison tests run unchanged. These are synthetic observation
and checkpoint tests, not evidence of traded-account recovery, complete
upstream history, profitability or production deployment readiness.
