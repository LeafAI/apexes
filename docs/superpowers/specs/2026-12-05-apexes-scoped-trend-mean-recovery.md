# F04.01/F04.05 — Recovery observations for scoped Trend Guard and mean reversion

Part of #251. The three opt-in research migrations now implement the
existing isolated no-order recovery hook. The original deployed V1
scripts, original single-instrument V2 candidate, default selections
and live execution path remain unchanged.

## Shared observation paths

Each migrated script uses one observation helper for its ordinary
market callback and the isolated recovery hook. In the ordinary callback
the helper receives the existing admitted market metadata. Recovery
receives only detached checkpoint-bound configured_market metadata, as
introduced by the scoped reference strategy recovery contract.
No account, position, working-order, cost, session rule or risk context
is used during recovery. Both paths retain the existing supported
Binance USDT spot scope, multiplier-one and bounded price guards.

- Trade Trend Guard: every admitted trade increments the same per-symbol
  trades_seen counter and updates native 30/120 EMA and 120 standard
  deviation instances. The original parameter lookups precede the
  observation updates, preserving declaration order and defaults.
- Trade mean reversion: the original parameter lookups, anchor smoothing,
  rejected-print streak, resync threshold and 600 accepted-trade SMA and
  standard deviation are shared. Rejected outliers do not advance the
  accepted count or indicator windows. The streak is retained even on
  a rejected print. An accepted resync updates only its own instrument.
- Bar Trend Guard V2: the original closed one-minute bar gate, native
  3/8 EMA and 8 standard deviation and bars_after_exit increment are
  shared. Recovery registers enabled on an accepted observation with a
  positive configured lot size, matching a flat unblocked observation.

The ordinary callbacks consume the observation's results and continue
through the original order decisions. The warm-up callbacks discard
those results and return an empty array. No order intent, entries_sent,
last_order_at, last_exit_at, entry_at, stop-triggered reset or entry/exit
cooldown decision is fabricated by recovery. The bar pacing counter is
incremented as an observation, not reset as a simulated exit.

Trade V1 and mean reversion retain the existing shared step parameter
and its original rounding. This migration does not change sizing policy
or per-symbol and aggregate risk relationships. Trade observations retain
the existing accepted callback semantics rather than adding speculative
deduplication by exchange trade ID.

## Exact reconstruction boundary

Verified flat unblocked histories with no order decisions (including
histories with fixed disabled parameters) can reconstruct the same
scoped checkpoint bytes. For the bar strategy this includes a missing
fee snapshot that prevented an entry. Different observation counts per
instrument and a partially accumulated mean-reversion guard streak
remain independent across capture and restore.

A prior real entry or exit, order cooldown, account-dependent gate, or
unrecorded parameter change cannot be reconstructed merely by observing
the same prices. Exact comparison with an independently selected
checkpoint receipt remains necessary; mismatches must refuse recovery.
No account state is synthesized. The changed script source digest
requires a source-compatible checkpoint selection. No checkpoint wire
format change or automatic live recovery authority is introduced.

## Verification

Run:

```sh
cargo test --locked -p apexes-strategy \
  --test scoped_recovery_trend_mean \
  --test scoped_trend_guard_v1 --test scoped_trend_guard \
  --test scoped_mean_reversion
```

The new integration target covers asymmetric histories, independent
entries and exits after restore, guard-streak continuation, disabled
history and later enabling, omission of actual entry effects, foreign
and future observations, bar duplicates and interval refusal, and
configuration mismatch. Existing legacy-versus-scoped intent parity
suites remain unchanged. These are synthetic observations and intents,
not real market-source completeness or traded-account qualification.
