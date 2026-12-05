# F04.01/F04.05 — No-order warm-up for scoped reference strategies

Part of #251. The opt-in scoped trend, mean-reversion and breakout
reference strategies now support the existing isolated no-order recovery
inspection hook. Original single-symbol reference scripts, defaults and
live strategy selection remain unchanged.

## Metadata boundary

The isolated hook receives the additive ctx.configured_market field:
a detached copy of immutable constructor instrument metadata. It contains
symbol, venue, asset class, base/quote currency, tick size, lot size and
multiplier. It is bound to the existing scoped configuration digest.
Resolution uses the same unique-symbol and matching-venue rule as the
ordinary instrument context; ambiguous symbols resolve to null. Outside
the configured event universe the host still refuses the observation.

The warm-up hook still receives no session market context, wallet,
position, working-order, cost, risk, funding or historical/session rule
snapshot. Changing the detached value cannot change host configuration.
Configured metadata is not authenticated exchange evidence. Ordinary
market callbacks retain the existing context shape and metadata admission
guard; no order authority is added to the recovery hook.

## Shared observation logic

Each migrated script uses one observe_bar helper in both callback paths.
It applies the supported Binance USDT Spot instrument/one-minute bar
guard, closed-bar time gate and price bounds, then updates the same
scoped state as the normal callback:

- Trend: three/eight-period native EMA instances.
- Mean reversion: eight-period native SMA and the previous mean.
- Breakout: the prior three accepted closing prices.

The ordinary callback consumes the returned observation values and
continues through its existing decision, account and fee gates. The
warm-up callback discards those values, registers the enabled parameter
default on accepted valid bars (as a flat, unblocked ordinary observation
does), and returns exactly an empty array. It does not evaluate entry or
exit decisions, populate entry budgets, apply order cooldowns, synthesize
positions, or consume an account snapshot.

Duplicate bars, other intervals and non-bar observations follow the
same observation guards. Future/unavailable observations remain host
errors. Unrelated or unsupported instrument metadata cannot warm the
selected strategy. Different lot sizes remain bound to each configured
instrument and ordinary decision logic.

## Qualification boundary

The hook can reproduce exact checkpoint bytes for a verified flat,
unblocked no-order observation history with the same initial parameters
and configuration, including when the ordinary decision callback had
no fee snapshot. The existing offline inspection still compares against
an independently selected receipt; it does not install a checkpoint.
The script source digest changes, so previous-source checkpoints are
not interchangeable. No new checkpoint schema or digest format is
introduced.

A history with real entry decisions, non-reconstructible cooldowns,
position-dependent exits, changing parameters or account-specific
gates cannot be assumed reproducible from observations alone. The
hook must not fabricate those effects. The exact selected receipt
comparison must refuse a mismatch. This batch qualifies synthetic
state reconstruction and continuation, not recovery of a traded account,
source completeness, startup authority, profitability or production use.

## Verification

```sh
cargo test --locked -p apexes-strategy --test scoped_reference_strategies
```

Nine new integration regressions cover asymmetric per-symbol histories,
enabled parameter overrides and default declaration, exact capture and
restore, continuation against ordinary reference instances with different
lot sizes, non-reconstruction of entry decisions, duplicate/unsupported
events, future observations, wrong and ambiguous metadata, detached
metadata and configuration/source mismatch. The original single-symbol
decision parity tests remain in the same integration target.
