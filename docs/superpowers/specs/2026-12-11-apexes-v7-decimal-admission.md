# V7 native Decimal sizing and owned collateral diagnostic (#1194)

This increment is a read-only bridge to the existing isolated USD-M demo
account admission rules, not a new order path. It does not implement or
register a strategy, refresh authenticated account state, dispatch,
automatically close a position, change leverage, or authorize execution.

The original exact Decimal close of the last completed mark candle
supplies the reference for a 65 USDT target. The actual selected market
lot step (not the limit lot) determines the downward quantity. The
result must also satisfy the exact anchored exchange grid and min/max
quantity; incompatible grids, minimum notional, or local caps cause
refusal, not resizing or upward rounding. The target product is
checked again after Decimal division. All four current public prices
must be positive and uncrossed; the minimum observed price checks
minimum notional, while the maximum observed price multiplied by
1 + marketTakeBound gives a conservative notional estimate. That is
not an execution-price or liquidity guarantee.

The owned session supplies the startup-verified symbol rules and
dispatch caps. The preview is deliberately restricted to BTCUSDT,
isolated margin, 2x leverage and a flat reconciled wallet, with no
working order and a quiet private-stream seam. It uses the existing
30-second bounded last account observation, never an arbitrary account
snapshot. An absent/stale observation or projection mismatch refuses
the calculation. It cannot raise the effective cap above the least
of 120 USDT, the owner order/position caps and exchange notional cap.
The shared existing opening-reserve arithmetic estimates margin plus
the configured fee reserve, retaining the owner's minimum available
collateral after both costs. This is not a current spendable-balance
guarantee or authoritative preflight.

The engine adapter begins from the already-qualified public history
and price frame, not a caller-supplied serialized decision. It preserves
the original daily-boundary and funding rules, checks actual wall time
again before and after reading the cached owned account and refuses
an expired frame, changed funding selection or missed daily window.
It returns only a diagnostic result; even a successful preview sets
live_execution_authorized=false. No caller is added to the existing
runtime order loop.

Tests use synthetic exchange rules and settled projections; they do
not access credentials, private endpoints, the user's existing account
or exchange orders. The normal dispatch path retains its independent
checks. The stricter diagnostic envelope is compared to existing
dispatch arithmetic on the same fixture. Real runtime integration
still requires fresh authenticated settlement across long-running
positions (including funding), exact OMS/equity linkage, once-per-day
state, sticky drawdown/cooldown, and durable checkpoint/recovery.
The current settled projection deliberately refuses unsupported account
changes rather than inventing funding or mark-sensitive equity.

## Local qualification (2026-12-11)

On aarch64 macOS, all 43 targeted tests passed: 18 symbol rule,
17 dispatch and 8 causal decision tests. Strict all-target Clippy for
apexes-gateway-binance and apexes-engine passed with warnings denied.
The synthetic BTC fixture floors a 65 USDT reference target to 0.0013
BTC, checks the 50 USDT minimum and the 120 USDT conservative cap.
The flat-account fixtures exercise reserve boundaries, owner caps,
non-flat exposure, stale/future observations and projection mismatch.
No actual private account preview or order submission was performed.
