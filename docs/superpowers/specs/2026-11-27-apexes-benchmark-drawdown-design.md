# F03.05 — Reference returns and observed drawdown recovery

Historical reports add optional drawdown evidence calculated in
occurrence order from the recorded equity curve (not an interpolation
or a guarantee of full mark-to-market valuation). Require a positive
initial value and nondecreasing timestamps. Track the last observed
high-water timestamp, start-to-recovery duration, longest completed
episode, longest observed episode including an unrecovered one,
current episode and worst drawdown. Equal timestamps retain order;
equal high water resets the peak timestamp. Durations are milliseconds
of observation time, not number of events.

Opt-in BenchmarkPolicy selects one symbol and maximum age of the
last observed trade. Compare fee-free buy-and-hold and zero-yield cash
against the strategy's account equity return, in a single quote
currency. For this slice require a verified manifest, one unit-
multiplier Spot instrument, positive cash-only starting capital, no
external control, valid causal observation order, and a positive first
event trade in that exact instrument. Require positive prices for all
its trades and a fresh final reference. Require report endpoints to
match the input horizon, reject unsupported fills or fee assets, and
reject incomplete observation horizons. No forward-filled initial price, assumed
FX, funding, fees on the benchmark or annualization. Report explicit
unavailability rather than silently compare incomparable results.
Legacy reports and paper/live behavior remain unchanged.

## Verification and scope

Register BenchmarkPolicy { symbol, max_end_age_ms } alongside a
verified historical manifest. The report records the policy, prices,
reference timestamps, account equity, zero-yield cash and fee-free
buy-and-hold simple returns and arithmetic excess returns. A declined
benchmark is explicit unavailable evidence with reason, not a failed
strategy run. This is a frictionless reference, not an executable
buy-and-hold strategy, and does not establish upstream completeness.
No benchmark policy leaves the optional field absent.

Drawdown evidence describes the reported equity series, including
any limitations of its valuation (in particular open perpetual
positions), not independently verified true account equity.
An unrecovered episode is right-censored at the final observation.
The longest observed duration includes censored episodes and is
separate from the longest completed recovery. No annualization.

Two unit regressions and two historical-runner regressions cover
same-time observations, recovery, censoring, empty/nonpositive/
regressing curves, negative equity, stale/missing first reference,
unverified input, pre-existing inventory, and legacy JSON defaults.
Ten repeated mixed-event Spot runs reproduce the exact report digest:
strategy return -0.101%, buy-and-hold -10%, arithmetic excess
+9.899 percentage points, one 1900 ms completed recovery, and one
2500 ms unrecovered drawdown. A synthetic fixture, not a profitability
claim.

Rust 1.99.0 locked offline 404 nonignored tests passed serially
(389 backtest, 15 paper), three external tests ignored.
All-target Clippy (-D warnings), formatting/diff checks passed.
Workspace CI and independent review pending. Multi-asset or leveraged
benchmarks and funding/exit attribution remain outside this slice.
No live orders, accounts or production databases accessed.

## Leveraged reference extension (F03.05)

Register `leveraged_benchmark::LeveragedBenchmarkPolicy` instead of
`BenchmarkPolicy`; setting both is a configuration error. The existing
`benchmark` report field gains `leveraged_available` and
`leveraged_unavailable` variants; legacy Spot variants remain unchanged.
The policy explicitly supplies symbol, leverage (at least one), final-price
freshness, per-side execution cost bps, and synthetic daily holding cost bps.
These reference costs are independent declared assumptions, not inferred
from the strategy's fills or presented as observed exchange funding.

The method is **fixed-unit linear long buy-and-hold**, not a daily-reset or
constant-leverage product. Given initial quote cash `C`, leverage `L`, first
trade `P0`, and terminal trade `Pt`, hold `Q = C*L/P0` units without
rebalancing. Gross P&L is `Q*(Pt-P0)`. Entry costs apply to `Q*P0`, terminal
costs to `Q*Pt`; simple holding cost applies to opening notional over elapsed
UTC milliseconds on an ACT/24h basis. Terminal equity is initial cash plus
gross P&L less all three costs. Return divides this net change by initial
cash, not by leveraged notional. The report exposes those components,
unleveraged price return, zero-yield cash return and arithmetic strategy
excess returns. There is no compounding or annualization.

Require verified, uncontrolled, single-instrument, cash-only replay with a
unit multiplier and distinct base/quote, first-event positive trade and fresh
terminal trade. Checked Decimal arithmetic rejects overflow, zero units and
unrepresentable opening exposure, zero-rounded nonzero P&L/costs, and components
that disappear entirely when applied to equity. At every causal observation,
value the latest observed trade and accrued holding charge; terminal exit costs
apply only at the end, not as a hypothetical liquidation cost at every point.
Any observed collateral exhaustion is unavailable rather than an invented
liquidation/recovery, even if a later trade would otherwise restore capital.
This synthetic reference does not model maintenance margin, exchange
liquidation, order-book fills, FX, short benchmarks or portfolio leverage.
It does not qualify a leveraged strategy for live trading.

Before reporting a comparison, reconcile strategy terminal equity separately
to signed fills marked at the terminal reference, actual quote fees, and
recorded funding cash movements. Unsupported fee assets or incompatible
valuation (including open perpetual equity not matching that terminal mark)
are unavailable, not a superficially attractive excess return. Observation
horizons and initial equity must match the verified replay. Reproduce the
sealed synthetic fixtures with `cargo test -p apexes-backtest --test
leveraged_benchmark -- --test-threads=1`; they are methodology evidence,
not independently authenticated historical source data or a profitability
claim.
