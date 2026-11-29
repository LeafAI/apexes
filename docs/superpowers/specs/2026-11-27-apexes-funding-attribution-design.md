# F03.05 — Historical funding attribution

Record the exact quote-currency movement produced by the existing
ledger settlement operation. Keep its rate, notional, valuation
price (mark or entry fallback), signed position quantity, symbol,
venue, scheduled boundary and observation timestamp. Positive balance
movement is income, negative is expense; aggregate in each symbol's
quote currency. The existing fixed-rate simulated funding model,
eight-hour observation-triggered cadence and pre-arrival versus
legacy ordering remain unchanged. A gap crossing several boundaries
still causes one pass, not fabricated intermediate settlements.

Historical runner alone opts into complete settlement history;
the shared loop retains one implementation and paper/live callers
do not accumulate additional unbounded histories. Old ledger and
loop entry points remain compatible. Summaries use checked arithmetic;
reconcile net realized execution P&L plus net funding only when
available in the same quote currency. This is a component sum, not
total account P&L (open inventory, unallocated fees and valuation
effects remain separate). Disabled funding is explicit, not missing
historical evidence. No assertion of exchange funding rates or
actual exchange settlements.

## Report semantics and verification

The optional historical `funding` field records configured fixed rate
(None = disabled), observed passes when enabled (including passes
with no held leveraged positions), all resulting movements, and
per-symbol totals for symbols with movements. Explicit zero rates
record zero movements for eligible positions. A missing per-symbol
entry does not claim actual exchange funding was zero. Quote units
are never combined. Older reports deserialize with absent funding.
No extra persistent or in-memory settlement history for paper/live.

The ledger regression verifies exact signed credits/debits for
opposite positions, stable symbol order, mark/entry fallback,
positive/negative/zero rates and unchanged combined balance.
The historical gap regression exercises both legacy and causal
loops across two eight-hour boundaries with no intervening
observations, and verifies one actual settlement with distinct
scheduled and observation timestamps. The existing repeated
perpetual fixture verifies 0.1 USDT expense, -1.199 USDT realized
execution net, -1.299 USDT realized-plus-funding and equal closed
account equity change across ten runs; disabled funding is explicit.

Rust 1.99.0 locked offline serial 406 nonignored tests passed
(391 backtest, 15 paper), three external tests ignored.
All-target Clippy (-D warnings) for backtest, paper and live-trading,
format/diff checks passed. Full workspace CI and independent review
pending. Actual variable rates, exchange funding and complete
mark-to-market reconciliation are outside this slice. No exchange
accounts, orders or production databases accessed.

## Observed-rate replay extension (F03.05)

Register `observed_funding::ObservedFundingPolicy` in the historical runner's
`Registry` alongside a verified `DatasetManifest` and `EventLatencyPolicy`.
Each `FundingObservation` supplies symbol, venue, UTC eight-hour boundary,
publication time of the final rate, signed `rate_bps`, and positive
`settlement_price`. The retained `source_id` identifies the supplied evidence;
it does not authenticate an exchange source. The report retains the full
policy, so a result can be reproduced without guessing its rate inputs.

This mode requires unit-multiplier linear perpetuals, no external control,
and `CostModel::funding_rate_bps: None`. It rejects duplicate symbol/boundary
observations, out-of-scope instruments, rates outside ±10000 bps, future
publication times and missing exact boundary events. Every crossed boundary
must have an event: unlike legacy fixed-rate simulation, there is no gap
interpolation or single-payment approximation. Each held leveraged symbol
must have an observation at settlement; missing data is an error, never zero
funding or a fixed-rate fallback. Settlement occurs before order arrivals at
that boundary against the position held entering the event. Starting midway
through an interval does not fabricate a prior settlement.

The signed cash movement is `-signed_quantity * settlement_price * rate_bps /
10000` in quote currency. `ObservedSettlement` distinguishes its valuation
from a replay mark or entry-price fallback. Checked arithmetic rejects overflow,
nonzero payments rounded to zero, and balance precision loss; it prepares all
symbol movements and the new balances before applying any balance change.
Income, expenses and realized-plus-funding reconciliation use the same
existing report path. Neither Spot accounting nor paper/live funding changes.

Reproduce the synthetic, sealed historical fixture with
`cargo test -p apexes-backtest --test observed_funding -- --test-threads=1`
and unit edge cases with
`cargo test -p apexes-backtest --lib observed_funding -- --test-threads=1`.
The fixture includes long/short positions, positive and negative variable
rates, nonzero entry/exit fees, two boundaries, exact closed-account equity
reconciliation and missing-rate/gap/conflicting-policy rejection. It is
local methodology evidence, not verified external historical-rate provenance
or exchange qualification.

The variable-rate fixture also registers the leveraged reference policy and
compares only after both positions are closed. Starting from 1000 USDT, the
long pays 0.12 and receives 0.055 in funding; the short receives 0.12 and pays
0.055. With 0.21 total execution fees, terminal equity reconciles exactly to
1009.725 (long) and 989.855 (short). Repeated runs use a fixed replay namespace
and must produce identical canonical report fingerprints.
