# Performance-evaluation methodology (F03.05)

This note reconciles the performance fields emitted by historical replay. It
separates realized trading economics, funding cash, synthetic references, exit
attribution, and caller-selected periodic equity statistics. These quantities
answer different questions and must not be treated as interchangeable.

## Metric surfaces

| Surface | What it measures | Important boundary |
| --- | --- | --- |
| `BacktestReport.execution_performance` | Realized closing-fill economics by symbol in that instrument's quote currency | Uses reducing slices only; net realized includes allocated entry and exit fees but excludes funding |
| `BacktestReport.funding` | Simulated funding movements, settlement count, and per-symbol totals | `net_realized_plus_funding` is net realized plus quote-currency funding; it excludes unrealized value and unallocated entry fees |
| `BacktestReport.benchmark` | An opt-in single-instrument reference comparison | The leveraged reference is synthetic fixed-unit, long-only linear buy-and-hold, not constant-leverage rebalancing or an executable strategy |
| `BacktestReport.execution_performance.*.exit_attribution` | Execution origin and declared strategy motive for each reducing slice | Origin and motive are independent; missing or ambiguous motive is `unknown` |
| `scripts/evaluate_periodic_equity.py` | Caller-selected fixed-cadence simple-return and drawdown statistics | It consumes digest-pinned exact report bytes and regular samples; it does not establish source completeness or economic suitability |

Quote amounts remain in each instrument's own quote currency. Do not add
USDT, USD, USDC, or other quote-denominated values without an independently
specified conversion source, timestamp, and methodology. A missing or
unsupported result is unavailable, not a zero-cost or zero-return observation.

## Realized execution and funding reconciliation

Execution performance walks accepted fills in occurrence order and allocates
the weighted-average entry quantity and entry fees proportionally to each
reducing fill slice. A flip records only the quantity that closes the prior
position; the newly opened remainder is not counted as a close. The close
record retains fill ID, time, execution origin, motive, closed quantity,
allocated entry and exit fees, and gross and net realized P&L.

The close-origin categories describe how the fill occurred: strategy,
resting, EMS, liquidation, or de-risking. They do not express why the strategy
wanted to exit. The optional `Strategy::exit_motive` hook is sampled once when
the intent is captured. Its declaration follows authoritative intent/order/
parent/child correlation to resulting fills. Motives are never inferred from
price movement, order type, profitability, or execution origin. The default
for legacy strategies, missing correlation, or ambiguous correlation is
`unknown`; liquidation and de-risking fills do not inherit a strategy motive.

Funding is accounted separately from close economics. `FundingReport` records
the simulated balance delta in quote currency, the rate, position quantity,
valuation price and price source for each settlement. Its
`net_realized_plus_funding` is exactly `net_realized + net_funding` when both
components are available in the same quote currency. It is not total account
return and does not add unrealized P&L or unallocated entry fees.

Observed final-rate context and actual simulated settlement are distinct.
The strategy-facing observed context is only available at the exact supplied
settlement boundary; `estimate_payment` is a hypothetical calculation, not a
ledger movement. The replay's settlement pass applies the supplied rate and
settlement mark to the open position and records the resulting cash movement.
The boundary-only availability contract is deliberately conservative: it
prevents a historical final rate from being used before its settlement
boundary, but does not prove the exchange's actual publication instant.

## Leveraged reference definition

`LeveragedBenchmarkPolicy` produces a synthetic fixed-unit, long-only, linear
buy-and-hold reference over the verified single-instrument replay horizon.
Starting quote capital is multiplied by configured leverage to obtain opening
notional; units are fixed as opening notional divided by the first eligible
trade price. The reference does not rebalance to maintain constant leverage.

The reference subtracts explicit entry and exit cost assumptions in basis
points of opening and closing notional. Its optional holding charge is applied
to opening notional using elapsed UTC milliseconds on an ACT/24h basis. These
are configured assumptions, not observed exchange fees, observed funding,
or executable fills. The reference does not simulate liquidation. If its
synthetic equity is exhausted at an observed path point, the reference is
unavailable; a later price recovery cannot restore availability.

A strategy comparison is emitted only when the strategy equity curve covers
the verified replay horizon and final equity reconciles to quote-valued fills,
fees, and recorded funding. The reference's own return is distinct from the
unleveraged underlying price return. The fixed-unit policy does not claim to
represent a perpetual contract's maintenance margin, funding schedule,
mark-price liquidation, rebalancing, slippage, market impact, or order-book
execution.

## Fixed-cadence equity statistics

The optional offline evaluator in `scripts/evaluate_periodic_equity.py`
addresses a different limitation: event-driven marks do not establish a daily
or other fixed-cadence return series. It accepts a caller-selected equity
curve with an exact SHA-256 commitment and an explicit integral-second
sampling cadence. An optional reference curve requires its own digest and
exactly matching sample instants.

It refuses gaps, duplicate or regressing timestamps, nonpositive equity,
unequal reference horizons, unsupported cadence, and unsupported clock
fields. It does not sort, interpolate, resample, infer exchange calendars, or
fill missing periods. Period returns are simple returns `(E1 - E0) / E0`.
Reported statistics include total return, Bessel-corrected sample volatility,
Sharpe relative to a caller-specified constant per-period target, target
Sortino, maximum sampled drawdown, and optional paired-reference tracking
error and information ratio. Optional annualization uses 365 calendar days
per year; it is a convention, not an exchange trading-year assertion.

The evaluator cannot establish that the selected equity series is complete,
free of external cash flows, source-authentic, or economically comparable to
the reference. The caller must establish compatible units and suitable flow
adjustment before interpreting the statistics as investment returns. These
statistics do not upgrade the provenance or execution claims of the source
report.

## Historical funding evidence and remaining qualification

The retained historical evidence includes exact Binance USDⓈ-M funding
responses and independent mark-price boundary candles, plus a separately
retained OKX BTC-USDT-SWAP funding source and mark-price candles. Offline
verifiers check exact bytes, response digests, request identity, retrieval
windows, settlement boundaries, mark-price ranges, signed funding cash, and
fixed-unit benchmark identities. They independently validate the retained
bytes and arithmetic; they do not prove upstream authorship or completeness.

The Binance and OKX historical funding schemas provide settlement time and
final rate data but no distinct final-rate publication timestamp. Their
retrieval windows describe when the response bytes were collected, not when
the final rate first became knowable. The existing no-lookahead rule therefore
admits a historical final rate at its settlement boundary only and makes no
pre-boundary availability claim. This is a conservative replay assumption,
not evidence of the actual exchange publication instant.

## Verification map

- `crates/apexes-backtest/tests/observed_funding.rs` — long/short observed
  funding cash, benchmark reconciliation, and the end-to-end exit-motive
  attribution path using the same sealed replay report.
- `crates/apexes-backtest/tests/leveraged_benchmark.rs` — fixed-unit sizing,
  explicit reference costs, freshness, precision, and collateral refusal.
- `crates/apexes-backtest/src/execution_performance.rs` — close-slice and fee
  allocation, origin/motive independence, and legacy report defaults.
- `docs/funding-provenance.md`, `scripts/verify_funding_provenance.py`, and
  `scripts/verify_okx_funding_provenance.py` — retained Binance and OKX
  historical-source evidence and independent offline verification.
- `docs/superpowers/specs/2026-12-04-apexes-fixed-cadence-equity-evaluation.md`
  — fixed-cadence statistics, selection contract, and limitations.

F03.05 remains **In Progress**. The arithmetic, source-byte review, and
cross-surface accounting can be independently tested, but neither historical
venue currently supplies a distinct final-rate publication timestamp. The
boundary-only availability assumption still needs explicit methodology
approval or stronger contemporaneous publication evidence before the
no-lookahead question can be considered closed. This note does not declare
production qualification or mark the feature complete.
