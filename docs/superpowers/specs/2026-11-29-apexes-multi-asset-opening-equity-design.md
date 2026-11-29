# F04.05 — Multi-asset opening equity preview

## Contract

The ordinary cold-start loop still cannot seed the risk mark map
from multiple pre-start observations. Do not treat independently
selected pre-start prices as proof of actual runtime consumption.

Expose a read-only receipt-bound
`inspect_multi_asset_opening_equity_preview` that first independently
qualifies the actual transition (opening and closing collection
receipts, allocation, execution journal, observation boundary,
ledger and strategy evidence). Then verify the independently
selected `OpeningObservationEvidence` over the supplied pre-start
records. It must bind the same owner, exact predecessor checkpoint
and instrument scope, and start strictly before the five-minute
checkpoint lookback, using the existing observation receipt clock
and availability validation.

The supported scope is bounded Binance Spot instruments, one
common quote of record, unique symbols and distinct base assets;
no cross conversion or ambiguous instrument selection is inferred.
Bound instrument and asset counts, observation count and numeric
inputs. Use the independently selected opening allocation, not
the entire wallet as inferred strategy-owned holdings. Require
actual zero applied fills at the first sample, its matching
observation ordinal and exact retained nonzero balance rows.

Reconstruct only an isolated counterfactual mark map from actual
MarkPrice events in the selected opening history, preserving source
order, original source time, positive bounded prices and refusal
of conflicting equal-time observations. Require all nonzero
nonquote allocated assets to have fresh marks at the predecessor
checkpoint, then apply the selected actual first observation and
require complete fresh coverage again at the first equity sample.
The five-minute age bound is inclusive. An actual first event
cannot repair incomplete pre-start coverage. Quote assets have
unit valuation; zero balances require no price. Do not use trade
prints, reporting prices, missing mark fallbacks or future events.

Calculate each exact balance-times-mark and the exact sum with
the existing independent checked decimal arithmetic. Return sorted
first equity inputs, original source timestamps, first observation
time and exact first valuation together with the separate retained
actual first sample. Numeric equality is informational only; the
preview is not a risk progression witness, restoration state,
funding proof or startup permit.

## Independent verification

An actual isolated PortfolioLedger with 1 BNB, 4 BTC and 1000 USDT
has a cold first sample with BTC mark 110, BNB unmarked, quote
unmarked, valuation 1441 USDT. The independently selected pre-start
history contains BTC mark 100 and BNB mark 300; the actual first
BTC event replaces 100 with 110. The counterfactual first inputs
are BNB 1 at 300, BTC 4 at 110, USDT 1000 unmarked, total 1740 USDT.
Source timestamps identify the original BNB observation and first
BTC observation. The exact actual ledger application qualifies,
but its cold risk equity replay refuses EquityMismatch.

Rehashed histories with missing BNB or BTC, a stale checkpoint
mark, a mark expired at the first sample, and a zero mark refuse.
Altered records against the selected digest, changed retained
balance and a nonzero first applied-fill count refuse. A numerically
matching hypothetical sample does not make actual cold replay
qualify. Existing per-sample freshness checks are unchanged.

## Scope and verification

The new reference is exercised at unit level against actual ledger
evidence and independently built observation receipts. The public
receipt-bound entry point must next be exercised in a managed
multi-asset PostgreSQL-backed boundary. No change to actual live
mark initialization, risk callbacks, execution admission, flat-only
successor admission or runnable restoration. The preview is not
proof of exchange-source completeness or authentic external funding.

268 OMS/EMS/live-trading tests with disposable PostgreSQL, zero
failures or ignored; strict workspace Clippy, formatting and diff
checks with Rust 1.99.0 locked. Full workspace build/test, remote CI,
independent review and real-exchange qualification remain open.

## Next

Exercise the public preview with actual managed multi-asset
wallet and retained first sample, independently selected pre-start
history and durable receipt reinspection. Require preview
qualification while actual cold risk progression refuses, including
missing and stale opening marks. Keep all startup gates unchanged.
