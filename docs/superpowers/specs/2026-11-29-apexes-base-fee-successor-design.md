# F04.05 — Base-fee net-inventory successor

## Contract

Run two separately preserved managed Spot round trips with a buy of
1.001 BTC at 100 USDT/BTC, commission of 0.001 BTC, and sale of the
net 1 BTC at 110 with 0.11 USDT quote commission. Require actual
managed order, fill and terminal callbacks and a post-buy risk fill
and strategy position of exactly 1 BTC, with no owned base at closing.
The cash buy cost is 100.10 USDT and the exact net position cost
basis is 100.10 USDT/BTC. Actual ledger realized P&L is 9.90 USDT
before the sell quote fee; the fee-free shadow realizes 10 USDT
and retains 0.001 BTC with gross unrealized P&L of 0.01 USDT.

Require the two actual fee valuation decisions to be Base and Quote
respectively, with no missing or external fee valuations. Total
execution-valued fees are 0.21 USDT and closing-mark fees are 0.22
USDT, based on the independently scripted closing trade at 110.
Fee revaluation is 0.01 USDT. Net wallet gain per round trip is
9.79 USDT, reconciled as 10.01 gross marked P&L less 0.22 marked
fees. The shadow inventory is not owned inventory.

Require causal equity of 100000, 100009.90, 100009.90, 100009.79
for the first round trip and 100009.79, 100019.69, 100019.69,
100019.58 for the successor. Verify exact net opening allocation,
daily accepted volume of 2.001 BTC then 4.002 BTC, daily accepted
count of two then four, shared registered risk continuity,
independent progression receipts and durable successor requalification.

Refuse gross fee-free opening allocation before startup claim and
refuse closing fee evidence that incorrectly keeps execution valuation
at the closing mark (omitting revaluation), with FeeMismatch.
Preserve the independently selected coherent boundaries and claims.

## Arithmetic and scope

The initial attempted fixture bought 1 BTC and deducted 0.001 BTC,
then sold 0.999 BTC. The independently reconstructed ledger refused
Arithmetic because 100 / 0.999 has nonterminating decimal cost basis.
Do not weaken the production exact-arithmetic gate. The positive
fixture deliberately uses 1.001 BTC gross and 1 BTC net so cost basis
is exactly representable. General nonterminating cost-basis handling
remains open and needs a deterministic, independently checked rounding
contract, rather than an arbitrary tolerance.

Real PostgreSQL and managed local callbacks, mocked exchange evidence.
Same-day base/quote commission only, no external fee-token recovery,
authoritative funding provenance, separate loop-local risk restoration
or production restart authority.

## Verification

Rust 1.99.0 locked: all 251 OMS/EMS/live-trading tests passed against
disposable PostgreSQL, zero failures or ignored. Strict workspace
Clippy, formatting and diff checks passed. Full workspace build/test,
remote CI, independent review and real-service qualification remain
outstanding.

## Next

Specify deterministic nonterminating cost-basis handling with actual
ledger and independent execution economics comparisons. Preserve
fail-closed arithmetic refusal until a bounded, explicit rounding
contract has been independently qualified.
