# F04.05 — Receipt-bound seeded execution equity

## Contract

Expose a separate inspection-only seeded execution equity API.
Independently qualify the actual receipt-bound transition and
the selected opening mark receipt, including the exact opening
collection, tracked allocation, instrument scope and pre-start
observation history. The actual transition already verifies
independent terminal evidence, cash flow, fee-bearing P&L,
conversion scope, journal application order and final ledger.
Read the fills and durable observation capture from the same
selected coherent journal snapshot. Do not accept an independent
second fill journal from the caller.

The isolated projection retains the requalified pre-start risk
marks and original source timestamps. Start the execution ledger
from the exact independently qualified allocation, not historical
trade-price conversion windows. Pre-start risk mark initialization
does not imply fee conversion, execution or inventory state
initialization. Require Binance Spot, the existing bounded numeric
envelope, positive quantities and prices, nonnegative fees,
nonleveraged fills and scoped symbols. Accept only zero,
base-asset or quote-asset commissions. Nonzero third-asset fees
remain outside the narrow seeded execution contract.

Require positive order and fill counts, exact fill count and
explicit complete fill application prefixes, complete nonempty
retained equity sample coverage and first observation strictly
after opening collection. Validate the retained sample ordinals,
funding boundaries and applied-fill counts. Apply fills by
retained prefix identity and application order, not journal
retrieval order, consuming only the observations available at
each prefix. Require each fill exactly once. Recompute every
sample's exact balance rows and mark valuation with fresh causal
marks; compare the actual retained balance rows without requiring
equal counterfactual and actual mark values. Consume the closing
suffix of fills and observations and compare the complete
reconstructed final ledger to the retained ledger. Any refusal
returns no partial history.

Return the opening mark receipt and actual transition digests,
exact sample cursors, projected inputs, source provenance and
equity alongside the actual retained samples. No runnable
ledger, risk state, actual mark-consumption claim, or restoration
permit is produced. Existing no-order and cold-progression
admission rules are unchanged.

## Evidence

Extend the deterministic multi-asset fixture: 1 BNB, 4 BTC and
1000 USDT, with pre-start marks BNB 300 and BTC 100. Apply BTC
mark 110, then buy 1 BTC at 100 with 0.10 USDT fee, then BTC
mark 120, then sell 0.5 BTC at 110 with 0.0005 BTC fee and
BNB mark 310. Exact balances move from 4 BTC / 1000 USDT to
5 BTC / 899.90 USDT to 4.4995 BTC / 954.90 USDT, retaining
1 BNB. Seeded equity samples are 1740, 1799.90 and 1804.84;
the actual cold samples are 1441, 1500.90 and 1804.84.
Compare independent mark source timestamps and final ledger.
Reversed journal retrieval order must give the same result.
Altered balance rows, duplicate prefix identities, missing
prefix evidence, mismatched fill counts and nonzero third-asset
fees refuse. The original fixture included an unrelated third
fill; trim it to the selected two-fill history rather than
relaxing complete application coverage.

The managed no-order fixture additionally verifies the new
execution API refuses an execution-free boundary. Positive
managed execution coverage is the next step; the deterministic
fixture is not a claim of actual live application.

## Verification and limits

270 OMS/EMS/live-trading tests with disposable PostgreSQL,
zero failures or ignored; strict workspace Clippy, formatting
and diff checks with Rust 1.99.0 locked. Exchange and market
evidence mocked; full workspace build/test, remote CI,
independent review and real-exchange qualification remain
outstanding. No runtime initialization, successor gate change
or risk-state restoration is implemented.

## Next

Exercise positive independently preserved managed multi-asset
executed histories through the public seeded execution API
with native/quote-fee fills, exact cash-flow and sample
comparison, durable receipt reinspection and explicit refusal
of actual cold risk progression. Preserve all existing gates.
