# F04.05 — Rounded base sell commissions

## Contract

Extend the independent bounded rounded owned-inventory reference,
not the runtime ledger or startup admission logic. For a sale of
quantity q and native base fee f, require f >= 0 and q + f <= owned
inventory. Reject overspending before mutating the reference. Debit
q + f exactly; only q receives sale proceeds. Independently replay
the runtime order of rounding: compute sale gain and add it to
realized P&L, compute rounded basis times f, then subtract that
rounded loss. Do not combine operations before rounding.

The exact local sale residual is the absolute difference between
the realized change and exact sale proceeds less (q + f) times
the prior rounded basis. Include it in the cumulative checked
wide-integer residual budget. The fee debit reduces book value
without generating proceeds. Require the same flat economic
reconciliation and exact retained position/P&L comparisons.
Exact wallet cash-flow, fee attribution and gross shadow arithmetic
remain unchanged. Unsupported precision and rounded open inventory
remain refused. No runnable restoration or new admission authority.

## Qualified fixture

| Side | BTC quantity | USDT price | BTC fee | Owned BTC after fill |
|---|---:|---:|---:|---:|
| Buy | 1 | 100 | 0.001 | 0.999 |
| Partial sell | 0.5 | 110 | 0.0005 | 0.4985 |
| Final sell | 0.498 | 90 | 0.0005 | 0 |

The last commission consumes the final 0.0005 BTC. Actual ledger
basis remains 100 / 0.999 rounded by locked Decimal. Check actual
realized P&L after each sale with separately rounded fee-cost loss,
exact balances, and exact independent closing attribution. Sale
proceeds less acquisition cost equal -0.18 USDT; closing wallet
999.82 USDT from 1000. The gross shadow has 0.002 BTC at basis
100 and gross realized P&L 0.02 USDT. Execution-valued fees 0.2
USDT, closing-mark value at 90 equals 0.18 USDT; marked gross
P&L minus marked fees equals net wallet change.

Reject negative fee, excessive fee debit even when sale principal
fits, rounded intermediate open inventory, changed realized P&L
omitting the final fee loss, and changed closing owned quantity.
Direct reference test verifies invalid debits leave quantity and
residual budget unchanged, and a changed realized value outside
the residual bound refuses qualification.

## Verification and scope

The three-fill case is tested against actual PortfolioLedger and
the independent rounded reference, not managed execution.
All 262 OMS/EMS/live-trading tests passed with disposable PostgreSQL,
zero failures or ignored; strict workspace Clippy, formatting
and diff checks passed on Rust 1.99.0 locked. Existing managed
successor regression tests pass. Full workspace build/test,
remote CI, independent review and real-service qualification
remain outstanding.

## Next

Exercise native base sell fees in a managed PostgreSQL-backed
rounded flat cycle and successor, verifying conservative base-fee
reservation and independent commission evidence, causal risk and
equity observations and durable progression-bound receipts.
