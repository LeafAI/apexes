# F04.05 — Managed native sell-fee successor

## Contract

Exercise two independently preserved managed rounded Spot histories
with a base-fee purchase, native-fee partial sale and final sale whose
commission consumes the last owned inventory.

| Side | BTC quantity | USDT price | BTC commission | Owned BTC |
|---|---:|---:|---:|---:|
| Buy | 1 | 100 | 0.001002 | 0.998998 |
| Sell | 0.5 | 110 | 0.0005 | 0.498498 |
| Sell | 0.498 | 90 | 0.000498 | 0 |

Program mock commission evidence with a 0.001002 rate for the buy,
then a 0.001 rate and possible BTC discount asset for both sells.
The final managed reservation covers principal plus possible fee
exactly (0.498 * 1.001 = 0.498498 BTC). The fixture adjusts the fee
split from the earlier ledger-only case to make this conservative
reservation exactly representable, without relaxing any gate.
Existing OMS tests refuse possible base discount fees consuming
unowned inventory.

Independent quote wallet deltas after each fill are -100, -45,
-0.18 USDT. Exact economic loss is 0.18 USDT per run. Independently
qualify rounded basis 100 / 0.998998 and the actual sequential sale
gain and base fee loss; compare exact retained P&L. Gross shadow
retains 0.002 BTC at entry 100, realized P&L 0.02 USDT.
Execution-valued fees 0.20002 USDT, closing mark at 90 gives 0.18
USDT and revaluation -0.02002. Verify all three actual base fee
decisions and no missing or external fees.

## Causal progression and succession

Send observations after actual terminal callbacks. Require six
equity samples with applied fill prefixes 0, 1, 1, 2, 2, 3 and
deltas from opening equity 0, 9.88978, 9.88978, -0.13518,
-0.13518, -0.18 USDT. Risk-fill inventories and observation prefixes
1, 3, 5 must match. Reproduce prior acceptance, market and equity
callbacks independently. Daily accepted count progresses three to
six; cumulative accepted volume 1.998 to 3.996 BTC.

First run closes 99999.82 USDT from 100000, successor closes
99999.64 USDT. Require exact net opening allocation, disjoint
execution identities, matching prior closing and next opening
registered risk, independently qualified wallet and progression
witnesses and durable successor receipt requalification. Refuse
gross opening allocation and omitted fee revaluation without
changing the boundaries or one-time startup claims.

## Verification and limitations

All 263 OMS/EMS/live-trading tests passed against disposable
PostgreSQL, zero failures or ignored; strict workspace Clippy,
formatting and diff checks passed with Rust 1.99.0 locked. The
managed callbacks are actual, exchange evidence mocked. Full
workspace build/test, remote CI, independent review and real-service
qualification remain outstanding. No production arithmetic,
admission or runnable restoration changes.

## Next

Specify and independently qualify rounded open inventory and
remaining book cost in read-only inspection, including accumulated
economic residual reconciliation. Preserve flat-only successor
admission and all existing startup authority gates.
