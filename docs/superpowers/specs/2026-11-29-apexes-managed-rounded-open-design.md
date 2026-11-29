# F04.05 — Managed rounded open inventory

## Contract

Exercise the native sell-fee rounded inventory cycle up to the
partial liquidation rather than the final sale. Require actual
managed order, fill and terminal callbacks, independently collected
wallet evidence, independent closing position evidence, exact
fee decisions and causal receipt-bound risk progression.

| Side | BTC quantity | USDT price | BTC fee | Owned BTC |
|---|---:|---:|---:|---:|
| Buy | 1 | 100 | 0.001002 | 0.998998 |
| Sell | 0.5 | 110 | 0.0005 | 0.498498 |

The remaining rounded basis is 100 / 0.998998, and realized
P&L is the separately rounded partial sale gain less base fee
book cost. Opening 100000 USDT closes with 99955 USDT and
0.498498 BTC. The gross shadow holds 0.5 BTC at basis 100,
realized P&L 5 USDT; native fees 0.001502 BTC have execution
value 0.1552 USDT and closing value 0.16522 at 110.
Closing equity is 100009.83478 USDT; independently reconcile
gross marked economics net of commissions.

Require four equity samples with applied-fill prefixes 0, 1, 1, 2
and values 100000, 100009.88978, 100009.88978, 100009.83478.
Verify risk-fill owned quantities 0.998998 and 0.498498 and fill
observation prefixes 1, 3. Registered limits record two accepted
orders, 1.5 BTC volume. Reopen the durable progression witness and
compare fresh qualification. Reject omitted fee revaluation.

## Successor refusal

In a separate disposable PostgreSQL schema, preserve the exact
predecessor checkpoint and independently collect the same opening
wallet and tracked allocation. Execute a no-order cold comparison
run without inferring any strategy-owned position from account
inventory. Independently qualify both receipt-bound transitions.
The successor inspection must specifically return Inventory, not
an unrelated identity or wallet error. Both original boundaries
and their one-time claims remain unchanged.

The no-order comparison run lacks a causal opening mark for its
nonzero BTC wallet. Its independent risk progression must refuse
with EquityMismatch. This test therefore proves receipt-bound
transition successor refusal, not a fully qualified progression-
bound successor pair. A mark-only attempt did not produce a
quiescent checkpoint. Do not weaken checkpoint or equity gates.

## Verification and scope

All 266 OMS/EMS/live-trading tests passed with disposable PostgreSQL,
zero failures or ignored; strict workspace Clippy, formatting and
diff checks passed with Rust 1.99.0 locked. Actual managed callbacks
use mocked exchange evidence. No production arithmetic, startup
admission or restoration authority changes. Full workspace build/test,
remote CI, independent review and real-service qualification remain
outstanding.

## Next

Qualify independently selected causal opening valuation marks
for nonzero tracked wallet assets in managed no-order risk
progression. Preserve exact first equity comparisons and refusal
of missing/stale marks, flat-only successor admission and all
existing startup authority gates.
