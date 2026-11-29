# F04.05 — Managed accumulated-rounding successor

## Contract

Exercise the four-fill accumulated-rounding cycle in two independently
preserved PostgreSQL schemas using actual managed strategy, order,
fill and terminal callbacks. Each run uses mocked exchange fills:

| Side | BTC quantity | USDT price | Commission |
|---|---:|---:|---|
| Buy | 1 | 100 | 0.001 BTC |
| Buy | 1 | 102 | 0.001 BTC |
| Sell | 0.5 | 110 | 0.055 USDT |
| Sell | 1.498 | 90 | 0.13482 USDT |

The second buy is a limit order at 102 because the mock market-buy
cap is fixed at 100; do not relax the managed reservation gate.
Require independently programmed net exchange inventory after each
fill of 0.999, 1.998, 1.498 and zero BTC and quote deltas of -100,
-202, -147.055 and -12.36982 USDT.

Each run realizes an exact economic loss before quote fees of
12.18 USDT and net wallet loss of 12.36982 USDT. Require actual
rounded basis and realized P&L to match the independent reference
and locked runtime operation sequence exactly. The fee-free shadow
retains 0.002 BTC with entry 101 and realized P&L -11.978 USDT.
Execution-valued fees are 0.39182 USDT; closing mark fees are
0.36982 USDT at 90; fee revaluation is -0.022 USDT. Verify all
four actual fee decisions, no missing or external fees, and exact
net marked economics.

## Causal progression and succession

After each actual terminal callback, send a mark observation and
the next trade observation (except after the final close). Require
eight causal equity samples at applied-fill prefixes
0, 1, 1, 2, 2, 3, 3, 4 with deltas from opening equity
0, 1.898, 1.898, 17.78, 17.78, -12.235, -12.235, -12.36982.
Require actual risk-fill quantities and fill observation prefixes
1, 3, 5, 7. Each run has four accepted orders and 3.998 BTC
accepted volume, with daily capacity eight; at the successor close
require eight accepted orders and 7.996 BTC cumulative volume.
The registered risk checker uses independently scripted prior
acceptance, market and equity callbacks, not copied snapshots.

First run opens at 100000 USDT and closes 99987.63018 USDT.
The successor opens at that exact net allocation, preserves the
selected prior checkpoint in its separate store and closes
99975.26036 USDT. Independently qualify both wallet collections,
transition and progression witnesses and risk handoffs. Require
disjoint client, exchange order and trade identities. Persist and
reopen the successor receipt; compare fresh qualification, refuse
overwrite and wrong digest. Refuse gross fee-free opening allocation
before claim and omitted fee revaluation; preserve both coherent
boundaries and original one-time startup claims.

## Verification and limits

All 258 OMS/EMS/live-trading tests passed with disposable PostgreSQL,
zero failures or ignored. Strict workspace Clippy, formatting and
diff checks passed on Rust 1.99.0 with locked dependencies.
Actual managed local callbacks but mocked exchange evidence. Full
workspace build/test, remote CI, independent review, authoritative
exchange evidence and real-service qualification remain outstanding.
Rounded open inventory, interleaved reacquisition coverage, external
fee-token qualification and production ledger/risk restoration remain
open. No changes to production admission or recovery authority.

## Next

Qualify interleaved partial liquidation followed by another acquisition
and final close with independent accumulated book-cost residuals and
actual ledger parity. Keep unsupported arithmetic fail-closed.
