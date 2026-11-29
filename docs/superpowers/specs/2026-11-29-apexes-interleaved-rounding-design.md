# F04.05 — Interleaved rounded reacquisition

## Contract

Qualify the existing bounded rounded inventory reference when a
partial sale precedes the next buy. Compare the actual runtime basis
after reacquisition to the independent reference, ensure prior realized
P&L is not reset, retain the cumulative exact local residual budget
and require flat economic reconciliation. Rounded open inventory
and unsupported arithmetic remain refused. No production arithmetic
or startup admission change is needed.

Two separately preserved managed Spot histories execute:

| Side | BTC quantity | USDT price | Commission |
|---|---:|---:|---|
| Buy | 1 | 100 | 0.001 BTC |
| Sell | 0.5 | 110 | 0.055 USDT |
| Buy | 1 | 103 | 0.001 BTC |
| Sell | 1.498 | 90 | 0.13482 USDT |

Use a limit at 103 for the second buy to respect the mock gateway's
fixed market-buy cap. The price deliberately makes the gross shadow
basis exactly 102; its arithmetic remains exact, while the owned
basis requires rounding. Independently script net inventory after
each fill as 0.999, 0.499, 1.498 and zero BTC and quote deltas of
-100, -45.055, -148.055 and -13.36982 USDT.

Each run has exact sale proceeds less acquisition costs of -13.18
USDT and net wallet change -13.36982 USDT. Require actual retained
basis and realized P&L to match the independent reference exactly.
Gross shadow realized P&L is -12.976 USDT, with 0.002 BTC shadow
inventory (not owned) at entry 102. Execution-valued fees 0.39282,
closing-mark-valued fees 0.36982 and revaluation -0.023 USDT.
Verify each base and quote fee decision and net marked economics.

## Causal succession

Each run uses actual managed terminal callbacks and independently
scripted subsequent observations. Eight equity samples at applied
fill prefixes 0, 1, 1, 2, 2, 3, 3, 4 must have deltas from opening
equity 0, 9.89, 9.89, 6.342, 6.342, -13.235, -13.235, -13.36982.
Require actual risk-fill inventory projections and fill observation
prefixes 1, 3, 5, 7. Independently reproduce prior acceptance,
market and equity callbacks rather than copying a risk snapshot.
Daily accepted count progresses four to eight and volume 3.998 to
7.996 BTC. Require disjoint execution identities, exact matching
opening and prior closing registered risk, separately qualified
progression witnesses and durable successor receipt requalification.

First run opens 100000 and closes 99986.63018 USDT. The successor
opens at that exact allocation and closes 99973.26036 USDT. Refuse
the gross fee-free opening allocation and omitted fee revaluation,
preserving both boundaries and one-time startup claims.

The direct rounding reference test checks preserved partial realized
P&L and nondecreasing residual budget at reacquisition, exact
economic reconciliation and rejection of an altered realized result
outside that bound. Intermediate rounded open boundaries refuse.

## Verification and scope

All 260 OMS/EMS/live-trading tests passed with disposable PostgreSQL,
zero failures or ignored. Strict workspace Clippy, formatting and
diff checks passed on Rust 1.99.0 locked. Managed local callbacks with
mocked exchange evidence only. Full workspace build/test, remote CI,
independent review and real-service qualification remain outstanding.

## Next

Specify and independently qualify base-asset sell commission within
a rounded partial liquidation followed by a flat close, accounting
for the native inventory fee debit and realized cost-basis loss.
Preserve fail-closed unsupported arithmetic and rounded open
inventory, exact wallet and gross shadow checks, and existing startup
authority gates.
