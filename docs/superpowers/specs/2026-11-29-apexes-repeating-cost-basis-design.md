# F04.05 — Bounded repeating cost basis

## Contract

The runtime uses rust_decimal 1.42.1, a signed 96-bit mantissa and at
most 28 decimal places. Recovery must not simply trust the runtime's
rounded values or accept a configurable numerical epsilon.

Preserve the original exact P&L path. Only when its first acquisition
for a symbol has a positive base-asset fee and fails exact arithmetic
may the read-only independent fee-bearing P&L replay try a bounded
integer reference. Use checked i128 scaling and long division, maximal
representable scale and nearest-even rounding. Refuse overflow,
nonzero underflow and unsupported intermediate precision. Require the
next fill for that symbol to liquidate the full net quantity, with no
base-asset sell fee, and refuse additional fills after the rounded
close. Rounded open inventory, additional purchases and partial
liquidations remain refused.

Compute the realized result from the independently rounded basis,
exact representable price difference and independently rounded
product. Also calculate the exact economic sale proceeds less the
original acquisition cost. Require the residual to satisfy

    2 * |realized - economic| <= quantity * basis_ULP + realized_ULP

using checked integer scaling, where each ULP is the unit of the
decimal scale selected by the reference. This bound follows from
the two nearest-even rounding operations; it is not a tolerance for
retained evidence. Compare the retained basis and realized P&L
exactly to the reference. Continue exact wallet cash-flow, fee
attribution, gross shadow accounting, causal equity and risk-state
comparisons and isolated ledger application. This is historical
inspection only; do not grant any startup authority.

## Qualified fixture

Buy 1 BTC at 100, deduct 0.001 BTC, then sell 0.999 BTC at 110
and pay 0.10989 USDT. Independently rounded owned basis is
100.10010010010010010010010010, realized owned P&L 9.89, and exact
net wallet gain 9.78011 USDT. Fees at execution are 0.20989 USDT;
at closing mark 0.21989 USDT. Fee-free shadow owns 0.001 BTC for
attribution only, not actual inventory. The first run closes
100009.78011 USDT and its successor closes 100019.56022 USDT.
Verify the existing durable progression and successor receipts,
one-time claims, causal equity and disjoint executions.

Tests require independent reference parity with the locked Decimal
implementation, midpoint ties, overflow/underflow refusal, exact
rejection of one-digit retained basis/P&L changes and refusal of
rounded partial close, additional purchase, base-fee sell or open
inventory. Existing fee-free exact-arithmetic checks remain unchanged.

## Verification and limits

All 255 OMS/EMS/live-trading tests passed with disposable PostgreSQL;
strict workspace Clippy, formatting and diff checks passed with
Rust 1.99.0 and locked dependencies. Full workspace build/test,
remote CI, independent review and real-service qualification remain
outstanding. Managed local callbacks and mocked exchange evidence;
no authoritative external data or runnable risk/ledger restoration.

## Next

Specify and independently qualify accumulated rounding across multiple
acquisitions and partial liquidation, including deterministic
rounding propagation and exact economic reconciliation. Keep the
existing fail-closed scope until separately qualified.
