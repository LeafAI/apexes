# F04.05 — Accumulated cost-basis rounding

## Contract

Extend the bounded repeating-basis reference, not the runtime ledger
or startup admission logic. The original exact owned P&L path remains
the default. A first base-fee acquisition that fails exact arithmetic
may enter the independent rounded path. This single inventory cycle
may contain subsequent buys and partial sales and must end flat.
Additional fills after the rounded close, a base-fee sale, rounded
open inventory, unsupported precision, overflow and nonzero underflow
remain fail-closed. Gross shadow accounting and cash flows remain
subject to the original exact arithmetic checks.

Use checked signed i128 wide decimal intermediates with integer
nearest-even rounding, the locked Decimal mantissa and scale envelope.
Independently replay the runtime's rounded book-cost multiplication,
addition and average division on acquisitions, and price difference,
gain multiplication and accumulated realized addition on sales.
Reject unsupported intermediate precision rather than approximating
or trusting retained state.

For each acquisition, with prior and next rounded book values B and
B' and exact new cost C, retain the absolute local residual

    |B' - B - C|.

For a sale, with exact proceeds P, sold quantity q, rounded prior
basis a and realized change R, retain

    |R - (P - q*a)|.

Book-value changes telescope over the completed flat cycle. The
absolute difference between cumulative independently rounded realized
P&L and exact proceeds less acquisition costs must be no greater than
the sum of these independently calculated absolute local residuals.
Compute all residuals and the bound with checked wide integers, not
a configurable epsilon. The retained closing basis and P&L must
still equal the independently computed rounded reference exactly.
Quote fees remain separately attributed and debited from the wallet.

## Qualified fixture

Apply actual PortfolioLedger fills: buy 1 BTC at 100 with 0.001 BTC
fee, buy 1 BTC at 102 with 0.001 BTC fee, sell 0.5 BTC at 110 with
0.055 USDT fee, and sell the remaining 1.498 BTC at 90 with 0.13482
USDT fee. This covers repeated acquisitions, partial profit and a
loss-making final sale. Exact economic proceeds less acquisition
cost are -12.18 USDT; net wallet change is -12.36982 USDT, closing
987.63018 from 1000 USDT. Owned inventory closes flat. The shadow
average remains exactly representable.

Independently compare actual retained P&L, basis and fee attribution.
Refuse altered basis or P&L and all intermediate rounded open
boundaries. Exercise nonzero local rounding residual and reject a
manually altered realized result outside the exact accumulated bound.

## Verification and scope

All 257 OMS/EMS/live-trading tests passed against disposable
PostgreSQL, zero failures or ignored; strict workspace Clippy,
formatting and diff checks passed on Rust 1.99.0 with locked
dependencies. The new four-fill case uses actual PortfolioLedger
application in a unit test, not managed execution; existing managed
PostgreSQL successor regression tests also pass. Full workspace
build/test, remote CI, independent review, authoritative exchange
evidence and real-service qualification remain outstanding.

## Next

Exercise the four-fill accumulated rounding cycle through managed
PostgreSQL-backed execution and durable progression-bound successor
qualification, including actual risk and causal equity handoffs.
No runnable ledger/risk restoration or new admission authority.
