# V7 settled fill accounting and close-equity diagnostics (#1194)

This MVP extends the existing terminal-receipt lifecycle, not the order
path. The same positive, session-bound, durably committed full terminal
receipt is validated against exact order identity, signed position and
reconciled wallet before any new accounting is committed. The cumulative
ledger is validated on a copy alongside the local position basis, with
checked Decimal arithmetic. Realized P&L and USDT fees come only from
those fills. It checks startup wallet + realized - fees against the
reconciled wallet; the ledger and existing lifecycle state publish
together after the existing callback seam. Zero-fill cancellations do
not change the ledger. Rejected, duplicate or incomplete terminal
evidence cannot change the totals.

A position episode begins from the wallet just before the first opening
fill, survives partial reductions and closes only when signed position
returns to zero. The closing wallet difference includes the original
opening fee and every subsequent realized amount and fee. A negative
closed net activates a 12-hour cooldown measured from the actual closing
fill, not a fabricated next-bar execution; later wins cannot shorten
that cooldown. This is an explicit native diagnostic timing convention.

A separate in-session V7 tracker exposes a completed-mark close-equity
estimate based on the verified wallet and local fill-derived average
entry. Signed position times (completed mark close - local average entry)
is a model of unrealized P&L, not exchange equity, liquidation or
spendable collateral. Peak starts at the original startup wallet. A
close-equity drawdown >=10 USDT sets a sticky lock. The lock and
cooldown are reported, not connected to an execution or reduction path.

The diagnostic accepts only the same owned BTCUSDT isolated 2x session,
quiet private stream, no pending order or attempt, and a bounded
reconciled account observation matching the lifecycle projection.
The original session must begin tracking before any committed fills.
Only the latest complete mark interval captured within 30 seconds of
its boundary is eligible. The actual evaluation occurs after capture,
never at the historical close. A fill at or after the boundary cannot
be used to backdate exposure. A duplicate or regressing close refuses;
a skipped interval permanently interrupts the in-memory tracker.
Missing account or mark evidence is not repaired retrospectively.
A subsequent interval cannot silently reset the peak or risk lock.

The existing owned settlement gate still refuses funding and other
unreconciled private changes. Public settled rates are not account
payments. Funding is explicitly unsupported and the authenticated
funding total is null, not zero; exchange-equity verification and
live-execution authorization are always false. No new private endpoint,
order, automatic close, runtime registration or recovery path exists.
The account observation is cached and bounded (30 seconds) and may
expire before another interval. The diagnostic cannot refresh it.

Remaining MVP prerequisites: account-wide bounded income evidence
(including funding with position and wallet reconciliation), fresh
quiescent account observations across intervals, persistent strategy
checkpoint and recovery with the original owner, and actual paper/runtime
qualification. Do not treat this diagnostic as a full V7 adapter or
evidence of profitability.

## Local qualification (2026-12-11)

On aarch64 macOS all 29 targeted tests passed: seven settled-equity
and 22 existing/extended terminal lifecycle tests. Strict all-target
Clippy for apexes-engine passed with warnings denied. The ledger
independently checks signed position and nonregressing fill time.
Fixtures cover partial reductions, actual net loss including entry
fees, exact cooldown expiry, long and short valuation, sticky risk
lock, missing boundaries and atomic rejection. No authenticated
account or order access was performed by this qualification.
