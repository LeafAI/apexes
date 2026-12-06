# USD-M demo settled position context and working-order market pause (#825)

This increment extends the existing terminal strategy lifecycle and bounded
market admission seam. It does not introduce exchange mutations, a new
operator execution command, live mainnet routing, or an automatic resume
path. The session remains bound to a single exact perpetual contract.

## Position context

The terminal fill candidate now independently reconstructs a local SDK
position using the existing portfolio ledger convention: signed quantity,
quantity-weighted average entry, the sum of each opening fill's notional
at its fixed leverage, and proportional release on an explicit reduction.
A full reduction clears the local entry basis and allocated margin. A flip,
implicit close, mismatched leverage or margin mode, arithmetic failure, or
nonpositive/unrepresentable nonflat basis refuses the candidate. Decimal
operations are checked, with ordinary representable Decimal rounding for
weighted averages and division; the result is a local model, not an
exchange entry-price or collateral attestation.

The independently authenticated realized PnL and fees still drive the
wallet projection. The model never estimates them or debits the wallet a
second time for entry margin. A rejected terminal receipt cannot publish
any position basis. The candidate commits only after all full-history
checks, wallet and signed-quantity reconciliation, and successful ordered
callback delivery. No live margin ratio, liquidation price, maintenance
tier, spendable balance, or exchange health is inferred from the model.
The SDK balance remains the last reconciled wallet. `allocated_margin` is
local entry allocation, not isolated wallet or current exchange margin.

## Quiescent and working market events

The callback boundary additionally receives the actual dispatch session,
not a caller-provided account snapshot. It checks matching session binding,
local position quantity and gateway phase, and requires a quiet private
stream plus matching wallet/quantity projections before and after a
quiescent callback. These are local consistency checks, not atomic REST
account snapshots; subsequent dispatch must still qualify its own account,
stream, mark, risk, and durable ownership seam.

A submitted order with matching pending client ID and known exchange ID
(if acknowledged) explicitly suppresses market callbacks while maintaining
contiguous market-feed sequence and causal time. No partial fill state is
exposed, no suppressed event is replayed, and no second intent can be
latched. An uncertain acknowledgement preserves that pause. Foreign,
unsubmitted, draining or stopped state is refused, rather than pretending
it is idle. After positive terminal receipt and successful callback
sequence, the next contiguous quiescent observation can see the reconciled
nonflat position, including the data needed to propose a reduce-only intent.
If a private observation arrives during a blocking decision, the mutated
strategy is abandoned rather than applying a stale decision. Integrated
orchestration must prioritize private observations and handle drain/stop.

Offline regression cases cover weighted additions, short reductions, full
closure and reentry, cross/isolated terms, arithmetic and scope errors,
atomic candidate rejection, positive nonflat context, invalid metadata,
uncertain and acknowledged working identities and gateway phase mismatches.
Actual demo account qualification and integrated execution/shutdown are
still outstanding. No changes to PLAN.md.
