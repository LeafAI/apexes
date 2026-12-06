# Settled Futures demo account reconciliation (#825)

The initial demo scope starts flat under a dedicated ownership lease.
After each fully reconciled terminal order, a caller can project the
exact signed position quantity and USDT wallet from the original
flat inventory and the complete authenticated, durably committed trade
history. This is deliberately a narrow quiescent boundary: no working
regular or conditional orders, funding or external transfers.

DemoSettledProjection requires the selected perpetual, explicit margin
terms, canonical client/exchange order identities, terminal status and
exact cumulative fill quantity. It rejects duplicate orders/trade IDs,
out-of-order trade observations, invalid quantities, incompatible limit
prices, unsupported fees and implicit position reversals. Opening fills
cannot realize PnL; reducing fills must oppose and not exceed the
owned signed position. Wallet changes are actual authenticated realized
PnL less USDT fees, not an estimate from the current mark. Invalid
batches leave the preceding projection unchanged. The caller must
serialize terminal-order histories and establish their completeness
using the durable order reconciliation path. Arbitrary constructed
SettledTrade values do not themselves establish provenance.

The read-only observe_settled_account method reuses the fixed demo
HTTPS transport and signed clock checks. Twice it verifies one-way
single-asset mode, leverage, margin type and unchanged exchange
symbol rules, then obtains account and account-wide position risk
and open regular/conditional order lists. Both observations must
agree with the expected wallet and signed quantity, with consistent
isolated wallet and no foreign exposure, reservations or pending
orders. The stable fields must agree across both reads; dynamic
notional, unrealized PnL and available collateral can change with
the mark. They are not reconstructed from historical fills or used
as a submission authority.

Account stream deltas can be compared at a caller-established seam.
An absent balance/position remains unspecified; a funding event
requires independent authoritative income reconciliation. No global
cross-stream event sequence or atomic exchange snapshot is implied.
Unknown transfers, funding and mismatched wallets must stop admission,
not cause silent position adoption or reset.

This implements the settled-account comparison layer. Still required:
transactional commitment of reconciled fills and realized PnL, continuous
private-stream seam and lease checks, working-order recovery, ongoing
risk and operator/engine integration. The public projection is not a
live trading permission and does not bypass any Spot launch guard.
No exchange orders were submitted; authenticated demo operation must
be separately qualified.
