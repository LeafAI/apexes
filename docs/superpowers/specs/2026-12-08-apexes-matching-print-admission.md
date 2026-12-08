# Bounded simulated matching print admission (#247)

A public trade with a retained source ID previously could be delivered
repeatedly to the simulated matcher. Each delivery could spend the same
print volume on estimated external queue depletion or maker fills, or
trigger a stop placed after the first delivery. This change inserts a
bounded local admission gate before updating trade references or executing
stop/limit matching. The existing single-print allocation and risk checks
are unchanged.

## Identity and causal retention

The identity is the exact tuple (venue, symbol, trade ID). Distinct IDs at
the same timestamp, or identical IDs in different venue/symbol scopes,
are distinct. A repeated retained identity is refused even if quantity,
price, side or timestamp changes. Valid identified observations are
recorded even when they produce no order fill. Nonpositive price or
quantity and observations dated after the supplied evaluation instant
are refused. Blank, control-character or oversized identified components
are refused (256 UTF-8 bytes for the trade ID and 128 for the symbol).
No ID is inferred or normalized from price, quantity or timestamps.
Anonymous valid observations retain the existing independent-print
semantics; anonymous repetitions are not proven unique.

The global matcher event-time watermark is monotonic. The gate retains
identified observations within an inclusive 60-second event-time window,
using a timestamp-ordered expiry index separate from the identity set.
An original timestamp outside that window is refused even after its
identity expires. Clock regression cannot reopen it. A genuinely changed
payload timestamp beyond retention is not established as the old print.
Event-time progress and existing depth expiry still occur independently
of matching admission; no source-clock authenticity is asserted.

There is a global ceiling of 131072 retained identities. If the ceiling
is reached, an unseen identified print is refused without evicting live
identities. The refusal advances a conservative timestamp fence, so an
unrecorded refused print with its original timestamp cannot be admitted
later simply because capacity reopened. All identified observations at
or before this fence are refused, even in other scopes. Newer admitted
observations may resume when capacity becomes available. This may refuse
legitimate delayed prints under load rather than grant an unprovable
second liquidity budget. This bound is local to a fresh matcher; there is
no retained identity checkpoint or cross-process deduplication.

## Reporting and scope

Ordinary simulated backtest and paper reports record an optional
`trade_print_admission` object: retention and capacity, identified and
anonymous admitted counts, and separate duplicate, outside-window or
fence, invalid identity, capacity and invalid observation refusal counts.
The counts are saturating matcher-boundary diagnostics, not an assertion
that all admitted prints fill, nor a source event count or completeness
proof. Legacy reports omit the field and decode it as unavailable.
The report schema remains backward-readable. A capacity refusal is visible
rather than silently reported as an admitted print.

This gate applies only to matcher volume, stop triggers and reference
updates. Strategy callbacks, market-data consumers and upstream feed
storage do not become deduplicated; replayed callbacks can still affect
strategy state. The existing source admission and depth qualification
remain necessary. No empirical maker calibration, exchange-sequence
verification, durable recovery or production authorization is claimed.

Verification covers the identity window, expiry boundaries, out-of-order
arrival, saturation and refusal fences, independent scopes, anonymous
observations, invalid inputs, shared external queue credit, stop triggers,
price references, fresh order admission after a duplicate, and legacy/new
report decoding. Paper reports exercise the real shared loop. Physical
venue data integrity and independent empirical calibration remain open.
