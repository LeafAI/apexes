# Owned Futures demo operator drain and cancellation (#825)

The session now has a permanent in-session drain latch: the operator
may stop new submissions without dropping the private stream or
ownership lease. A working-order deadline also latches drain rather
than guessing the final exchange status. Observation in drain uses
bounded 30-second waits; it does not automatically cancel, flatten,
clear a marker or retry a mutation. The operator snapshot reports
local lifecycle, owned pending client UUID, verified exchange ID when
available, attempted cancellation and the last projected position.
It is a diagnostic, not a current authoritative account snapshot.

Explicit reconcile_pending uses the existing authenticated order
lookup, complete bounded trade page, matching second order read and
unchanged durable prefix. It does not require constructing a synthetic
private-stream message. A previously verified exchange order ID must
agree before any commit. It preserves the same account/contract/owner
identity, actual writer lease, exact fill/PnL prefix and terminal
settled-account checks. HTTP not-found, malformed responses, conflicting
history and lease or stream loss stop the session; absence is not proof
that an order was never accepted.

cancel_pending first latches drain and authenticates/commits the
pending order's actual current history. If already terminal, it
returns that settlement without a mutation. Otherwise it binds the
canonical exchange order ID and durable client UUID in a single signed
DELETE /fapi/v1/order to the fixed demo host. The attempt is latched
before network I/O; no subsequent DELETE is allowed for that pending
order even if the acknowledgement was lost. Redirects, proxy and
automatic reqwest retries are disabled. No cancel-all, new order,
leverage, margin or transfer calls are added.

A cancel response must match all immutable order terms including
positionSide and reduceOnly, and indicate a canceled terminal status.
It still supplies no independent fill or wallet evidence. A successful
or ambiguous cancel must be reconciled through the private stream or
explicit authenticated lookup before reporting settlement. Any partial
fill before or during cancel is committed through the existing writer.
There is no automatic cancellation when a stream dies or a lease is
lost; an interrupted mutation remains durably unresolved. Restart
recovery and clearing the durable unresolved marker are not yet
implemented. Cancellation does not flatten an existing position.

Tests exercise exact cancel query, invalid scope/identities, terminal
status, cancel acknowledgement, immutable PnL prefix, local operator
states and bounded stream channel health. Pinned formatting and diff
checks are local; hosted Rust CI and authorized authenticated demo
qualification are required. No exchange requests were executed during
development. The existing Spot launcher remains unchanged.
