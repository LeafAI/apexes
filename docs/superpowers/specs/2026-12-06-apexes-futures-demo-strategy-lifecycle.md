# USD-M demo terminal strategy notification boundary (#825)

This increment does not enable the launcher to execute a strategy, perform
additional remote mutations, adopt exchange positions, or resume an armed
session. The operator commands remain offline plan, database inspection,
provisioning, and read-only observation.

## Durable evidence handoff

A terminal private observation or authenticated known-order lookup first
commits the exact OMS suffix as before. The gateway independently reads the
full durable order/fill history twice, confirms that the intervening trade
read agrees field-for-field (including realized PnL), applies the terminal
projection, and reconciles the account. Only then can the dispatch session
emit a terminal receipt. Its private constructor binds it to the actual
owner digest, lease epoch, session UUID, symbol, leverage, and margin mode.
The full ordered history contains the original persisted fill UUIDs and
all earlier partial fills, not only the suffix committed in the last update.
A replay of an already-settled order does not emit a new terminal receipt.
The receipt's account snapshot is not a dispatch authorization.

## In-session notification adapter

The adapter must be initialized from the original never-armed flat startup.
It holds the strategy in memory and independently tracks its session-local
attempt ordinal, wallet, signed quantity, outstanding client/exchange IDs,
and delivered orders. It accepts one explicit direct perpetual attempt at a
time. Uncertain acknowledgments retain the pending identity; no retry or
second attempt is allowed. An invalid scope or conflicting result stops
reuse. The caller must stop the adapter on a canceled or failed gateway
operation. It does not send orders itself.

Before any callback, the complete terminal history must match the same
lease, pending intent, order terms, acknowledged IDs (if known), cumulative
quantity, ordered positive trade IDs, original fill IDs, fee currency,
realized PnL evidence, and signed reduce-only direction. Checked exact decimal
arithmetic must reproduce the independently reconciled wallet and position.
No partial state or callbacks are published on a failed validation. Available
collateral, mark-dependent margin, entry price and liquidation status are not
inferred from the wallet. Unsupported funding/account changes remain outside
this boundary.

Delivery is deliberately deferred until terminal reconciliation. The existing
SDK receives the actual terminal order as a returned outcome, each full
persisted fill in order, then positive live-terminal evidence. All carry the
same local attempt ordinal; a zero-fill cancellation still has explicit
terminal evidence. The callback worker runs off the async runtime worker
because Drift's synchronous SDK internally uses Tokio Handle::block_on.
Cancellation or panic consumes the adapter's strategy slot permanently;
an already-running blocking worker may finish on its abandoned instance,
but it cannot return that instance to the canceled session. This is not a
crash-replay or durable strategy checkpoint mechanism. The SDK's notification
callbacks do not return execution errors; this adapter cannot attest to script
behavior or internal errors swallowed by a strategy implementation.

Next: qualify an explicit bounded market-event loop, exact account and market
context, shutdown/drain, and authenticated demo end-to-end behavior before
any operator command is permitted to dispatch strategy intents.
