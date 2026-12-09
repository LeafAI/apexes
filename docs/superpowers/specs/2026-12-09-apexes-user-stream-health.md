# F04.03 — user-data transport evidence

Managed OMS health exposes `user_streams`, with independently scoped
Spot and perpetual observations. They describe the existing gateway task:
connecting, connected after the actual handshake, or disconnected. The
last received frame is transport evidence only, including non-order
messages and control frames. It is not evidence that a fill was committed,
the account is reconciled, a subscription delivered every event, or
the strategy has permission to submit.

Each task owns a generation; an older task's completion or drop cannot
overwrite its replacement. Cancellation/drop records disconnection.
Both slots share a conservative elapsed clock. Evidence expires after
600 seconds (inclusive boundary), and backward clock movement revokes
both observations. A late frame cannot revive expired or clock-revoked
connection evidence; a new handshake is required. No connection
identifiers, listen keys, frame contents or errors are exposed.

Native and Drift views distinguish unmanaged gates (null group),
managed unobserved/expired products (null product), and observed
disconnection. Spot and USD-M are never inferred from symbol suffixes.
No additional polling, WebSocket requests, gate transitions, resync
semantics or order reconciliation changes are made. Local loopback
WebSocket fixtures test actual receive paths and cancellation; actual
venue qualification remains outstanding.
