# Operator console transport generation fencing (#242)

Previously, the reconnect loop drained its command channel before
attempting a WebSocket handshake. Commands queued during that handshake
or by a stale UI frame could survive onto the replacement connection.
A status watch could also coalesce an entire disconnect/reconnect cycle,
leaving a confirmation or buffered identity from the old socket visible
on the new one.

## Connection-local selection

The console and its transport share a local nonzero generation for each
successful handshake. Zero means no admitted socket. Generations increase
monotonically within one client task; overflow refuses another connection.
The generation accompanies each received observation and each queued
command, but is not a new engine wire-protocol field or authenticated
remote session identifier.

The UI binds commands to the generation it actually pumped before drawing
its frame, never a fresh generation looked up at send time. The transport
checks exact generation equality and a nonnegative monotonic queue age of
at most two seconds immediately before attempting a socket send. It drains
stale queued work before connecting and again after the handshake, but the
per-command generation check remains necessary for racing producers.
Expired current-generation commands invalidate that transport; neither
expired nor old-generation commands are replayed on a new socket.

A two-second socket-write deadline bounds an attempted send, and the
handshake has a ten-second deadline. A failed or timed-out send has an
ambiguous outcome and is not an execution acknowledgement. The client
reconnects for fresh observations and does not automatically retry the
application command. Engine-side authorization and risk enforcement remain
unchanged; an operator must reconcile ambiguous outcomes independently.

## Observations and backpressure

Both standalone and launcher consoles use bounded 32-entry command and
observation queues. Incoming WebSocket messages and frames have an 8 MiB
limit. Queue saturation, invalid engine message, unexpected server command,
closure or write failure invalidate the transport rather than silently
skipping a known observation gap. A full command queue refuses the current
UI enqueue, clears pending command indicators and displays a notice; it
does not claim a successful submission. No queue is a durable journal.

The UI pumps a bounded batch and compares the watch generation at the
start, after each received message, and at the end. This permits the first
identity on a replacement connection to survive a concurrent transition
without applying messages from the old one. A closed watch refuses the
old generation even if its retained watch value is nonzero. Generation
changes clear previous role/status, snapshot, pending confirmations,
parameter edits, risk edits and manual-order form; local monitoring
preferences, alert acknowledgements and chart selection are preserved.
New commands still require the existing current-role UI checks.

This is local cooperative transport fencing, not a remote identity
attestation, freshness proof for arbitrary server observations, durable
command acknowledgement, or permission to place a real order. A command
already sent on the selected socket may have executed. Freshness and
server-side controls remain necessary, and live Testnet/reset, signing
and physical-display qualification remain separate.

## Verification

Regression tests exercise exact generation and queue-age admission,
coalesced disconnect/reconnect, stale queued role, closed watches,
identity absence, deliberate TCP accept before a delayed handshake, stale
frame enqueue after a new handshake, and observation backpressure. The
existing real-engine roundtrip tests use the same tagged bounded transport
and shared pump. Local targeted tests compile the actual current protocol
and operator/UI sources against compatible cached dependencies; the full
engine integration and full workspace check remain hosted CI requirements.
