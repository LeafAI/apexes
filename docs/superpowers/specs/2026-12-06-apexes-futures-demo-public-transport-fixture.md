# Futures demo public transport qualification (#825)

This supplements the existing parser, relay server and market-admission
coverage with real WebSocket clients against numeric loopback test peers.
No public exchange request, credential, order or externally configurable
endpoint is introduced. The direct provider's fixture origin is compiled
only for its in-crate tests; the release build retains the fixed demo host.

The direct tests exercise the shared subscription constructor, bounded
WebSocket connections and actual fan-in. They verify:

- The exact public/market routes for two symbols and all three feed kinds,
  without private, relay or bearer headers.
- All-or-nothing connection admission when a component handshake fails.
- Independently parsed observations and per-symbol/per-feed watermarks.
- Whole-subscription termination on foreign symbol/product, duplicate
  aggregate identity, regressing tick, stale or future observation,
  oversized/binary frame, or a closed component.
- Permanent EOF and release of the other sockets, including explicit
  caller drop, without reconnection or detached producer tasks.

The relay tests intentionally use a peer that can violate the contract
of the real relay server. They independently exercise the actual consumer:

- Exact bearer and canonical scope request; missing, foreign, partial or
  duplicate response identity must refuse the subscription.
- Per-symbol aggregate identity, invalid scope and stale/future frames.
- Malformed, oversized and binary frames; ping/pong then actual event;
  permanent EOF on close or invalid observation.

Both consumer outputs are fused at the terminal boundary: polling after
EOF remains EOF rather than risking a panic or accidental continuation.

These are deterministic offline qualification tests, not authentication,
exchange publication completeness, venue availability or real execution
evidence. Issue #825 remains in progress pending integrated authenticated
demo qualification. Mainnet Futures and Spot paths are unchanged.
