# Guarded gateway closed-bar admission (#252)

The gateway's native bar aggregator emits complete UTC-aligned, half-open
buckets. A subscriber previously applied the usual event freshness window
to the close timestamp, allowing a small future close and not detecting
a duplicate or regressing bar. Such observations could reach market
callbacks and incorrectly drive time-based decisions.

Both guarded reconnecting subscribers and single-connection terminal
paper capture now admit bars only when the bucket is structurally valid,
its declared interval matches exact UTC boundaries, its close is no
later than local consumer admission time, and its OHLCV is internally
consistent. This uses the same six intervals as the native aggregator.
Ordinary trade, tick, depth and mark timestamp tolerance is unchanged.

The selected venue and symbol must match the subscription. A shared
gateway's other instrument or same-name instrument at a different venue
is filtered before validation by guarded subscribers. Terminal capture
retains its stricter refusal of a foreign venue using the selected native
symbol. An empty subscription retains its existing
unfiltered semantics; terminal capture already requires a nonempty
selected Binance Spot scope.

Each admitted bar advances only its exact venue/symbol/interval close
watermark. A duplicate (including byte-identical) or regressing bar is
a refusal, never a second strategy callback. Intervals and instruments
are independent. Missing buckets are allowed: quiet intervals are not
fabricated or taken as proof of continuous upstream coverage. A finite
4096-key budget refuses new scope instead of evicting a watermark.

Guarded subscribers retain admission state across reconnects, and the
existing connection-fault path engages the kill switch without requesting
flattening. Terminal capture emits an error and ends rather than silently
dropping evidence or reconnecting. Unguarded historical/paper subscriptions
do not apply the new bar state machine. This is not an exchange timestamp
attestation, source integrity proof, service deployment qualification or
authorization to trade. Existing strategy closed-bar time gates remain
independent.

Tests cover the six interval shapes, local causal boundary, invalid
OHLCV, duplicate/conflicting/regressing bars, independent scopes, quiet
gaps and bounded admission state. Actual loopback WebSocket tests cover
guarded faults, replay after a reconnect, terminal refusal and independent
intervals. The existing real local gateway and timer-loop tests also run.
External exchange service qualification remains outstanding.
