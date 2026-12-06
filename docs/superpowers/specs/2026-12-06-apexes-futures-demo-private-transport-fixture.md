# Private transport integration qualification (#825)

The durable gateway fixture now consumes actual loopback WebSocket frames
through `BinanceFuturesDemoUserStream` and `PrivatePump::start`, rather than
injecting already-parsed observations. It exercises the real private parser,
watermarks, bounded queue and disconnect boundary alongside the existing
signed REST and restricted PostgreSQL writer fixture. Trade-hint replays
retain the original authenticated trade timestamps but carry a newer stream
notification timestamp; identical/regressing stream timestamps are refused.

A test-only loopback listen-key REST server verifies the dedicated API-key
header and absence of query/body credentials. The numeric loopback socket
checks the exact key path and absence of API-key headers at handshake. Both
use the same private constructor and key-response parsing as production.
The only non-test caller supplies the fixed demo WebSocket origin; the
loopback REST override exists exclusively under `cfg(test)`. No endpoint
selection is exposed through the launcher or environment. Disable HTTP
retries explicitly on the listen-key client as on the order client: an
ambiguous POST or PUT must not trigger an implicit second mutation.

Six transport scenarios cover creation refusal/malformed body/wrong API key
without retry; matching-key renewal with original connection and ordering
watermarks retained; changed/refused/malformed renewal permanently ending
continuity; hard lease/heartbeat expiry preceding renewal or buffered data;
configured oversized and foreign-frame rejection; ping/pong without an
account event and socket disconnect without deleting a potentially shared
listen key. Real loopback HTTP and WebSocket I/O is bounded. Tests use no
actual venue credentials or external network requests.

The existing six durable PostgreSQL scenarios now use the real pump. Three
additional scenarios establish that disconnect after an owned POST preserves
the durable pending order and refuses further lookup, cancellation, and
submission; a foreign frame invalidates the pump before arming and forbids
unverified read-only release; and queue saturation fails closed instead of
silently dropping observations or blocking the socket. The CI PostgreSQL
step runs all nine durable scenarios serially. This does not qualify live
Binance availability, actual listen-key response compatibility, production
TLS, or account behavior. Authenticated demo qualification still requires
independently reviewed demo credentials, runtime database, exact strategy
and authorization on a supported network. No mainnet or Spot fallback.

Run the ordinary private transport tests with `cargo test --locked -p
apexes-gateway-binance --lib futures_demo_user_stream` and the durable tests
with `cargo test --locked -p apexes-gateway-binance --lib durable_fixture --
--ignored --test-threads=1` against a disposable PostgreSQL instance.
