# Scoped local message-bus backpressure (#240)

The in-process broadcast is not a durable broker. A raw receiver can
lag behind its bounded ring, and the legacy stream adapter deliberately
logs and skips lagged items. Previously the ClickHouse ingestion loop
used that lossy adapter, so a known gap could look like a successful
continuation. The opt-in scoped receiver now gives evidence-bearing
local consumers an explicit error on the first detected gap.

## Scope and subscription

`MarketEventBus::subscribe_scoped` validates a nonempty selection of at
most 4096 instruments before any upstream subscription. Venue and
symbol must be distinguishable on the market event wire shape; empty or
oversized symbols, inconsistent venue/market metadata, repeated symbols
at the same venue, and same-symbol same-venue multi-product selections
are refused. Distinct venues with the same symbol remain independent.
This does not prove that a provider correctly identifies the asset class
of a single selected instrument; the event envelope has no asset-class
field. The original raw subscription is retained for legacy consumers.
Bus connection reuse now compares the full instrument multiset instead
of sorting by potentially tied symbol/venue keys, and invalid ring
capacities (zero or above 1048576) refuse before connecting.

## Sticky gaps and ingestion

The scoped receiver delivers admitted events in order, returns clean
EOF only when the raw ring closes without a detected gap, and reports
lag count or foreign-scope observations as a sticky terminal error.
After a fault it releases its raw receiver and never consumes a suffix
or resumes automatically. A separate healthy subscriber is unaffected.
Canceling a pending receive does not consume the next event.

Ingestion uses this receiver and flushes only the already admitted prefix
on a known gap, then returns an error requiring reconciliation. If the
prefix write is not acknowledged, the existing storage error wins and
no automatic retry is performed. Explicit stop and clean upstream EOF
retain their prior prefix-flush semantics. Neither EOF, an operator stop,
nor a successful flush attests complete source coverage or a durable
upstream replay cursor. The explicitly lossy legacy adapter remains
unchanged for existing consumers, including paper simulation.

## Downsampled display windows

The downsample projection uses the scoped receiver, independently keys
each symbol, venue and event type, and includes exact bar interval in
the bar key. It retains only the last admitted event per key during a
window; the admitted instrument and event-kind sets bound the number of
keys. A nonzero interval of at most one day is required. Detected gaps
or upstream EOF discard pending windows and close the projection; dropping
the final display receiver releases its raw receiver even on an idle
feed. Output windows are lossy and do not attest upstream continuity:
a later detected gap cannot retract an earlier delivered window. Output
broadcast lag is still visible to the raw receiving consumer. Do not
use downsampled output as complete trading or ingestion evidence.

Deterministic tests cover exact multi-product identity comparison,
invalid capacities/scopes, independent subscribers, cancellation,
foreign venue/symbol, lag count, EOF, independent bar intervals,
incomplete-window discard, idle receiver cleanup, ingestion prefix
reconciliation and no retry on an unacknowledged write. The local
bounded ring is not cross-host transport or production qualification;
JetStream multi-host physical qualification remains separate.
