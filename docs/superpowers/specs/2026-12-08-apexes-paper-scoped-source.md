# Paper trading scoped observation admission (#240)

The local market bus now reports detected lag and scope faults through
a strict receiver, but the simulated paper runner still consumed the
legacy adapter that logged and skipped lagged observations. A resulting
report could be mistaken for a contiguous admitted run even when the
local bus had detected loss. This change moves the actual paper runner
to the strict path, without changing the legacy raw display adapter.

## Shared scope admission

Expose the already bounded venue/symbol scope as `MarketEventScope`.
The same admission validates all three paper entry points: shared bus,
finite selected observations, and fallible direct stream (including
timer capture). An empty, oversized, ambiguous or invalid instrument
selection is refused. Two products with the same venue and symbol are
ambiguous on the market event wire shape; two distinct venues with the
same symbol are distinguishable. No asset class is inferred from the
event payload. Scope matching uses a bounded hash lookup rather than
repeatedly scanning all instruments.

The finite prefix still admits at most 1024 observations and validates
the entire prefix before a strategy sees any event. Direct and bus
sources are validated as they are pulled. Provider subscription is
deferred until the common runner has accepted configuration and
registry inputs. A bad scope does not subscribe or poll the source.

## Fallible source adaptation

The strict receiver's `into_stream` adapter is pull-driven. It emits
each admitted event in arrival order, emits at most one terminal error
then stable EOF, and immediately releases its receiver on fault or drop.
No extra forwarding task, queue or replay is introduced. Canceling a
pending poll does not consume the next event. Other subscribers retain
their own independent cursor.

The paper runner feeds that adapter through the existing fallible-source
boundary. A detected transport lag, source error or foreign event stops
delivery before the retained suffix. The original error is returned
instead of a successful paper report. Already admitted callbacks and
simulated effects are not rolled back; this is not atomic state recovery.
The explicit stop and clean EOF behavior of the existing ordinary paper
runner remains unchanged. An explicit earlier stop does not inspect
unconsumed observations and cannot certify that no future gap exists.
The timer-capture mode retains its existing acknowledged-stop requirement
and refuses source errors rather than exporting a capture.

No actual venue orders, live execution, checkpoint restore, durable
source-completeness proof or multi-host broker qualification is claimed.
The raw display adapter retains its documented lossy behavior.

## Regression verification

Unit and actual shared event-loop regressions cover local ring lag,
foreign venues/symbols, no suffix callback, exact source error identity,
clean EOF, explicit stop, invalid scope before provider subscription or
stream poll, and unchanged concurrent subscription reuse. Adapter tests
cover one terminal error, independent healthy receivers, cancellation
of pending polls and immediate drop cleanup. Hosted workspace CI and
physical multi-host JetStream qualification remain separate.
