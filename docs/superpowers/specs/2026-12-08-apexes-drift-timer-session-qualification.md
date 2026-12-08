# Actual shared-runner Drift notification timer qualification (#252)

This is an integration qualification of the fresh-session Drift timer
contract, rather than another script language or scheduler. It drives
the same shared unified event loop used by the live, paper and backtest
runners, with its explicit consumer UTC observation clock, using
the real Drift interpreter and isolated simulated order execution.

The executable test is:

    cargo test --locked -p apexes-backtest --test drift_timer_session

## Successful session

The fixture selects exact in-memory source bytes and constructs a fresh
uncheckpointed Drift strategy on an entered Tokio runtime. The ordinary
synchronous strategy callbacks run using the same external futures
executor boundary as the engine. A thin test adapter delegates actual
callbacks and records only successful completions; it does not implement
or emulate timer scheduling. The driver uses callback notifications,
rather than assuming a fixed operating-system scheduling delay.

1. Initialize two named timers against the actual consumer UTC
   watermark. Leave the market stream completely silent.
2. Observe the first due notification, which updates script state.
   Only after that callback succeeds, deliver a real synthetic trade
   into the input stream.
3. The ordinary market callback observes the state established by the
   earlier notification. The separate market timer hook cancels the
   distant timer and registers a new one.
4. Without another market event, the successor fires. Its callback
   schedules a final pending timer, then the driver explicitly
   acknowledges stop while retaining the open input stream.
5. Verify no simulated trades, the exact three causal turns, original
   trade, due batches, allocated ID high watermark and final deadline.
   No additional timer is invented during shutdown.

The retained pending capture is encoded and decoded under the selected
receipt and instrument scope. A fresh interpreter replays the exact
logical observation times and callbacks. The complete trace and pending
schedule must match. A script with changed delays fails schedule
qualification; a wrong receipt refuses before initialization.

The six integration tests also require that malformed timer-generated
order intents, invalid market-hook operations, historical clock
selection, exhausted market stream and dropped explicit-stop sender
refuse without publishing a completed pending capture. The shutdown
fixtures place pending deadlines outside the bounded drill so they do
not rely on worker scheduling races.

## Verification boundary

The local build compiled the exact current strategy, risk, OMS, EMS
and backtest crates using compatible cached dependencies. All six
integration tests passed in three consecutive runs; the integration
test target also passed strict Clippy. Fresh hosted workspace CI is
required.

The fixture's source, receipt, synthetic event and simulated account
are selected locally. Replaying the timer schedule does not verify
trading decisions, fills, or general interpreter state. A failed
capture is not a recoverable managed checkpoint. This is not
authenticated exchange qualification, storage export integration,
real-service latency evidence or proof of production restart recovery.
Scoped Drift checkpoint and dedicated Futures demo timer refusal
remain unchanged.
