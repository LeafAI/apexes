# Local market forwarding terminal outcome (#240)

The strict in-process market bus previously treated any closure of its
broadcast ring as normal upstream EOF. A forwarding task panic,
cancellation or runtime shutdown could therefore cause a strict consumer
to accept an interrupted prefix as a successful source run. The ring
alone cannot distinguish these outcomes.

## Local outcome ownership

The forwarding task owns the sole long-lived strong ring sender and
a bounded watch sender describing its local outcome. The watch state
starts Running. Normal provider exhaustion is recorded as CleanEof only
after the exhausted stream has been destroyed. The forwarding guard is
constructed before spawning the task. Its destructor publishes
Interrupted if normal exhaustion was never recorded, including when
the future is canceled before its first poll. Outcome publication
precedes destruction of the guard's strong ring sender.

Existing raw subscribers still receive the broadcast ring without an
additional wire field. The bus retains a weak ring sender and an outcome
receiver, not another strong ring sender. Each strict subscriber gets
the same outcome receiver and retains its own independent ring cursor.
No second market-event queue or detached adapter task is introduced.

## Strict consumer semantics

A strict receiver first delivers its admitted prefix. A known lag or
out-of-scope event remains a terminal local error and discards the
retained suffix; neither fault is downgraded by a later clean outcome.
When the ring is closed, only the recorded CleanEof outcome admits
normal EOF. Interrupted or unknown outcome becomes a sticky local
connection error requiring reconciliation. The pull-driven stream
adapter emits that error once, then remains fused at EOF.

Paper trading refuses a successful partial report after detecting
forwarding interruption; previously admitted strategy callbacks are
not rolled back. Ingestion flushes the already admitted prefix and
returns an error, with existing storage acknowledgement rules. The
display downsampler retains its existing lossy output contract and
closes on a detected source fault.

An explicit stop may still return the admitted prefix without inspecting
unconsumed observations. No guarantee is made about an interruption
that a consumer has not yet observed. The underlying provider trait
still exposes an infallible event stream: a provider that internally
turns a remote error into None remains indistinguishable from clean
provider exhaustion. The new outcome is local task evidence only,
not upstream completeness, durable journal recovery, multi-host
JetStream qualification or a new remote acknowledgement protocol.
Process abort and OS failure are outside destructor-based guarantees.

## Regression verification

Tests exercise normal exhausted streams, multiple strict and legacy
subscribers, a first-poll panic, a panic after an admitted prefix, a
panicking provider destructor, abort after a pending poll, a never-polled
future, a dropped runtime, unknown close outcome, lag precedence and
one-error fused-stream behavior. Consumer regressions use the actual
paper event loop and ingestion writer boundary rather than standalone
status mocks. The targeted current bus, paper and ingestion sources
were compiled against compatible cached dependencies; full hosted
workspace CI and external broker qualification remain separate.
