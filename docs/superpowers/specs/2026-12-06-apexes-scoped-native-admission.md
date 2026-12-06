# F04.01 — Native indicator checkpoint admission

Refs #251. The explicit scoped checkpoint constructors now validate the
native accumulator after each named indicator update, using the exact
existing native checkpoint/restore predicate. The ordinary unscoped
constructor retains its existing arithmetic and callback behavior.

Previously, valid individual price inputs could cause cancellation
drift in a rolling sum of squares when a very large observation was
evicted from a small-price window. The update might still return an
indicator result and the script could emit intents, although its next
checkpoint would fail the existing restore contract.

If the updated native instance cannot round-trip through that validator,
the binding returns an error object and invalidates the entire staged
instrument transaction. Sibling state, time gates, earlier successful
indicator updates, and returned intents are discarded even if the script
ignores the error or makes later successful operations. Schema V2 also
rolls back its exported globals and staged parameter declarations.
Schema V1 does not acquire schema-V2 global/parameter admission semantics.

Both normal scoped market callbacks and offline warmup apply the same
predicate. There is no automatic accumulator reset, numerical repair,
or retry, since these would change indicator history. A later admissible
observation may continue from the last committed state. The source
scripts, indicator arithmetic, supported periods, native restore
validator, and checkpoint wire schemas remain unchanged.

Validation checks only each updated instance, not the whole universe.
Rolling window validation is bounded by its existing period limit but
is linear in the window size, rather than the native O(1) update alone.
This is a deliberate safety/performance tradeoff for opt-in checkpoint
strategies. It does not guarantee that a complete strategy checkpoint
fits the envelope size limit or qualify latency or production recovery.

## Verification

- All seven native indicators retain their independent-instance parity
  on admissible inputs with and without validation.
- Stddev/Bollinger cancellation fixtures exercise error values ignored
  by scripts, mixed state/time/indicator rollback, same-clock continuation,
  venue isolation, restore parity, warmup parity and legacy behavior.
- Direct binding tests refuse an invalid intermediate update even if a
  later update would return the accumulator to a plausible range.

Run `cargo test --locked -p apexes-strategy` and
`cargo fmt --all -- --check`. Issue #251 remains In Progress.
