# F04.01 — Scoped strategy instrument metadata admission

Issue #251 remains open. The existing instrument-scoped checkpoint
constructors bind source, initial parameters, instrument keys and
full instrument metadata into the configuration digest. Previously,
market callback admission enforced only the instrument key. A caller
could supply an event and a market context for that key but with
changed asset class, currency, price tick, quantity lot or multiplier.
The strategy could then mutate the selected instrument's state using
metadata that differed from the configured checkpoint identity.

## Contract

Retain the configured instrument universe in each explicitly checkpoint-
enabled Drift strategy. On every ordinary market callback, first apply
the existing event-key admission. When a market context is present,
also require an instrument in the configured universe that matches
both the event key and the full supplied Instrument value. Reject
a contradictory context before constructing callback bindings,
registering parameters, staging state, or invoking the interpreter.

This applies equally to scoped-only and scoped-plus-exported-global
checkpoint modes, including verified-source constructors and restored
candidates. An incompatible callback returns no order intents.
The absence of an optional market context does not imply a conflict.
Data-only callbacks and existing callers that omit metadata continue
to work. The legacy non-checkpoint constructor is unchanged.
Scripts that need metadata must still explicitly require it.

Compare semantic Instrument equality, including numeric decimal
equality, not JSON formatting. Instrument metadata remains distinct
from a caller-provided session rule snapshot: rules may be updated
without changing the configured Instrument identity. This guard does
not authenticate the rules, the event feed, the account state, or
the actual trading venue. It does not add asset class to MarketEvent
or enable symbol-keyed account ledgers to disambiguate equal symbols.
No source hash, checkpoint payload schema, or configuration hash
format changes. A changed configured Instrument remains a different
checkpoint configuration under the existing restore contract.

## Migration qualification

The synthetic test fixture exercises named state, a native scoped SMA,
a scoped cooldown, a lazy parameter, and an exported mutable counter.
The tests cover:

1. Same-key conflicting asset class, currencies, tick, lot and multiplier.
2. Contradictory event/context identity and out-of-universe events.
3. Interleaved instruments and non-mutating refused callbacks.
4. Optional context and equivalent Decimal scales.
5. Changing session rule snapshots without changing Instrument identity.
6. Unchanged legacy constructor behavior.
7. Restore followed by refusals and exact continued checkpoint equivalence.
8. Refusal to restore a checkpoint into a different instrument configuration.

The new integration target runs in existing workspace CI:

```sh
cargo test --locked -p apexes-strategy --test scoped_metadata_guard
```

The runner's cached Rust toolchain can format the sources, but native
compilation is currently blocked by the missing C linker. Hosted CI
must compile and execute these tests before merge. These synthetic
tests do not qualify production execution or authorize deployment.
Existing deployed V1 scripts are not modified.
