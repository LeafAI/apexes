# Explicit scoped V2 selection without mandatory shared globals (F04.01)

Refs #251. A caller may explicitly select the V2 transaction and
checkpoint contract for a scoped-only script, without inventing a
mutable exported global solely to satisfy constructor admission.

The new `from_file_with_scoped_v2_checkpoints` and
`from_verified_source_with_scoped_v2_checkpoints` constructors admit
zero or more explicitly exported mutable bindings. The verified-source
variant hashes the exact retained UTF-8 source before parsing or
evaluation, never rereading a mutable path. The older global-specific
constructors continue to require at least one exported mutable binding.
Existing V1 and unscoped constructors remain unchanged.

The empty global inventory is a canonical empty array, not missing
state. V2 still uses the same domain-separated configuration digest,
complete instrument scope, transactional parameter declarations,
native indicator admission, synchronous callback boundary, and exact
checkpoint byte budget. No checkpoint schema or envelope change is
needed. A nonempty inventory produces the same identity and payload
as the existing exported-global constructor. The caller must
independently qualify all risk-relevant script state: non-exported
interpreter state is not captured by either constructor.

## Migration and verification

Select the exact source, initial overrides, and instrument specifications.
Construct a fresh isolated V2 candidate with the new explicit API.
Capture and restore using payload version 2 and its scoped config digest.
Do not relabel a V1 checkpoint or silently change the existing live
startup selection. Reconstruct an admissible history and qualify the
result before selecting any new checkpoint. Cross-version restore is
refused; there is no automatic V1-to-V2 byte conversion.

Synthetic qualification exercises the seven existing scoped-only
example and research migrations using unequal interleaved histories,
disabled warmup followed by enabled decision callbacks, V1 common-state
parity, and byte-identical V2 continuation after restore. The shared
relative-strength benchmark is also checked across the old global
constructor and new verified-source constructor, including a restore
between benchmark and target callbacks that produces actual buy intents.
Additional regressions cover exact source selection, changed file,
scope/parameter/cursor refusal, rollback and capacity boundaries.

Run:
```sh
cargo test --locked -p apexes-strategy --test scoped_v2_explicit_migration
cargo test --locked -p apexes-strategy
```

This is offline synthetic scope and callback qualification, not live
recovery authority or proof of profitable trading. #251 remains open.
