# F04.01 — Parameter declarations at the schema-v2 admission boundary

Part of #251. Explicit instrument-scoped schema-v2 strategy callbacks
already stage symbol state and restore the bounded exported-global image
after a rejected callback. Previously, lazy parameter declarations made
during the rejected callback remained visible in the parameter console and
checkpoint. A subsequent accepted call could therefore preserve the
rejected path's first declaration rather than the admitted path's default.

## Behavior

The explicit scoped-global constructor enables one declaration admission
scope per synchronous market, warm-up or lifecycle callback. The scope
retains only newly declared names and their first defaults. Existing
committed declarations are read without cloning their map. The ordinary
param(name, default) lookup remains unchanged: an explicitly set value wins,
otherwise the particular call's default is returned. A first declaration
is descriptive metadata, not a parameter override.

During the scope the operator's effective-value snapshot exposes only
committed declarations and explicit overrides. Capturing or restoring the
parameter checkpoint while a scope is active is refused. A second
overlapping admission is also refused. Successful callback admission
merges the staged names into the committed map. Rejection or dropping
the scope discards the pending declarations. No mutex is held while the
interpreter executes. The additional storage is proportional to new names
declared by that callback, not the number of previously declared names.

The market callback commits declarations only after its return, exported
globals and scoped state are admitted. A valid empty intent array still
commits. Warm-up additionally requires its existing empty-return and
observation checks. Lifecycle notifications continue to ignore their
returns, but only successful interpreter execution with checkpointable
exports admits declarations. Existing operator overrides, including
values set before a declaration, are not rolled back.

## Compatibility and limits

Top-level initialization, schema-v1 and unscoped constructors retain their
previous declaration semantics. Neither the checkpoint wire format nor
the source/config identity changes. Already retained checkpoints with
older declarations are not rewritten or silently repaired; new admissions
preserve previously committed metadata. An existing replay receipt that
included declarations from rejected callbacks may no longer match a fresh
schema-v2 execution of the same history. Use independently selected
receipts and refuse a mismatch rather than assuming equivalence.

The synchronous boundary is for trusted scripts; detached async work,
unexported variables, other native effects, account effects and external
orders are not transactional. A failed offline warm-up candidate must
still be discarded. This is not live recovery authority or a guarantee
of deterministic external execution.

## Verification

The store-level tests verify visibility, first-default behavior, overlapping
scope refusal, drop, operator overrides, checkpoint exclusion and store
isolation. Interpreter tests cover market and warm-up refusal paths,
valid empty returns, notification admission, per-symbol history parity
and exact capture/restore with overrides. The original schema-v1 and
unscoped semantics are explicitly exercised. Run:

```sh
cargo test --locked -p apexes-strategy --lib --test drift_script_strategy
```

The fixture's synthetic orders are never submitted to a venue.
