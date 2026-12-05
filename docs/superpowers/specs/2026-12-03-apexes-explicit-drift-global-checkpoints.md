# F04.05 Explicit exported Drift global checkpoints

## Scope

The existing scoped Drift checkpoint contract (schema v1) retains per-instrument `ctx.state_*`, scoped native indicators, causal time gates and parameter state. It intentionally excludes arbitrary interpreter globals, functions, closures and legacy global indicator factories.

This slice adds an independent opt-in constructor, `from_file_with_scoped_global_checkpoints`, for source scripts that explicitly declare at least one top-level mutable `export let` or `export var`. Only those named bindings are added to the state payload. Unexported bindings, `export const`, functions, closures, native functions, promises, regexes and other interpreter internals remain outside the contract.

## Wire and identity

- Existing scoped scripts and constructors remain on payload schema v1 and the existing `apexes.scoped-drift-config.v1` digest domain.
- Explicit exported-global scripts use payload schema v2 and a separate `apexes.scoped-drift-global-config.v1` digest domain.
- The v2 configuration binds the exact source digest, initial parameter state, sorted full instrument specifications, and the sorted exact exported mutable-global name set.
- A verified-source constructor checks the expected SHA-256 against the exact file bytes before parsing/evaluation.
- The existing versioned envelope remains responsible for size bounds, canonical encoding, identity/cursor checks and envelope integrity.

## Value contract and limits

Supported values are finite IEEE-754 numbers (retained by exact bit pattern), booleans, null, UTF-8 strings, arrays and plain objects. Object keys are sorted for deterministic encoding. Unsupported values fail capture/restore rather than being dropped or stringified.

Limits: 32 exported globals; 64-byte global names; 1,024-byte strings; 128-byte object keys; 256 entries per array/object; depth 16; and 4,096 aggregate value nodes. The outer checkpoint payload byte ceiling also remains in force. Duplicate, unsorted, malformed, unknown or mismatched global names are rejected. Restore decodes and validates every value and mutable target binding before applying any values to the isolated candidate.

## Safety boundary

This is an explicitly selected data contract, not general interpreter heap serialization. Top-level initialization must remain deterministic and compatible with the selected source/config identity. Mutable values reachable only through closures, functions, native handles, promises or unexported names are not captured. The mechanism does not prove external dependency or environment determinism, does not make callback execution atomic with an OMS/ledger transaction, and does not enable automatic live-runner startup restoration or repeatable post-execution recovery. The caller must continue to use independent identity/cursor evidence and restore into a fresh isolated candidate.

## Qualification

The actual Drift interpreter tests compare uninterrupted and restored continuations across multiple instruments, including updates to nested object/array globals and exact subsequent intents/checkpoint bytes. Negative cases cover unsupported native-function values, altered exported name sets, absent exports, incorrect verified-source hashes, invalid nested depth/node budgets and legacy schema compatibility. Existing schema-v1 tests remain in the same suite to protect compatibility.

## Callback admission (schema v2)

The opt-in exported-global interpreter now captures the complete bounded
exported image before each market, offline warm-up or lifecycle notification
callback. An uncheckpointable starting image prevents execution. After
callback execution, it checks the updated exported image against the same
plain-value bounds. A market/warm-up callback commits its staged per-instrument
state only if the callback return and updated exports are admissible. Script
errors, invalid returns, rejected scoped operations and invalid export values
discard the staged writes, restore the old exported image, and suppress any
market intents from that callback. A valid empty market return still commits
the state.

Direct order, fill, terminal and parent notifications have no scoped-state
capability. Their return values remain ignored, but script errors and invalid
export updates restore the previous exported image. An unexpected rollback
failure disables further callbacks and refuses checkpoint capture from that
instance. Existing schema-v1 and unscoped scripts retain their previous
nontransactional interpreter-global behavior. The wire schema and existing
source/config identity remain unchanged.

New parameter declarations are staged during these same synchronous
schema-v2 callbacks and become visible only on successful admission.
Rejected callbacks discard the new declarations; existing declarations and
explicit operator overrides are unchanged. The first admitted declaration
retains its default for the console and checkpoint, while an individual
param call without an override still returns its own supplied default.
Checkpoint capture and restoration refuse an active declaration admission.

This is an in-memory admission boundary for the explicitly exported values,
scoped state and parameter declarations, not an interpreter-wide transaction.
Unexported variables, closures and other native side effects are not rolled
back; independent notifications are not replayed automatically, and a failed
warm-up candidate must still be discarded. The whole-payload checkpoint envelope byte ceiling
and independent live recovery evidence remain separate requirements.

Schema v2 refuses directly asynchronous market, warm-up and lifecycle entry
points at construction (and rechecks admission before invoking a callback).
Drift async functions can spawn detached work; such work is not contained by
this synchronous admission boundary. Scripts opting into v2 must also avoid
launching detached tasks indirectly through helpers or native functions.
This is a trusted-script restriction, not a static proof of all interpreter
side effects. The v1 and unscoped constructors are unaffected.
