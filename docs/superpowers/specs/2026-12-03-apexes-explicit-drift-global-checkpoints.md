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
