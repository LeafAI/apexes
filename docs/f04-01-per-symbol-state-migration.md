# Per-Symbol State & Intentional V2 Migration (`F04.01`)

This document describes the supported scope, invariants, and intentional
migration contract for per-symbol Drift script state (`F04.01`, `#251`).

## V1 Remains Unchanged

Existing unscoped and V1 scoped constructors remain unchanged and are not
automatically upgraded or converted:

- **Unscoped:** `DriftScriptStrategy::from_file`,
  `DriftScriptStrategy::from_file_with_params`,
  `DriftScriptStrategy::from_verified_source`, and
  `DriftScriptStrategy::from_verified_source_with_params` do not enable
  per-symbol checkpointing.
- **V1 Scoped (`payload_version: 1`):**
  `DriftScriptStrategy::from_file_with_scoped_checkpoints` and
  `DriftScriptStrategy::from_verified_source_with_scoped_checkpoints`
  require all risk-relevant mutable state to live in `ctx.state_*`,
  `ctx.indicators`, `ctx.time`, and `param(name, default)`. Exported
  mutable globals are disabled (`GlobalMode::Disabled`).

## Intentional V2 Per-Symbol Migration (`payload_version: 2`)

Callers opt into V2 explicitly; there is no automatic V1-to-V2 byte
conversion or checkpoint relabeling:

- **V2 with zero or more exported mutable globals (`GlobalMode::Optional`):**
  - `DriftScriptStrategy::from_file_with_scoped_v2_checkpoints`
  - `DriftScriptStrategy::from_verified_source_with_scoped_v2_checkpoints`
    (hashes the retained UTF-8 source bytes before parsing/evaluation)
- **V2 requiring at least one exported mutable global (`GlobalMode::Required`):**
  - `DriftScriptStrategy::from_file_with_scoped_global_checkpoints`
  - `DriftScriptStrategy::from_file_with_verified_scoped_global_checkpoints`

Both V2 families share the same `payload_version: 2` checkpoint schema,
domain-separated configuration digest (`apexes.scoped-drift-global-config.v1`),
and canonical `global_names` inventory (an empty array `[]` when no
`export let` mutable globals are declared).

## Supported Scope & Boundaries

1. **Explicit Instrument Universe:** Every market event must match an
   `Instrument` in the configured universe (`venue`, `symbol`, `asset_class`);
   out-of-scope events and mismatched market contexts are refused.
2. **Per-Symbol Key-Value State (`ctx.state_*`):** Isolated per
   `(venue, symbol)` with atomic rollback on callback failure.
3. **Seven Scoped Native Indicators (`ctx.indicators`):** Named instances
   per instrument for `sma`, `ema`, `rsi`, `stddev`, `macd`, `bollinger`,
   and `atr` (bounded to 16 instances per instrument), with atomic rollback
   and deterministic warm-up/steady-state restoration.
4. **Scoped Time Gates (`ctx.time`) & Parameters (`param`):** Per-instrument
   cooldown/time gates and transactional parameter overrides.
5. **Optional Exported Mutable Globals (`export let`):** Captured only in
   V2 and only when explicitly declared with `export let`; non-exported
   top-level mutable bindings are never checkpointed.
6. **Fail-Closed Cross-Version & Identity Checks:**
   - Restoring a V1 checkpoint into a V2 candidate (or vice versa) is
     refused (`CheckpointError::Identity`).
   - Any change to source digest, parameter overrides, instrument scope,
     or global inventory invalidates the scoped configuration digest and
     refuses restoration.
   - Synchronous callbacks only; asynchronous callbacks on scoped-global
     paths are refused.

## Verification

Offline qualification exercises V1 parity, unequal interleaved multi-symbol
histories, warm-up/decision transitions, V2 round-trip determinism, and
cross-version refusal across the scoped example and research strategies:

```sh
cargo test --locked -p apexes-strategy --test scoped_v2_explicit_migration
cargo test --locked -p apexes-strategy
```

These tests qualify offline per-symbol state isolation and V2 migration
boundaries; they do not by themselves grant live recovery authority.
