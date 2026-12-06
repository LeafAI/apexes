# F04.05 exported-global interpreter warm-up

## Gap

The offline warm-up verifier reconstructed every selected script with the
scoped v1 constructor. The strategy checkpoint contract also has a scoped v2
mode that persists explicitly exported mutable interpreter globals. A v2
checkpoint therefore could not be reconstructed by the v1 warm-up path, even
when the source, initial parameters, observations and symbol-scoped state were
otherwise exact.

## Change

- Select the isolated Drift constructor from the retained checkpoint payload
  schema: v1 restores scoped symbol state and parameters; v2 additionally
  restores the bounded `export let` / `export var` state image.
- Preserve exact source pin verification by using the verified v1/v2
  constructor variants when the recovery selection carries an original source
  digest. The unpinned diagnostic path retains its explicit compatibility
  behavior for both supported schemas.
- Reject unknown payload schema versions before loading or evaluating the
  supplied script.
- Exercise both direct selected history and retained timing-export warm-up
  against a v2 checkpoint containing exported global state and per-symbol
  scoped state. The expected checkpoint comparison binds both domains, the
  initial parameter image, exact source bytes, cursor and configuration.

## Safety boundary

Warm-up remains offline and isolated. It receives only the verified market
observations and configured instrument metadata; it does not receive account,
wallet, order, risk, OMS, EMS or executor state. It does not produce a runnable
strategy or replace a checkpoint, claim startup authority, or enable repeated
startup claims. Any callback failure or mismatch discards the candidate.

## Verification

- Actual Drift interpreter test reproduces a v2 checkpoint with exported
  mutable globals, parameter values and instrument-scoped state over multiple
  symbols.
- Retained timing-export test verifies digest-bound source-pinned v2 replay.
- Legacy unpinned v2 diagnostic remains supported; unsupported payload versions
  refuse before script access.
