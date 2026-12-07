# F04.05 bounded Spot-ledger restore snapshots

## Goal

Demonstrate that a successor's retained opening Spot ledger can be reconstructed
as a complete bounded accounting state, then replayed through the successor's
actual observation/fill order and compared with its retained closing ledger.
This is an isolated recovery qualification only; it is not startup authority,
risk progression permission, or live-order admission.

## Restore contract

- `LedgerEvidence` remains a read-only observation format. Legacy captures and
  captures without a complete fee-decision journal cannot be promoted.
- `LedgerRestoreSnapshot` is a separate versioned envelope with mandatory
  balances, flat and non-flat positions, realized PnL, and fee-attribution state.
- Restore requires the complete bounded fee decision sequence, exact instrument
  scope, Spot instruments, matching base/quote identities, and matching retained
  conversion-price pairs.
- Restored state must reproduce the source `LedgerEvidence` byte-for-byte at the
  semantic data-structure level before it is returned.
- Continuation replays each retained market-observation prefix before its fill,
  preserves the opening fee-decision baseline, and requires exact closing state.

## Failure behavior

Reject legacy/incomplete fee state, unsupported instruments, mismatched scope,
malformed or duplicated fee decisions, future fills, missing fill prefixes,
changed application order, arithmetic/application errors, and any closing-state
difference. Never approximate missing data or silently reset attribution history.

## Trust boundary

A successful isolated replay proves only that this bounded local Spot ledger
snapshot can be reconstructed and continued against the selected retained
observations and fills. It does not prove exchange account authenticity,
external funding/deposit/withdrawal completeness, EMS callback recovery,
strategy interpreter warm-up, atomic strategy-state plus ledger restoration,
repeatable process restart, or permission to resume trading. No startup gate or
order path is changed by this work.
