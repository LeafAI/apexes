# F04.05 — Opening and closing ledger handoff evidence

## Scope

Observation captures now optionally retain the actual loop-local ledger snapshot taken before any market or supplemental event is consumed. Periodic and final captures bind that opening snapshot to their existing closing ledger evidence and capture time. Legacy captures without an opening ledger remain decodable.

## Handoff qualification

`CapturedObservations::qualify_ledger_handoff` requires independently validated adjacent captures with the same scope and observation clock, the successor predecessor cursor exactly equal to the prior closing cursor, the prior closing ledger byte-equivalent to the successor opening ledger, and the successor opening inspection timestamp no earlier than the predecessor closing inspection timestamp. Missing opening/closing ledger or closing capture time fails closed. Periodic extension comparison also requires the opening-ledger baseline to remain unchanged across snapshots from the same run.

## Trust boundary

These are local ledger projections, limited by the existing `LedgerEvidence` validation and Spot-only ledger inspection. They do not prove exchange account state, external deposits/withdrawals, complete ledger history, database transaction atomicity, successful runtime state restoration, or exactly-once execution. The method is an offline continuity check, not a restore format or startup authority. A seeded cold-successor integration probe currently demonstrates why the gate is not yet wired into startup: wallet balances can match while flat-position entries, realized PnL, and retained fee-valuation history are absent from the next opening ledger. The strict comparison correctly refuses that handoff; runtime state application remains outstanding.

## Verification

Tests cover exact adjacent-cursor handoff, matching balances/positions/realized PnL and scope, altered balances/flat-position records/realized PnL, missing opening or closing snapshots, missing close time, early successor capture time, wrong cursor, durable round-trip, and invalid snapshot scope/time. Existing periodic and final capture tests exercise serialization and capture validation.
