# F04.05 — Nonflat successor ledger continuity

## Goal

Qualify two adjacent, independently retained historical strategy boundaries when the successor starts from a nonflat Spot ledger. The prior boundary's actual closing ledger must equal the successor's retained opening ledger, and replaying the successor's exact completed observations and ordered OMS fills from that opening snapshot must reproduce its actual closing ledger byte-for-byte at the evidence level.

## Evidence and validation

- Both coherent strategy selections are independently inspected against their own durable OMS/EMS stores and independently supplied transition witnesses.
- The successor must select the exact predecessor checkpoint, owner fingerprint and strategy parameters, use a distinct run scope, and advance the checkpoint cursor.
- Instrument scope, conversion scope, registered risk configuration, market monitor and margin tiers must agree across the two runs.
- Complete wallet snapshots and terminal execution identities must be continuous and non-overlapping.
- The predecessor's durable capture and successor's durable capture plus OMS fills are loaded from their coherent store snapshots. The successor capture is decoded against its selected checkpoint boundary; fills use the strict OMS-to-core conversion.
- The capture handoff requires identical scope and observation clock, exact cursor adjacency, exact predecessor closing ledger equality with successor opening ledger, and a non-regressing opening capture time.
- The opening snapshot must include complete fee-attribution decision history. A fresh isolated Spot ledger is restored from it, then successor observations and fills are replayed in their retained causal order. The complete resulting ledger evidence must equal the successor's actual closing ledger.

## Negative cases

Reject changed opening ledger, missing/incomplete fee history, missing or unordered fill prefixes, changed fill economics, duplicate fill identity, unsupported venue/scope, mismatched closing ledger, invalid capture timing, and any mismatch in the independent transition witnesses. No fallback to flat balances or partial fee history is permitted.

## Safety boundary

This API is offline historical qualification only. It returns no runtime state, consumes no startup claim, does not attest exchange wallet completeness beyond the independently selected evidence, and does not prove unseen activity between observations. It does not enable startup authority, risk progression, order admission, or live order submission.

## Verification

- Unit coverage replays a successor from a genuinely nonzero opening Spot position and verifies that the carried position, realized P&L and fee history survive the handoff.
- Negative tests cover altered opening/closing state, altered fill price, duplicate fill IDs, missing prefixes, incomplete fee journal and unsupported scope.
- An isolated PostgreSQL integration test exercises durable capture-plus-fill retrieval and the new adjacent-run API; it is ignored in ordinary local test runs and executes in the PostgreSQL-backed CI job.
